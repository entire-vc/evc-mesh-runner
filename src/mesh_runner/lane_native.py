"""Bound rollout transport with no credential/config selection or admission.

The operator must independently approve the exact file digests and contents,
reconcile all writers and validate the pinned binary's storage compatibility.
Neither a manifest nor a staged file proves those operational prerequisites.
"""
from __future__ import annotations

import base64
import binascii
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import uuid

from .lane_capsule import (bound_profile, _LIMIT, _constant, _current, _directory, _hex, _pairs,
                           _publish_private, _read_private, _scope, _uuid, validate_binding)
from .lane_transfer import Refused, fence_record


_RECEIPT_SCHEMA = '''CREATE TABLE IF NOT EXISTS lane_transfer_files (
    lane TEXT NOT NULL, transfer TEXT NOT NULL, binding_sha256 TEXT NOT NULL,
    metadata_sha256 TEXT NOT NULL, native_sha256 TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL, PRIMARY KEY(lane,transfer)
)'''
_RECEIPT_COLUMNS = ('lane transfer binding_sha256 metadata_sha256 native_sha256 '
                    'manifest_sha256').split()


def _encode(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def binary_pin(binding: dict) -> str:
    return binding['harness'] + '_sha256'


def _manifest(manifest: dict, snapshot: dict, binding: dict) -> None:
    pin = binary_pin(binding)
    version = 2 if binding['harness'] == 'agy' else 1
    if (not isinstance(manifest, dict)
            or set(manifest) != {'version', 'cli_version', pin, 'metadata_sha256', 'files'}
            or type(manifest['version']) is not int or manifest['version'] != version
            or not isinstance(manifest['cli_version'], str)
            or not re.fullmatch(r'[0-9][A-Za-z0-9.+-]{0,127}', manifest['cli_version'])
            or not _hex(manifest[pin], 64)
            or not _hex(manifest['metadata_sha256'], 64)):
        raise Refused('invalid_native_manifest')
    files = manifest['files']
    if 'fresh_sessions' in binding:
        # A fresh start has no transferable native bytes. The empty capsule
        # still pins the Codex binary and the exact authenticated metadata.
        if files != []:
            raise Refused('native_session_scope_mismatch')
        return
    pending = {a['id']: (a['task_id'], a['session_id'])
               for a in snapshot['tables']['attempts'] if a['state'] == 'waiting'}
    if not isinstance(files, list) or len(files) != len(pending) or not files:
        raise Refused('native_session_scope_mismatch')
    seen, paths, sessions = set(), set(), set()
    for row in files:
        if (not isinstance(row, dict)
                or set(row) != {'attempt', 'task_id', 'session_id', 'path', 'size', 'sha256'}
                or not isinstance(row['attempt'], str) or not _uuid(row['session_id'])
                or not isinstance(row['path'], str) or not _hex(row['sha256'], 64)
                or type(row['size']) is not int or not 0 < row['size'] <= _LIMIT):
            raise Refused('invalid_native_file_manifest')
        if (row['attempt'] in seen or row['path'] in paths or row['session_id'] in sessions
                or pending.get(row['attempt']) != (row['task_id'], row['session_id'])):
            raise Refused('native_session_scope_mismatch')
        pattern = (r'sessions/[0-9]{4}/[0-9]{2}/[0-9]{2}/rollout-[0-9T:.-]+-'
                   + re.escape(row['session_id']) + r'\.jsonl')
        if binding['harness'] == 'agy':
            if row['path'] != f"antigravity-cli/conversations/{row['session_id']}.db":
                raise Refused('invalid_native_conversation_path')
        elif not re.fullmatch(pattern, row['path']):
            raise Refused('invalid_native_rollout_path')
        seen.add(row['attempt'])
        paths.add(row['path'])
        sessions.add(row['session_id'])
    if ([r['attempt'] for r in files] != sorted(seen)
            or sum(r['size'] for r in files) > _LIMIT // 4 * 3 - 1024 * 1024):
        raise Refused('native_manifest_order_or_size')


@contextmanager
def _parent(root: Path, relative: str, *, create: bool = False, private: bool = False):
    """Traverse only manifest-validated components using no-follow descriptors."""
    fd = None
    try:
        if root != root.resolve(strict=True):
            raise Refused('unsafe_native_file')
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        for component in (None, *Path(relative).parts[:-1]):
            if component is not None:
                if create:
                    try:
                        os.mkdir(component, 0o700, dir_fd=fd)
                        os.fsync(fd)
                    except FileExistsError:
                        pass
                child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = child
            info = os.fstat(fd)
            if info.st_uid != os.getuid() or info.st_mode & (0o077 if create or private else 0o022):
                raise Refused('unsafe_native_file')
        yield fd, Path(relative).name
    except OSError:
        raise Refused('unsafe_native_file') from None
    finally:
        if fd is not None:
            os.close(fd)


def _no_sidecars(fd: int, name: str) -> None:
    if name.endswith('.db'):
        for suffix in ('-wal', '-shm', '-journal'):
            try:
                os.stat(name + suffix, dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            raise Refused('native_conversation_sidecar_present')


def _read(fd: int, name: str, *, private: bool = False) -> bytes:
    _no_sidecars(fd, name)
    try:
        file = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except OSError:
        raise Refused('unsafe_native_file') from None
    with os.fdopen(file, 'rb') as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.getuid()
                or before.st_mode & 0o022 or before.st_nlink != 1 or before.st_size > _LIMIT
                or private and stat.S_IMODE(before.st_mode) != 0o600):
            raise Refused('unsafe_native_file')
        raw = stream.read(_LIMIT + 1)
        after = os.fstat(stream.fileno())
        fields = ('st_dev', 'st_ino', 'st_mode', 'st_uid', 'st_gid', 'st_nlink',
                  'st_size', 'st_mtime_ns', 'st_ctime_ns')
        if any(getattr(before, k) != getattr(after, k) for k in fields) or len(raw) != before.st_size:
            raise Refused('native_file_changed')
        _no_sidecars(fd, name)
        return raw


def _conversation(raw: bytes, session_id: str) -> None:
    # A quiescent WAL-mode database can have a WAL-format header even with
    # every page checkpointed. Inspect a read-only in-memory copy as rollback
    # format. The capsule always carries the original bytes.
    if len(raw) < 100 or not raw.startswith(b'SQLite format 3\x00'):
        raise Refused('invalid_native_conversation')
    if raw[18:20] == b'\x02\x02':
        raw = raw[:18] + b'\x01\x01' + raw[20:]
    if raw[18:20] != b'\x01\x01':
        raise Refused('invalid_native_conversation')
    with closing(sqlite3.connect(':memory:')) as db:
        try:
            db.deserialize(raw)
            db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA query_only=ON')
            rows = db.execute('SELECT DISTINCT cascade_id FROM trajectory_meta LIMIT 2').fetchall()
            valid = rows == [(session_id,)] and db.execute('PRAGMA quick_check(1)').fetchone() == ('ok',)
        except (AttributeError, sqlite3.Error):
            valid = False
    if not valid:
        raise Refused('invalid_native_conversation')


def agy_resume_verified(binding: dict, session_id: str) -> bool:
    if not _uuid(session_id):
        return False
    root = Path(binding['target']['native_home'])
    relative = f'antigravity-cli/conversations/{session_id}.db'
    try:
        with _parent(root, relative, private=True) as (fd, name):
            raw = _read(fd, name, private=True)
        _conversation(raw, session_id)
    except Refused:
        return False
    return True


def _content(raw: bytes, row: dict, binding: dict, manifest: dict) -> None:
    if len(raw) != row['size'] or hashlib.sha256(raw).hexdigest() != row['sha256']:
        raise Refused('native_file_digest_mismatch')
    if binding['harness'] == 'agy':
        _conversation(raw, row['session_id'])
        return
    first = raw.split(b'\n', 1)[0]
    try:
        if len(first) > 1024 * 1024 or not raw.endswith(b'\n'):
            raise ValueError('incomplete_header_or_file')
        header = json.loads(first, object_pairs_hook=_pairs, parse_constant=_constant)
        payload = header['payload']
        if (header['type'] != 'session_meta' or payload['id'] != row['session_id']
                or payload['cwd'] != binding['cwd'] or payload['cli_version'] != manifest['cli_version']):
            raise ValueError('mismatched_header')
    except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
        raise Refused('native_session_header_mismatch') from None


def _snapshot(offline, binding):
    profile = bound_profile(binding, 'source')
    result = offline.snapshot(binding['lane'], binding['transfer'],
                              pool_root=Path(binding['pool_root']), auth_profiles={profile}, binding=binding)
    _scope(result, binding)
    return result


def export(offline, binding: dict, manifest: dict, destination: Path) -> str:
    validate_binding(binding)
    _current(binding['source'])
    if str(offline.state_dir) != binding['source']['state_dir']:
        raise Refused('source_state_binding_mismatch')
    snapshot = _snapshot(offline, binding)
    _manifest(manifest, snapshot, binding)
    metadata = dict(format='mesh-runner-metadata-capsule-v1', binding=binding, snapshot=snapshot)
    if hashlib.sha256(_encode(metadata)).hexdigest() != manifest['metadata_sha256']:
        raise Refused('native_metadata_binding_mismatch')
    contents = []
    for row in manifest['files']:
        with _parent(Path(binding['source']['native_home']), row['path']) as (fd, name):
            raw = _read(fd, name)
        _content(raw, row, binding, manifest)
        contents.append(base64.b64encode(raw).decode('ascii'))
    if snapshot != _snapshot(offline, binding):
        raise Refused('source_state_changed')
    _current(binding['source'])
    return _publish_private(_encode(dict(format='mesh-runner-native-capsule-v1', binding=binding,
                                        manifest=manifest, contents=contents)), destination)


def _write(fd: int, name: str, raw: bytes) -> None:
    _no_sidecars(fd, name)
    try:
        existing = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        existing = None
    if existing is not None:
        if stat.S_IMODE(existing.st_mode) != 0o600 or _read(fd, name) != raw:
            raise Refused('target_native_conflict')
        return
    temporary = '.native-' + uuid.uuid4().hex
    stream_fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
    try:
        with os.fdopen(stream_fd, 'wb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
        except FileExistsError:
            raise Refused('target_native_conflict') from None
    finally:
        os.unlink(temporary, dir_fd=fd)
    os.fsync(fd)


def _receipt(binding: dict, manifest: dict, digest: str) -> dict:
    if not _hex(digest, 64):
        raise Refused('invalid_native_capsule_digest')
    return dict(lane=binding['lane'], transfer=binding['transfer'],
                binding_sha256=hashlib.sha256(_encode(binding)).hexdigest(),
                metadata_sha256=manifest['metadata_sha256'], native_sha256=digest,
                manifest_sha256=hashlib.sha256(_encode(manifest)).hexdigest())


def _prior_receipt(db, expected: dict, *, required: bool) -> dict | None:
    exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='lane_transfer_files'").fetchone()
    prior = None
    if exists:
        columns = list(db.execute('PRAGMA table_info(lane_transfer_files)'))
        if (set(r['name'] for r in columns) != set(_RECEIPT_COLUMNS)
                or [r['name'] for r in sorted(columns, key=lambda r: r['pk']) if r['pk']]
                != ['lane', 'transfer']
                or db.execute("SELECT 1 FROM sqlite_master WHERE tbl_name='lane_transfer_files' "
                              "AND type='trigger' LIMIT 1").fetchone()):
            raise Refused('unsupported_native_receipt_schema')
        row = db.execute('SELECT * FROM lane_transfer_files WHERE lane=? AND transfer=?',
                         (expected['lane'], expected['transfer'])).fetchone()
        prior = dict(row) if row else None
    if prior is not None and prior != expected:
        raise Refused('native_stage_receipt_mismatch')
    if required and prior is None:
        raise Refused('native_stage_receipt_required')
    return prior


def _verify_files(binding: dict, manifest: dict) -> None:
    for row in manifest['files']:
        with _parent(Path(binding['target']['native_home']), row['path'], private=True) as (fd, name):
            raw = _read(fd, name, private=True)
        _content(raw, row, binding, manifest)


def _finish_stage(offline, binding: dict, manifest: dict, metadata: dict,
                  digest: str, *, record: bool) -> dict:
    """Publish completion only after a fresh metadata and private-file check.

    A receipt is local bookkeeping, never transferable stop or admission proof.
    Failed/partial native publication creates no completion row. Verification
    reopens every manifest path; it does not trust a previous successful result.
    """
    from .lane_import import _verify_staged
    expected = _receipt(binding, manifest, digest)
    db = offline.store.db
    db.execute('BEGIN IMMEDIATE')
    try:
        prior = _prior_receipt(db, expected, required=not record)
        _verify_staged(offline, metadata, manifest['metadata_sha256'])
        _verify_files(binding, manifest)
        _current(binding['target'])
        if record and prior is None:
            db.execute(_RECEIPT_SCHEMA)
            columns = ','.join(_RECEIPT_COLUMNS)
            db.execute(f'INSERT INTO lane_transfer_files ({columns}) VALUES (?,?,?,?,?,?)',
                       tuple(expected[k] for k in _RECEIPT_COLUMNS))
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    return dict(version=1, staged_only=True, transfer=binding['transfer'],
                native_sha256=digest, metadata_sha256=manifest['metadata_sha256'])


def verify_stage(offline, *, binding: dict, manifest: dict, metadata_path: Path,
                 expected_native_sha256: str) -> dict:
    validate_binding(binding)
    _current(binding['target'])
    if str(offline.state_dir) != binding['target']['state_dir']:
        raise Refused('target_state_binding_mismatch')
    from .lane_capsule import read_metadata
    if not isinstance(manifest, dict):
        raise Refused('invalid_native_manifest')
    metadata = read_metadata(metadata_path, expected_sha256=manifest.get('metadata_sha256'), binding=binding)
    _manifest(manifest, metadata['snapshot'], binding)
    return _finish_stage(offline, binding, manifest, metadata, expected_native_sha256, record=False)


def stage(offline, path: Path, *, expected_sha256: str, binding: dict,
          manifest: dict, metadata_path: Path) -> dict:
    validate_binding(binding)
    _current(binding['target'])
    if str(offline.state_dir) != binding['target']['state_dir']:
        raise Refused('target_state_binding_mismatch')
    record = fence_record(offline.store, binding['lane'])
    if not record or record['transfer'] != binding['transfer'] or record['phase'] != 'staged':
        raise Refused('target_staging_required')
    # Validate metadata and its staged receipt before opening any native payload.
    from .lane_capsule import read_metadata
    if not isinstance(manifest, dict):
        raise Refused('invalid_native_manifest')
    metadata = read_metadata(metadata_path, expected_sha256=manifest.get('metadata_sha256'), binding=binding)
    _manifest(manifest, metadata['snapshot'], binding)
    # Refuse a different recorded transport before publishing any more files.
    _prior_receipt(offline.store.db, _receipt(binding, manifest, expected_sha256), required=False)
    offline.import_metadata(metadata_path, expected_sha256=manifest['metadata_sha256'], binding=binding)
    decoded = _decode_capsule(path, expected_sha256, binding, manifest)
    _directory(Path(binding['target']['native_home']))
    for row, raw in zip(manifest['files'], decoded):
        with _parent(Path(binding['target']['native_home']), row['path'], create=True) as (fd, name):
            _write(fd, name, raw)
    # The registry remains staged; partial file publication is retryable, never
    # a reason to clear admission or overwrite a conflicting target file.
    return _finish_stage(offline, binding, manifest, metadata, expected_sha256, record=True)


def _decode_capsule(path: Path, digest: str, binding: dict, manifest: dict) -> list[bytes]:
    """Decode and validate every selected file before any publication."""
    try:
        capsule = json.loads(_read_private(path, digest),
                             object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Refused('invalid_native_capsule') from None
    if (not isinstance(capsule, dict) or set(capsule) != {'format', 'binding', 'manifest', 'contents'}
            or capsule['format'] != 'mesh-runner-native-capsule-v1' or capsule['binding'] != binding
            or capsule['manifest'] != manifest or not isinstance(capsule['contents'], list)
            or len(capsule['contents']) != len(manifest['files'])):
        raise Refused('native_capsule_contract_mismatch')
    decoded = []
    for encoded, row in zip(capsule['contents'], manifest['files']):
        try:
            if not isinstance(encoded, str):
                raise ValueError('invalid_encoding')
            raw = base64.b64decode(encoded, validate=True)
        except (ValueError, binascii.Error):
            raise Refused('invalid_native_capsule') from None
        _content(raw, row, binding, manifest)
        decoded.append(raw)
    return decoded
