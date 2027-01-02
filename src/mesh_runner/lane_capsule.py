"""Bound metadata transport, without native files, import or admission authority.

A digest must arrive through the reviewed owner contract, independently of the
file. It detects replacement; it is not a signature or proof of native identity.
Reading a capsule never opens a destination registry or enables a writer.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import uuid

from .lane_transfer import Refused


_LIMIT = 64 * 1024 * 1024
_BINDING = {'version', 'lane', 'transfer', 'code_sha', 'launcher_sha256', 'harness',
            'launch_mode', 'account_ref', 'codex_profile', 'cwd', 'pool_root', 'task_ids',
            'source', 'target'}
_ENDPOINT = {'uid', 'gid', 'groups', 'home', 'state_dir', 'native_home', 'config_sha256'}
_LOCK_FIELDS = {1: set(), 2: {'writer_lock'}, 3: {'writer_locks', 'shared_endpoint'}}


def _hex(value, size: int) -> bool:
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{%d}' % size, value) is not None


def _uuid(value) -> bool:
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _path(value) -> Path:
    if (not isinstance(value, str) or not value or '\x00' in value
            or not Path(value).is_absolute() or str(Path(value)) != value
            or '..' in Path(value).parts or value == '/'):
        raise Refused('invalid_binding_path')
    return Path(value)


def _validate_anchor(anchor: dict) -> None:
    if (not isinstance(anchor, dict) or set(anchor) != {'path', 'device', 'inode'}
            or any(type(anchor[k]) is not int or anchor[k] < (1 if k == 'inode' else 0)
                   for k in ('device', 'inode'))):
        raise Refused('invalid_writer_lock_binding')
    _path(anchor['path'])


def writer_anchor(binding: dict, endpoint: str) -> dict:
    """Select an anchor from an already validated binding."""
    if binding['version'] == 3:
        return binding['writer_locks'][endpoint]
    return binding['writer_lock']


def validate_binding(binding: dict) -> None:
    """Validate an explicit contract; never derive a destination from the capsule."""
    if not isinstance(binding, dict):
        raise Refused('invalid_capsule_binding')
    version = binding.get('version')
    optional = {'actor_id', 'fresh_sessions'} if version == 3 else set()
    if (type(version) is not int or version not in _LOCK_FIELDS
            or set(binding) - optional != _BINDING | _LOCK_FIELDS[version]):
        raise Refused('invalid_capsule_binding')
    if 'actor_id' in binding and not _uuid(binding['actor_id']):
        raise Refused('invalid_capsule_actor')
    if version == 2:
        _validate_anchor(binding['writer_lock'])
    if version == 3:
        anchors = binding['writer_locks']
        if (binding['shared_endpoint'] not in ('source', 'target')
                or not isinstance(anchors, dict) or set(anchors) != {'source', 'target'}):
            raise Refused('invalid_writer_lock_binding')
        for anchor in anchors.values():
            _validate_anchor(anchor)
        if anchors['source'] == anchors['target']:
            raise Refused('distinct_writer_lock_bindings_required')
    if (not isinstance(binding['lane'], str)
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', binding['lane'])
            or not _uuid(binding['transfer']) or not _hex(binding['code_sha'], 40)
            or not _hex(binding['launcher_sha256'], 64)):
        raise Refused('invalid_capsule_binding')
    harness, mode = binding['harness'], binding['launch_mode']
    agy = version == 3 and (harness, mode) == ('agy', 'headless')
    if (not (agy or (harness, mode) == ('codex', 'interactive'))
            or not isinstance(binding['account_ref'], str)
            or not re.fullmatch(harness + r'/[A-Za-z0-9][A-Za-z0-9_.-]*', binding['account_ref'])):
        raise Refused('unsupported_capsule_route')
    profile = binding['codex_profile']
    if not isinstance(profile, str) or len(profile) > 256 or any(c in profile for c in '\x00\r\n'):
        raise Refused('invalid_codex_profile_binding')
    if agy and profile:
        raise Refused('invalid_agy_profile_binding')
    _path(binding['cwd'])
    _path(binding['pool_root'])
    tasks = binding['task_ids']
    if (not isinstance(tasks, list) or not tasks or any(not _uuid(t) for t in tasks)
            or tasks != sorted(set(tasks))):
        raise Refused('invalid_capsule_task_scope')
    if 'fresh_sessions' in binding:
        sessions = binding['fresh_sessions']
        if (harness != 'codex' or not profile or 'actor_id' not in binding
                or not isinstance(sessions, dict) or len(sessions) != len(tasks)
                or any(not _uuid(a) or not _uuid(s) for a, s in sessions.items())
                or len(set(sessions.values())) != len(tasks)):
            raise Refused('invalid_fresh_sessions')
    for name in ('source', 'target'):
        endpoint = binding[name]
        if not isinstance(endpoint, dict) or set(endpoint) != _ENDPOINT:
            raise Refused('invalid_capsule_endpoint')
        if any(type(endpoint[k]) is not int or endpoint[k] <= 0 for k in ('uid', 'gid')):
            raise Refused('invalid_capsule_endpoint')
        groups = endpoint['groups']
        if (not isinstance(groups, list) or not groups
                or any(type(g) is not int or g <= 0 for g in groups)
                or groups != sorted(set(groups)) or endpoint['gid'] not in groups
                or not _hex(endpoint['config_sha256'], 64)):
            raise Refused('invalid_capsule_endpoint')
        home, native, state = (_path(endpoint[k]) for k in ('home', 'native_home', 'state_dir'))
        if (native == home or not native.is_relative_to(home) or state == home
                or (agy and native.name != '.gemini')
                or ('fresh_sessions' in binding and native.name == '.gemini')):
            raise Refused('invalid_capsule_endpoint')
    source, target = (Path(binding[k]['state_dir']) for k in ('source', 'target'))
    if source.is_relative_to(target) or target.is_relative_to(source):
        raise Refused('distinct_state_directories_required')


def _current(endpoint: dict) -> None:
    """Both sides run under their own owner; this code never changes credentials."""
    if (os.getuid() != endpoint['uid'] or os.geteuid() != endpoint['uid']
            or os.getgid() != endpoint['gid'] or os.getegid() != endpoint['gid']
            or sorted(set(os.getgroups()) | {os.getegid()}) != endpoint['groups']
            or os.environ.get('HOME') != endpoint['home']):
        raise Refused('capsule_owner_identity_mismatch')
    for key in ('home', 'native_home', 'state_dir'):
        if Path(endpoint[key]).resolve() != Path(endpoint[key]):
            raise Refused('noncanonical_capsule_endpoint')


def _scope(snapshot: dict, binding: dict) -> None:
    if (not isinstance(snapshot, dict) or snapshot.get('version') != 1
            or any(snapshot.get(k) != binding[k] for k in ('lane', 'transfer', 'pool_root'))):
        raise Refused('capsule_snapshot_binding_mismatch')
    tables = snapshot.get('tables')
    if not isinstance(tables, dict) or not isinstance(tables.get('attempts'), list):
        raise Refused('invalid_capsule_snapshot')
    attempts = tables['attempts']
    if any(not isinstance(a, dict) or a.get('agent') != binding['lane'] for a in attempts):
        raise Refused('capsule_attempt_scope_mismatch')
    pending = [a for a in attempts if a.get('state') == 'waiting']
    if (any(not _uuid(a.get('task_id')) for a in pending)
            or sorted({a['task_id'] for a in pending}) != binding['task_ids']):
        raise Refused('pending_task_scope_mismatch')
    if 'fresh_sessions' in binding:
        sessions = binding['fresh_sessions']
        forward = binding['shared_endpoint'] == 'source'
        if (len(pending) != len(sessions)
                or any(not _uuid(a.get('id')) or a['id'] not in sessions
                       or type(a.get('turns')) is not int or a['turns'] <= 0
                       or a.get('harness') != ('agy' if forward else 'codex')
                       or a.get('session_id') != (sessions[a['id']] if forward else '')
                       for a in pending)):
            raise Refused('pending_task_scope_mismatch')
    elif any(a.get('harness') != binding['harness'] or not a.get('session_id') for a in pending):
        raise Refused('pending_task_scope_mismatch')
    if snapshot.get('auth_profiles') != [bound_profile(binding, 'source')]:
        raise Refused('capsule_profile_scope_mismatch')


def bound_profile(binding: dict, side: str) -> str:
    from .auth import agy_profile_id, codex_profile_id

    native = binding[side]['native_home']
    if binding['harness'] == 'agy':
        return agy_profile_id({'AGY_HOME': str(Path(native).parent)})
    return codex_profile_id({'CODEX_HOME': native}, binding['codex_profile'])


def _directory(path: Path) -> None:
    try:
        canonical = path.resolve(strict=True)
    except OSError:
        raise Refused('canonical_capsule_directory_required') from None
    if not path.is_absolute() or path != canonical:
        raise Refused('canonical_capsule_directory_required')
    info = path.stat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o077):
        raise Refused('private_capsule_directory_required')


def _publish_metadata(snapshot: dict, binding: dict, destination: Path) -> str:
    """Publish once, under a held Offline lock; callers must retain that lock."""
    validate_binding(binding)
    _current(binding['source'])
    _scope(snapshot, binding)
    document = dict(format='mesh-runner-metadata-capsule-v1', binding=binding, snapshot=snapshot)
    raw = json.dumps(document, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    return _publish_private(raw, destination)


def _publish_private(raw: bytes, destination: Path) -> str:
    """Publish bounded private bytes once; no replacement or identity change."""
    if len(raw) > _LIMIT:
        raise Refused('capsule_too_large')
    path = Path(destination)
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix='.metadata-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            # Atomic no-replace publication; a crash before unlink leaves a
            # hardlink count of two, which the reader refuses until reconciled.
            os.link(temporary, path)
        except FileExistsError:
            raise Refused('capsule_exists') from None
    finally:
        Path(temporary).unlink()
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return hashlib.sha256(raw).hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Refused('duplicate_capsule_key')
        result[key] = value
    return result


def _constant(_):
    raise ValueError('non_json_constant')


def read_metadata(path: Path, *, expected_sha256: str, binding: dict) -> dict:
    """Read only with an independent digest and exact expected destination contract.

    Matching account/config labels are assertions, not a credential inspection or
    a login test. Same-UID metadata roundtrips do not attest OS source isolation.
    """
    validate_binding(binding)
    _current(binding['target'])
    raw = _read_private(path, expected_sha256)
    try:
        document = json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Refused('invalid_capsule_json') from None
    if (not isinstance(document, dict) or set(document) != {'format', 'binding', 'snapshot'}
            or document['format'] != 'mesh-runner-metadata-capsule-v1'
            or document['binding'] != binding):
        raise Refused('capsule_contract_mismatch')
    validate_binding(document['binding'])
    _scope(document['snapshot'], binding)
    return document


def _read_private(path: Path, expected_sha256: str) -> bytes:
    """Read exact owner-only capsule bytes with an independent digest."""
    if not _hex(expected_sha256, 64):
        raise Refused('invalid_capsule_digest')
    path = Path(path)
    _directory(path.parent)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        raise Refused('unsafe_capsule') from None
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1 or info.st_size > _LIMIT):
            raise Refused('unsafe_capsule')
        raw = stream.read(_LIMIT + 1)
        after = os.fstat(stream.fileno())
        fields = ('st_dev', 'st_ino', 'st_uid', 'st_gid', 'st_mode', 'st_nlink',
                  'st_size', 'st_mtime_ns', 'st_ctime_ns')
        if any(getattr(info, k) != getattr(after, k) for k in fields) or len(raw) != info.st_size:
            raise Refused('capsule_changed_during_read')
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise Refused('capsule_digest_mismatch')
    return raw
