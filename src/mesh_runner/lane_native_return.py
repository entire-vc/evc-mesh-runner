"""Replace exact retired rollout files behind a reciprocal staged fence.

Both cooperating supervisor locks remain held. Publication is atomic per file,
not across files or SQLite. A durable intent pins a retry after partial writes;
completion is recorded only after a fresh check of all files and metadata.
Neither receipt proves native stop, account continuity or interactive resume.
"""
from __future__ import annotations

from pathlib import Path
import os
import uuid

from .lane_capsule import _current, _directory, _read_private, read_metadata, writer_anchor
from .lane_import import _json, _schema, _verify_staged
from .lane_native import (binary_pin, _content, _decode_capsule, _encode, _finish_stage, _manifest,
                          _parent, _prior_receipt, _read, _receipt, _verify_files)
from .lane_return import _reverse, _return_schema
from .lane_transfer import Refused, fence_record
from .lane_writer_lock import WriterLock


_SCHEMA = ('CREATE TABLE IF NOT EXISTS lane_transfer_native_returns ('
           'lane TEXT NOT NULL, transfer TEXT NOT NULL, proof_json TEXT NOT NULL, '
           'PRIMARY KEY(lane,transfer))')


def _intent_schema(db) -> None:
    db.execute(_SCHEMA)
    columns = list(db.execute('PRAGMA table_info(lane_transfer_native_returns)'))
    if ({r['name'] for r in columns} != {'lane', 'transfer', 'proof_json'}
            or [r['name'] for r in sorted(columns, key=lambda r: r['pk']) if r['pk']]
            != ['lane', 'transfer']):
        raise Refused('unsupported_native_return_schema')


def _bound(offline, binding: dict, guard) -> None:
    _current(binding['target'])
    if offline.store is None:
        raise Refused('offline_lock_required')
    if str(offline.state_dir) != binding['target']['state_dir']:
        raise Refused('target_state_binding_mismatch')
    if guard.identity() != writer_anchor(binding, 'target'):
        raise Refused('writer_lock_binding_mismatch')
    record = fence_record(offline.store, binding['lane'])
    if not record or record['transfer'] != binding['transfer'] or record['phase'] != 'staged':
        raise Refused('target_staging_required')


def _old_or_new(fd: int, name: str, raw: bytes, old: dict, previous_binding: dict,
                previous_manifest: dict, *, allow_new: bool) -> bytes:
    existing = _read(fd, name, private=True)
    if allow_new and existing == raw:
        return existing
    try:
        _content(existing, old, previous_binding, previous_manifest)
    except Refused:
        raise Refused('native_return_conflict') from None
    return existing


def _replace(fd: int, name: str, raw: bytes, old: dict, previous_binding: dict,
             previous_manifest: dict) -> None:
    existing = _old_or_new(fd, name, raw, old, previous_binding, previous_manifest, allow_new=True)
    if existing == raw:
        return
    temporary = '.native-return-' + uuid.uuid4().hex
    stream_fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                        0o600, dir_fd=fd)
    try:
        with os.fdopen(stream_fd, 'wb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        # The private directory and both supervisor locks bound this operation.
        # Re-read before rename; this is not a CAS against hostile same-UID code.
        if _read(fd, name, private=True) != existing:
            raise Refused('native_return_conflict')
        os.replace(temporary, name, src_dir_fd=fd, dst_dir_fd=fd)
        os.fsync(fd)
    finally:
        try:
            os.unlink(temporary, dir_fd=fd)
        except FileNotFoundError:
            pass


def _restage_native(offline, path: Path, *, expected_sha256: str, binding: dict,
                    manifest: dict, metadata_path: Path, previous_binding: dict,
                    previous_manifest: dict, previous_native_sha256: str,
                    previous_seal_path: Path, previous_seal_sha256: str, guard) -> dict:
    _reverse(binding, previous_binding)
    _bound(offline, binding, guard)
    if not isinstance(manifest, dict):
        raise Refused('invalid_native_manifest')
    metadata = read_metadata(metadata_path, expected_sha256=manifest.get('metadata_sha256'),
                             binding=binding)
    _manifest(manifest, metadata['snapshot'], binding)
    # This return deliberately supports the unchanged pending session inventory.
    # Ending/replacing a session or moving a native path needs another contract.
    _manifest(previous_manifest, metadata['snapshot'], previous_binding)
    coordinates = lambda rows: [(r['attempt'], r['task_id'], r['session_id'], r['path']) for r in rows]
    if coordinates(manifest['files']) != coordinates(previous_manifest['files']):
        raise Refused('native_return_scope_mismatch')
    if any(manifest[k] != previous_manifest[k] for k in ('cli_version', binary_pin(binding))):
        raise Refused('native_return_binary_changed')
    old_receipt = _receipt(previous_binding, previous_manifest, previous_native_sha256)
    seal = dict(format='mesh-runner-source-retirement-v1', binding=previous_binding,
                receipt=old_receipt, retired_only=True)
    if _read_private(previous_seal_path, previous_seal_sha256) != _encode(seal):
        raise Refused('retirement_seal_mismatch')
    proof = dict(version=1, capsule_sha256=manifest['metadata_sha256'],
                 previous_seal_sha256=previous_seal_sha256, previous_receipt=old_receipt)
    expected = _receipt(binding, manifest, expected_sha256)
    intent = _json(dict(version=1, metadata_return=proof, receipt=expected))
    decoded = _decode_capsule(path, expected_sha256, binding, manifest)
    root = Path(binding['target']['native_home'])
    _directory(root)
    db = offline.store.db
    db.execute('BEGIN IMMEDIATE')
    try:
        _schema(db)
        _return_schema(db)
        _intent_schema(db)
        row = db.execute('SELECT proof_json FROM lane_transfer_returns WHERE lane=? AND transfer=?',
                         (binding['lane'], binding['transfer'])).fetchone()
        if not row or row['proof_json'] != _json(proof):
            raise Refused('return_receipt_mismatch')
        _verify_staged(offline, metadata, manifest['metadata_sha256'])
        row = db.execute('SELECT proof_json FROM lane_transfer_native_returns WHERE lane=? AND transfer=?',
                         (binding['lane'], binding['transfer'])).fetchone()
        if row and row['proof_json'] != intent:
            raise Refused('native_return_intent_mismatch')
        completed = _prior_receipt(db, expected, required=False) is not None
        if completed:
            if not row:
                raise Refused('native_return_intent_required')
            # A completed retry is verification only, never restoration.
            _verify_files(binding, manifest)
        else:
            # Validate the entire target inventory before persisting an intent
            # or replacing any file, including the last selected old file.
            for new, old, raw in zip(manifest['files'], previous_manifest['files'], decoded):
                with _parent(root, new['path'], private=True) as (fd, name):
                    _old_or_new(fd, name, raw, old, previous_binding, previous_manifest,
                                allow_new=row is not None)
            if row is None:
                db.execute('INSERT INTO lane_transfer_native_returns VALUES (?,?,?)',
                           (binding['lane'], binding['transfer'], intent))
        _bound(offline, binding, guard)
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    if not completed:
        for new, old, raw in zip(manifest['files'], previous_manifest['files'], decoded):
            _bound(offline, binding, guard)
            with _parent(root, new['path'], private=True) as (fd, name):
                _replace(fd, name, raw, old, previous_binding, previous_manifest)
    _bound(offline, binding, guard)
    return _finish_stage(offline, binding, manifest, metadata, expected_sha256, record=True)


def restage_native(offline, path: Path, *, expected_sha256: str, binding: dict,
                   manifest: dict, metadata_path: Path, previous_binding: dict,
                   previous_manifest: dict, previous_native_sha256: str,
                   previous_seal_path: Path, previous_seal_sha256: str) -> dict:
    _reverse(binding, previous_binding)
    guard = WriterLock.claim(writer_anchor(binding, 'target')['path'])
    try:
        return _restage_native(offline, path, expected_sha256=expected_sha256, binding=binding,
            manifest=manifest, metadata_path=metadata_path, previous_binding=previous_binding,
            previous_manifest=previous_manifest, previous_native_sha256=previous_native_sha256,
            previous_seal_path=previous_seal_path, previous_seal_sha256=previous_seal_sha256,
            guard=guard)
    finally:
        guard.close()
