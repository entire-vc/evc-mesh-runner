"""Durably retire the source registry, without enabling a destination writer.

The shared anchor excludes cooperating supervisors only. Operators still must
disable old launchers and reconcile native processes, tools and MCP writers.
A retirement seal is digest-bound bookkeeping, not signed proof of that stop,
account continuity, native compatibility or isolation between operating-system users.
"""
from __future__ import annotations

import base64
import hashlib
from pathlib import Path

from .auth import codex_profile_id
from .lane_capsule import (_current, _publish_private, _read_private, _scope,
                           validate_binding, writer_anchor)
from .lane_native import (_content, _encode, _manifest, _parent, _prior_receipt,
                          _read, _receipt, _RECEIPT_COLUMNS, _RECEIPT_SCHEMA)
from .lane_snapshot import collect
from .lane_transfer import Refused, fence_record
from .lane_writer_lock import WriterLock
from .store import iso


def _bound_source(offline, binding: dict) -> None:
    validate_binding(binding)
    if binding['version'] not in (2, 3):
        raise Refused('writer_lock_binding_required')
    _current(binding['source'])
    if offline.store is None:
        raise Refused('offline_lock_required')
    if str(offline.state_dir) != binding['source']['state_dir']:
        raise Refused('source_state_binding_mismatch')


def _retire(offline, binding: dict, manifest: dict, digest: str, guard) -> dict:
    """Private transaction; public entry always supplies a strict WriterLock.

    Reopen the selected source files and reconstruct the exported bytes under
    the state transaction. Nothing is imported, deleted, signalled or unfenced.
    The private kernel lease used in tests does not establish anchor policy.
    """
    _bound_source(offline, binding)
    if guard.identity() != writer_anchor(binding, 'source'):
        raise Refused('writer_lock_binding_mismatch')
    db = offline.store.db
    db.execute('BEGIN IMMEDIATE')
    try:
        record = fence_record(offline.store, binding['lane'])
        if (not record or record['transfer'] != binding['transfer']
                or record['phase'] not in ('exporting', 'retired')):
            raise Refused('source_fence_required')
        if binding.get('shared_endpoint') == 'target':
            from .lane_return import require_reciprocal_export
            require_reciprocal_export(offline.store, binding)
        offline._source_ready(binding['lane'])
        profile = codex_profile_id({'CODEX_HOME': binding['source']['native_home']},
                                   binding['codex_profile'])
        snapshot = collect(offline.store, binding['lane'], binding['transfer'],
                           Path(binding['pool_root']), {profile})
        _scope(snapshot, binding)
        _manifest(manifest, snapshot)
        expected = _receipt(binding, manifest, digest)
        prior = _prior_receipt(db, expected, required=record['phase'] == 'retired')
        metadata = dict(format='mesh-runner-metadata-capsule-v1', binding=binding, snapshot=snapshot)
        if hashlib.sha256(_encode(metadata)).hexdigest() != manifest['metadata_sha256']:
            raise Refused('native_metadata_binding_mismatch')
        contents = []
        for row in manifest['files']:
            with _parent(Path(binding['source']['native_home']), row['path']) as (fd, name):
                raw = _read(fd, name)
            _content(raw, row, binding, manifest)
            contents.append(base64.b64encode(raw).decode('ascii'))
        native = dict(format='mesh-runner-native-capsule-v1', binding=binding,
                      manifest=manifest, contents=contents)
        if hashlib.sha256(_encode(native)).hexdigest() != digest:
            raise Refused('native_capsule_digest_mismatch')
        _current(binding['source'])
        if guard.identity() != writer_anchor(binding, 'source'):
            raise Refused('writer_lock_binding_mismatch')
        if prior is None:
            db.execute(_RECEIPT_SCHEMA)
            columns = ','.join(_RECEIPT_COLUMNS)
            db.execute(f'INSERT INTO lane_transfer_files ({columns}) VALUES (?,?,?,?,?,?)',
                       tuple(expected[k] for k in _RECEIPT_COLUMNS))
        if record['phase'] != 'retired':
            db.execute('UPDATE lane_transfers SET phase=?,updated_at=? WHERE lane=?',
                       ('retired', iso(), binding['lane']))
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    return dict(format='mesh-runner-source-retirement-v1', binding=binding, receipt=expected,
                retired_only=True)


def _publish_seal(seal: dict, destination: Path) -> str:
    raw = _encode(seal)
    digest = hashlib.sha256(raw).hexdigest()
    try:
        return _publish_private(raw, destination)
    except Refused as exc:
        if str(exc) != 'capsule_exists':
            raise
        # A failed publication never reverses the durable source retirement.
        # Retry can only accept the exact private bytes; it never replaces them.
        if _read_private(destination, digest) != raw:
            raise Refused('retirement_seal_mismatch') from None
        return digest


def retire(offline, binding: dict, *, manifest: dict, expected_native_sha256: str,
           destination: Path) -> dict:
    _bound_source(offline, binding)
    guard = WriterLock.claim(writer_anchor(binding, 'source')['path'])
    try:
        seal = _retire(offline, binding, manifest, expected_native_sha256, guard)
        digest = _publish_seal(seal, destination)
        return dict(version=1, retired_only=True, phase='retired', transfer=binding['transfer'],
                    sha256=digest, native_sha256=expected_native_sha256)
    finally:
        guard.close()
