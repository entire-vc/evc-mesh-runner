"""Return scoped metadata to an unchanged retired source, still fenced.

This operation is not native transport, writer admission or an operational
rollback. It never restores a shared database or overwrites shared restrictions.
The previous retirement seal is an owner assertion, not a signature or proof of
native stop. Both endpoints still require the separately reviewed owner flow.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3

from .lane_capsule import _current, _pairs, _read_private, _scope, read_metadata, validate_binding, writer_anchor
from .lane_import import (_PK, _RECEIPT, _equivalent, _insert, _json, _metadata_receipt,
                          _prepare, _schema, _verify_staged)
from .lane_native import _encode, _receipt
from .lane_retire import _bound_source, _retire
from .lane_snapshot import _COLUMNS, collect
from .lane_transfer import Refused, fence_record
from .lane_writer_lock import WriterLock
from .store import iso


_SCHEMA = ('CREATE TABLE IF NOT EXISTS lane_transfer_returns ('
           'lane TEXT NOT NULL, transfer TEXT NOT NULL, proof_json TEXT NOT NULL, '
           'PRIMARY KEY(lane,transfer))')


def _reverse(binding: dict, previous: dict) -> None:
    validate_binding(binding)
    validate_binding(previous)
    if binding['version'] not in (2, 3) or previous['version'] != binding['version']:
        raise Refused('writer_lock_binding_required')
    # A reviewed receiving config may differ from the old shared config. Every
    # identity/path coordinate and the actual outgoing config remain pinned.
    same = set(binding) - {'transfer', 'source', 'target'}
    if binding['version'] == 3:
        same -= {'writer_locks', 'shared_endpoint'}
        if (binding['shared_endpoint'] == previous['shared_endpoint']
                or writer_anchor(binding, 'source') != writer_anchor(previous, 'target')
                or writer_anchor(binding, 'target') != writer_anchor(previous, 'source')):
            raise Refused('return_binding_mismatch')
    target = dict(binding['target'], config_sha256=previous['source']['config_sha256'])
    if (set(binding) != set(previous) or binding['transfer'] == previous['transfer']
            or any(binding[k] != previous[k] for k in same)
            or binding['source'] != previous['target'] or target != previous['source']):
        raise Refused('return_binding_mismatch')


def _export_receipt(binding: dict, previous: dict) -> tuple[str, str]:
    return '_lane_transfer_export:' + binding['transfer'], _json(dict(version=1,
        binding_sha256=hashlib.sha256(_encode(binding)).hexdigest(),
        previous_binding_sha256=hashlib.sha256(_encode(previous)).hexdigest()))


def require_reciprocal_export(store, binding: dict) -> None:
    from .lane_admission import _prior_grant

    grant = _prior_grant(store, binding['lane'])
    if grant is None:
        raise Refused('active_export_source_required')
    previous = grant['binding']
    _reverse(binding, previous)
    key, receipt = _export_receipt(binding, previous)
    mark = store.mark(binding['lane'], binding['task_ids'][0], key)
    if mark is None or mark[0] != receipt:
        raise Refused('export_receipt_mismatch')


def _fence_active(offline, binding: dict, previous_binding: dict, guard) -> dict:
    """Close a quiescent admitted lane for its next export, without admission.

    Previous admission and native receipts remain immutable. The new receipt
    binds the full next contract even on retry; neither a fresh transfer UUID
    nor an unchanged old grant alone authorizes another export round.
    """
    from .lane_admission import _active, _prior_grant
    _reverse(binding, previous_binding)
    _bound_source(offline, binding)
    if guard.identity() != writer_anchor(binding, 'source'):
        raise Refused('writer_lock_binding_mismatch')
    store, lane = offline.store, binding['lane']
    db, transfer = store.db, binding['transfer']
    key, receipt = _export_receipt(binding, previous_binding)
    db.execute('BEGIN IMMEDIATE')
    try:
        _schema(db)
        record = fence_record(store, lane)
        if record and record['phase'] == 'exporting' and record['transfer'] == transfer:
            prior = _prior_grant(store, lane)
            mark = store.mark(lane, binding['task_ids'][0], key)
            if (prior is None or prior['binding'] != previous_binding
                    or mark is None or mark[0] != receipt):
                raise Refused('export_receipt_mismatch')
        else:
            if (not record or record['phase'] != 'active'
                    or record['transfer'] != previous_binding['transfer']):
                raise Refused('active_export_source_required')
            if _active(store, lane) != previous_binding:
                raise Refused('export_admission_mismatch')
            if store.mark(lane, binding['task_ids'][0], key) is not None:
                raise Refused('export_receipt_mismatch')
            offline._source_ready(lane)
            if 'fresh_sessions' in binding:
                # Once a wait has fired, this contract cannot restore the old session.
                offline._check_export_scope(binding)
            store.mark(lane, binding['task_ids'][0], key, receipt)
            db.execute('UPDATE lane_transfers SET transfer=?,phase=?,updated_at=? WHERE lane=?',
                       (transfer, 'exporting', iso(), lane))
        offline._source_ready(lane)
        _bound_source(offline, binding)
        if guard.identity() != writer_anchor(binding, 'source'):
            raise Refused('writer_lock_binding_mismatch')
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    return dict(version=1, phase='exporting', fenced_only=True, transfer=transfer)


def fence_active(offline, binding: dict, previous_binding: dict) -> dict:
    _reverse(binding, previous_binding)
    guard = WriterLock.claim(writer_anchor(binding, 'source')['path'])
    try:
        return _fence_active(offline, binding, previous_binding, guard)
    finally:
        guard.close()


def _baseline(offline, binding: dict, manifest: dict) -> dict:
    offline._source_ready(binding['lane'])
    snapshot = offline._check_export_scope(binding)
    raw = _encode(dict(format='mesh-runner-metadata-capsule-v1', binding=binding, snapshot=snapshot))
    if hashlib.sha256(raw).hexdigest() != manifest['metadata_sha256']:
        raise Refused('native_metadata_binding_mismatch')
    return snapshot


def _same_wait(previous: str, incoming: str) -> bool:
    if previous == incoming:
        return True
    # An idle card poll initializes the consecutive-error counter even when
    # the edge and its target have not changed. Keep the observed row on return.
    before = json.loads(previous, object_pairs_hook=_pairs)
    after = json.loads(incoming, object_pairs_hook=_pairs)
    return (isinstance(before, dict) and before.get('kind') == 'card' and 'errors' not in before
            and _json(after) == _json(dict(before, errors=0)))


def _continuity(previous: dict, incoming: dict, fresh_sessions=None) -> None:
    new = {r['id']: r for r in incoming['tables']['attempts']}
    if len(new) != len(incoming['tables']['attempts']):
        raise Refused('duplicate_capsule_identity')
    for row in previous['tables']['attempts']:
        replacement = new.get(row['id'])
        if replacement is None or any(replacement[k] != row[k] for k in ('agent', 'task_id')):
            raise Refused('return_session_changed')
        if fresh_sessions and row['id'] in fresh_sessions:
            if (row['harness'] != 'agy' or row['session_id'] != fresh_sessions[row['id']]
                    or replacement['harness'] != 'codex' or replacement['session_id'] != ''
                    or any(replacement[k] != row[k] for k in ('state', 'turns', 'wake_text'))
                    or not _same_wait(row['wait'], replacement['wait'])):
                raise Refused('return_session_changed')
        elif any(replacement[k] != row[k] for k in ('harness', 'session_id')):
            raise Refused('return_session_changed')
        if replacement['work_class'] != row.get('work_class', 'standard'):
            raise Refused('return_session_changed')
        if json.loads(replacement['workspaces'] or '[]') != json.loads(row['workspaces'] or '[]'):
            raise Refused('return_lease_changed')
    slots = {r['path']: r for r in incoming['tables']['slots']}
    for row in previous['tables']['slots']:
        if not row['attempt']:
            continue
        replacement = slots.get(row['path'])
        if (replacement is None or any(replacement[k] != row[k] for k in ('pool', 'attempt'))
                or replacement['state'] not in ('leased', 'held')):
            raise Refused('return_lease_changed')


def _delete_owned(db, snapshot: dict, lane: str) -> None:
    # Only identities in the authenticated old snapshot may be removed. Its
    # typed decision outboxes have already passed lane ownership/reference
    # validation; the reciprocal snapshot carries their current progress,
    # including normal closure/expiry. All shared restrictions and immutable
    # usage receipts remain in place for exact conflict checking by _insert.
    tables = snapshot['tables']
    for name in sorted(tables, key=lambda n: n == 'attempts'):
        for row in tables[name]:
            if name == 'marks' and row['agent'] != lane:
                if (row['agent'] != '_decision' or row['key'] not in
                        ('decision_request', 'decision_recent', 'close_blocked_human')):
                    continue
            keys = _PK[name] or (['attempt'] if name == 'events' else ['path'])
            where = ' AND '.join(f'"{k}"=?' for k in keys)
            db.execute(f'DELETE FROM "{name}" WHERE {where}', tuple(row[k] for k in keys))


def _return_schema(db) -> None:
    db.execute(_SCHEMA)
    columns = list(db.execute('PRAGMA table_info(lane_transfer_returns)'))
    if (set(r['name'] for r in columns) != set(_COLUMNS['lane_transfer_returns'])
            or [r['name'] for r in sorted(columns, key=lambda r: r['pk']) if r['pk']]
            != ['lane', 'transfer']):
        raise Refused('unsupported_target_schema')


def _restage(offline, document: dict, digest: str, *, previous_binding: dict,
             previous_manifest: dict, previous_native_sha256: str,
             previous_seal_path: Path, previous_seal_sha256: str, guard) -> dict:
    """Private transaction core; the public entry requires a strict WriterLock.

    Same-UID tests may exercise this core with a private kernel lease; they do
    not prove the protected-anchor policy or isolation between users.
    """
    binding = document['binding']
    _reverse(binding, previous_binding)
    _current(binding['target'])
    if offline.store is None:
        raise Refused('offline_lock_required')
    if str(offline.state_dir) != binding['target']['state_dir']:
        raise Refused('target_state_binding_mismatch')
    if guard.identity() != writer_anchor(binding, 'target'):
        raise Refused('writer_lock_binding_mismatch')
    _scope(document['snapshot'], binding)
    expected, source_profile, target_profile = _prepare(document)
    old_receipt = _receipt(previous_binding, previous_manifest, previous_native_sha256)
    expected_seal = dict(format='mesh-runner-source-retirement-v1', binding=previous_binding,
                         receipt=old_receipt, retired_only=True)
    if _read_private(previous_seal_path, previous_seal_sha256) != _encode(expected_seal):
        raise Refused('retirement_seal_mismatch')
    proof = dict(version=1, capsule_sha256=digest, previous_seal_sha256=previous_seal_sha256,
                 previous_receipt=old_receipt)
    proof_json = _json(proof)
    lane, transfer = binding['lane'], binding['transfer']
    store, db = offline.store, offline.store.db
    record = fence_record(store, lane)
    retry = bool(record and record['transfer'] == transfer and record['phase'] == 'staged')
    if not retry:
        if (not record or record['transfer'] != previous_binding['transfer']
                or record['phase'] != 'retired'):
            raise Refused('retired_return_target_required')
        # Reopen old native files and authenticate the previous complete export
        # before any scoped replacement. This does not rewrite a native file.
        if _retire(offline, previous_binding, previous_manifest,
                   previous_native_sha256, guard) != expected_seal:
            raise Refused('retirement_seal_mismatch')
    receipt = _metadata_receipt(binding, digest, source_profile, target_profile)
    db.execute('BEGIN IMMEDIATE')
    try:
        _schema(db)
        _return_schema(db)
        record = fence_record(store, lane)
        prior = db.execute('SELECT proof_json FROM lane_transfer_returns WHERE lane=? AND transfer=?',
                           (lane, transfer)).fetchone()
        if retry:
            if not prior or prior['proof_json'] != proof_json:
                raise Refused('return_receipt_mismatch')
            _verify_staged(offline, document, digest)
        else:
            if (not record or record['transfer'] != previous_binding['transfer']
                    or record['phase'] != 'retired' or prior):
                raise Refused('retired_return_target_required')
            old = _baseline(offline, previous_binding, previous_manifest)
            _continuity(old, expected, binding.get('fresh_sessions'))
            _delete_owned(db, old, lane)
            _insert(db, expected, lane)
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                          "AND name='lane_transfer_admissions'").fetchone():
                db.execute('DELETE FROM lane_transfer_admissions WHERE lane=?', (lane,))
            db.execute('UPDATE lane_transfers SET transfer=?,phase=?,updated_at=? WHERE lane=?',
                       (transfer, 'staged', iso(), lane))
            offline._source_ready(lane)
            actual = collect(store, lane, transfer, Path(binding['pool_root']), {target_profile}, binding=binding)
            if not _equivalent(actual, expected):
                raise Refused('capsule_scope_mismatch')
            store.mark(lane, binding['task_ids'][0], _RECEIPT + transfer, _json(receipt))
            db.execute('INSERT INTO lane_transfer_returns VALUES (?,?,?)', (lane, transfer, proof_json))
        _current(binding['target'])
        if guard.identity() != writer_anchor(binding, 'target'):
            raise Refused('writer_lock_binding_mismatch')
        db.execute('COMMIT')
    except BaseException as exc:
        db.execute('ROLLBACK')
        if isinstance(exc, (sqlite3.IntegrityError, sqlite3.InterfaceError, sqlite3.ProgrammingError,
                            ValueError, TypeError)):
            raise Refused('invalid_capsule_metadata') from None
        raise
    return dict(version=1, phase='staged', metadata_only=True, transfer=transfer,
                metadata_sha256=digest)


def restage(offline, path: Path, *, expected_sha256: str, binding: dict,
            previous_binding: dict, previous_manifest: dict, previous_native_sha256: str,
            previous_seal_path: Path, previous_seal_sha256: str) -> dict:
    _reverse(binding, previous_binding)
    document = read_metadata(path, expected_sha256=expected_sha256, binding=binding)
    guard = WriterLock.claim(writer_anchor(binding, 'target')['path'])
    try:
        return _restage(offline, document, expected_sha256, previous_binding=previous_binding,
            previous_manifest=previous_manifest, previous_native_sha256=previous_native_sha256,
            previous_seal_path=previous_seal_path, previous_seal_sha256=previous_seal_sha256,
            guard=guard)
    finally:
        guard.close()
