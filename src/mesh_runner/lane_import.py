"""Atomic, fenced metadata staging; never activate a destination lane.

Only code-owned DDL and parameterized row inserts are used. A receipt permits a
read-only retry, never restoration over state that has changed since staging.
Native files and operational quiescence proofs remain outside this primitive.
"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
import sqlite3

from . import auth, work_slots, workspace
from .lane_capsule import bound_profile
from .lane_snapshot import _COLUMNS, _LOCAL_TABLES, _historical_launches, _marks, collect
from .lane_transfer import Refused, _SCHEMA, fence_record
from .store import iso


_TABLES = set(_COLUMNS) - _LOCAL_TABLES
_PK = dict(attempts=['id'], marks=['agent', 'task_id', 'key'], slots=['path'],
           maintenance_windows=['window'], workspace_checkpoints=['owner', 'attempt', 'repo'],
           git_index_requests=['request_id'], checkpoint_compact_failures=['checkpoint'],
           events=[], pool_evictions=[])
_RECEIPT = '_lane_transfer_import:'
# Optional tables normally created lazily by pool operations. Never accept DDL
# from a capsule, and never construct a WorkspacePool through the admission fence.
_GIT_INDEX_REQUESTS_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS git_index_requests ("
    "request_id TEXT PRIMARY KEY, "
    "task TEXT NOT NULL, attempt TEXT NOT NULL, issued INTEGER NOT NULL)"
)
_OPTIONAL = (
    workspace.SCHEMA, _GIT_INDEX_REQUESTS_SCHEMA,
    'CREATE TABLE IF NOT EXISTS workspace_checkpoints ('
    'owner TEXT, attempt TEXT, repo TEXT, checkpoint TEXT, source TEXT, phase TEXT, target TEXT, '
    'PRIMARY KEY(owner,attempt,repo))',
    'CREATE TABLE IF NOT EXISTS pool_evictions (path TEXT, evicted_at TEXT)',
    'CREATE TABLE IF NOT EXISTS checkpoint_compact_failures ('
    'checkpoint TEXT PRIMARY KEY, reason TEXT NOT NULL, failed_at REAL NOT NULL, '
    'final INTEGER NOT NULL DEFAULT 0)',
)


def _json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _equivalent(left: dict, right: dict) -> bool:
    def ordered(snapshot):
        result = dict(snapshot)
        result['tables'] = {name: sorted(_json(row) for row in rows)
                            for name, rows in snapshot['tables'].items()}
        return _json(result)
    return ordered(left) == ordered(right)


def _prepare(document: dict) -> tuple[dict, str, str]:
    binding = document['binding']
    snapshot = copy.deepcopy(document['snapshot'])
    if (set(snapshot) != {'version', 'lane', 'transfer', 'pool_root', 'auth_profiles', 'tables'}
            or set(snapshot['tables']) != _TABLES):
        raise Refused('unsupported_capsule_schema')
    for name, rows in snapshot['tables'].items():
        # A capsule exported before work classes has the same default as a migrated database.
        if name == 'attempts' and isinstance(rows, list) and all(
                isinstance(row, dict) and 'work_class' not in row for row in rows):
            for row in rows:
                row['work_class'] = 'standard'
        if not isinstance(rows, list) or any(
                not isinstance(row, dict) or set(row) != set(_COLUMNS[name]) for row in rows):
            raise Refused('unsupported_capsule_schema')
        for row in rows:
            if any(value is not None and type(value) not in (str, int, float) for value in row.values()):
                raise Refused('invalid_capsule_cell')
    source, target = (bound_profile(binding, side) for side in ('source', 'target'))
    snapshot['auth_profiles'] = [target]
    historical = _historical_launches(binding, snapshot['tables']['attempts'])
    for attempt in snapshot['tables']['attempts']:
        if attempt['work_class'] not in work_slots.CLASSES:
            raise Refused('invalid_capsule_cell')
        # A stopped registry never gives the new owner a path to the old owner's
        # log file or a process-group signal target. Original evidence stays in
        # the capsule. Only an explicitly bound fresh start clears a session ID.
        attempt.update(pid=0, stamp='', log_path='')
        if attempt['state'] == 'waiting' and 'fresh_sessions' in binding:
            attempt.update(harness='codex', session_id='')
    for mark in snapshot['tables']['marks']:
        if mark['task_id'].startswith(auth.PREFIX):
            if mark['task_id'] != auth.PREFIX + source:
                raise Refused('unmapped_auth_profile')
            mark['task_id'] = auth.PREFIX + target
        if mark['agent'] == binding['lane']:
            key, value = mark['key'], mark['value']
            if key == 'auth_unknown' and value not in ('', '{}'):
                raise Refused('unresolved_auth_unknown')
            if key == 'auth_launch' and value and mark['task_id'] not in historical:
                try:
                    launch = json.loads(value)
                    if not isinstance(launch, dict) or launch.get('profile') != source:
                        raise Refused('unmapped_auth_profile')
                    launch['profile'] = target
                    mark['value'] = _json(launch)
                except (ValueError, TypeError):
                    raise Refused('invalid_auth_launch') from None
            elif key.startswith('auth_') and key not in ('auth_launch', 'auth_unknown', 'auth_route_attempt'):
                raise Refused('unknown_lane_auth_state')
    # Validate shared ownership before consulting destination row values. A
    # forged foreign mark must not turn a conflict check into a foreign read.
    marks = snapshot['tables']['marks']
    tasks = ({a['task_id'] for a in snapshot['tables']['attempts']} |
             {m['task_id'] for m in marks if m['agent'] == binding['lane']})
    harnesses = {a['harness'] for a in snapshot['tables']['attempts']}
    if 'fresh_sessions' in binding:
        harnesses.add('agy')
    if _marks(marks, binding['lane'], tasks, {target}, harnesses, historical) != marks:
        raise Refused('capsule_mark_scope_mismatch')
    return snapshot, source, target


def _schema(db) -> None:
    if db.execute("SELECT 1 FROM sqlite_master WHERE type IN ('trigger','view') LIMIT 1").fetchone():
        raise Refused('unsupported_target_schema')
    for statement in _OPTIONAL:
        db.execute(statement)
    db.execute(_SCHEMA)
    for name in sorted(_TABLES):
        columns = list(db.execute(f'PRAGMA table_info("{name}")'))
        if ({r['name'] for r in columns} != set(_COLUMNS[name])
                or [r['name'] for r in sorted(columns, key=lambda r: r['pk']) if r['pk']] != _PK[name]):
            raise Refused('unsupported_target_schema')


def _insert(db, snapshot: dict, lane: str) -> None:
    for name, rows in snapshot['tables'].items():
        columns = _COLUMNS[name]
        keys = _PK[name]
        if not keys:
            # Check the whole incoming scope before inserting: source histories
            # may contain duplicate event rows and must keep their multiplicity.
            column = 'attempt' if name == 'events' else 'path'
            for value in {r[column] for r in rows}:
                if db.execute(f'SELECT 1 FROM "{name}" WHERE "{column}"=? LIMIT 1', (value,)).fetchone():
                    raise Refused('target_row_conflict')
        seen = set()
        for row in rows:
            if keys:
                identity = tuple(row[k] for k in keys)
                if identity in seen:
                    raise Refused('duplicate_capsule_identity')
                seen.add(identity)
                where = ' AND '.join(f'"{k}"=?' for k in keys)
                previous = db.execute(f'SELECT 1 FROM "{name}" WHERE {where}', identity).fetchone()
                if previous is not None:
                    if name == 'marks' and row['agent'] != lane:
                        shared = db.execute(f'SELECT * FROM marks WHERE {where}', identity).fetchone()
                        if dict(shared) == row:
                            continue  # An exact shared restriction is already present.
                    raise Refused('target_row_conflict')
            names = ','.join(f'"{c}"' for c in columns)
            placeholders = ','.join('?' for _ in columns)
            db.execute(f'INSERT INTO "{name}" ({names}) VALUES ({placeholders})',
                       tuple(row[c] for c in columns))


def _metadata_receipt(binding, digest, source_profile, target_profile):
    return dict(version=1, transfer=binding['transfer'], capsule_sha256=digest,
                binding_sha256=hashlib.sha256(_json(binding).encode()).hexdigest(),
                source_profile=source_profile, target_profile=target_profile)


def _verify_staged(offline, document: dict, digest: str, *, phases=('staged',)) -> None:
    """Revalidate existing staged metadata inside the caller's transaction."""
    binding = document['binding']
    expected, source_profile, target_profile = _prepare(document)
    lane, transfer = binding['lane'], binding['transfer']
    receipt = _metadata_receipt(binding, digest, source_profile, target_profile)
    receipt_task = binding['task_ids'][0]
    receipt_key = _RECEIPT + transfer
    store = offline.store
    record = fence_record(store, lane)
    prior = store.mark(lane, receipt_task, receipt_key)
    if (not record or record['transfer'] != transfer or record['phase'] not in phases
            or not prior or prior[0] != _json(receipt)):
        raise Refused('target_staging_required')
    offline._source_ready(lane)
    actual = collect(store, lane, transfer, Path(binding['pool_root']), {target_profile}, binding=binding)
    actual['tables']['marks'] = [r for r in actual['tables']['marks']
                                 if (r['agent'], r['task_id'], r['key']) !=
                                 (lane, receipt_task, receipt_key)]
    if not _equivalent(actual, expected):
        raise Refused('staged_state_changed')


def _stage_metadata(offline, document: dict, digest: str) -> dict:
    binding = document['binding']
    lane, transfer = binding['lane'], binding['transfer']
    expected, source_profile, target_profile = _prepare(document)
    receipt = _metadata_receipt(binding, digest, source_profile, target_profile)
    receipt_task = binding['task_ids'][0]
    receipt_key = _RECEIPT + transfer
    store = offline.store
    db = store.db
    db.execute('BEGIN IMMEDIATE')
    try:
        _schema(db)
        record = fence_record(store, lane)
        prior = store.mark(lane, receipt_task, receipt_key)
        retry = record is not None
        if retry:
            if (record['transfer'] != transfer or record['phase'] != 'staged'
                    or not prior or prior[0] != _json(receipt)):
                raise Refused('different_transfer')
        else:
            if (prior or db.execute('SELECT 1 FROM attempts WHERE agent=? LIMIT 1', (lane,)).fetchone()
                    or db.execute('SELECT 1 FROM marks WHERE agent=? LIMIT 1', (lane,)).fetchone()):
                raise Refused('target_lane_not_empty')
            _insert(db, expected, lane)
            db.execute('INSERT INTO lane_transfers VALUES (?,?,?,?)', (lane, transfer, 'staged', iso()))
        offline._source_ready(lane)
        actual = collect(store, lane, transfer, Path(binding['pool_root']), {target_profile}, binding=binding)
        if retry:
            actual['tables']['marks'] = [r for r in actual['tables']['marks']
                                         if (r['agent'], r['task_id'], r['key']) !=
                                         (lane, receipt_task, receipt_key)]
        if not _equivalent(actual, expected):
            raise Refused('staged_state_changed' if retry else 'capsule_scope_mismatch')
        if not retry:
            store.mark(lane, receipt_task, receipt_key, _json(receipt))
        db.execute('COMMIT')
        return receipt
    except BaseException as exc:
        db.execute('ROLLBACK')
        if isinstance(exc, (sqlite3.IntegrityError, sqlite3.InterfaceError, sqlite3.ProgrammingError,
                            ValueError, TypeError)):
            raise Refused('invalid_capsule_metadata') from None
        raise
