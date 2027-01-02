"""Scoped registry metadata for an offline handoff, never a shared DB backup.

No native files, credentials, configuration or source-code contents are read.
SQLite schemas are checked against known columns rather than exported as SQL.
This metadata stage cannot admit a writer. Unknown populated tables and
unclassified shared guards refuse preparation.
"""
from __future__ import annotations

import json
from pathlib import Path
import re

from .lane_transfer import Refused
from . import lane_decisions, queue_wait
from .store import Store


_COLUMNS = {
    'attempts': ('id agent task_id title harness state session_id pid log_path workspaces checkout wait '
                 'wake_text turns no_outcome turn_started_at source_read_at stamp leader_done_at mode '
                 'created_at updated_at note queue_order work_class').split(),
    'marks': 'agent task_id key value at'.split(),
    'events': 'at attempt kind detail'.split(),
    'slots': 'path pool attempt state note updated_at'.split(),
    'maintenance_windows': ('window agent task attempt generation pool slot lease state '
                            'opened_at closed_at').split(),
    'workspace_checkpoints': 'owner attempt repo checkpoint source phase target'.split(),
    'git_index_requests': 'request_id task attempt issued'.split(),
    'pool_evictions': 'path evicted_at'.split(),
    'checkpoint_compact_failures': 'checkpoint reason failed_at final'.split(),
    'lane_transfers': 'lane transfer phase updated_at'.split(),
    'lane_transfer_files': ('lane transfer binding_sha256 metadata_sha256 native_sha256 '
                            'manifest_sha256').split(),
    'lane_transfer_admissions': 'lane transfer grant_json'.split(),
    'lane_transfer_returns': 'lane transfer proof_json'.split(),
    'lane_transfer_native_returns': 'lane transfer proof_json'.split(),
}
# Local handoff bookkeeping is schema-checked but never transported as runtime
# state or used as admission authority by an imported capsule.
_LOCAL_TABLES = {'lane_transfers', 'lane_transfer_files', 'lane_transfer_admissions',
                 'lane_transfer_returns', 'lane_transfer_native_returns'}
_GLOBAL = {'*', '_decision', '@merge-on-job', '_task_start_fence'}
_PROFILE = re.compile(r'[0-9a-f]{32}')
_GMAIL_COLUMNS = set((
    'id mailbox predicate_json predicate_hash observer_task resume_agent source_task state '
    'baseline_internal_ms high_water_internal_ms created_at fired_at cancelled_at cancel_reason '
    'last_ok_at last_error_class consec_errors alert_class next_check_at').split())


def _json_object(raw: str, reason: str) -> dict:
    try:
        result = json.loads(raw)
    except (ValueError, TypeError):
        raise Refused(reason) from None
    if not isinstance(result, dict):
        raise Refused(reason)
    return result


def _under(raw: str, parent: Path) -> bool:
    """Lexical retained-path selection, without following a foreign lane's files."""
    path = Path(raw)
    return path.is_absolute() and '..' not in path.parts and path != parent and parent in path.parents


def _runtime(row: dict, profiles: set[str], harnesses: set[str]) -> bool:
    task = row['task_id']
    if task.startswith('_auth_profile_'):
        profile = task.removeprefix('_auth_profile_')
        if not _PROFILE.fullmatch(profile):
            raise Refused('unknown_runtime_guard')
        return profile in profiles
    for prefix in ('_harness_start_', '_harness_upgrade_'):
        if task.startswith(prefix):
            return task.removeprefix(prefix) in harnesses
    if task == '_provider_outage':
        return True
    if task.startswith('_operator_alert_'):
        return False  # Notification deduplication is not admission authority.
    raise Refused('unknown_runtime_guard')


def _historical_launches(binding, attempts):
    """A completed AGY turn is evidence, never a new Codex login."""
    if 'fresh_sessions' not in binding:
        return {}
    from .auth import agy_profile_id

    profile = agy_profile_id({'HOME': binding[binding['shared_endpoint']]['home']})
    return {a['task_id']: (a['id'], a['turns'], profile) for a in attempts
            if a['id'] in binding['fresh_sessions']}


def _marks(rows: list[dict], lane: str, tasks: set[str], profiles: set[str],
           harnesses: set[str], historical: dict) -> list[dict]:
    # Native billing receipts have execution IDs rather than task IDs. Preserve
    # their entire per-execution outbox when its immutable owner is this lane.
    executions = set()
    for row in rows:
        if row['agent'] == '_neurohub_native_usage' and row['key'] == 'tokens':
            receipt = _json_object(row['value'], 'invalid_native_usage_owner')
            if receipt.get('agent') == lane:
                if receipt.get('task_id') not in tasks:
                    raise Refused('unresolved_native_usage_task')
                executions.add(row['task_id'])
    selected = []
    decisions = lane_decisions.scope(rows, lane, tasks)
    for row in rows:
        owner, task, key, value = (row[k] for k in ('agent', 'task_id', 'key', 'value'))
        if owner == lane:
            if key == 'auth_unknown' and value not in ('', '{}'):
                raise Refused('unresolved_auth_unknown')
            if task.startswith('_auth_profile_') and task.removeprefix('_auth_profile_') not in profiles:
                raise Refused('auth_profile_not_selected')
            if key == 'auth_launch' and value:
                launch = _json_object(value, 'invalid_auth_launch')
                if task in historical:
                    if (set(launch) != {'profile', 'attempt', 'turn', 'account'}
                            or type(launch['turn']) is not int or not isinstance(launch['account'], str)
                            or (launch['attempt'], launch['turn'], launch['profile']) != historical[task]):
                        raise Refused('invalid_auth_launch')
                elif launch.get('profile') not in profiles:
                    raise Refused('auth_profile_not_selected')
            selected.append(row)
        elif owner == '_runtime':
            if _runtime(row, profiles, harnesses):
                selected.append(row)
        elif owner == '_decision':
            if (task, key) in decisions:
                selected.append(row)
        elif owner in _GLOBAL:
            if task in tasks:
                # Even a claim by another lane restricts admission of this task;
                # retain it rather than refunding a consumed one-start budget.
                selected.append(row)
        elif owner == '_neurohub_native_usage':
            if task in executions:
                selected.append(row)
        elif owner.startswith(('_', '@')):
            raise Refused('unknown_shared_guard')
        elif task in tasks and value and key in ('prechange_task', 'gate'):
            # Runner consults foreign holders for task-wide PRE-CHANGE. A future
            # handoff must reconcile this dependency explicitly; do not copy a
            # foreign reservation environment or silently clear the restriction.
            raise Refused('foreign_task_guard')
    return selected


def _check_local_state(db, lane, actor_id, tasks, attempts, own_marks):
    """Keep local observer state in place. Only inspect ownership, never mail payloads."""
    from .lane_capsule import _pairs, _uuid

    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='gmail_registration'").fetchone():
        if db.execute("SELECT 1 FROM gmail_registration LIMIT 1").fetchone():
            if not _uuid(actor_id):
                raise Refused('gmail_actor_required')
            if db.execute("SELECT 1 FROM gmail_registration WHERE resume_agent IN (?,?) "
                          "OR observer_task IN (SELECT task_id FROM attempts WHERE agent=? "
                          "UNION SELECT task_id FROM marks WHERE agent=?) "
                          "OR source_task IN (SELECT task_id FROM attempts WHERE agent=? "
                          "UNION SELECT task_id FROM marks WHERE agent=?) "
                          "OR resume_agent='' OR observer_task='' LIMIT 1",
                          (lane, actor_id, lane, lane, lane, lane)).fetchone():
                raise Refused('gmail_lane_dependency')
    for attempt in attempts:
        if attempt['state'] == 'waiting':
            wait = _json_object(attempt['wait'], 'invalid_wait')
            if wait.get('kind') == 'gmail':
                raise Refused('gmail_lane_dependency')
            if wait.get('kind') == 'queue':
                raise Refused('queue_lane_dependency')
    if any(row['key'].startswith(queue_wait.PREFIX) for row in own_marks):
        raise Refused('queue_lane_dependency')
    for row in db.execute("SELECT task_id,key,value FROM marks WHERE agent='__runner__'"):
        if (row['task_id'], row['key']) != ('__queue__', 'manifest'):
            raise Refused('unknown_shared_guard')
        try:
            value = json.loads(row['value'], object_pairs_hook=_pairs)
            requests = queue_wait.manifest_requests(value)
            if (value['terminal'] != sorted(value['terminal'])
                    or requests != sorted(requests, key=lambda req: req['generation_id'])):
                raise ValueError
        except (Refused, KeyError, ValueError, TypeError, AttributeError, OverflowError):
            raise Refused('unknown_shared_guard') from None
        if any(req['task_id'] in tasks for req in requests):
            raise Refused('queue_lane_dependency')


def collect(store: Store, lane: str, transfer: str, pool_root: Path,
            auth_profiles: set[str], *, binding=None) -> dict:
    """Caller holds the offline lock and an IMMEDIATE SQLite transaction."""
    root = Path(pool_root)
    if not root.is_absolute() or root != root.resolve(strict=True) or not root.is_dir():
        raise Refused('canonical_pool_required')
    if not isinstance(auth_profiles, set) or any(
            not isinstance(p, str) or not _PROFILE.fullmatch(p) for p in auth_profiles):
        raise Refused('invalid_auth_profiles')
    db = store.db
    tables = {}
    # Names come from SQLite's catalog. Quote them even on the refusal path;
    # never execute schema or SQL supplied by a transfer document.
    for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
        name = row['name']
        quoted = '"' + name.replace('"', '""') + '"'
        if name == 'gmail_registration':
            if {c['name'] for c in db.execute(f'PRAGMA table_info({quoted})')} != _GMAIL_COLUMNS:
                raise Refused('unsupported_state_schema')
            continue
        if name not in _COLUMNS:
            if db.execute(f'SELECT 1 FROM {quoted} LIMIT 1').fetchone():
                raise Refused('unknown_state_table')
            continue
        columns = [c['name'] for c in db.execute(f'PRAGMA table_info({quoted})')]
        if set(columns) != set(_COLUMNS[name]):
            raise Refused('unsupported_state_schema')
        tables[name] = quoted

    def rows(name: str, where: str, args: tuple) -> list[dict]:
        if name not in tables:
            return []
        columns = ','.join('"' + c + '"' for c in _COLUMNS[name])
        return [dict(r) for r in db.execute(
            f'SELECT {columns} FROM {tables[name]} WHERE {where} ORDER BY rowid', args)]

    # Scope in SQL, before reading values. In particular do not load a foreign
    # attempt's checkout, wait, log path, or a foreign gate environment into the
    # snapshot process just to filter it out again in Python.
    attempts = rows('attempts', 'agent=?', (lane,))
    ids = {a['id'] for a in attempts}
    own_marks = rows('marks', 'agent=?', (lane,))
    tasks = {a['task_id'] for a in attempts} | {m['task_id'] for m in own_marks}
    harnesses = {a['harness'] for a in attempts}
    binding = binding or {}
    _check_local_state(db, lane, binding.get('actor_id'), tasks, attempts, own_marks)
    if binding.get('fresh_sessions'):
        harnesses.update(('codex', 'agy'))
    own_task = ('task_id IN (SELECT task_id FROM attempts WHERE agent=? '
                'UNION SELECT task_id FROM marks WHERE agent=?)')
    own_attempt = 'attempt IN (SELECT id FROM attempts WHERE agent=?)'
    known_owners = {lane, '_runtime', '_neurohub_native_usage', '__runner__'} | _GLOBAL
    for row in db.execute("SELECT DISTINCT agent FROM marks WHERE substr(agent,1,1) IN ('_','@')"):
        if row['agent'] not in known_owners:
            raise Refused('unknown_shared_guard')
    if db.execute(
            "SELECT 1 FROM marks WHERE agent NOT IN (?,?,?,?) AND " + own_task +
            " AND key IN ('prechange_task','gate') AND value NOT IN ('','{}') LIMIT 1",
            (lane, '*', '_runtime', '_task_start_fence', lane, lane)).fetchone():
        raise Refused('foreign_task_guard')
    marks = list(own_marks)
    for owner in sorted(_GLOBAL - {'_decision'}):
        marks.extend(rows('marks', 'agent=? AND ' + own_task, (owner, lane, lane)))
    marks.extend(lane_decisions.collect(db, lane, tasks))
    for row in db.execute("SELECT DISTINCT task_id FROM marks WHERE agent='_runtime' ORDER BY task_id"):
        if _runtime(row, auth_profiles, harnesses):
            marks.extend(rows('marks', "agent='_runtime' AND task_id=?", (row['task_id'],)))
    # These are typed usage reports, not reservation or credential carriers.
    # Refuse malformed ownership instead of guessing that it belongs elsewhere.
    if db.execute("SELECT 1 FROM marks WHERE agent='_neurohub_native_usage' AND key='tokens' "
                  "AND NOT coalesce(CASE WHEN json_valid(value) THEN "
                  "json_type(value)='object' AND json_type(value,'$.agent')='text' "
                  "AND json_type(value,'$.task_id')='text' "
                  "AND length(json_extract(value,'$.agent'))>0 "
                  "AND length(json_extract(value,'$.task_id'))>0 ELSE 0 END,0) LIMIT 1").fetchone():
        raise Refused('invalid_native_usage_owner')
    if db.execute("SELECT 1 FROM marks AS m WHERE m.agent='_neurohub_native_usage' AND "
                  "(m.key NOT IN ('tokens','tokens_sent') OR NOT EXISTS "
                  "(SELECT 1 FROM marks AS t WHERE t.agent=m.agent AND t.task_id=m.task_id "
                  "AND t.key='tokens')) LIMIT 1").fetchone():
        raise Refused('unknown_native_usage_dependency')
    receipts = rows('marks', "agent='_neurohub_native_usage' AND key='tokens' AND "
                    "json_extract(value,'$.agent')=?", (lane,))
    for receipt in receipts:
        marks.extend(rows('marks', "agent='_neurohub_native_usage' AND task_id=?", (receipt['task_id'],)))

    prefix = lane + '/'
    slots = rows('slots', 'substr(pool,1,?)=?', (len(prefix), prefix))
    for slot in slots:
        if not _under(slot['path'], root / lane) or slot['attempt'] and slot['attempt'] not in ids:
            raise Refused('slot_owner_mismatch')
    for slot in rows('slots', own_attempt, (lane,)):
        if slot['attempt'] in ids and slot not in slots:
            raise Refused('foreign_slot_dependency')
    checkpoints = rows('workspace_checkpoints', 'owner=?', (lane,))
    if rows('workspace_checkpoints', own_attempt + ' AND owner!=?', (lane, lane)):
        raise Refused('foreign_checkpoint_dependency')
    for checkpoint in checkpoints:
        if (checkpoint['attempt'] not in ids or not _under(
                checkpoint['checkpoint'], root / 'checkpoints' / lane)):
            raise Refused('checkpoint_owner_mismatch')
    selected = dict(
        attempts=attempts,
        marks=_marks(marks, lane, tasks, auth_profiles, harnesses, _historical_launches(binding, attempts)),
        events=rows('events', own_attempt, (lane,)),
        slots=slots,
        workspace_checkpoints=checkpoints,
        maintenance_windows=rows('maintenance_windows', 'agent=?', (lane,)),
        git_index_requests=rows('git_index_requests', own_attempt, (lane,)),
        pool_evictions=rows('pool_evictions', 'substr(path,1,?)=?',
                            (len(str(root / lane) + '/'), str(root / lane) + '/')),
        checkpoint_compact_failures=rows('checkpoint_compact_failures', 'substr(checkpoint,1,?)=?',
                                        (len(str(root / 'checkpoints' / lane) + '/'),
                                         str(root / 'checkpoints' / lane) + '/')),
    )
    return dict(version=1, lane=lane, transfer=transfer, pool_root=str(root),
                auth_profiles=sorted(auth_profiles), tables=selected)
