"""Bound target admission, without OS provisioning or native stop authority.

An owner supplies an independently reviewed source-retirement digest. This
module checks exact bookkeeping and selected bytes; it cannot authenticate that
owner, inspect credentials, prove complete quiescence or test native compatibility.
Those operational gates must precede activation. Old releases remain unsupported.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from . import config_receipt, runtime_identity
from .adapters.agy import gemini_dir
from .lane_capsule import (_constant, _current, _directory, _hex, _pairs,
                           _read_private, _uuid, read_metadata, validate_binding, writer_anchor)
from .lane_import import _verify_staged
from .lane_native import (_encode, _manifest, _prior_receipt, _receipt,
                          _RECEIPT_COLUMNS, _verify_files)
from .lane_transfer import Refused, _owned_file, fence_record
from .lane_writer_lock import WriterLock, _no_acl
from .store import iso


_SCHEMA = '''CREATE TABLE IF NOT EXISTS lane_transfer_admissions (
    lane TEXT PRIMARY KEY, transfer TEXT NOT NULL, grant_json TEXT NOT NULL
)'''


def _json(raw):
    if not isinstance(raw, (str, bytes)) or len(raw) > 1024 * 1024:
        raise Refused('invalid_admission_record')
    try:
        return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Refused('invalid_admission_record') from None


def _target_binding(binding: dict) -> None:
    validate_binding(binding)
    if binding['version'] not in (2, 3):
        raise Refused('writer_lock_binding_required')
    source, target = binding['source'], binding['target']
    a, b = Path(source['home']), Path(target['home'])
    if (source['uid'] == target['uid'] or a.is_relative_to(b) or b.is_relative_to(a)):
        raise Refused('distinct_target_identity_required')
    _current(target)
    directories = ('state_dir', 'native_home') if binding.get('shared_endpoint') == 'target' else (
        'home', 'state_dir', 'native_home')
    for key in directories:
        path = Path(target[key])
        _directory(path)
        _no_acl(path)
    if binding.get('shared_endpoint') == 'source':
        for key in ('cwd', 'pool_root'):
            path = Path(binding[key])
            _directory(path)
            _no_acl(path)


def _state(store, binding: dict) -> None:
    path = Path(binding['target']['state_dir']) / 'runner.sqlite'
    if store.path != path or store.path.resolve() != path:
        raise Refused('target_state_binding_mismatch')
    _owned_file(path)
    _no_acl(path)


def _prior_grant(store, lane: str) -> dict | None:
    db = store.db
    found = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                       "AND name='lane_transfer_admissions'").fetchone()
    if not found:
        return None
    columns = list(db.execute('PRAGMA table_info(lane_transfer_admissions)'))
    if (set(r['name'] for r in columns) != {'lane', 'transfer', 'grant_json'}
            or [r['name'] for r in columns if r['pk']] != ['lane']
            or db.execute("SELECT 1 FROM sqlite_master WHERE tbl_name='lane_transfer_admissions' "
                          "AND type='trigger' LIMIT 1").fetchone()):
        raise Refused('unsupported_admission_schema')
    row = db.execute('SELECT * FROM lane_transfer_admissions WHERE lane=?', (lane,)).fetchone()
    if row is None:
        return None
    grant = _json(row['grant_json'])
    fields = {'version', 'binding', 'receipt', 'source_seal_sha256'}
    if (not isinstance(grant, dict) or type(grant.get('version')) is not int
            or grant['version'] not in (1, 2)
            or set(grant) != (fields | {'sessions'} if grant['version'] == 2 else fields)
            or not _hex(grant['source_seal_sha256'], 64)):
        raise Refused('invalid_admission_record')
    binding, receipt = grant['binding'], grant['receipt']
    _target_binding(binding)
    if binding['harness'] == 'agy':
        sessions = grant.get('sessions')
        if (not isinstance(sessions, dict) or not sessions
                or any(not _uuid(attempt) or not isinstance(row, list) or len(row) != 2
                       or row[0] not in binding['task_ids'] or not _uuid(row[1])
                       for attempt, row in sessions.items())
                or sorted({row[0] for row in sessions.values()}) != binding['task_ids']):
            raise Refused('invalid_admission_record')
    elif grant['version'] != 1:
        raise Refused('invalid_admission_record')
    if (binding['lane'] != lane or binding['transfer'] != row['transfer']
            or not isinstance(receipt, dict) or set(receipt) != set(_RECEIPT_COLUMNS)
            or receipt['lane'] != lane or receipt['transfer'] != row['transfer']
            or any(not _hex(receipt[k], 64) for k in _RECEIPT_COLUMNS[2:])
            or receipt['binding_sha256'] != hashlib.sha256(_encode(binding)).hexdigest()):
        raise Refused('invalid_admission_record')
    _state(store, binding)
    _prior_receipt(db, receipt, required=True)
    return grant


def _active_grant(store, lane: str) -> dict | None:
    record = fence_record(store, lane)
    if record is None:
        # A detached grant must not silently become an unfenced legacy lane.
        if _prior_grant(store, lane) is not None:
            raise Refused('admission_fence_required')
        return None
    if record['phase'] != 'active':
        raise Refused('lane_fenced')
    grant = _prior_grant(store, lane)
    if grant is None or grant['binding']['transfer'] != record['transfer']:
        raise Refused('admission_record_required')
    return grant


def _active(store, lane: str) -> dict | None:
    grant = _active_grant(store, lane)
    return grant['binding'] if grant else None


def preflight(store, cfg, agent) -> str | None:
    """Validate before environment helpers and return the admitted Mesh actor pin."""
    binding = _active(store, agent.name)
    if binding is None:
        return
    target, source = binding['target'], binding['source']
    pin = cfg.runtime_identity
    if binding.get('shared_endpoint') == 'target':
        matches = [a for a in cfg.agents if a.name == agent.name]
        inventory_matches = pin is None and len(matches) == 1 and matches[0] is agent
    else:
        inventory_matches = (len(cfg.agents) == 1 and cfg.agents[0] is agent and pin is not None
                             and (pin.uid, pin.gid, list(pin.groups), pin.home, pin.source_uid)
                             == (target['uid'], target['gid'], target['groups'], target['home'], source['uid']))
    if binding['harness'] == 'agy':
        override_flags = {'--continue', '-c', '--conversation', '--resume', '-r',
                          '--server', '--remote-agent', '--remote-control',
                          '--app-data-dir', '--app_data_dir', '--gemini-dir', '--gemini_dir'}
        if ('--no-server' not in agent.args
                or any(arg.split('=', 1)[0] in override_flags or arg.startswith('--no-server=')
                       for arg in agent.args)):
            raise Refused('admission_agy_route_mismatch')
    if (not inventory_matches or str(cfg.state_dir) != target['state_dir']
            or str(cfg.pool_root) != binding['pool_root']
            or str(agent.profile_dir) != binding['cwd']
            or agent.profile_dir.resolve() != Path(binding['cwd'])
            or agent.harness != binding['harness']
            or (agent.launch_mode or cfg.launch_mode) != binding['launch_mode']
            or agent.codex_profile != binding['codex_profile']
            or str(agent.writer_lock) != writer_anchor(binding, 'target')['path']
            or agent.alt or agent.task_route_harnesses or agent.api_optin or agent.chat
            or config_receipt.digest(cfg) != target['config_sha256']):
        raise Refused('admission_config_mismatch')
    try:
        runtime_identity.check(pin, os.environ)
        check_env(store, agent.name, os.environ)
        check_env(store, agent.name, {
            key: agent.env.get(key, os.environ.get(key)) for key in
            ('HOME', 'CODEX_HOME', 'AGY_HOME', 'ANTIGRAVITY_GEMINI_DIR', 'ANTIGRAVITY_APP_DATA_DIR')})
    except ValueError:
        raise Refused('admission_identity_mismatch') from None
    return binding.get('actor_id')


def check(store, lane: str, *, writer_lock, pool_root) -> None:
    binding = _active(store, lane)
    if binding is None:
        return
    if not isinstance(writer_lock, WriterLock):
        raise Refused('admission_writer_lock_required')
    if writer_lock.identity() != writer_anchor(binding, 'target'):
        raise Refused('writer_lock_binding_mismatch')
    if pool_root is None or str(pool_root) != binding['pool_root']:
        raise Refused('admission_pool_mismatch')


def agy_resume_binding(store, attempt) -> tuple[dict, list] | None:
    if attempt.harness == 'agy':
        grant = _active_grant(store, attempt.agent)
        if grant and attempt.id in grant.get('sessions', {}):
            return grant['binding'], grant['sessions'][attempt.id]
    return None


def check_env(store, lane: str, env) -> None:
    binding = _active(store, lane)
    if binding is None:
        return
    target = binding['target']
    home = env.get('HOME')
    if binding['harness'] == 'agy':
        if env.get('ANTIGRAVITY_GEMINI_DIR') or env.get('ANTIGRAVITY_APP_DATA_DIR'):
            raise Refused('admission_native_home_mismatch')
        native = str(gemini_dir(env))
    else:
        native = env.get('CODEX_HOME') or str(Path(target['home']) / '.codex')
    if (home != target['home'] or native != target['native_home']
            or Path(native).resolve() != Path(target['native_home'])):
        raise Refused('admission_native_home_mismatch')


def _activate(offline, *, binding: dict, manifest: dict, metadata_path: Path,
              native_sha256: str, source_seal_path: Path, source_seal_sha256: str, guard) -> dict:
    """Private atomic core; public entry supplies a strict protected WriterLock."""
    _target_binding(binding)
    if offline.store is None:
        raise Refused('offline_lock_required')
    _state(offline.store, binding)
    if guard.identity() != writer_anchor(binding, 'target'):
        raise Refused('writer_lock_binding_mismatch')
    document = read_metadata(metadata_path, expected_sha256=manifest['metadata_sha256'], binding=binding)
    _manifest(manifest, document['snapshot'], binding)
    expected = _receipt(binding, manifest, native_sha256)
    seal = _json(_read_private(source_seal_path, source_seal_sha256))
    if (not isinstance(seal, dict) or seal.get('retired_only') is not True
            or seal != dict(format='mesh-runner-source-retirement-v1', binding=binding,
                            receipt=expected, retired_only=True)):
        raise Refused('source_retirement_seal_mismatch')
    grant = dict(version=1, binding=binding, receipt=expected, source_seal_sha256=source_seal_sha256)
    if binding['harness'] == 'agy':
        grant.update(version=2, sessions={row['attempt']: [row['task_id'], row['session_id']]
                                         for row in manifest['files']})
    db = offline.store.db
    db.execute('BEGIN IMMEDIATE')
    try:
        record = fence_record(offline.store, binding['lane'])
        if (not record or record['transfer'] != binding['transfer']
                or record['phase'] not in ('staged', 'active')):
            raise Refused('target_staging_required')
        prior = _prior_grant(offline.store, binding['lane'])
        if (prior is not None and prior != grant) or (record['phase'] == 'active' and prior is None):
            raise Refused('admission_record_mismatch')
        _prior_receipt(db, expected, required=True)
        _verify_staged(offline, document, manifest['metadata_sha256'], phases=('staged', 'active'))
        _verify_files(binding, manifest)
        _target_binding(binding)
        if guard.identity() != writer_anchor(binding, 'target'):
            raise Refused('writer_lock_binding_mismatch')
        if prior is None:
            db.execute(_SCHEMA)
            db.execute('INSERT INTO lane_transfer_admissions VALUES (?,?,?)',
                       (binding['lane'], binding['transfer'], _encode(grant).decode()))
        if record['phase'] != 'active':
            db.execute('UPDATE lane_transfers SET phase=?,updated_at=? WHERE lane=?',
                       ('active', iso(), binding['lane']))
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    return dict(version=1, phase='active', transfer=binding['transfer'],
                source_seal_sha256=source_seal_sha256)


def activate(offline, *, binding: dict, manifest: dict, metadata_path: Path,
             native_sha256: str, source_seal_path: Path, source_seal_sha256: str) -> dict:
    _target_binding(binding)
    guard = WriterLock.claim(writer_anchor(binding, 'target')['path'])
    try:
        return _activate(offline, binding=binding, manifest=manifest, metadata_path=metadata_path,
            native_sha256=native_sha256, source_seal_path=source_seal_path,
            source_seal_sha256=source_seal_sha256, guard=guard)
    finally:
        guard.close()
