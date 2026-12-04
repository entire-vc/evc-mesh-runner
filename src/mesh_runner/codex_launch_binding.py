"""Bounded, value-free native launch archive reader.

This module does not collect launch facts or reconstruct them from private delivery
journals, marks, configuration, process state or native history. In particular,
installing this reader cannot manufacture historical native-exec evidence.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys

from . import __version__


REQUEST = 'billing-prechange-v1'
SCOPE_FILE = 'codex-launch-binding-scope-v1.json'
SCOPE_SHA256 = 'cdb206861bb8e9a695abf91c900a74af04d9d25c8dacb1f9d67eaae79fbd700d'
HOLDS = ('auth', 'start', 'harness')
FACT_COLUMNS = (
    'authority', 'lane', 'task_id', 'attempt_id', 'turn', 'session_id', 'selected_at',
    'account_ref', 'account_kind', 'config_profile', 'home', 'codex_home',
    'binary_path', 'binary_version', 'binary_sha256', 'start_fingerprint_present',
    *(f'{hold}_{field}' for hold in HOLDS for field in (
        'applicable', 'attempt_id', 'session_id', 'turn', 'scope_status', 'generation', 'selected_generation')),
)
ATTEMPT_COLUMNS = ('id', 'task_id', 'agent', 'harness', 'session_id', 'turns')
_PATH = re.compile(r'/[A-Za-z0-9_./+@ -]{0,1023}\Z')
_PROFILE = re.compile(r'[A-Za-z0-9_.-]{0,80}\Z')
_ALIAS = re.compile(r'account-[A-Za-z0-9_.-]{1,80}\Z')
_VERSION = re.compile(r'[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}(?:[-+][A-Za-z0-9.-]{1,40})?\Z')
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_NUMBERS = {'turn', 'turns', 'start_fingerprint_present', *(f'{hold}_{field}' for hold in HOLDS
             for field in ('applicable', 'turn'))}


def _projection(columns: tuple[str, ...]) -> str:
    # Bound values inside SQLite before Python receives them. A malformed large
    # field becomes NULL, never a silently accepted truncated identity.
    return ','.join(
        (f"CASE WHEN typeof({key})='integer' THEN {key} ELSE NULL END AS {key}" if key in _NUMBERS
         else f"CASE WHEN typeof({key})='text' AND length({key})<=1024 THEN {key} ELSE NULL END AS {key}")
        for key in columns)


class Unavailable(Exception):
    """Fixed reason only; source exceptions never leave the provider boundary."""


def _scope(root: Path) -> dict:
    # O_NOFOLLOW also protects the open/lstat race. No arbitrary request path exists.
    fd = os.open(root / SCOPE_FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise Unavailable('scope_unavailable')
        raw = source.read(8193)
    if len(raw) > 8192:
        raise Unavailable('scope_unavailable')
    scope = json.loads(raw)
    canonical = json.dumps(scope, sort_keys=True, separators=(',', ':')).encode()
    if hashlib.sha256(canonical).hexdigest() != SCOPE_SHA256:
        raise Unavailable('scope_unavailable')
    return scope


def _unknown(binding: dict, reason: str, turn: int | None = None) -> dict:
    return {**binding, 'turn': turn, 'status': 'unknown', 'reason': reason,
            'selected_at': None, 'selection': None, 'start_fingerprint_present': None,
            'holds': {hold: {'applicability': 'unknown', 'binding_status': 'unknown',
                             'generation_status': 'unknown', 'generation': None,
                             'selected_generation': None} for hold in HOLDS}}


def _positive_int(value) -> bool:
    return type(value) is int and 0 < value <= 2**31 - 1


def _generation(value) -> str | None:
    # Existing auth/start/harness holds use their ISO `since` timestamp, not a
    # synthetic integer counter. Never emit an arbitrary opaque container value.
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value)
        if parsed.tzinfo is not None:
            return parsed.isoformat()
    except ValueError:
        pass
    return None


def _hold(fact: dict, hold: str, binding: dict, turn: int) -> dict:
    applicable = fact[f'{hold}_applicable']
    out = {'applicability': 'unknown', 'binding_status': 'unknown',
           'generation_status': 'unknown', 'generation': None, 'selected_generation': None}
    if applicable == 0:
        out['applicability'] = 'not_applicable'
        return out
    if applicable != 1:
        return out
    out['applicability'] = 'applicable'
    saved = [fact[f'{hold}_{key}'] for key in ('attempt_id', 'turn', 'session_id')]
    if all(value is not None for value in saved):
        if saved != [binding['attempt_id'], turn, binding['session_id']]:
            out['binding_status'] = 'mismatch'
        elif fact[f'{hold}_scope_status'] in ('match', 'mismatch'):
            # The authority must ALSO have saved the native hold's own predicate:
            # auth profile, start fingerprint, or harness binary identity. A
            # joined attempt tuple alone never proves that predicate.
            out['binding_status'] = fact[f'{hold}_scope_status']
            if hold == 'start' and fact['start_fingerprint_present'] != 1:
                out['binding_status'] = 'unknown'
    out['generation'] = _generation(fact[f'{hold}_generation'])
    out['selected_generation'] = _generation(fact[f'{hold}_selected_generation'])
    if out['generation'] is not None and out['selected_generation'] is not None:
        out['generation_status'] = ('match' if out['generation'] == out['selected_generation'] else 'mismatch')
    return out


def _record(fact: dict, binding: dict, lane: str, turn: int, now: dt.datetime) -> dict:
    if (fact['authority'] != 'runner-native-exec-v1' or fact['lane'] != lane
            or any(fact[key] != value for key, value in binding.items()) or fact['turn'] != turn):
        return _unknown(binding, 'historical_binding_mismatch', turn)
    try:
        selected_at = dt.datetime.fromisoformat(fact['selected_at'])
        if selected_at.tzinfo is None or selected_at > now:
            raise ValueError()
        for key in ('home', 'codex_home', 'binary_path'):
            if not isinstance(fact[key], str) or not _PATH.fullmatch(fact[key]):
                raise ValueError()
        if (not isinstance(fact['config_profile'], str) or not _PROFILE.fullmatch(fact['config_profile'])
                or not isinstance(fact['binary_version'], str) or not _VERSION.fullmatch(fact['binary_version'])
                or not isinstance(fact['binary_sha256'], str) or not _HEX.fullmatch(fact['binary_sha256'])
                or fact['start_fingerprint_present'] not in (0, 1, None)
                or fact['account_kind'] != 'opaque_alias'
                or not isinstance(fact['account_ref'], str) or not _ALIAS.fullmatch(fact['account_ref'])):
            raise ValueError()
        for hold in HOLDS:
            if fact[f'{hold}_applicable'] not in (0, 1, None):
                raise ValueError()
    except (ValueError, TypeError, OverflowError):
        return _unknown(binding, 'historical_record_invalid', turn)
    return {**binding, 'turn': turn, 'status': 'recorded', 'reason': 'exact_final_exec_archive',
            'selected_at': selected_at.isoformat(),
            'selection': {'account_ref': fact['account_ref'], 'account_ref_kind': 'opaque_alias',
                          'credential_identity_proven': False, 'config_profile': fact['config_profile'],
                          'home': fact['home'], 'codex_home': fact['codex_home'],
                          'native_binary': {'path': fact['binary_path'], 'version': fact['binary_version'],
                                            'sha256': fact['binary_sha256']}},
            'start_fingerprint_present': (None if fact['start_fingerprint_present'] is None
                                          else bool(fact['start_fingerprint_present'])),
            'holds': {hold: _hold(fact, hold, binding, turn) for hold in HOLDS}}


def _authorizer(action, table, column, database, trigger):
    if action == sqlite3.SQLITE_SELECT:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and column in ('length', 'typeof'):
        return sqlite3.SQLITE_OK
    if (action == sqlite3.SQLITE_READ and database == 'main' and trigger is None
            and ((table == 'attempts' and column in ATTEMPT_COLUMNS)
                 or (table == 'sqlite_master' and column in ('name', 'type'))
                 or (table == 'native_exec_bindings_v1' and column in FACT_COLUMNS))):
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _read(root: Path, scope: dict, now: dt.datetime) -> list[dict]:
    path = root / 'runner.sqlite'
    if not stat.S_ISREG(path.lstat().st_mode):
        raise Unavailable('source_unavailable')
    # No Store constructor: no migrations, marks, events, writes or create-if-missing.
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=0.2)
    try:
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA trusted_schema=OFF')
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        db.set_authorizer(_authorizer)
        # A corrupt/non-indexed source is bounded too. Never traverse the whole registry.
        db.set_progress_handler(lambda: 1, 20000)
        archive = db.execute("SELECT type FROM sqlite_master WHERE name='native_exec_bindings_v1' LIMIT 2").fetchall()
        archive_available = len(archive) == 1 and archive[0]['type'] == 'table'
        out = []
        for binding in scope['bindings']:
            rows = db.execute(f'SELECT {_projection(ATTEMPT_COLUMNS)} FROM attempts '
                              'WHERE id=? LIMIT 2', (binding['attempt_id'],)).fetchall()
            if not rows:
                out.append(_unknown(binding, 'attempt_unavailable'))
                continue
            attempt = dict(rows[0])
            if (len(rows) != 1 or attempt['task_id'] != binding['task_id']
                    or attempt['agent'] != scope['lane'] or attempt['harness'] != 'codex'
                    or attempt['session_id'] != binding['session_id'] or not _positive_int(attempt['turns'])):
                out.append(_unknown(binding, 'attempt_binding_drift'))
                continue
            turn = attempt['turns']
            if not archive_available:
                # The old Runner never published this dedicated joined archive. Do not backfill.
                out.append(_unknown(binding, 'historical_record_unavailable', turn))
                continue
            facts = db.execute(f'SELECT {_projection(FACT_COLUMNS)} FROM native_exec_bindings_v1 '
                               'WHERE attempt_id=? AND turn=? AND session_id=? LIMIT 2',
                               (binding['attempt_id'], turn, binding['session_id'])).fetchall()
            if len(facts) != 1:
                reason = 'historical_record_ambiguous' if facts else 'historical_record_unavailable'
                out.append(_unknown(binding, reason, turn))
                continue
            out.append(_record(dict(facts[0]), binding, scope['lane'], turn, now))
        return out
    finally:
        db.close()


def _installation() -> dict:
    code = Path(__file__).resolve()
    head = None
    try:
        with (code.parents[2] / 'SOURCE_COMMIT').open() as source:
            words = source.read(4096).split()
        if words and all(re.fullmatch(r'[0-9a-f]{40}', word) for word in words):
            head = words[0]
    except (OSError, ValueError):
        pass
    return {'provider_source_head': head,
            'provider_code_sha256': hashlib.sha256(code.read_bytes()).hexdigest()}


def command(argv: list[str], *, root: Path | None = None) -> int:
    # Validate BEFORE Path.home, scope, SQLite, configuration or any source I/O.
    # argparse would echo arbitrary request/exception text; this command never does.
    if argv != [REQUEST]:
        print(json.dumps({'schema': 1, 'status': 'refused', 'reason': 'invalid_request'}))
        return 2
    root = root if root is not None else Path.home() / '.mesh-runner'
    try:
        scope = _scope(root)
    # Python 3.11 can raise RecursionError while parsing/canonicalizing even a
    # byte-bounded nested registration. Keep it inside the fixed output boundary.
    except (OSError, ValueError, TypeError, RecursionError, Unavailable):
        print(json.dumps({'schema': 1, 'status': 'unavailable', 'reason': 'scope_unavailable'}))
        return 3
    now = dt.datetime.now(dt.timezone.utc)
    try:
        installation = _installation()
    except OSError:
        installation = {'provider_source_head': None, 'provider_code_sha256': None}
    try:
        records = _read(root, scope, now)
    except (OSError, sqlite3.Error, ValueError, TypeError, Unavailable):
        records = [_unknown(binding, 'source_unavailable') for binding in scope['bindings']]
    receipt = {'schema': 1, 'receipt_type': 'codex-final-launch-binding-v1',
               'request': REQUEST, 'observed_at': now.isoformat(), **installation,
               'provider_release': __version__, 'scope_sha256': SCOPE_SHA256,
               'status': 'observed', 'billing_readiness_proven': False,
               'limitations': ['opaque_alias_is_not_credential_identity',
                               'no_historical_backfill_or_current_config_substitution',
                               'saved_hold_facts_are_not_current_hold_authorization',
                               'reader_install_does_not_install_a_final_exec_publisher',
                               'no_launch_or_resume_is_authorized_by_this_receipt'],
               'provenance': {'binding_authority': 'runner.sqlite:attempts:named-columns:snapshot',
                              'selection_authority': 'runner.sqlite:native_exec_bindings_v1:final-native-exec',
                              'historical_publisher': 'not_installed_by_this_reader',
                              'hold_observation': 'saved_at_final_exec_only',
                              'current_config_observed': False,
                              'credential_identity_observed': False,
                              'archive_attestation': 'local_runner_storage_trust'},
               'records': records}
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(command(sys.argv[1:]))
