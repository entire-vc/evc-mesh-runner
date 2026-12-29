"""Recover an ended native turn without starting a driver or sending a prompt."""
from __future__ import annotations

import glob
import hashlib
import io
import json
import os
import re
import subprocess
import stat
import sqlite3
import sys
import time
from pathlib import Path

from .interactive import (Tmux, delivery_path, read_delivery, read_meta, read_progress,
                          pid_alive, session_name, meta_path, progress_path)
from .adapters import registry as adapters_registry
from .adapters.base import group_alive, precise_stamp
from .adapters.interactive_dialect import CODEX_DIALECT, TAKEN_THEN_FAILED
from .platform_boundary import PlatformBoundary, default_platform
from .qa_assignment import native_session_in_argv
from .tui_driver import Driver, DriverError


START_LINE = re.compile(r"exited during start-up, starting again \(\d+/\d+\) in \d+s: Error: .*failed during TUI bootstrap")


def _dialect_for(harness: object):
    return adapters_registry.interactive_dialect(harness if isinstance(harness, str) else '')


def legacy_bootstrap_unsent(journal: dict, intent: dict, other_sessions: frozenset = frozenset()) -> bool:
    """Journals written before the driver recorded `bootstrap-failed`: the codex window died while the
    TUI was bootstrapping, so no input was ever possible. Proven only when ALL hold: no session and no
    rollout bound, the driver's own stderr names typed bootstrap failures and never a finished turn, and no
    codex rollout for this cwd appeared after the send-intent (any candidate leaves it pending). A rollout whose
    id is the bound session of a DIFFERENT attempt (`other_sessions`) belongs to that attempt, not to this send."""
    # A typed bootstrap error survives the next send-intent. Its stderr belongs to
    # the previous start and cannot establish that the subsequent paste was unsent.
    if 'bootstrap_error' in journal:
        return False
    dialect = _dialect_for(journal.get('harness'))
    if dialect is None or not dialect.supports_bootstrap_unsent or journal.get('session_id') or journal.get('rollout'):
        return False
    try:
        stderr = Path(intent['log_path']).with_suffix('.stderr').read_text(errors='replace')
        started = delivery_path(Path(intent['directory']), intent['key']).stat().st_mtime \
            if intent.get('directory') and intent.get('key') else None
    except (OSError, KeyError):
        return False
    lines = [x for x in stderr.splitlines() if x.strip()]
    if not any(START_LINE.search(x) for x in lines) or any(x.startswith('timing:') for x in lines):
        return False
    return started is not None and not fresh_rollouts(journal, started, other_sessions)


def unbound_bootstrap_proof(directory: Path, key: str, intent: dict, other_sessions: frozenset = frozenset()) -> bool:
    """Pre-activation screen for a `session-unbound` row: true only when the journal and the driver's own
    stderr prove the codex window died in TUI bootstrap before it could take input. Never starts a driver."""
    try:
        journal = read_delivery(directory, key)
        if journal.get('token') != intent.get('token') or journal.get('sha256') != intent.get('sha256'):
            return False
        if journal.get('phase') == 'bootstrap-failed':
            dialect = _dialect_for(journal.get('harness'))
            return (bool(journal.get('bootstrap_error')) and dialect is not None
                    and dialect.supports_bootstrap_unsent
                    and not journal.get('session_id') and not journal.get('rollout'))
        return journal.get('phase') not in ('reserved', 'received') and legacy_bootstrap_unsent(
            journal, {**intent, 'directory': str(directory), 'key': key}, other_sessions)
    except (OSError, ValueError, KeyError, TypeError):
        return False


def _quota_unsent(journal: dict, intent: dict) -> bool:
    prompt = intent.get('prompt')
    if not isinstance(prompt, str):
        return False
    try:
        digest = hashlib.sha256(prompt.encode('utf-8')).hexdigest()
    except UnicodeError:
        return False
    j_dialect = _dialect_for(journal.get('harness'))
    i_dialect = _dialect_for(intent.get('harness'))
    return (journal.get('phase') == 'pre-send-failed' and journal.get('failure_kind') == 'quota'
            and j_dialect is not None and j_dialect is i_dialect and j_dialect.records_presend_quota_failure
            and digest == intent.get('sha256'))


def proven_quota_unsent(directory: Path, key: str, intent: dict) -> bool:
    """Exact typed pre-send quota proof, without reading or driving a native session."""
    try:
        journal = read_delivery(directory, key)
        return (journal.get('token') == intent.get('token') and journal.get('sha256') == intent.get('sha256')
                and _quota_unsent(journal, intent))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def _busy_unsent(journal: dict, intent: dict) -> bool:
    """A typed idle timeout from before send-intent, bound to the exact prompt and harness."""
    prompt = intent.get('prompt')
    j_dialect = _dialect_for(journal.get('harness'))
    i_dialect = _dialect_for(intent.get('harness'))
    return (journal.get('phase') == 'pre-send-failed' and journal.get('failure_kind') == 'busy'
            and j_dialect is not None and j_dialect is i_dialect
            and isinstance(prompt, str)
            and hashlib.sha256(prompt.encode('utf-8')).hexdigest() == intent.get('sha256'))


def legacy_journal_unsent(journal: dict, intent: dict) -> bool:
    """Exact legacy non-delivery proof, including the pending UTF-8 bytes."""
    try:
        prompt, token, digest = intent.get('prompt'), intent.get('token'), intent.get('sha256')
        dialect = _dialect_for(intent.get('harness'))
        return (set(journal) == {'version', 'token', 'sha256', 'phase'}
                and type(journal['version']) is int and journal['version'] == 1
                and journal['phase'] in ('reserved', 'received')
                and type(intent.get('version')) is int and intent['version'] == 1
                and intent.get('kind') == 'interactive'
                and dialect is not None and dialect.supports_legacy_journal_unsent
                and intent.get('retryable') is True and intent.get('resume') is True
                and isinstance(intent.get('session_id'), str) and bool(intent['session_id'])
                and isinstance(token, str) and bool(token) and journal['token'] == token
                and isinstance(digest, str) and re.fullmatch(r'[0-9a-f]{64}', digest) is not None
                and journal['sha256'] == digest and isinstance(prompt, str)
                and hashlib.sha256(prompt.encode('utf-8')).hexdigest() == digest)
    except (ValueError, KeyError, TypeError, UnicodeError):
        return False


def proven_legacy_unsent(directory: Path, key: str, intent: dict) -> bool:
    """Non-delivery only; callers must separately prove writer absence and fresh admission."""
    try:
        return legacy_journal_unsent(read_delivery(directory, key), intent)
    except (OSError, ValueError, TypeError):
        return False


def _process_argv(pid: int, *, platform: PlatformBoundary | None = None) -> list[str]:
    """Structured OS argv boundary on the supported local platforms; no environment."""
    return (platform or default_platform(sys.platform)).process_argv(pid)


def _zombie_now(pid: int) -> bool:
    """Only two fresh kernel zombie observations of the same own process prove no writer."""
    def state():
        result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "pid=,uid=,ppid=,stat="],
                                capture_output=True, text=True, timeout=10)
        rows = [line.split() for line in result.stdout.splitlines() if line.strip()]
        if (result.returncode or len(rows) != 1 or len(rows[0]) != 4
                or rows[0][0] != str(pid) or rows[0][1] != str(os.geteuid())
                or not rows[0][2].isdecimal() or int(rows[0][2]) <= 0
                or re.fullmatch(r'Z[<NLsl+]*', rows[0][3]) is None):
            return None
        return rows[0]
    try:
        birth = precise_stamp(pid)
        first = state()
        return bool(birth and first and state() == first and precise_stamp(pid) == birth)
    except (OSError, subprocess.SubprocessError):
        return False


def _session_process_absent(session_id: str, key: str) -> bool:
    """Inspect only local process identity/argv, never environment or transcript.

    Old journals did not persist a native PID. Enumerating our UID and checking
    the structured session flag also catches a native child detached from tmux.
    An unreadable live process is unknown, never evidence of absence.
    """
    try:
        result = subprocess.run(["/bin/ps", "-ax", "-o", "pid=,uid="],
                                capture_output=True, text=True, timeout=10)
        rows = [line.split() for line in result.stdout.splitlines() if line.strip()]
        if (result.returncode or not rows or len(rows) > 65536
                or any(len(row) != 2 or not row[0].isdecimal()
                       or re.fullmatch(r'-?[0-9]+', row[1]) is None
                       or int(row[0]) <= 0 for row in rows)):
            return False
        # Darwin selectors also include a login process by its real UID. The
        # uid column is the effective owner; never read another user's argv.
        pids = [int(pid) for pid, uid in rows if int(uid) == os.geteuid()]
        if not pids:
            return False
        for pid in pids:
            argv = _process_argv(pid)
            if not argv:
                if pid_alive(pid) and not _zombie_now(pid):
                    return False
            elif (native_session_in_argv(argv, session_id)
                  or any(value == key and i > 0 and argv[i - 1] == '--key'
                         or value == '--key=' + key for i, value in enumerate(argv))):
                return False
        return True
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def native_writer_stopped(directory: Path, key: str, intent: dict, harness: str, agent: str, tmux: Tmux) -> bool:
    """An operator token on a terminal row must also exclude its identifiable native writer."""
    dialect = _dialect_for(harness)
    if dialect is None:
        return False
    try:
        journal = read_delivery(directory, key)
    except (OSError, ValueError):
        journal = {}
    try:
        session = dialect.resolve_bound_session_id(journal, intent)
        if (not isinstance(session, str)
                or re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', session) is None):
            return False
        windows = tmux.windows_strict()
        return (windows is not None and (session_name(agent), key) not in windows
                and _session_process_absent(session, key))
    except (OSError, KeyError, ValueError, TypeError):
        return False


def legacy_writer_stopped(directory: Path, key: str, intent: dict, agent: str, tmux: Tmux) -> bool:
    """Positive stopped-writer check for the old exact unsent journal. No signals."""
    return (proven_legacy_unsent(directory, key, intent)
            and legacy_processes_stopped(directory, key, intent, agent, tmux))


def legacy_processes_stopped(directory: Path, key: str, intent: dict, agent: str, tmux: Tmux) -> bool:
    """Process proof only; caller must also bind an exact non-delivery journal."""
    present = []
    for path in (progress_path(directory, key), meta_path(directory, key)):
        try:
            if not stat.S_ISREG(path.lstat().st_mode):
                return False
            present.append(True)
        except FileNotFoundError:
            present.append(False)
        except OSError:
            return False
    progress, meta = read_progress(directory, key), read_meta(directory, key)
    meta_dialect = _dialect_for(meta.get('harness'))
    legacy_harness_ok = meta_dialect is not None and meta_dialect.supports_legacy_journal_unsent
    driver = progress.get('pid')
    if present == [False, True]:
        # Ordinary cleanup removes DONE progress before retiring the idle
        # session metadata. Extra matching idle metadata is not a live writer;
        # window and complete session/attempt process absence remain mandatory.
        if (meta.get('session_id') != intent['session_id'] or not legacy_harness_ok
                or type(meta.get('busy_pid')) is not int or meta['busy_pid'] != 0):
            return False
    elif any(present):
        if (type(driver) is not int or driver <= 0 or progress.get('phase') != 'done'
                or meta.get('session_id') != intent['session_id'] or not legacy_harness_ok
                or type(meta.get('busy_pid')) is not int or meta['busy_pid'] not in (0, driver)
                or pid_alive(driver) or group_alive(driver)):
            return False
    # Normal cleanup may have removed both legacy metadata files. Their absence
    # alone grants nothing: the current process scan covers the exact native
    # session AND attempt driver, including children detached from tmux.
    windows = tmux.windows_strict()
    return (windows is not None and (session_name(agent), key) not in windows
            and _session_process_absent(intent['session_id'], key))


def recovery_journal_safe(directory: Path, key: str, archived: dict) -> bool:
    """The original journal or a reserved orphan before the next SQLite outbox write.

    An orphan supplies no writer-absence proof; the caller still scans processes
    and windows. Any later native phase or malformed record remains held.
    """
    try:
        current = read_delivery(directory, key)
        return (current == archived or (
            set(current) == {'version', 'token', 'sha256', 'phase'}
            and type(current['version']) is int and current['version'] == 1
            and current['phase'] == 'reserved'
            and isinstance(current['token'], str) and bool(current['token'])
            and current['token'] != archived['token']
            and isinstance(current['sha256'], str)
            and re.fullmatch(r'[0-9a-f]{64}', current['sha256']) is not None))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def restored_scope_inventory(db, key: str, agent: str, intent: dict, paths: list) -> bool:
    """The existing completed checkpoint journal binds old paths to this attempt's leases."""
    try:
        old = intent.get('workspaces')
        if (not isinstance(old, list) or not old or not isinstance(paths, list) or not paths
                or old == paths or any(not isinstance(x, str) or not x for x in old + paths)
                or len(set(old)) != len(old) or len(set(paths)) != len(paths)):
            return False
        rows = db.execute('SELECT repo, source, target, phase FROM workspace_checkpoints '
                          'WHERE owner=? AND attempt=? ORDER BY repo', (agent, key)).fetchall()
        if (len(rows) != len(old) or len(rows) != len(paths)
                or {r[1] for r in rows} != set(old) or [r[2] for r in rows] != paths
                or any(r[3] != 'active' for r in rows)):
            return False
        leases = db.execute("SELECT pool, path FROM slots WHERE attempt=? AND state='leased'", (key,)).fetchall()
        return {(r[0], r[1]) for r in leases} == {(agent + '/' + r[0], r[2]) for r in rows}
    except (sqlite3.Error, ValueError, TypeError, KeyError):
        return False


def unknown_restored_unsent(db, directory: Path, key: str, agent: str, tmux: Tmux) -> bool:
    """Carry, never settle, a legacy unsent request fenced after a completed path restore."""
    try:
        row = db.execute('SELECT state,pid,harness,session_id,workspaces,wait FROM attempts '
                         'WHERE id=? AND agent=?', (key, agent)).fetchone()
        if not row:
            return False
        dialect = _dialect_for(row[2])
        if (row[0], row[1], row[3]) != ('unknown', 0, '') or dialect is None or not dialect.supports_legacy_journal_unsent:
            return False
        paths, wait = json.loads(row[4]), json.loads(row[5])
        intent = wait.get('interactive_prompt_intent')
        return (isinstance(intent, dict) and not intent.get('resolution')
                and 'unsent_scope_recovery' not in wait
                and restored_scope_inventory(db, key, agent, intent, paths)
                and legacy_writer_stopped(directory, key, intent, agent, tmux))
    except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, AttributeError):
        return False


_NEEDS_NATIVE = ("the exact native acceptance record for this token and prompt hash "
                 "(a single UserPromptSubmit/turn-complete bound to this session, then its terminal event)")
# The driver itself saw the session take the prompt (journal phase ``accepted``), but the session ended without
# the native record of it: the turn ran and failed. Still unknown and never replayed, yet not the same event as
# a prompt that may never have gone in (such failures used to be labelled as the other).
EXPLAIN = {
    TAKEN_THEN_FAILED: ("the driver saw the session take the prompt, then the session ended without "
                        + _NEEDS_NATIVE + "; the turn ran and failed, its result is unknown"),
    'acceptance-unproven': _NEEDS_NATIVE + " is missing or ambiguous in the native event stream",
    'codex-acceptance-unproven': _NEEDS_NATIVE + " is missing or ambiguous in the codex notify stream",
    'session-unbound': "no native session is bound to this send and no typed bootstrap-failure proof exists",
    'cursor-mismatch': "the native event stream no longer matches the cursor recorded before the send",
    'native-evidence-unreadable': "the journal or native evidence could not be read",
    'native-running-or-incomplete': "the native turn has no terminal event yet or is still settling",
    'native-evidence-changing': "native evidence changed while it was being read",
    'later-native-prompt': "a later native prompt follows this one, so its result cannot be attributed",
    'headless-exec-unconfirmed': "the headless exec left neither a bound terminal nor a native acceptance receipt",
    'ack-identity-mismatch': "no driver acknowledgement for this exact token and prompt hash",
}


def explain(resolution: str) -> dict:
    """Operator-facing meaning of an unresolved delivery. Descriptive only: grants no authority and is never
    read back as evidence. Missing ACK, a vanished driver and an empty transcript are never proof of non-delivery."""
    return {
        'missing_evidence': EXPLAIN.get(resolution) or ("native proof incomplete (" + (resolution or 'no resolution recorded') + ")"),
        'replay': 'forbidden',
        'scope': 'this attempt and its own lane workspace/lease only; other tasks of the lane and other lanes keep running',
        'next_action': ("mesh-runner recheck-delivery --agent <lane> --attempt <attempt> (read-only), then --submit with the "
                        "printed task/token/turn/evidence_sha256 once the evidence hash differs from the last unresolved "
                        "recheck; the owner tick validates and consumes it. Without new native evidence there is no "
                        "supported resolution, the attempt stays unresolved:" + (resolution or 'native-proof-incomplete')),
    }


def journal_accepted(directory: Path, key: str, intent: dict) -> bool:
    """The driver's own journal shows the session took THIS prompt: token and hash match, phase ``accepted``.
    Wording only (what the operator and the card are told); never an acknowledgement, never consumes the outbox."""
    try:
        journal = read_delivery(directory, key)
    except (OSError, ValueError):
        return False
    return (journal.get('token') == intent.get('token') and journal.get('sha256') == intent.get('sha256')
            and journal.get('phase') == 'accepted')


def proven_unsent(directory: Path, key: str, intent: dict, other_sessions: frozenset = frozenset()) -> bool:
    """True only when the durable journal itself proves the native send never began for THIS intent: the
    token/sha match and the phase precedes every paste (`reserved`/`received` or a typed pre-send failure), or the typed bootstrap proofs
    of `unbound_bootstrap_proof` hold. A terminal row alone, an unreadable journal or a mismatch is not proof."""
    try:
        journal = read_delivery(directory, key)
        if journal.get('token') != intent.get('token') or journal.get('sha256') != intent.get('sha256'):
            return False
        if journal.get('phase') in ('reserved', 'received') or _quota_unsent(journal, intent) or _busy_unsent(journal, intent):
            return True
    except (OSError, ValueError, KeyError, TypeError):
        return False
    return unbound_bootstrap_proof(directory, key, intent, other_sessions)


def fresh_rollouts(journal: dict, since: float, other_sessions: frozenset = frozenset()) -> list[str]:
    homes = {os.environ.get('CODEX_HOME') or os.path.join(os.path.expanduser('~'), '.codex')}
    homes.add(str(journal.get('codex_home') or '')) if journal.get('codex_home') else None
    cwd = os.path.realpath(str(journal.get('cwd') or ''))
    found = []
    for home in homes:
        for path in glob.glob(os.path.join(home, 'sessions', '*', '*', '*', 'rollout-*.jsonl')):
            try:
                if os.path.getmtime(path) < since - 5:
                    continue
                with open(path, 'rb') as fh:
                    meta = json.loads(fh.readline(1 << 20))
            except (OSError, ValueError):
                found.append(path)               # unreadable candidate: not proof of absence
                continue
            payload = meta.get('payload') or {}
            if os.path.realpath(str(payload.get('cwd') or '')) == cwd and payload.get('id') not in other_sessions:
                found.append(path)
    return found


def recover(directory: Path, key: str, intent: dict, agent: str, tmux: Tmux,
            other_sessions: frozenset = frozenset()) -> str:
    journal = read_delivery(directory, key)
    if journal.get('token') != intent.get('token') or journal.get('sha256') != intent.get('sha256'):
        return 'identity-mismatch'
    if journal.get('phase') == 'pre-send-failed':
        if _quota_unsent(journal, intent):
            return 'quota-unsent'         # typed driver failure before any native paste; never an ACK
        if _busy_unsent(journal, intent):
            return 'busy-unsent'          # hand up, never return this prompt to the automatic retry path
        return 'pre-send-failure-unrecognized'
    if journal.get('phase') in ('reserved', 'received'):
        return 'unsent'                    # every paste is preceded by a durable send-intent
    if journal.get('phase') == 'bootstrap-failed' and journal.get('bootstrap_error'):
        return 'unsent'                    # the driver proved the window died before it could take input
    harness = journal.get('harness')
    dialect = _dialect_for(harness)
    if dialect is None:
        return 'native-contract-unavailable'
    # Recovery uses only explicit journal paths, never an ambient account/profile.
    d = Driver(harness, agent, directory, tmux, 0, Path(journal['cwd']),
               journal.get('session_id') or '', 'resume', key, [], out=io.StringIO(),
               env={'HOME': str(directory), 'CODEX_HOME': str(directory / '.recovery-no-profile')})
    native = d.read_events()
    base = journal['native_base']
    if not isinstance(base, int) or base < 0 or len(native) < base:
        return 'cursor-mismatch'
    prefix = hashlib.sha256(json.dumps(native[:base], sort_keys=True).encode()).hexdigest()
    if prefix != journal.get('native_prefix'):
        return 'cursor-mismatch'
    sid = journal.get('session_id')
    if not sid:
        if len(native) == base and legacy_bootstrap_unsent(
                journal, {**intent, 'directory': str(directory), 'key': key}, other_sessions):
            return 'unsent'
        return 'session-unbound'
    return dialect.recover_turn(
        d, journal, native, base, sid, intent,
        sleep_fn=lambda secs: time.sleep(secs),
        persist_fn=lambda: persist_result(d, intent),
        driver_error_cls=DriverError,
    )


def persist_result(d: Driver, intent: dict) -> None:
    # Rebuild the complete result instead of appending duplicate streamed records.
    # A crash after replace but before registry CAS is reconciled by the same exact ACK.
    path = Path(intent['log_path'])
    tmp = path.with_suffix('.recovery-tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w') as fh:
        fh.write(d.out.getvalue())
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def recover_codex(d: Driver, journal: dict, native: list[dict], base: int, sid: str, intent: dict) -> str:
    return CODEX_DIALECT.recover_turn(
        d, journal, native, base, sid, intent,
        sleep_fn=lambda secs: time.sleep(secs),
        persist_fn=lambda: persist_result(d, intent),
        driver_error_cls=DriverError,
    )


def _codex_user_text(line: bytes) -> str | None:
    """Extract a text-only user message. Invalid user content rejects the whole proof."""
    return CODEX_DIALECT.rollout_user_text(line)


def _typed_codex_error(error) -> bool:
    """Codex's typed task error: exactly ``message`` and ``codex_error_info``, both non-empty strings."""
    return CODEX_DIALECT.typed_error(error)


def recover_codex_failed_turn(d: Driver, journal: dict, native: list[dict], sid: str, intent: dict) -> str | None:
    return CODEX_DIALECT.recover_failed_turn(
        d, journal, native, sid, intent,
        sleep_fn=lambda secs: time.sleep(secs),
        persist_fn=lambda: persist_result(d, intent),
    )
