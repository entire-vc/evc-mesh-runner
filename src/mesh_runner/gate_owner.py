"""Bounded admission of a human-gated card to the owner of the live ask.

A gated card is held by every lane, so an answer from the ask's addressee never reaches
the one agent that can act on it (withdraw its own marker). Mesh now says, on GET task,
``human_gate_info.decision_pending`` + ``decision_comment_id`` + ``owner_agent_id``; this
module turns that into ONE admitted turn per decision comment. It does not clear the gate,
does not look at comment text and does not widen who may clear: ordinary work stays held
until Mesh itself reports ``human_gate=false``.
"""
from __future__ import annotations

from contextlib import contextmanager

MARK = "gate_decision"


@contextmanager
def launch_lock(state_dir, lane, attempt_id):
    """Protect the existing outbox from concurrent exact-owner retries, without a ledger.

    The kernel releases this nonblocking lock on exit/crash. A loser must not touch the
    winner's journal, checkout or claim. The ordinary running transition spends the turn.
    """
    import fcntl
    import hashlib
    import os
    directory = state_dir / 'gate-owner-admission'
    directory.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256((lane + '\0' + attempt_id).encode()).hexdigest()
    with os.fdopen(os.open(directory / (key + '.lock'), os.O_CREAT | os.O_RDWR, 0o600), 'r+') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def pending_decision(task: dict, agent_id: str) -> str:
    """The decision comment id to act on, or "" - only for the owner of the live ask."""
    if not isinstance(task, dict) or not task.get("human_gate"):
        return ""
    info = task.get("human_gate_info") or {}
    if not isinstance(info, dict) or not info.get("decision_pending"):
        return ""
    if not agent_id or info.get("owner_agent_id") != agent_id:
        return ""
    if (task.get("assignee_id") or (task.get("assignee") or {}).get("id")) != agent_id:
        return ""
    return str(info.get("decision_comment_id") or "")

# Opt-in exception for a single existing attempt. The lane-wide policy is unchanged.
# Identifiers are opaque exact values, never patterns; fixtures may use backend stubs.
def admission_pin(raw):
    """Validate the configuration pointer without opening any secret-bearing config."""
    import re
    from pathlib import Path
    if raw is None:
        return None
    if (not isinstance(raw, dict) or set(raw) != {'subject', 'sha256'}
            or not isinstance(raw['subject'], str) or not Path(raw['subject']).is_absolute()
            or not isinstance(raw['sha256'], str) or not re.fullmatch('[0-9a-f]{64}', raw['sha256'])):
        raise ValueError('gate_owner_admission requires an absolute subject and SHA256')
    return dict(raw)


def read_subject(pin):
    """Read the immutable bytes afresh. Replacing the file never extends the grant."""
    import hashlib
    import json
    import re
    from pathlib import Path
    pin = admission_pin(pin)
    if pin is None:
        raise ValueError('gate owner admission is disabled')
    data = Path(pin['subject']).read_bytes()
    if len(data) > 8192 or hashlib.sha256(data).hexdigest() != pin['sha256']:
        raise ValueError('gate owner subject digest differs')
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('duplicate subject field')
            result[key] = value
        return result
    subject = json.loads(data, object_pairs_hook=unique)
    identifiers = {'workspace_id', 'owner_agent_id', 'task_id', 'attempt_id', 'session_id',
                   'marker_comment_id', 'decision_comment_id'}
    if (not isinstance(subject, dict) or set(subject) != identifiers | {'version', 'baseline_turns'}
            or type(subject['version']) is not int or subject['version'] != 1
            or type(subject['baseline_turns']) is not int or subject['baseline_turns'] < 1
            or any(not isinstance(subject[k], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}', subject[k])
                   for k in identifiers)):
        raise ValueError('invalid exact gate owner subject')
    return subject


def exact_decision(pin, task, agent_id, lane, db, attempt_id='', *, at_launch=False):
    """Read-only admission shared by runner and external gate; lack of proof refuses.

    This is no permit and no spend. The existing claim mark and launch lifecycle own
    those operations. A claim with the exact baseline remains retryable until launch.
    """
    import json
    import sqlite3
    try:
        s = read_subject(pin)
        g = task.get('human_gate_info')
        if (task.get('id') != s['task_id'] or task.get('workspace_id') != s['workspace_id']
                or task.get('human_gate') is not True or not isinstance(g, dict)
                or g.get('clear_path') != 'withdraw_marker' or g.get('decision_pending') is not True
                or g.get('marker_comment_id') != s['marker_comment_id']
                or g.get('decision_comment_id') != s['decision_comment_id']
                or g.get('owner_agent_id') != s['owner_agent_id'] or agent_id != s['owner_agent_id']
                or (task.get('assignee_id') or (task.get('assignee') or {}).get('id')) != s['owner_agent_id']
                or (attempt_id and attempt_id != s['attempt_id'])):
            return ''
        row = db.execute('SELECT agent,task_id,session_id,turns,state,mode,wait FROM attempts WHERE id=?',
                         (s['attempt_id'],)).fetchone()
        if (not row or tuple(row[:4]) != (lane, s['task_id'], s['session_id'], s['baseline_turns'])
                or row[4] not in (('starting',) if at_launch else ('waiting', 'ready')) or row[5] != 'work'
                or json.loads(row[6]).get('kind') != 'blocking'):
            return ''
        mark = db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?',
                          (lane, s['task_id'], MARK)).fetchone()
        expected = f"{s['decision_comment_id']}|{s['attempt_id']}|{s['baseline_turns']}"
        if mark and mark[0] != expected:
            return ''
        return s['decision_comment_id']
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return ''


def enabled(agent):
    return bool(getattr(agent, 'gate_owner_admission', None)) and not agent.policy.human_gate


def claim_decision(runner, task, consume=False, attempt_id=''):
    """One bounded owner turn per decision, spent only by an actual launch.

    The feed omits human_gate_info. Ordinary lane claims briefly cache full-task
    probes; consume always refreshes. Exact exceptions always read fresh evidence.
    Prelaunch refusal leaves the existing claim retryable on the same attempt.
    """
    import time
    from .mesh import MeshError
    if not task or not task.get('human_gate'):
        return ''
    if not runner.agent.policy.human_gate:
        return decision_for(runner, task, consume, attempt_id)
    tid = task.get('id') or ''
    cache = runner.__dict__.setdefault('_gate_decision_cache', {})
    hit = cache.get(tid)
    if not consume and hit and time.monotonic() - hit[0] < 60:
        did = hit[1]
    else:
        try:
            did = pending_decision(runner._task(tid), runner.agent_id)
        except MeshError:
            did = ''
        cache[tid] = (time.monotonic(), did)
    if not did:
        return ''
    done = runner.store.mark(runner.agent.name, tid, MARK)
    if done:
        claimed, _, rest = done[0].partition('|')
        att, _, base = rest.partition('|')
        if claimed == did and runner._launched_since(att, base):
            return ''
        if consume and claimed == did and att == attempt_id:
            return did
    if consume and not runner.store.claim(runner.agent.name, tid, MARK,
                                         f'{did}|{attempt_id}|{runner._turns_of(attempt_id)}'):
        return ''
    return did


def decision_for(runner, task, consume, attempt_id):
    """Claim the exact baseline only after a fresh server and database read."""
    from .mesh import MeshError
    pin = getattr(runner.agent, 'gate_owner_admission', None)
    if pin is None:
        return ''
    try:
        fresh = runner._task(task.get('id') or '')
        did = exact_decision(pin, fresh, runner.agent_id, runner.agent.name,
                             runner.store.db, attempt_id)
        if did and consume:
            subject = read_subject(pin)
            value = f"{did}|{subject['attempt_id']}|{subject['baseline_turns']}"
            # Same-attempt retries keep their claim; actual launch increments turns.
            held = runner.store.mark(runner.agent.name, subject['task_id'], MARK)
            if held is None and not runner.store.claim(runner.agent.name, subject['task_id'], MARK, value):
                return ''
        return did
    except (OSError, ValueError, MeshError):
        return ''


def spawn(runner, args):
    """Serialize the pinned attempt before it can touch the durable launch outbox."""
    from .mesh import MeshError
    a, _, resume = args[:3]
    if enabled(runner.agent):
        try:
            subject = read_subject(runner.agent.gate_owner_admission)
            if a.task_id == subject['task_id']:
                with launch_lock(runner.cfg.state_dir, runner.agent.name, a.id) as acquired:
                    if not acquired or not resume or a.session_id != subject['session_id']:
                        return False
                    if not runner._gate_decision_for(runner._task(a.task_id), attempt_id=a.id):
                        return False
                    return runner._spawn_admitted(*args)
        except (OSError, ValueError, MeshError):
            return False
    return runner._spawn_admitted(*args)


def pinned_task(agent, task_id):
    """An unreadable enabled pin cannot authorize replacement of a native session."""
    if not enabled(agent):
        return False
    try:
        return task_id == read_subject(agent.gate_owner_admission)['task_id']
    except (OSError, ValueError):
        return True


def admitted(runner, a, resume, session_id, *, at_launch=False):
    """Revalidate before durable launch intent and again immediately before exec."""
    from .mesh import MeshError
    if not enabled(runner.agent):
        return True
    try:
        subject = read_subject(runner.agent.gate_owner_admission)
        if a.task_id != subject['task_id']:
            return True
        if not resume or session_id != subject['session_id']:
            return False
        fresh = runner._task(a.task_id)
        if at_launch:
            return bool(exact_decision(runner.agent.gate_owner_admission, fresh, runner.agent_id,
                                      runner.agent.name, runner.store.db, a.id, at_launch=True))
        return bool(runner._gate_decision_for(fresh, consume=True, attempt_id=a.id))
    except (OSError, ValueError, MeshError):
        return False


def main():
    """External gate protocol: fresh task JSON on stdin, read-only SQLite, no marks."""
    import argparse
    import json
    from pathlib import Path
    import sqlite3
    import sys
    import tomllib
    p = argparse.ArgumentParser()
    p.add_argument('--config', required=True)
    p.add_argument('--lane', required=True)
    p.add_argument('--actor', required=True)
    p.add_argument('--attempt', required=True)
    p.add_argument('--database', required=True)
    a = p.parse_args()
    try:
        if not a.attempt:
            return 76
        raw = tomllib.loads(Path(a.config).read_text())
        lanes = [x for x in raw.get('agents', []) if x.get('name') == a.lane]
        if len(lanes) != 1 or lanes[0].get('human_gate_flag_holds') is not False:
            return 76
        # Open the runner's existing database without creating it or migrating it.
        with sqlite3.connect(Path(a.database).resolve().as_uri() + '?mode=ro', uri=True) as db:
            db.execute('PRAGMA query_only=ON')
            did = exact_decision(lanes[0].get('gate_owner_admission'), json.load(sys.stdin),
                                 a.actor, a.lane, db, a.attempt)
        if not did:
            return 76
        print(did)
        return 0
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return 76


if __name__ == '__main__':
    raise SystemExit(main())
