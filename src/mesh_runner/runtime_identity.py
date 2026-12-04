"""Assert an operator-provisioned process identity; never drop privileges or migrate state."""
from __future__ import annotations

import os
import hashlib
import json
from uuid import uuid4
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

RESUME_HOLD = 'runtime_resume_hold'
RESUME_NOTE = 'runtime-identity: native resume requires owner reconciliation'


def resume_held(store, attempt) -> bool:
    # A malformed or older attempt's outstanding hold also fails closed. Only
    # the explicit operator command may clear this task-scoped barrier.
    return bool((store.mark(attempt.agent, attempt.task_id, RESUME_HOLD) or ('',))[0])


def hold_resume(store, attempt, cause: str) -> bool:
    from .lifecycle import AttemptStateMachine

    record = dict(version=1, generation=str(uuid4()), attempt=attempt.id,
                  session=attempt.session_id, harness=attempt.harness, cause=cause)
    return AttemptStateMachine(store).to_ready(
        attempt, marks={RESUME_HOLD: json.dumps(record, sort_keys=True)},
        expect=('starting', 'running', 'unknown', 'ready'),
        pid=0, stamp='', note=RESUME_NOTE)


def rearm_resume(store, agent: str, task: str, attempt: str, session: str,
                 reason: str, *, apply=False, hold_sha256='') -> dict:
    """Offline operator acknowledgement, not native compatibility or stop proof.

    The CLI holds the state lock as its unprivileged owner. Exact attempt/SID
    and hold generation prevent a stale acknowledgement from clearing a later
    refusal. Every ordinary admission and local native-file check still runs.
    """
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
        raise ValueError('nonempty nonsecret reconciliation reason required (max 1000 characters)')
    store.db.execute('BEGIN IMMEDIATE' if apply else 'BEGIN')
    try:
        a = store.get(attempt)
        if (not a or a.agent != agent or a.task_id != task or not session
                or a.session_id != session or a.state != 'ready' or a.pid or a.stamp):
            raise ValueError('exact idle ready attempt and retained session required')
        if store.db.execute("SELECT 1 FROM attempts WHERE agent=? AND state IN "
                            "('starting','running','unknown') LIMIT 1", (agent,)).fetchone():
            raise ValueError('lane has an active or unresolved writer')
        raw = (store.mark(agent, task, RESUME_HOLD) or ('',))[0]
        try:
            record = json.loads(raw)
            valid = (record['version'] == 1 and record['attempt'] == attempt
                     and record['session'] == session and record['harness'] == a.harness
                     and bool(record['generation']))
        except (ValueError, KeyError, TypeError):
            valid = False
        if not valid:
            raise ValueError('no matching native resume hold')
        digest = hashlib.sha256(raw.encode()).hexdigest()
        if (hold_sha256 and hold_sha256 != digest) or (apply and hold_sha256 != digest):
            raise ValueError('exact current hold SHA256 required')
        result = dict(eligible=True, applied=apply, agent=agent, task=task, attempt=attempt,
                      session=session, hold_sha256=digest, normal_admission_required=True)
        if apply:
            store.mark(agent, task, RESUME_HOLD, '')
            store.event(attempt, 'runtime_resume_rearmed', json.dumps({
                'hold_sha256': digest, 'reason': reason.strip(), 'uid': os.getuid()}, sort_keys=True))
        store.db.execute('COMMIT')
        return result
    except BaseException:
        store.db.execute('ROLLBACK')
        raise


@dataclass(frozen=True)
class RuntimeIdentity:
    uid: int
    gid: int
    groups: tuple[int, ...]
    home: str
    source_uid: int


def parse(raw: dict | None) -> RuntimeIdentity | None:
    if raw is None:
        return None
    if not isinstance(raw, dict) or set(raw) != {'uid', 'gid', 'groups', 'home', 'source_uid'}:
        raise ValueError('runtime-identity: exact uid/gid/groups/home/source_uid pin required')
    if any(type(raw[k]) is not int or raw[k] <= 0 for k in ('uid', 'gid', 'source_uid')):
        raise ValueError('runtime-identity: non-root numeric identities required')
    groups = raw['groups']
    if (not isinstance(groups, list) or not groups
            or any(type(g) is not int or g <= 0 for g in groups)
            or len(groups) != len(set(groups)) or raw['gid'] not in groups):
        raise ValueError('runtime-identity: distinct non-root groups including primary gid required')
    home = raw['home']
    if (not isinstance(home, str) or not Path(home).is_absolute()
            or str(Path(home).resolve()) != home or raw['uid'] == raw['source_uid']):
        raise ValueError('runtime-identity: canonical absolute home and distinct source uid required')
    return RuntimeIdentity(raw['uid'], raw['gid'], tuple(sorted(groups)), home, raw['source_uid'])


def check(pin: RuntimeIdentity | None, env: Mapping[str, str]) -> None:
    if pin is None:
        return
    # Programmatic config must obey the same contract as TOML config.
    parse(dict(uid=pin.uid, gid=pin.gid, groups=list(pin.groups), home=pin.home,
               source_uid=pin.source_uid))
    if (os.getuid() != pin.uid or os.geteuid() != pin.uid
            or os.getgid() != pin.gid or os.getegid() != pin.gid
            or tuple(sorted(set(os.getgroups()) | {os.getegid()})) != pin.groups):
        raise ValueError('runtime-identity: process uid/gid/groups mismatch')
    if env.get('HOME') != pin.home:
        raise ValueError('runtime-identity: home mismatch')
    for key, default in (('CODEX_HOME', '.codex'), ('CLAUDE_CONFIG_DIR', '.claude')):
        path = Path(env[key]) if key in env else Path(pin.home) / default
        if not path.is_absolute() or not path.resolve().is_relative_to(pin.home):
            raise ValueError('runtime-identity: native config outside pinned home')
