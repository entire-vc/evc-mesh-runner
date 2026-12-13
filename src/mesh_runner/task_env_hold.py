"""Preserve held task routes and retire unsent attempts after a route change."""
from __future__ import annotations

import json
import os
import subprocess
import time

from . import single_start, unsent_owner_pause
from .adapters import neurohub
from .neurohub_work import NEUROHUB_ENV_HOLD
from .start_gate import GATE_HOLD_SECONDS
from .store import Attempt, Store


_ROUTE_HOLDS = (NEUROHUB_ENV_HOLD, "NeuroHub working scope no longer admitted", "NeuroHub text ")
_ROUTE_MARK = "task_env_held_route"


def _held_profile(store: Store, a: Attempt) -> str:
    mark = store.mark(a.agent, a.task_id, _ROUTE_MARK)
    if not mark or not mark[0]:
        return ""
    try:
        record = json.loads(mark[0])
    except ValueError:
        return ""
    if isinstance(record, dict) and record.get("attempt") == a.id:
        profile = record.get("profile")
        if isinstance(profile, str) and profile in neurohub.PROFILE_REFS:
            return profile
    return ""


def hold(runner, a: Attempt, note: str, expect: tuple[str, ...], *, profile: str = "") -> None:
    marks = None
    if note.startswith(_ROUTE_HOLDS) and not _held_profile(runner.store, a):
        if not profile:
            gate = runner._gate_of(a)
            if gate.get("RES_TASK_ROUTE") == gate.get("RES_PROFILE"):
                profile = gate.get("RES_TASK_ROUTE") or ""
        if profile in neurohub.PROFILE_REFS:
            # The release drops the reservation mark. Keep only its nonsecret route binding.
            marks = {_ROUTE_MARK: json.dumps({"attempt": a.id, "profile": profile})}
    runner._neurohub_admits.pop(a.id, None)
    runner._release_gate(a, "task-env-held")
    runner._release_checkout(a)
    if runner.life.to_ready(a, marks=marks, expect=expect, pid=0, stamp="", note=note):
        runner._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
        runner._log_hold("task environment", a.task8, note)


def route_changed(store: Store, a: Attempt, harness: str, env: dict) -> bool:
    if not a.note.startswith(_ROUTE_HOLDS):
        return False
    previous = _held_profile(store, a)
    if not previous:
        # Older holds retain the attempt harness after the reservation has been released.
        return harness != a.harness
    account = neurohub.account_ref(harness, env)
    return f"{account}/api" != previous


def _retire_unsent(runner, a: Attempt, session_env) -> None:
    # The outbox survives an unproven send and some pre-send retries reset turns to zero.
    # Keep it and any real wait, native session, or workspace checkpoint with its attempt.
    if (a.mode not in ("work", "review")
            or a.turns or a.wait or a.pid or a.session_id or a.log_path or a.id in runner.procs
            or runner.pool._checkpoint_rows(a.id) or runner._maintenance_held(a)
            or unsent_owner_pause.held(runner, a)
            or single_start.hold(runner.store, a.agent, a.task_id, resume=True)):
        return
    try:
        # Observe the start route without applying it to the shared adapter or pool.
        runner._check_runtime_identity(os.environ)
        task_route = runner._task_route(a.task_id)
        env = runner._read_env(a.task_id, task_route, reason="start")
        runner._check_runtime_identity(session_env(env))
    except (RuntimeError, OSError, subprocess.SubprocessError):
        return
    _, lane_harness, _ = runner._route_env(env)
    harness = task_route or lane_harness
    if harness in neurohub.HARNESSES and not (
            neurohub.account_ref(harness, env) and neurohub.route_generation(env)
            and env.get(neurohub.PILOT_VAR) == "1"):
        return
    if route_changed(runner.store, a, harness, env) and runner.store.get(a.id) == a:
        runner._finish(a, "aborted", "config_drift_unsent_retired")
        runner._clear_resume_hold(a.id)


def check_wakes(runner, mono: float, session_env) -> None:
    for a in runner.store.by_state(runner.agent.name, ("waiting", "ready")):
        if (a.note.startswith(_ROUTE_HOLDS)
                and mono - runner._last_wake_check.get(a.id, 0) >= runner.cfg.wake_poll_seconds):
            runner._guard(a, "retire-unsent-env-hold", lambda attempt: _retire_unsent(runner, attempt, session_env))
