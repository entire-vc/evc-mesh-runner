"""Return clean worktrees during WAIT and reconcile them at native launch."""
from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from . import local_canon, prompt
from .adapters.acp import ACPAdapter
from .adapters.base import group_alive
from .store import Attempt

if TYPE_CHECKING:
    from .runner import AgentRunner


def key(a: Attempt) -> str:
    return "wait_worktrees:" + a.id


def released(runner: AgentRunner, a: Attempt) -> dict[str, str]:
    saved = runner.store.mark(a.agent, a.task_id, key(a))
    return json.loads(saved[0]) if saved and saved[0] else {}


def release(runner: AgentRunner, a: Attempt) -> None:
    def stopped_wait(attempt: Attempt) -> None:
        if (not attempt.workspaces or runner._maintenance_held(attempt)
                or attempt.wait.get("unsent_scope_recovery") or attempt.wait.get("interactive_prompt_intent")
                or attempt.wait.get("kind") in ("native", "neurohub-result")):
            return
        proc = runner.procs.get(attempt.id)
        if (proc is not None and proc.poll() is None) or group_alive(attempt.pid, attempt.stamp):
            return
        pinned = {b["repo"] for b in local_canon.bindings(runner, attempt)}
        runner.pool.release_clean(attempt, key(attempt), pinned=pinned)
        runner._wait_worktrees_to_reconcile.discard(attempt.id)

    runner._guard(a, "wait-worktree-release", stopped_wait)


def lease(runner: AgentRunner, a: Attempt, repo: str, previous: dict[str, str]) -> str:
    if repo in previous:
        return str(runner.pool.lease(a.id, repo, preferred_path=previous[repo]))
    return str(runner.pool.lease(a.id, repo))


def reconcile_refused_launch(runner: AgentRunner, a: Attempt, fresh: list[str], previous: dict[str, str],
                             prior_workspaces: list[str]) -> None:
    if not fresh:
        return
    current = runner.store.get(a.id)
    if current is None or current.state != "ready" or current.pid:
        return
    if current.note.startswith("launch readiness "):
        # A recovered lease can reach admission before it is listed in the attempt.
        # Restore the original list while returning only leases acquired on this resume.
        runner.pool.release(a.id, paths=fresh)
        runner.store.update(current, workspaces=prior_workspaces)
        runner.store.event(a.id, "resume_readiness_fresh_slots_reconciled", json.dumps({"count": len(fresh)}))
    elif current.note.startswith("runtime-identity:"):
        # Return the reissued clean slots after a native launch refusal. Keep
        # the previous paths so the next wake can recover the same session.
        paths = {path for path in fresh if Path(path).parent.name in previous}
        if paths:
            runner.pool.release_clean(current, paths=paths)


def keep_session(runner: AgentRunner, a: Attempt, previous: dict[str, str]) -> bool:
    if (not a.session_id or set(previous.values()) <= set(a.workspaces)
            or isinstance(runner.adapter_for(a.harness), ACPAdapter)):
        return True
    if runner.cfg.runtime_identity is not None:
        runner._hold_task_env(a, "runtime-identity: moved native session requires owner reconciliation", ("ready",))
        return False
    runner.store.event(a.id, "session_restart", "path_changed")
    runner.store.update(a, session_id="")
    return True


def notice(a: Attempt, previous: dict[str, str]) -> str:
    if not previous:
        return ""
    return ("\n[runner] Clean workspaces returned to the pool during this wait. "
            "Check HEAD and the checked-out branch before editing. Current leased workspaces: "
            + json.dumps(prompt.workspace_paths(a.workspaces, a.harness)))
