"""Resolve the repository scope used by ordinary workspace admission."""
from __future__ import annotations

from dataclasses import dataclass
import logging

from . import bob_checkout_scope, checkpoint_admission, repo_admission
from .mesh import MeshError
from .workspace import InventoryError, RepoSpec

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Scope:
    links: list[dict]
    pin: str | None = None
    complete: bool = True

    def targets(self, runner, repos: list[RepoSpec]) -> set[str] | None:
        """Resolve the whole scope to admitted pools, or keep the lane inventory."""
        if self.pin:
            return {bob_checkout_scope.POOL}
        if not self.complete:
            return None
        try:
            required = checkpoint_admission.required_repositories(self.links)
        except (InventoryError, TypeError, ValueError, AttributeError):
            return None
        if not required:
            return None
        resolved: dict = {}
        for repo in repos:
            ident = repo.project if runner.access.mesh else checkpoint_admission.clone_identity(repo, runner.pool.env)
            if ident not in required:
                continue
            if ident in resolved or runner.pool.repos.get(repo.name) != repo:
                return None
            resolved[ident] = repo.name
        return set(resolved.values()) if resolved.keys() == required else None


def visible_links(runner, task_id: str) -> list[dict]:
    try:
        return runner.mesh.vcs_links(task_id)
    except (MeshError, OSError) as exc:
        log.warning("%s: VCS scope unreadable for #%s: %s", runner.agent.name, task_id[:8], exc)
        return []


def read(runner, task: dict | None, mode: str, *, fresh: bool = False,
         expected: str | None = None) -> Scope:
    if not task:
        return Scope([])
    if runner.cfg.bob_checkout_scope is None:
        return Scope(visible_links(runner, task["id"]))
    access_ok = not (fresh and expected) or bob_checkout_scope.refresh_access(runner)
    try:
        links, complete = runner.mesh.vcs_links_for_checkout(task["id"])
    except (MeshError, OSError) as exc:
        log.warning("%s: checkout scope unreadable for #%s: %s", runner.agent.name, task["id"][:8], exc)
        return Scope([], complete=False)
    if not complete:
        return Scope(links, complete=False)
    if not access_ok:
        return Scope(links)
    pin = bob_checkout_scope.pin(runner, task, mode, links)
    if fresh and pin and not expected:
        pin = (bob_checkout_scope.pin(runner, task, mode, links)
               if bob_checkout_scope.refresh_access(runner) else None)
    return Scope(links, pin)


def candidate_fits(runner, task: dict, mode: str) -> bool:
    """Make an advisory selection under pressure. The start rechecks after Mesh checkout."""
    if runner.pool.disk_hold():
        return False
    if runner._workspace_free_candidate(task, mode):
        return True
    carried_from, carried = runner._turn_cap_carry(task["id"])
    lane = runner.lane_repos
    scope = read(runner, task, mode)
    targets = scope.targets(runner, lane)
    if scope.pin:
        task["_bob_checkout_pin"] = scope.pin
    if targets is None and not carried_from:
        return False
    _, note = runner._ownership_checkpoint_note(task["id"], task)
    snapshots = {row["repo"] for row in runner.pool._checkpoint_rows(note["attempt"])} if note else set()
    plan = repo_admission.workspace_plan(lane, targets, snapshots | set(carried))
    return all(not runner.pool.full(repo.name) or (repo.name not in snapshots
               and runner.pool.inheritable(carried.get(repo.name), carried_from)) for repo in plan)
