"""Resolve the repository scope used by ordinary workspace admission."""
from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path
import re
from urllib.parse import urlsplit

from . import bob_checkout_scope, checkpoint_admission, prompt, repo_access, repo_admission, repo_requirements
from .mesh import MeshError
from .selection import parse_time
from .workspace import InventoryError, RepoSpec, WorkspaceError

log = logging.getLogger(__name__)
MERGE_SHA = "checkout_merge_sha"
_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")


class MergeScopeRefused(WorkspaceError):
    """Keep the ready attempt and its workspace state until scope can be proved."""


def _refresh_access(runner) -> bool:
    """Require a current authenticated response for this lane and workspace."""
    try:
        response = runner.mesh.me()
        me = response.get("agent", response) if isinstance(response, dict) else None
        if (not isinstance(me, dict) or me.get("id") != runner.agent_id
                or not me.get("workspace_id") or me["workspace_id"] != runner.me.get("workspace_id")):
            return False
        raw = me.get(repo_access.FIELD)
        observed = repo_access.parse(raw) if raw is not None else None
        if runner.access.observe(me):
            runner._apply_access()
        # A stale or incomplete response cannot authorize the optimized path.
        return observed == runner.access.current
    except (MeshError, OSError, ValueError):
        return False


def merge_commit(mr: dict) -> str:
    value = mr.get("merge_commit_sha") or mr.get("squash_commit_sha")
    return value if isinstance(value, str) else ""


def merge_wake(runner, attempt) -> str | None:
    """Read the merge observer's ready receipt. Recognize already-ready native attempts on upgrade."""
    wait = attempt.wait
    merge = wait.get("merge") or {}
    if wait.get("kind") != "merge" or not wait.get("mesh_wait_id") or merge.get("job_trigger"):
        return None
    if MERGE_SHA in merge:
        commit = merge[MERGE_SHA]
        return commit if isinstance(commit, str) else ""
    met = runner.store.mark(attempt.agent, attempt.task_id, "met_wake")
    if not met or met[0] != attempt.id:
        return None
    project, _, iid = str(wait.get("target") or "").rpartition("!")
    prefix = f"MR !{iid} ({project}) merged at "
    suffix = ": deploy / verify as the task requires"
    event = prompt.wake_event(attempt.wake_text)
    if event.startswith(prefix) and event.endswith(suffix):
        return event.removeprefix(prefix).removesuffix(suffix)
    return None


def read_merge(runner, attempt, commit: str) -> Scope:
    """Revalidate the native wait's exact GitLab merge and the current typed Mesh binding."""
    wait = attempt.wait
    target = str(wait.get("target") or "")
    project, _, iid = target.rpartition("!")
    head = wait["merge"].get("sha")
    if (not runner.gitlab or not _SHA.fullmatch(commit) or not isinstance(head, str) or not _SHA.fullmatch(head)
            or not repo_requirements.SAFE_PATH.fullmatch(project) or not iid.isdecimal()):
        raise MergeScopeRefused("post-merge checkout: exact GitLab merge proof unavailable")
    try:
        mr = runner.gitlab.get_mr(f"gitlab:{target}")
        links, complete = runner.mesh.vcs_links_for_checkout(attempt.task_id)
    except (MeshError, OSError, ValueError) as exc:
        raise MergeScopeRefused("post-merge checkout: GitLab or Mesh evidence unreadable") from exc
    if not isinstance(mr, dict):
        raise MergeScopeRefused("post-merge checkout: GitLab response lacks an MR")
    since = parse_time(str(wait.get("since") or ""))
    merged = parse_time(str(mr.get("merged_at") or ""))
    if (mr.get("state") != "merged" or mr.get("sha") != head or merge_commit(mr) != commit
            or not since or not merged or merged < since):
        raise MergeScopeRefused("post-merge checkout: GitLab head, merge commit or time differs from the wait")
    origin = urlsplit(runner.gitlab.base_url).netloc
    path = f"/{project}/-/merge_requests/{iid}"
    candidates = []
    for link in links:
        if link.get("link_type") not in repo_requirements.MR_TYPES:
            continue
        try:
            url = urlsplit(str(link.get("url") or ""))
        except ValueError:
            continue
        if (url.scheme in ("http", "https") and url.netloc == origin and url.path.rstrip("/") == path):
            candidates.append(link)
    if not complete or len(candidates) != 1:
        raise MergeScopeRefused("post-merge checkout: exact Mesh MR binding missing or ambiguous")
    link, = candidates
    metadata = link.get("metadata") or {}
    if (not link.get("id") or link.get("task_id") != attempt.task_id or link.get("provider") != "gitlab"
            or str(link.get("external_id")) != iid or link.get("status") != "merged"
            or not isinstance(metadata, dict) or metadata.get("merged_sha") != commit
            or (metadata.get("implementation_sha") or metadata.get("head_sha")) != head):
        raise MergeScopeRefused("post-merge checkout: Mesh MR binding differs from the confirmed merge")
    if not _refresh_access(runner):
        raise MergeScopeRefused("post-merge checkout: current repository permissions unavailable")
    # Treat the verified completed MR as the requirement for this wake.
    return Scope([{**link, "status": "open"}])


def validate_merge_inventory(runner, attempt, repos, journal, rows) -> None:
    """The scoped wake can keep this attempt's workspace evidence under current admission."""
    admitted = {repo.name for repo in repos if runner.pool.repos.get(repo.name) == repo}
    leased = {row["path"]: row["pool"].split("/", 1)[1] for row in rows
              if row["attempt"] == attempt.id and row["state"] == "leased"}
    if (set(leased.values()) - admitted or {row["repo"] for row in journal} - admitted):
        raise MergeScopeRefused("post-merge checkout: a preserved repository is no longer admitted")
    for row in journal:
        path = row["target"] if row["phase"] == "active" else row["source"]
        if path not in attempt.workspaces:
            raise MergeScopeRefused("post-merge checkout: checkpoint is outside the attempt's workspaces")
        if row["phase"] == "active":
            if leased.get(path) != row["repo"]:
                raise MergeScopeRefused("post-merge checkout: active checkpoint has no matching lease")
            continue
        try:
            data = runner.pool._checkpoints().read(Path(row["checkpoint"]))
        except (WorkspaceError, OSError) as exc:
            raise MergeScopeRefused("post-merge checkout: checkpoint evidence unreadable") from exc
        meta = data.get("metadata") or {}
        if (not isinstance(meta, dict) or meta.get("task") != attempt.task_id
                or meta.get("attempt") != attempt.id or meta.get("repo") != row["repo"]
                or data.get("source") != path):
            raise MergeScopeRefused("post-merge checkout: checkpoint identity differs from the attempt")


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
    access_ok = not (fresh and expected) or _refresh_access(runner)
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
               if _refresh_access(runner) else None)
    return Scope(links, pin)


def recovery_scope(runner, task_id: str, repository: str) -> Scope | None:
    """Prove the live card, lane grant and host pool agree on one GitLab repository."""
    if not runner.gitlab or not _refresh_access(runner):
        return None
    try:
        links, complete = runner.mesh.vcs_links_for_checkout(task_id)
        wanted = repo_access.card_identity(runner.gitlab.base_url, repository)
        if not complete or checkpoint_admission.required_repositories(links) != {wanted}:
            return None
        scope = Scope(links)
        targets = scope.targets(runner, runner.lane_repos)
        if not targets:
            return None
        spec = runner.pool.repos[next(iter(targets))]
        if (checkpoint_admission.clone_identity(spec, runner.pool.env) != wanted
                or runner.pool.full(spec.name)):
            return None
        return scope
    except (MeshError, OSError, ValueError, InventoryError):
        return None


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
