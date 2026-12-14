"""Resolve the repository scope used by ordinary workspace admission."""
from __future__ import annotations

from dataclasses import dataclass, replace
import logging
from pathlib import Path
import re
from urllib.parse import urlsplit

from . import acp_bridge, bob_checkout_scope, checkpoint_admission, prompt, repo_access, repo_admission, repo_requirements
from .mesh import MeshError
from .selection import parse_time
from .workspace import InventoryError, RepoSpec, WorkspaceError

log = logging.getLogger(__name__)
MERGE_SHA = "checkout_merge_sha"
_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")


class MergeScopeRefused(WorkspaceError):
    """Keep the ready attempt and its workspace state until scope can be proved."""


def _refresh_access(runner, *, expected_name=None) -> bool:
    """Require a current authenticated response for this lane and workspace."""
    try:
        response = runner.mesh.me()
        me = response.get("agent", response) if isinstance(response, dict) else None
        if (not isinstance(me, dict) or me.get("id") != runner.agent_id
                or (expected_name is not None and me.get("name") != expected_name)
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


def acp_gitlab_target(runner, attempt) -> acp_bridge.GitLabPublishTarget | None:
    """Pin publication to the exact leased repository still authorized to the lane."""
    username = runner.agent.gitlab_username
    if len(attempt.workspaces) != 1 or not username or not _refresh_access(runner):
        return None
    rows = [row for row in runner.pool.rows()
            if row["attempt"] == attempt.id and row["state"] == "leased" and row["path"] == attempt.workspaces[0]]
    if len(rows) != 1:
        return None
    lane, _, name = rows[0]["pool"].partition("/")
    spec = next((repo for repo in runner.lane_repos if repo.name == name), None)
    if lane != runner.agent.name or spec is None:
        return None
    identity = spec.project or _legacy_acp_gitlab_project(runner, spec)
    if not identity:
        return None
    provider, host, project = identity
    if provider != "gitlab" or repo_access.card_identity(runner.cfg.gitlab_url, project) != identity:
        return None
    return acp_bridge.GitLabPublishTarget(host, project, spec.remote, spec.branch, username)


def _legacy_acp_gitlab_project(runner, spec: RepoSpec) -> tuple:
    """Resolve the identity of an existing legacy grant without authorizing another pool."""
    if runner.access.mesh:
        return ()
    inventory = next((repo for repo in runner.cfg.host_repositories if repo.name == spec.name), None)
    if inventory is None or replace(inventory, project=(), pool_alias_of="", max_slots=spec.max_slots) != spec:
        return ()
    pinned = runner.pool.registered_repo(spec.name)
    if pinned is None or replace(pinned, max_slots=spec.max_slots) != spec:
        return ()
    return inventory.project if checkpoint_admission.clone_identity(pinned) == inventory.project else ()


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


def _merge_target(wait: dict, commit: str) -> tuple[str, str, str]:
    project, _, iid = str(wait.get("target") or "").rpartition("!")
    head = wait["merge"].get("sha")
    if (not _SHA.fullmatch(commit) or not isinstance(head, str) or not _SHA.fullmatch(head)
            or not repo_requirements.SAFE_PATH.fullmatch(project) or not iid.isdecimal()):
        raise MergeScopeRefused("post-merge checkout: exact GitLab merge proof unavailable")
    return project, iid, head


def _check_gitlab_merge(wait: dict, mr: dict, head: str, commit: str) -> None:
    if not isinstance(mr, dict):
        raise MergeScopeRefused("post-merge checkout: GitLab response lacks an MR")
    since = parse_time(str(wait.get("since") or ""))
    merged = parse_time(str(mr.get("merged_at") or ""))
    if (mr.get("state") != "merged" or mr.get("sha") != head or merge_commit(mr) != commit
            or not since or not merged or merged < since):
        raise MergeScopeRefused("post-merge checkout: GitLab head, merge commit or time differs from the wait")


def _merge_url_matches(url: object, origin: str, path: str) -> bool:
    try:
        parsed = urlsplit(str(url or ""))
    except ValueError:
        return False
    return parsed.scheme in ("http", "https") and parsed.netloc == origin and parsed.path.rstrip("/") == path


def _merge_binding(link: dict, task_id: str, iid: str, origin: str, path: str) -> dict:
    if not isinstance(link, dict):
        raise MergeScopeRefused("post-merge checkout: invalid Mesh MR binding")
    metadata = link.get("metadata")
    if metadata is None:
        metadata = {}
    if (not isinstance(link.get("id"), str) or not link["id"] or link.get("task_id") != task_id
            or link.get("provider") != "gitlab" or str(link.get("external_id")) != iid
            or link.get("link_type") not in repo_requirements.MR_TYPES
            or not _merge_url_matches(link.get("url"), origin, path) or not isinstance(metadata, dict)
            or metadata.get("role") == "review" or metadata.get("relation") == "relates_to"):
        raise MergeScopeRefused("post-merge checkout: Mesh MR binding differs from the confirmed merge")
    return metadata


def _merge_links(runner, task_id: str, origin: str, path: str) -> list[dict]:
    links, complete = runner.mesh.vcs_links_for_checkout(task_id)
    if not complete:
        raise MergeScopeRefused("post-merge checkout: exact Mesh MR binding missing or ambiguous")
    return [link for link in links if _merge_url_matches(link.get("url"), origin, path)]


def record_merge(runner, attempt, wait: dict, mr: dict, commit: str) -> bool:
    """Keep the wait armed until the Mesh binding records the confirmed merge."""
    merge = wait["merge"]
    try:
        _sync_merge(runner, attempt, wait, mr, commit)
    except (MergeScopeRefused, MeshError, OSError, ValueError) as exc:
        if isinstance(exc, MergeScopeRefused):
            reason = str(exc)
        elif isinstance(exc, MeshError):
            reason = f"Mesh HTTP {exc.status}"
        else:
            reason = type(exc).__name__
        if merge.get("link_sync_error") != reason:
            log.warning("%s: #%s MR %s merge sync held: %s",
                        runner.agent.name, attempt.task8, wait["target"], reason)
        merge["link_sync_error"] = reason
        return False
    merge.pop("link_sync_error", None)
    merge[MERGE_SHA] = commit
    return True


def _sync_merge(runner, attempt, wait: dict, mr: dict, commit: str, *, link: dict | None = None) -> dict:
    """Record exact delivery evidence, keeping an already validated link on resume."""
    project, iid, head = _merge_target(wait, commit)
    _check_gitlab_merge(wait, mr, head, commit)
    origin = urlsplit(runner.gitlab.base_url).netloc
    path = f"/{project}/-/merge_requests/{iid}"
    if link is None:
        links = _merge_links(runner, attempt.task_id, origin, path)
        if not links:
            # A wait can name another card's MR. Require a GitLab delivery reference
            # before creating a binding that checkout will trust.
            url = mr.get("web_url")
            card = re.escape(attempt.task8)
            named = (re.search(rf"(?:^|/){card}$", str(mr.get("source_branch") or ""), re.IGNORECASE)
                     or re.search(rf"#{card}(?![0-9a-f])", str(mr.get("title") or ""), re.IGNORECASE))
            if not named or not _merge_url_matches(url, origin, path):
                raise MergeScopeRefused("post-merge checkout: missing Mesh MR link and no GitLab delivery reference")
            links = [runner.mesh.add_merged_gitlab_link(attempt.task_id, iid, url)]
        if len(links) != 1:
            raise MergeScopeRefused("post-merge checkout: exact Mesh MR binding missing or ambiguous")
        link, = links
    metadata = _merge_binding(link, attempt.task_id, iid, origin, path)
    if metadata.get("merged_sha") not in (None, "", commit):
        raise MergeScopeRefused("post-merge checkout: Mesh MR binding differs from the confirmed merge")
    link_id = link["id"]
    if link.get("status") != "merged" or metadata.get("head_sha") != head:
        link = runner.mesh.sync_vcs_link(attempt.task_id, link_id)
        metadata = _merge_binding(link, attempt.task_id, iid, origin, path)
        if (link["id"] != link_id or link.get("status") != "merged" or metadata.get("head_sha") != head
                or metadata.get("merged_sha") not in (None, "", commit)):
            raise MergeScopeRefused("post-merge checkout: Mesh did not confirm the GitLab head and merge status")
    patch = {"implementation_sha": head, "merged_sha": commit}
    if any(metadata.get(key) != value for key, value in patch.items()):
        link = runner.mesh.patch_vcs_delivery(attempt.task_id, link_id, patch)
        metadata = _merge_binding(link, attempt.task_id, iid, origin, path)
        if (link["id"] != link_id or link.get("status") != "merged" or metadata.get("head_sha") != head
                or any(metadata.get(key) != value for key, value in patch.items())):
            raise MergeScopeRefused("post-merge checkout: Mesh did not record the confirmed merge SHAs")
    return link


def read_merge(runner, attempt, commit: str) -> Scope:
    """Revalidate the native wait's exact GitLab merge and the current typed Mesh binding."""
    wait = attempt.wait
    project, iid, head = _merge_target(wait, commit)
    if not runner.gitlab:
        raise MergeScopeRefused("post-merge checkout: exact GitLab merge proof unavailable")
    try:
        mr = runner.gitlab.get_mr(f"gitlab:{project}!{iid}")
        origin = urlsplit(runner.gitlab.base_url).netloc
        path = f"/{project}/-/merge_requests/{iid}"
        links = _merge_links(runner, attempt.task_id, origin, path)
    except (MeshError, OSError, ValueError) as exc:
        raise MergeScopeRefused("post-merge checkout: GitLab or Mesh evidence unreadable") from exc
    _check_gitlab_merge(wait, mr, head, commit)
    candidates = [link for link in links if link.get("link_type") in repo_requirements.MR_TYPES]
    if len(candidates) != 1:
        raise MergeScopeRefused("post-merge checkout: exact Mesh MR binding missing or ambiguous")
    link, = candidates
    metadata = _merge_binding(link, attempt.task_id, iid, origin, path)
    if (link.get("status") != "merged" or metadata.get("merged_sha") not in (None, "", commit)
            or metadata.get("head_sha", metadata.get("implementation_sha")) != head):
        raise MergeScopeRefused("post-merge checkout: Mesh MR binding differs from the confirmed merge")
    if not _refresh_access(runner):
        raise MergeScopeRefused("post-merge checkout: current repository permissions unavailable")
    if metadata.get("merged_sha") != commit or metadata.get("implementation_sha") != head:
        try:
            link = _sync_merge(runner, attempt, wait, mr, commit, link=link)
        except (MeshError, OSError, ValueError) as exc:
            raise MergeScopeRefused("post-merge checkout: Mesh merge metadata could not be synchronized") from exc
    # Treat the verified completed MR as the requirement for this wake.
    return Scope([{**link, "status": "open"}], canonical_aliases=True)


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
    canonical_aliases: bool = False

    def targets(self, runner, repos: list[RepoSpec]) -> set[str] | None:
        """Resolve the whole scope to admitted pools, or keep the lane inventory."""
        if self.pin:
            pool = bob_checkout_scope.pool_name(getattr(runner, "cfg", None))
            return {pool} if pool else None
        if not self.complete:
            return None
        try:
            required = checkpoint_admission.required_repositories(self.links)
        except (InventoryError, TypeError, ValueError, AttributeError):
            return None
        if not required:
            return None
        resolved: dict = {}
        aliases = []
        for repo in repos:
            ident = repo.project if runner.access.mesh else checkpoint_admission.clone_identity(repo, runner.pool.env)
            if ident not in required:
                continue
            if runner.pool.repos.get(repo.name) != repo:
                return None
            if self.canonical_aliases and repo.pool_alias_of:
                aliases.append((ident, repo.pool_alias_of))
                continue
            if ident in resolved:
                return None
            resolved[ident] = repo.name
        if any(resolved.get(ident) != primary for ident, primary in aliases):
            return None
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
