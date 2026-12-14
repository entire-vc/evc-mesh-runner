"""Semantic evidence for a refusal before the first working turn."""

import hashlib
import json
import os
import re
import subprocess
import time
from datetime import datetime
from functools import cache
from pathlib import Path

from . import __version__, chat_diag, local_canon
from .catalog import EVIDENCE_MAX_AGE, read_json
from .checkpoint import manifest_digest
from .checkpoint_admission import clone_identity, required_repositories
from .mesh import MeshError
from .runner_messages import LEGACY_CAPACITY_REFUSAL
from .selection import parse_time
from .store import now
from .workspace import InventoryError, OwnershipAdmissionRefused, WorkspaceError
from .workspace_scope import metadata_only

# Slot saturation, an unnamed pool, and generic capacity errors still use the
# bounded retry path. A named quota condition can wait for scoped evidence.
NAMED_QUOTA = re.compile(r"\bpool_(exhausted|threshold|transfer):([A-Za-z0-9][A-Za-z0-9_.:/-]*)")
QuotaSnapshot = tuple[datetime, dict[str, dict]]


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def quota_reason(output: str, pool: str) -> str:
    for line in output.splitlines():
        line = line.strip()
        if LEGACY_CAPACITY_REFUSAL.match(line) or re.match(r"[A-Z][A-Z0-9_]{0,40}=", line):
            continue
        if (match := NAMED_QUOTA.search(line)) and match[2] == pool:
            return f"pool_{match[1]}"
    return ""


def pool_version(observation: dict) -> list:
    if observation.get("verified") is not True or observation.get("state") not in (
            "available", "exhausted", "threshold", "transfer"):
        return []
    return [observation.get("state"), observation.get("window"), observation.get("reset_at")]


def observation_snapshot(observation: dict) -> dict:
    return {"version": pool_version(observation), "observed_at": observation["observed_at"]}


def remember_pool_blocks(sources: dict, observations: dict[str, dict], blocked_at: datetime | None):
    updated = sources.copy()
    for source, observation in observations.items():
        if observation["state"] == "available":
            continue
        observed_at = observation_time(observation)
        previous = observation_time(sources.get(source, {}))
        if previous is None or observed_at >= previous:
            updated[source] = observation_snapshot(observation)
        if blocked_at is None or observed_at > blocked_at:
            blocked_at = observed_at
    return updated, blocked_at


def pool_change(held: dict, observations: dict[str, dict]) -> tuple[bool, dict | None]:
    sources = held.get("sources", {})
    last_block = observation_time(held)
    updated, blocked_at = remember_pool_blocks(sources, observations, last_block)

    for source, observation in observations.items():
        if observation["state"] != "available":
            continue
        observed_at = observation_time(observation)
        if blocked_at and observed_at <= blocked_at:
            continue
        previous = sources.get(source)
        # A newly visible source can publish evidence sampled before the gate ran.
        # A source we already knew must both advance and change its semantic state.
        if previous is None or (observed_at > observation_time(previous)
                                and pool_version(observation) != previous["version"]):
            return True, None
    if updated != sources or blocked_at != last_block:
        # Preserve evidence when a source disappears or the process restarts.
        return False, {**held, "sources": updated, "observed_at": blocked_at.isoformat()}
    return False, None


def observation_time(observation: dict):
    stamp = observation.get("observed_at")
    return parse_time(stamp) if isinstance(stamp, str) else None


def fresh_observation_time(observation, current):
    if not isinstance(observation, dict) or not pool_version(observation):
        return None
    observed = observation_time(observation)
    if observed is not None and -30 <= (current - observed).total_seconds() <= EVIDENCE_MAX_AGE:
        return observed
    return None


def pool_observations(pool: str, snapshot: QuotaSnapshot) -> dict[str, dict]:
    checked_at, sources = snapshot
    observations = {source: pools.get(pool) for source, pools in sources.items()}
    return {source: observation for source, observation in observations.items()
            if fresh_observation_time(observation, checked_at) is not None}


def ownership_version(ar, task: dict, required=None, *, read_links: bool = False) -> str:
    _, note = ar._ownership_checkpoint_note(task["id"], task)
    source = ar.store.get(note["attempt"]) if note else None
    workspaces = sorted(source.workspaces) if source else []
    rows = ar.pool._checkpoint_rows(note["attempt"]) if note else []
    snapshots = []
    for row in rows:
        try:
            manifest = manifest_digest(Path(row["checkpoint"]))
        except (OSError, WorkspaceError):
            manifest = ""
        snapshots.append([row[k] for k in ("repo", "source", "checkpoint", "phase", "target")] + [manifest])
    names = {row["repo"] for row in rows}
    names.update(Path(path).parent.name for path in (workspaces or note.get("workspaces", [])))
    binding = [note.get(k) for k in ("attempt", "task", "lane")] + [sorted(note.get("workspaces", []))]
    local_grants = local_canon.pending_handbacks(ar, task['id']) if note else {}
    scope = [local_grants] if local_grants else []
    if local_grants or names & {source.spec.name for source in ar.cfg.local_canon_repositories}:
        # A local handback can depend on configuration outside its own repository grant.
        scope.append(ar.cfg.native_config_preimage)
    if not ar.access.mesh:
        admitted = names & {r.name for r in ar.lane_repos}
        withdrawn_specs = [r for r in ar.cfg.host_repositories if r.name in names - admitted and r.project]
        withdrawn = {r.project for r in withdrawn_specs}
        if withdrawn:
            if read_links:
                required = required_repositories(ar.mesh.vcs_links(task['id']))
            # A remote repair can resolve an ambiguous binding without changing the configured grant.
            retained = {clone_identity(spec, ar.pool.env) for spec in ar.lane_repos}
            actual = {spec.name: clone_identity(spec, ar.pool.env) for spec in withdrawn_specs}
            collisions = sorted(withdrawn & retained)
            scope.extend((sorted(withdrawn), sorted(withdrawn & (required or set())), actual, collisions))
        return digest([binding, workspaces, snapshots, sorted(admitted), *scope])

    configured = [r for r in (*ar.cfg.host_repositories, *ar.agent.repos) if r.name in names]
    sources = {r.name: r for r in configured}

    @cache
    def identity(spec):
        return clone_identity(spec, ar.pool.env)

    identities = {name: identity(spec) for name, spec in sources.items()}
    projects = {ident for ident in identities.values() if ident is not None}
    candidates = [r for r in ar.lane_repos if r.project in projects]
    registered = [ar.pool.repos[r.name] for r in candidates if r.name in ar.pool.repos]
    grant = ar.access.current
    missing = projects - {r.project for r in candidates}
    detached = {ident for ident in missing if grant is not None and not grant.allows(ident)}

    if read_links and detached:
        # Only separation needs proof that a revoked snapshot is ancillary.
        required = required_repositories(ar.mesh.vcs_links(task["id"]))

    def specs(repos, observe=False):
        return sorted((r.name, str(r.base), r.remote, r.project, r.pool_alias_of,
                       identity(r) if observe else None) for r in repos)

    return digest([binding, workspaces, snapshots, identities, specs(configured),
                   specs(candidates, True), specs(registered, True),
                   sorted(detached), sorted(detached & (required or set())), *scope])


class Holds:
    """Lane-owned refusal marks and prestart evidence. The start gate still admits the writer."""

    def __init__(self, ar, recheck_seconds: int, task_hold_seconds: int, task_profile_var: str):
        self.ar = ar
        self.recheck_seconds = recheck_seconds
        self.task_hold_seconds = task_hold_seconds
        self.task_profile_var = task_profile_var
        self.catalog_pools: dict[str, dict] = {}
        self.checked: dict[tuple[str, str], float] = {}

    def _save(self, task_id: str, mode: str, refusal: dict) -> None:
        self.ar.store.mark(self.ar.agent.name, task_id, f"prestart:{mode}", json.dumps(refusal))

    def save_ownership(self, task: dict, mode: str, refusal: OwnershipAdmissionRefused) -> None:
        self._save(task["id"], mode, {
            "reason": str(refusal), "kind": "ownership", "check_links": refusal.required is not None,
            "runner_release": __version__, "version": ownership_version(self.ar, task, refusal.required),
        })

    def _workspace(self) -> str:
        return self.ar.me.get("workspace_id") or ""

    def quota_snapshot(self) -> QuotaSnapshot:
        checked_at = now()
        # The external controller may publish a shared observation cache; override
        # with MESH_RUNNER_CONTROLLER_POOLS_FILE when a custom path is used.
        override = (os.environ.get("MESH_RUNNER_CONTROLLER_POOLS_FILE") or "").strip()
        controller = (
            Path(override).expanduser()
            if override
            else Path.home() / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        )
        configured = self.ar.agent.quota_observations_file
        paths = {"local": configured or controller}
        sources = {}
        if not configured:
            sources["catalog"] = self.catalog_pools.get(self._workspace(), {})
        elif configured != controller:
            paths["controller"] = controller
        for source, path in paths.items():
            pools = (read_json(path) or {}).get("pools")
            if isinstance(pools, dict):
                sources[source] = pools
        return checked_at, sources

    def _route(self, task_id: str) -> str | None:
        ar = self.ar
        try:
            route = ar._task_route(task_id)
            env, harness, profile = ar._route_env(ar._read_env(task_id, route, reason="start"))
        except (chat_diag.EnvDenied, OSError, ValueError, subprocess.SubprocessError):
            return None
        if route:
            harness, profile = route, ar._base_adapter_profile(route)
        return digest([harness, str(profile or ""), env.get(self.task_profile_var, "").strip()])

    def save_quota(self, task_id: str, mode: str, refusal: dict, *, env_checked: bool = False) -> None:
        ar = self.ar
        if env_checked:
            harness = ar._routed_harness
            route = digest([harness, ar._current_adapter_profile(harness), ar._task_profile])
        else:
            route = self._route(task_id)
        self._save(task_id, mode, {**refusal, "route": route})

    def _quota_refusal(self, pool: str, quota: str, reason: str, snapshot: QuotaSnapshot) -> dict:
        observations = pool_observations(pool, snapshot)
        sources = {source: observation_snapshot(observation) for source, observation in observations.items()}
        last_block = max((observation_time(observation) for observation in observations.values()
                          if observation["state"] != "available"), default=None)
        # Keep a verified block published during the call. Availability published
        # during the call must remain a change relative to the pre-admit snapshot.
        sources, last_block = remember_pool_blocks(
            sources, pool_observations(pool, self.quota_snapshot()), last_block)
        return {
            "kind": "quota", "reason": f"{quota}:{pool}", "diagnostic": reason,
            "pool": pool, "workspace": self._workspace(),
            "observed_at": last_block.isoformat() if last_block else None, "sources": sources,
        }

    def _recheck(self, task_id: str, mode: str) -> bool:
        # Bound route and typed VCS queries independently of the wait.
        current = time.monotonic()
        key = (task_id, mode)
        if current < self.checked.get(key, 0):
            return False
        self.checked = {k: t for k, t in self.checked.items() if t > current}
        self.checked[key] = current + self.recheck_seconds
        return True

    def _ownership_changed(self, task: dict, mode: str, held: dict, reconcile: bool) -> bool:
        # A release can change admission policy even when the checkpoint evidence is identical.
        if held.get("runner_release") != __version__:
            return True
        if metadata_only(task, mode):
            return True
        read_links = held["check_links"]
        if read_links and (not reconcile or not self._recheck(task["id"], mode)):
            return False
        try:
            version = ownership_version(self.ar, task, read_links=read_links)
        except (MeshError, InventoryError, OSError, ValueError, TypeError):
            return False
        return held["version"] != version

    def _quota_changed(self, task_id: str, mode: str, held: dict, reconcile: bool) -> bool:
        workspace, pool = self._workspace(), held["pool"]
        if workspace != held["workspace"]:
            return bool(held["workspace"] and workspace)
        observations = pool_observations(pool, self.quota_snapshot())
        reopened, updated = pool_change(held, observations)
        if reopened:
            if reconcile:
                self.ar._clear_pool_gate_hold(pool)
            return True
        if not reconcile:
            return False
        if updated:
            held = updated
            self._save(task_id, mode, held)
        if self._recheck(task_id, mode) and (route := self._route(task_id)):
            if held["route"]:
                return route != held["route"]
            self._save(task_id, mode, {**held, "route": route})
        return False

    def reason(self, task: dict, mode: str, reconcile: bool) -> str:
        ar = self.ar
        task_id = task["id"]
        key = f"prestart:{mode}"
        raw = ar.store.mark(ar.agent.name, task_id, key)
        if not raw or not raw[0]:
            return ""
        try:
            held = json.loads(raw[0])
        except ValueError:
            return ""
        if held["kind"] == "ownership":
            changed = self._ownership_changed(task, mode, held, reconcile)
            reason = held["reason"]
        else:
            changed = self._quota_changed(task_id, mode, held, reconcile)
            reason = f"gate: {held['diagnostic']}"
        if not changed:
            return reason
        if reconcile:
            ar.store.mark(ar.agent.name, task_id, key, "")
            self.checked.pop((task_id, mode), None)
            if held["kind"] == "quota" and ar._gate_hold.get(task_id, (None,))[0] == held["diagnostic"]:
                ar._gate_hold.pop(task_id, None)
        return ""

    def record_pool_hold(self, pool_ref: str, reason: str, task_id: str,
                         phase: str, out: str, gate: dict, snapshot: QuotaSnapshot | None) -> None:
        """Record a pool-scoped hold with bounded exponential backoff without blocking
        tasks routed to other pools."""
        ar = self.ar
        quota = quota_reason(out, pool_ref) if phase == "admit" else ""
        refusal = self._quota_refusal(pool_ref, quota, reason, snapshot) if quota and snapshot else None
        if refusal:
            ar._gate_quota_refusal = refusal
        existing = ar._pool_gate_hold.get(pool_ref)
        now_mono = time.monotonic()
        if existing and now_mono < existing["until"]:
            existing["tasks"].add(task_id)
            if refusal:
                existing["quota_refusal"] = refusal
            ar._gate_pool_held = pool_ref
            ar._gate_hold[task_id] = (reason, existing["until"])
            return
        key = ("pool", pool_ref, reason)
        failures = min(ar._gate_failures.get(key, 0) + 1, 4)
        ar._gate_failures = {
            **{k: v for k, v in ar._gate_failures.items()
               if not (len(k) >= 2 and k[0] == "pool" and k[1] == pool_ref)},
            key: failures,
        }
        until = now_mono + min(self.recheck_seconds * 2 ** (failures - 1), self.task_hold_seconds)
        task_override = ar._task_route(task_id)
        res_profile = str(gate.get("RES_PROFILE") or "")
        res_task_route = str(gate.get("RES_TASK_ROUTE") or "")
        if phase == "admit":
            harness = ar._routed_harness
            profile = ar._current_adapter_profile(harness)
        elif not ar.agent.env_command:
            harness = task_override or ar.agent.harness
            profile = ar._base_adapter_profile(harness)
        else:
            harness, profile = "", ""
        ar._gate_pool_held = pool_ref
        ar._pool_gate_hold[pool_ref] = {
            "pool": pool_ref,
            "quota_refusal": refusal,
            "reason": reason,
            "until": until,
            "source": task_id,
            "tasks": {task_id},
            "res_profile": res_profile,
            "res_task_route": res_task_route,
            "harness": harness,
            "profile": profile,
            "card_routed": bool(task_override or res_task_route),
            "slot_only": any(LEGACY_CAPACITY_REFUSAL.match(line.strip()) or "pool_full:" in line
                             for line in out.splitlines() if line.strip()),
        }
        ar._gate_hold[task_id] = (reason, until)
