"""Read-only planning for an exact, fresh NeuroHub recovery intent."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from uuid import UUID

from . import checkpoint_admission, delivery_recovery, delivery_resolution, interactive, lifecycle, repo_access, single_start
from .adapters.base import group_alive
from .config import ConfigError, load
from .mesh import MeshClient, MeshError
from .store import OPEN, Store
from .workspace import InventoryError

ENV = "MESH_RUNNER_NEUROHUB_RECOVERY"
PHASE = "neurohub-recovery-preflight"
PROFILE = "deepseek/neurohub/api"
HARNESS = "deepseek"
ROLE = "tester"
# This release authorizes one historical recovery scope. The digest covers the
# whole scope before any caller-provided identity is sent to Mesh.
SCOPE_FIELDS = ("task_id", "project_id", "lane", "repository", "previous_attempt", "previous_generation")
AUTHORIZED_SCOPE = "b8a674f6e3910f2246c6012d9f3b8017c42ede134ae7a811c08b4336399d7b91"


def scope_digest(scope):
    values = [scope[key] for key in SCOPE_FIELDS]
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def require_authorized_scope(scope):
    if scope_digest(scope) != AUTHORIZED_SCOPE:
        raise single_start.Denied("NeuroHub recovery scope is outside this release's authorization")


def validate_scope(scope, task, lane, intent):
    uuids = {"task_id", "agent_id", "project_id", "intent_id", "previous_attempt"}
    expected = uuids | {"version", "lane", "role", "repository", "previous_generation", "profile_id"}
    if (not isinstance(scope, dict) or set(scope) != expected or type(scope["version"]) is not int
            or scope["version"] != 1 or scope["lane"] != lane or scope["task_id"] != task
            or scope["intent_id"] != intent or scope["profile_id"] != PROFILE or scope["role"] != ROLE
            or scope["previous_attempt"] == intent or type(scope["previous_generation"]) is not int
            or scope["previous_generation"] < 1
            or repo_access.normalize_path(scope["repository"]) != scope["repository"]):
        raise single_start.Denied("invalid NeuroHub recovery scope")
    for key in uuids:
        single_start._uuid(scope[key])
    require_authorized_scope(scope)


def _scope(cfg, agent, mesh, *, intent_id, task_id, project_id, repository,
           previous_attempt, previous_generation):
    for value in (intent_id, task_id, project_id, previous_attempt):
        single_start._uuid(value)
    if intent_id == previous_attempt:
        raise ValueError("the intent must have a fresh UUID")
    if type(previous_generation) is not int or previous_generation < 1:
        raise ValueError("positive previous checkout generation required")
    if not agent.api_optin or not agent.neurohub_work_tasks or not agent.start_gate_command:
        raise ValueError("lane does not have NeuroHub work routing and a start gate")
    if repo_access.normalize_path(repository) != repository:
        raise ValueError("canonical repository required")
    authorized = {
        "task_id": task_id, "project_id": project_id, "lane": agent.name, "repository": repository,
        "previous_attempt": previous_attempt, "previous_generation": previous_generation,
    }
    require_authorized_scope(authorized)
    inventory = {repo.project for repo in cfg.host_repositories if repo.project
                 and repo.project[0] == "gitlab" and repo.project[2] == repository}
    if len(inventory) != 1:
        raise ValueError("repository is missing or ambiguous in host inventory")
    wanted = next(iter(inventory))
    owner = mesh.me()
    agent_id = single_start._uuid(owner.get("id"))
    if not repo_access.parse(owner.get(repo_access.FIELD)).allows(wanted):
        raise ValueError("repository grant is missing")
    task = mesh.task(task_id)
    if isinstance(task, dict):
        task = task.get("task", task)
    if not isinstance(task, dict) or task.get("id") != task_id or task.get("project_id") != project_id:
        raise ValueError("recovery task/project changed")
    links, complete = mesh.vcs_links_for_checkout(task_id)
    if not complete or checkpoint_admission.required_repositories(links) - {wanted}:
        raise ValueError("task repository evidence is incomplete or conflicting")
    return {
        "version": 1, "intent_id": intent_id, "task_id": task_id, "project_id": project_id,
        "lane": agent.name, "agent_id": agent_id, "role": ROLE, "repository": repository,
        "previous_attempt": previous_attempt, "previous_generation": previous_generation,
        "profile_id": PROFILE,
    }, task


def check_history(store, scope, *, unarmed=True):
    task_id = scope["task_id"]
    prior = store.get(scope["previous_attempt"])
    if prior is None or prior.task_id != task_id or prior.agent != scope["lane"] or prior.mode != "work":
        raise ValueError("historical work attempt does not match the recovery scope")
    generations = [json.loads(detail).get("generation") for _, kind, detail in store.events(prior.id)
                   if kind == "fence_published"]
    if not generations or type(generations[-1]) is not int or generations[-1] != scope["previous_generation"]:
        raise ValueError("historical checkout generation does not match")
    if unarmed and store.mark(single_start.OWNER, task_id, single_start.KEY + ":" + scope["intent_id"]):
        raise ValueError("intent UUID is already present in the start fence")
    other_open = any(attempt.state in OPEN and (attempt.id != prior.id or prior.state != lifecycle.UNKNOWN)
                     for attempt in store.on_task(task_id))
    return prior, other_open


def mesh_writer_hold(task):
    if "checked_out_by" not in task:
        return "checkout_unverified"
    return "active_checkout" if task["checked_out_by"] not in (None, "") else ""


def local_writer_held(store, task_id):
    from .runner import CHECKOUT_PENDING, GATE_RELEASE_PENDING, RELEASE_PENDING

    return any(store.mark_holders(task_id, key) for key in
               ("gate", CHECKOUT_PENDING, RELEASE_PENDING, GATE_RELEASE_PENDING))


def historical_writer_stopped(cfg, store, prior):
    if (delivery_resolution.operator_cleanup_pending(prior) or local_writer_held(store, prior.task_id)
            or (prior.pid and group_alive(prior.pid, prior.stamp))):
        return False
    tmux = interactive.Tmux(cfg.tmux_binary)
    intent = prior.wait.get("interactive_prompt_intent")
    if isinstance(intent, dict) and intent.get("kind") == "interactive":
        return delivery_recovery.native_writer_stopped(
            interactive.agent_dir(cfg.state_dir, prior.agent), prior.id, intent, prior.harness, prior.agent, tmux)
    try:
        single_start._uuid(prior.session_id)
        windows = tmux.windows_strict()
        return (windows is not None and (interactive.session_name(prior.agent), prior.id) not in windows
                and delivery_recovery._session_process_absent(prior.session_id, prior.id))
    except (OSError, ValueError):
        return False


def preserve_unknown(runner, attempt):
    """Keep historical UNKNOWN evidence and retire only a proven stopped writer."""
    if attempt.state != lifecycle.UNKNOWN:
        return False
    store = runner.store
    try:
        permission = single_start.read(store, attempt.task_id)
    except (sqlite3.Error, single_start.Denied):
        return False
    scope = (permission or {}).get("neurohub")
    if (not scope or permission["state"] != "armed"
            or scope["lane"] != attempt.agent or scope["previous_attempt"] != attempt.id):
        return False
    fields = ("intent_id", "task_id", "project_id", "repository", "previous_attempt", "previous_generation")
    try:
        current, task = _scope(runner.cfg, runner.agent, runner.mesh, **{key: scope[key] for key in fields})
        if current != scope or not runner._still_ours(task, "work") or task.get("human_gate") or mesh_writer_hold(task):
            return True
        prior, other_open = check_history(store, scope, unarmed=False)
        if other_open or not historical_writer_stopped(runner.cfg, store, prior):
            return True
        with single_start._transaction(store):
            live, other_open = check_history(store, scope, unarmed=False)
            if other_open or live != prior or single_start.read(store, attempt.task_id) != permission:
                return True
            if not historical_writer_stopped(runner.cfg, store, live):
                return True
            if lifecycle.AttemptStateMachine(store).to_archived_unknown(
                    live, marks={}, expect=lifecycle.UNKNOWN, expect_wait=live.wait):
                store.event(live.id, "neurohub_unknown_preserved", encode({
                    "intent_id": scope["intent_id"], "generation": scope["previous_generation"],
                    "authorization": permission["authorization"], "delivery": "unknown",
                }))
    except (MeshError, OSError, sqlite3.Error, ValueError):
        pass
    return True


def armed_previous(store, task_id, lane):
    try:
        permission = single_start.read(store, task_id)
    except (sqlite3.Error, single_start.Denied):
        return ""
    if (permission and permission.get("neurohub") and permission["state"] == "armed"
            and permission["agent"] == lane):
        return permission["neurohub"]["previous_attempt"]
    return ""


def encode(scope):
    return json.dumps(scope, sort_keys=True, separators=(",", ":"))


def digest(raw):
    return hashlib.sha256(raw.encode()).hexdigest()


def reserve_confirmed(scope, gate):
    from .adapters import neurohub

    profile = scope["profile_id"]
    return (gate.get("RECOVERY_BINDING") == digest(encode(scope))
            and gate.get("RES_BACKEND") == "server"
            and gate.get("RES_PROFILE") == gate.get("RES_TASK_ROUTE") == profile
            and gate.get("RES_HARNESS") == HARNESS
            and bool(gate.get("RES_ID"))
            and bool(neurohub.route_generation({
                neurohub.ROUTE_GENERATION_VAR: gate.get("RES_TASK_ROUTE_GENERATION"),
            })))


def writer_digest(scope, attempt, reservation):
    checkout = attempt.checkout
    generation = checkout.get("generation")
    if (type(generation) is not int or generation <= scope["previous_generation"]
            or checkout.get("session_id") != attempt.id or not checkout.get("request_id") or not reservation):
        return ""
    try:
        if str(UUID(checkout["request_id"])) != checkout["request_id"]:
            return ""
    except (TypeError, ValueError, AttributeError):
        return ""
    return digest(encode({"sha256": digest(encode(scope)), "attempt": attempt.id,
                          "reservation": reservation, "generation": generation,
                          "request_id": checkout["request_id"], "session_id": checkout["session_id"]}))


def bound_scope(store, attempt):
    if store is None:
        return None
    permission = single_start.read(store, attempt.task_id)
    if (permission and permission.get("neurohub") and permission["state"] == "claimed"
            and permission["agent"] == attempt.agent and permission["attempt"] == attempt.id):
        return permission["neurohub"]
    return None


def fallback_held(store, attempt):
    try:
        return bool(bound_scope(store, attempt))
    except (sqlite3.Error, single_start.Denied):
        return True


def workspace_scope(runner, scope):
    """Revalidate the pinned repo at checkout time against the lane and host inventory."""
    from . import checkout_scope

    fields = ("intent_id", "task_id", "project_id", "repository", "previous_attempt", "previous_generation")
    try:
        current, task = _scope(runner.cfg, runner.agent, runner.mesh, **{key: scope[key] for key in fields})
    except ValueError as exc:
        raise single_start.Denied(str(exc)) from exc
    if current != scope or not runner._still_ours(task, "work") or task.get("human_gate"):
        raise single_start.Denied("NeuroHub recovery task or repository authority changed")
    links, complete = runner.mesh.vcs_links_for_checkout(scope["task_id"])
    repos = [repo for repo in runner.lane_repos if repo.project
             and repo.project[0] == "gitlab" and repo.project[2] == scope["repository"]]
    canonical = {repo.project for repo in repos}
    if (not complete or len(canonical) != 1
            or checkpoint_admission.required_repositories(links) - canonical):
        raise single_start.Denied("NeuroHub recovery repository evidence changed")
    primary = [repo for repo in repos if not repo.pool_alias_of]
    if len(primary) != 1 or runner.pool.full(primary[0].name):
        raise single_start.Denied("NeuroHub recovery workspace is unavailable")
    if checkpoint_admission.clone_identity(primary[0], runner.pool.env) != primary[0].project:
        raise single_start.Denied("NeuroHub recovery clone does not match the repository")
    return checkout_scope.Scope(links), {primary[0].name}


def preflight(cfg, agent, mesh, **binding):
    from .runner import ENV_PASSTHROUGH

    scope, task = _scope(cfg, agent, mesh, **binding)
    store = Store(cfg.state_dir / "runner.sqlite", initialize=False, readonly=True)
    with closing(store.db):
        store.db.execute("BEGIN")
        prior, open_attempt = check_history(store, scope)
        local_writer = local_writer_held(store, scope["task_id"])
        writer_unverified = prior.state == lifecycle.UNKNOWN and not historical_writer_stopped(cfg, store, prior)

    raw = encode(scope)
    env = {k: v for k, v in os.environ.items() if k in ENV_PASSTHROUGH or k.startswith("LC_")}
    env.update(MESH_RUNNER_AGENT=agent.name, MESH_RUNNER_AGENT_ID=scope["agent_id"],
               MESH_RUNNER_TASK=scope["task_id"], MESH_RUNNER_MODE="work", MESH_RUNNER_PHASE=PHASE)
    env[ENV] = raw
    result = subprocess.run(agent.start_gate_command, env=env, stdin=subprocess.DEVNULL,
                            capture_output=True, text=True, timeout=30, check=False)
    binding_digest = digest(raw)
    expected = [f"RECOVERY_BINDING={binding_digest}", f"RES_PROFILE={PROFILE}", f"RES_HARNESS={HARNESS}"]
    reply = sorted(result.stdout.splitlines())
    route_hold = "recovery_existing_route"
    if result.returncode or reply not in (sorted(expected), sorted([*expected, f"RECOVERY_HOLD={route_hold}"])):
        raise ValueError("start gate did not confirm the exact recovery binding and profile")

    holds = [route_hold] if f"RECOVERY_HOLD={route_hold}" in reply else []
    if task.get("assignee_id") != scope["agent_id"]:
        holds.append("assignee_changed")
    if open_attempt:
        holds.append("open_attempt")
    if checkout_hold := mesh_writer_hold(task):
        holds.append(checkout_hold)
    if local_writer:
        holds.append("local_writer_lease")
    if writer_unverified:
        holds.append("historical_writer_unverified")
    if task.get("human_gate"):
        holds.append("human_gate")
    if task.get("status_category") not in {"todo", "in_progress"}:
        holds.append("status_changed")
    return {**scope, "harness": HARNESS, "binding_sha256": binding_digest, "launch_holds": holds,
            "armed": False}


def command(argv=None, *, arm=False):
    operation = "arm" if arm else "preflight"
    parser = argparse.ArgumentParser(prog=f"mesh-runner neurohub-recovery-{operation}")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--intent-id", required=True)
    parser.add_argument("--task", dest="task_id", required=True)
    parser.add_argument("--project", dest="project_id", required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--previous-attempt", required=True)
    parser.add_argument("--previous-generation", type=int, required=True)
    if arm:
        parser.add_argument("--authorization", required=True)
        parser.add_argument("--reason", required=True)
        parser.add_argument("--previous")
        parser.add_argument("--apply", action="store_true", required=True)
    args = vars(parser.parse_args(argv))
    try:
        cfg = load(args.pop("config"))
        name = args.pop("agent")
        agent = next((agent for agent in cfg.agents if agent.name == name), None)
        if agent is None:
            raise ValueError("agent not configured")
        mesh = MeshClient(cfg.mesh_url, agent.key)
        if arm:
            request_options = {key: args.pop(key) for key in ("authorization", "reason", "previous", "apply")}
        result = preflight(cfg, agent, mesh, **args)
        if arm:
            if result["launch_holds"]:
                raise ValueError("NeuroHub recovery still has launch holds")
            scope = {key: value for key, value in result.items()
                     if key not in {"harness", "binding_sha256", "launch_holds", "armed"}}
            store = Store(cfg.state_dir / "runner.sqlite", initialize=False)
            with closing(store.db):
                result = single_start.request(store, name, args["task_id"], args["intent_id"],
                                              neurohub=scope, **request_options)
        print(json.dumps(result, sort_keys=True))
    except (MeshError, OSError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        print(json.dumps({"eligible": False, "reason": type(exc).__name__}))
        return 2
    except (ValueError, ConfigError, InventoryError) as exc:
        print(json.dumps({"eligible": False, "reason": str(exc)}))
        return 2
    return 0
