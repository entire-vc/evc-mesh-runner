"""Fresh Mesh writer proof for a scoped subscription Codex start."""
from __future__ import annotations

import hashlib
import json
import re
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from . import checkpoint_admission, checkout_scope, op_pause, repo_access, single_start
from .adapters.codex import CodexAdapter
from .interactive import InteractiveAdapter
from .mesh import MeshError
from .selection import parse_time
from .store import Store, now
from .workspace import WorkspaceError

# Pin the selected task and the authorized task/lane/role/profile/repository tuple.
PROTECTED_TASK = "0e675116ebf9168aa40330b744152d8849517fe8be7e640f0da7ff75acd4bab1"
AUTHORIZED_SCOPE = "fd9d8d39d32f7a8e57d14054c08721e2cd078892abbe8ebfdd47d337556c82b6"
HOLD = "single-start requires a matching scoped Codex permission"


def _digest(*values):
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def protected(task):
    return _digest(task) == PROTECTED_TASK


def scope_digest(task, lane, scope):
    return _digest(task, lane, scope["role"], scope["profile"], scope["repository"])


def validate_scope(task, lane, scope):
    token = scope["token"]
    if (scope["role"] != "tester"
            or not isinstance(scope["profile"], str)
            or not re.fullmatch(r"codex/[a-z0-9][a-z0-9_-]*/subscription", scope["profile"])
            or repo_access.normalize_path(scope["repository"]) != scope["repository"]
            or op_pause._check(token, "token") == op_pause.LEGACY_TOKEN
            or scope_digest(task, lane, scope) != AUTHORIZED_SCOPE):
        raise single_start.Denied(HOLD)


def validate_record(rec):
    proof = rec.get("admitted")
    if proof is not None and (rec["state"] != "claimed" or not proof["owner"]
                              or not Path(proof["workspace"]).is_absolute()
                              or type(proof["generation"]) is not int or proof["generation"] < 1
                              or single_start._uuid(proof["session_id"]) != rec["attempt"]
                              or not single_start._uuid(proof["request_id"])):
        raise single_start.Denied("invalid Codex admit receipt")
    if rec["launched"] and proof is None:
        raise single_start.Denied("Codex admit confirmation missing")


def _bound(rec, attempt):
    return (rec and rec.get("codex") and rec["state"] == "claimed"
            and rec["agent"] == attempt.agent and rec["attempt"] == attempt.id)


def bound_scope(store, attempt):
    rec = single_start.read(store, attempt.task_id)
    return rec["codex"] if _bound(rec, attempt) else None


def _writer(rec, attempt, *, owner, task, profile, repository, workspace, at):
    scope = rec["codex"]
    if profile != scope["profile"] or repository != scope["repository"]:
        raise single_start.Denied("Codex profile or repository changed")
    if (not owner or not task or task.get("id") != attempt.task_id
            or task.get("assignee_id") != owner or task.get("assignee_type") != "agent"
            or task.get("status_category") not in {"todo", "in_progress"}
            or task.get("human_gate")):
        raise single_start.Denied("Codex task owner or status changed")
    if (attempt.state != "starting" or attempt.mode != "work" or attempt.turns or attempt.session_id or attempt.pid
            or not workspace or list(attempt.workspaces) != [workspace]):
        raise single_start.Denied("Codex requires a fresh work attempt with its exact workspace")
    checkout = attempt.checkout
    generation = checkout.get("generation")
    request = checkout.get("request_id")
    expiry = task.get("checkout_expires")
    expiry = parse_time(expiry) if isinstance(expiry, str) else None
    if (task.get("checked_out_by") != owner or not expiry or expiry <= at
            or not checkout.get("token") or type(generation) is not int or generation < 1
            or type(task.get("checkout_generation")) is not int or task["checkout_generation"] != generation
            or task.get("checkout_request_id") != request
            or checkout.get("session_id") != attempt.id or task.get("checkout_session_id") != attempt.id):
        raise single_start.Denied("Codex checkout is stale or differs")
    single_start._uuid(request)
    return dict(owner=owner, workspace=workspace, request_id=request, generation=generation, session_id=attempt.id)


def admit(store, attempt, **observed):
    with single_start._transaction(store):
        rec = single_start.read(store, attempt.task_id)
        current = store.get(attempt.id)
        if not current or not _bound(rec, current) or rec["launched"] or rec.get("admitted"):
            raise single_start.Denied("Codex fresh admit permission missing")
        rec["admitted"] = _writer(rec, current, **observed)
        single_start._save(store, attempt.task_id, rec)


def confirm(store, attempt, **observed):
    rec = single_start.read(store, attempt.task_id)
    current = store.get(attempt.id)
    if not current or not _bound(rec, current) or not rec["launched"] or not rec.get("admitted"):
        raise single_start.Denied("Codex admit confirmation missing")
    if _writer(rec, current, **observed) != rec["admitted"]:
        raise single_start.Denied("Codex checkout differs from admit")


def _repository(cfg, repos, scope, env=None):
    wanted = repo_access.card_identity(cfg.gitlab_url, scope["repository"])
    if not wanted:
        raise single_start.Denied("Codex GitLab origin is not configured")
    name = scope["repository"].rsplit("/", 1)[1]
    matches = [
        repo for repo in repos
        if not repo.pool_alias_of and (repo.project == wanted or (not repo.project and repo.name == name))
        and checkpoint_admission.clone_identity(repo, env) == wanted
    ]
    if len(matches) != 1:
        raise single_start.Denied("Codex clone does not match the admitted repository")
    return wanted, matches[0]


def workspace_scope(runner, task_id, scope, *, leased=False):
    if not checkout_scope._refresh_access(runner, expected_name=runner.agent.name):
        raise single_start.Denied("Codex lane identity or repository grant unavailable")
    try:
        wanted, spec = _repository(runner.cfg, runner.lane_repos, scope, runner.pool.env)
        links, complete = runner.mesh.vcs_links_for_checkout(task_id)
        if (not complete or checkpoint_admission.required_repositories(links) - {wanted}
                or runner.pool.repos.get(spec.name) != spec or (not leased and runner.pool.full(spec.name))):
            raise single_start.Denied("Codex repository evidence or workspace changed")
    except (MeshError, OSError, WorkspaceError):
        raise single_start.Denied("Codex repository evidence unavailable") from None
    return checkout_scope.Scope(links), spec


def check_gate(scope, gate):
    if any(gate.get(key) not in (None, "", scope["profile"]) for key in ("RES_PROFILE", "RES_TASK_ROUTE")):
        raise single_start.Denied("Codex reservation profile differs")


def check_route(runner, attempt, scope, env):
    adapter = runner.adapter_for("codex") if runner.agent.harness == "codex" else None
    if isinstance(adapter, InteractiveAdapter):
        adapter = adapter.base
    home = Path.home() / ".codex-accounts" / scope["profile"].split("/")[1]
    if (runner._routed_harness != "codex" or runner._api_routed or runner._task_route(attempt.task_id)
            or not runner.agent.env_command or not isinstance(adapter, CodexAdapter) or not adapter.profile
            or adapter.profile != runner.agent.codex_profile or adapter.extra_args
            or env.get("CODEX_HOME") != str(home.resolve())
            or any(env.get(key) for key in ("OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN",
                                            "OPENAI_BASE_URL", "CODEX_BASE_URL", "CHATGPT_BASE_URL"))):
        raise single_start.Denied("Codex subscription profile changed")


def observe(runner, attempt, scope, env):
    if not single_start.pause_matches(runner, scope):
        raise single_start.Denied("Codex scoped pause changed")
    check_route(runner, attempt, scope, env)
    try:
        _, spec = workspace_scope(runner, attempt.task_id, scope, leased=True)
        rows = [row for row in runner.pool.rows() if row["attempt"] == attempt.id]
        if (len(rows) != 1 or rows[0]["state"] != "leased"
                or rows[0]["pool"] != f"{attempt.agent}/{spec.name}"
                or list(attempt.workspaces) != [rows[0]["path"]]):
            raise single_start.Denied("Codex workspace lease changed")
        workspace = runner.pool.native_scope(attempt.id, rows[0]["path"], timeout=5, recover_locks=False)
        if workspace["workspace"] != rows[0]["path"]:
            raise single_start.Denied("Codex physical workspace changed")
        task = runner._task(attempt.task_id)
    except (MeshError, OSError, WorkspaceError):
        raise single_start.Denied("Codex checkout evidence unavailable") from None
    return dict(owner=runner.agent_id, task=task, profile=scope["profile"],
                repository=scope["repository"], workspace=workspace["workspace"], at=now())


def check_config(cfg, lane, scope):
    agent = next(agent for agent in cfg.agents if agent.name == lane)
    if (agent.harness != "codex" or not agent.codex_profile or not agent.env_command or agent.paused
            or op_pause.tokens(cfg.state_dir, lane) != [f"{lane}/{scope['token']}"]):
        raise single_start.Denied("configured Codex lane or scoped pause changed")
    wanted = repo_access.card_identity(cfg.gitlab_url, scope["repository"])
    inventory = cfg.host_repositories if any(repo.project == wanted for repo in cfg.host_repositories) else agent.repos
    _repository(cfg, inventory, scope)


def control(cfg, live, lane, task_id, scope):
    """Check the exact policy on the installed build using an isolated attempt and observations."""
    validate_scope(task_id, lane, scope)
    check_config(cfg, lane, scope)
    original = single_start.read(live, task_id)
    if (not original or original["version"] != 1 or original["agent"] != lane
            or original["state"] != "armed" or original["launched"]):
        raise single_start.Denied("original permission is not armed")
    with TemporaryDirectory() as tmp:
        store = Store(Path(tmp) / "controls.sqlite")
        with closing(store.db):
            checks = _controls(store, Path(tmp).resolve(), original, lane, task_id, scope)
    if single_start.read(live, task_id) != original:
        raise single_start.Denied("live single-start record changed during controls")
    return dict(controls=checks, live_permission="armed", launched=False, provider_posts=0, native_sessions_created=0)


def _controls(store, workspace, original, lane, task_id, scope):
    checks = {}
    single_start._save(store, task_id, original)
    result = single_start.request(store, lane, task_id, str(uuid4()), original["authorization"],
                                  previous=original["id"], reason="installed control", apply=True, codex=scope)
    ticket = single_start.claim(store, lane, task_id, codex_id=result["record"]["id"])
    attempt = store.create(lane, task_id, "codex")
    single_start.bind(store, attempt, ticket)
    request_id = str(uuid4())
    workspace = str(workspace)
    store.update(attempt, checkout=dict(request_id=request_id, session_id=attempt.id, generation=1,
                                        token="control"), workspaces=[workspace])
    task = dict(id=task_id, assignee_id="control-owner", assignee_type="agent", status_category="in_progress",
                checked_out_by="control-owner", checkout_request_id=request_id, checkout_session_id=attempt.id,
                checkout_generation=1, checkout_expires="2100-01-01T00:00:00Z")
    observation = dict(owner="control-owner", task=task, profile=scope["profile"],
                       repository=scope["repository"], workspace=workspace, at=now())

    def blocked(check, **changes):
        try:
            confirm(store, attempt, **(observation | changes))
        except single_start.Denied:
            checks[check] = "blocked"
        else:
            raise single_start.Denied(f"Codex control did not block: {check}")

    blocked("missing_confirmation")
    try:
        single_start.launch(store, attempt)
    except single_start.Denied:
        pass
    else:
        raise single_start.Denied("Codex launch control accepted without admit")
    admit(store, attempt, **observation)
    single_start.launch(store, attempt)
    confirm(store, attempt, **observation)
    checks["exact_scope"] = "passed"
    blocked("owner_changed", task=dict(task, assignee_id="other"))
    blocked("profile_changed", profile="codex/alternate/subscription")
    blocked("repository_changed", repository="other/project")
    blocked("stale_checkout", task=dict(task, checkout_generation=2))
    return checks
