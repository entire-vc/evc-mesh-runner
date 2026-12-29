"""Runner admission and per-attempt receipts for NeuroHub work and native QA."""
from __future__ import annotations

import json
import re
import uuid

from . import chat_diag
from .adapters import neurohub
from .store import OPEN, Attempt

NEUROHUB_ENV_HOLD = "NeuroHub pilot route held"
MAX_WORKSPACES = 16  # The bridge bounds both --add-dir and the matching Git scopes.


def workspace_limit_reason(harness: str, env: dict, count: int) -> str:
    if (count > MAX_WORKSPACES and env.get(neurohub.WORK_VAR) == "1"
            and neurohub.account_ref(harness, env)):
        return f"{NEUROHUB_ENV_HOLD}: requires {count} workspaces, bridge limit {MAX_WORKSPACES}"
    return ""


class TaskEnvHeld(chat_diag.EnvDenied):
    def __init__(self, note: str = ""):
        super().__init__(note or f"{NEUROHUB_ENV_HOLD}: the card is no longer admitted", "env_command_failed")


def native_qa_eligible(runner, task_id: str, mode: str,
                       starting: Attempt | None = None) -> bool:
    if not runner.agent.api_optin or mode != "review":
        return False
    for previous in runner.store.on_task(task_id):
        if previous.agent != runner.agent.name:
            if previous.state in OPEN:
                return False
            continue
        if previous.mode != mode:
            return False
        issued = runner.store.mark(runner.agent.name, task_id, f"neurohub_native_qa:{previous.id}")
        if not issued and (previous.turns or previous.log_path or
                           getattr(previous, "session_id", None)):
            return False
        if not issued and (starting is None or previous.id != starting.id) and (
                previous.workspaces or runner.pool.leased_to(previous.id)
                or runner.pool._checkpoint_rows(previous.id)):
            return False
    return True


def _native_qa_scope(runner, a: Attempt, env: dict) -> str:
    gate = runner._gate_of(a)
    marked = env.get("MESH_RUNNER_NATIVE_QA_ROLE") == "1"
    if not marked and "RES_NATIVE_QA" not in gate:
        return ""
    try:
        scope = json.loads(gate.get("RES_ORDINARY_REVIEW", ""))
        valid = (isinstance(scope, dict)
                 and set(scope) == {"artifact_id", "artifact_revision",
                                    "required_capabilities", "preview_digest"}
                 and str(uuid.UUID(a.task_id)) == a.task_id and uuid.UUID(a.task_id).int != 0
                 and scope["artifact_id"] == a.task_id
                 and re.fullmatch(r"[0-9a-f]{40}", scope["artifact_revision"])
                 and scope["required_capabilities"] == ["pi"]
                 and re.fullmatch(r"[0-9a-f]{64}", scope["preview_digest"]))
    except (ValueError, TypeError):
        valid = False
    if (not marked or gate.get("RES_NATIVE_QA") != "1"
            or not valid or not native_qa_eligible(runner, a.task_id, a.mode, a)
            or runner._routed_harness != "pi"
            or neurohub.account_ref("pi", env) != "neurohub/claude"
            or gate.get("RES_BACKEND") != "server"
            or gate.get("RES_PROFILE") != "neurohub/claude/api"
            or gate.get("RES_TASK_ROUTE") != gate["RES_PROFILE"]
            or gate.get("RES_TASK_ROUTE_GENERATION") != neurohub.route_generation(env)):
        raise TaskEnvHeld("NeuroHub native QA scope no longer admitted")
    serialized = json.dumps(scope, sort_keys=True)
    issued = runner.store.mark(runner.agent.name, a.task_id, f"neurohub_native_qa:{a.id}")
    if issued and issued[0] != serialized:
        raise TaskEnvHeld("NeuroHub native QA scope changed")
    return serialized


def scope_allowed(runner, a: Attempt, env: dict) -> bool:
    native_qa = _native_qa_scope(runner, a, env)
    if env.get(neurohub.WORK_VAR) != '1':
        if native_qa:
            raise TaskEnvHeld("NeuroHub native QA role context missing")
        return False
    harness = runner._routed_harness
    role = env.get(neurohub.ROLE_CONTEXT_VAR)
    if ((not native_qa and not runner.agent.neurohub_work_tasks) or not runner.agent.api_optin
            or harness not in neurohub.WORK_HARNESSES or not neurohub.account_ref(harness, env)
            or env.get(neurohub.PILOT_VAR) != '1' or not neurohub.route_generation(env)
            or env.get('MESH_RUNNER_TASK') != a.task_id
            or env.get('MESH_RUNNER_LANE') != runner.agent.name
            or a.mode not in ('work', 'review', 'source-review')
            or not isinstance(role, str) or not role or len(role.encode()) > 131072):
        raise TaskEnvHeld('NeuroHub working scope no longer admitted')
    if reason := workspace_limit_reason(harness, env, len(a.workspaces)):
        raise TaskEnvHeld(reason)
    return True


def record_scope(runner, a: Attempt, env: dict) -> None:
    native_qa = _native_qa_scope(runner, a, env)
    if native_qa:
        runner.store.mark(runner.agent.name, a.task_id, f"neurohub_native_qa:{a.id}", native_qa)
    else:
        runner.store.mark(runner.agent.name, a.task_id, "neurohub_work_rule", a.id)
        runner.store.mark(runner.agent.name, a.task_id, f"neurohub_work_rule:{a.id}", "1")
