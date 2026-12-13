"""Run the configured start gate and interpret its admission receipts."""

import logging
import time

from . import access_recovery, delivery_resolution, neurohub_recovery
from .adapters.neurohub import WORK_ELIGIBLE_VAR
from .limit_routing import ReleasedAdmission
from .runner_messages import gate_hold_reason, pool_hold_ref, writer_hold, _quota_only_gate_refusal
from .store import Attempt

log = logging.getLogger(__package__ + ".runner")

GATE_HOLD = 75                      # start gate exit code: hold starts of this agent (EX_TEMPFAIL)
GATE_HOLD_TASK = 76                 # start gate exit code: hold this task only; try the agent's next
GATE_HOLD_SECONDS = 120
TASK_HOLD_SECONDS = 600                # a hold of one task (gate exit 76): re-asked when the task changes
OVERFLOW_KEY = "TASK_ROUTE_OVERFLOW"
# Runner-owned metadata on a successful reserve. The hook output parser only
# accepts uppercase names, and _hook_env keeps this key out of child processes.
LIMIT_WORK_INTAKE = "_limit_work_intake"


def run(self, phase: str, task_id: str, mode: str, attempt: Attempt | None = None,
        gate: dict | None = None, *, require_capacity: bool = False) -> tuple[str, dict]:
    """One phase of the operator's start gate: `reserve` (before a session starts or
    resumes), `admit` (the Mesh checkout is held: the writer is known), `renew`
    (heartbeat of a running turn), `transport` (chat-only, no reservation). ('', merged outputs) = go; (reason, gate) = hold."""
    gate = dict(gate or {})
    gate.pop(OVERFLOW_KEY, None)               # only this run's own output may ask for overflow
    work_intake = gate.pop(LIMIT_WORK_INTAKE, False) is True
    limit_router = getattr(self, "_limit_router", None)
    reserved = (gate.get("RES_ID"), gate.get("RES_PROFILE"), gate.get("RES_BACKEND"))
    paid = (neurohub_recovery.bound_scope(self.store, attempt)
            if attempt is not None and phase in ("reserve", "admit") else None)
    if phase == "admit" and attempt is not None:
        self._neurohub_admits.pop(attempt.id, None)
        if limit_router is not None:
            self._limit_admits.pop(attempt.id, None)
    if phase != "transport":
        self._gate_task_only = False
        self._gate_pool_held = ""
        self._gate_quota_refusal = None
    if phase in ("reserve", "admit") and (delivery_hold := delivery_resolution.pending_reason(
            self.store, task_id, own_launch=attempt.id if attempt is not None else "",
            preserved=paid["previous_attempt"] if paid else "")):
        self._gate_task_only = True
        return delivery_hold, gate
    if phase in ("reserve", "admit") and access_recovery.held(self.store, self.agent.name, task_id):
        self._gate_task_only = True
        return access_recovery.REASON, gate
    quota_required = phase in ("reserve", "admit") and (require_capacity or self._quota_admission_required(attempt))
    prechange_status, prechange_reason = (
        self._prechange_task_status(task_id, mode)
        if phase in ("reserve", "admit")
        else ("no", "")
    )
    prechange_required = prechange_status == "yes"
    if paid and (not self.agent.start_gate_command or prechange_status != "no"):
        self._gate_task_only = True
        return "NeuroHub recovery requires a capable gate and an ordinary work card", gate
    if not self.agent.start_gate_command:
        if prechange_status == "unknown":
            self._gate_task_only = True
            return prechange_reason or "prechange task state unavailable", gate
        if prechange_required:
            self._gate_task_only = True
            return "prechange task requires a capable start gate", gate
        return ("account capacity admission requires a capable start gate", gate) if quota_required else ("", gate)
    # A new working rule selects its task profile during reserve. Observing the
    # lane's base account first could deny a different, fully admitted route.
    probe_after_route = phase == "reserve" and (
        paid or self._neurohub_work_rule_eligible(task_id, mode, attempt))
    if phase in ("reserve", "admit") and self.agent.launch_probe_command and not probe_after_route:
        obs = self._capture_launch(task_id, attempt)
        if quota_required and obs is not None and not obs.available:
            # bounded local cadence (the caller's resume/start hold); never a task WAIT or lane park
            return self._launch_hold_reason(obs), gate
    if phase == "reserve":
        self._route_event()
    if phase == "reserve" and self._agent_gate_hold:
        reason, until, source = self._agent_gate_hold
        if source in self._gate_hold and time.monotonic() < until:
            self._note_route_hold(reason)
            return reason, gate
    hook_env = self._hook_env(task_id, mode, phase, attempt, gate)
    if quota_required:
        hook_env["MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY"] = "1"
    implementation = self._gate_implementation() if phase in ("reserve", "admit") else None
    # A controller publication during the hook must remain visible as new evidence.
    quota_snapshot = self.prestart.quota_snapshot() if phase == "admit" else None
    rc, out, err = self._run_hook(self.agent.start_gate_command,
                                  hook_env, timeout=15 if phase == "transport" else 120)
    post_route_obs = (self._capture_launch(task_id, attempt)
                      if probe_after_route and self.agent.launch_probe_command else None)
    if phase in ("reserve", "admit"):
        self._gate_implementations.pop(task_id, None)
        if rc != 0 and implementation is not None:
            self._gate_implementations[task_id] = implementation
    if rc == 0:
        fresh = self._kv(out)
        if paid and not recovery_confirmed(self, phase, attempt, paid, gate, fresh):
            self._gate_task_only = True
            if phase == "reserve" and fresh.get("RECOVERY_BINDING") == neurohub_recovery.digest(
                    neurohub_recovery.encode(paid)):
                gate.update(fresh)         # let the caller release only this intent's reservation
            return f"NeuroHub recovery {phase} was not confirmed by the start gate", gate
        gate.update(fresh)
        if quota_required and post_route_obs is not None and not post_route_obs.available:
            return self._launch_hold_reason(post_route_obs), gate
        if quota_required and fresh.get("ACCOUNT_CAPACITY_READY") != "1":
            return "account capacity admission was not confirmed by the start gate", gate
        if prechange_status == "unknown" and not self._is_prechange_gate(gate):
            self._gate_task_only = True
            return prechange_reason or "prechange task state unavailable", gate
        if prechange_required or self._is_prechange_gate(gate):
            if not (str(gate.get("RES_PRECHANGE_PROFILE") or "").strip()
                    and str(gate.get("RES_PRECHANGE_HARNESS") or "").strip()
                    and str(gate.get("RES_PRECHANGE_DIGEST") or "").strip()):
                self._gate_task_only = True
                return "prechange task admission was not confirmed by the start gate", gate
            if phase == "admit" and fresh.get("RES_PRECHANGE_ADMITTED") != "1":
                self._gate_task_only = True
                return "prechange task admit was not confirmed by the start gate", gate
        if phase == "admit":
            self._clear_agent_gate_hold()
            self._clear_pool_gate_hold_for_admit(task_id, gate)
            if (attempt is not None and fresh.get("RES_CONSUMED") == "1"
                    and fresh.get("RES_ADMITTED") == "1" and fresh.get("RES_GENERATION")):
                if receipt := self._neurohub_reservation(attempt, gate):
                    self._neurohub_admits[attempt.id] = receipt
                if limit_router is not None:
                    binding = self._limit_admission_binding(attempt, gate)
                    if binding and reserved == binding[:3]:
                        self._limit_admits[attempt.id] = (
                            attempt.turns + 1, binding, ReleasedAdmission(reserved[1], work_intake),
                        )
        if (phase == "reserve" and limit_router is not None
                and hook_env.get(WORK_ELIGIBLE_VAR) == "1"):
            gate[LIMIT_WORK_INTAKE] = True
        if phase in ("reserve", "admit"):
            self._route_hold_seen = None
        return "", gate
    if paid:
        self._gate_task_only = True
        fresh = self._kv(out)
        if phase == "reserve" and fresh.get("RECOVERY_BINDING") == neurohub_recovery.digest(
                neurohub_recovery.encode(paid)):
            gate.update(fresh)
        return gate_hold_reason(out) if rc in (GATE_HOLD, GATE_HOLD_TASK) else "NeuroHub recovery gate failed", gate
    if phase != "transport":
        self._gate_task_only = rc == GATE_HOLD_TASK
    if rc in (GATE_HOLD, GATE_HOLD_TASK):
        if rc == GATE_HOLD_TASK and phase in ("reserve", "admit"):
            access_recovery.remember(self, task_id, mode, self._kv(out).get("ACCESS_HOLD", ""))
        reason = gate_hold_reason(out)
        gate.update(self._kv(out))
        if phase in ("reserve", "admit"):
            self._note_route_hold(reason)
        if writer_hold(reason) and phase != "transport":
            # another lane still writes this card: hold the card, never the lane's other starts
            self._gate_task_only = True
            return reason, gate
        if rc == GATE_HOLD and phase in ("reserve", "admit"):
            pool_ref = pool_hold_ref(out, gate)
            if pool_ref:
                self.prestart.record_pool_hold(pool_ref, reason, task_id, phase, out, gate, quota_snapshot)
            elif not quota_required or (phase == "admit" and not _quota_only_gate_refusal(out)):
                key = ("agent", reason)
                failures = min(self._gate_failures.get(key, 0) + 1, 4)
                self._gate_failures = {
                    **{k: v for k, v in self._gate_failures.items() if k[0] != "agent"},
                    key: failures,
                }
                until = time.monotonic() + min(GATE_HOLD_SECONDS * 2 ** (failures - 1), TASK_HOLD_SECONDS)
                self._agent_gate_hold = (reason, until, task_id)
                self._gate_hold[task_id] = (reason, until)
                self._hold_route = self._routed_harness
        return reason, gate
    log.warning("%s: start gate %s #%s rc=%s: %s", self.agent.name, phase, task_id[:8], rc,
                (err or out).strip()[:200])
    return f"start gate failed ({phase}, rc {rc})", gate

def recovery_confirmed(self, phase, attempt, scope, reserved, fresh):
    if phase == "reserve":
        return neurohub_recovery.reserve_confirmed(scope, fresh)
    if not neurohub_recovery.reserve_confirmed(scope, reserved):
        return False
    expected = neurohub_recovery.writer_digest(scope, attempt, reserved["RES_ID"])
    binding_keys = ("RECOVERY_BINDING", "RES_ID", "RES_PROFILE", "RES_HARNESS", "RES_BACKEND",
                    "RES_TASK_ROUTE", "RES_TASK_ROUTE_GENERATION")
    return (bool(expected) and fresh.get("RECOVERY_WRITER") == expected
            and all(key not in fresh or fresh[key] == reserved[key] for key in binding_keys)
            and bool(self._neurohub_reservation(attempt, {**reserved, **fresh})))
