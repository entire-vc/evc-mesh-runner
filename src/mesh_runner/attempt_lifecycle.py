"""Attempt start, spawn, heartbeat/watchdog, turn settlement, outcome routing, delivery reconciliation, and resume orchestration."""
from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
import logging
import os
import re
import signal
import sqlite3
import tempfile
import uuid
from contextlib import nullcontext
from pathlib import Path
import subprocess
import sys
import time
from typing import TYPE_CHECKING, Any, Callable

from .adapters.base import LaunchExecError, LaunchProbeDenied
from .mesh import MeshError
from .neurohub_work import TaskEnvHeld
from .workspace import BranchInUse, InventoryError, OwnershipAdmissionRefused, RestoreRefused, WorkspaceError
from . import acp_bridge
from . import acp_lifecycle
from . import api_mode
from . import artifact_peer
from . import asks
from . import auth
from . import bob_checkout_scope
from . import checkout_fence
from . import checkout_scope
from . import config_ops_start
from . import delivery_recovery
from . import delivery_requests
from . import delivery_resolution
from . import effects as effects_mod
from . import effort_policy
from . import first_start as first_start_mod
from . import gate_owner
from . import gmail_watch
from . import harness_hold
from . import headless_acceptance
from . import work_slots
from . import interactive
from . import launch_probe
from . import launch_readiness
from . import lifecycle_wait
from . import local_canon
from . import marks
from . import mesh as mesh_mod
from . import named_result_wait
from . import native_result_config
from . import native_result_resume
from . import native_result_wait
from . import neurohub_work as neurohub_work_mod
from . import lane_admission, lane_native
from . import next_action
from . import op_resolve
from . import outcome as outcome_mod
from . import prechange_handoff
from . import pricing
from . import proc_stamp as proc_stamp_mod
from . import profile_runtime
from . import prompt as prompts
from . import queue_wait
from . import receipt_spend
from . import recovery_wait
from . import rendezvous
from . import rendezvous_requests
from . import repo_admission
from . import runner_env
from . import runner_messages
from . import runtime_identity
from . import selection as selection_mod
from . import shared_result_resume
from . import shared_result_wait
from . import single_start
from . import source_review
from . import spend
from . import (host_bridge_admission, lane_writer_lock, launch_guard, native_cli_admission,
               ops_review, protected_pi_review, spend_attribution)
from . import stall_wait
from . import start_gate as start_gate_mod
from . import start_hold
from . import store as store_mod
from . import task_env_hold
from . import turn_usage
from . import unsent_owner_pause
from . import waiting_worktrees
from . import wake as wake_mod
from . import watchdog
from . import workspace_scope
from .adapters import acp as adapters_acp
from .adapters import agy as adapters_agy
from .adapters import base as adapters_base
from .adapters import neurohub
from .adapters import registry as adapters_registry


if TYPE_CHECKING:
    from . import artifact_peer, effort_policy, watchdog
    from .adapters.base import Adapter, TurnResult
    from .config import AgentConfig
    from .outcome import Outcome
    from .runner import AgentRunner
    from .runner_env import OutcomeRead
    from .store import Attempt

log = logging.getLogger("mesh_runner")

SPEND_MARK = marks.MarkKey("spend", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
SPEND_TURN_MARK = marks.MarkKey("spend_turn", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT_ORDERED, default_factory=dict)
RUNTIME_RENDEZVOUS_UNAVAILABLE_MARK = marks.MarkKey(
    "runtime_rendezvous_confinement_unavailable", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
SESSION_RESTART_MARK = marks.MarkKey("session_restart", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
OUTCOME_READ_DEFERRED_MARK = marks.MarkKey(
    "outcome_read_deferred", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
OUTCOME_SOURCE_MARK = marks.MarkKey("outcome_source", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
COMPACTIONS_MARK = marks.MarkKey("compactions", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
ASK_POSTED_MARK = marks.MarkKey("ask_posted", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
ASK_NOT_RAISED_MARK = marks.MarkKey("ask_not_raised", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
LOGIN_ASK_REFUSED_MARK = marks.MarkKey("login_ask_refused", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
ASK_REDIRECTED_MARK = marks.MarkKey("ask_redirected", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
ASK_INVALID_MARK = marks.MarkKey("ask_invalid", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
HANDED_UP_MARK = marks.MarkKey("handed_up", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
LOOP_STREAK_MARK = marks.MarkKey(
    runner_env.LOOP_STREAK, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
OPERATOR_ALERT_MARK = marks.MarkKey(
    "sent", scope=marks.GlobalMark("_runtime", task_prefix="_operator_alert_"), codec=marks.ISO, default=None
)
MODEL_OVERRIDE_MARK = marks.MarkKey("model", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
OVERRIDE_HARNESS_MARK = marks.MarkKey("override_harness", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
EFFORT_OVERRIDE_MARK = marks.MarkKey("effort", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
EFFORT_POLICY_MARK = marks.MarkKey(effort_policy.MARK, scope=marks.TASK_SCOPE, codec=marks.STR, default="")
WORKSPACE_FAULT_MARK = marks.MarkKey("workspace_fault", scope=marks.TASK_SCOPE, codec=marks.STR, default="")



class AttemptLifecycle:
    """Attempt start, spawn, heartbeat/watchdog, turn settlement, outcome routing, delivery reconciliation, and resume orchestration."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> AttemptLifecycle:
        coord = getattr(runner, "_attempt_lifecycle", None)
        if coord is not None and getattr(coord, "runner", runner) is runner:
            return coord
        return cls(runner)

    def _call(self, name: str, fallback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self.runner, name, None)
        return fn(*args, **kwargs) if fn is not None else fallback(*args, **kwargs)

    def _const(self, name: str) -> Any:
        return getattr(self.runner, name, getattr(runner_env, name))

    def _gate_coord(self):
        return self.runner._coord("gate")

    def _ws_coord(self):
        return self.runner._coord("ws")

    def _merge_coord(self):
        return self.runner._coord("merge")

    def _review_coord(self):
        return self.runner._coord("review")

    def _wake_coord(self):
        return self.runner._coord("wake")

    def _marks(self, agent: str | None = None) -> marks.MarkStore:
        r = self.runner
        resolved_agent = agent if agent is not None else getattr(getattr(r, "agent", None), "name", None)
        return marks.MarkStore(r.store, agent=resolved_agent)

    def turns_of(self, attempt_id: str) -> int:
        r = self.runner
        try:
            att = r.store.get(attempt_id) if attempt_id else None
        except Exception:
            return 0
        return int(att.turns) if att else 0

    def launched_since(self, attempt_id: str, base: str) -> bool:
        """The claiming attempt launched a turn AFTER it claimed (turns above the count at claim time)."""
        try:
            return bool(attempt_id) and self._call("_turns_of", self.turns_of, attempt_id) > int(base or 0)
        except ValueError:
            return False

    def record_launch(self, a: Attempt, resume: bool, delivery: str = "") -> str:
        """Attribution event for every launched turn. ``a`` carries this turn's count and selected harness.
        Record the actual intent, restart reason and assignee observed at launch. A foreign assignee is only
        ``unknown`` here: the runner has no proof of a read-only mention. No secrets or prompts.
        ``delivery`` is the launch's prompt token; an unsent end of this launch names the same token."""
        r = self.runner
        try:
            task = r._task(a.task_id)
            holder = (task.get("assignee_id") or (task.get("assignee") or {}).get("id") or "") if task else ""
        except Exception:
            task, holder = None, ""
        reason = ""
        if not resume:
            # the latest cause recorded since the previous launch of this attempt (durable events)
            reason = "first_start" if a.turns <= 1 else "session_missing"
            for _, kind, detail in r.store.events(a.id):
                if kind == "launch":
                    reason = "session_missing"
                elif kind == "restore_session":
                    reason = json.loads(detail).get("reason", reason)
                elif kind == "ownership_return":
                    reason = json.loads(detail).get("restart_reason") or reason
                elif kind in ("session_missing", "harness_switch", "session_restart"):
                    reason = kind if kind != "session_restart" else (detail or "session_missing")
                elif kind in ("prompt_unsent_reconciled", "prompt_quota_unbound_reconciled"):
                    reason = "prompt_unsent"     # the previous launch never handed its prompt over
        else:
            # a resume is no restart, unless the previous launch of this attempt never handed its prompt
            # over: the kept prompt is retried in the bound session, and a start metric must say so
            for _, kind, _detail in r.store.events(a.id):
                if kind == "launch":
                    reason = ""
                elif kind in ("prompt_unsent_reconciled", "prompt_quota_unbound_reconciled"):
                    reason = "prompt_unsent"
        previous = {}
        if reason == "first_start" and a.mode == "work":
            # A new attempt on a card this lane already worked on is a restart, not a first
            # start; name how the previous attempt ended (315 such starts in a week were unexplained).
            prev = r.store.previous_work(r.agent.name, a.task_id, a.id)
            if prev is not None:
                reason = "new_attempt"
                previous = {"previous_attempt": prev.id, "previous_state": prev.state,
                            "previous_note": (prev.note or "")[:200]}
        r.store.event(a.id, "launch", json.dumps({
            "task": a.task_id, "lane": r.agent.name, "attempt": a.id, "turn": a.turns,
            "harness": a.harness,
            "intent": "resume" if resume else "start", "restart_reason": reason, **previous,
            "delivery": delivery,
            "workspace_id": (r.me or {}).get("workspace_id") or "",
            "observed_assignee": holder,
            "classification": "owned" if holder and holder == r.agent_id else "unknown",
            "launch_mode": "headless" if r.headless_task_route(a.task_id) else r.launch_mode,
            "source": "runner_admission"}))
        if previous:
            reason += f" after {previous['previous_state']}" + (f": {previous['previous_note'][:80]}"
                                                                 if previous["previous_note"] else "")
        return reason

    def handed_back(self, task: dict | None) -> bool:
        """The attempt ended with the task in the work statuses for this agent: assigned to it, or
        with no assignee at all (a move_task to todo without assignee_id clears it).
        A task assigned to another agent is not a hand-back."""
        r = self.runner
        if not task:
            return False
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        return assignee in (r.agent_id, None, "") and r.cats.category(task) in runner_env.WORKING

    @staticmethod
    def window_mark(value: str, attempt_id: str) -> dict | None:
        try:
            held = json.loads(value) if value else None
        except ValueError:
            return None
        if not isinstance(held, dict) or held.get("attempt") != attempt_id or selection_mod.parse_time(held.get("since")) is None:
            return None
        return held

    def no_outcome_window(self, a: Attempt) -> dt.datetime | None:
        """Start of the turn this attempt's pending correction is for, while no settle has read the
        turn outcomes since that turn was settled as "no outcome"; None otherwise."""
        if a.no_outcome <= 0:
            return None
        row = self._marks().get_raw(runner_env.NO_OUTCOME_WINDOW_MARK, a.task_id)
        held = self._call("_window_mark", self.window_mark, row[0] if row else "", a.id)
        return selection_mod.parse_time(held["since"]) if held else None

    def close_no_outcome_window(self, a: Attempt) -> None:
        mark_store = self._marks()
        if mark_store.is_set(runner_env.NO_OUTCOME_WINDOW_MARK, a.task_id):
            mark_store.clear(runner_env.NO_OUTCOME_WINDOW_MARK, a.task_id)

    def late_outcome(self, a: Attempt, task: dict) -> bool:
        """Before the correction of a turn settled as "no outcome" is issued: a turn command the session
        recorded after that settle (an interactive session goes on when a background command it started
        finishes) is that turn's outcome. It is acted on like any outcome read at a settle, so a lease Mesh
        released with it is forgotten and no correction runs on it; one this runner cannot act on keeps the
        correction, naming what was recorded. True when the resume stops here: the outcome was acted on
        (the next tick resumes whatever it left ready), or Mesh could not be read and the resume is retried."""
        r = self.runner
        window = self._call("_no_outcome_window", self.no_outcome_window, a)
        if window is None:
            return False
        typed = self._call("_typed_outcome", self.typed_outcome, a, window)
        if typed is runner_env.TYPED_UNREADABLE:
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                  "turn outcomes unreadable on Mesh; the correction waits")
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, "turn outcomes unreadable on Mesh; the correction waits")
            return True
        if typed is None:
            return False
        if (a.wait or {}).get("interactive_prompt_intent") and not self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a):
            return False                         # the correction may have reached the session: its settle reads the window
        outcome, at = typed
        r.store.event(a.id, "late_typed_outcome",
                         f"{str((outcome.typed or {}).get('kind') or '')}:{outcome.kind}"[:200])
        log.info("%s: #%s a turn command (%s) was recorded after the turn settled without an outcome; "
                 "it is that turn's outcome", r.agent.name, a.task8, outcome.kind)
        self._call("_close_no_outcome_window", self.close_no_outcome_window, a)
        self._call("_settle_outcome", self.settle_outcome, a, task, adapters_base.TurnResult(), r._comments(a.task_id), runner_env.OutcomeRead(outcome, at, "typed"),
                             late=True)
        return True

    def finish(self, a: Attempt, state: str, note: str = "", report: bool = False,
                lock_lost: bool = False, emit: bool = True) -> None:
        runner = self.runner
        self._call("_release_gate", self._gate_coord().release_gate, a, state)            # no-op unless a gate is still held (crash paths)
        if a.mode == source_review.MODE and state != "completed":
            unit = source_review.unit_for(runner, a.task_id, a)
            if unit and unit.get("type") == "manifest-review":
                source_review.manifest_review.fail(runner, unit, a.id)
        if a.wait and a.mode != source_review.MODE:
            wait = dict(a.wait)
            runner.effects.on_end(a, wait, f"the attempt is {state}", close_request=False)
        if not lock_lost and a.mode != source_review.MODE:
            # a lost lock: the card may be another holder's now; its decision and runtime state are not ours
            runner.effects.close_terminal_decision(a)
            runner.effects.clear_state(a.task_id)
        if a.mode != source_review.MODE:
            runner.effects.taken(a.task_id)          # nothing of a skip state is left to clear
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        try:
            kept = runner.pool.release(a.id)
        except WorkspaceError as e:
            kept = [("?", f"release failed: {e}")]
        if kept:
            note = (note + "; " if note else "") + "worktrees: " + ", ".join(f"{p} ({r})" for p, r in kept)
        ended = runner.life.to(a, state, note=note[:1000])
        if ended and state == "completed" and a.mode == "review" and a.turns:
            self._call("_ship_handed_back", self._merge_coord().ship_handed_back, a)          # the writer may have been released before settlement
        runner.procs.pop(a.id, None)
        if emit:                                  # emit=False: the caller writes this event itself
            runner.emit(state, a, note=note[:300])
        runner._obs_home.pop(a.id, None)
        runner._lane_route.pop(a.id, None)
        runner._neurohub_admits.pop(a.id, None)
        if runner.observations is not None:
            runner.observations.attempt_ended(a.id, state)
        if report and a.mode != source_review.MODE and state == "completed" and a.turns and runner.cfg.completion_comment:
            runner._comment(a.task_id, self._call("_completion_line", self.completion_line, a)[len("[runner] "):], key=f"completion|{a.id}")

    def observe_start(self, a: Attempt, adapter, native_argv: list[str], env: dict) -> None:
        """A turn was launched: tell the execution view which route it runs. Never fails a launch."""
        r = self.runner
        try:
            from .execution_observations import launch_route
            if not r.observations.bound(r.agent_id):
                return                            # no catalog binds this lane: nothing Mesh would accept
            project = r._obs_project.get(a.task_id)
            if not project:
                task = r._task(a.task_id) or {}
                project = str(task.get("project_id") or "")
                if project:
                    r._obs_project[a.task_id] = project
            base = getattr(adapter, "base", adapter)
            profile_model = base.profile_model() if a.harness == "codex" and hasattr(base, "profile_model") else ""
            r.observations.turn_started(a.id, a.task_id, r.agent_id, a.harness,
                                           launch_route(a.harness, list(native_argv), profile_model or "", env=env),
                                           project_id=project or None)
        except Exception as e:                    # telemetry never touches the attempt
            log.debug("%s: execution observation start skipped: %s", r.agent.name, type(e).__name__)

    def keep_launch_home(self, a: Attempt, env: dict) -> None:
        """The runtime directories a turn launched with (nothing else of its env): where the
        settled turn's attested model is read from."""
        r = self.runner
        r._obs_home[a.id] = {k: env[k] for k in ("HOME", "CODEX_HOME", "ZCODE_DATA_BASE_DIR",
                                                    "KIMI_CODE_HOME", "AGY_HOME")
                                if isinstance(env.get(k), str)}

    def observed_turn(self, a: Attempt, r: TurnResult) -> tuple[dict, str]:
        """``(context, source)``: the model the harness itself recorded for the turn (stream
        or session context/SQLite telemetry), never the configured one."""
        runner = self.runner
        started_at = ""
        if getattr(runner, "store", None) is not None or "_turn_wall_start" in getattr(runner, "__dict__", {}):
            started_at = self._call("_turn_wall_start", self.turn_wall_start, a)
        if a.harness == "codex":
            codex = runner.adapter_for("codex")
            ctx = getattr(codex, "base", codex).observed_context(r.session_id or a.session_id,
                                                                  runner._obs_home.get(a.id) or {})
            if ctx and started_at and ctx.get("at"):
                ctx_at = selection_mod.parse_time(str(ctx["at"]))
                turn_at = selection_mod.parse_time(str(started_at))
                if ctx_at is not None and turn_at is not None and ctx_at < turn_at:
                    return {}, "adapter_turn_context"
            return ctx or {}, "adapter_turn_context"
        if r.model:
            return {"model": r.model}, "adapter_stream"
        if a.harness in ("zcode",):
            try:
                adapter = runner.adapter_for(a.harness)
            except Exception:
                adapter = None
            base = getattr(adapter, "base", adapter) if adapter is not None else None
            if base is not None and hasattr(base, "observed_context"):
                if not started_at:
                    return {}, "adapter_turn_context"
                ctx = base.observed_context(r.session_id or a.session_id,
                                            runner._obs_home.get(a.id) or {}, started_at)
                return ctx or {}, "adapter_turn_context"
        return {}, "adapter_stream"

    @staticmethod
    def prechange_attestation(a: Attempt, r: TurnResult,
                               observed: tuple[dict, str] | None) -> dict[str, str]:
        ctx, src = observed if observed is not None else ({}, "")
        model = str((ctx or {}).get("model") or "").strip()
        if not model:
            return {"actual_model": "", "actual_provider": "", "actual_family": "", "actual_source": ""}
        provider_name, family_name = turn_usage.attested_identity(model)
        return {
            "actual_model": model,
            "actual_provider": provider_name,
            "actual_family": family_name,
            "actual_source": str(src or "adapter_stream"),
        }

    def sync_profile_runtime(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        """A turn settled: the lane's directory entry (agent_type/model) shows the harness and model it
        actually ran on (``profile_runtime``). One report on a change, none otherwise; never fails a turn,
        a failed report is tried again after the next turn."""
        runner = self.runner
        try:
            if not runner._lane_route.get(a.id, False):
                return                            # the card's own harness, or a launch this process never saw
            ctx, _ = observed if observed is not None else self._call("_observed_turn", self.observed_turn, a, r)
            patch = profile_runtime.profile_patch(runner.me, a.harness, (ctx or {}).get("model"))
            if not patch:
                return
            runner.mesh.report_runtime(patch)
            runner.me = {**(runner.me or {}), **patch}
            log.info("%s: profile follows the runtime of #%s: %s", runner.agent.name, a.task_id[:8],
                     ", ".join(f"{k}={v}" for k, v in sorted(patch.items())))
        except Exception as e:                    # the directory never touches the attempt
            log.warning("%s: profile runtime sync skipped: %s", runner.agent.name, str(e)[:200] or type(e).__name__)

    def observe_settle(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        """A turn settled: the model the harness itself recorded for it (Claude's stream, Codex's
        turn_context), never the configured one."""
        runner = self.runner
        try:
            ctx, source = observed if observed is not None else self._call("_observed_turn", self.observed_turn, a, r)
            runner.observations.turn_settled(a.id, ctx, "waiting", source)
        except Exception as e:
            log.debug("%s: execution observation settle skipped: %s", runner.agent.name, type(e).__name__)

    def report_native_spend(self, a: Attempt, r: TurnResult) -> None:
        """Native final receipts account for executions, not replayed occurrences in turn logs.

        One report per execution permits late final on an already settled UNKNOWN turn. It carries
        no whole-turn duration: several tool executions must not multiply that duration. The proof
        stays local; the accepted Mesh fields and the estimated list price retain their meanings.
        """
        runner = self.runner
        for execution, event in r.usage_receipts.items():
            try:
                usage = receipt_spend.usage(event)
                if event["request_id"] != execution:
                    raise ValueError("native execution key mismatch")
                report_id = "neurohub:tokens:" + execution
                fields = (self._call("_turn_fields", self.turn_fields, a, dataclasses.replace(r, model=event["model"]), report_id, usage)
                          if runner.cfg.spend_report_turn_fields else None)
                if fields:
                    fields = {k: v for k, v in fields.items() if k not in ("started_at", "ended_at", "provider")}
                    provider = turn_usage.provider(event["model"], "pi")
                    if provider:
                        fields["provider"] = provider
                receipt_spend.claim(runner.store, runner.agent.name, a.task_id, event,
                    dict(tokens_in=event["usage"]["input_tokens"], tokens_out=usage["output_tokens"],
                         model=event["model"], cost=pricing.estimate(usage, event["model"], runner.cfg.prices),
                         report_id=report_id, turn=fields, keyed=runner.cfg.idempotency_keys))
            except ValueError:
                log.warning("%s: #%s native usage proof conflicts with its stored report", runner.agent.name, a.task8)
        # A previous execution need not appear in the next log. Its original owner drains the
        # durable outbox on every settle, including after a restart or a different task's turn.
        for execution, task_id, report in receipt_spend.pending(runner.store, runner.agent.name):
            try:
                # Turning keys off cannot safely resend a previously keyed, unacknowledged write.
                if report["keyed"] != runner.cfg.idempotency_keys:
                    continue
                if not report["keyed"] and not receipt_spend.mark_sent(runner.store, execution):
                    continue
                runner.mesh.session_report(task_id, **{k: v for k, v in report.items() if k != "keyed"})
                receipt_spend.mark_sent(runner.store, execution)
            except MeshError as exc:
                log.warning("%s: native session report #%s: %s", runner.agent.name, task_id[:8], exc)

    def report_spend(self, a: Attempt, r: TurnResult) -> float | None:
        """The turn's tokens and cost on the agent's Mesh record, as the queue feeder reported
        them for its lanes (Mesh cost views read these). Never fails a settle. Returns the session
        cost base so the API ledger charges the same increment.
        Claude's cost and ``modelUsage`` are session totals on a resumed turn: the turn reports
        their increment over the session's previous turn (``spend`` and ``turn_cost``)."""
        runner = self.runner
        turn = f"{a.id}:{a.turns}"
        if runner.cfg.session_reports:
            self._call("_report_native_spend", self.report_native_spend, a, r)
            if r.usage_receipts and not r.unreceipted_usage and not getattr(runner, "tokenledger", None):
                return None
        if r.cost_is_turn:
            cost, u, base = r.cost_usd, r.unreceipted_usage if r.usage_receipts else r.usage, None
        else:
            cost, u, base = spend.turn_spend(runner.store, runner.agent.name, a.task_id, a.id,
                                             r.session_id or a.session_id, turn, r.cost_usd, r.model_usage, r.usage)
        if getattr(runner, "tokenledger", None):
            try:
                launch = self._marks().get(runner_env.TURN_LAUNCH_MARK, a.task_id) or {}
                if launch.get("attempt") != a.id or launch.get("turn") != a.turns:
                    launch = {}
                runner.tokenledger.turn(runner, a, r, r.usage if r.usage_receipts else u, launch)
            except Exception as exc:
                log.warning("tokenledger drop reason=turn error=%s count=1", type(exc).__name__)
        if runner.cfg.session_reports and r.usage_receipts and not r.unreceipted_usage:
            return None
        if not runner.cfg.session_reports:
            return base
        mark_store = self._marks()
        if mark_store.get(SPEND_MARK, a.task_id) == turn:
            return base                         # settle ran again for this turn (retry, restart)
        keyed = runner.cfg.idempotency_keys
        if not keyed:
            # no key: marked BEFORE the post, a lost report is better than a double count
            mark_store.set(SPEND_MARK, turn, a.task_id)
        # Claude's cache buckets are additional input; Codex's cached_input_tokens
        # is already included in input_tokens. Missing primary counters stay unknown.
        inputs = [u.get("input_tokens"), u.get("cache_read_input_tokens", 0),
                  u.get("cache_creation_input_tokens", 0)]
        tokens_in = sum(int(v) for v in inputs) if all(v is not None for v in inputs) else None
        tokens_out = int(u["output_tokens"]) if u.get("output_tokens") is not None else None
        model = r.model or a.harness
        # no provider price (interactive Claude, Codex, Kimi, ZCode): the tokens at the model's list
        # tariff; a model without one stays unknown. A provider price was already turned into a delta.
        if cost is None:
            cost = pricing.estimate(u, model, runner.cfg.prices)
        # the turn fields only when configured: without them the call and the body are as before
        fields = self._call("_turn_fields", self.turn_fields, a, r, turn, u) if runner.cfg.spend_report_turn_fields else None
        extra = {"turn": fields} if fields else {}
        try:
            runner.mesh.session_report(a.task_id, tokens_in, tokens_out, model, cost, report_id=turn, **extra)
        except MeshError as e:
            log.warning("%s: session report #%s: %s", runner.agent.name, a.task8, e)
            if keyed and (e.status in (0, 429) or e.status >= 500):
                return base                     # unmarked: the next settle sends it again, same key
        if keyed:
            # keyed: marked AFTER Mesh answered, so a restart before the answer resends the same key
            # and Mesh counts it once
            mark_store.set(SPEND_MARK, turn, a.task_id)
        return base

    def turn_fields(self, a: Attempt, r: TurnResult, turn: str, usage: dict) -> dict | None:
        """The spend report's turn fields (turn_usage.py). Only durable evidence: the launch record of
        this attempt and turn (another turn's record says nothing about this one) and the turn log's
        last write. Kept on first use, so a resend of the report (same Idempotency-Key, which Mesh
        binds to the body) carries the same fields. Never fails the report."""
        runner = self.runner
        try:
            mark_store = self._marks()
            kept = mark_store.get(SPEND_TURN_MARK, a.task_id)
            if kept.get("turn") == turn and isinstance(kept.get("fields"), dict):
                return kept["fields"]
            launch = mark_store.get(runner_env.TURN_LAUNCH_MARK, a.task_id) or {}
            if launch.get("attempt") != a.id or launch.get("turn") != a.turns:
                launch = {}
            try:
                ended = Path(a.log_path).stat().st_mtime if a.log_path else None
            except OSError:
                ended = None
            fields = turn_usage.turn_fields(turn, usage, r.model, a.harness, launch, ended)
            mark_store.set(SPEND_TURN_MARK, {"turn": turn, "fields": fields}, a.task_id)
            return fields
        except Exception as e:                      # the tokens and cost still go
            log.warning("%s: #%s turn fields skipped: %s", runner.agent.name, a.task8, type(e).__name__)
            return None

    def completion_line(self, a: Attempt) -> str:
        """Same shape as the long-standing completion comments cost tools parse."""
        r = self.runner
        cost, out_tok, cache_rd, tok_in = 0.0, 0, 0, 0
        results = []
        for log_path in sorted(r.log_dir().glob(f"{a.id}.turn*.jsonl"), key=runner_env._turn_number):
            parts = log_path.name.split(".")              # <id>.turn<n>[.<harness>].jsonl
            harness = parts[-2] if len(parts) == 4 else a.harness
            results.append(r.adapter_for(harness).parse(log_path))
        base_for = lambda sid: spend.attempt_base(r.store, r.agent.name, a.task_id, a.id, sid)  # noqa: E731
        for turn_cost, u in spend.attempt_spend(results, base_for):
            cost += turn_cost or 0.0
            out_tok += int(u.get("output_tokens") or 0)
            cache_rd += int(u.get("cache_read_input_tokens") or u.get("cached_input_tokens") or 0)
            tok_in += sum(int(u.get(key) or 0) for key in
                          ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"))
        started = selection_mod.parse_time(a.created_at) or store_mod.now()
        minutes = max(1, int((store_mod.now() - started).total_seconds() // 60))
        head = f"[runner] ✅ completed in ~{minutes}m · session={a.session_id[:8]} · {a.turns} turns · "
        if any(result.usage_receipts for result in results):
            return (head + f"{a.harness} · in {tok_in / 1000:.1f}k tok, cached {cache_rd / 1000:.1f}k, "
                    f"out {out_tok / 1000:.1f}k · cost unknown")
        if a.harness == "codex":
            return head + f"codex · in {tok_in / 1000:.1f}k tok, cached {cache_rd / 1000:.1f}k, out {out_tok / 1000:.1f}k"
        if not cost and r.launch_mode == "interactive":
            return head + f"interactive · out {out_tok / 1000:.1f}k tok, cache_rd {cache_rd / 1e6:.1f}M"
        return head + f"~${cost:.2f} notional (out {out_tok / 1000:.1f}k tok, cache_rd {cache_rd / 1e6:.1f}M)"

    def writer_launch_env(self, a: Attempt, env: dict[str, str],
                           expect: tuple[str, ...]) -> dict[str, str]:
        """Export a non-secret carrier of this attempt's checked-out writer.

        Caller/profile environment is never authority. The publisher must still
        verify the live Mesh checkout and its own identity before any write.
        Read after the pre-spawn fence; a released/replaced local checkout must
        not leak an earlier writer into a later turn.
        """
        r = self.runner
        env = {k: v for k, v in env.items()
               if k not in ("MESH_RUNNER_TASK", "MESH_RUNNER_LANE")
               and not k.startswith("MESH_RUNNER_CHECKOUT_")}
        current = r.store.get(a.id)
        if (not current or current.agent != r.agent.name or a.agent != current.agent
                or current.task_id != a.task_id or current.state not in expect
                or current.checkout != a.checkout):
            return env
        co = current.checkout or {}
        generation = co.get("generation")
        if (not isinstance(co.get("token"), str) or not co["token"]
                or type(generation) is not int or generation < 1
                or any(not isinstance(co.get(k), str) or not co[k]
                       for k in ("request_id", "session_id"))):
            return env
        env.update(MESH_RUNNER_TASK=current.task_id, MESH_RUNNER_LANE=r.agent.name,
                   MESH_RUNNER_CHECKOUT_GENERATION=str(generation),
                   MESH_RUNNER_CHECKOUT_REQUEST=co["request_id"],
                   MESH_RUNNER_CHECKOUT_SESSION=co["session_id"])
        return env

    def spawn(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        r = self.runner
        return gate_owner.spawn(r, (a, prompt_text, resume, expect, first_prompt, before_spawn, env,
                                      prompt_is_complete, handoff_guard, shared_permit, rendezvous_record))

    def spawn_admitted(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        r = self.runner
        self._call("_check_lane_admission", self._gate_coord().check_lane_admission)
        agy_binding = lane_admission.agy_resume_binding(r.store, a)
        pinned_runtime = r.cfg.runtime_identity is not None or agy_binding is not None
        if agy_binding and (not resume or agy_binding[1] != [a.task_id, a.session_id]):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a,
                       runtime_identity.RESUME_NOTE, expect)
            return False
        metadata = rendezvous_record is not None
        if metadata:
            if not resume or not self._call("_rendezvous_fresh", self.rendezvous_fresh, a, rendezvous_record):
                return False
        if not metadata and a.wait.get("kind") == "shared_result" and not shared_result_resume.allowed(
                r, a, shared_permit, resume=resume, complete=prompt_is_complete):
            shared_result_resume.hold(r, a, "shared-result native launch requires a fresh in-process permit")
            return False
        try:
            recovery = single_start.launch(r.store, a, resume=resume)
        except single_start.Denied as exc:
            # Do not mutate an existing intent, checkout or wake on a second launch.
            self._call("_log_hold", self._gate_coord().log_hold, "single start", a.task8, str(exc))
            return False
        try:
            self._call("_check_runtime_identity", self._gate_coord().check_runtime_identity, os.environ)
            env = self._call("_fresh_env", self._gate_coord().fresh_env, a.task_id, reason="resume" if resume else "start") if env is None else env
            self._call("_check_runtime_identity", self._gate_coord().check_runtime_identity, env)
        except TaskEnvHeld as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), expect)
            return False
        if self._call("_neurohub_route_changed", self._gate_coord().neurohub_route_changed, a, env):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, runner_env.NEUROHUB_ROUTE_CHANGED, expect)
            return False
        routed = r._routed_harness
        rebind_harness = routed != a.harness and (routed == r.agent.harness or routed in r.alt_adapters)
        launch_harness = routed if rebind_harness else a.harness
        write_policy = getattr(r, "_lane_write_policy", None)
        pinned_routes = r.cfg.headless_route_pins.get(r.agent.name)
        admission = r.cfg.artifact_peer_admission
        task_only = admission is not None and r.agent.name in admission.headless_task_routes
        task_route = r.headless_task_route(a.task_id)
        if task_only:
            if task_route is None:
                pinned_routes = None
            elif (routed != "codex" or launch_harness != "codex" or a.mode not in ("work", "review")
                  or metadata or write_policy is None or not pinned_routes
                  or self._call("_artifact_peer_producer", self.artifact_peer_producer) is None):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "headless-task-route-unverified", expect)
                return False
        gate = self._call("_gate_of", self._gate_coord().gate_of, a)
        protected_review = None
        host_bridge = None
        native_route = None
        if launch_harness == "agy":
            authorize_review, review_unverified = ops_review.authorize_subscription, ops_review.AGY_UNVERIFIED
        else:
            authorize_review, review_unverified = protected_pi_review.authorize, protected_pi_review.UNVERIFIED
        if protected_pi_review.required(gate, task_id=a.task_id, lane=r.agent.name):
            protected_review = authorize_review(r, a, launch_harness, env, gate, write_policy)
            if protected_review is None or metadata:
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, review_unverified, expect)
                return False
        elif write_policy is not None and not adapters_registry.allows_write_policy(launch_harness, pinned_routes):
            native_route = native_cli_admission.admitted(r.cfg, r.agent.name, launch_harness)
            if native_route is None:
                host_bridge = host_bridge_admission.admitted(r.cfg, r.agent.name, launch_harness)
            if native_route is None and (host_bridge is None or metadata):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "lane-write-boundary-unsupported-route", expect)
                return False
        expected_review_family = gate.get("ORIGINAL_REVIEW_CROSS_FAMILY")
        # For pi, resolve against the reservation checked against the live paid route above.
        launch_family = adapters_registry.launch_family(launch_harness, gate.get("RES_PROFILE"))
        if expected_review_family and launch_family != expected_review_family:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, f"cross-family review route drifted: expected {expected_review_family}, "
                                f"launch uses {launch_family}", expect)
            return False
        if mismatch := self._call("_prechange_env_mismatch", self._gate_coord().prechange_env_mismatch,
                gate, env, r._routed_harness, task_id=a.task_id, mode=a.mode):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, f"prechange route drifted: {mismatch}", expect)
            return False
        if not self._call("_launch_ready", self._gate_coord().launch_ready, a, env, expect):
            return False
        fresh_gate = self._call("_gate_of", self._gate_coord().gate_of, a)
        if protected_review is not None or protected_pi_review.required(fresh_gate, task_id=a.task_id, lane=r.agent.name):
            observed = authorize_review(r, a, launch_harness, env, fresh_gate, write_policy)
            if protected_review is None or observed != protected_review:
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, review_unverified, expect)
                return False
            gate = fresh_gate
        subscription_review = protected_review is not None and launch_harness == "agy"
        try:
            local_canon.validate_paths(r, a)
            issued = [r.pool.issue(a.id, p) for p in a.workspaces]
        except WorkspaceError as exc:
            log.warning("%s: #%s workspace issue refused: %s", r.agent.name, a.task8, exc)
            self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-issue-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            r.store.update(a, pid=0, stamp="", note=str(exc)[:200])
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, str(exc)[:200])
            return False
        workspaces = [Path(p) for p in issued]
        if resume and launch_harness != "acp" and issued != list(a.workspaces) and not prompt_is_complete:
            prompt_text += ("\n[runner] The sole writable checkout(s) for this task are now "
                            + json.dumps(issued) + ". Use only these physical paths; the earlier paths "
                            + json.dumps([p for p, i in zip(a.workspaces, issued) if p != i])
                            + " are aliases of them and are not available to you.\n")
        lane_route = not getattr(r, "_card_routed", False) and not adapters_registry.is_neurohub(routed)
        fresh_admit = r._neurohub_admits.pop(a.id, None)
        if adapters_registry.is_neurohub(routed):
            account = neurohub.account_ref(routed, env)
            route_bound = bool(r.agent.api_optin and account and env.get(neurohub.PILOT_VAR) == "1"
                               and neurohub.route_generation(env))
            reservation = self._call("_neurohub_reservation", self._gate_coord().neurohub_reservation, a, self._call("_gate_of", self._gate_coord().gate_of, a))
            if not route_bound:
                refusal = "requires per-lane API opt-in and scoped pilot route"
            elif not reservation or reservation != fresh_admit:
                refusal = "requires a consumed server reservation for the exact paid profile"
            elif env.get(neurohub.WORK_VAR) == '1':
                refusal = ''
                try:
                    self._call("_neurohub_work_scope", self._gate_coord().neurohub_work_scope, a, env)
                except TaskEnvHeld as exc:
                    refusal = str(exc)
            elif a.workspaces:
                refusal = "native CLI requires empty repository scope"
            else:
                refusal = ""
                try:
                    self._call("_neurohub_text_scope", self._gate_coord().neurohub_text_scope, a, r._task(a.task_id), env)
                except (TaskEnvHeld, MeshError) as exc:
                    refusal = str(exc)
            if refusal:
                note = f"NeuroHub launch held: {refusal}"
                r.store.event(a.id, "api_refused", "neurohub_not_admitted")
                self._call("_release_gate", self._gate_coord().release_gate, a, "api-held")
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                r.life.to_ready(a, pid=0, stamp="", note=note)
                self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, note)
                return False
            api_route = None
        else:
            api_route = self._call("_api_route", self._gate_coord().api_route, a, routed)
        if api_route is False:
            return False
        # an API turn is its own auth profile (the key's presence, never its value, is fingerprinted)
        auth_env = api_mode.fingerprint_env(env) if api_route else env
        profile = self._call("_auth_profile_id", self._gate_coord().auth_profile_id, routed, auth_env)
        blocked = self._call("_auth_blocked", self._gate_coord().auth_blocked, a, auth_env)
        if blocked:
            self._call("_authentication_failed", self._gate_coord().authentication_failed, a, blocked, current_route=True)
            return False
        if self._call("_harness_held", self._gate_coord().harness_held, a, routed):
            return False
        if self._call("_start_refusal_held", self._gate_coord().start_refusal_held, a, routed):
            return False
        if pinned_runtime and runtime_identity.resume_held(r.store, a):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, runtime_identity.RESUME_NOTE, expect)
            return False
        acp_resume = a.harness == launch_harness == "acp"
        if resume and a.session_id and (pinned_runtime or acp_resume):
            # ACP needs the prior receipt even when the runtime is not pinned.
            session_adapter = r.adapter_for(a.harness)
            try:
                if agy_binding:
                    present = lane_native.agy_resume_verified(agy_binding[0], a.session_id)
                elif isinstance(session_adapter, adapters_acp.ACPAdapter):
                    present = acp_lifecycle.resume_receipt_verified(session_adapter, a)
                else:
                    present = session_adapter.session_verified(a.session_id, r.agent.profile_dir, env)
            except OSError:
                present = False
            if pinned_runtime and (routed != a.harness or not present
                                   or self._call("_context_overheated", self.context_overheated, a)):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a,
                           "runtime-identity: native resume requires owner reconciliation", expect)
                return False
            if acp_resume and not present:
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a,
                           "ACP resume held: previous turn has no verified session receipt", expect)
                return False
        if metadata:
            try:
                present = agy_binding is not None or r.adapter_for(a.harness).session_verified(
                    a.session_id, r.agent.profile_dir, env)
            except OSError:
                present = False
            if (not present or routed != a.harness or self._call("_context_overheated", self.context_overheated, a)
                    or not self._call("_rendezvous_fresh", self.rendezvous_fresh, a, rendezvous_record)):
                return False
        # Recheck under the Runner's existing single state-directory owner, after
        # workspace/auth checks and before changing session or durable outbox.
        if handoff_guard is not None and not handoff_guard():
            raise RuntimeError("legacy unsent handoff evidence changed before spawn")
        if rebind_harness:
            if resume and a.session_id:
                if first_prompt is None:
                    raise RuntimeError(f"routed to {routed}; this resume cannot start a new session")
                # a session cannot move between harnesses: the task continues in a new one
                log.info("%s: #%s moves %s -> %s; new session", r.agent.name, a.task8, a.harness, routed)
                r.store.event(a.id, "harness_switch", f"{a.harness}->{routed}")
                previous_wake = a.wake_text
                r.store.update(a, harness=routed, session_id="")
                resume, prompt_text = False, (first_prompt() + "\n\n[runner] Continue the existing task after a harness switch. "
                    + "Inspect the existing workspaces and preserve completed work.\n" + previous_wake)
            else:
                r.store.update(a, harness=routed)
            a = r.store.get(a.id) or a
        adapter = r.task_adapter(a.harness, a.task_id)
        interactive_driver = isinstance(adapter, interactive.InteractiveAdapter)
        if protected_review is not None and (
                (subscription_review and (api_route or not isinstance(adapter, adapters_agy.AgyAdapter)))
                or (not subscription_review and not isinstance(adapter, neurohub.NeuroHubAdapter))):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, review_unverified, expect)
            return False
        if write_policy is not None and interactive_driver and (
                adapter.write_policy != write_policy or adapter.tmux_socket != r._lane_tmux_socket):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "lane-write-boundary-unsupported-route", expect)
            return False
        container_acp = isinstance(adapter, adapters_acp.ACPAdapter)
        if host_bridge is not None and not (container_acp if launch_harness == "acp"
                                            else isinstance(adapter, neurohub.NeuroHubAdapter)):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, host_bridge_admission.UNVERIFIED, expect)
            return False
        fenced_acp = container_acp and adapter.config.mesh_checkout_fence
        if container_acp and (len(workspaces) != 1 or (a.turns and (not resume or not a.session_id))):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "ACP requires one workspace and continuity of an accepted session", expect)
            return False
        acp_gitlab = None
        acp_publication_guard = ""
        if container_acp and adapter.config.gitlab_publish:
            acp_gitlab = checkout_scope.acp_gitlab_target(r, a)
            if acp_gitlab is None:
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "ACP GitLab publication requires an authorized leased repository", expect)
                return False
            acp_publication_guard = acp_lifecycle.publication_guard(r, a, acp_gitlab)
        if not container_acp and resume and a.session_id and first_prompt is not None and (over := self._call("_context_overheated", self.context_overheated, a)):
            # The session's context grew past the limit in one call; resuming it would
            # resend all of it on every call. The task continues in a new session, in this very turn, with
            # the card's context of a fresh start and the event that woke it.
            log.info("%s: #%s session %s carried %s tokens of context in one call (limit %s); new session",
                     r.agent.name, a.task8, a.session_id[:8], over.get("peak"), over.get("limit"))
            r.store.event(a.id, "context_rotation", json.dumps(over))
            r.store.event(a.id, "session_restart", "context_rotation")
            self._marks().clear(runner_env.CONTEXT_ROTATE_KEY, a.task_id)
            r.store.update(a, session_id="")
            a = r.store.get(a.id) or a
            resume, prompt_text = False, (first_prompt() + "\n\n[runner] The event that resumed this card, "
                                          "now continued in this fresh session:\n" + prompt_text)
        # ACP always sees the same isolated checkout path in Docker, even if the host slot moves.
        guard_file = self._call("_path_guard_launch", self._ws_coord().path_guard_launch, a) if resume and a.session_id and not container_acp else ""
        if guard_file is None:
            if metadata:
                return False
            if pinned_runtime:
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "runtime-identity: moved native session requires owner reconciliation", expect)
                return False
            # The session's working copies moved and nothing on this launch would refuse the old paths
            # (headless, another harness, the map not written): it must not continue that session.
            if first_prompt is None:
                raise RuntimeError("moved working copies: this resume cannot carry the path guard")
            log.info("%s: #%s session %s moved and this launch has no path guard; new session",
                     r.agent.name, a.task8, a.session_id[:8])
            r.store.event(a.id, "session_restart", "path_changed")
            r.store.update(a, session_id="")
            a = r.store.get(a.id) or a
            resume, prompt_text, guard_file = False, first_prompt(), ""
        turn_name = f"{a.id}.turn{a.turns + 1}"
        log_path = r.log_dir() / f"{turn_name}.{a.harness}.jsonl"
        if adapters_registry.is_neurohub(a.harness) and log_path.exists():
            # A typed refusal restores the prior turn count. Keep that launch's log as
            # durable evidence and give the new child an empty stream of its own.
            log_path = r.log_dir() / f"{turn_name}-retry{uuid.uuid4().hex}.{a.harness}.jsonl"
        sid = a.session_id or (str(uuid.uuid4()) if adapter.session_id_known_upfront else "")
        # taken before the snapshot: a source that lands between the read and the spawn is not 'read'
        source_read_at = store_mod.iso()
        comments = r._comments(a.task_id)
        anchor = r._anchor(comments)
        effort_choice = self._call("_effort_choice", self.effort_choice, a, comments)

        def build_argv() -> list[str]:
            argv = (adapter.resume_argv if resume else adapter.start_argv)(
                sid, r.agent.profile_dir, workspaces)
            if interactive_driver:
                argv = interactive.with_host_reserve(argv, r.cfg.interactive_fast_reserve_sessions, a.work_class)
            if container_acp:
                fence_path = self._call("_fence", self._ws_coord().fence).path(a.task_id).absolute() if fenced_acp else None
                return adapter.bind_turn(argv, log_path.parent, log_path, a, r.cfg.mesh_url,
                                         fence_path=fence_path, gitlab_target=acp_gitlab,
                                         publish_gitlab=not acp_publication_guard)
            if env.get(neurohub.WORK_VAR) == '1' and a.mode != 'work':
                argv = adapter.with_read_only(argv)
            return self._call("_with_override_marks", self.with_override_marks, adapter, argv, a.task_id, a.harness)

        argv = build_argv()
        if disk_reason := r.pool.disk_hold():
            self._call("_disk_hold_attempt", self._gate_coord().disk_hold_attempt, a, reason=disk_reason)
            return False
        if resume and sid and not pinned_runtime and not metadata:
            try:
                note = adapter.prepare_resume(sid, r.agent.profile_dir, env)
            except OSError as e:
                note = f"could not carry the session over: {e}"
            if note:
                r.store.event(a.id, "session_carry", note[:200])
                log.info("%s: #%s %s", r.agent.name, a.task8, note)
            try:
                known = adapter.session_known(sid, r.agent.profile_dir, env)
            except OSError:
                known = True
            if not known and first_prompt is not None:
                if gate_owner.pinned_task(r.agent, a.task_id):
                    self._call("_release_gate", self._gate_coord().release_gate, a, "exact-owner-session-missing")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                          "exact owner session unavailable")
                    return False
                # The account the lane runs on now holds no copy of the session and none could be
                # carried after an account switch. Resuming would fail with "No conversation found";
                # the task continues in a new session instead,
                # in this very turn, with the same first prompt a fresh start gets.
                log.info("%s: #%s session %s not found under the routed account; new session",
                         r.agent.name, a.task8, sid[:8])
                r.store.event(a.id, "session_missing", sid[:8])
                r.store.update(a, session_id="")
                a = r.store.get(a.id) or a
                resume, prompt_text = False, first_prompt()
                sid = str(uuid.uuid4()) if adapter.session_id_known_upfront else ""
                argv = build_argv()
        # A persisted retry prompt can still carry retired admission instructions.
        prompt_text = runner_env._strip_retired_admissions(prompt_text)
        alias_prefix = '[runner] Explicit pool aliases: '
        prompt_text = '\n'.join(line for line in prompt_text.split('\n') if not line.startswith(alias_prefix))
        prompt_text += self._call("_pool_alias_notice", self._ws_coord().pool_alias_notice, a, issued, alias_prefix)
        metadata_suffix = ""
        scope = self._marks().get_raw(runner_env.WORKSPACE_SCOPE_MARK, a.task_id)
        if (not workspaces and workspace_scope.metadata_receipt(scope[0] if scope else None, a.id)
                and not r.pool.leased_to(a.id)):
            if reason := r.pool.disk_hold():
                self._call("_release_gate", self._gate_coord().release_gate, a, "disk-held")
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                r.life.to_ready(a, pid=0, stamp="", note=reason)
                self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, reason)
                return False
            try:
                sandboxed = workspace_scope.read_only(r._task(a.task_id))
            except MeshError:
                sandboxed = True
            if not prompt_is_complete:
                metadata_suffix = workspace_scope.metadata_instructions(sandboxed)
                prompt_text += metadata_suffix
            if sandboxed:
                try:
                    argv = adapter.read_only_argv(argv, env)  # enforced by the harness, not only the prompt
                except NotImplementedError:
                    # This harness cannot prove confinement: the turn waits for a
                    # harness that can, it never runs with write tools on a read-only promise
                    reason = f"{a.harness} cannot run a read-only metadata turn"
                    self._call("_release_gate", self._gate_coord().release_gate, a, "read-only-unavailable")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    r.life.to_ready(a, pid=0, stamp="", note=reason)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, reason)
                    return False
        if not metadata:
            prompt_text = prompts.ensure_turn_rule(prompt_text, a.harness)
        # Session preparation may have consumed free space.
        # Check again before the durable authorization callback or writer creation.
        if disk_reason := r.pool.disk_hold():
            self._call("_disk_hold_attempt", self._gate_coord().disk_hold_attempt, a, reason=disk_reason)
            return False
        # Memory and load too, read now: the tick's cached reading may be 30 s old, a resume never asks the
        # tick's gate, and a session started into an exhausted swap or an overloaded CPU does not take its
        # prompt in time. After a hold the ramp spaces the starts. Same hold as disk: nothing changes on
        # the card, and the tick's start loop stops at it.
        held, hold_for = "", start_gate_mod.GATE_HOLD_SECONDS
        weight = r._ramp_weight(a.task_id, resuming="ready" in expect)
        if r.memgate.check(fresh=True):
            held = "host short of memory (%s)" % r.memgate.describe()
        elif r.loadgate.check(fresh=True):
            held = "host overloaded (%s)" % r.loadgate.describe()
        elif not r.ramp.admit(a.task_id, weight):
            held = "host ramping up after a hold (%s)" % r.ramp.describe()
            if weight > 0:
                hold_for = r.ramp.interval      # a wait root asks again at the next slot, its claim stands
        if held:
            log.info("%s: #%s start held: %s", r.agent.name, a.task8, held)
            r._start_held = True
            self._call("_disk_hold_attempt", self._gate_coord().disk_hold_attempt, a, hold_for, reason=held)
            return False
        # The turn's lock for the agent's own Mesh MCP, rewritten before the prompt can reach a session:
        # a resumed session writes with this attempt's lock and this turn's input_revision. Not written:
        # the turn does not start (it would run unfenced); the start is held like a disk hold and retried.
        if not self._call("_publish_fence", self._ws_coord().publish_fence, a, require_revision=fenced_acp):
            self._call("_release_gate", self._gate_coord().release_gate, a, "fence-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            r.store.update(a, pid=0, stamp="", note="start held: checkout fence file not written")
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                  "start held: checkout fence file not written")
            return False
        if metadata and interactive_driver:
            return False
        mark_store = self._marks()
        if profile:
            # Record the actual launch environment, not the lane's later route. A turn
            # can finish after another task has changed the lane's active profile.
            mark_store.set(
                runner_env.AUTH_LAUNCH_MARK,
                {"attempt": a.id, "turn": a.turns + 1, "profile": profile,
                 "account": neurohub.account_ref(routed, auth_env)
                 or auth.account_label(routed, auth_env, r.agent.profile_dir)},
                a.task_id,
            )
        # The spend report's launch facts of this turn (turn_usage.py): when it started and the account
        # and billing mode of the environment it actually runs with. Recorded for every harness.
        started_at = store_mod.iso()
        try:
            facts = turn_usage.launch_facts(routed, auth_env, api_route.account if api_route else "",
                                            r.cfg.account_refs, r.agent.profile_dir)
            if getattr(r, "tokenledger", None) and routed != "acp":
                from .execution_observations import launch_route
                route = launch_route(routed, list(argv))
                facts.update(model=route.model, effort=route.effort)
        except Exception as e:                      # a label never costs the turn its launch
            log.warning("%s: #%s turn launch facts skipped: %s", r.agent.name, a.task8, type(e).__name__)
            facts = {}
        mark_store.set(runner_env.TURN_LAUNCH_MARK, {"attempt": a.id, "turn": a.turns + 1, "started_at": started_at, **facts}, a.task_id)
        mark_store.set(runner_env.TURN_WORK_MARK, self._call("_work_digest", self.work_digest, a), a.task_id)
        native_grant = None
        if (a.wait or {}).get("native_packet"):
            try:
                if not resume or a.harness != "codex" or sid != a.session_id:
                    raise native_result_wait.Refused("native receiver requires the exact Codex resume")
                with native_result_config.paths(r.cfg) as native:
                    if native.journal is None:
                        raise native_result_wait.Refused("native_result_dir is not configured")
                    prompt_text, native_grant = native_result_resume.prepare_prompt(
                        native_result_wait.Ledger(native.journal),
                        dataclasses.asdict(a), r._task(a.task_id), r.agent_id, env,
                        prompt_text, complete=prompt_is_complete)
            except (native_result_wait.Refused, OSError) as exc:
                self._call("_hold_native", self._wake_coord().hold_native, a, str(exc))
                return False
        rendezvous_spec = None
        if metadata:
            if not self._call("_rendezvous_fresh", self.rendezvous_fresh, a, rendezvous_record):
                return False
            rendezvous_spec, prompt_text = self._call("_rendezvous_prompt", self.rendezvous_prompt, rendezvous_record)
        shared_launch_permit = None
        if not metadata and a.wait.get("kind") == "shared_result":
            try:
                prompt_text, shared_permit = shared_result_resume.prompt(r, a, shared_permit,
                    resume=resume, complete=prompt_is_complete, session=sid, workspaces=issued)
                prompt_text = runner_env._strip_retired_admissions(prompt_text)
                prompt_text += self._call("_pool_alias_notice", self._ws_coord().pool_alias_notice, a, issued, alias_prefix) + metadata_suffix
                shared_launch_permit = shared_result_resume.seal(r, a, shared_permit, prompt_text)
            except (ValueError, MeshError):
                shared_result_resume.hold(r, a, "shared-result fresh native readback unavailable")
                self._call("_release_gate", self._gate_coord().release_gate, a, "shared-result-readback-held")
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                return False
        if acp_publication_guard:
            prompt_text = f"{acp_publication_guard}\n\n{prompt_text}"
        if not gate_owner.admitted(r, a, resume, sid):
            self._call("_release_gate", self._gate_coord().release_gate, a, "exact-owner-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "exact owner admission differs")
            return False
        pending_wait = dict(a.wait or {})
        if native_grant is not None:
            pending_wait["native_grant"] = native_grant
        # Persist the outbox before any child exists. Registration is not delivery.
        intent = {"version": 1, "token": uuid.uuid4().hex, "turn": a.turns + 1,
                  "log_path": str(log_path), "source_read_at": source_read_at,
                  "sha256": hashlib.sha256(prompt_text.encode()).hexdigest(), "prompt": prompt_text,
                  "resume": resume, "workspaces": list(a.workspaces), "harness": a.harness,
                  "kind": "interactive" if interactive_driver else "headless", "session_id": sid,
                  "start_fp": self._call("_start_fingerprint", self._gate_coord().start_fingerprint, a.harness, a.task_id),
                  "prior": {key: getattr(a, key) for key in
                            ("turns", "session_id", "log_path", "turn_started_at", "source_read_at")}}
        # Journal first: a crash between the two writes leaves an orphan journal that no intent
        # names (harmless), never an intent without a journal that recovery cannot classify.
        delivery_directory = interactive.agent_dir(r.cfg.state_dir, r.agent.name)
        interactive.write_delivery(delivery_directory, a.id,
                                   {"version": 1, "token": intent["token"], "sha256": intent["sha256"],
                                    "phase": "reserved"})
        if not r.life.to_starting(a, expect=expect,
                                     wait={**pending_wait, "interactive_prompt_intent": intent}):
            return False
        expect = ("starting",)

        def registered(proc):
            r.procs[a.id] = proc
            spawn_wait = dict(a.wait or {})
            try:
                ok = r.life.to_running(a, marks={}, expect=expect, wait=spawn_wait,
                                       pid=proc.pid, stamp=proc_stamp_mod.proc_stamp(proc.pid),
                                       log_path=str(log_path), session_id=sid, turns=a.turns + 1,
                                       turn_started_at=anchor,
                                       source_read_at="",
                                       wake_text=a.wake_text, leader_done_at="", note="")
            except Exception:
                adapters_base.interrupt_group(proc.pid, signal.SIGTERM)
                r.procs.pop(a.id, None)
                raise
            if not ok:   # the attempt changed under us: do not leave an untracked writer behind
                adapters_base.interrupt_group(proc.pid, signal.SIGTERM)
                r.procs.pop(a.id, None)
                raise RuntimeError("attempt state changed while starting; session stopped")
            producer = None
            if not task_only or task_route is not None:
                producer = self._call("_artifact_peer_producer", self.artifact_peer_producer)
            isolated = getattr(r, "isolated_operation", None)
            if interactive_driver and adapter.fresh_pane and (producer is not None or isolated is not None):
                pane = artifact_peer.PaneDelivery(
                    interactive.delivery_path(delivery_directory, a.id), intent["token"], intent["sha256"],
                    adapter.write_policy)
                if producer is not None:
                    producer.register(a, issued, pane=pane)
                if isolated is not None and pane.policy is not None:
                    isolated.register(a, issued, pane, r.agent_id)
            elif producer is not None and not interactive_driver:
                if write_policy is None:
                    producer.register(a, issued)
                elif pinned_routes is not None:
                    producer.register(a, issued, policy=write_policy)

        launch_env = self._call("_writer_launch_env", self.writer_launch_env, a, env, expect)
        launch_env.pop(protected_pi_review.HANDOFF, None)
        launch_env.pop(host_bridge_admission.HANDOFF, None)
        if container_acp:
            if launch_env.get("MESH_RUNNER_TASK") != a.task_id or not r.agent.key:
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "acp_writer_changed")
            launch_env[acp_bridge.MESH_KEY_ENV] = r.agent.key
        if adapters_registry.is_neurohub(routed) and (launch_env.get("MESH_RUNNER_TASK") != a.task_id
                or launch_env.get("MESH_RUNNER_LANE") != r.agent.name
                or launch_env.get("MESH_RUNNER_CHECKOUT_GENERATION") != str(a.checkout.get("generation"))):
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "neurohub_writer_changed")
        if adapters_registry.is_neurohub(routed):
            try:
                context = neurohub.payment_context(r._task(a.task_id), r.mesh.vcs_links(a.task_id))
                launch_env.update(self._call("_hook_env", self._gate_coord().hook_env, a.task_id, a.mode, 'paid-recheck', a, self._call("_gate_of", self._gate_coord().gate_of, a)))
                launch_env[neurohub.PAYMENT_CONTEXT_VAR] = json.dumps(context, sort_keys=True)
                if self._call("_neurohub_work_scope", self._gate_coord().neurohub_work_scope, a, env):
                    scope = dict(version=1, task_id=a.task_id, attempt_id=a.id,
                                 lane=r.agent.name, mode=a.mode,
                                 checkout_request=a.checkout['request_id'],
                                 checkout_session=a.checkout['session_id'],
                                 checkout_generation=str(a.checkout['generation']),
                                 read_only='--read-only' in argv, workspaces=issued,
                                 git_scopes=[r.pool.native_scope(a.id, p) for p in a.workspaces])
                    launch_env[neurohub.SCOPE_VAR] = json.dumps(scope, sort_keys=True)
                    neurohub_work_mod.record_scope(r, a, env)
            except (MeshError, OSError, ValueError, TypeError, WorkspaceError, TaskEnvHeld):
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, 'neurohub_payment_context_unreadable')
        # Codex hands its MCP children an allowlisted env: name the carrier for the Mesh MCP.
        # Before the probe, so the observed argv is the one Popen receives.
        argv = adapter.with_runner_env(argv, launch_env)
        if metadata:
            try:
                argv = adapter.metadata_rendezvous_argv(argv, launch_env, rendezvous_spec)
            except (NotImplementedError, OSError, ValueError):
                self._marks().set(RUNTIME_RENDEZVOUS_UNAVAILABLE_MARK, a.id, a.task_id)
                return False
        if intent:
            launch_env["_MESH_RUNNER_PROMPT_INTENT"] = intent["token"]
            launch_env["_MESH_RUNNER_PROMPT_SHA256"] = intent["sha256"]
            if adapters_registry.is_neurohub(routed):
                # The supervisor consumes private delivery variables before native exec.
                # The receipt journal needs this separate, non-secret caller-turn selector.
                launch_env[neurohub.TURN_VAR] = intent["token"]
        if guard_file and resume:
            launch_env[interactive.PATH_GUARD_ENV] = guard_file     # the driver installs the guard from it
        probed = self._call("_probe_adapter", self._gate_coord().probe_adapter, a.harness) is not None
        expected = ""
        if probed:
            early = r._launch_obs.get(a.task_id)
            if early and early[2].available:
                expected = early[2].account_ref
            if not interactive_driver:
                # The supervisor observes the exact native argv/env/cwd it is about to Popen (transport
                # variables already removed) and refuses exec on anything but a matching available answer.
                launch_env["_MESH_RUNNER_LAUNCH_PROBE"] = json.dumps(
                    {"argv": launch_probe.helper_command(r.agent.launch_probe_command,
                                                            r.agent.launch_probe_version),
                     "version": r.agent.launch_probe_version})
                if expected:
                    launch_env["_MESH_RUNNER_LAUNCH_EXPECT"] = expected
        api_attempt = ""
        if api_route:
            # the key goes into this process's environment only: not argv, not a log, not a mark
            try:
                launch_env = api_mode.turn_env(launch_env, api_mode.read_key(
                    self._call("_api_cfg", self._gate_coord().api_cfg).credentials[api_route.credential_ref]))
            except api_mode.Refused as exc:
                r.store.event(a.id, "api_refused", exc.reason)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, exc.reason)
            argv = api_mode.with_budget(argv, min(self._call("_api_cfg", self._gate_coord().api_cfg).pools[p].run for p in api_route.pools))
            api_attempt = f"{a.id}:turn{intent['turn']}"
        protected_bridge = (
            (launch_harness == "pi" and protected_review is not None)
            or (launch_harness in host_bridge_admission.NEUROHUB_HARNESSES and host_bridge is not None)
        )
        native_policy = None if interactive_driver or protected_bridge else write_policy
        if not interactive_driver and adapters_registry.has_headless_acceptance_hook(a.harness):
            directory = interactive.agent_dir(r.cfg.state_dir, r.agent.name)
            if native_policy is not None:
                try:
                    receipt = headless_acceptance.prepare_receipt(directory, a.id, intent['token'])
                    native_policy = native_policy.with_event_file(receipt)
                except (OSError, ValueError):
                    return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, 'lane_write_acceptance_unavailable')
            argv = headless_acceptance.claude_argv(argv, directory, a.id, intent,
                                                    precreated=native_policy is not None)
        # Last recheck before any native child: a hold/revocation that landed after admission denies.
        from . import access_recovery
        if access_recovery.held(r.store, r.agent.name, a.task_id):
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "access_hold")
        if single_start.pause_blocks(r, recovery):          # a pause that landed during admission/preparation
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "op_pause", hold=False)
        if probed:
            # Observe the exact snapshot BEFORE any one-time reservation (before_spawn) is consumed; the
            # supervisor repeats it on the real Popen arguments (a late change still cannot start native).
            transport = ("_MESH_RUNNER_PROMPT_INTENT", "_MESH_RUNNER_PROMPT_SHA256",
                         "_MESH_RUNNER_LAUNCH_PROBE", "_MESH_RUNNER_LAUNCH_EXPECT", interactive.PATH_GUARD_ENV)
            try:
                # Interactive Codex: the driver execs the tail after "--" in tmux, so that tail is the
                # native argv; the env is exactly what the driver receives.
                context = launch_probe.build_context(
                    interactive.native_tail(argv) if interactive_driver else argv,
                    {k: v for k, v in launch_env.items() if k not in transport
                     and not (api_attempt and k == api_mode.KEY_VAR)}, r.agent.profile_dir)
                obs = launch_probe.observe(launch_probe.helper_command(
                    r.agent.launch_probe_command, r.agent.launch_probe_version), context,
                    version=r.agent.launch_probe_version, write_policy=write_policy)
            except (ValueError, OSError):
                obs = launch_probe.unknown(launch_probe.LOCAL["invalid"])
            if (interactive_driver and not obs.available and obs.status != "quota_blocked"
                    and not self._call("_quota_admission_required", self._gate_coord().quota_admission_required, a)):
                # Evidence the helper cannot prove (e.g. an argv form it does not know yet) must not
                # pause an ordinary interactive start forever; without a capacity proof to feed it is
                # simply not carried and the launch proceeds as before. A blocked quota still denies.
                obs = None
            if obs is not None and (not obs.available or (expected and obs.account_ref != expected)):
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait,
                                         obs.reason if not obs.available else "snapshot_identity_mismatch")
        if single_start.pause_blocks(r, recovery):          # ... or during the (slow) probe: before any reservation
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "op_pause", hold=False)
        if api_attempt:
            # admission of money: the spend pool's budget, reserved before any child exists
            try:
                self._call("_api_ledger", self._gate_coord().api_ledger).reserve(api_attempt, api_route.pools)
            except api_mode.Refused as exc:
                log.warning("%s: #%s API turn refused: %s", r.agent.name, a.task8, exc.reason)
                r.store.event(a.id, "api_refused", exc.reason)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, exc.reason)
        reserved = False
        probe_slot = ""
        held = {}

        def claim_start_probe():
            nonlocal probe_slot, held
            if subscription_review and ops_review.authorize_subscription(
                    r, a, routed, launch_env, current_gate, native_policy) != protected_review:
                raise LaunchProbeDenied(review_unverified)
            held = start_hold.covers(r.store, a.harness, intent["start_fp"])
            if held:
                probe_slot = start_hold.probe(r.store, a.harness, held)
                if not probe_slot:
                    raise LaunchProbeDenied("harness-start-held")

        try:                                # from the reservation on, any failure before a child returns it
            if api_attempt:
                self._marks().set(
                    runner_env.API_SPEND_MARK,
                    {"attempt": a.id, "key": api_attempt, "profile": api_route.profile, "pools": list(api_route.pools)},
                    a.task_id,
                )
                r.store.event(a.id, "api_admitted", json.dumps(
                    {"profile": api_route.profile, "role": api_route.role, "pools": list(api_route.pools),
                     "turn": intent["turn"]}))
            if before_spawn:
                before_spawn()     # reservation may consume input only after the durable outbox exists
                reserved = True
            if metadata and not self._call("_rendezvous_fresh", self.rendezvous_fresh, a, rendezvous_record):
                self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "rendezvous identity changed")
            if not metadata and a.wait.get("kind") == "shared_result" and not shared_result_resume.consume(
                    r, a, shared_launch_permit, intent, prompt_text):
                self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait,
                    "shared-result native permit changed before launch", before_spawn if reserved else None)
            if not gate_owner.admitted(r, a, resume, sid, at_launch=True):
                self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "exact owner admission differs",
                                         before_spawn if reserved else None)
            if delivery_hold := delivery_resolution.pending_reason(r.store, a.task_id, own_launch=a.id):
                self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
                return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, delivery_hold,
                                         before_spawn if reserved else None)
            if container_acp and resume:
                argv = adapter.route_resume_argv(argv, a, acp_lifecycle.current_routing_head(r, a))
            elif container_acp and acp_lifecycle.review_return(r, a):
                argv.extend(["--routing-verdict", "review_failed"])
            wrapper_pin = adapter.headless_wrapper_pin(
                a.harness, pinned_routes, argv, interactive_driver)
            if protected_review is not None:
                try:
                    current_gate = self._call("_gate_of", self._gate_coord().gate_of, a)
                    current = authorize_review(r, a, routed, launch_env if subscription_review else env,
                                               current_gate, write_policy)
                    if current != protected_review or wrapper_pin is not None:
                        raise ValueError(review_unverified)
                    if subscription_review:
                        if native_policy is None or current_gate != gate:
                            raise ValueError(review_unverified)
                        ops_review.check_author_provenance(r.mesh, r.store, current)
                    else:
                        argv, proof = protected_pi_review.launch_argv(current, argv, write_policy)
                        launch_env = protected_pi_review.launch_environment(launch_env, proof)
                except (OSError, ValueError, MeshError, sqlite3.Error):
                    return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, review_unverified,
                                             before_spawn if reserved else None)
            if neurohub.account_ref(routed, env) == "neurohub/gemini":
                # Drop the incoming values. Only the admitted Runner can place
                # its private dispatch writer into the canonical bridge.
                launch_env.pop(spend_attribution.JOURNAL_VAR, None)
                launch_env.pop(spend_attribution.MODULE_VAR, None)
                if env.get(neurohub.WORK_VAR) == "1":
                    try:
                        if gate.get(spend_attribution.GATE_PROTOCOL) != str(spend_attribution.SCHEMA_VERSION):
                            raise spend_attribution.Refused("incompatible spend bridge protocol")
                        launch_env.update(spend_attribution.prepare_launch(
                            r.cfg.state_dir / "spend-attribution.sqlite", intent["token"],
                            r.agent.name, r.agent_id, a.task_id, a.mode,
                            gate[spend_attribution.GATE_HEAD]))
                    except (KeyError, OSError, sqlite3.Error, spend_attribution.Refused):
                        return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "neurohub_spend_journal_unavailable",
                                                 before_spawn if reserved else None)
            if host_bridge is not None:
                try:
                    if wrapper_pin is not None or rendezvous_spec is not None:
                        raise ValueError(host_bridge_admission.UNVERIFIED)
                    argv, launch_env = host_bridge_admission.prepare(
                        r.cfg, launch_harness, host_bridge, argv, launch_env, a.id, adapter, lane=r.agent.name)
                    if launch_harness == "acp":
                        native_policy = host_bridge_admission.acp_policy(write_policy, host_bridge)
                except (OSError, ValueError, launch_guard.GuardRefused, lane_writer_lock.Refused):
                    return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait,
                                      host_bridge_admission.UNVERIFIED, before_spawn if reserved else None)
            if native_route is not None:
                try:
                    if native_policy is None or wrapper_pin is not None:
                        raise ValueError(native_cli_admission.UNVERIFIED)
                    launch_env, native_policy = native_cli_admission.prepare(
                        r.cfg, r.agent.name, launch_harness, native_route, adapter, argv, launch_env, native_policy)
                except (OSError, ValueError, launch_guard.GuardRefused, lane_writer_lock.Refused):
                    return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait,
                                      native_cli_admission.UNVERIFIED, before_spawn if reserved else None)
            ops_guard = (config_ops_start.runner_phase(
                             r, recovery, a.task_id, fresh_task=True,
                             selected_harnesses=(r._routed_harness, a.harness, adapter.name))
                         if recovery and "directory" in recovery else nullcontext())
            reservation_guard = (ops_review.subscription_spawn(
                r, a, current_gate, launch_env, native_policy, protected_review)
                if subscription_review else nullcontext())
            with reservation_guard, ops_guard:
                proc = adapter.spawn(adapters_base.Launch(argv, r.agent.profile_dir,
                                           launch_env, prompt_text,
                                           registered, None if interactive_driver else interactive.delivery_path(
                                               interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id),
                                           rendezvous=rendezvous_spec, wrapper_pin=wrapper_pin,
                                           write_policy=native_policy, protected_bridge=protected_bridge,
                                           before_input=claim_start_probe), log_path)
        except config_ops_start.InvalidPhase:
            self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, "config_ops_phase_changed",
                                     before_spawn if reserved else None, hold=False)
        except LaunchProbeDenied as exc:
            if probe_slot:
                start_hold.return_probe(r.store, a.harness, probe_slot)
            r.procs.pop(a.id, None)
            self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
            return self._call("_deny_launch", self.deny_launch, a, intent, pending_wait, exc.reason, before_spawn if reserved else None)
        except LaunchExecError as exc:
            if probe_slot:
                start_hold.return_probe(r.store, a.harness, probe_slot)
            r.procs.pop(a.id, None)
            self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
            r.life.to_starting(a, expect=a.state, wait=pending_wait,
                                  pid=0, stamp="", leader_done_at="", **intent["prior"])
            expect = ("starting",)
            # Re-observe after failure so a late permission loss is held until repair.
            if not isinstance(adapter, interactive.InteractiveAdapter):
                observation = launch_readiness.check(adapter.binary, r.agent.profile_dir, env,
                    additional_binaries=(sys.executable,), required_files=(Path(__file__).with_name("spawn_gate.py"),))
            else:
                observation = launch_readiness.check(adapter.python, r.agent.profile_dir, env,
                    additional_binaries=(adapter.base.binary, adapter.tmux), required_files=(interactive.DRIVER,))
            return self._call("_hold_launch_readiness", self._gate_coord().hold_launch_readiness, a, launch_readiness.Observation(
                "exec-denied", f"intended-exec-failed:{exc.errno}", observation.fingerprint), expect)
        except BaseException:
            if a.id not in r.procs:      # no child was registered: the budget reservation goes back
                self._call("_api_unspent", self._gate_coord().api_unspent, a, api_attempt)
            raise
        if probe_slot:
            self._gate_coord().record_start_probe(a, a.harness, held["since"])
        mark_store = self._marks()
        if mark_store.is_set(runner_env.LAUNCH_READINESS_HOLD_MARK, a.task_id):
            mark_store.clear(runner_env.LAUNCH_READINESS_HOLD_MARK, a.task_id)
            r.store.event(a.id, "launch_readiness_restored", "intended-exec-succeeded")
        if self._call("_quota_admission_required", self._gate_coord().quota_admission_required, a):
            mark_store.clear(runner_env.QUOTA_ADMISSION_REQUIRED_MARK, a.task_id)
        r._last_beat[a.id] = time.monotonic()
        reason = self._call("_record_launch", self.record_launch, a, resume, intent["token"])
        # ``delivery`` pairs this start with an unsent end of the same launch (prompt_unsent_reconciled)
        r.emit("resume" if resume else "start", a, title=a.title[:120], session=sid, delivery=intent["token"])
        if task_route is not None:
            r.emit("headless_task_route", a, harness=a.harness, profile=adapter.profile,
                   wrapper_sha256=pinned_routes[a.harness]["sha256"], confinement="supervisor")
        self._call("_keep_launch_home", self.keep_launch_home, a, env)
        r._lane_route[a.id] = lane_route
        if r.observations is not None:
            self._call("_observe_start", self.observe_start, a, adapter, interactive.native_tail(argv) if interactive_driver else argv, env)
        if effort_choice is not None:
            self._call("_effort_record", self.effort_record, a, effort_choice, log_path,
                                interactive.native_tail(argv) if interactive_driver else argv)
        log.info("%s: %s #%s (%s) pid %s%s", r.agent.name, "resumed" if resume else "started",
                 a.task8, a.title[:60], proc.pid, f" reason={reason}" if reason else "")
        return True

    def deny_launch(self, a: Attempt, intent: dict, pending_wait: dict, reason: str, before_spawn=None,
                     hold: bool = True) -> bool:
        """Refuse a native start: same session, pending input retained, one-time reservations returned,
        only a bounded local hold (no WAIT, start_after or park)."""
        r = self.runner
        undo = getattr(before_spawn, "undo", None)
        if undo is not None:
            undo()
        r._launch_obs.pop(a.task_id, None)           # the next attempt recaptures its candidate
        r.life.to_ready(a, expect=a.state, wait=pending_wait, pid=0, stamp="",
                           leader_done_at="", note="launch observation refused native exec: " + reason,
                           **intent["prior"])
        r.store.event(a.id, "launch_probe_denied", reason)
        self._call("_release_gate", self._gate_coord().release_gate, a, "launch-probe-denied")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        if hold:                                        # a pause needs no timer: paused() gates the retry
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                  "launch observation refused native exec: " + reason)
        return False

    def default_baseline(self, out: Outcome) -> Outcome:
        """``until=`` without ``after=``: the baseline is the CI/MR state at the moment the wait is
        declared. A target that is already final (a pipeline in any terminal status, a merge request
        merged or closed), one that cannot be read, or no GitLab leaves the plain wait, which wakes on
        the next check when the result is final; only a non-final target keeps a typed baseline.
        A ``jobs=[...]`` wait never falls back to the plain wait: the pipeline aggregate can stay
        ``manual`` forever, so without a baseline it is sent back instead."""
        r = self.runner
        plain = dataclasses.replace(out, extra={})
        jobs = (out.extra.get("ci_default") or {}).get("jobs")
        if r.gitlab is None:
            return self._call("_jobs_baseline_refused", self.jobs_baseline_refused, out, "no GitLab is configured") if jobs else plain
        try:
            if out.extra.get("mr_default"):
                row = r.gitlab.get_mr(out.target)
                sha = row.get("sha") if isinstance(row, dict) else None
                if (isinstance(row, dict) and row.get("state") == "opened" and isinstance(sha, str)
                        and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)):
                    return dataclasses.replace(out, extra={
                        "mr_state": {"predicate": "merged", "sha": sha, "state": "opened"}})
                return plain
            predicate = out.extra["ci_default"]["predicate"]
            row = r.gitlab.get_mr(out.target) if out.kind == "mr" else r.gitlab.get_pipeline(out.target)
            if out.kind == "mr" and (not isinstance(row, dict) or row.get("state") != "opened"):
                if jobs:
                    return self._call("_jobs_baseline_refused", self.jobs_baseline_refused, out, "its merge request is not open")
                return plain                    # merged, closed or in transit: nothing a baseline could wait for
            sha, pid, status = wake_mod.ci_observation(r.gitlab, out.kind, out.target, row=row)
        except Exception as e:                  # noqa: BLE001 - unreadable: the plain wait stands
            log.info("%s: default CI baseline for %s unreadable: %r", r.agent.name, out.target, e)
            return self._call("_jobs_baseline_refused", self.jobs_baseline_refused, out, "its pipeline could not be read") if jobs else plain
        if jobs:
            # read from the named jobs: a final pipeline status (manual) says nothing about them
            return dataclasses.replace(out, extra={"ci_change": {
                "predicate": predicate, "sha": sha, "pipeline": pid, "status": status, "jobs": jobs}})
        if status in wake_mod.PIPELINE_DONE:
            return plain                        # already final: the plain wait wakes on the next check
        return dataclasses.replace(out, extra={"ci_change": {
            "predicate": predicate, "sha": sha, "pipeline": pid, "status": status}})

    @staticmethod
    def jobs_baseline_refused(out: Outcome, why: str) -> Outcome:
        return outcome_mod.Outcome("unparsed", line=out.line, note=(
            f"`jobs=[...]` wait on {out.target} sent back: {why}, so there is no baseline to read the "
            "named jobs from; declare it again, or with an explicit `after=<sha>:<pipeline-id>:<status>`"))

    def read_outcome(self, a: Attempt, result: TurnResult, comments: list[dict]) -> OutcomeRead:
        """How the turn ended: the typed outcome the agent recorded through Mesh's turn commands in this
        turn. Mesh has validated it and already holds its wait (and released the checkout). Text is not
        read: a ``⏳ WAIT`` / ``↻ NEXT`` line in a comment or in the final message is prose, and a turn
        without a typed outcome has none. The read costs one Mesh read per settled turn (two when the
        outcome is a wait: the row names only the wait's id). When Mesh cannot be read the result is
        ``deferred``: the turn is not settled as "no outcome"."""
        r = self.runner
        started = turn_start = selection_mod.parse_time(a.turn_started_at)
        window = self._call("_no_outcome_window", self.no_outcome_window, a)
        widened = window is not None and (started is None or window < started)
        if widened:
            # The correction of a turn settled as "no outcome": a command the session recorded after
            # that settle and before this turn's anchor is read too (it may be all there is, when every
            # command of this turn was refused on the lease Mesh had already released).
            started = window
        typed = self._call("_typed_outcome", self.typed_outcome, a, started)
        if typed is runner_env.TYPED_UNREADABLE:
            return runner_env.OutcomeRead(None, "", deferred=True)
        if typed is not None:
            outcome, at = typed
            recorded = selection_mod.parse_time(at)
            if widened and turn_start is not None and recorded is not None and recorded <= turn_start:
                r.store.event(a.id, "late_typed_outcome",
                                 f"{str((outcome.typed or {}).get('kind') or '')}:{outcome.kind}"[:200])
            return runner_env.OutcomeRead(outcome, at, "typed")
        return runner_env.OutcomeRead(None, r._anchor(comments))

    def latest_turn_row(self, a: Attempt, started: dt.datetime | None, *, exact_launch: bool = False):
        """Read the newest outcome for this agent. For recovery, check any supplied launch IDs."""
        r = self.runner
        try:
            rows = r.mesh.turn_outcomes(a.task_id)
        except MeshError as e:
            if e.status in (404, 405, 501):
                return None
            return runner_env.TYPED_UNREADABLE
        except OSError:
            return runner_env.TYPED_UNREADABLE
        for row in rows:
            at = selection_mod.parse_time(row.get("created_at"))
            if at is None or (started is not None and at <= started):
                break                                    # newest first: the rest predate this turn
            if row.get("agent_id") != r.agent_id:
                continue
            if adapters_registry.is_container(a.harness) and (row.get("task_id"), row.get("session_id"), row.get("turn_id")) != (
                    a.task_id, a.id, str(a.turns)):
                continue
            if exact_launch and (
                    not row.get("id")
                    or row.get("task_id") not in (None, "", a.task_id)
                    or row.get("session_id") not in (None, "", a.id)
                    or row.get("turn_id") not in (None, "", str(a.turns))):
                return None
            return row
        return None

    def typed_outcome(self, a: Attempt, started: dt.datetime | None, *, prompt_wait: bool = False):
        """Return (Outcome, created_at), None for no outcome, or TYPED_UNREADABLE on a failed read.

        A superseded wait is unparsed. Prompt recovery requires its exact active receipt."""
        r = self.runner
        row = self.latest_turn_row(a, started, exact_launch=prompt_wait)
        if row is None or row is runner_env.TYPED_UNREADABLE:
            return row
        if prompt_wait and (row.get("kind") != "wait" or not row.get("wait_id")):
            return None
        wait = None
        if row.get("kind") == "wait":
            try:
                if not prompt_wait and row.get("wait_server_observed") is True and row.get("wait_id"):
                    # The target may finish before the agent process exits.
                    # Read this exact receipt even when it is already resolved.
                    wait = r.mesh.wait_receipt(a.task_id, row["wait_id"])
                else:
                    wait = r.mesh.active_wait(a.task_id, r.agent_id)
            except (MeshError, OSError):
                return runner_env.TYPED_UNREADABLE
            if not wait or (row.get("wait_id") and wait.get("id") != row.get("wait_id")):
                if prompt_wait:
                    return None
                outcome = outcome_mod.typed_unparsed(row, None, "its wait is no longer the active one on this card "
                                                    "(met, superseded or cancelled since)")
                r.store.event(a.id, "typed_outcome", f"{row.get('kind')}:{row.get('id') or ''}")
                return outcome, row.get("created_at") or ""
            if prompt_wait and (wait.get("task_id") not in (None, "", a.task_id)
                                or wait.get("agent_id") not in (None, "", r.agent_id)):
                return None
        outcome = outcome_mod.from_typed(row, wait, store_mod.now(), a.task8, merge=r.merge_enabled,
                             shared_result=r.cfg.shared_result_waits)
        if outcome.extra.get("ci_default") or outcome.extra.get("mr_default"):
            outcome = self._call("_default_baseline", self.default_baseline, outcome)
        if prompt_wait and outcome.kind == "unparsed":
            return None
        r.store.event(a.id, "typed_outcome", f"{row.get('kind')}:{row.get('id') or ''}")
        return outcome, row.get("created_at") or ""

    def turn_over(self, a: Attempt) -> bool:
        """True when the turn's whole process group is gone. Enforces the turn
        time limit and the grace for children left behind by the leader."""
        r = self.runner
        proc = r.procs.get(a.id)
        if proc is not None:
            proc.poll()                         # reap our child so its pid can disappear
        if not adapters_base.group_alive(a.pid, a.stamp):
            return True
        leader_alive = (proc.returncode is None) if proc is not None else bool(proc_stamp_mod.proc_stamp(a.pid))
        current = store_mod.now()
        if not leader_alive:
            if not a.leader_done_at:
                r.store.update(a, leader_done_at=store_mod.iso())
                return False
            done_at = selection_mod.parse_time(a.leader_done_at)
            if done_at and current - done_at > dt.timedelta(minutes=r.cfg.straggler_grace_minutes):
                r.store.event(a.id, "kill", "children outlived the agent's turn")
                self._call("_kill", self.kill, a)
            return False
        turn_start = selection_mod.parse_time(self._call("_turn_wall_start", self.turn_wall_start, a))
        if turn_start and current - turn_start > dt.timedelta(minutes=r.cfg.max_turn_minutes):
            r.store.event(a.id, "kill", f"turn exceeded {r.cfg.max_turn_minutes} min")
            self._call("_kill", self.kill, a)
        elif turn_start:
            self._call("_watch_progress", self.watch_progress, a, turn_start.timestamp())
        return False

    def progress_signal(self, a: Attempt, started: float) -> watchdog.Signal | None:
        """Where the running turn stands. An interactive turn's log stays empty until it ends, so
        its driver reports in a progress file; a headless turn is judged by its log."""
        r = self.runner
        key = Path(a.log_path).name.split(".")[0] if a.log_path else a.id
        report = interactive.read_progress(interactive.agent_dir(r.cfg.state_dir, r.agent.name), key)
        if report and int(report.get("pid") or 0) == a.pid:           # not an earlier turn's file
            return watchdog.Signal("driver", str(report.get("phase") or "launcher"),
                                   float(report.get("progress_at") or started), bool(report.get("external_wait")),
                                   float(report.get("updated") or 0), bool(report.get("held")),
                                   float(report.get("released_at") or 0))
        if isinstance(r.task_adapter(a.harness, a.task_id), interactive.InteractiveAdapter):
            if started < r._boot:
                return None                  # a driver of an older runner reports nothing: cannot be judged
            return watchdog.Signal("driver", "launcher", started)
        try:
            st = Path(a.log_path).stat()
        except OSError:
            return None
        # A headless log is a progress clock only (first output is not judged from it).
        return watchdog.Signal("log", "log", st.st_mtime if st.st_size else started)

    def watch_progress(self, a: Attempt, started: float) -> None:
        """End a turn that shows no first output / no progress beyond the configured limits.
        The turn is cut off like one past max_turn_minutes: the card's checkout, the worktree
        and everything saved in it stay; the next tick settles it and the usual paths resume
        or hand the task on."""
        r = self.runner
        cfg = r.cfg
        if not (cfg.turn_first_output_minutes > 0 or cfg.turn_idle_minutes > 0):
            return
        if (a.id, a.turns) in r._watchdog_fired or self._call("_watchdog_recorded", self.watchdog_recorded, a):
            return
        reason = watchdog.judge(self._call("_progress_signal", self.progress_signal, a, started), started=started, now=time.time(),
                                first_output_minutes=cfg.turn_first_output_minutes,
                                idle_minutes=cfg.turn_idle_minutes)
        if not reason:
            return
        r._watchdog_fired.add((a.id, a.turns))
        log.warning("%s: #%s turn watchdog: %s", r.agent.name, a.task8, reason)
        r.store.event(a.id, "watchdog", reason)
        r.store.event(a.id, "kill", f"turn watchdog: {reason}")
        self._call("_kill", self.kill, a)                        # the driver first: no process may type into the session after this
        if isinstance(r.task_adapter(a.harness, a.task_id), interactive.InteractiveAdapter):
            self._call("_close_window", self.close_window, a)

    def watchdog_recorded(self, a: Attempt) -> bool:
        """A watchdog event already stored for the current turn (since its last `running`
        state): the in-memory set does not survive a runner restart, the store does."""
        r = self.runner
        for _, kind, detail in reversed(r.store.events(a.id)):
            if kind == "state" and detail == "running":
                return False
            if kind == "watchdog":
                r._watchdog_fired.add((a.id, a.turns))
                return True
        return False

    def close_window(self, a: Attempt) -> None:
        """Close the attempt's harness window so a stuck session cannot write beside the one
        the next turn resumes (it resumes by session id in a fresh window). Only called after
        the turn's driver is gone."""
        r = self.runner
        if adapters_base.group_alive(a.pid, a.stamp):
            return                           # the driver outlived the kill: leave the window to it
        key = Path(a.log_path).name.split(".")[0] if a.log_path else a.id
        r._tmux.kill_window(interactive.session_name(r.agent.name), key)
        interactive.forget(interactive.agent_dir(r.cfg.state_dir, r.agent.name), key)

    def turn_wall_start(self, a: Attempt) -> str:
        r = self.runner
        return turn_usage.wall_start(r.store.events(a.id), a.turns)

    def artifact_peer_producer(self) -> artifact_peer.Producer | None:
        r = self.runner
        producer = getattr(r, "artifact_peer", None)
        return producer if producer is not None and r.agent.name in producer.settings.broker_sockets else None

    def needs_peer_lease_expiry(self) -> bool:
        r = self.runner
        isolated = getattr(r, "isolated_operation", None)
        return (
            self._call("_artifact_peer_producer", self.artifact_peer_producer) is not None
            or (isolated is not None and isolated.settings.lane == r.agent.name)
        )

    def revoke_artifact_peer(self, a: Attempt) -> None:
        producer = self._call("_artifact_peer_producer", self.artifact_peer_producer)
        if producer is not None:
            producer.revoke(a.id)
        isolated = getattr(self.runner, "isolated_operation", None)
        if isolated is not None:
            isolated.revoke(a.id)

    def kill(self, a: Attempt, *, grace: float = 10) -> None:
        r = self.runner
        self._call("_revoke_artifact_peer", self.revoke_artifact_peer, a)
        proc = r.procs.get(a.id)

        def alive() -> bool:
            if proc is not None:
                proc.poll()            # reap our child, or its zombie keeps the group "alive"
            return adapters_base.group_alive(a.pid, a.stamp)

        # A live child of ours holds its pid (even as a zombie until reaped); once it is gone
        # or reaped, the pid can belong to a different process.
        ours_alive = proc is not None and proc.poll() is None
        if not ours_alive and adapters_base.pid_reused(a.pid, a.stamp):
            # The pid now belongs to a different process: the attempt's group is gone, and
            # signalling would hit an unrelated group.
            log.warning("attempt %s: pid %s was reused (stamp %r differs); not signalling",
                        a.id, a.pid, a.stamp)
            return
        adapters_base.interrupt_group(a.pid, signal.SIGTERM)
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and alive():
            time.sleep(0.2)
        if alive():
            adapters_base.interrupt_group(a.pid, signal.SIGKILL)
            time.sleep(0.2)
            alive()

    def settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        """A turn finished: decide what happens to the attempt. A fenced write of the Runner refused for a
        lost lock while it settles ends the attempt and stops here (``LockLost``)."""
        r = self.runner
        self._call("_revoke_artifact_peer", self.revoke_artifact_peer, a)
        r._settling = a.id
        try:
            self._call("_settle", self._settle, a, mesh_wait)
        finally:
            r._settling = None
            getattr(r, "_limit_released", {}).pop(a.id, None)

    def _settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        r = self.runner
        gate = self._call("_gate_of", self._gate_coord().gate_of, a)
        prechange_gate = self._call("_is_prechange_gate", self._gate_coord().is_prechange_gate, gate)
        if prechange_gate:
            try:
                result = (r.adapter_for(a.harness).parse_turn(Path(a.log_path), r._obs_home.get(a.id) or {},
                                                               self._call("_turn_wall_start", self.turn_wall_start, a)) if a.log_path else adapters_base.TurnResult())
            except Exception:
                result = adapters_base.TurnResult()
            try:
                observed = self._call("_observed_turn", self.observed_turn, a, result)
            except Exception as e:
                log.debug("%s: observed turn unreadable: %s", r.agent.name, type(e).__name__)
                observed = None
            r._prechange_end_meta[a.id] = self._call("_prechange_attestation", self.prechange_attestation, a, result, observed)
            try:
                if (a.id, a.turns) in r._gate_returned:
                    r._gate_returned.discard((a.id, a.turns))
                else:
                    self._call("_release_gate", self._gate_coord().release_gate, a, "turn-end")
            finally:
                r._prechange_end_meta.pop(a.id, None)
        else:
            if (a.id, a.turns) in r._gate_returned:
                r._gate_returned.discard((a.id, a.turns))   # given back when the turn's end was seen
            else:
                self._call("_release_gate", self._gate_coord().release_gate, a, "turn-end")
            result = (r.adapter_for(a.harness).parse_turn(Path(a.log_path), r._obs_home.get(a.id) or {},
                                                           self._call("_turn_wall_start", self.turn_wall_start, a)) if a.log_path else adapters_base.TurnResult())
        stderr = ""
        if a.log_path:
            try:
                stderr = Path(a.log_path).with_suffix(".stderr").read_text(errors="replace")[-4000:]
            except OSError:
                pass
        pinned_resume = (bool(a.session_id)
                         and ((a.turns > 1 and r.cfg.runtime_identity is not None)
                              or lane_admission.agy_resume_binding(r.store, a) is not None))
        # A pinned native resume must never adopt a replacement thread emitted
        # by a refusing/changed harness. Reconcile it before any restart policy.
        changed_session = bool(result.session_id and result.session_id != a.session_id)
        if changed_session and not pinned_resume:
            r.store.update(a, session_id=result.session_id)
        self._call("_note_context_overheat", self.note_context_overheat, a, result)
        base = self._call("_report_spend", self.report_spend, a, result)
        self._call("_settle_api", self._gate_coord().settle_api, a, result, base)
        self._call("_record_rate_limit", self._gate_coord().record_rate_limit, a, result)
        if not prechange_gate:
            try:
                observed = self._call("_observed_turn", self.observed_turn, a, result)
            except Exception as e:                    # an unreadable rollout never fails a settle
                log.debug("%s: observed turn unreadable: %s", r.agent.name, type(e).__name__)
                observed = None                       # each consumer retries and skips on its own
        self._call("_sync_profile_runtime", self.sync_profile_runtime, a, result, observed)
        if r.observations is not None:
            self._call("_observe_settle", self.observe_settle, a, result, observed)
        r.procs.pop(a.id, None)
        lost = self._call("_lock_loss_stop", self._ws_coord().lock_loss_stop, a)
        if lost is not None:
            # stopped for a lost lock: no outcome is read and nothing is written on the card
            self._call("_finish", self.finish, a, "failed", f"checkout lost: {lost}", lock_lost=True)
            return
        if a.mode == source_review.MODE:
            source_review.settle(r, a, result)
            return
        read = mesh_wait
        if mesh_wait is not None:
            comments = r._comments(a.task_id)
            if not self._call("_consume_prompt_intent", self.consume_prompt_intent, a, a.wait["interactive_prompt_intent"], native_ack=False):
                return
            r.store.event(a.id, "prompt_mesh_wait_recovered", mesh_wait.outcome.typed["wait_id"])
        merge = self._merge_coord()
        post_merge = merge.post_merge_receipt(a)
        if post_merge and read is None:
            # Read the turn's decision before the card: the webhook can still arrive during the read.
            comments = r._comments(a.task_id)
            read = self._call("_read_outcome", self.read_outcome, a, result, comments)
        task = r._task(a.task_id)
        if post_merge and merge.author_in_review(a, task):
            if read.deferred:
                self._call("_defer_outcome_read", self.defer_outcome_read, a)
                return
            # A deliberate review handoff also leaves the author assigned in review.
            kind = (read.outcome.typed or {}).get("kind") if read.outcome is not None else None
            if kind not in ("done", "review", "handoff", "cancelled"):
                task = merge.restore_author_work(a, task, post_merge)
                if task is None:
                    return
        if r._still_ours(task, a.mode) and not self._call("_settle_native", self._wake_coord().settle_native, a, task):
            return
        auth_profile = None
        if a.harness in runner_env.AUTH_HARNESSES and (result.auth_failed or result.verification_required):
            # The process's exact profile is evidence even if ownership/status
            # changed before settle. Record it before releasing this attempt.
            auth_profile = self._call("_record_authentication_failure", self._gate_coord().record_authentication_failure, a, result.auth_only, result.verification_required)
        if not r._still_ours(task, a.mode):
            category = r.cats.category(task) if task else ""
            if category in ("done", "review"):
                # finish_task moves the card before the runner settles the turn. Use
                # its Mesh receipt to count the outcome, then keep the usual handoff.
                if read is None:
                    read = self._call("_read_outcome", self.read_outcome, a, result, [])
                if read.deferred:
                    self._call("_defer_outcome_read", self.defer_outcome_read, a)
                    return
                started = selection_mod.parse_time(a.turn_started_at)
                recorded = selection_mod.parse_time(read.at)
                receipt = (read.outcome.typed or {}) if read.outcome is not None else {}
                if (receipt.get("kind") == category and receipt.get("id")
                        and started is not None and recorded is not None and recorded > started):
                    r.store.finish_outcome(a, category)
                    self._call("_forget_lease_mesh_released", self._ws_coord().forget_lease_mesh_released,
                               a, read.outcome)
            if auth_profile is None and self._call("_handed_back", self.handed_back, task):
                self._call("_keep_handback_wait", self.keep_handback_wait, a, result)
            done = category in ("done", "review", "cancelled")
            if auth_profile is None:
                self._call("_note_ownership_loss", self._ws_coord().note_ownership_loss, a, task)
            # A terminal auth failure is operational evidence, not completion
            # evidence for this task; do not write a completion comment onto a
            # card that has moved to another owner/status.
            self._call("_end_limit_streak", self._gate_coord().end_limit_streak, a)
            self._call("_finish", self.finish, a, "completed", "task left the agent's working statuses",
                         report=done and auth_profile is None)
            return
        if mesh_wait is not None:
            self._call("_close_no_outcome_window", self.close_no_outcome_window, a)
            self._call("_settle_outcome", self.settle_outcome, a, task, result, comments, mesh_wait)
            return
        if auth_profile is not None:
            self._call("_end_limit_streak", self._gate_coord().end_limit_streak, a)                  # not a limit: a later one starts a new streak
            self._call("_authentication_failed", self._gate_coord().authentication_failed, a, auth_profile)
            return
        resume_details = f"{stderr} {result.error_details or result.error}"
        refused_resume = ((not result.finished or result.is_error)
                          and (runner_messages.NO_SESSION_HINT.search(resume_details)
                               or runner_env.UNSUPPORTED_RESUME_HINT.search(resume_details)
                               or result.provider_status == 'session_missing'))
        if pinned_resume and (refused_resume or changed_session):
            # Durable across service restarts and retry deadlines; SID, local
            # leases, wake text and guards stay. Only an exact operator rearm
            # after reconciliation permits another same-session resume.
            cause = 'session_changed' if changed_session else 'resume_refused'
            if runtime_identity.hold_resume(r.store, a, cause):
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, runtime_identity.RESUME_NOTE)
                self._call("_log_hold", self._gate_coord().log_hold, 'native resume', a.task8, runtime_identity.RESUME_NOTE)
            return
        if acp_lifecycle.settle_result(r, a, task, result, changed_session=changed_session):
            return
        stream_never_began = (not result.finished and not result.is_error and not result.final_text
                              and not result.session_id and bool(stderr.strip()))
        outage_turn = (result.provider_status in ("rate_limit", "unavailable", "session_missing")
            or (result.is_error or stream_never_began) and bool(runner_env.PROVIDER_OUTAGE_HINT.search(
            f"{result.error_details or result.error} {result.final_text} {stderr[-500:]}"))
            or result.upgrade_required
            or (result.is_error and bool(runner_env.EGRESS_HINT.search(result.error_details or result.error))))
        capped = (a.turns - r.store.auth_turns(a.id) >= r.cfg.max_turns and not outage_turn
                  and not self._call("_cap_at_resume", self._gate_coord().cap_at_resume, a))
        if capped and result.provider_refusal:
            # the capped turn was the provider's refusal of its content: it moves (or goes up) naming that
            # refusal, never as a bare turn cap that loses the category and the lane's other harness
            self._call("_provider_refused", self._gate_coord().provider_refused, a, task, result.provider_refusal)
            return
        if capped:
            self._call("_give_up", self.give_up, a, task, f"stopped after {a.turns} turns on this task")
            return
        no_session = runner_messages.NO_SESSION_HINT.search(f"{stderr} {result.error_details or result.error}")
        unsupported = a.turns > 1 and runner_env.UNSUPPORTED_RESUME_HINT.search(
            f"{stderr} {result.error_details or result.error}") and (not result.finished or result.is_error)
        mark_store = self._marks()
        restarted = mark_store.get(SESSION_RESTART_MARK, a.task_id)
        if unsupported and restarted == a.id:
            # the fresh session was refused the same way: no more unchanged resumes, checkpoint and lease stay
            self._call("_give_up", self.give_up, a, task, "the harness cannot resume this thread (child of another session); "
                                   "restarting it once did not help")
            return
        no_session = no_session or unsupported
        if (a.turns > 1 and no_session and (not result.finished or result.is_error)
                and restarted != a.id):
            # resumed a session the harness does not know (it may report that as an error
            # result, not only on stderr): start the task over, same worktrees; once per
            # attempt, so an error text that merely looks like this cannot loop
            mark_store.set(SESSION_RESTART_MARK, a.id, a.task_id)
            r.store.event(a.id, "session_restart", "resume_unsupported" if unsupported else "session_missing")
            r.life.to_ready(a, session_id="", wake_text="")
            return
        if (not result.finished and not result.is_error and not result.final_text
                and not result.session_id and stderr.strip()):          # the stream never began
            # the harness died before its stream began (bad flag, untrusted dir, missing
            # binary): a harness error with its own words, not a silent "no outcome"
            result.is_error, result.error = True, stderr.strip()[-300:]
        if not result.is_error and mark_store.is_set(runner_env.OUTAGE_SINCE_MARK, a.task_id):
            mark_store.clear(runner_env.OUTAGE_SINCE_MARK, a.task_id)   # the provider answered: the outage is over
        if not result.is_error:
            self._call("_end_limit_streak", self._gate_coord().end_limit_streak, a)                  # the provider answered: the limit streak ends
        if result.is_error and result.upgrade_required:
            self._call("_harness_upgrade_required", self._gate_coord().harness_upgrade_required, a, task, result.error_details or result.error)
            return
        if result.is_error and result.provider_refusal:
            # the provider's typed refusal of this content: not a transient harness error to resume
            self._call("_provider_refused", self._gate_coord().provider_refused, a, task, result.provider_refusal)
            return
        if result.is_error:
            if result.provider_status == "rate_limit":
                delay = max(start_gate_mod.GATE_HOLD_SECONDS, result.retry_after_seconds or 0)
                r.store.event(a.id, "auth_only_turn", str(a.turns))
                r.life.to_ready(a, pid=0, stamp="", note=result.error)
                self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + delay, result.error)
                return
            if result.provider_status == "unavailable":
                self._call("_provider_outage", self._gate_coord().provider_outage, a, task, result.error, fleet_pause=False)
                return
            text = (result.error if adapters_registry.is_neurohub(a.harness) else
                    f"{result.error_details or result.error} {result.final_text} {stderr[-500:]}")
            public_error = runner_messages.public_harness_error(text)
            if runner_env.EGRESS_HINT.search(result.error_details or result.error):
                # the adapter's typed verdict only: not a quota, not a login, not a fault of the task
                self._call("_provider_outage", self._gate_coord().provider_outage, a, task, public_error, fleet_pause=False)
                return
            if runner_env.PROVIDER_OUTAGE_HINT.search(text):
                self._call("_provider_outage", self._gate_coord().provider_outage, a, task, public_error)
                return
            if mark_store.is_set(runner_env.OUTAGE_SINCE_MARK, a.task_id):
                mark_store.clear(runner_env.OUTAGE_SINCE_MARK, a.task_id)
            if result.quota_limited or runner_messages.QUOTA_HINT.search(text) or result.rate_limit_rejected:
                # The terminal error requires fresh account admission, not a card
                # schedule or a pause of unrelated work on this lane. The gate
                # checks the existing catalog policy, including allowed reserves.
                # A headless turn carries the provider's typed verdict (rate_limit_event
                # "rejected"): the account limit is read from it, not from the wording.
                mark_store.set(runner_env.QUOTA_ADMISSION_REQUIRED_MARK, a.id, a.task_id)
                limit = result.rate_limit if result.rate_limit_rejected else None
                # the limit's own words only: the model's final text and stderr may name any time
                switched = self._call("_route_limit", self._gate_coord().route_limit, a, limit, lambda: result.error_details or result.error)
                r.life.to_ready(a, pid=0, stamp="",
                    wake_text=prompts.wake_prompt(task,
                        "the provider limit was hit; account routing selected another account"
                        if switched else "the provider limit was hit; fresh account capacity admission is required"))
                return
            self._call("_end_limit_streak", self._gate_coord().end_limit_streak, a)                  # another failure: not a limit in a row
            failures = a.no_outcome + 1
            startup = not result.session_id        # the harness reported none (Claude's pre-assigned a.session_id does not count)
            if startup:
                public_error += f" — startup: `{runner_messages.startup_error_excerpt(text)}`"
            if startup and failures >= r.cfg.max_startup_failures:
                # no session ever began: every retry dies the same way, so stop early and say why
                self._call("_give_up", self.give_up, a, task, f"the harness did not start a session in {failures} turns: {public_error}")
            elif runner_messages.POLICY_REFUSAL_HINT.search(text):
                # the provider refuses this content; the same prompt on the same harness is
                # refused again, so hand the task up now instead of spending max_failures turns
                self._call("_give_up", self.give_up, a, task, f"the harness refused the content: {public_error}")
            elif failures > r.cfg.max_failures:
                self._call("_give_up", self.give_up, a, task, f"stopped after {failures} failed turns: {public_error}")
            else:
                r.life.to_ready(a, no_outcome=failures,
                                   wake_text=prompts.wake_prompt(task, f"the previous turn failed: {public_error}"))
            return
        if result.compactions and self._call("_over_compaction_cap", self.over_compaction_cap, a, task, result.compactions):
            return
        if read is None:
            comments = r._comments(a.task_id)
            read = self._call("_read_outcome", self.read_outcome, a, result, comments)
        if read.deferred:
            self._call("_defer_outcome_read", self.defer_outcome_read, a)
            return
        self._call("_close_no_outcome_window", self.close_no_outcome_window, a)          # read: this settle stands on what the window held
        self._call("_settle_outcome", self.settle_outcome, a, task, result, comments, read)

    def settle_outcome(self, a: Attempt, task: dict, result: TurnResult, comments: list[dict],
                        read: OutcomeRead, late: bool = False) -> None:
        """Act on the outcome read for the turn: also (``late``) for a command recorded after its turn
        was settled as "no outcome" (``_late_outcome``), where ``result`` is empty."""
        runner = self.runner
        outcome, at = read.outcome, read.at
        late_at = (at or store_mod.iso()) if late else ""
        self._call("_forget_lease_mesh_released", self._ws_coord().forget_lease_mesh_released, a, outcome)
        if outcome is not None and outcome.kind == "time":
            # Settlement is the admission boundary. A typed time wait was built from Mesh's own fields
            # (outcome.from_typed checks them); its line is only a rendering and is not parsed back.
            if outcome_mod.quota_time_wait({"kind": "time", "line": outcome.line, **outcome.extra}):
                outcome = outcome_mod.Outcome("unparsed", note=outcome_mod.QUOTA_TIME_WAIT_GUIDANCE, line=outcome.line)
            elif a.mode == "work" and (refusal := self._call("_open_mr_time_wait", self._wake_coord().open_mr_time_wait, task)):
                # A timer standing in for the card's own MR/CI event. Refused like any time wait this runner
                # cannot act on: corrected once in the same session, held for a correction when repeated
                # (``_no_outcome``; the typed provenance keeps wait_kind "time" for that).
                runner.store.event(a.id, "open_mr_time_wait_refused", refusal.splitlines()[1][:200])
                outcome = dataclasses.replace(outcome, kind="unparsed", until=None, extra={}, note=refusal)
        self._call("_count_outcome", self.count_outcome, a, read, outcome)
        mark_store = self._marks()
        rules = [mark_store.get(key, a.task_id)
                 for key in (runner_env.NEUROHUB_TEXT_RULE_MARK, runner_env.NEUROHUB_WORK_RULE_MARK)]
        if ((outcome is None or outcome.kind == "unparsed")
                and adapters_registry.is_neurohub_work(a.harness)
                and a.id in rules
                and result.finished and not result.is_error and result.final_text
                and not neurohub.no_provider_answer(result)):
            # The CLI has delivered a billable answer. A missing Mesh command is
            # an operator acceptance step, never another model request.
            receipt = runner.cfg.state_dir / f"neurohub-result-{a.id}-{a.turns}.json"
            calls = {}
            for event in adapters_base.read_events(Path(a.log_path)):
                if event.get("type") == "model_call" and event.get("request_id"):
                    calls[event["request_id"]] = event
            data = {"task": a.task_id, "attempt": a.id, "turn": a.turns,
                    "model": result.model, "text": result.final_text, "calls": list(calls.values())}
            with tempfile.NamedTemporaryFile(mode="w", dir=runner.cfg.state_dir, delete=False) as stream:
                json.dump(data, stream, ensure_ascii=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(stream.name, receipt)
            self._call("_release_gate", self._gate_coord().release_gate, a, "neurohub-result")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            runner.life.to_waiting(a, wait={"kind": "neurohub-result", "since": store_mod.iso(),
                                         "receipt": str(receipt), "answer_checked": True}, wake_text="", no_outcome=0)
            runner.store.event(a.id, "neurohub_result", str(receipt))
            requests = ", ".join(calls) or "not reported"
            runner._comment(a.task_id,
                f"NeuroHub answer awaits operator acceptance. Attempt `{a.id}`, turn {a.turns}, "
                f"model `{result.model}`, request(s): `{requests}`. "
                f"Full answer and usage receipt: `{receipt}`. Close the card to accept it, or put a reason in "
                f"`resolve.d/{a.id}` on the Runner host to resume.\n\n"
                + result.final_text[:12000], key=f"neurohub-result|{a.id}|{a.turns}")
            return
        # Mesh already asked: the agent through a decision request (`ask_agent`), or the person through
        # the `❓ Blocking` comment and the human gate it armed (`ask_human`). The runner posts nothing,
        # converts nothing and routes nothing. A question to an agent still gets its request card from
        # effects.on_wait: Mesh records the request and delivers it to nobody.
        mesh_ask = outcome is not None and (
            (outcome.kind == "decision" and bool(outcome.typed.get("decision_request_id")))
            or (outcome.kind == "blocking" and bool(outcome.typed.get("human_gate_ref"))))
        if outcome is not None and outcome.note == outcome_mod.QUOTA_TIME_WAIT_GUIDANCE:
            self._call("_reject_quota_time_wait", self._wake_coord().reject_quota_time_wait, a, task)
            return
        if ((outcome is None or outcome.kind in ("unparsed", "next"))
                and (label := self._call("_park_label", self._gate_coord().park_label, task))):
            # park:* is the turn's outcome in work and review; NEXT must not bypass the label
            self._call("_park", self._gate_coord().park, a, task, label, "turn end")
            return
        if ((outcome is None or outcome.kind in ("unparsed", "next"))
                and (held := self._call("_schedule_hold_reason", self._gate_coord().schedule_hold_reason, a, task))):
            # someone's future start_after holds the card as the start path does: no correction, no NEXT
            self._call("_schedule_hold", self._gate_coord().schedule_hold, a, task, held, "turn end")
            return
        if (outcome is None or outcome.kind == "unparsed") and result.upgrade_required:
            # the turn ended on the provider's refusal of this CLI version: no outcome was
            # possible, so this is a held lane, not a miss of the card
            self._call("_harness_upgrade_required", self._gate_coord().harness_upgrade_required, a, task, result.error_details or result.error)
            return
        if (outcome is None or outcome.kind == "unparsed") and result.provider_refusal:
            # the turn ended on the provider's refusal of its content without a turn command: resuming
            # the same session is refused again, so this is no miss of the card to send back
            self._call("_provider_refused", self._gate_coord().provider_refused, a, task, result.provider_refusal)
            return
        if self._call("_own_review_resent", self.own_review_resent, a, outcome, comments):
            # The author sent its own card, already in review and still assigned to it,
            # to review again (finish_task to=review). Mesh moved nothing, so the turn used to be
            # refused as unsettled and the author asked its lead for a route. The card is where
            # it should be: the review router assigns the reviewer; the attempt ends here.
            self._call("_finish", self.finish, a, "completed", runner_env.OWN_REVIEW_RESENT)
            return
        if outcome is None and (changed := [r for r in self._call("_fence_refusals", self._ws_coord().fence_refusals, a)
                                            if r.code == checkout_fence.REVISION_CHANGED]):
            # Mesh refused the turn's closing write because the task changed under it: the agent was
            # told to read it again. Not a turn without an outcome; the next turn starts from the new text.
            runner.store.event(a.id, "input_revision_changed", str(changed[-1].input_revision))
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(
                task, "the task's title, description or custom fields changed while the previous turn ran, "
                      "so Mesh refused its closing write (input_revision_changed). Read the task again "
                      "(get_task) and then end the turn with one Mesh turn command."))
            return
        if outcome is None or outcome.kind == "unparsed":
            self._call("_no_outcome", self.no_outcome, a, task, outcome, late=late_at, seen=at)
            return
        runner.store.event(a.id, "readable_outcome", outcome.kind)   # the kind: NEXT is no verdict
        end_digest = self._call("_work_digest", self.work_digest, a) if runner.cfg.loop_streak_limit > 0 else None
        sent_back = lambda: self._call("_loop_guard", self.loop_guard, a, task, outcome, comments, end_digest, bounced=True)
        queue_contract = None
        if a.mode == "work" and outcome.kind in ("time", "queue"):
            try:
                queue_contract = runner._queue_source(task, time.time())
                if queue_contract and outcome.kind == "queue":
                    # After a served ANY wake only the targets it did not cover remain.
                    queue_contract = queue_wait.effective(runner.store, a, runner.agent_id, queue_contract)
                elif queue_contract and queue_wait.served(runner.store, a, runner.agent_id, queue_contract):
                    queue_contract = None
            except MeshError:
                return  # retry settlement, without another turn or a stale source
        if outcome.kind == "queue" and (queue_contract is None or outcome.target != a.task8):
            # No typed source, an already served one, or another card's id: nothing to observe.
            self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=outcome_mod.QUEUE_WAIT_GUIDANCE), late=late_at, seen=at)
            return
        native_receiver = None
        if outcome.kind == "native":
            try:
                with native_result_config.paths(runner.cfg) as native:
                    if native.journal is None:
                        raise native_result_wait.Refused("native_result_dir is not configured")
                    native_receiver = native_result_wait.arm(
                        native_result_wait.Ledger(native.journal), outcome.target,
                        dataclasses.asdict(a), runner._task(a.task_id), runner.agent_id)
            except (native_result_wait.Refused, OSError) as exc:
                # Invalid registration is not a supported wait or a retry timer.
                # Preserve the declaration and explicit owner/grounds for repair.
                blocked = {"owner": runner.agent_id, "reason": str(exc)[:512]}
                if not runner.life.to_unknown(a, marks={}, expect=a.state, expect_wait=a.wait,
                    pid=0, stamp="", note="native WAIT registration refused",
                    wait={"kind": "native", "target": outcome.target,
                          "native_delivery_failed": blocked}):
                    return
                runner.emit("native_registration_refused", a, **blocked)
                runner._comment(a.task_id, "[runner] Native WAIT registration refused; owner="
                    + runner.agent_id + ". Reason: " + blocked["reason"]
                    + ". Explicit integration repair required; no automatic replay.", key=f"native-registration-held|{a.id}|{a.turns}")
                self._call("_release_gate", self._gate_coord().release_gate, a, "native-registration-held")
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                return
        if outcome.kind == "receipt":
            self._call("_no_outcome", self.no_outcome,
                a,
                task,
                outcome_mod.Outcome("unparsed", line=outcome.line, note=runner_env._RECEIPT_WAIT_RETIRED_GUIDANCE),
                late=late_at,
                seen=at,
            )
            return
        gmail_reg = None
        if outcome.kind == "gmail":
            gmail_reg = self._call("_gmail_registration", self._wake_coord().gmail_registration, a, outcome)
            if gmail_reg is None:
                self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=gmail_watch.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        recovery_reg = None
        if outcome.kind == "recovery":
            recovery_reg = self._call("_recovery_registration", self._wake_coord().recovery_registration, a, outcome)
            if recovery_reg is None:
                self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=recovery_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        stall_reg = None
        if outcome.kind == "stall":
            stall_reg = self._call("_stall_registration", self._wake_coord().stall_registration, a, outcome)
            if stall_reg is None:
                self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=stall_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        if outcome.kind == "manual" and not self._call("_manual_wait_allowed", self.manual_wait_allowed, a, task, outcome):
            self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=outcome_mod.MANUAL_WAIT_GUIDANCE), late=late_at, seen=at)
            return
        lifecycle_reg = None
        if outcome.kind == "lifecycle":
            lifecycle_reg = self._call("_lifecycle_registration", self._wake_coord().lifecycle_registration, a, outcome)
            if lifecycle_reg is None:
                self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line=outcome.line, note=lifecycle_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        outcome = self._call("_bind_ci_attempt", self._wake_coord().bind_ci_attempt, outcome, at)
        missing = self._call("_missing_pipeline_wait", self._wake_coord().missing_pipeline_wait, a, outcome)
        if missing:
            if sent_back():
                return
            # a wait that can never be observed: same budget as the other sent-back waits
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, missing))
            log.info("%s: #%s wait on %s sent back: the pipeline does not exist on its host",
                     runner.agent.name, a.task8, outcome.target)
            return
        jobs_problem = self._call("_jobs_wait_problem", self._wake_coord().jobs_wait_problem, a, outcome)
        if jobs_problem:
            if sent_back():
                return
            # a wait on named jobs that cannot wake: same budget as the other sent-back waits
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, jobs_problem))
            log.info("%s: #%s wait on jobs of %s sent back", runner.agent.name, a.task8, outcome.target)
            return
        dead, dead_again = self._call("_canceled_pipeline_wait", self._wake_coord().canceled_pipeline_wait, a, outcome)
        if dead:
            if sent_back():
                return
            # Same budget as the other sent-back waits: a session that keeps re-declaring it
            # still reaches the wait budget.
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, dead))
            log.info("%s: #%s wait on %s sent back: the pipeline is in a terminal canceled state",
                     runner.agent.name, a.task8, outcome.target)
            return
        stale = (self._call("_stale_ci_baseline", self._wake_coord().stale_ci_baseline, a, {"kind": outcome.kind, "target": outcome.target,
                                             "ci_change": outcome.extra["ci_change"]})
                 if not dead_again and outcome.kind in ("pipeline", "mr") and outcome.extra.get("ci_change") else "")
        if stale:
            if sent_back():
                return
            # This wait cannot wake when its after=...:running baseline was already delivered as
            # failed. Send it back, but count it as an
            # idle wait: a session that keeps re-declaring it still reaches the wait budget.
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, stale))
            log.info("%s: #%s CI wait with a stale baseline sent back", runner.agent.name, a.task8)
            return
        unattended = "" if dead_again else self._call("_unattended_ci_wait", self._wake_coord().unattended_ci_wait, a, outcome)
        if unattended:
            if sent_back():
                return
            # Nobody will make this happen: a blocked manual stage, a finished red pipeline, or
            # the task's own MR that no review has passed. Same budget as the stale-baseline
            # bounce: a session that keeps re-declaring it still reaches the wait budget.
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, unattended))
            log.info("%s: #%s %s wait on %s sent back: it cannot complete on its own",
                     runner.agent.name, a.task8, outcome.kind, outcome.target)
            return
        idle_card = "" if outcome.typed.get("server_observed") is True else self._call("_card_wait_told", self._wake_coord().card_wait_told, a, outcome)
        if idle_card:
            # never armed, so no wake ends it: the next outcome would only supersede the Mesh wait and
            # leave its blocks edge holding the card on a gate it never declared
            self._call("_drop_sent_back_card_wait", self._wake_coord().drop_sent_back_card_wait, a, outcome, idle_card)
            if sent_back():
                return
            # same budget as the stale-baseline bounce: a session that keeps re-declaring it
            # still reaches the wait budget
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, idle_card))
            log.info("%s: #%s card wait on #%s sent back: %s", runner.agent.name, a.task8, outcome.target,
                     # cut at the sentence end, not the first ';': the human-gate kind carries its own
                     # ("human gate; decision → @lead") and the log would lose the addressee
                     idle_card.partition("; a release gate")[0].removeprefix(f"#{outcome.target} itself "))
            return
        undeployable = "" if outcome.typed.get("server_observed") is True else self._call("_deployed_wait_told", self._wake_coord().deployed_wait_told, a, outcome)
        if undeployable:
            self._call("_drop_sent_back_card_wait", self._wake_coord().drop_sent_back_card_wait, a, outcome, undeployable)
            if sent_back():
                return
            # same budget as the other bounces: a session that keeps re-declaring it reaches the budget
            runner.store.outcome(a, "wait")
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, undeployable))
            log.info("%s: #%s card wait on #%s until=deployed sent back: %s", runner.agent.name, a.task8,
                     outcome.target, undeployable.partition(". No deploy")[0].removeprefix(f"#{outcome.target} "))
            return
        # the wait is accepted from here on: only now may it retire a delivery receipt
        self._call("_forget_spent_ci_delivery", self._wake_coord().forget_spent_ci_delivery, a, outcome)
        if self._call("_loop_guard", self.loop_guard, a, task, outcome, comments, end_digest):
            return
        mark_store = self._marks()
        recheck = mark_store.get(runner_env.RECHECK_WAKE_MARK, a.task_id)
        owner, _, count = recheck.rpartition(":")
        # a mark left by another attempt (one that ended without an outcome) is not this turn's
        rechecks = int(count) if owner == a.id and count.isdigit() else 0
        if recheck:
            mark_store.clear(runner_env.RECHECK_WAKE_MARK, a.task_id)
        # a wait (or a Blocking ask) declared again after a re-check is recorded as "recheck":
        # the budget does not count it
        # ...and so is the very same wait declared again after any wake (a comment that
        # changed nothing): re-declaring a standing condition is not new work
        met = mark_store.get(runner_env.MET_WAKE_MARK, a.task_id)
        progressed = met == a.id
        # ...and a wait declared after the previous one was met (a pipeline finished, a card
        # closed, an answer came) is a step of the work, recorded as "step": the wait budget
        # is for a session that keeps waking and waiting with nothing moving
        prev_wait = a.wait or {}
        same = (outcome.kind != "next" and prev_wait.get("kind") == outcome.kind
                and prev_wait.get("target") == outcome.target
                and (prev_wait.get("handle") or "") == (outcome.handle or "")
                and prev_wait.get("until") == (outcome.until.isoformat() if outcome.until else "")
                and (prev_wait.get("merge") or {}).get("sha") == outcome.extra.get("merge", {}).get("sha"))
        runner.store.outcome(a, "next" if outcome.kind == "next"
                           else "recheck" if rechecks or same else "step" if progressed else "wait",
                           prev_wait.get("ci_progress", "") if progressed else "")
        if met:
            mark_store.clear(runner_env.MET_WAKE_MARK, a.task_id)
        if outcome.kind == "next":
            self._call("_stall_consumed_by_next", self._wake_coord().stall_consumed_by_next, a)
            before = mark_store.get(runner_env.TURN_WORK_MARK, a.task_id)
            after = end_digest if end_digest is not None else self._call("_work_digest", self.work_digest, a)
            if before and after and before != after:      # unknown is never free
                runner.store.event(a.id, "next_work")     # the turn changed HEAD or the diff
            # NEXT has no event to observe after a cap.
            mark_store.clear(runner_env.CAP_OBSERVATION_MARK, a.task_id)
            if self._gate_coord().over_next_streak(a, task):
                return
            if self._call("_over_budget", self._gate_coord().over_budget, a, task):
                return
            runner.life.to_ready(a, no_outcome=0,
                               wake_text=prompts.wake_prompt(task, "you asked to continue (continue_next)")
                               + ("\n" + outcome.extra["hint"] if outcome.extra.get("hint") else ""))
            return
        wait = {"kind": outcome.kind, "target": outcome.target, "handle": outcome.handle,
                "line": outcome.line[:400],
                "until": outcome.until.isoformat() if outcome.until else "",
                "since": at,                 # Mesh clock: only comments after this wake the task
                "started": store_mod.iso(),            # runner clock: age of the wait for its re-checks
                "note": outcome.note}
        if queue_contract:
            wait.update(kind="queue", until="", queue_request=queue_wait.new_request(a.task_id, queue_contract))
        if native_receiver is not None:
            wait["native_receiver"] = native_receiver
        if outcome.kind == "result":
            wait["result_binding"] = outcome.extra["result_binding"]
            wait["result_receiver_session_id"] = outcome.extra["result_receiver_session_id"]
            wait["result_fence"] = named_result_wait.fence(runner, a)
        if outcome.kind == "shared_result":
            receipt = dict(id=outcome.typed.get("wait_id"), task_id=a.task_id,
                           agent_id=runner.agent_id, kind="shared_result", **outcome.extra)
            try:
                if runner.cfg.shared_result_waits is not True:
                    raise ValueError("shared-result observer disabled")
                wait.update(shared_result_wait.park(runner, a, receipt))
            except ValueError:
                self._call("_no_outcome", self.no_outcome, a, task, outcome_mod.Outcome("unparsed", line="Shared result wait",
                    note="Shared-result receiver incarnation is unavailable; repair the exact binding."),
                    late=late_at, seen=at)
                return
        if outcome.typed.get("wait_id"):
            merge = self._merge_coord()
            if receipt := merge.author_merge_receipt(a):
                # The webhook can still arrive after the author records the first follow-up wait.
                # Carry the receipt with this wait without affecting checkout at its wake.
                wait[merge.POST_MERGE] = receipt
            # the Mesh wait this attempt now observes: resolved on Mesh when the attempt leaves it
            # (``_resolve_left_wait``); kept on the attempt so it survives a restart
            wait["mesh_wait_id"] = outcome.typed["wait_id"]
            if outcome.typed.get("server_observed") is True:
                wait["server_observed"] = True
        if mesh_ask:
            for key in ("decision_request_id", "human_gate_ref"):
                if outcome.typed.get(key):
                    wait[key] = outcome.typed[key]
        if gmail_reg:
            wait["gmail_reg"] = gmail_reg["id"]
        if recovery_reg:
            wait["recovery_reg"] = recovery_reg["reg_id"]
        if lifecycle_reg:
            wait["lifecycle_reg"] = lifecycle_reg["reg_id"]
        if stall_reg:
            wait["stall_reg"] = stall_reg["reg_id"]
        for key in ("ci_change", "mr_state", "watch_comments_by", "converted_from", "external_time", "card_condition",
                    "card_dependency", "card_criterion"):
            if outcome.extra.get(key):
                wait[key] = outcome.extra[key]
        if outcome.kind == "merge":
            wait["merge"] = {**outcome.extra["merge"], "runs": 0}
        if same and prev_wait.get("cap_event_signature"):
            wait["cap_event_signature"] = prev_wait["cap_event_signature"]
        if rechecks:
            wait["rechecks"] = rechecks
        if outcome.kind in ("pipeline", "mr") and runner.gitlab is None:
            # Preserve the event and baseline. Missing integration cannot assert a deadline.
            wait["integration_blocked"] = "GitLab observer unavailable"
            if not prev_wait.get("integration_blocked"):
                runner._comment(a.task_id, "⚠️ Integration blocked: GitLab observer unavailable for "
                              f"`{outcome.kind}:{outcome.target}`. The event wait is retained with no "
                              "timer/start_after. Restore this lane's GitLab observer or route the "
                              "integration repair to its owner; a timer cannot resolve this dependency.", key=f"gitlab-observer-blocked|{a.id}|{a.turns}")
        if wait["kind"] in ("mr", "pipeline") and runner.gitlab is not None and not wake_mod.typed_wait(wait):
            try:
                # what is already there: a result that is final now wakes the wait on the
                # next check (waiting for it would never end); anything else is the
                # baseline a later change is measured against
                seeded = runner.gitlab.seed(wait["kind"], outcome.target, store_mod.now())
                prev = a.wait or {}
                if prev.get("kind") == wait["kind"] and prev.get("target") == outcome.target:
                    # the same wait again after being woken on this very state: the agent
                    # knows it and waits for it to change; do not wake it in a loop
                    if {k: v for k, v in (prev.get("seen") or {}).items() if k in ("pipeline", "mr_pipeline")} \
                            == {k: v for k, v in seeded.get("seen", {}).items() if k in ("pipeline", "mr_pipeline")}:
                        was_final = seeded.pop("settled", None)
                        rewaits = int(prev.get("dead_rewaits", 0) or 0)
                        if was_final and not rewaits:
                            # a wait on a terminal state that nothing will change is a dead
                            # wait (measured: a card re-declared a failed pipeline and slept
                            # on it for hours). Say so once, with the way out.
                            seeded["settled"] = (
                                f"{was_final}; you were already woken on this result and declared the same wait "
                                "again. It is final and will not change, so waiting on it cannot progress: take "
                                "the next action on it (fix and push, retry the pipeline, merge, or ROUTE to "
                                "the holder), or WAIT on a different event")
                            seeded["dead_rewaits"] = 1
                        elif was_final:
                            # Already corrected once: neither a 2h timer nor repeated cap wakeups
                            # can change this terminal result. Require a concrete correction.
                            self._call("_correction_hold", self.correction_hold, a, task, f"{was_final}; the result remains final. "
                                                  "Take the required action or declare a different real event")
                            return
                    told = (prev.get("seen") or {}).get("no_pipeline_told")
                    if told:
                        seeded.setdefault("seen", {})["no_pipeline_told"] = told
                wait.update(seeded)
            except Exception:
                pass
        # Save the structured target and baseline before a cap finishes this attempt.
        # A finished attempt releases its worktrees: recovery must use a normal new
        # start, never resume paths which the pool may have leased to another writer.
        observable = wait["kind"] in ("pipeline", "mr", "card", "merge")
        if observable:
            runner.store.update(a, wait=wait)
            mark_store.set(runner_env.CAP_OBSERVATION_MARK, a.id, a.task_id)
        else:
            mark_store.clear(runner_env.CAP_OBSERVATION_MARK, a.task_id)
        if outcome.kind == "decision" and outcome.handle and self._call("_budget_spent", self._gate_coord().budget_spent, a):
            # A cap requeues the task to wait for new input; the question to an agent must already
            # be filed by then, or nobody is asked and no input can ever arrive. An ``ask_agent``
            # request Mesh opened wakes nobody either: its request card is filed here the same way.
            # Only a plain agent addressee: person asks, unanswerable or invalid asks keep their
            # path (they raise gates and comments that a cap must not trigger).
            try:
                gated = (runner._task(a.task_id) or task).get("human_gate")   # a person hold stays authoritative
                matches = {} if gated else self._call("_recipient_matches", self.recipient_matches, outcome.handle)
                addressee = runner.effects._resolve_agent(outcome.handle, runner.me)
            except MeshError:
                matches, addressee = {}, None
            only = next(iter(matches.values())) if len(matches) == 1 else {}
            if (addressee and only.get("kind") == "agent" and only.get("id") == addressee.get("id")
                    and addressee.get("id") != runner.agent_id
                    and not self._call("_unavailable", self.unavailable, str(addressee.get("name") or outcome.handle), str(addressee["id"]))
                    and (not wait.get("decision_request_id") or runner.effects._typed_question(a, wait))):
                runner.effects._file_decision(a, task, wait, runner.me)
                if wait.get("decision_request_id"):
                    wait["ask_filed"] = True
        # An accepted ``merge`` wait hands the next step to the runner's own gate, which runs only
        # from the waiting attempt. A cap here would requeue the task to wait for new input
        # instead, and nothing could ever arrive: the merge request's remaining jobs are started
        # by the gate alone. The wait is still counted as an idle wait (so the next idle wait of
        # a session that keeps declaring them is capped), and the NEXT and step budgets still stop it.
        if self._call("_over_budget", self._gate_coord().over_budget, a, task, idle_exempt=outcome.kind == "merge"):
            ended = runner.store.get(a.id)
            if not ended or ended.state != "failed":
                mark_store.clear(runner_env.CAP_OBSERVATION_MARK, a.task_id)
            return
        mark_store.clear(runner_env.CAP_OBSERVATION_MARK, a.task_id)
        if outcome.kind in ("blocking", "decision") and outcome.handle and not mesh_ask:
            told = self._call("_route_ask", self.route_ask, a, task, outcome, wait, at)
            if (runner.store.get(a.id) or a).state in ("failed", "completed", "aborted"):
                return
            if told:
                runner.life.to_ready(a, no_outcome=0, wake_text=told)
                log.info("%s: #%s ask to @%s not raised by Mesh; told the agent", runner.agent.name, a.task8,
                         outcome.handle)
                return
        if mesh_ask and outcome.kind == "decision" and outcome.handle:
            told = self._call("_unserved_typed_ask", self.unserved_typed_ask, a, task, outcome)
            if (runner.store.get(a.id) or a).state in ("failed", "completed", "aborted"):
                return
            if told:
                if outcome.typed.get("wait_id"):
                    self._call("_queue_wait_resolve", self._wake_coord().queue_wait_resolve, a, str(outcome.typed["wait_id"]), "cancelled",
                                             f"@{outcome.handle} has no lane in this workspace")
                runner.life.to_ready(a, no_outcome=0, wake_text=told)
                log.info("%s: #%s ask_agent to @%s: no lane of it in this workspace; told the agent",
                         runner.agent.name, a.task8, outcome.handle)
                return
        if native_receiver is not None:
            # Save the token-free observation fence BEFORE releasing the lease.
            if not runner.store.update_with_marks(a, {}, expect=a.state,
                    expect_wait=a.wait, wait=wait):
                return
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        runner.effects.on_wait(a, task, wait, runner.me)
        if wait.get("kind") == "queue":
            req = wait["queue_request"]
            mark = queue_wait.intent(a, req, runner.agent_id, time.time())
            marks = {queue_wait.key(req): json.dumps(mark)}
            # turn_started_at is the comment cursor (newest comment's created_at); a source in the
            # task description has no comment, so the spawn time is the evidence the turn read it.
            read = [t for t in (selection_mod.parse_time(a.turn_started_at), selection_mod.parse_time(a.source_read_at)) if t is not None]
            if read and max(read).timestamp() >= req["contract"]["observed_at"]:
                # The turn that just ended read the thread with this request in it: it is
                # the owner's first move, so it is not woken a second time for it.
                marks[queue_wait.delivered_key(runner.agent_id, req["contract"])] = "delivered"
                marks[queue_wait.FLOOR_KEY] = queue_wait.raised_floor(
                    runner.store, runner.agent.name, a.task_id, req["contract"])
            runner.life.to_waiting(a, marks=marks, expect=a.state, wait=wait, no_outcome=0)
        else:
            runner.life.to_waiting(a, wait=wait, no_outcome=0)
        if a.state == "waiting":
            runner.close_interactive_wait(a)
            waiting_worktrees.release(runner, a)
        runner.emit("wait", a, wait=wait["kind"], target=wait.get("target") or wait.get("handle") or wait.get("until"))
        log.info("%s: #%s waits: %s %s", runner.agent.name, a.task8, wait["kind"],
                 wait.get("target") or wait.get("handle") or wait.get("until"))

    def defer_outcome_read(self, a: Attempt) -> None:
        """Mesh could not say whether the turn recorded a typed outcome. Settling now would either ask
        the agent again for an outcome it may have recorded, or stand on a marker the typed outcome
        overrides; the attempt is left as it is and ``settle`` runs again on the next tick, as it does
        when the queue source cannot be read. One ``outcome_read_deferred`` event per attempt turn."""
        r = self.runner
        if self._marks().claim(OUTCOME_READ_DEFERRED_MARK, f"{a.id}:{a.turns}", a.task_id):
            r.store.event(a.id, "outcome_read_deferred", f"turn {a.turns}")
            r.emit("outcome_read_deferred", a)
            log.info("%s: #%s turn outcome unreadable on Mesh; settling again on the next tick",
                     r.agent.name, a.task8)

    def count_outcome(self, a: Attempt, read: OutcomeRead, outcome: Outcome | None) -> None:
        """How the turn ended, counted once per attempt turn (a settle that runs again for the same
        turn is not counted again): an ``outcome_source`` event and the in-process totals per
        (source, harness) that ``status.json`` shows. They measure the move from marker lines to the
        typed turn commands; the only sources are ``typed`` and ``none``."""
        r = self.runner
        if not self._marks().claim(OUTCOME_SOURCE_MARK, f"{a.id}:{a.turns}", a.task_id):
            return
        source = read.source if outcome is not None else "none"
        detail = {"source": source, "kind": outcome.kind if outcome is not None else "none",
                  "harness": a.harness}
        r.store.event(a.id, "outcome_source", json.dumps(detail))
        r.emit("outcome_source", a, outcome=detail)          # "kind" is the event's own field there
        with r._outcome_sources_lock:
            r._outcome_sources[(source, a.harness)] += 1

    def outcome_sources(self) -> dict[str, dict[str, int]]:
        """Turns settled since start, by outcome source and harness: {source: {harness: n}}."""
        r = self.runner
        with r._outcome_sources_lock:
            counts = dict(r._outcome_sources)
        out: dict[str, dict[str, int]] = {}
        for (source, harness), n in counts.items():
            out.setdefault(source, {})[harness] = n
        return out

    @staticmethod
    def manual_wait_allowed(a: Attempt, task: dict | None, outcome: Outcome) -> bool:
        """A manual wait names this card itself and stands only on a card a lead labelled
        ``wake:manual``: without that decision it would be a silent park."""
        labels = {str(l.get("name") if isinstance(l, dict) else l).casefold()
                  for l in (task or {}).get("labels") or []}
        return outcome.target == a.task8 and "wake:manual" in labels

    def own_review_resent(self, a: Attempt, outcome: Outcome | None, comments: list[dict]) -> bool:
        """A review-mode turn on the agent's own work ended with ``finish_task to=review``: Mesh
        recorded the outcome but the card was already in review, so nothing moved. A reviewer's
        to=review on someone else's card is not this: it stays a correction."""
        return (a.mode == "review" and outcome is not None and outcome.kind == "unparsed"
                and (outcome.typed or {}).get("kind") == "review"
                and self._call("_own_work", self._review_coord().own_work, a.task_id, comments) is not None)

    def no_outcome(self, a: Attempt, task: dict, outcome: Outcome | None, late: str = "",
                    seen: str = "") -> None:
        """The turn ended without a declaration the runner can read.

        Misses are counted while unbroken by a readable outcome, across lanes. The first is
        corrected in the same session (``max_no_outcome``). A malformed time WAIT repeated after
        that correction becomes a correction hold (no timer). Otherwise the second in a row sends
        the task back to todo with the same lane until new input arrives (no timer). From the
        ``no_outcome_route_after``-th in a row it goes to the lead, unless it already went up for
        this reason: the lead that receives it never hands it further up.

        ``late`` (the command's created_at): the command was recorded after its turn had been settled,
        counted and corrected as "no outcome", and this runner cannot act on it either. The correction
        stands, now naming what was recorded; nothing is counted twice for the one turn.

        ``seen`` (created_at of the row this settle read): the window for a late command opens after it,
        so the row already counted here is never read again as the late one."""
        r = self.runner
        line = outcome.line if outcome else ""
        got = self._marks().get(COMPACTIONS_MARK, a.task_id)
        compacted = bool(got.startswith(a.id + ":") and got.split(":")[1] not in ("", "0"))
        # a review session's first prompt carries the review protocol, not the outcome contract: the
        # pointer to "the contract in this session's first prompt" would point at nothing there
        prompt = prompts.no_outcome_prompt(task, line, outcome.note if outcome else "", merge=r.merge_enabled,
                                           full=compacted or a.mode == "review", named_result=r.cfg.named_result_wait_prompts,
                                           **shared_result_resume.prompt_capabilities(r))
        if late:
            r.store.event(a.id, "late_outcome_refused", line.strip()[:200])
            r.life.to_ready(a, marks=runner_env.NO_OUTCOME_WINDOW_MARK.as_mark(
                {"attempt": a.id, "turn": a.turns, "since": late}), wake_text=prompt)
            return
        r.store.event(a.id, "no_outcome", line.strip()[:200])
        misses = r.store.events_since_readable(a.task_id, "no_outcome")
        routed = r.store.events_on_task(a.task_id, "no_outcome_routed") > 0   # survives readable outcomes
        last = f" (last: `{line.strip()[:160]}`)" if line else ""
        if not routed and misses >= r.cfg.no_outcome_route_after:
            self._call("_give_up_no_outcome", self.give_up_no_outcome, a, task, f"the session ended without a readable outcome {misses} turns in a row" + last)
            return
        if a.no_outcome < r.cfg.max_no_outcome:
            # An interactive session can go on after this settle and record a command: from this turn's
            # start on it is this turn's outcome, read before the correction is issued and at its settle.
            since = a.turn_started_at
            if (read := selection_mod.parse_time(seen)) is not None and ((start := selection_mod.parse_time(since)) is None or read > start):
                since = seen
            r.life.to_ready(a, marks={runner_env.NO_OUTCOME_WINDOW: json.dumps(
                {"attempt": a.id, "turn": a.turns, "since": since})},
                no_outcome=a.no_outcome + 1, wake_text=prompt)
            return
        why = f"{misses} turns in a row ended without a readable outcome" + last
        if outcome and outcome.kind == "unparsed" and (outcome.typed or {}).get("wait_kind") == "time":
            # a time wait Mesh recorded but this runner refuses (no timezone, no published source, a
            # dependency or poll dressed as a time event), declared again after the correction
            self._call("_correction_hold", self.correction_hold, a, task, f"{why}; {outcome.note}")
            return
        if (a.mode == "work"
                and self._call("_requeue_on_event", self._gate_coord().requeue_on_event, task, "no outcome", "🔁 NO OUTCOME", why, a, keep_lane=True)):
            return
        if not routed:
            self._call("_give_up_no_outcome", self.give_up_no_outcome, a, task, why)
            return
        # already handed up for this reason and nothing to wait on: the receiving lead keeps it in todo
        self._call("_to_todo", self.to_todo, a, task)
        self._call("_finish", self.finish, a, "failed", f"no readable outcome: {why}")
        r._comment(a.task_id, f"NO OUTCOME: {why}; already handed up for this, so it stays here. "
                                 "Back in todo until someone writes here.", key=f"no-outcome|{a.id}|{a.turns}")

    def give_up_no_outcome(self, a: Attempt, task: dict, why: str) -> None:
        # the only give-up whose hold waits for a comment (no cooldown): with nobody above, it starts again
        r = self.runner
        self._call("_give_up", self.give_up, a, task, why, refeed=True)
        ended = r.store.get(a.id)
        if ended and (ended.note or "").startswith("routed to lead"):
            # only a card that really went up is marked; the lead that receives it never hands it on
            r.store.event(a.id, "no_outcome_routed", why[:200])

    def already_posted(self, a, body: str) -> bool:
        """Whether this agent already left exactly ``body`` on the task. An unreadable thread is
        False: posting once more is the lesser harm than dropping the note."""
        r = self.runner
        try:
            return any(c.get("author_id") == r.agent_id and (c.get("body") or "").strip() == body.strip()
                       for c in r.mesh.comments(a.task_id))
        except MeshError:
            return False

    def recipient_matches(self, handle: str) -> dict:
        """The workspace recipients a handle names, keyed (kind, id). An agent's service user
        shares its slug ("Example (QA Mesh)" next to agent Example): that pair counts as the agent."""
        r = self.runner
        rows = r.mesh.workspace_recipients(r.me.get("workspace_id", ""), handle)
        key = handle.casefold()
        matches = {(row.get("kind"), row.get("id")): row for row in rows
                   if str(row.get("slug") or "").casefold() == key
                   or (row.get("kind") == "agent"
                       and str(row.get("display_name") or "").casefold() == key)}
        if len(matches) > 1:
            # An agent's service user shares its slug ("Example (QA Mesh)" next to agent
            # Example). `WAIT decision` is addressed to an agent; a person is asked by
            # `❓ Blocking`. Mesh marks a service user (is_service_user + agent_id), so a
            # same-slug person, whatever their display name, stays ambiguous.
            agents = [row for row in matches.values() if row.get("kind") == "agent"]
            if len(agents) == 1:
                others = [row for row in matches.values() if row is not agents[0]]
                if len(others) == 1 and all(row.get("kind") == "user"
                                 and row.get("is_service_user") is True
                                 and row.get("agent_id") == agents[0].get("id")
                                 for row in others):
                    matches = {(agents[0]["kind"], agents[0]["id"]): agents[0]}
        return matches

    def route_ask(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, at: str) -> str:
        """Who a question goes to; sets ``wait["kind"]``. Returns a wake text when the
        agent must hear back at once, else ''.

        An agent is asked through a decision request (effects), never a human gate.
        A person is asked only by Mesh: it raises the gate from the ``❓ Blocking``
        line of the agent's comment after checking that the question was not
        answered already. The runner never sets the gate itself: such a gate skips
        that check, carries no question and only a person can lift it. A refused repeat
        ask, a shadow-mode lead or an ask to an agent must not enter human triage.
        When Mesh raised nothing, the agent is told why,
        once per reason; after that the wait holds until someone comments."""
        r = self.runner
        # A real gate remains authoritative even if this turn names a bad handle
        # or the roster is unavailable. Never bypass an existing human hold.
        try:
            fresh = r._task(a.task_id) or task
        except MeshError:
            fresh = task
        if fresh.get("human_gate"):
            wait["kind"] = "blocking"
            return ""
        try:
            matches = self._call("_recipient_matches", self.recipient_matches, outcome.handle)
            if len(matches) != 1:
                reason = "ambiguous recipient" if matches else "unknown recipient"
                return self._call("_invalid_ask", self.invalid_ask, a, task, outcome.handle, reason)
            recipient = next(iter(matches.values()))
            if recipient.get("kind") == "agent":
                addressee = r.effects._resolve_agent(outcome.handle, r.me)
                if not addressee or addressee.get("id") != recipient.get("id"):
                    unable = "recipient agent is not resolvable by this runner"
                elif addressee.get("id") == r.agent_id:
                    unable = "it is the asking agent itself"
                else:
                    unable = self._call("_unavailable", self.unavailable, str(addressee.get("name") or outcome.handle), str(addressee["id"]))
                if unable:
                    # nobody would ever answer: the project lead decides (no timer involved)
                    if r.cfg.unanswerable_ask_to_lead and self._call("_ask_to_lead", self.ask_to_lead,
                            a, task, outcome, wait, recipient.get("id"), unable):
                        return ""
                    if (not addressee or addressee.get("id") != recipient.get("id")
                            or addressee.get("id") == r.agent_id or unable.startswith(runner_env.NO_LANE_HERE)):
                        # a question to yourself, or to an agent no lane of which serves this workspace,
                        # is answered by nobody, and there is no lead to take it: waiting would park the
                        # card (and whatever waits on it) for good
                        return self._call("_invalid_ask", self.invalid_ask, a, task, outcome.handle, unable)
                wait["kind"] = "decision"
                return ""
            if recipient.get("kind") != "user":
                return self._call("_invalid_ask", self.invalid_ask, a, task, outcome.handle, "unsupported recipient kind")
            # before the lead redirect: a soft-classified login question is the registry's too
            told = self._call("_login_ask_refusal", self.login_ask_refusal, a, task, outcome)
            if told:
                return told
            if outcome.kind == "decision" and (outcome.note or "").strip():
                redirect = self._call("_person_ask_redirect", self.person_ask_redirect, task, outcome, recipient)
                if redirect and self._call("_ask_to_lead", self.ask_to_lead, a, task, outcome, wait, recipient.get("id"), redirect[0],
                                                  soft=redirect[1]):
                    return ""
        except MeshError:
            return self._call("_invalid_ask", self.invalid_ask, a, task, outcome.handle, "recipient roster unavailable; identity unverified")
        wait["kind"] = "decision"
        wait["person_ask"] = True
        # An empty question raises nothing: there is no text to show the person, so no `❓ Blocking`
        # line is posted, no gate is raised and the question is neither classified nor redirected to
        # the lead (both need the text). It stays a person-ask decision wait, which wake.py re-checks
        # on a bounded interval ("no human gate or agent request stands behind it").
        if outcome.kind == "decision" and (outcome.note or "").strip():
            # `WAIT decision:@person` is the agent's question to a person in the wrong
            # form: Mesh raises nothing from it and nobody would ever see it. Put the
            # question where Mesh reads it, the agent's own `❓ Blocking` line, once per
            # question; Mesh still decides (answered already, gate) and a refusal is
            # told to the agent below.
            asked = hashlib.sha1(f"{outcome.handle.casefold()}\n{outcome.note.strip()}".encode()).hexdigest()[:12]
            mark_store = self._marks()
            posted = mark_store.get(ASK_POSTED_MARK, a.task_id).split(",")
            if asked not in posted:
                try:
                    r.mesh.add_comment(
                        a.task_id, f"Вопрос из `WAIT decision:@{outcome.handle}` — адресат человек, "
                                   f"поднимаю как запрос.\n\n❓ Blocking @{outcome.handle}: {outcome.note.strip()}",
                        key=f"ask|{a.task_id}|{len([p for p in posted if p])}")
                    # remembered only once delivered: a refused or failed POST is retried
                    # on the next turn, and every question and addressee is kept, not the last
                    mark_store.set(ASK_POSTED_MARK, ",".join([*posted, asked]).strip(","), a.task_id)
                    fresh = r._task(a.task_id) or fresh
                except MeshError as e:
                    log.warning("%s: ask #%s: post: %s", r.agent.name, a.task8, e)
                if fresh.get("human_gate"):
                    wait["kind"] = "blocking"
                    return ""
        since = selection_mod.parse_time(at)
        refusal = next((c for c in reversed(r._comments(a.task_id))
                        if (c.get("system_code") == "repeat_ask_refused"
                            or (c.get("body") or "").startswith(("🔁 Auto: human_gate not armed", "🔒 Gate on ")))
                        and (since is None or (selection_mod.parse_time(c.get("created_at")) or since) >= since)), None)
        # keyed on what was refused, not on the notice: Mesh posts a new notice (new id)
        # for every repeat of the same already-answered question
        params = (refusal or {}).get("system_params") or {}
        reason = (f"refused:{params.get('answered_at') or (refusal.get('body') or '')[:300]}" if refusal
                  else f"no-marker:{outcome.kind}")
        mark_store = self._marks()
        if mark_store.get(ASK_NOT_RAISED_MARK, a.task_id) == reason:
            # Mesh refused the gate: no person event exists. Surface the routing failure and
            # stop this attempt without a guessed 6h schedule or another automatic prompt loop.
            wait.pop("person_ask", None)
            self._call("_correction_hold", self.correction_hold, a, task, f"integration blocked: ask to @{outcome.handle} was not raised by Mesh; "
                                  "repair the recipient/gate route or act on the existing answer. "
                                  "No retry timer was created")
            return ""
        mark_store.set(ASK_NOT_RAISED_MARK, reason, a.task_id)
        return prompts.ask_not_raised_prompt(task, outcome.handle, (refusal or {}).get("body") or "")

    def login_ask_refusal(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        """A question to a person about logging in that the account registry already answers
        (live session, a command, SSO) goes back to the lane once with the registry's facts, on
        any harness: the Claude add_comment hook covers only Claude lanes. The check is the
        configured command; a failure of it, or the same question declared again, lets the
        question through, so a person is never lost behind it."""
        r = self.runner
        argv, note = r.cfg.login_ask_check, (outcome.note or "").strip()
        if not argv or outcome.kind != "decision" or not note:
            return ""
        asked = hashlib.sha1(note.encode()).hexdigest()[:12]
        mark_store = self._marks()
        if mark_store.get(LOGIN_ASK_REFUSED_MARK, a.task_id) == asked:
            return ""
        try:
            res = subprocess.run([*argv, "--task", a.task8], input=note, capture_output=True, text=True,
                                 timeout=30)
        except (OSError, ValueError, subprocess.SubprocessError) as e:   # ValueError: undecodable output
            log.warning("%s: #%s login-ask check: %s", r.agent.name, a.task8, e)
            return ""
        if res.returncode != 10 or not res.stdout.strip():
            return ""
        mark_store.set(LOGIN_ASK_REFUSED_MARK, asked, a.task_id)
        log.info("%s: #%s login ask to @%s answered by the registry; told the agent", r.agent.name,
                 a.task8, outcome.handle)
        return prompts.login_ask_refused_prompt(task, outcome.handle, res.stdout)

    def person_ask_redirect(self, task: dict, outcome: Outcome, recipient: dict) -> tuple[str, bool] | None:
        """(why, soft) when a question to this person goes to the project lead instead of
        raising a human gate; None when the person is asked. A configured test or service user is
        never asked. A soft question (no hard rule of asks.py) goes to the lead."""
        r = self.runner
        flagged = any(recipient.get(k) is True for k in ("is_test", "is_service", "is_bot", "test_user"))
        if r.cfg.unanswerable_ask_to_lead and flagged:
            return f"@{outcome.handle} is a test or service account that does not answer", False
        verdict = asks.classify(outcome.note, task.get("labels"), r.cfg.hard_ask_patterns,
                                r.cfg.hard_ask_labels)
        if verdict.hard:
            return None
        return f"soft question ({verdict.rule})", True

    def ask_to_lead(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, asked_id: str | None,
                     why: str, soft: bool = False) -> bool:
        """Put the question to the project lead as an agent decision request (effects files it
        from the wait's ``handle``), with a comment on the card saying whom and why. The card waits
        for the lead's answer like for any agent, on the event and never on a timer. False when no
        lead can take it: the caller then behaves as it always did."""
        r = self.runner
        try:
            leads, _ = self._call("_lead_chain", self.lead_chain, task)
        except MeshError:
            return False
        leads = [x for x in leads if x.get("id") and x.get("id") != asked_id]
        lead = next((x for x in leads if not self._call("_unavailable", self.unavailable, str(x.get("name") or ""), str(x.get("id") or ""))),
                    None)
        # a lead this runner does not run may still be driven from elsewhere; a paused one is not, nor one
        # whose lanes here all serve other workspaces
        lead = lead or next((x for x in leads if x.get("name")
                             and self._call("_unavailable", self.unavailable, str(x["name"]), str(x.get("id") or ""))
                             == "it is not run by this runner"), None)
        if not lead or not lead.get("name"):
            return False
        wait.update(kind="decision", handle=str(lead["name"]), asked_handle=outcome.handle, redirected=why[:200])
        wait.pop("person_ask", None)
        key = hashlib.sha1(f"{outcome.handle.casefold()}\n{(outcome.note or '').strip()}\n{lead['name']}"
                           .encode()).hexdigest()[:12]
        mark_store = self._marks()
        if mark_store.get(ASK_REDIRECTED_MARK, a.task_id) != key:
            mark_store.set(ASK_REDIRECTED_MARK, key, a.task_id)
            r._comment(a.task_id,
                          f"Question to @{outcome.handle} goes to the project lead @{lead['name']}: {why}."
                          + (" Decided by lead, owner may override by commenting here." if soft else
                             f" @{lead['name']} answers with a comment on this card."), key=f"ask-lead|{a.id}|{a.turns}")
        log.info("%s: #%s ask to @%s redirected to lead %s: %s", r.agent.name, a.task8, outcome.handle,
                 lead["name"], why)
        return True

    def unserved_typed_ask(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        """An ``ask_agent`` question (Mesh already opened the request) to an agent that is run here, but by no
        lane in this workspace: its request card would sit in a queue nobody polls. The agent hears at once,
        the way ``_route_ask`` tells it about an unroutable marker ask; no card is filed. '' = deliver as
        usual: the addressee has a lane here, or it cannot be told (a failed read, an agent not run here, a
        lane whose key is not read yet)."""
        r = self.runner
        try:
            addressee = r.effects._resolve_agent(outcome.handle, r.me)
        except MeshError:
            return ""                             # the card path retries the lookup
        if not addressee or not addressee.get("id") or addressee.get("id") == r.agent_id:
            return ""
        unable = self._call("_unavailable", self.unavailable, str(addressee.get("name") or outcome.handle), str(addressee["id"]))
        if not unable.startswith(runner_env.NO_LANE_HERE):
            return ""
        return self._call("_invalid_ask", self.invalid_ask, a, task, outcome.handle, unable)

    def invalid_ask(self, a: Attempt, task: dict, handle: str, reason: str) -> str:
        """One correction per attempt, then a visible release, never a silent WAIT.

        This also bounds roster outages: at most two lookups/turns before the
        normal failed-attempt gate applies its comment/cooldown policy.
        """
        r = self.runner
        if reason.startswith(runner_env.NO_LANE_HERE):
            text = (f"Task #{a.task8}: cannot route recipient @{handle}: {reason}. No request card was filed. "
                    "Ask an agent that answers in this workspace, ask a person with ask_human, choose a real "
                    "card/event to wait on, or make the decision and continue.")
        else:
            text = (f"Task #{a.task8}: cannot route recipient @{handle}: {reason}. No human ask was posted. "
                    "Use an exact workspace agent name or user slug, choose a real card/event to wait on, "
                    "or make the decision and continue. Local helper types are not workspace recipients.")
        mark_store = self._marks()
        if mark_store.get(ASK_INVALID_MARK, a.task_id) != a.id:
            mark_store.set(ASK_INVALID_MARK, a.id, a.task_id)
            return "[runner] " + text
        # Keep the diagnostic visible without transferring ownership to an
        # arbitrary person/agent. The normal failure cooldown applies.
        self._call("_to_todo", self.to_todo, a, task)
        self._call("_finish", self.finish, a, "failed", f"invalid recipient: {reason}")
        r._comment(a.task_id, text + " Repeated invalid/unverified recipient; released until a new comment or the failure cooldown passes.", key=f"invalid-ask|{a.id}|{a.turns}")
        return ""

    def lead_chain(self, task: dict) -> tuple[list[dict], list[str]]:
        """Leads above this agent for this task, nearest first: its own `lead`, that
        lead's `lead` while it is an agent of this runner, then the project's lead (a
        name or an agent id). Also why a configured lead cannot be used (a name no agent
        of this workspace has: a hand-off cannot reach another workspace)."""
        r = self.runner
        project_lead = r.cfg.project_leads.get(task.get("project_id", ""), "")
        names, raw = [], r.agent.lead or project_lead
        while raw and raw.casefold() not in {n.casefold() for n in names} and len(names) < 6:
            names.append(raw)
            ours = next((ag for ag in r.cfg.agents if ag.name.casefold() == raw.casefold()), None)
            raw = ours.lead if ours else ""
        if project_lead and project_lead.casefold() not in {n.casefold() for n in names}:
            names.append(project_lead)
        leads, notes = [], []
        for raw in names:
            if raw.casefold() == r.agent.name.casefold():
                continue
            if len(raw) == 36 and raw.count("-") == 4:
                lead = {"id": raw, "name": r.effects.agent_name_by_id(raw, r.me) or raw[:8]}
            else:
                lead = r.effects._resolve_agent(raw, r.me)
            if lead is None:
                notes.append(f"lead {raw} is not in this workspace")
                log.warning("%s: #%s lead %s is not in this workspace", r.agent.name, task.get("id", "")[:8], raw)
            elif lead.get("id") != r.agent_id and lead not in leads:
                leads.append(lead)
        return leads, notes

    def pick_lead(self, task: dict) -> tuple[dict | None, str]:
        """(the lead to hand this task to now or None, why a nearer lead was passed
        over or none is left; '' = nothing to say). A task this agent
        already handed up today came back (a rule, a person, a lead's own hand-off):
        it stays, or the cards circle between the same agents. A lead that itself
        started the task ``daily_start_cap`` times today is skipped for the next one up."""
        r = self.runner
        today = store_mod.now().date().isoformat()
        came_back = self._marks().get(HANDED_UP_MARK, task["id"]) == today
        leads, notes = self._call("_lead_chain", self.lead_chain, task)
        cap = r.cfg.daily_start_cap
        for lead in leads:
            name = str(lead.get("name") or "")
            runner_name = next((ag.name for ag in r.cfg.agents if ag.name.casefold() == name.casefold()), name)
            starts = r.store.starts_today(runner_name, task["id"]) if cap else 0
            if cap and starts >= cap:
                notes.append(f"{name} already started it {starts} times today")
                continue
            if came_back and not self._call("_lead_has_room", self.lead_has_room, lead, runner_name):
                # Back from a lead that has no free slot: keep it, or it circles
                # between two busy agents. A lead with room takes it again: left
                # with an agent past its own cap, the task would wait for tomorrow.
                notes.append(f"{name} has no free slot")
                continue
            if came_back:
                notes.append(f"it came back once today; {name} has a free slot")
            return lead, "; ".join(notes)
        if came_back:
            return None, "; ".join(["it was handed up once today already and came back"] + notes)
        return None, "; ".join(notes)

    def lead_has_room(self, lead: dict, runner_name: str) -> bool:
        """A lead run by this runner with fewer active attempts than its slots. A lead
        this runner does not run has no visible capacity and counts as busy."""
        r = self.runner
        ours = next((ag for ag in r.cfg.agents if ag.name.casefold() == runner_name.casefold()), None)
        if ours is None:
            return False
        slots = ours.max_parallel if ours.max_parallel > 0 else max(1, int(lead.get("max_concurrent_tasks") or 1))
        return r.store.active_count(ours.name) < slots

    def handed(self, task_id: str) -> None:
        self._marks().set(HANDED_UP_MARK, store_mod.now().date().isoformat(), task_id)

    def keep_handback_wait(self, a: Attempt, result: TurnResult) -> None:
        """A review session that moved the task back into the work statuses, still assigned to this
        agent, and ended with a WAIT: the review attempt ends here, but the wait is the work's next
        step. It is kept for the next start of the task, so a start cap there waits on it instead
        of on "new input" (measured: a reviewer's ``WAIT merge:`` after its own hand-back was lost,
        and the start cap held the task with nothing that could ever wake it)."""
        r = self.runner
        try:
            read = self._call("_read_outcome", self.read_outcome, a, result, r._comments(a.task_id))
        except MeshError:
            return
        outcome, at = read.outcome, read.at
        if outcome is None or outcome.kind not in runner_env.VCS_CAP_WAITS or not outcome.target:
            return
        wait = {"kind": outcome.kind, "target": outcome.target, "handle": outcome.handle,
                "line": outcome.line[:400], "until": outcome.until.isoformat() if outcome.until else "",
                "since": at, "started": store_mod.iso(), "note": outcome.note}
        for key in ("ci_change", "mr_state"):
            if outcome.extra.get(key):
                wait[key] = outcome.extra[key]
        if outcome.kind == "merge":
            wait["merge"] = {**outcome.extra["merge"], "runs": 0}
        self._marks().set(runner_env.HANDBACK_WAIT_MARK, {"attempt": a.id, "wait": wait}, a.task_id)
        log.info("%s: #%s review handed the task back with %s %s; kept for its next start",
                 r.agent.name, a.task8, outcome.kind, outcome.target)

    def handback_wait(self, task_id: str) -> dict | None:
        rec = self._marks().get(runner_env.HANDBACK_WAIT_MARK, task_id) or {}
        wait = rec.get("wait")
        return wait if isinstance(wait, dict) and wait.get("kind") in runner_env.VCS_CAP_WAITS and wait.get("target") else None

    def same_pool(self, other: AgentConfig) -> bool:
        """Another agent that can take this agent's work: the same ``pool`` name when either sets
        one; otherwise the same set of repositories under the same lead (same product, same team)."""
        runner = self.runner
        mine = runner.agent
        if mine.pool or other.pool:
            return bool(mine.pool) and mine.pool.casefold() == other.pool.casefold()
        repos = {r.name for r in mine.repos}
        return (bool(repos) and repos == {r.name for r in other.repos}
                and mine.lead.casefold() == other.lead.casefold())

    def serving_lanes(self, agent_id: str) -> list | None:
        """The lanes of this process that are agent ``agent_id`` in this lane's workspace, or None when that
        cannot be told: no id, no lane list, this lane's workspace unread, the agent not run here at all,
        or a lane whose key was not read yet (it may be the one). One agent can have several lanes, one per
        workspace its keys open (``ops`` and ``ops-vc``); a lane name says nothing about the workspace,
        the ``me`` of its key does. An empty list: the agent is run here, only for other workspaces."""
        r = self.runner
        lanes, ws = r.lanes, str((r.me or {}).get("workspace_id") or "")
        if not agent_id or not lanes or not ws:
            return None
        theirs = [ar for ar in lanes if str((ar.me or {}).get("id") or "") == agent_id]
        if not theirs:
            return None
        here = [ar for ar in theirs if str(ar.me.get("workspace_id") or "") == ws]
        if not here and any(not (ar.me or {}).get("id") for ar in lanes):
            return None
        return here

    def lanes_in_workspace(self) -> list[str]:
        """Names of the other lanes of this process in this lane's workspace (a hint for a refused ask)."""
        r = self.runner
        ws = str((r.me or {}).get("workspace_id") or "")
        return sorted({str((ar.me or {}).get("name") or ar.agent.name) for ar in (r.lanes or [])
                       if ar is not r and ws and str((ar.me or {}).get("workspace_id") or "") == ws})

    def no_lane_reason(self) -> str:
        here = self._call("_lanes_in_workspace", self.lanes_in_workspace)
        return (runner_env.NO_LANE_HERE + " (its lanes serve other workspaces), so a request card would never be answered; "
                + ("agents answering in this workspace: " + ", ".join(here) if here
                   else "no other agent answers in this workspace")
                + "; a person is asked with ask_human")

    def unavailable(self, name: str, agent_id: str = "") -> str:
        """Why the named agent cannot take or answer anything now ('' = it can): it has no lane of this
        runner in this lane's workspace (``agent_id`` given), it is not run by this runner, or it is paused
        (config ``paused`` or a pause token)."""
        r = self.runner
        serving = self._call("_serving_lanes", self.serving_lanes, agent_id)
        if serving is not None:
            if not serving:
                return self._call("_no_lane_reason", self.no_lane_reason)
            if all(r._name_paused(ar.agent) for ar in serving):
                return "it is paused"
            return ""
        ours = next((ag for ag in r.cfg.agents if ag.name.casefold() == name.casefold()), None)
        if ours is None:
            return "it is not run by this runner"
        if r._name_paused(ours):
            return "it is paused"
        return ""

    def free_peer(self, task: dict) -> tuple[AgentConfig, dict] | None:
        """A peer of this agent's pool that can start this task now: enabled, not paused, resolvable
        in the workspace, serving the task's project, with a free slot, not capped on this very task
        and not itself waiting for input on it. A task a cap already moved here today is not moved
        on again, or it circles."""
        r = self.runner
        today = store_mod.now().date().isoformat()
        if self._marks().get(runner_env.CAP_REASSIGNED_MARK, task["id"]) == today:
            return None
        cap = r.cfg.daily_start_cap
        plain = dict(task, start_after=None, checked_out_by=None, checkout_expires=None, checkout_expires_at=None)
        for ag in r.cfg.agents:
            if ag.name == r.agent.name or not self._call("_same_pool", self.same_pool, ag) or self._call("_unavailable", self.unavailable, ag.name):
                continue
            if selection_mod.static_skip_reason(plain, ag.policy, store_mod.now()):
                continue
            if cap and r.store.starts_today(ag.name, task["id"]) >= cap:
                continue
            if self._call("_cap_wait_of", self._gate_coord().cap_wait_of, ag.name, task["id"]):
                continue
            try:
                found = r.effects._resolve_agent(ag.name, r.me)
            except MeshError:
                return None
            if found and found.get("id") != r.agent_id and self._call("_lead_has_room", self.lead_has_room, found, ag.name):
                return ag, found
        return None

    def work_digest(self, a: Attempt) -> str:
        """HEAD and uncommitted diff of the attempt's leased worktrees ('' = none or unreadable).
        Equal digests at turn start and end mean the turn left no work behind."""
        r = self.runner
        parts = []
        for path in sorted(a.workspaces or []):
            try:
                head = r.pool.run_git(Path(path), "rev-parse", "HEAD", timeout=20)
                diff = r.pool.run_git(Path(path), "diff", "HEAD", timeout=20) + "\0" + \
                    r.pool.run_git(Path(path), "status", "--porcelain", "-uall", timeout=20)
            except (WorkspaceError, OSError, subprocess.SubprocessError):
                return ""
            parts.append(f"{path}:{head}:{hashlib.sha1(diff.encode(errors='surrogateescape')).hexdigest()}")
        return hashlib.sha1("\n".join(parts).encode()).hexdigest() if parts else ""

    def own_turn_comments(self, a: Attempt, comments: list[dict]) -> list[str]:
        """What the agent itself wrote on the card during this turn, one text per comment, runner
        notes left out. Judged by Mesh's clock, like ``_read_outcome``."""
        r = self.runner
        started = selection_mod.parse_time(a.turn_started_at)
        if started is None:
            return []
        texts = []
        for c in comments:
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            body = c.get("body") or ""
            at = selection_mod.parse_time(c.get("created_at"))
            if author != r.agent_id or body.startswith("[runner") or at is None or at <= started:
                continue
            text = body.strip()
            if text:
                texts.append(text)
        return texts

    @staticmethod
    def comment_gist(text: str) -> str:
        """A comment with what changes between two status reports taken out: lowercase, no URL query
        strings, dates, times, hex ids / shas (7+ hex characters) or numbers, punctuation and
        whitespace collapsed. "still waiting for pipeline 21234 (checked 14:05)" and the same line
        an hour later have the same gist."""
        t = text.lower()
        for pattern, repl in runner_env.LOOP_COMMENT_NOISE:
            t = pattern.sub(repl, t)
        return re.sub(r"[\W_]+", " ", t).strip()

    @staticmethod
    def loop_signature(outcome: Outcome) -> str:
        """Which wait the agent declared. A time wait is told apart by its reason, not its clock
        (every time wait ends at a different moment); a question by its text."""
        parts = [outcome.kind, outcome.target or "", outcome.handle or ""]
        if outcome.kind in ("time", "blocking", "decision"):
            parts.append((outcome.note or "").strip())
        for key in ("ci_change", "merge", "mr_state"):
            if outcome.extra.get(key):
                parts.append(json.dumps(outcome.extra[key], sort_keys=True, default=str))
        return "|".join(parts)

    def loop_guard(self, a: Attempt, task: dict | None, outcome: Outcome, comments: list[dict],
                    end_digest: str, bounced: bool = False) -> bool:
        """Catch a loop by repetition without progress (``loop_streak_limit``); True = handed up.

        Called once per settled turn with a readable outcome: with ``bounced`` where the runner is
        about to send the declaration back, otherwise where it accepts it. The turn extends,
        resets or leaves alone the task's streak (a store mark, so it survives attempts and
        restarts).

        Progress resets it: a comment of the agent's own that is news (at least ``LOOP_COMMENT_MIN``
        characters once ``_comment_gist`` has taken the numbers, times and ids out, and a gist not
        seen among its comments in this window), the worktree moved (HEAD or diff; unreadable counts
        as moved), the card changed status, the wake was a met event (a pipeline finished, a card
        closed), or the agent declared a wait it has not declared in this window (the first wait is
        new). The worktree, status and met signals clear the window: what was declared and said
        before is forgotten (the previous wait is kept apart, only to tell a standing wait kept
        after a wake from a new one). A new wait or comment only resets the count and joins the window,
        so alternating between waits A and B, or between two comments, is still a repeat.

        No progress extends it: a NEXT; a wait the runner sent back and the agent declared again;
        a wait declared again that is not the previous one but is in the window (ping-pong); the
        same wait declared again, and accepted, in a turn the agent started itself with NEXT.

        Neutral (the streak stays as it is): an accepted wait declared again after a wake that was
        not the agent's own NEXT, a runner re-check above all. A standing wait that is checked
        and kept is not an agent loop; how often it is woken is the wake policy's concern."""
        r = self.runner
        limit = r.cfg.loop_streak_limit
        if limit <= 0:
            return False
        agent, tid = r.agent.name, a.task_id
        mark_store = self._marks()
        state = mark_store.get(LOOP_STREAK_MARK, tid)
        gists = [self._call("_comment_gist", self.comment_gist, t) for t in self._call("_own_turn_comments", self.own_turn_comments, a, comments)]
        seen_gists = list(state.get("cmts") or [])
        news = False
        for g in dict.fromkeys(gists):                  # a comment is news once per window
            hashed = hashlib.sha1(g.encode()).hexdigest()[:16]
            if len(g) >= runner_env.LOOP_COMMENT_MIN and hashed not in seen_gists:
                news = True
            if g:
                seen_gists.append(hashed)
        before = mark_store.get(runner_env.TURN_WORK_MARK, tid)
        if not a.workspaces:
            moved = False                       # no worktree: this signal does not exist
        else:
            moved = not before or not end_digest or before != end_digest    # unreadable: cannot show it idle
        status = str((task or {}).get("status_id") or "")
        met = mark_store.get_entry(runner_env.MET_WAKE_MARK, tid)
        met_at = met.raw_at if met and met.value == a.id else ""
        previous = state.get("sig", "")
        signature = previous if outcome.kind == "next" else self._call("_loop_signature", self.loop_signature, outcome)
        own_next = state.get("last") == "next"          # this turn began with the agent's own NEXT
        window = list(state.get("seen") or [])
        fresh = ""                                       # progress that starts a new window
        if moved:
            fresh = "worktree changed"
        elif status and state.get("st") and status != state["st"]:
            fresh = "status changed"
        elif met_at and met_at != state.get("met", ""):
            fresh = "woken by a met event"
        if fresh:
            window = []                                  # progress clears the window completely
            seen_gists = [hashlib.sha1(g.encode()).hexdigest()[:16] for g in dict.fromkeys(gists) if g]
        streak = list(state.get("log") or [])
        is_wait = outcome.kind != "next"
        same_as_previous = is_wait and signature == previous
        in_window = is_wait and signature in window
        what = outcome.kind + (f":{outcome.target or '@' + outcome.handle}" if is_wait
                               and (outcome.target or outcome.handle) else "")
        if fresh or news:
            streak = []
        elif not is_wait:
            streak.append("NEXT, nothing changed, no new comment")
        elif not (same_as_previous or in_window):
            streak = []                          # a wait not declared in this window is a move
        elif bounced:
            streak.append(f"{what} sent back by the runner and declared again")
        elif in_window and own_next and same_as_previous:
            streak.append(f"{what} declared again in a turn started by its own NEXT, nothing changed")
        elif in_window and not same_as_previous:
            streak.append(f"{what} declared again after other waits, nothing changed (alternating)")
        # else: the standing wait, accepted, declared again after a wake (a re-check included): neutral
        if is_wait and signature not in window:
            window.append(signature)
        new = {"log": streak[-max(limit, 1):], "sig": signature, "seen": window[-runner_env.LOOP_WINDOW:],
               "cmts": seen_gists[-runner_env.LOOP_WINDOW:],
               "st": status or state.get("st", ""), "met": met_at or state.get("met", ""),
               "last": "next" if outcome.kind == "next" else "wait"}
        if len(streak) < limit:
            mark_store.set(LOOP_STREAK_MARK, new, tid)
            return False
        why = (f"{len(streak)} turns in a row without progress (nothing changed in the worktree, no new "
               f"comment from {agent}, no new wait): " +
               "; ".join(f"{i}. {line}" for i, line in enumerate(streak[-limit:], 1)))
        mark_store.clear(LOOP_STREAK_MARK, tid)        # a fresh start begins a fresh streak
        r.store.event(a.id, "loop", why)
        log.info("%s: #%s loop: %s", agent, a.task8, why)
        self._call("_hand_up", self.hand_up, a, task, "🔁 LOOP", why, "loop")
        return True

    def context_rotate_limit(self, harness: str) -> int:
        return adapters_registry.context_rotate_limit(harness, self.runner.cfg)

    def note_context_overheat(self, a: Attempt, result: TurnResult) -> None:
        """One model call of this turn reached its context limit (``TurnResult.peak_context``, not the sum). The
        session is marked for rotation and a ``context_overheat`` event is written to runner.sqlite; the
        next launch of the card starts a fresh session instead of resuming it (``_spawn``)."""
        r = self.runner
        limit = self._call("_context_rotate_limit", self.context_rotate_limit, a.harness)
        if not limit or not result.session_id or result.peak_context < limit:
            return
        over = {"turn": a.turns, "peak": result.peak_context, "limit": limit, "session": result.session_id}
        log.info("%s: #%s turn %s: one call carried %s tokens of context (limit %s); session %s rotates",
                 r.agent.name, a.task8, a.turns, result.peak_context, limit, result.session_id[:8])
        r.store.event(a.id, "context_overheat", json.dumps(over))
        self._marks().set(runner_env.CONTEXT_ROTATE_KEY, over, a.task_id)

    def context_overheated(self, a: Attempt) -> dict:
        """The overheat note of the session this launch is about to resume; {} when there is none, the
        mark names another session, or the control is off (0 turns a pending rotation off too)."""
        if not self._call("_context_rotate_limit", self.context_rotate_limit, a.harness) or not a.session_id:
            return {}
        over = self._marks().get(runner_env.CONTEXT_ROTATE_KEY, a.task_id) or {}
        return over if over.get("session") == a.session_id else {}

    def over_compaction_cap(self, a: Attempt, task: dict | None, new: int) -> bool:
        """Count the attempt's context compactions; past the cap the task goes up: a
        session compacted that often has lost its own thread of work."""
        r = self.runner
        mark_store = self._marks()
        got = mark_store.get(COMPACTIONS_MARK, a.task_id)
        prev = int(got.split(":")[1]) if got.startswith(a.id + ":") else 0
        total = prev + new
        mark_store.set(COMPACTIONS_MARK, f"{a.id}:{total}", a.task_id)
        if not r.cfg.max_compactions or total < r.cfg.max_compactions:
            return False
        self._call("_hand_up", self.hand_up, a, task, "🗜 COMPACTION CAP", f"{total} context compactions in one session on this task",
                      "compaction cap")
        return True

    def correction_hold(self, a: Attempt, task: dict | None, why: str) -> None:
        """A broken wait contract needs new input, not a cooldown or daily-budget retry.

        Persist the hold in the failed attempt so a runner restart cannot lose it. A foreign
        correction comment or an explicit own NEXT releases selection; neither elapsed
        time nor our notice does.
        """
        r = self.runner
        self._call("_to_todo", self.to_todo, a, task)
        self._call("_finish", self.finish, a, "failed", "wait correction required: " + why)
        r._comment(a.task_id, "⚠️ WAIT CORRECTION REQUIRED: " + why
                      + f". Repair owner: @{r.agent.lead or r.agent.name}; replace the malformed wait with the event "
                      + "or cited external timestamp above, then have another author post a correction, or explicitly "
                      + "call `continue_next note=<what was corrected>` from this Mesh identity. No retry timer was created.", key=f"correction-hold|{a.id}|{a.turns}")

    def give_up(self, a: Attempt, task: dict | None, why: str, refeed: bool = False) -> None:
        """The runner cannot carry this task further. It must not stay in the
        agent's working status looking taken: it goes to the lead, or back to todo. ``refeed``: with
        nobody above, start it again once a day in a fresh session (``_refeed_gave_up``)."""
        self._call("_hand_up", self.hand_up, a, task, "⚠️ RUNNER GAVE UP", why, "gave up", refeed=refeed)

    def hand_up(self, a: Attempt, task: dict | None, banner: str, why: str, short: str,
                 refeed: bool = False) -> None:
        r = self.runner
        if (task and short != "gave up" and a.mode == "work"
                and self._call("_requeue_on_event", self._gate_coord().requeue_on_event, task, short, banner, why, a)):
            return                          # a cap is work stuck, not mechanics broken: no hand-up
        lead, why_not = self._call("_pick_lead", self.pick_lead, task) if task else (None, "")
        if why_not:
            why += f"; {why_not}"
        if why_not and not lead and short not in ("loop", runner_env.NEXT_STREAK_CAP):
            # a lead exists but cannot take it now (it came back, the leads are capped, the
            # lead is in another workspace): the agent keeps it, in todo, until tomorrow
            # (loops and NEXT streaks fall through to the hold on a new comment)
            self._call("_to_todo", self.to_todo, a, task)
            self._call("_finish", self.finish, a, "failed", f"{short}: {why}")
            log.info("%s: #%s %s: kept until tomorrow: %s", r.agent.name, a.task8, short, why)
            self._call("_keep_until_tomorrow", self._gate_coord().keep_until_tomorrow, a.task_id, f"{banner}: {why}.", short)
            return
        if lead:
            try:
                r.mesh.assign(a.task_id, lead["id"])          # first: a pinned task refuses here
            except MeshError as e:
                self._call("_finish", self.finish, a, "failed", f"{short}: {why}; hand-off refused: {e}")
                r._comment(a.task_id, f"{banner}: {why}. Could not hand it to {lead.get('name')} "
                                         f"({e.status}); released until someone writes here.", key=f"hand-up|{a.id}|{a.turns}")
                return
            self._call("_handed", self.handed, a.task_id)
            self._call("_to_todo", self.to_todo, a, task, always=True, expect_assignee=lead["id"])
            r._comment(a.task_id, f"{banner}: {why}. Handed to {lead.get('name')} to decide how to unblock it.", key=f"hand-up|{a.id}|{a.turns}")
            self._call("_finish", self.finish, a, "completed", f"routed to lead {lead.get('name')}: {why}")
            return
        # no one above: this agent ends its escalation chain (no lead, or the project's lead is
        # itself). Nobody else is due to write on the card, so a give-up that would wait for a comment
        # starts again once a day in a fresh session instead.
        if refeed and task and a.mode == "work" and self._call("_refeed_gave_up", self.refeed_gave_up, a, task, banner, why):
            return
        # the agent keeps it, but in todo, so the board does not show work nobody does; it starts
        # again when someone writes on the task (a turn budget or a re-fed give-up also the next UTC day)
        self._call("_to_todo", self.to_todo, a, task)
        self._call("_finish", self.finish, a, "failed", f"{short}: {why}")
        r._comment(a.task_id, f"{banner}: {why}; no lead to hand it to. Back in todo"
                                 + (" until tomorrow (UTC) or until someone writes here."
                                    if short == "turn budget" or refeed else " until someone writes here."),
                      key=f"hand-up|{a.id}|{a.turns}")

    def refeed_gave_up(self, a: Attempt, task: dict, banner: str, why: str) -> bool:
        """RUNNER GAVE UP on a card of an agent with nobody above it (the chain lane -> lead -> ... ->
        ops ends at ops): the card goes back to todo with the same assignee and starts again at
        once in a fresh session, whose first prompt says the previous one gave up. Once per card and
        UTC day (and inside ``daily_start_cap``): a second give-up the same day waits in todo for a
        comment or the next UTC day. A run of missing outcomes starts over for the fresh session, so
        its first miss is corrected like any other. False (nothing done) when it was already re-fed
        today or the card could not be moved to todo."""
        r = self.runner
        today = store_mod.now().date().isoformat()
        mark_store = self._marks()
        if mark_store.get(runner_env.GAVE_UP_REFED_MARK, a.task_id) == today:
            return False
        if not self._call("_back_to_todo", self._gate_coord().back_to_todo, task):
            log.warning("%s: #%s gave up: could not move it to todo; not started again", r.agent.name, a.task8)
            return False
        mark_store.set(runner_env.GAVE_UP_REFED_MARK, today, a.task_id)
        mark_store.clear(runner_env.CAP_WAIT_MARK, a.task_id)
        r._task_backoff.pop(a.task_id, None)
        r._budget_backoff.pop(a.task_id, None)
        r.store.event(a.id, "gave_up_refed", why[:200])
        r.store.event(a.id, "no_outcome_reset", "gave up: started again in a fresh session")
        self._call("_finish", self.finish, a, "completed", f"{first_start_mod.GAVE_UP_REFED_NOTE}: {why}")
        r.emit("gave_up_refed", a, why=why[:200])
        log.info("%s: #%s gave up with no lead: started again in a fresh session", r.agent.name, a.task8)
        r._comment(a.task_id, f"{banner}: {why}; no lead to hand it to, so it starts again once in a fresh "
                                 f"session, still assigned to {r.agent.name}. If that session gives up too, "
                                 "the card waits in todo until someone writes here or the next UTC day.",
                      key=f"hand-up|{a.id}|{a.turns}")
        return True

    def to_todo(self, a: Attempt, task: dict | None, always: bool = False, expect_assignee: str = "") -> None:
        """Back to todo only a card this attempt still holds in the stage the runner put it in.
        ``always`` no longer skips that check: a hand-up must not undo a stage or owner someone
        else set while the old attempt was ending."""
        r = self.runner
        if not task:
            return
        if not always and r.cats.category(task) != "in_progress":
            return
        self._call("_guarded_todo", self.guarded_todo, a.task_id, task, expect_assignee or r.agent_id, a.task8)

    def guarded_todo(self, tid: str, snapshot: dict, assignee: str, label: str) -> bool:
        """Move to todo after re-reading the card now. The snapshot is from the start of the attempt;
        a person or another agent may have changed stage/owner since. Skipped (False) unless the fresh
        card is still in the stage the snapshot had or the project's default working stage, in an
        in_progress category, assigned to ``assignee``. The move itself carries
        expected_version/expected_status_id, so the server refuses (409) if the card changed after
        this read."""
        r = self.runner
        try:
            fresh = r.mesh.task(tid)
            if (fresh.get("assignee_id") or (fresh.get("assignee") or {}).get("id")) != assignee:
                log.info("%s: #%s todo skipped: owner changed", r.agent.name, label)
                return False
            if r.cats.category(fresh) == "todo":
                return True                          # already where we wanted it
            if r.cats.category(fresh) != "in_progress":
                log.info("%s: #%s todo skipped: stage moved on (%s)", r.agent.name, label,
                         r.cats.category(fresh))
                return False
            statuses = r.mesh.statuses(snapshot["project_id"])
            working = next((s["id"] for s in statuses if s.get("category") == "in_progress"), None)
            if fresh.get("status_id") not in {snapshot.get("status_id"), working}:
                log.info("%s: #%s todo skipped: business stage changed", r.agent.name, label)
                return False
            todo = next((s["id"] for s in statuses if s.get("category") == "todo"), None)
            if not todo:
                return False
            version = fresh.get("version")
            if version is None or not fresh.get("status_id"):
                log.info("%s: #%s todo skipped: no version/stage to condition the move on", r.agent.name, label)
                return False                         # fail closed: never an unconditional move
            # atomic on the server: a change after the read above is a 409, not an overwrite
            r.mesh.move(tid, todo, expected_version=version, expected_status_id=fresh["status_id"])
            return True
        except MeshError as e:
            if e.status == 409:
                log.info("%s: #%s todo skipped: card changed since read (cas_conflict)", r.agent.name, label)
            else:
                log.warning("%s: route #%s: move: %s", r.agent.name, label, e)
            return False

    def heartbeat(self) -> None:
        r = self.runner
        mono = time.monotonic()
        self._call("_sweep_fences", self._ws_coord().sweep_fences)
        for a in r.store.by_state(r.agent.name, store_mod.ACTIVE):
            if a.state != "running" and not (a.wait or {}).get("interactive_prompt_intent"):
                continue               # only this protocol's pending outbox keeps its existing lease
            if a.state == "running":
                self._call("_guard", self._gate_coord().guard, a, "fence", getattr(r, "_watch_fence", self._ws_coord().watch_fence))
            if mono - r._last_beat.get(a.id, 0) < r.cfg.heartbeat_seconds:
                continue
            r._last_beat[a.id] = mono
            if not a.checkout.get("token"):
                if a.state == "running" and a.pid and a.mode != source_review.MODE:
                    self._call("_guard", self._gate_coord().guard, a, "heartbeat", self.check_closed_writer)
                continue
            self._call("_guard", self._gate_coord().guard, a, "heartbeat", getattr(r, "_beat", self.beat))

    def check_closed_writer(self, a: Attempt) -> None:
        """A lost checkout must not leave a running writer outside the heartbeat check."""
        r = self.runner
        if not self.card_closed(a):
            r._closed_seen.discard(a.id)
        elif a.id not in r._closed_seen:
            r._closed_seen.add(a.id)
        else:
            r.store.event(a.id, "kill", "task closed while the turn ran without a checkout")
            self._call("_kill", self.kill, a)

    def beat(self, a: Attempt) -> None:
        r = self.runner
        try:
            self._call("_renew_gate", self._gate_coord().renew_gate, a)
        except Exception as e:                     # never cost the checkout heartbeat
            log.warning("%s: renew gate #%s: %s", r.agent.name, a.task8, e)
        co = mesh_mod.Checkout(a.task_id, a.checkout["token"], a.checkout.get("generation"), "",
                      a.checkout.get("session_id", a.id), a.checkout.get("request_id", ""))
        try:
            expires_at = r.mesh.heartbeat(co, r.cfg.checkout_ttl_minutes)
        except MeshError as e:
            if e.status in (403, 404, 409):
                self._call("_revoke_artifact_peer", self.revoke_artifact_peer, a)
                # The agent checked the task out itself (same identity, new token) or
                # someone took it over. Either way our token is dead: stop renewing it.
                try:
                    task = r._task(a.task_id)
                except MeshError:
                    return                         # unknown: keep the token, ask again next beat
                closed = bool(task) and r.cats.category(task) in ("done", "cancelled")
                if closed and a.id not in r._closed_seen:
                    # closed once: an agent that closed its own card may still be writing;
                    # keep the token so the next beat confirms before stopping it
                    r._closed_seen.add(a.id)
                    return
                if not closed and r.cfg.checkout_fence:
                    # A card that is not closed: whoever holds it now (the agent's own checkout under
                    # the same identity, another lane, nobody) did not get it from this turn. The turn
                    # stops; nothing more is written under this attempt. A work card in review was
                    # handed over: see _lock_lost.
                    self._call("_lock_lost", self._ws_coord().lock_lost, a, self._call("_lock_loss_reason", self._ws_coord().lock_loss_reason, a, task or None), task or None)
                    return
                # closed: the lock went with the card, nothing was lost
                kind = ("checkout_released_on_close" if closed
                        else "checkout_released_by_review" if self._call("_left_to_review", self._ws_coord().left_to_review, a, task) else "checkout_lost")
                r.store.event(a.id, kind, str(e))
                self._call("_withdraw_fence", self._ws_coord().withdraw_fence, a)
                r.store.update(a, checkout={})
                if closed:
                    r.store.event(a.id, "kill", "task closed while the turn ran")
                    self._call("_kill", self.kill, a)
            else:
                raise
        else:
            # Mesh can accept the checkout heartbeat on a card it already closed while the
            # server run lease is gone (renew: writer_lease_mismatch); read the status too,
            # and stop on the second consecutive closed observation as above.
            if self._call("_card_closed", self.card_closed, a):
                self._call("_revoke_artifact_peer", self.revoke_artifact_peer, a)
                if a.id not in r._closed_seen:
                    r._closed_seen.add(a.id)
                    return
                r.store.event(a.id, "checkout_released_on_close", "heartbeat accepted on a closed card")
                self._call("_withdraw_fence", self._ws_coord().withdraw_fence, a)
                r.store.update(a, checkout={})
                r.store.event(a.id, "kill", "task closed while the turn ran")
                self._call("_kill", self.kill, a)
            else:
                r._closed_seen.discard(a.id)
                if expires_at and self._call("_needs_peer_lease_expiry", self.needs_peer_lease_expiry):
                    r.store.update(a, checkout={**a.checkout, "expires_at": expires_at})

    def card_closed(self, a: Attempt) -> bool | None:
        """True/False once Mesh answered whether the card is done/cancelled; None when it
        could not be read (unknown is not closed)."""
        r = self.runner
        try:
            task = r._task(a.task_id)
            return bool(task) and task.get("id") == a.task_id and r.cats.category(task) in ("done", "cancelled")
        except MeshError:
            return None

    def start_refused_unsent(self, a: Attempt, intent: dict) -> bool:
        """The launch of this retryable headless ``intent`` is still proven a start its CLI refused before any
        conversation (``HEADLESS_START_UNSENT``): the attempt's journal names that very launch and its log
        reads so with the intent's own harness."""
        r = self.runner
        harness = str(intent.get("harness") or "")
        if harness != r.agent.harness and harness not in r.alt_adapters:
            return False                        # no adapter of that harness reads this log any more
        try:
            if hashlib.sha256(intent["prompt"].encode("utf-8")).hexdigest() != intent.get("sha256"):
                return False
            if any(e.get("type") == "mesh_runner.prompt_ack" for e in adapters_base.read_events(Path(intent["log_path"]))):
                return False
            return self._call("_headless_verdict", self.headless_verdict, dataclasses.replace(a, harness=harness), intent)[0] == runner_env.HEADLESS_START_UNSENT
        except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
            return False

    def headless_quota_unbound(self, a: Attempt, intent: dict, result: TurnResult | None = None) -> bool:
        """The provider's account limit ended a headless turn before the harness
        bound it to a session: the native process ran (journal ``native-exec-confirmed``/``native-exited`` for
        this exact token and pending text), its stream names no session, and the CLI's own terminal failure,
        as the adapter types it, is the account's limit (not an authentication or version refusal; limit words
        in the output of the turn's commands do not count), and so is every other terminal failure the log
        names. Nothing binds the prompt to a session the Runner could resume, so it is kept for fresh account
        admission, as a pre-send quota failure is.
        ``result``: the adapter's reading of the intent's log, when the caller already has it."""
        r = self.runner
        harness = intent.get("harness")
        if intent.get("kind") != "headless" or not adapters_registry.supports_headless_quota_unbound(harness):
            return False
        try:
            if hashlib.sha256(intent["prompt"].encode("utf-8")).hexdigest() != intent.get("sha256"):
                return False
            journal = interactive.read_delivery(interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id)
            if (journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256")
                    or journal.get("phase") not in ("native-exec-confirmed", "native-exited")):
                return False
            path = Path(intent["log_path"])
            if harness != r.agent.harness and harness not in r.alt_adapters:
                return False                      # no adapter of that harness reads this log any more
            adapter = r.adapter_for(harness)
            if result is None:
                result = adapter.parse(path)
            if adapters_registry.is_neurohub(harness):
                return self._call("_neurohub_unsent", self.neurohub_unsent, adapter, adapters_base.read_events(path), result, journal) == runner_env.HEADLESS_QUOTA_UNBOUND
            # every terminal failure the log names, when the CLI can name more than one: a limit line
            # beside a different typed failure is contradictory evidence, not proof
            named = adapter.failure_sources(path)
            if any(e.get("type") == "mesh_runner.prompt_ack" for e in adapters_base.read_events(path)):
                return False
        except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
            return False
        failure = result.error_details or result.error
        return (result.finished and result.is_error and not result.session_id and not result.auth_failed
                and not result.upgrade_required and not result.verification_required
                and (result.quota_limited or bool(runner_messages.QUOTA_HINT.search(failure))) and bool(named)
                and all(runner_messages.QUOTA_HINT.search(x) for x in named))

    @staticmethod
    def start_refusal_text(path: Path, result: TurnResult, typed_first: bool = False) -> str:
        """The CLI's own words for a refused start (local only): its typed error and its stderr, or with
        ``typed_first`` the typed error alone when the adapter read one, else the stderr."""
        try:
            stderr = path.with_suffix(".stderr").read_text(errors="replace")
        except OSError:
            stderr = ""
        typed = (result.error_details or result.error).strip()
        if typed_first and typed:
            return typed
        return f"{typed}\n{stderr}".strip()

    def headless_start_refused(self, a: Attempt, journal: dict, path: Path, events: list[dict],
                                result: TurnResult) -> bool:
        """The native CLI of a headless turn exited on its own, with an error, before its stream opened a
        conversation: the gate recorded its exit (journal ``native-exited`` with a positive return code:
        not a signal, not a process still running), the stream names no session and the adapter reads
        nothing in it past the CLI's own start (``Adapter.stream_opened``), and the CLI said why. The
        prompt reached no model, so it is unsent; any harness. A limit, a login, an outage, the egress
        wrapper, a CLI the provider refuses as outdated, a provider or policy refusal or a missing
        session keeps its own reading: each has its own path, and this one would only spend the card's
        start budget on it. A source review keeps its reading too: it has its own end and never goes up
        to a lead.
        The gate writes ``native-exited`` only after it saw the CLI exit: a Runner stop signals the whole
        process group, the gate with it, and leaves the journal at ``native-exec-confirmed``."""
        r = self.runner
        code = journal.get("returncode")
        if (a.mode == source_review.MODE
                or journal.get("phase") != "native-exited" or type(code) is not int or code <= 0
                or result.session_id or r.adapter_for(a.harness).stream_opened(events)):
            return False
        text = self._call("_start_refusal_text", self.start_refusal_text, path, result)
        return bool(text) and not (
            result.auth_failed or result.verification_required or result.upgrade_required
            or result.provider_refusal or result.rate_limit_rejected or result.quota_limited
            or runner_messages.QUOTA_HINT.search(text) or runner_env.PROVIDER_OUTAGE_HINT.search(text) or runner_env.EGRESS_HINT.search(text)
            or runner_messages.POLICY_REFUSAL_HINT.search(text) or runner_messages.NO_SESSION_HINT.search(text)
            or runner_env.UNSUPPORTED_RESUME_HINT.search(text) or harness_hold.is_upgrade_required(text))

    def end_after_start_refusals(self, a: Attempt, intent: dict) -> bool:
        """A headless start refused before any conversation (``HEADLESS_START_UNSENT``) is counted per attempt
        and harness, once per launch (its prompt token: reading the same launch again counts nothing). Below
        ``max_startup_failures`` in a row: False, and the caller keeps the exact prompt unsent for the next start. At the limit the same start on the same harness would be refused the same
        way, so the attempt ends here: the intent is archived in a mark (never consumed or replayed, pending
        wake deliveries stay undelivered) and the card goes up naming the CLI's words, as a turn whose
        session never began does in ``settle``. True when the attempt ended."""
        r = self.runner
        path = Path(intent["log_path"])
        text = self._call("_start_refusal_text", self.start_refusal_text, path, r.adapter_for(a.harness).parse(path), typed_first=True)
        excerpt = runner_messages.startup_error_excerpt(text)
        if single_start.hold(r.store, r.agent.name, a.task_id, resume=True):
            # Preserve the exact unsent evidence. It requires operator resolution;
            # neither the per-host fallback nor max_startup_failures may retry it.
            if r.store.add_mark(r.agent.name, a.task_id, "single_start_refused:" + a.id,
                                   str(intent.get("token") or "")):
                r.store.event(a.id, "single_start_refused", excerpt)
            return False
        # The host's view first (``start_hold``): this refusal is one (lane, card) observation of the
        # harness. With another card refused within the window the harness is held: the card is not the
        # cause, so it keeps its unsent prompt and its executor and its own run of refusals does not count.
        fp = str(intent.get("start_fp") or self._call("_start_fingerprint", self._gate_coord().start_fingerprint, a.harness, a.task_id))
        held, added = start_hold.observe(r.store, a.harness, r.agent.name, a.task_id, fp, excerpt)
        if held:
            raw, record = start_hold.route(r.store, r.agent.name, a.harness)
            if record.get("state") == start_hold.PROBING and record.get("task") == a.task_id:
                # the probe of a lane back from its fallback was refused too: its next held launch may move it
                start_hold.set_route(r.store, r.agent.name, a.harness, raw,
                                     {**record, "state": start_hold.RETURNED, "cause": "probe_refused",
                                      "probe": False, "at": store_mod.iso()})
            mark_store = self._marks()
            if mark_store.is_set(runner_env.START_REFUSED_MARK, a.task_id):
                mark_store.clear(runner_env.START_REFUSED_MARK, a.task_id)
            r.store.event(a.id, "start_hold", json.dumps({"harness": a.harness, "since": held.get("since")}))
            log.warning("%s: #%s turn %s: the %s CLI exited before it opened a conversation; host start hold "
                        "since %s: %s", r.agent.name, a.task8, intent.get("turn"), a.harness,
                        held.get("since"), excerpt)
            self._call("_signal_start_hold", self._gate_coord().signal_start_hold, a.harness, held, added)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_hold.PAUSE_SECONDS,
                                  f"{a.harness} CLI refuses to start on this host; held")
            return False
        mark_store = self._marks()
        run = mark_store.get(runner_env.START_REFUSED_MARK, a.task_id)
        same = run.get("attempt") == a.id and run.get("harness") == a.harness
        token = str(intent.get("token") or "")
        if same and token and run.get("token") == token:
            count = int(run.get("count") or 0)          # this launch was counted already
        else:
            count = (int(run.get("count") or 0) if same else 0) + 1
            mark_store.set(
                runner_env.START_REFUSED_MARK,
                {"attempt": a.id, "harness": a.harness, "count": count, "token": token},
                a.task_id,
            )
            r.store.event(a.id, "headless_start_refused", json.dumps({"harness": a.harness, "count": count}))
            log.warning("%s: #%s turn %s: the %s CLI exited before it opened a conversation (%d in a row): %s",
                        r.agent.name, a.task8, intent.get("turn"), a.harness, count, excerpt)
        if count < r.cfg.max_startup_failures:
            # the retry waits a pause: a refusal of another card in it shows the cause is the host's
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_hold.PAUSE_SECONDS,
                                  f"{a.harness} CLI refused to start; retry after a pause")
            r._start_pause_read.add(a.id)
            mark_store.set(
                runner_env.START_PAUSE_MARK,
                {"attempt": a.id, "until": store_mod.iso(store_mod.now() + dt.timedelta(seconds=start_hold.PAUSE_SECONDS))},
                a.task_id,
            )
            return False
        try:
            task = r._task(a.task_id)
        except MeshError:
            return False                    # unread: kept unsent; the next refusal decides again
        if not r._still_ours(task, a.mode):
            return False                    # the card left: the ordinary paths end the attempt
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        record = json.dumps({"intent": intent, "reason": "headless start refused", "at": store_mod.iso()})
        if not r.store.update_with_marks(a, {"start_refused_intent:" + a.id: record, runner_env.START_REFUSED_MARK.name: ""},
                                            expect=a.state, expect_wait=a.wait, wait=wait):
            return False
        a = r.store.get(a.id)
        r.store.event(a.id, "prompt_ended_by_start_refusal", a.harness)
        # like ``prompt_unsent_reconciled``: names the launch it cancels, so a metric drops that start
        r.emit("prompt_ended_by_start_refusal", a, harness=a.harness, count=count, delivery=intent["token"],
                  launched_turn=intent.get("turn"), delivered=False)
        public_error = runner_messages.public_harness_error(text) + f" — startup: `{excerpt}`"
        self._call("_give_up", self.give_up, a, task, f"the {a.harness} CLI did not start a session in {count} launches "
                               f"(it exited before it opened a conversation): {public_error}")
        return True

    def end_before_paste_busy(self, a: Attempt, intent: dict) -> None:
        """The full idle wait expired before paste. End this attempt instead of retrying forever.

        Keep the intent until the attempt ends: a crash during hand-up repeats the decision,
        never an admission. Archive it without acknowledging its pending wake deliveries.
        """
        r = self.runner
        try:
            task = r._task(a.task_id)
        except MeshError:
            return                          # retry the hand-up, with the outbox still fenced
        archive = "busy_unsent_intent:" + a.id
        if not r.store.mark(r.agent.name, a.task_id, archive):
            r.store.mark(r.agent.name, a.task_id, archive,
                            json.dumps({"intent": intent, "reason": "idle timeout before paste", "at": store_mod.iso()}))
            r.store.event(a.id, "prompt_ended_before_paste_busy", intent["token"])
            r.emit("prompt_ended_before_paste_busy", a, delivery=intent["token"],
                      launched_turn=intent.get("turn"), delivered=False)
        if r._still_ours(task, a.mode):
            self._call("_give_up", self.give_up, a, task, f"the {a.harness} session stayed busy before paste; the prompt was not sent. "
                                  "Automatic replay stopped; inspect the native session before resuming the card")
        else:
            self._call("_finish", self.finish, a, "completed", "idle timeout before paste; card left this attempt", lock_lost=True)
        ended = r.store.get(a.id)
        if ended.state not in store_mod.ACTIVE:
            self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, ended)

    def recover_headless_prompt(self, a: Attempt, intent: dict) -> str:
        resolution, source = self._call("_headless_verdict", self.headless_verdict, a, intent)
        if resolution != "completed":
            return resolution
        with Path(intent["log_path"]).open("ab") as fh:
            fh.write(("\n" + json.dumps({"type": "mesh_runner.prompt_ack", "token": intent["token"],
                      "sha256": intent["sha256"], "recovered_from": source}) + "\n").encode())
            fh.flush()
            os.fsync(fh.fileno())
        return "completed"

    @staticmethod
    def neurohub_unsent(adapter: Adapter, events: list[dict], result: TurnResult, journal: dict,
                         *, recovery: bool = False) -> str:
        if (journal.get("phase") != "native-exited" or type(journal.get("returncode")) is not int
                or journal["returncode"] <= 0 or not result.finished or adapter.stream_opened(events)
                or any(e.get("type") == "mesh_runner.prompt_ack" for e in events)):
            return ""
        if result.provider_status == "error":
            diagnostics = [e for e in events if e.get("type") == "diagnostic" and e.get("stage") == "transport"]
            if len(diagnostics) == 1:
                refusal = diagnostics[0]
                code = refusal.get("code")
                calls = refusal.get("calls")
                if (isinstance(code, str) and code.startswith("neurohub_payment_")
                        and refusal.get("status") == "error" and refusal.get("sent") is False
                        and type(calls) is int and calls == 0):
                    receipts = refusal.get("receipts", 0)
                    if type(receipts) is int and receipts == 0:
                        if code == "neurohub_payment_review_selection" and refusal.get("http_status") == 409:
                            # This recheck can reject a card before a receipt counter is emitted.
                            return runner_env.NEUROHUB_BACKOFF_UNSENT
                        if recovery and "receipts" in refusal:
                            return "unsent"
        return {
            "auth": runner_env.NEUROHUB_AUTH_UNSENT,
            "quota": runner_env.HEADLESS_QUOTA_UNBOUND,
            "rate_limit": runner_env.NEUROHUB_BACKOFF_UNSENT,
            "unavailable": runner_env.NEUROHUB_BACKOFF_UNSENT,
            "session_missing": runner_env.NEUROHUB_SESSION_MISSING,
        }.get(result.provider_status, "")

    def headless_verdict(self, a: Attempt, intent: dict, *, require_provider_ok=False) -> tuple[str, str]:
        """What the native evidence of an ended headless turn says about its prompt, read only:
        ``("completed", <evidence>)`` when it acknowledges this exact input (``_recover_headless_prompt``
        then writes the ack), else the unresolved reason and ``""``."""
        r = self.runner
        journal = interactive.read_delivery(interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id)
        if journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256"):
            return "identity-mismatch", ""
        if journal.get("phase") in ("reserved", "received", "native-exec-error", "launch-probe-denied",
                                    "lane-policy-refused"):
            return "unsent", ""                 # native Popen has not succeeded
        if journal.get("phase") not in ("native-exec-confirmed", "native-exited"):
            return "headless-exec-unconfirmed", ""
        path = Path(intent["log_path"])
        adapter = r.adapter_for(a.harness)
        events = adapters_base.read_events(path)
        if isinstance(adapter, adapters_acp.ACPAdapter):
            return adapter.delivery_verdict(events, intent, journal)
        result = adapter.parse(path)
        if adapters_registry.is_neurohub(a.harness):
            disposition = self._call("_neurohub_unsent", self.neurohub_unsent, adapter, events, result, journal, recovery=False)
            if disposition == runner_env.NEUROHUB_SESSION_MISSING and not intent.get("resume"):
                return runner_env.HEADLESS_START_UNSENT, ""
            if disposition:
                return disposition, ""
            if result.provider_status == "delivery_unknown":
                return runner_messages.NEUROHUB_DELIVERY_UNKNOWN, ""
            if not result.finished or result.provider_status == "error":
                if self._call("_headless_start_refused", self.headless_start_refused, a, journal, path, events, result):
                    return runner_env.HEADLESS_START_UNSENT, ""
                if not result.finished:
                    return "headless-native-result-incomplete", ""
            if not intent.get("session_id") or result.session_id != intent["session_id"]:
                return "headless-native-session-mismatch", ""
            code = journal.get("returncode")
            if (journal.get("phase") != "native-exited" or type(code) is not int
                    or code < 0 or (result.provider_status == "ok") != (code == 0)):
                return "headless-native-exit-mismatch", ""
            if require_provider_ok and result.provider_status != "ok":
                return "headless-native-provider-failed", ""
            return "completed", "headless.bound-terminal"
        acceptance_mode = adapters_registry.headless_acceptance_mode(a.harness)
        accepted = (headless_acceptance.accepted(
            interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent)
            if acceptance_mode == "claude" else
            [e.get("thread_id") for e in events if e.get("type") == "thread.started"] == [result.session_id]
            and bool(result.session_id)
            and len([e for e in events if e.get("type") == "turn.started"]) == 1)
        refused_start = not accepted and self._call("_headless_start_refused", self.headless_start_refused, a, journal, path, events, result)
        if not result.finished and not accepted and not refused_start:
            return "headless-native-result-incomplete", ""
        if not result.session_id and accepted and acceptance_mode == "claude":
            result.session_id = intent["session_id"]
        if not result.session_id and self._call("_headless_quota_unbound", self.headless_quota_unbound, a, intent, result):
            return runner_env.HEADLESS_QUOTA_UNBOUND, ""
        if a.harness == "agy" and not result.session_id and result.is_error and not events:
            if runner_env.EGRESS_HINT.search(result.error_details):
                # the egress wrapper refused before the native CLI started: no stream, no conversation
                return "unsent", ""
            if result.auth_failed:
                # the CLI refused its login before it opened a conversation: the prompt reached no model
                return runner_env.AGY_AUTH_UNSENT, ""
        if refused_start:
            return runner_env.HEADLESS_START_UNSENT, ""
        if not result.session_id or (intent.get("session_id") and result.session_id != intent["session_id"]):
            return "headless-native-session-mismatch", ""
        # A unique per-turn file is owned by the registered process group. The
        # whole group is gone before this method is called. A unique, session-bound
        # native terminal result acknowledges this input, including an error result;
        # delivery is not task success. Without a terminal, an exact native input
        # acceptance receipt is required. Ambiguous terminal evidence never ACKs.
        return headless_acceptance.stream_verdict(a.harness, events, result.session_id, result.finished, accepted)

    def prompt_wait_outcome(self, a: Attempt) -> OutcomeRead | None:
        """Read a wait accepted by Mesh during this launch, with its active receipt.

        The checkout holder records the wait and gives up the lease in the same
        transaction. Use the launch clock since the comment cursor can predate
        an earlier turn on the same task.
        """
        started = selection_mod.parse_time(self._call("_turn_wall_start", self.turn_wall_start, a))
        if started is None or self._call("_lock_loss_stop", self._ws_coord().lock_loss_stop, a) is not None:
            return None
        typed = self._call("_typed_outcome", self.typed_outcome, a, started, prompt_wait=True)
        if typed is None or typed is runner_env.TYPED_UNREADABLE:
            return None
        outcome, at = typed
        return runner_env.OutcomeRead(outcome, at, "typed")

    def consume_prompt_intent(self, a: Attempt, intent: dict, *, native_ack: bool = True) -> bool:
        r = self.runner
        if native_ack and intent.get("kind") == "headless" and adapters_registry.is_neurohub(a.harness):
            try:
                if self._call("_headless_verdict", self.headless_verdict, a, intent, require_provider_ok=True)[0] == "completed":
                    spend_attribution.confirm_settle(r.cfg.state_dir / "spend-attribution.sqlite", intent["token"],
                                                     r.agent.name, r.agent_id, a.task_id)
            except (OSError, sqlite3.Error, ValueError) as exc:
                log.warning("%s: #%s spend settlement unavailable: %s", r.agent.name, a.task8, type(exc).__name__)
                code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
                if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    # The next settle pass can use the same durable token, even after restart.
                    return False
        wait = dict(a.wait)
        marks = {}
        for key in ("ci_delivery", "ci_action_delivery", "queue_delivery"):
            delivery = wait.pop(key, None)
            if delivery:
                marks[delivery["key"]] = delivery["value"]
                marks.update(delivery.get("terminal_marks", {}))
                if key == "queue_delivery":
                    marks[queue_wait.FLOOR_KEY] = delivery["floor"]
        if self._marks().is_set(runner_env.START_REFUSED_MARK, a.task_id):
            marks[runner_env.START_REFUSED_MARK.name] = ""       # a delivered prompt ends a run of refused starts
        harness, fp = str(intent.get("harness") or a.harness), str(intent.get("start_fp") or "")
        if native_ack and fp and start_hold.succeeded(r.store, harness, fp):
            # the probe (or a launch of the same configuration) got a conversation: the host's start
            # hold of that configuration lifts for every lane
            r.store.event(a.id, "start_hold_lifted", harness)
            r.emit("start_hold_lifted", a, harness=harness)
            log.warning("%s: #%s the %s CLI started a conversation again; host start hold lifted",
                        r.agent.name, a.task8, harness)
        wait.pop("interactive_prompt_intent")
        wait.pop("unsent_scope_recovery", None)
        changed = r.life.to_running(a, marks=marks, expect=a.state, expect_wait=a.wait,
                                    wait=wait, wake_text="", note="", source_read_at=intent["source_read_at"])
        if changed and intent.get("resolution"):
            op_resolve.clear_instruction(r.cfg.state_dir, a.id, delivery_recovery.TAKEN_THEN_FAILED)
        return changed

    def ensure_unknown_instruction(self, a: Attempt) -> bool:
        cfg = self.runner.cfg
        return op_resolve.ensure_instruction(cfg.state_dir, a.id, cfg.mesh_url, a.task_id,
                                             delivery_recovery.TAKEN_THEN_FAILED)

    def reconcile_interactive_prompt(self, a: Attempt, *, settle_mesh_wait: bool = False) -> bool:
        """Reconcile the durable prompt outbox from native or Mesh evidence.

        Ambiguous delivery holds the wake in UNKNOWN. On the settle path, an
        exited interactive turn with no bound session can also end on its own
        accepted Mesh wait.
        """
        r = self.runner
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict):
            return True                     # attempts predating this protocol are unchanged
        if intent.get("retryable") and a.state == "unknown":
            self._call("_recover_restored_unsent_scope", self.recover_restored_unsent_scope, a)
            return False                    # all other changed scopes retain the ordinary fence
        # A live turn still uses the existing timeout/progress watchdog; its
        # outbox stays pending until the driver's durable end-of-turn ack.
        if a.pid and not self._call("_turn_over", self.turn_over, a):
            return False
        def exact_ack():
            return any(e.get("type") == "mesh_runner.prompt_ack"
                       and e.get("token") == intent.get("token")
                       and e.get("sha256") == intent.get("sha256")
                       for e in adapters_base.read_events(Path(intent["log_path"])))
        ack = exact_ack()
        resolution = "ack-identity-mismatch"
        if not ack:
            try:
                if intent.get("kind") == "headless":
                    resolution = self._call("_recover_headless_prompt", self.recover_headless_prompt, a, intent)
                else:
                    resolution = delivery_recovery.recover(
                        interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent, r.agent.name, r._tmux,
                        r.store.other_sessions(a.id))
            except (OSError, ValueError, KeyError, TypeError):
                resolution = "native-evidence-unreadable"
            if (adapters_registry.is_neurohub(intent.get("harness")) and intent.get("resolution") == runner_messages.NEUROHUB_DELIVERY_UNKNOWN
                    and resolution != "completed"):
                # Losing the original log or journal cannot establish that the paid request was unsent.
                resolution = runner_messages.NEUROHUB_DELIVERY_UNKNOWN
            if resolution == runner_env.HEADLESS_START_UNSENT:
                if self._call("_end_after_start_refusals", self.end_after_start_refusals, a, intent):
                    return False
                resolution = "unsent"           # below the limit: the exact prompt is kept for the next start
            if resolution == "busy-unsent":
                self._call("_end_before_paste_busy", self.end_before_paste_busy, a, intent)
                return False
            if resolution in ("unsent", "quota-unsent", runner_env.HEADLESS_QUOTA_UNBOUND, runner_env.AGY_AUTH_UNSENT,
                              runner_env.NEUROHUB_AUTH_UNSENT, runner_env.NEUROHUB_BACKOFF_UNSENT, runner_env.NEUROHUB_SESSION_MISSING):
                backoff = None
                if resolution == runner_env.NEUROHUB_BACKOFF_UNSENT:
                    result = r.adapter_for(a.harness).parse(Path(intent["log_path"]))
                    delay = max(start_gate_mod.GATE_HOLD_SECONDS, result.retry_after_seconds or 0)
                    backoff = time.time() + delay
                    resolution = "unsent"
                if resolution == runner_env.NEUROHUB_SESSION_MISSING:
                    resolution = "unsent"
                if resolution in (runner_env.AGY_AUTH_UNSENT, runner_env.NEUROHUB_AUTH_UNSENT):
                    # the login of that launch is held; the next admission meets the hold and runs the
                    # ordinary auth path (operator signal, on_auth route). Not an auth-only turn: the
                    # unsent path below already restores the prior turn count, so the budget is untouched.
                    self._call("_record_authentication_failure", self._gate_coord().record_authentication_failure, a, auth_only=False)
                    resolution = "unsent"
                if resolution != "unsent":
                    # Use the same quota policy as a failed accepted turn, but do
                    # not consume this undelivered prompt or its pending marks.
                    # The operator reads the failed log before prior is restored.
                    self._marks().set(runner_env.QUOTA_ADMISSION_REQUIRED_MARK, a.id, a.task_id)
                    self._call("_release_gate", self._gate_coord().release_gate, a, "pre-send-quota")
                    self._call("_route_limit", self._gate_coord().route_limit, a, None, lambda: self._call("_limit_text", self._gate_coord().limit_text, intent.get("log_path")))
                else:
                    # The turn is over and its writer gone, so the capacity its gate
                    # consumed goes back like at any other turn end. Kept, it outlived the turn:
                    # dead slots filled the lane's identity cap and every later admit was refused.
                    self._call("_release_gate", self._gate_coord().release_gate, a, "pre-send-unsent")
                # The durable phase precedes every native paste, not an inference
                # from an empty log. The former driver is gone (or never registered).
                # A headless quota end ran the native process, but bound no session
                # the next turn could resume: the same exact prompt is kept.
                unbound = resolution == runner_env.HEADLESS_QUOTA_UNBOUND
                prior = intent["prior"]
                retry = {**intent, "retryable": True}
                if backoff is not None:
                    retry["neurohub_retry_after"] = backoff
                wait = {**a.wait, "interactive_prompt_intent": retry}
                if r.life.to_ready(a, marks={}, expect=a.state, expect_wait=a.wait,
                         wait=wait, pid=0, stamp="", leader_done_at="",
                         note=("the provider limit ended the native turn before it bound a session" if unbound
                               else "native send never began")
                              + ("; single-start fence requires operator recovery"
                                 if single_start.hold(r.store, r.agent.name, a.task_id, resume=True)
                                 else "; exact pending prompt will use normal admission"), **prior):
                    kind = "prompt_quota_unbound_reconciled" if unbound else "prompt_unsent_reconciled"
                    r.store.event(a.id, kind, intent["token"])
                    # not a start: names the launch it cancels (its ``start``/``resume`` carries the same
                    # ``delivery``); ``turn`` here is the restored count, ``launched_turn`` the launch's own
                    r.emit(kind, a, delivery=intent["token"], launched_turn=intent.get("turn"), delivered=False)
                return False
            if resolution == "completed":
                proof = ("headless.bound-terminal" if intent.get("kind") == "headless" else
                         "codex.session-turn-notify-rollout" if intent.get("harness") == "codex" else
                         "claude.session-prompt-id-stop")
                r.store.event(a.id, "prompt_native_result_recovered", proof)
                r.emit("prompt_native_result_recovered", a)
                ack = exact_ack()
        if a.turns == intent.get("turn") and a.log_path == intent.get("log_path"):
            if ack:
                return self._call("_consume_prompt_intent", self.consume_prompt_intent, a, intent)
            if settle_mesh_wait and resolution == "session-unbound" and a.pid and intent.get("kind") == "interactive":
                read = self._call("_prompt_wait_outcome", self.prompt_wait_outcome, a)
                if read is not None:
                    self._call("settle", self.settle, a, read)
                    return False
        if not ack and resolution == runner_messages.NEUROHUB_DELIVERY_UNKNOWN:
            try:
                task = r._task(a.task_id)
                category = r.cats.category(task) if task else ""
            except (MeshError, OSError):
                category = ""
            receipt = self.review_handoff_receipt(a, intent) if category == "review" else ""
            if category in ("done", "cancelled") or receipt:
                self.end_neurohub_delivery(a, intent, resolution, receipt)
                return False
        if not ack and (self._call("_end_after_own_lock_stop", self.end_after_own_lock_stop, a, intent, resolution)
                        or self._call("_end_after_own_cut", self.end_after_own_cut, a, intent, resolution)):
            return False
        if a.state != "unknown" or intent.get("resolution") != resolution:
            wait = {**a.wait, "interactive_prompt_intent": {**intent, "resolution": resolution}}
            validate = None
            if resolution == delivery_recovery.TAKEN_THEN_FAILED:
                validate = lambda: self.ensure_unknown_instruction(a)
            if r.life.to_unknown(a, marks={}, expect=a.state, expect_wait=a.wait, wait=wait,
                                 validate=validate,
                                 note="HOLD: mandatory delivery pending: " + resolution
                                      + "; native evidence or operator resolution required"):
                r.store.event(a.id, "prompt_delivery_unknown", resolution)
                if adapters_registry.is_neurohub(a.harness) and a.log_path == intent.get("log_path"):
                    partial = r.adapter_for(a.harness).parse(Path(a.log_path))
                    if partial.usage or partial.cost_usd is not None:
                        self._call("_report_spend", self.report_spend, a, partial)
                stderr_path = Path(intent["log_path"]).with_suffix(".stderr")
                try:
                    stderr = stderr_path.read_text(errors="replace")[-2000:]
                except OSError:
                    stderr = ""
                # Diagnose a refused/crashed harness without turning its prose into
                # delivery evidence or authorizing another writer.
                diagnostic = ("; " + runner_messages.public_harness_error(stderr)) if stderr.strip() else ""
                taken = (resolution == delivery_recovery.TAKEN_THEN_FAILED or delivery_recovery.journal_accepted(
                    interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent))
                r._comment(a.task_id, runner_messages.unknown_comment(resolution, diagnostic, taken),
                              key=f"unknown|{a.id}|{a.turns}")
                r.emit("prompt_delivery_unknown", a, pending=True, reason=resolution,
                          action="native-evidence-reconciliation")
                self._call("_unknown_alert", self.unknown_alert, a, intent, resolution, taken)
                log.warning("%s #%s turn %s: mandatory delivery pending: %s; native evidence or owner resolution required",
                            r.agent.name, a.task8, intent.get("turn"), resolution)
        return False

    def review_handoff_receipt(self, a: Attempt, intent: dict) -> str:
        """Only the author's accepted finish_task ends its writer lease on a card in review."""
        if (a.mode != "work" or not adapters_registry.is_neurohub(a.harness)
                or intent.get("kind") != "headless" or intent.get("turn") != a.turns
                or intent.get("log_path") != a.log_path or not self.runner.agent_id
                or self._call("_lock_loss_stop", self._ws_coord().lock_loss_stop, a) is not None):
            return ""
        started = selection_mod.parse_time(self._call("_turn_wall_start", self.turn_wall_start, a))
        if started is None:
            return ""
        row = self.latest_turn_row(a, started, exact_launch=True)
        if row is None or row is runner_env.TYPED_UNREADABLE or row.get("kind") != "review":
            return ""
        return row["id"].strip() if isinstance(row["id"], str) else ""

    def end_neurohub_delivery(self, a: Attempt, intent: dict, resolution: str, receipt: str) -> None:
        """Archive the uncertain delivery and the cleanup obligation together before releasing resources."""
        r = self.runner
        result = r.adapter_for(a.harness).parse(Path(intent["log_path"]))
        if result.usage or result.cost_usd is not None:
            self._call("_report_spend", self.report_spend, a, result)
        wait = {key: value for key, value in a.wait.items() if key != "interactive_prompt_intent"}
        record = {"intent": intent, "observed": resolution, "at": store_mod.iso()}
        if receipt:
            archive = "review_handoff_intent:"
            record["receipt"] = receipt
            wait["review_handoff_receipt"] = receipt
        else:
            archive = "closed_card_intent:"
            wait["closed_neurohub_cleanup"] = True
        if not r.store.update_with_marks(a, {archive + a.id: json.dumps(record)}, expect=a.state,
                                         expect_wait=a.wait, wait=wait):
            return
        a = r.store.get(a.id)
        r.store.event(a.id, "prompt_ended_on_review_handoff" if receipt else "prompt_ended_on_closed_card", resolution)
        self.finish_neurohub_cleanup(a)

    def finish_neurohub_cleanup(self, a: Attempt) -> None:
        r = self.runner
        note = "card closed during uncertain NeuroHub delivery"
        if a.wait.get("review_handoff_receipt"):
            r.store.finish_outcome(a, "review")
            r.effects.clear_working_state(a.task_id)
            note = "review handoff confirmed during uncertain NeuroHub delivery"
        self._call("_finish", self.finish, a, "completed", note, lock_lost=True)

    def end_after_own_lock_stop(self, a: Attempt, intent: dict, resolution: str) -> bool:
        """Settle a turn the Runner stopped on checkout loss and keep unresolved delivery fenced.

        For Claude an exact accepted journal establishes delivery before the stop. Without that proof the
        outbox survives settlement and blocks a fresh attempt. No card write is made after loss of authority.
        """
        r = self.runner
        if intent.get("turn") != a.turns:
            return False
        lost = self._call("_lock_loss_stop", self._ws_coord().lock_loss_stop, a)
        if lost is None:
            return False
        wait = dict(a.wait)
        claude_held = (delivery_resolution.claude_pending_outbox(a, intent)
                       and not delivery_recovery.journal_accepted(
                           interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent))
        if claude_held:
            wait["interactive_prompt_intent"] = {**intent, "resolution": resolution}
        elif not delivery_resolution.needs_codex_resolution(a, intent):
            wait.pop("interactive_prompt_intent")
        record = json.dumps({"intent": intent, "reason": "checkout lost: " + lost, "observed": resolution,
                             "at": store_mod.iso()})
        if not r.store.update_with_marks(a, {"lock_lost_intent:" + a.id: record}, expect=a.state,
                                            expect_wait=a.wait, wait=wait):
            return False
        a = r.store.get(a.id)
        r.store.event(a.id, "prompt_ended_by_lock_loss", resolution)
        r.emit("prompt_ended_by_lock_loss", a, reason=lost, observed=resolution)
        log.info("%s: #%s turn %s stopped for a lost lock (%s): its prompt is archived, not replayed",
                 r.agent.name, a.task8, intent.get("turn"), lost)
        note = f"checkout lost: {lost}"
        if claude_held:
            note += f"; HOLD: mandatory delivery pending: {resolution}"
            self._call("_unknown_alert", self.unknown_alert, a, intent, resolution)
        self._call("_finish", self.finish, a, "failed", note, lock_lost=True)
        return True

    def own_cut(self, a: Attempt) -> str | None:
        """The ``kill`` with which the Runner itself cut the current turn at its limits (``turn exceeded N min``,
        ``turn watchdog: …``), if it did. Keyed by the turn: only a kill recorded after this turn's ``launch``."""
        r = self.runner
        cut = None
        for _, kind, detail in reversed(r.store.events(a.id)):
            if kind == "kill" and cut is None and (detail or "").startswith(self._const("OWN_CUTS")):
                cut = detail
            elif kind == "launch":
                try:
                    row = json.loads(detail)
                except ValueError:
                    return None
                return cut if isinstance(row, dict) and row.get("turn") == a.turns else None
        return None

    def end_after_own_cut(self, a: Attempt, intent: dict, resolution: str) -> bool:
        """The Runner itself cut this turn at its limits (``_own_cut``) after the driver's journal recorded that the
        session took THIS prompt (``accepted``), and the turn's process group is gone: the end of the turn is known,
        whatever native recovery can still read. (The cut window looks idle, so any start on the host may close it
        to make room, and ``interactive.forget`` drops its hook events: ``cursor-mismatch``.) The attempt ends as the
        quiet rule ends an ``unknown`` one, without the hold and the operator alert: the intent is archived in a mark,
        never consumed or replayed, the window closes, the card starts in a new attempt. A journal short of
        ``accepted`` is left to the ``unknown`` path: there the delivery itself is unproven. False when the Runner
        did not cut this turn, the session did not take this prompt, or the attempt moved."""
        r = self.runner
        if intent.get("turn") != a.turns:
            return False
        cut = self._call("_own_cut", self.own_cut, a)
        if cut is None or not delivery_recovery.journal_accepted(
                interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent):
            return False
        wait = dict(a.wait)
        codex_held = delivery_resolution.needs_codex_resolution(a, intent)
        if not codex_held:
            wait.pop("interactive_prompt_intent")
        record = json.dumps({"intent": intent, "reason": cut, "observed": resolution, "at": store_mod.iso()})
        if not r.store.update_with_marks(a, {"own_cut_intent:" + a.id: record}, expect=a.state,
                                            expect_wait=a.wait, wait=wait):
            return False
        a = r.store.get(a.id)
        self._call("_close_window", self.close_window, a)
        r.store.event(a.id, "prompt_ended_by_own_cut", resolution)
        r.emit("prompt_ended_by_own_cut", a, reason=cut, observed=resolution)
        message = ("[runner] The Codex turn ended without a confirmed result. A new launch waits for "
                   "native evidence or operator resolution." if codex_held else runner_messages.own_cut_comment(cut))
        r._comment(a.task_id, message, key=f"own-cut|{a.id}|{a.turns}")
        log.info("%s: #%s turn %s cut by the Runner (%s) after the session took its prompt: archived, not replayed",
                 r.agent.name, a.task8, intent.get("turn"), cut)
        self._call("_finish", self.finish, a, "completed", f"{cut}; the session had taken the prompt; not sent again")
        return True

    def recover_restored_unsent_scope(self, a: Attempt) -> bool:
        r = self.runner
        directory = interactive.agent_dir(r.cfg.state_dir, r.agent.name)
        if (a.agent != r.agent.name or not delivery_recovery.unknown_restored_unsent(
                r.store.db, directory, a.id, r.agent.name, r._tmux)):
            return False
        task = r._task(a.task_id)
        if not r._still_ours(task, a.mode) or not self._call("_release_legacy_gate", self.release_legacy_gate, a):
            return False
        intent = a.wait["interactive_prompt_intent"]
        wait = dict(a.wait)
        wait.pop("interactive_prompt_intent")
        journal = interactive.read_delivery(directory, a.id)
        if not delivery_recovery.legacy_journal_unsent(journal, intent):
            return False
        wait["unsent_scope_recovery"] = {"intent": intent, "journal": journal,
                                        "workspaces": list(a.workspaces)}
        # Archive and retire atomically. Neither the old journal nor any delivery
        # receipt is changed; only the new real native ACK may consume the wake.
        archive = "unsent_scope_archive:" + a.id + ":" + intent["token"]
        def still_owned():
            current = r.store.get(a.id)
            return (current is not None and current.workspaces == a.workspaces
                    and delivery_recovery.legacy_writer_stopped(
                        directory, a.id, intent, r.agent.name, r._tmux))
        return r.life.to_ready(a, marks={archive: json.dumps(intent),
            archive + ":journal": json.dumps(journal)}, expect="unknown",
            expect_wait=a.wait, validate=still_owned, wait=wait,
            note="unsent request retained after verified checkpoint path restore; fresh admission required")

    def restored_unsent_ready(self, a: Attempt) -> bool:
        r = self.runner
        saved = a.wait.get("unsent_scope_recovery") if a else None
        if (not isinstance(saved, dict) or a.pid or a.state != "ready" or a.session_id
                or "interactive_prompt_intent" in a.wait):
            return False
        intent = saved.get("intent")
        if not isinstance(intent, dict) or saved.get("workspaces") != list(a.workspaces):
            return False
        archive = r.store.mark(r.agent.name, a.task_id,
                                 "unsent_scope_archive:" + a.id + ":" + str(intent.get("token")))
        journal_mark = r.store.mark(r.agent.name, a.task_id,
            "unsent_scope_archive:" + a.id + ":" + str(intent.get("token")) + ":journal")
        directory = interactive.agent_dir(r.cfg.state_dir, r.agent.name)
        try:
            return (archive is not None and json.loads(archive[0]) == intent
                    and journal_mark is not None and json.loads(journal_mark[0]) == saved.get("journal")
                    and delivery_recovery.legacy_journal_unsent(saved.get("journal"), intent)
                    and delivery_recovery.recovery_journal_safe(directory, a.id, saved["journal"])
                    and delivery_recovery.restored_scope_inventory(
                        r.store.db, a.id, r.agent.name, intent, list(a.workspaces))
                    and delivery_recovery.legacy_processes_stopped(
                        directory, a.id, intent, r.agent.name, r._tmux))
        except (ValueError, TypeError, KeyError):
            return False

    def delivery_recheck_request(self, request: dict) -> str:
        r = self.runner
        if "archive" in request:
            from .terminal_delivery_archive import apply

            a = r.store.get(request["attempt"])
            if not a or a.agent != r.agent.name or a.agent != request["agent"] or a.task_id != request["task"]:
                return "rejected_owner"
            return apply(r, a, request)
        if request['expires'] <= int(time.time()):
            return "rejected_expired"
        a = r.store.get(request['attempt'])
        if not a or a.agent != r.agent.name or a.task_id != request['task']:
            return "rejected_owner"
        try:
            expected = delivery_requests.identity(a)
            if any(request[k] != v for k, v in expected.items()):
                return "rejected_identity"
            if delivery_requests.evidence(r.cfg.state_dir, a) != request['evidence_sha256']:
                return "rejected_evidence_changed"
        except (OSError, ValueError, KeyError, TypeError):
            return "unresolved:native-evidence-unreadable"
        if a.pid and not self._call("_turn_over", self.turn_over, a):
            return "unresolved:whole-process-group-live"
        # Request has no outcome authority: use the same native validator/CAS as
        # normal recovery, including durable pre-send phase and exact terminal ACK.
        self._call("_reconcile_interactive_prompt", self.reconcile_interactive_prompt, a)
        current = r.store.get(a.id)
        intent = current.wait.get("interactive_prompt_intent")
        if not intent:
            if current.wait.get("unsent_scope_recovery"):
                return "resolved:durable-unsent-normal-admission"
            if r.store.mark(r.agent.name, a.task_id, "lock_lost_intent:" + a.id):
                return "resolved:own-lock-loss-stop"
            if r.store.mark(r.agent.name, a.task_id, "own_cut_intent:" + a.id):
                return "resolved:own-turn-cut"
            return "resolved:exact-native-terminal-ack"
        if intent.get("token") != request["token"]:
            return "unresolved:owner-state-changed"
        if intent.get("retryable") and current.state == "ready":
            return "resolved:durable-unsent-normal-admission"
        return "unresolved:" + intent.get("resolution", "native-proof-incomplete")

    def retire_proven_unsent_intent(self, a: Attempt) -> bool:
        """Drop the delivery intent of an attempt that can no longer deliver it, but only on proof: no live
        process group, and the durable journal proves the native send never began for this exact token
        (`delivery_recovery.proven_unsent`). A terminal state alone is not proof; anything unproven keeps the
        intent and with it the drain guard. Compare-and-set on the row, so a concurrent change wins."""
        r = self.runner
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict) or intent.get("kind") != "interactive":
            return False
        if a.pid and adapters_base.group_alive(a.pid, a.stamp):
            return False
        try:
            proven = delivery_recovery.proven_unsent(
                interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent,
                r.store.other_sessions(a.id))
        except (OSError, ValueError, KeyError, TypeError):
            return False
        if not proven:
            return False
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        marks = {}
        if a.state not in store_mod.OPEN and a.turns == intent.get("turn") and a.log_path == intent.get("log_path"):
            marks["terminal_unsent_turn:" + a.id] = str(a.turns)
        if r.store.update_with_marks(a, marks, expect=a.state, expect_wait=a.wait, wait=wait):
            r.store.event(a.id, "prompt_intent_retired", intent.get("token", ""))
            r.emit("prompt_intent_retired", a, reason="proven-unsent")
            return True
        return False

    def retire_proven_delivered_intent(self, a: Attempt) -> bool:
        """Drop the delivery intent of an ENDED attempt whose prompt was provably delivered and finished.

        An attempt closed by a path that did not know the outbox (a Runner without the intent protocol running
        over this store, e.g. during a restart) keeps a consumed intent forever and blocks every drain. Proof is
        the same as the ordinary consumer's: the driver's exact `prompt_ack` (token + sha256) in the intent's own
        log, for the same turn and log, plus the durable journal for this token at phase `accepted`, and no live
        process group. The state is not changed and nothing is re-sent; pending wake deliveries become their
        marks exactly as on the ordinary ack, so the delivered wake is not delivered again. Anything short of
        that (no ack, a mismatch, an unreadable journal or log) keeps the intent and the guard. Compare-and-set
        on the row, so a concurrent change wins."""
        r = self.runner
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if (a.state not in runner_env.FINISHED_ATTEMPT or not isinstance(intent, dict)
                or intent.get("kind") != "interactive"):
            return False
        if a.pid and adapters_base.group_alive(a.pid, a.stamp):
            return False
        if a.turns != intent.get("turn") or a.log_path != intent.get("log_path"):
            return False
        try:
            journal = interactive.read_delivery(interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id)
            if (journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256")
                    or journal.get("phase") != "accepted"):
                return False
            if not any(e.get("type") == "mesh_runner.prompt_ack" and e.get("token") == intent.get("token")
                       and e.get("sha256") == intent.get("sha256") for e in adapters_base.read_events(Path(intent["log_path"]))):
                return False
        except (OSError, ValueError, KeyError, TypeError):
            return False
        wait = dict(a.wait)
        marks = {}
        for key in ("ci_delivery", "ci_action_delivery", "queue_delivery"):
            delivery = wait.pop(key, None)
            if delivery:
                marks[delivery["key"]] = delivery["value"]
                marks.update(delivery.get("terminal_marks", {}))
                if key == "queue_delivery":
                    marks[queue_wait.FLOOR_KEY] = delivery["floor"]
        wait.pop("interactive_prompt_intent")
        wait.pop("unsent_scope_recovery", None)
        if r.store.update_with_marks(a, marks, expect=a.state, expect_wait=a.wait, wait=wait):
            r.store.event(a.id, "prompt_intent_retired", intent.get("token", ""))
            r.emit("prompt_intent_retired", a, reason="proven-delivered")
            return True
        return False

    def retire_terminal_intent(self, a: Attempt) -> bool:
        r = self.runner
        return delivery_resolution.retire_terminal_intent(r, a)

    def operator_resolution(self, a: Attempt) -> None:
        r = self.runner
        delivery_resolution.operator_resolution(r, a)

    def end_unknown(self, a: Attempt, reason: str, event: str, note: str) -> bool:
        r = self.runner
        return delivery_resolution.end_unknown(r, a, reason, event, note)

    def turn_gone(self, a: Attempt) -> bool:
        return not a.pid or not adapters_base.group_alive(a.pid, a.stamp)

    def unknown_alert(self, a: Attempt, intent: dict, resolution: str, taken: bool = False) -> None:
        """One operator signal per attempt and prompt whose delivery needs resolution.
        The structured ``operator_alert`` event is used by the host's events bridge. ``taken``:
        the driver's journal shows the session took this prompt."""
        r = self.runner
        key = "unknown:" + a.id + ":" + str(intent.get("token") or "")
        if not self._marks().add(OPERATOR_ALERT_MARK, store_mod.now(), key):
            return
        what = ("the session took the prompt, worked and then failed"
                if resolution == delivery_recovery.TAKEN_THEN_FAILED else
                "the session took the prompt; the end of its turn could not be read" if taken else
                "the session did not confirm it took the prompt")
        if resolution == runner_messages.NEUROHUB_DELIVERY_UNKNOWN:
            text = (f"{r.agent.name} #{a.task8}: the request may have reached NeuroHub ({resolution}). "
                    f"The card needs delivery evidence or operator resolution at resolve.d/{a.id}.")
        else:
            text = (f"{r.agent.name} #{a.task8}: {what} ({resolution}); "
                    f"the card waits for native evidence or an operator decision at resolve.d/{a.id}.")
        log.warning("operator alert [%s]: %s", key, text)
        r.emit("operator_alert", a, alert=key, since=store_mod.iso(), text=text[:500], reason=resolution)

    def quiet_resolution(self, a: Attempt) -> None:
        """Retire a proven-unsent prompt held by a scope change after restored-scope recovery has had time
        to run. The timer gives that recovery a chance. Delivery proof comes from the earlier reconciliation."""
        r = self.runner
        a = r.store.get(a.id) or a
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if a.state != "unknown" or not isinstance(intent, dict) or intent.get("retryable") is not True:
            return
        key = "unknown_quiet:" + a.id
        if a.pid and not self._call("_turn_over", self.turn_over, a):
            r.store.mark(r.agent.name, a.task_id, key, "")       # alive: the quiet clock starts again
            return
        try:
            seen = delivery_requests.evidence(r.cfg.state_dir, a)
        except (OSError, ValueError, KeyError, TypeError):
            # a read that fails (a file changing under it, a corrupt or unreadable file) is no proof of quiet: the clock starts again
            r.store.mark(r.agent.name, a.task_id, key, "")
            return
        mark = r.store.mark(r.agent.name, a.task_id, key)
        try:
            last = json.loads(mark[0]) if mark and mark[0] else {}
        except ValueError:
            last = {}
        if not isinstance(last, dict) or last.get("evidence") != seen or not isinstance(last.get("since"), (int, float)):
            r.store.mark(r.agent.name, a.task_id, key, json.dumps({"evidence": seen, "since": time.time()}))
            return
        quiet = time.time() - float(last["since"])
        if quiet < runner_messages.UNKNOWN_QUIET_MINUTES * 60:
            return
        reason = (f"runner: the turn process is gone and its evidence did not change for {int(quiet // 60)} min "
                  "(unsent prompt, scope changed)")
        if not self._call("_end_unknown", self.end_unknown, a, reason, "quiet_resolution", reason):
            return
        r.store.mark(r.agent.name, a.task_id, key, "")
        r._comment(a.task_id, runner_messages.unsent_scope_comment(int(quiet // 60)),
                      key=f"quiet|{a.id}|{a.turns}")
        log.info("%s: #%s unknown attempt ended after %d quiet min (unsent, scope changed), no replay; "
                 "the card returns to the queue", r.agent.name, a.task8, quiet // 60)

    def settle_terminal_intents(self) -> None:
        """Retire proven-unsent or proven-delivered intents left on ended attempts, at most once a minute."""
        r = self.runner
        if time.monotonic() < getattr(r, "_terminal_intent_next", 0):
            return
        r._terminal_intent_next = time.monotonic() + 60
        for a in r.store.terminal_with_intent(r.agent.name):
            self._call("_guard", self._gate_coord().guard, a, "retire-intent", getattr(r, "_retire_terminal_intent", self.retire_terminal_intent))

    def settle_finished(self) -> None:
        r = self.runner
        self._call("settle_terminal_intents", self.settle_terminal_intents)
        self._call("_release_ended", self.release_ended, fresh=True)        # every ended turn's reservation first: one settle may take minutes
        for a in r.store.by_state(r.agent.name, store_mod.ACTIVE):
            self._call("_release_ended", self.release_ended)              # and of a turn that ended while an earlier one settled
            current = r.store.get(a.id)
            if current is not None and current.state in store_mod.ACTIVE:
                self._call("_settle_attempt", self.settle_attempt, current)
        r._settle_armed = True

    def settle_attempt(self, a: Attempt) -> None:
        """Settle one active attempt if its turn is over (the body of ``settle_finished``)."""
        r = self.runner
        if self._call("_settle_rendezvous", self.settle_rendezvous, a):
            return
        if a.wait.get("closed_neurohub_cleanup") or a.wait.get("review_handoff_receipt"):
            self._call("_guard", self._gate_coord().guard, a, "closed-neurohub", self.finish_neurohub_cleanup)
            return
        if a.state == "unknown" and delivery_resolution.operator_cleanup_pending(a):
            self._call("_guard", self._gate_coord().guard, a, "operator-resolution", getattr(r, "_operator_resolution", self.operator_resolution))
            return
        if (a.wait or {}).get("interactive_prompt_intent"):
            if a.state == "unknown" and op_resolve.read(r.cfg.state_dir, a.id) is not None:
                self._call("_guard", self._gate_coord().guard, a, "operator-resolution", getattr(r, "_operator_resolution", self.operator_resolution))
                return
            if (a.state == "unknown" and
                    a.wait["interactive_prompt_intent"].get("resolution") == delivery_recovery.TAKEN_THEN_FAILED):
                self._call("_guard", self._gate_coord().guard, a, "resolution-instruction", self.ensure_unknown_instruction)
            self._call("_guard", self._gate_coord().guard, a, "prompt-delivery", lambda x:
                self._call("_reconcile_interactive_prompt", self.reconcile_interactive_prompt, x, settle_mesh_wait=True) and self._call("_turn_over", self.turn_over, x) and self._call("settle", self.settle, x))
            current = r.store.get(a.id)
            if current is not None and current.state == "unknown":
                self._call("_guard", self._gate_coord().guard, current, "quiet-resolution", getattr(r, "_quiet_resolution", self.quiet_resolution))
            return
        if not a.pid:
            created = selection_mod.parse_time(a.created_at)
            if created and store_mod.now() - created > dt.timedelta(minutes=5):
                # crashed between reservation and spawn in an earlier run: nothing ran
                self._call("_guard", self._gate_coord().guard, a, "abort", lambda x: self._call("_finish", self.finish, x, "aborted", "no process was started"))
            return
        self._call("_guard", self._gate_coord().guard, a, "settle", lambda x: self._call("_turn_over", self.turn_over, x) and self._call("settle", self.settle, x))

    def turn_ended(self, a: Attempt) -> bool:
        """The running turn's whole process group is gone. Our own child is reaped first
        (``Popen.poll`` keeps its exit status), so its leader is not left a zombie; a leader still
        running costs one non-blocking ``waitpid`` and nothing else."""
        r = self.runner
        if a.state != "running" or not a.pid:
            return False
        proc = r.procs.get(a.id)
        if proc is not None and proc.poll() is None:
            return False
        return not adapters_base.group_alive(a.pid, a.stamp)

    def settles_on_its_ack(self, a: Attempt) -> bool:
        """A turn that is over goes to ``settle()`` (whose first act is the gate release): no prompt
        intent, the driver's exact acknowledgement of this turn's prompt, or (headless) native
        evidence that ``_reconcile_interactive_prompt`` turns into that acknowledgement. Anything
        else may keep the card's authority, and its writer slot, in UNKNOWN: the release waits for
        the settle step to decide."""
        r = self.runner
        if getattr(r, "store", None) is not None and rendezvous_requests.active(r.store, a):
            return False
        gate = (self._call("_gate_of", self._gate_coord().gate_of, a) if (getattr(r, "store", None) is not None
                                     or "_gate_of" in getattr(r, "__dict__", {}))
                else {}) or {}
        if self._call("_is_prechange_gate", self._gate_coord().is_prechange_gate, gate):
            return False
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict):
            return True
        if intent.get("retryable") or a.turns != intent.get("turn") or a.log_path != intent.get("log_path"):
            return False
        try:
            if self._call("_prompt_acked", self.prompt_acked, intent):
                return True
            return intent.get("kind") == "headless" and self._call("_headless_verdict", self.headless_verdict, a, intent)[0] == "completed"
        except (OSError, ValueError, KeyError, TypeError):
            return False

    def prompt_acked(self, intent: dict) -> bool:
        return any(e.get("type") == "mesh_runner.prompt_ack"
                   and e.get("token") == intent.get("token")
                   and e.get("sha256") == intent.get("sha256")
                   for e in adapters_base.read_events(Path(intent["log_path"])))

    def release_ended(self, fresh: bool = False) -> list[str]:
        """Give back the gate reservation of every running turn that has ended, before any of them is
        settled. Settling one turn can take minutes (its outcome, the checkpoint of its worktrees),
        and the reservation of a turn that ended meanwhile was held all that time: another lane's
        start was refused for a capacity slot nobody used. ``settle()`` then skips the release it
        would begin with (``_gate_returned``, keyed by the turn). An ended turn whose release the
        settle step must decide is read once, not at every unit of a loop (``_held_ended``, read
        again when ``fresh``: at each settle pass). The ids of the ended turns."""
        r = self.runner
        ended, running = [], r.store.by_state(r.agent.name, ("running",))
        turns = {(a.id, a.turns) for a in running}
        r._gate_returned &= turns                                   # ended otherwise: forget
        r._held_ended = set() if fresh else r._held_ended & turns
        for a in running:
            if not self._call("_turn_ended", self.turn_ended, a):
                continue
            ended.append(a.id)
            turn = (a.id, a.turns)
            if turn in r._gate_returned or turn in r._held_ended:
                continue
            if self._call("_settles_on_its_ack", self.settles_on_its_ack, a):
                self._call("_guard", self._gate_coord().guard, a, "turn-end-release", getattr(r, "_return_gate", self.return_gate))
            else:
                r._held_ended.add(turn)
        return ended

    def return_gate(self, a: Attempt) -> None:
        r = self.runner
        self._call("_release_gate", self._gate_coord().release_gate, a, "turn-end")
        r._gate_returned.add((a.id, a.turns))

    def release_ended_pass(self, fresh: bool) -> None:
        """Between the steps of a tick and between the units of its long loops: a turn that ended
        since the tick's settle step gives its reservation back now (``_release_ended``), not at
        the start of the next tick; a lane's tick took up to 25 minutes. The turn itself is settled
        by the next tick's settle step, as before: its card is never resumed or restarted in the
        tick its turn ended in (a turn the watchdog or the turn limit cut off included), and the
        steps and loops that follow see the attempt as it was. ``fresh``: between steps, where an
        ended turn whose release the settle step must decide is read again. Nothing before this
        tick's own settle step (``_settle_armed``): the refresh and the release retries come first."""
        r = self.runner
        if not r._settle_armed or r._release_pass or r._settling or r._ship_pass:
            return
        r._release_pass = True
        try:
            self._call("_release_ended", self.release_ended, fresh=fresh)
        finally:
            r._release_pass = False

    def between_repos(self) -> None:
        """Between the repositories one start leases or restores (``WorkspacePool.between``). The
        passes between the units of the start loop wait for the whole unit, and one start of a lane
        with twelve repositories took up to 14 minutes: a turn that ended meanwhile kept its
        reservation all that time. Only the release pass: a merge wait is not declared inside a start."""
        self._call("_release_ended_pass", self.release_ended_pass, fresh=False)
        self._call("_chat_between", self.chat_between)

    def between(self, step: bool = False) -> None:
        """Between the steps of a tick (``step``) and between the units of its long loops."""
        self._call("_release_ended_pass", self.release_ended_pass, fresh=step)
        self._call("_ship_due_pass", self._merge_coord().ship_due_pass)
        self._call("_chat_between", self.chat_between)

    def chat_between(self) -> None:
        """The standing chat's once-a-minute check, also inside a long tick: checked only as the
        tick's last step, a session that died in a 12-repository start or a 35-minute tick stayed
        down until the tick ended. ``keep_chat`` keeps its own pace (``CHAT_CHECK_SECONDS``); a
        failure here is the chat's, never the step's or the start's."""
        r = self.runner
        if r.chat is None or r._chat_checking:
            return
        r._chat_checking = True
        try:
            r.keep_chat()
        except Exception as e:                  # noqa: BLE001 - a side check must not abort a start
            r._chat_error = f"chat session check failed: {type(e).__name__}: {str(e)[:160]}"
            log.warning("%s: %s", r.agent.name, r._chat_error)
        finally:
            r._chat_checking = False

    def runtime_rendezvous_request(self, request: dict) -> str:
        r = self.runner
        try:
            rendezvous_requests.validate(request, r.agent.name)
        except (ValueError, KeyError, TypeError):
            return "rejected_schema"
        if r._lane_write_policy is not None:
            return "rejected_lane_write_boundary"
        a = r.store.get(request['attempt'])
        if a is None or a.agent != r.agent.name or a.task_id != request['task']:
            return "rejected_identity"
        if r._maintenance_held(a):
            return "rejected_maintenance_hold"
        task = r._task(a.task_id)
        if not r._still_ours(task, a.mode):
            return "rejected_ownership"
        if r.agent.policy.human_gate and task.get('human_gate'):
            return "rejected_human_gate"
        return rendezvous_requests.activate(r.store, r.agent.name, request, r.life)

    def rendezvous_context(self, a: Attempt) -> str:
        # Correlation only. The independent host observer proves the executable,
        # profile, effective guard and credential scope against its own pins.
        r = self.runner
        return rendezvous.digest(dict(harness=a.harness, profile=str(r.agent.profile_dir),
            codex_profile=r.agent.codex_profile, workspaces=a.workspaces,
            start=self._call("_start_fingerprint", self._gate_coord().start_fingerprint, a.harness, a.task_id)))

    def rendezvous_fresh(self, a: Attempt, record: dict) -> bool:
        r = self.runner
        current = r.store.get(a.id)
        return bool(current and rendezvous_requests.fresh(
            r.store, current, record, self._call("_rendezvous_context", self.rendezvous_context, current)))

    def rendezvous_prompt(self, record: dict) -> tuple[dict, str]:
        r = self.runner
        return rendezvous_requests.prompt(r.cfg.state_dir, record)

    def settle_rendezvous(self, a: Attempt, *, cancelled=False) -> bool:
        r = self.runner
        record = rendezvous_requests.active(r.store, a)
        if not record or not record.get("metadata_only"):
            return False
        proc = r.procs.get(a.id)
        fresh = record['phase'] == 'claimed' and self._call("_rendezvous_fresh", self.rendezvous_fresh, a, record)
        if proc is not None and proc.poll() is None:
            if cancelled or not fresh:
                cancel = getattr(proc, 'rendezvous_cancel', None)
                if cancel is not None:
                    cancel()  # close the keepalive; supervisor terminates only its bound child
            return True
        if adapters_base.group_alive(a.pid, a.stamp):
            return True  # restart recovery never kills an unobserved process
        self._call("_close_window", self.close_window, a)
        self._call("_release_gate", self._gate_coord().release_gate, a, "metadata-end")
        r.procs.pop(a.id, None)
        rendezvous_requests.complete(r.store, a, "closed" if fresh else "invalidated", r.life)
        return True

    def maintain_rendezvous(self) -> None:
        r = self.runner
        for a in r.store.by_state(r.agent.name, store_mod.ACTIVE + ("ready",)):
            record = rendezvous_requests.active(r.store, a)
            if record and record.get("metadata_only"):
                if record['phase'] == 'claimed':
                    self._call("_settle_rendezvous", self.settle_rendezvous, a)
                elif rendezvous_requests.eligible(a, record['request'], r.agent.name):
                    self._call("_settle_rendezvous", self.settle_rendezvous, a, cancelled=True)

    def resume_ready(self, room: int, *, fast: bool | None = None) -> int:
        r = self.runner
        if r.paused() or time.monotonic() < r._starts_paused_until or self._call("_outage_paused", self._gate_coord().outage_paused):
            return room                       # a limit error: do not burn resumes either
        if r.host_hold() or not r.ramp.open():
            return room
        ready = r.store.by_state(r.agent.name, ("ready",))
        if fast is not None:
            ready = [a for a in ready if (a.work_class == "fast") == fast]
        weight = {a.task_id: r._ramp_weight(a.task_id, resuming=True) for a in ready}
        ready.sort(key=lambda a: -weight[a.task_id])     # a wait root resumes first; stable otherwise
        limits = work_slots.Limits.for_lane(r)
        if fast is None and work_slots.prioritize_fast(r):
            ready.sort(key=lambda a: a.work_class != "fast")
        for a in ready:
            if room <= 0:
                break
            if r.paused() or not r.ramp.open():    # a pause that arrived meanwhile, or the ramp spaces starts
                break
            if not limits.allows(room, a.work_class):
                continue
            self._call("_between", self.between)
            self._call("_recheck_checkpoint_quarantine", self._ws_coord().recheck_checkpoint_quarantine, a)
            if time.monotonic() < max(r._quarantine.get((a.id, "resume"), 0), self._call("_resume_hold_until", self._gate_coord().resume_hold_until, a)):
                continue
            if self._call("_branch_blocked", self._ws_coord().branch_blocked, a) or r._maintenance_held(a):
                continue
            if not r.ramp.ready(a.task_id, weight[a.task_id]):
                continue                      # the ramp keeps the next slot for a heavier wait root
            before = r.store.active_count(r.agent.name)
            self._call("_guard", self._gate_coord().guard, a, "resume", getattr(r, "_resume_one", self.resume_one))
            if r.store.active_count(r.agent.name) > before:
                room -= 1
                limits.started(a.work_class)
        return room

    def legacy_handoff_ready(self, a: Attempt, route: str) -> bool:
        r = self.runner
        intent = ((a.wait or {}).get("interactive_prompt_intent") or {}) if a else {}
        return (a is not None and not a.pid and a.state == "ready" and route == "codex"
                and (route == r.agent.harness or route in r.alt_adapters)
                and intent.get("workspaces") == list(a.workspaces)
                and (a.harness == "claude" and a.session_id == intent.get("session_id")
                     or a.harness == route and not a.session_id)
                and delivery_recovery.proven_legacy_unsent(
                    interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent)
                and delivery_recovery.legacy_writer_stopped(
                    interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id, intent,
                    r.agent.name, r._tmux))

    def release_legacy_gate(self, a: Attempt) -> bool:
        # The old native writer is proven absent first. Keep an uncertain release
        # durable: a timeout must not erase the only pointer to its reservation.
        mark_store = self._marks()
        before = mark_store.get_raw(runner_env.GATE_MARK, a.task_id)
        if before is None:
            return True
        gate = self._call("_gate_of", self._gate_coord().gate_of, a)
        if not isinstance(gate, dict) or not gate:
            return False
        if not self._call("_turn_end", self._gate_coord().turn_end, a.task_id, a.mode, a, gate, "legacy-unsent-handoff", require_confirmation=True):
            return False
        if mark_store.get_raw(runner_env.GATE_MARK, a.task_id) != before:
            return False
        mark_store.clear(runner_env.GATE_MARK, a.task_id)
        return True

    def resume_one(self, a: Attempt) -> None:
        r = self.runner
        record = rendezvous_requests.active(r.store, a)
        metadata = bool(record and record.get("metadata_only"))
        if metadata and (r._lane_write_policy is not None or record['phase'] != 'armed'
                         or rendezvous_requests.eligible(a, record['request'], r.agent.name)):
            self._call("_settle_rendezvous", self.settle_rendezvous, a, cancelled=True)
            return
        try:
            self._call("_resume_one_ordinary", self.resume_one_ordinary, a, metadata=metadata)
        finally:
            if metadata:
                current = r.store.get(a.id)
                if current is not None and not current.pid and a.id not in r.procs:
                    self._call("_release_gate", self._gate_coord().release_gate, current, "metadata-not-started")
                    rendezvous_requests.complete(r.store, current, "not_started", r.life)

    def resume_one_ordinary(self, a: Attempt, *, metadata=False) -> None:
        runner = self.runner
        if unsent_owner_pause.held(runner, a):
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, "exact unsent owner prompt is operator-paused")
            return
        if a.mode == source_review.MODE:
            # A source unit is one bounded execution. A crash/ambiguous launch
            # must be inspected, never resumed as a delivery owner's task turn.
            unit = source_review.unit_for(runner, a.task_id, a)
            if unit:
                runner.store.mark(runner.agent.name, a.task_id, source_review.mark_key(unit), "interrupted")
            self._call("_finish", self.finish, a, "failed", "interrupted source review; requires explicit revalidation")
            return
        if runner._maintenance_held(a):
            return
        # One answer admits ONE resume: the decision id is claimed the first time a gate
        # check of this resume needs it, and both checks below share that single answer.
        gate_admitted: list[str] = []

        def gate_held(t: dict | None) -> bool:
            if not (t and t.get("human_gate") and (runner.agent.policy.human_gate or runner.agent.gate_owner_admission)):
                return False
            if not gate_admitted:
                gate_admitted.append(self._call("_gate_decision_for", self._gate_coord().gate_decision_for, t, consume=True, attempt_id=a.id))
            return not gate_admitted[0]
        task = runner._task(a.task_id)
        merge_sha = checkout_scope.merge_wake(runner, a)
        merge = self._merge_coord()
        post_merge = merge.post_merge_receipt(a)
        if post_merge and merge.author_in_review(a, task):
            task = merge.restore_author_work(a, task, post_merge)
            if task is None:
                return
        if not runner._still_ours(task, a.mode):
            self._call("_note_ownership_loss", self._ws_coord().note_ownership_loss, a, task)
            self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a)
            self._call("_finish", self.finish, runner.store.get(a.id) or a, "completed", "task left the agent before resuming")
            return
        if self._call("_awaits_reviewer", self._review_coord().awaits_reviewer, task, a.mode):
            runner._review_assignment_waits[a.task_id] = task
            self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a)
            self._call("_finish", self.finish, runner.store.get(a.id) or a, "aborted", effects_mod.REVIEW_ASSIGNMENT_REASON)
            return
        if label := self._call("_park_label", self._gate_coord().park_label, task):
            # the start path holds a parked card; a ready attempt (NEXT, reprompt, wake) must not bypass it
            self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a)
            self._call("_park", self._gate_coord().park, runner.store.get(a.id) or a, task, label, "resume")
            return
        if self._call("_late_outcome", self.late_outcome, a, task):
            return                               # the late command settled the turn: no correction on a dead lease
        if ((runner.cfg.runtime_identity is not None or lane_admission.agy_resume_binding(runner.store, a))
                and runtime_identity.resume_held(runner.store, a)):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, runtime_identity.RESUME_NOTE, ('ready',))
            return
        if reason := single_start.hold(runner.store, runner.agent.name, a.task_id, resume=True):
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, reason)
            return
        if not a.wait.get("quota_wait_rejected") and self._call("_schedule_hold_reason", self._gate_coord().schedule_hold_reason, a, task):
            # someone's future start_after: a ready attempt (NEXT, reprompt, wake) must not bypass it. The
            # gate owner's answer still has its one turn (the shared ``gate_held`` claim), as at the start;
            # the quota-rejected resume keeps its own policy check below.
            owner = bool(task.get("human_gate") and (runner.agent.policy.human_gate
                         or runner.agent.gate_owner_admission)) and gate_held(task) is False
            if held := self._call("_schedule_hold_reason", self._gate_coord().schedule_hold_reason, a, task, owner_turn=owner):
                self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a)
                self._call("_schedule_hold", self._gate_coord().schedule_hold, runner.store.get(a.id) or a, task, held, "resume")
                return
        if a.wait.get("quota_wait_rejected"):
            # Removing our obsolete quota date grants no exemption from a
            # person's schedule, human gate, labels or other ordinary policy.
            plain = dict(task)
            if (task.get("checked_out_by") == runner.agent_id
                    and task.get("checkout_session_id") == a.id and a.checkout.get("token")):
                plain["checked_out_by"] = None
            if gate_held(plain) is False and plain.get("human_gate") and gate_admitted:
                plain["_gate_decision"] = gate_admitted[0]   # the answer's one turn, shared below
            reason = selection_mod.static_skip_reason(plain, runner.agent.policy, store_mod.now())
            if reason:
                self._call("_release_gate", self._gate_coord().release_gate, a, "quota-wait-policy-held")
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
                self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, reason)
                self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, reason)
                return
        scope = self._marks().get_raw(runner_env.WORKSPACE_SCOPE_MARK, a.task_id)
        prior_scope = workspace_scope.recorded_scope(scope[0] if scope else None, a.id)
        was_metadata = prior_scope == "metadata-only"
        if prior_scope and gate_held(task):
            self._call("_release_gate", self._gate_coord().release_gate, a, "human-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "waiting for a human decision")
            return
        if disk_reason := runner.pool.disk_hold():
            # Existing leases do not grant permission to start below the floor.
            # Only finish already verified releases; never capture an unjournaled
            # repository here. Verification retains its separate scratch budget.
            try:
                journal = runner.pool._checkpoint_rows(a.id)
                verified = {r["repo"] for r in journal if r["phase"] in ("verified", "releasing")}
                leased = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                          if r["attempt"] == a.id and r["state"] == "leased"}
                if verified and leased <= verified:
                    if adapters_base.group_alive(a.pid, a.stamp):
                        raise WorkspaceError("checkpoint: writer group still alive")
                    self._call("_suspend_workspaces", self._ws_coord().suspend_workspaces, a, "resume")
            finally:
                self._call("_disk_hold_attempt", self._gate_coord().disk_hold_attempt, a, reason=disk_reason)
            return
        if a.wait and runner.effects.pending_cleanup(a.wait):
            wait = dict(a.wait)                  # an earlier wake could not undo its side effects
            if wait.get("server_observed") is True:
                try:
                    final = self._call("_settle_wait_resolve", self._wake_coord().settle_wait_resolve, a, str(wait.get("mesh_wait_id") or ""))
                except Exception as e:                   # noqa: BLE001 - unknown is never taken for final
                    final = False
                    log.warning("%s: #%s Mesh wait resolve before edge cleanup failed, edge kept: %r",
                                runner.agent.name, a.task8, e)
                if not final:
                    # The wait ends before its edge goes (``_end_on_wake``): until its resolve is final
                    # the edge stays and the resume waits for the next tick. Bounded: every send counts
                    # as a try, whatever it returns or raises, and the resolve is final after
                    # ``WAIT_RESOLVE_TRIES`` of them.
                    log.info("%s: #%s resume waits for the resolve of Mesh wait %s before removing its edge",
                             runner.agent.name, a.task8, str(wait.get("mesh_wait_id"))[:8])
                    return
            runner.effects.on_end(a, wait, "resuming", close_request=False)
            runner.store.update(a, wait=wait)
        if a.mode == "review" and (unstartable := self._call("_unstartable_hold", self._review_coord().unstartable_hold, task, runner._comments(a.task_id))):
            self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, unstartable)
            return                               # the gate keeps refusing this review: noticed, not retried
        if reason := self._call("_assignment_scope_reason", self._gate_coord().assignment_scope_reason, task, a.mode, publish=True):
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, reason)
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, reason)
            return                               # preserve this attempt's leases and session
        if not workspace_scope.metadata_only(task, a.mode) and self._call("_repo_preflight_refused", self._ws_coord().repo_preflight_refused,
                a, task, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, resume=True):
            return                               # before any Mesh checkout or model turn
        had_human_hold = a.id in runner._resume_gate_hold
        held = self._call("_resume_human_hold", self._gate_coord().resume_human_hold, a, task)
        if not held and (task.get("human_gate") or had_human_hold):
            held = self._call("_resume_gate_first", self._gate_coord().resume_gate_first, a, task)
        if held:
            # the start gate's standing refusal for a person's decision: no env build (secrets, tool config) and no
            # gate run until the card changes, not one of each every GATE_HOLD_SECONDS
            self._call("_release_gate", self._gate_coord().release_gate, a, "human-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, held)
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, held)
            return
        writer = self._call("_local_writer", self._gate_coord().local_writer, a.task_id)
        if writer:
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, writer)
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, writer, episode="writer")
            return
        retry = (a.wait or {}).get("interactive_prompt_intent") or {}
        scope_recovery = (a.wait or {}).get("unsent_scope_recovery") if not retry else None
        if scope_recovery and not self._call("_restored_unsent_ready", self.restored_unsent_ready, a):
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "restored workspace scope pending")
            return
        try:
            env = self._call("_fresh_env", self._gate_coord().fresh_env, a.task_id, reason="resume")
        except TaskEnvHeld as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), ("ready",))
            return
        if task_env_hold.route_changed(runner.store, a, runner._routed_harness, env):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, a.note, ("ready",))
            return
        account = neurohub.account_ref(runner._routed_harness, env)
        checked_profile = f"{account}/api" if account else ""
        if not self._call("_launch_ready", self._gate_coord().launch_ready, a, env, ("ready",)):
            return
        if (a.wait.get("kind") == "shared_result" and runner.cfg.shared_result_waits is True
                and runner.cfg.shared_result_native_readback is True):
            # Only the ordinary durable journal can prove that native input did
            # not begin. Retiring it grants no bytes: prepare/readback still run
            # afresh below. An ambiguous send retains the intent and is held.
            self._call("_retire_proven_unsent_intent", self.retire_proven_unsent_intent, a)
        retry = (a.wait or {}).get("interactive_prompt_intent") or {}
        legacy_candidate = (retry.get("harness") == "claude" and runner._routed_harness == "codex"
                            and retry.get("retryable") and not self._call("_quota_admission_required", self._gate_coord().quota_admission_required, a))
        if legacy_candidate and (not self._call("_legacy_handoff_ready", self.legacy_handoff_ready, a, runner._routed_harness)
                                 or not self._call("_release_legacy_gate", self.release_legacy_gate, a)):
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                  "legacy unsent writer or reservation is not proven stopped")
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, "legacy unsent writer or reservation is not proven stopped")
            return
        shared_permit = None
        if not metadata and a.wait.get("kind") == "shared_result":
            shared_permit = shared_result_resume.prepare(runner, a)
            if shared_permit is None:
                return
        for feed in (1, 2):
            reason, gate = self._call("_gate", self._gate_coord().gate, "reserve", a.task_id, a.mode, a, require_capacity=bool(legacy_candidate or scope_recovery))
            if not reason:
                if held := self._call("_matching_pool_hold", self._gate_coord().matching_pool_hold, a.task_id, gate, env_checked=True):
                    reason = held["reason"]
                    runner._gate_task_only = False
                    runner._gate_pool_held = held["pool"]
                    self._gate_coord().end_reservation(a, gate, "held")
                    break
                if not a.checkout.get("token") and not self._call("_acquire", self._ws_coord().acquire, a):
                    self._call("_turn_end", self._gate_coord().turn_end, a.task_id, a.mode, a, gate, "not-started")
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "checkout refused")
                    return
                a = runner.store.get(a.id) or a
                reason, gate = self._call("_gate", self._gate_coord().gate, "admit", a.task_id, a.mode, a, gate, require_capacity=bool(legacy_candidate or scope_recovery))
            if not reason:
                break
            released = self._gate_coord().end_reservation(a, gate, "held")
            if not (released and feed == 1 and runner_env.overflow_requested(gate)):
                break
            if a.checkout.get("token"):            # the next feed checks the card out again
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
            a = runner.store.get(a.id) or a
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, reason)
            self._call("_lift_overflow_hold", self._gate_coord().lift_overflow_hold, a.task_id)
            log.info("%s: #%s slot table full on its profile; overflow fed now", runner.agent.name, a.task8)
        if reason:
            if a.checkout.get("token"):            # nobody heartbeats a held checkout
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_note_resume_human_hold", self._gate_coord().note_resume_human_hold, a, task, reason, gate)
            until, _ = self._call("_shared_gate_hold", self._gate_coord().shared_gate_hold, start_gate_mod.GATE_HOLD_SECONDS, a.task_id)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, until, reason)
            if runner_messages._is_capacity_hold_reason(reason):
                runner._capacity_resume.add(a.id)
            else:
                runner._capacity_resume.discard(a.id)
            self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, reason)
            if a.mode == "review":
                self._call("_review_gate_refused", self._review_coord().review_gate_refused, task, reason)      # counted like a refused feed: one notice, then left alone
            return
        if a.mode == "review":
            self._marks().clear(runner_env.REVIEW_GATE_HOLD_MARK, a.task_id)
        self._call("_clear_hold_log", self._gate_coord().clear_hold_log, a.task8, "resume")
        runner._resume_hold_reason.pop(a.id, None)
        runner._resume_gate_hold.pop(a.id, None)
        self._call("_remember_gate", self._gate_coord().remember_gate, a, gate)
        # Reserve may have switched the lane's route since the pre-gate environment read (a quota
        # restore, an allowed account): the launch follows the active record at the moment of the
        # start, never the one read before the gate.
        try:
            env = self._call("_fresh_env", self._gate_coord().fresh_env, a.task_id, reason="resume")
        except TaskEnvHeld as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), ("ready",), profile=checked_profile)
            return
        except (RuntimeError, OSError, subprocess.SubprocessError):
            self._call("_release_gate", self._gate_coord().release_gate, a, "quota-route-environment-unavailable")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "quota route environment unavailable")
            raise
        if (task_env_hold.route_changed(runner.store, a, runner._routed_harness, env)
                or self._call("_neurohub_route_changed", self._gate_coord().neurohub_route_changed, a, env)):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, runner_env.NEUROHUB_ROUTE_CHANGED, ("ready",), profile=checked_profile)
            return
        if mismatch := self._call("_prechange_env_mismatch", self._gate_coord().prechange_env_mismatch,
                self._call("_gate_of", self._gate_coord().gate_of, a), env, runner._routed_harness, task_id=a.task_id, mode=a.mode):
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, f"prechange route drifted: {mismatch}", ("ready",))
            return
        try:
            fresh_task = runner._task(a.task_id)
            text_only = self._call("_neurohub_text_scope", self._gate_coord().neurohub_text_scope, a, fresh_task, env)
        except (TaskEnvHeld, MeshError) as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), ("ready",), profile=checked_profile)
            return
        if text_only:
            self._marks().set(runner_env.WORKSPACE_SCOPE_MARK, {"attempt": a.id, "scope": "neurohub-text"}, a.task_id)
        restored = []
        fresh_paths: list[str] = []
        admission_recorded = False
        prior_workspaces = list(a.workspaces)
        try:
            released = waiting_worktrees.released(runner, a)
            blocked = self._call("_auth_blocked", self._gate_coord().auth_blocked, a, env)
            if blocked:
                self._call("_authentication_failed", self._gate_coord().authentication_failed, a, blocked, current_route=True)
                return
            if prior_scope or merge_sha is not None or post_merge:
                fresh_task = task = runner._task(a.task_id)  # the checkout may have changed the request scope
                if post_merge and merge.author_in_review(a, task):
                    # The webhook arrived during admission. Retry the ready attempt from the start.
                    self._call("_release_gate", self._gate_coord().release_gate, a, "post-merge-webhook")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    return
                if not runner._still_ours(task, a.mode):
                    self._call("_note_ownership_loss", self._ws_coord().note_ownership_loss, a, task)
                    self._call("_finish", self.finish, a, "completed", "task left the agent before resuming")
                    return
                if gate_held(task):
                    self._call("_release_gate", self._gate_coord().release_gate, a, "human-held")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    self._call("_suspend_held_ready", self._ws_coord().suspend_held_ready, a)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "waiting for a human decision")
                    return
            if a.turns - runner.store.auth_turns(a.id) >= runner.cfg.max_turns:
                # An auth failure after real work can exhaust the existing cap.
                # Clearing auth restores admission, never another product budget.
                if a.mode == "work":
                    self._call("_turn_cap", self._gate_coord().turn_cap, a, task)
                else:
                    self._call("_give_up", self.give_up, a, task, f"stopped after {a.turns} turns on this task")
                return
            ordinary = not (metadata or retry.get("retryable") or scope_recovery or text_only
                            or workspace_scope.metadata_only(fresh_task, a.mode))
            merge_scoped = ordinary and merge_sha is not None
            targets = None
            saved_bob = bob_checkout_scope.saved_pin(runner, a)
            if ordinary or saved_bob:
                scope = (checkout_scope.read_merge(runner, a, merge_sha) if merge_scoped
                         else checkout_scope.read(runner, fresh_task, a.mode, fresh=True, expected=saved_bob))
                if saved_bob and scope.pin != saved_bob:
                    self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                          "Bob checkout scope changed before resume")
                    return
            if ordinary:
                if self._call("_repo_preflight_refused", self._ws_coord().repo_preflight_refused, a, fresh_task, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                                resume=True, links=scope.links):
                    self._call("_release_gate", self._gate_coord().release_gate, a, "repository-preflight-held")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    return
                targets = scope.targets(runner, runner.lane_repos)
                if merge_scoped and targets is None:
                    raise checkout_scope.MergeScopeRefused("post-merge checkout: exact repository pool unavailable")
                if scope.pin and not saved_bob:
                    bob_checkout_scope.record(runner, a, scope.pin)
                from .revoked_lease_capture import separate_for_resume
                separate_for_resume(runner, a)
            journal = runner.pool._checkpoint_rows(a.id)
            carried_from, carried = (self._call("_turn_cap_carry", self._ws_coord().turn_cap_carry, a.task_id, a.id)
                                     if ordinary and not merge_scoped and journal and not a.turns
                                     else (frozenset(), {}))
            if targets is not None:
                targets |= set(carried)
            attempt_repos = self._call("_attempt_repos", self._ws_coord().attempt_repos, a)
            needed_on_wake = set(released) & {repo.name for repo in attempt_repos} if ordinary else set()
            if targets is not None:
                if merge_scoped:
                    needed_on_wake &= targets
                else:
                    targets |= needed_on_wake
            if merge_scoped:
                checkout_scope.validate_merge_inventory(runner, a, attempt_repos, journal, runner.pool.rows())
            normal_rows = runner.pool.rows() if not journal else []
            normal_leased_rows = [r for r in normal_rows
                                  if r["attempt"] == a.id and r["state"] == "leased"]
            normal_leased_paths = {r["path"] for r in normal_leased_rows}
            normal_held_paths = {r["path"] for r in normal_rows
                                 if r["attempt"] == a.id and r["state"] == "held"}
            normal_leased_repos = {r["pool"].split("/", 1)[1] for r in normal_leased_rows}
            normal_held_repos = {r["pool"].split("/", 1)[1] for r in normal_rows if r["path"] in normal_held_paths}
            normal_configured_repos = {r.name for r in attempt_repos}
            local = normal_configured_repos - {r.name for r in runner.lane_repos}
            preserved = normal_leased_repos if merge_scoped else normal_leased_repos | normal_held_repos | local
            plan = repo_admission.workspace_plan(attempt_repos, targets, preserved)
            if ordinary and (reason := neurohub_work_mod.workspace_limit_reason(
                    runner._routed_harness, env, len(plan))):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, reason, ("ready",))
                return
            if targets is not None or needed_on_wake:
                # Slots already verified for this attempt stay in its plan even when links change.
                owned = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                         if r["attempt"] == a.id and r["state"] == "leased"}
                snapshots = {r["repo"] for r in journal}
                if any(runner.pool.full(name) and (name in snapshots
                       or not runner.pool.inheritable(carried.get(name), carried_from))
                       for name in (targets or needed_on_wake) - owned):
                    self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "no free worktree")
                    return
            planned_repos = {r.name for r in plan}
            needs_normal_admission = (
                not a.workspaces
                or bool(normal_held_paths.intersection(a.workspaces))
                or (bool(normal_held_paths) and (
                    set(a.workspaces) != normal_leased_paths
                    or normal_leased_repos != planned_repos
                    or len(normal_leased_rows) != len(planned_repos)
                ))
            )
            if metadata and (needs_normal_admission
                    or journal and any(r["phase"] != "active" for r in journal)
                    or journal and ({r["repo"] for r in journal} != normal_configured_repos
                                    or len(journal) != len(normal_configured_repos))
                    or normal_leased_repos != normal_configured_repos and not journal):
                self._call("_release_gate", self._gate_coord().release_gate, a, "metadata-workspaces-changed")
                return
            pins = local_canon.handback_pins(runner, a)
            if pins and all(r["phase"] == "active" for r in journal):
                raise InventoryError("checkpoint: local canonical handback journal missing or already active")
            if journal and any(r["phase"] != "active" for r in journal):
                # Finish an interrupted release even below the disk floor: verified
                # checkpoints make returning source slots safe and may free space.
                # restore() checks the floor before fresh leases or replay writes.
                journal_repos = {r["repo"] for r in journal}
                leased_repos = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                                if r["attempt"] == a.id and r["state"] == "leased"}
                if (any(r["phase"] in ("verified", "releasing") for r in journal)
                        or leased_repos - journal_repos):
                    if adapters_base.group_alive(a.pid, a.stamp):
                        raise WorkspaceError("checkpoint: writer group still alive")
                    self._call("_suspend_workspaces", self._ws_coord().suspend_workspaces, a, "resume")
                journal = runner.pool._checkpoint_rows(a.id)
                # The restore inventory is the journal's, fixed when the attempt was admitted; a
                # repository the lane gained since is attached after the restore by
                # resume_repositories. Anything ambiguous (extra/unknown repo, snapshot disagreeing
                # with the journal, a lease outside the journal) stays fail-closed.
                expected_repos = {r["repo"] for r in journal}
                if (len(expected_repos) != len(journal) or not expected_repos
                        or expected_repos - normal_configured_repos
                        or sorted(a.workspaces) != sorted(r["source"] for r in journal)):
                    raise InventoryError("checkpoint: incomplete repository inventory; leases retained")
                held_now = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                            if r["attempt"] == a.id and r["state"] == "leased"}
                if any(runner.pool.full(name) for name in expected_repos - held_now):
                    # restore() would lease fresh slots and fail on a full pool: three failures
                    # quarantine the resume. Hold it like a start does, without an error.
                    self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
                    self._call("_release_checkout", self._ws_coord().release_checkout, a)
                    self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "no free worktree")
                    self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, "no free worktree", episode="resume workspace")
                    return
                try:
                    paths, restored = runner.pool.restore(a.id, expected_repos=expected_repos, pins=pins)
                except RestoreRefused as e:
                    self._call("_restore_refused", self._ws_coord().restore_refused, a, e)
                    raise
                self._call("_restore_succeeded", self._ws_coord().restore_succeeded, a)
                # Native sessions cannot promise cwd migration. Only a proven same-path restore
                # of this attempt's own session keeps it (the spawn still checks that the
                # harness knows the session), or a moved one whose launch refuses the old paths
                # (path guard); anything else starts fresh with the old context carried into
                # the prompt, and the reason is recorded.
                keep, reason = self._call("_restore_session_verdict", self._ws_coord().restore_session_verdict, a, paths, restored)
                if (a.session_id and not keep and (runner.cfg.runtime_identity is not None
                        or lane_admission.agy_resume_binding(runner.store, a))):
                    self._call("_hold_task_env", self._gate_coord().hold_task_env, a, "runtime-identity: checkpoint session requires owner reconciliation",
                                        ("ready",))
                    return
                runner.store.event(a.id, "restore_session", json.dumps(
                    {"task": a.task_id, "lane": runner.agent.name, "attempt": a.id, "turn": a.turns + 1,
                     "intent": "resume" if keep else "start", "reason": reason,
                     "workspaces": len(paths)}))
                moved_marks: dict[str, str] = {}
                if reason == "workspace_restore_moved":
                    moved_marks, count = self._call("_moved_marks", self._ws_coord().moved_marks, a, paths)
                    runner.store.event(a.id, "workspace_moved", json.dumps({"count": count}))
                moved_marks.update(local_canon.restored_marks(runner, a, paths))
                # the guard's map and the kept session land together: never a kept session without it
                if not runner.pool.activate_restore(a, paths, moved_marks, expect="ready",
                                                  session_id=a.session_id if keep else "", pid=0, stamp=""):
                    raise InventoryError("checkpoint: attempt changed before restore completed")
            elif not journal and needs_normal_admission:
                owned = [r for r in runner.pool.rows() if r["attempt"] == a.id]
                if not (text_only or (was_metadata and workspace_scope.metadata_only(task, a.mode) and not owned)):
                    # Fence the code transition before the first lease. A crash or
                    # label toggle cannot turn partially leased work back into metadata.
                    self._marks().set(runner_env.WORKSPACE_SCOPE_MARK, {"attempt": a.id, "scope": "workspace"}, a.task_id)
                    held_paths = {r["path"] for r in owned if r["state"] == "held"}
                    leased = [r for r in owned if r["state"] == "leased"]
                    by_repo = {r["pool"].split("/", 1)[1]: r for r in leased}
                    listed = set(a.workspaces)
                    active_paths = {r["path"] for r in leased}
                    if (len(by_repo) != len(leased) or set(by_repo) - normal_configured_repos
                            or any(r["state"] not in ("leased", "held") for r in owned)
                            or listed - active_paths - held_paths):
                        raise WorkspaceError("workspace transition: existing leases require operator review")
                    # Held paths remain ledger evidence, never admitted workspaces.
                    if listed & held_paths:
                        runner.store.update(a, workspaces=sorted(listed - held_paths))
                        a = runner.store.get(a.id)
                    if (runner.pool.disk_hold() or any(runner.pool.full(r.name) for r in plan
                                                    if r.name not in by_repo)):
                        self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
                        self._call("_release_checkout", self._ws_coord().release_checkout, a)
                        runner.store.update(a, pid=0, stamp="")
                        self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "workspace admission held")
                        return
                    paths = []
                    for repo in plan:
                        if repo.name in by_repo:
                            paths.append(by_repo[repo.name]["path"])
                        else:
                            path = waiting_worktrees.lease(runner, a, repo.name, released)
                            paths.append(path)
                            fresh_paths.append(path)
                            runner.pool.between_repos()
                    admission_recorded = runner.store.update(
                        a, workspaces=paths, pid=0, stamp="",
                        wake_text=a.wake_text if released else (
                            a.wake_text + "\n[runner] Normal repository admission "
                            "completed. Use only these leased workspaces for code: "
                            + json.dumps(prompts.workspace_paths(paths, a.harness))))
            if not (metadata or retry.get("retryable") or scope_recovery):
                # A repository added to the lane while this attempt waited reaches it now, not only new
                # attempts. Retry/scope recovery pin the exact workspaces of an unsent prompt: left alone.
                added = repo_admission.resume_repositories(runner, a, targets, previous={**released, **carried},
                                                           inherit_from=carried_from)
                fresh_paths.extend(p for p in added if Path(p).parent.name in needed_on_wake - carried.keys())
                required = targets if targets is not None else needed_on_wake
                if required:
                    usable = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                              if r["attempt"] == a.id and r["state"] == "leased" and r["path"] in a.workspaces}
                    if required - usable:
                        self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
                        self._call("_release_checkout", self._ws_coord().release_checkout, a)
                        self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "workspace admission held")
                        return
        except checkout_scope.MergeScopeRefused as exc:
            self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, str(exc))
            self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, str(exc), episode="resume workspace")
            return
        except (WorkspaceError, MeshError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
            # Only an unfinished explicit plan rolls back here. The legacy path reconciles
            # partial leases on retry. Both still track fresh leases for the launch check.
            if fresh_paths and targets is not None and not admission_recorded:
                runner.pool.release(a.id, paths=fresh_paths)
            self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-restore-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            if isinstance(exc, BranchInUse):
                self._call("_hold_for_branch", self._ws_coord().hold_for_branch, a, exc)
                return
            delay = start_gate_mod.GATE_HOLD_SECONDS
            if isinstance(exc, InventoryError):
                # A permanent refusal only changes with the config or the journal: back off
                # exponentially per (attempt, config) and say why, instead of a 2 min loop.
                key = (a.id, tuple(sorted(r.name for r in self._call("_attempt_repos", self._ws_coord().attempt_repos, a))))
                n = runner._inventory_failures[key] = runner._inventory_failures.get(key, 0) + 1
                delay = min(start_gate_mod.GATE_HOLD_SECONDS * 2 ** (n - 1), start_gate_mod.TASK_HOLD_SECONDS)
                log.warning("%s: attempt %s refused resume (%s) workspaces=%d config=%s; retry in %ds",
                            runner.agent.name, a.id[:8], exc, len(a.workspaces), key[1], delay)
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + delay, str(exc)[:200])
            raise
        self._call("_clear_hold_log", self._gate_coord().clear_hold_log, a.task8)                 # resumed: every hold episode of this task is over
        if not waiting_worktrees.keep_session(runner, a, released):
            waiting_worktrees.reconcile_refused_launch(runner, a, fresh_paths, released, prior_workspaces)
            return
        needs_first_start = a.turns == 0 and not a.session_id
        before_spawn = observed = None
        moved = ""                                # the moved-workspaces block this turn's prompt opens with
        first_text = None
        workspace_notice = waiting_worktrees.notice(a, released) + self._call("_admission_notice", self._ws_coord().admission_notice, a, reissued=released)
        def first():
            text = (first_text if first_text is not None else
                    self._call("_first_prompt", self.first_prompt, task, a.mode, a.workspaces, attempt_id=a.id))
            if restored:
                context = [{"previous_session": m["metadata"].get("session_id", ""),
                            "previous_workspaces": prompts.workspace_paths(m["metadata"].get("workspaces", []),
                                                                           runner._routed_harness),
                            "head": m["fingerprint"]["head"], "wait": m["metadata"].get("wait", {})}
                           for m in restored]
                text += "\n\n[runner] Restored verified WAIT checkpoint into these leased workspaces. " \
                        "Continue the existing work; inspect staged/unstaged/untracked files before edits. " \
                        "Prior session context: " + json.dumps(context) + "\n" + a.wake_text
            # Unsent handoffs and scope recovery carry their own pending wake.
            if (not restored and not a.session_id and not retry.get("retryable") and not scope_recovery
                    and (released or (a.harness == "codex" and a.turns))):
                text += "\n\n" + a.wake_text
            return text + workspace_notice
   # noqa: E731
        try:
            if metadata:
                record = rendezvous_requests.claim(runner.store, a, self._call("_rendezvous_context", self.rendezvous_context, a))
                if record is not None:
                    self._call("_spawn", self.spawn, a, "", True, ("ready",), env=env, rendezvous_record=record)
                return
            retry = (a.wait or {}).get("interactive_prompt_intent") or {}
            if retry.get("retryable"):
                routed = runner._routed_harness
                # The quota proof of the pending prompt: the interactive driver's typed pre-send failure,
                # or a headless print-mode turn the account limit ended before it bound a session.
                quota_handoff = (retry.get("kind") in ("interactive", "headless")
                    and (retry.get("harness") != routed or retry.get("kind") == "headless")
                    and not a.pid and self._call("_quota_admission_required", self._gate_coord().quota_admission_required, a)
                    and (routed == runner.agent.harness or routed in runner.alt_adapters)
                    and (a.harness == retry.get("harness") or (a.harness == routed and not a.session_id))
                    and (delivery_recovery.proven_quota_unsent(
                        interactive.agent_dir(runner.cfg.state_dir, runner.agent.name), a.id, retry)
                         if retry.get("kind") == "interactive" else self._call("_headless_quota_unbound", self.headless_quota_unbound, a, retry)))
                legacy_handoff = legacy_candidate and self._call("_legacy_handoff_ready", self.legacy_handoff_ready, a, routed)
                # A headless start its CLI refused before any conversation reached no model either: the
                # lane's route moved meanwhile (a host start hold lasts), so the prompt goes to the new one.
                start_handoff = (not quota_handoff and not legacy_handoff and retry.get("kind") == "headless"
                    and retry.get("harness") != routed and not a.pid
                    and (routed == runner.agent.harness or routed in runner.alt_adapters)
                    and (a.harness == retry.get("harness") or (a.harness == routed and not a.session_id))
                    and self._call("_start_refused_unsent", self.start_refused_unsent, a, retry))
                native_handoff = False
                missing_session = False
                pending_prompt = retry.get("prompt")
                if (retry.get("kind") == "headless" and adapters_registry.is_neurohub(retry.get("harness")) and not a.pid
                        and isinstance(pending_prompt, str)
                        and hashlib.sha256(pending_prompt.encode("utf-8")).hexdigest() == retry.get("sha256")):
                    native_route = dataclasses.replace(a, harness=retry["harness"])
                    outcome, _ = self._call("_headless_verdict", self.headless_verdict, native_route, retry)
                    missing_session = outcome == runner_env.NEUROHUB_SESSION_MISSING and bool(retry.get("resume"))
                    native_handoff = (retry["harness"] != routed
                        and outcome in (runner_env.NEUROHUB_AUTH_UNSENT, runner_env.NEUROHUB_BACKOFF_UNSENT, runner_env.NEUROHUB_SESSION_MISSING))
                handoff = quota_handoff or legacy_handoff or start_handoff or native_handoff or missing_session
                if (not runner_env.same_workspaces(retry.get("workspaces"), a.workspaces)
                        or (retry.get("harness") != a.harness and not handoff)
                        or (retry.get("harness") != routed and not handoff)):
                    runner.life.to_unknown(a, expect="ready",
                                         note="unsent prompt scope changed; owner resolution required")
                    runner.store.event(a.id, "prompt_retry_scope_changed", "workspaces-or-harness")
                    runner.emit("prompt_retry_scope_changed", a, action="owner-resolution")
                    return
                if handoff:
                    # Admission above selected this route. Only exact non-delivery
                    # proof may carry the pending command into a fresh native context.
                    # A quota-unbound Kimi turn starts fresh even when account routing keeps Kimi:
                    # the previous account's requested session is not a bound result of this prompt.
                    # Keep the old intent/journal until _spawn writes the new outbox.
                    if (missing_session or quota_handoff and retry.get("kind") == "headless") and a.harness == routed and a.session_id:
                        if not runner.store.update(a, expect="ready", session_id=""):
                            return
                        runner.store.event(a.id, "session_restart",
                                         runner_env.NEUROHUB_SESSION_MISSING if missing_session else runner_env.HEADLESS_QUOTA_UNBOUND)
                    # _spawn handles a harness change. Either reset's pre-outbox crash state
                    # (routed harness, empty session, old journal) is safe to retry here too.
                    pending_wake = a.wake_text if not a.session_id and not restored else ""
                    def handoff_first():
                        context = first()
                        # A pre-outbox crash already cleared the source session, so
                        # _spawn will not append the pending wake as a new switch.
                        if pending_wake:
                            context += "\n\n" + pending_wake
                        if quota_handoff and retry.get("kind") == "headless":
                            # the previous turn ran it, but stopped on its account limit before it
                            # kept a session: work it did is in the workspaces, not in any session
                            return (context + "\n\n[runner] This exact pending request was not completed: the "
                                    "previous turn stopped on a provider quota limit before it kept a session. "
                                    "Inspect the existing workspaces and preserve completed work:\n" + retry["prompt"])
                        reason = ("because the previous harness reported a quota limit" if quota_handoff
                                  else "because the previous harness refused to start before any conversation"
                                  if start_handoff else "and its previous native writer has stopped")
                        return context + "\n\n[runner] This exact pending request was never sent " + reason + ":\n" + retry["prompt"]
                    def legacy_guard():
                        current = runner.store.get(a.id)
                        return (current is not None and runner._routed_harness == routed
                                and current.wait.get("interactive_prompt_intent") == retry
                                and self._call("_legacy_handoff_ready", self.legacy_handoff_ready, current, routed))
                    started = self._call("_spawn", self.spawn, a, retry["prompt"] if a.session_id else handoff_first(),
                        resume=bool(a.session_id), first_prompt=handoff_first,
                        expect=("ready",), env=env, prompt_is_complete=True,
                        handoff_guard=legacy_guard if legacy_handoff else None)
                else:
                    started = self._call("_spawn", self.spawn, a, retry["prompt"], resume=bool(retry.get("resume")),
                                          expect=("ready",), env=env, prompt_is_complete=True)
            elif scope_recovery:
                previous = scope_recovery["intent"]
                routed = runner._routed_harness
                context = first()
                if not restored:
                    manifests = [runner.pool._checkpoints().read(Path(row["checkpoint"]))
                                 for row in runner.pool._checkpoint_rows(a.id)]
                    history = [{"previous_session": m["metadata"].get("session_id", ""),
                                "previous_workspaces": prompts.workspace_paths(m["metadata"].get("workspaces", []),
                                                                               runner._routed_harness),
                                "head": m["fingerprint"]["head"],
                                "wait": {k: v for k, v in m["metadata"].get("wait", {}).items()
                                         if k not in ("interactive_prompt_intent", "unsent_scope_recovery")}}
                               for m in manifests]
                    context += "\n\n[runner] Existing verified checkpoint context: " + json.dumps(history)
                if not restored and a.wake_text:
                    context += "\n\n" + a.wake_text
                context += ("\n\n[runner] The following request was never sent. Its original session and "
                            "workspace paths are historical context only. Use only the current leased workspaces "
                            "listed above; preserve the restored work and continue this pending request:\n"
                            + previous["prompt"])
                context += "\nPrevious native session: " + previous["session_id"]
                def scope_guard():
                    current = runner.store.get(a.id)
                    return (current is not None and runner._routed_harness == routed
                            and current.wait.get("unsent_scope_recovery") == scope_recovery
                            and self._call("_restored_unsent_ready", self.restored_unsent_ready, current))
                started = self._call("_spawn", self.spawn, a, context, resume=False, expect=("ready",), env=env,
                                      prompt_is_complete=True, handoff_guard=scope_guard)
            elif needs_first_start:
                declared = (a.wait or {}).get("runner_declared") and a.wake_text
                if declared and a.mode == "review":
                    # a merge wait the runner declared on SHIP woke: the author's first session starts on it
                    runner._review_why[a.task_id] = {"event": prompts.wake_event(a.wake_text) or a.wake_text[:600],
                                                   "since": str(a.wait.get("since") or "")}
                first_text, before_spawn, observed = first_start_mod.prepare(runner, a, task)
                keep = ""
                if (declared and a.mode == "work") or (ordinary and journal):
                    keep = self._call("_ownership_return_verdict", self._ws_coord().ownership_return_verdict, a, task)[0]
                if keep:
                    runner.store.update(a, session_id=keep, harness=runner._routed_harness)
                    a = runner.store.get(a.id) or a
                if declared and a.mode == "work":
                    first_text += ("\n\n[runner] The reviewer's SHIP reached you with the card handed back; the "
                                   "runner declared your merge wait on that head and the merge gate ran without "
                                   "you. Its answer:\n" + a.wake_text)
                started = self._call("_spawn", self.spawn, a, first(), resume=bool(keep), expect=("ready",), env=env,
                                      **({"first_prompt": first} if keep else {}),
                                      **({"before_spawn": before_spawn} if before_spawn else {}))
            elif not a.session_id:
                started = self._call("_spawn", self.spawn, a, first(), resume=False, expect=("ready",), env=env,
                                      **({"before_spawn": before_spawn} if before_spawn else {}))
            else:
                moved = self._call("_moved_notice", self._ws_coord().moved_notice, a)
                text = (moved + (a.wake_text or prompts.wake_prompt(task, "resumed")) + self._call("_news_since_last_turn", self.news_since_last_turn, a)
                        + (self._call("_evidence_edges", self.evidence_edges, a.task_id, a.task8) if a.mode == "work" else "")
                        + workspace_notice)
                started = self._call("_spawn", self.spawn, a, text, resume=True, expect=("ready",), first_prompt=first, env=env,
                                      shared_permit=shared_permit)
            if not started:
                waiting_worktrees.reconcile_refused_launch(runner, a, fresh_paths, released, prior_workspaces)
            if started:
                if needs_first_start:
                    first_start_mod.record_success(runner, a, task, observed)
                # A passing start gate alone does not end the hold: fresh human,
                # auth and workspace admission can still refuse the same attempt.
                mark_store = self._marks(agent=a.agent)
                mark_store.clear(runner_env.WORKSPACE_READY_HOLD_MARK, a.task_id)
                mark_store.clear(runner_env.ADMISSION_NOTICE_MARK, a.task_id)
                if released:
                    runner.store.mark(a.agent, a.task_id, waiting_worktrees.key(a), "")
                if moved:                          # told once: later turns already have it in history
                    mark_store.clear(runner_env.MOVED_NOTICE_MARK, a.task_id)
        except BaseException:
            cur = runner.store.get(a.id)
            if not (cur and cur.pid):              # the turn did not start: nothing will settle it
                self._call("_release_gate", self._gate_coord().release_gate, a, "not-started")
            raise

    def news_since_last_turn(self, a: Attempt) -> str:
        r = self.runner
        since = selection_mod.parse_time(a.turn_started_at)
        if since is None:
            return ""
        try:
            return prompts.new_comments_block(wake_mod.foreign_comments(r.mesh.comments(a.task_id), r.agent_id, since))
        except MeshError:
            return ""

    def evidence_edges(self, task_id: str, task8: str) -> str:
        """The open evidence edges waiting on this card, read at turn start; '' when there are
        none. An unreadable or malformed edge set drops the block with one runner.log line, never the turn."""
        r = self.runner
        try:
            return prompts.evidence_edges_block(task_id, r.mesh.dependencies(task_id),
                                                closed=lambda status_id: selection_mod.known_category(status_id) in selection_mod.CLOSED)
        except Exception as exc:                            # noqa: BLE001 - a hint must not break the turn
            log.warning("%s: #%s evidence edges unreadable, block omitted: %s", r.agent.name, task8,
                        str(exc)[:200])
            return ""

    def new_comment_since(self, task_id: str, at: dt.datetime) -> bool:
        r = self.runner
        try:
            return wake_mod.foreign_comment(r.mesh.comments(task_id), r.agent_id, at) is not None
        except MeshError:
            return False

    def correction_rearmed(self, task_id: str, failed_at: dt.datetime) -> bool:
        """Someone else's comment, or this agent's own ``continue_next`` with a note recorded in Mesh
        after the hold, repairs a same-identity coordinator hold; routine notes and text lines cannot."""
        r = self.runner
        try:
            comments = r.mesh.comments(task_id)
        except MeshError:
            return False
        if wake_mod.foreign_comment(comments, r.agent_id, failed_at):
            return True
        try:
            rows = r.mesh.turn_outcomes(task_id)
        except (MeshError, OSError):
            return False
        for row in rows:                                 # newest first
            at = selection_mod.parse_time(row.get("created_at"))
            if at is None or at <= failed_at:
                return False
            if row.get("agent_id") == r.agent_id:
                return row.get("kind") == "next" and bool(" ".join(str(row.get("note") or "").split()))
        return False

    def failed_recently(self, task_id: str, failed_at: dt.datetime) -> bool:
        """A failed task is not retried until someone else writes on it or the
        cooldown passes: retrying at once only repeats the same failure."""
        r = self.runner
        if store_mod.now() - failed_at >= dt.timedelta(hours=r.cfg.failed_cooldown_hours):
            return False
        try:
            return wake_mod.foreign_comment(r.mesh.comments(task_id), r.agent_id, failed_at) is None
        except MeshError:
            return True

    def first_prompt(self, task: dict, mode: str, paths: list[str], changed: dict | None = None,
                      attempt_id: str = "") -> str:
        r = self.runner
        return first_start_mod.build_prompt(r, task, mode, paths, changed, attempt_id)

    def with_override_marks(self, adapter, argv: list[str], task_id: str, harness: str) -> list[str]:
        """The task's model/effort override marks applied to ``argv`` exactly as a launch applies them
        (shared by the launch builder and the early launch capture, so both describe one native argv)."""
        r = self.runner
        mark_store = self._marks()
        model = mark_store.get(MODEL_OVERRIDE_MARK, task_id)
        scope = mark_store.get(OVERRIDE_HARNESS_MARK, task_id)
        # Pre-upgrade Claude overrides can exist on a native Codex lane routed to Claude.
        legacy_claude = bool(model and (model in ("opus", "sonnet", "haiku")
                                        or model.startswith("claude-")))
        override_harness = scope or ("claude" if legacy_claude else r.agent.harness)
        if model and harness == override_harness:
            argv = adapter.with_model(argv, model)
        effort = mark_store.get(EFFORT_OVERRIDE_MARK, task_id)
        if effort and harness == override_harness:
            argv = adapter.with_effort(argv, effort)
        elif harness == r.agent.harness and effort_policy.configured(r.agent.default_effort,
                                                                        r.agent.escalate_effort):
            # the lane's two-step policy, decided once per launch in _spawn (no Mesh read here: the
            # launch capture shares this function); the lane's own harness only, an alt route keeps its args
            chosen, _ = effort_policy.parse_mark(mark_store.get(EFFORT_POLICY_MARK, task_id))
            if chosen:
                argv = adapter.with_effort(argv, chosen)
        return argv

    def effort_choice(self, a: Attempt, comments: list[dict]) -> "effort_policy.Choice | None":
        """The lane's effort for the turn about to launch (None: no policy configured, nothing changes).
        Written as a card mark the argv builders read. A fact that cannot be read counts as absent: the
        turn runs its base level, never held."""
        r = self.runner
        base, up = r.agent.default_effort, r.agent.escalate_effort
        if not effort_policy.configured(base, up):
            return None
        fired = ""
        if up:
            try:
                fired = self._call("_effort_trigger", self.effort_trigger, a, comments)
            except Exception as e:              # noqa: BLE001 - a fact we cannot read never blocks a launch
                log.warning("%s: #%s effort trigger unreadable (%s); base level", r.agent.name, a.task8,
                            type(e).__name__)
        choice = effort_policy.choose(base, up, fired)
        self._marks().set(EFFORT_POLICY_MARK, choice.mark(), a.task_id)
        return choice

    def effort_trigger(self, a: Attempt, comments: list[dict]) -> str:
        r = self.runner
        verdict = self._call("_card_verdict", self._review_coord().card_verdict, comments)
        if verdict == "DO-NOT-SHIP":
            return effort_policy.trigger(verdict=verdict)
        delivered = r.store.task_marks(r.agent.name, a.task_id, "ci_delivery:")
        ci_failures = effort_policy.failed_pipelines(delivered.values())
        failed = sum(1 for x in r.store.on_task(a.task_id)
                     if x.id != a.id and x.agent == r.agent.name and x.state == "failed" and x.turns >= 1
                     and effort_policy.work_failure(x.note))
        labels = []
        if not (ci_failures >= effort_policy.CI_FAILURES_TO_ESCALATE or failed):
            labels = (r._task(a.task_id) or {}).get("labels") or []
        return effort_policy.trigger(verdict=verdict, ci_failures=ci_failures, failed_attempts=failed,
                                     labels=labels)

    def effort_record(self, a: Attempt, choice: "effort_policy.Choice", log_path: Path,
                       native_argv: list[str]) -> None:
        """One record per launched turn: the attempt's store event and a runner.log line naming the turn
        log, so the collector can join it. The level is read back from the turn's real command line."""
        r = self.runner
        try:
            from .execution_observations import launch_route
            launched = launch_route(a.harness, list(native_argv)).effort or ""
            args_effort = launch_route(r.agent.harness, list(r.agent.args)).effort or ""
            label = self._marks().get(EFFORT_OVERRIDE_MARK, a.task_id)
            m = re.search(r"\.turn(\d+)\.", log_path.name)
            detail = choice.detail(int(m.group(1)) if m else a.turns + 1, launched, args_effort, label)
            r.store.event(a.id, effort_policy.EVENT, detail)
            log.info("%s: #%s effort %s log=%s", r.agent.name, a.task8, detail, log_path.name)
        except Exception as e:                  # noqa: BLE001 - telemetry never touches the attempt
            log.debug("%s: effort record skipped: %s", r.agent.name, type(e).__name__)

    def start_one(self, task: dict, *, overflow_retry: bool = False,
                   recovery_permission: dict | None = None) -> bool:
        r = self.runner
        if r._restart_drain is not None:
            return False
        ops = (recovery_permission or {}).get("ops")
        if ops:
            if overflow_retry or task.get("_mode") != "work":
                return False
            try:
                with config_ops_start.runner_phase(r, ops, task["id"], fresh_task=True):
                    return self._call("_start_one_permitted", self.start_one_permitted, task, recovery_permission=recovery_permission)
            except config_ops_start.InvalidPhase:
                return False
        return self._call("_start_one_permitted", self.start_one_permitted, task, overflow_retry=overflow_retry,
                                         recovery_permission=recovery_permission)

    def start_one_permitted(self, task: dict, *, overflow_retry: bool = False,
                             recovery_permission: dict | None = None) -> bool:
        r = self.runner
        recovery = (recovery_permission or {}).get("recovery")
        ops = (recovery_permission or {}).get("ops")
        scoped = recovery or ops
        if recovery and (overflow_retry or task.get("_mode") != "work"):
            return False
        if task.get("_mode") == source_review.MODE:
            if self._call("hold_reason", self._gate_coord().hold_reason, task, source_review.MODE):
                return False
            return source_review.start(r, task)
        if not overflow_retry:
            r._overflow_feed, r._overflow_reason = None, ""
        backoff = time.monotonic() + r.cfg.abort_backoff_minutes * 60
        mode = task.get("_mode", "work")
        # Keep the class used for admission even if the review ownership recheck sees new labels.
        work_class = work_slots.for_task(r, task, mode)
        queue_trace = task.pop("_queue_order", None)
        from . import cap_rearm
        if mode == "review" and not self._call("_awaits_reviewer", self._review_coord().awaits_reviewer, task, mode):
            # The feed can predate a reviewer handoff. Confirm ownership before reserve.
            fresh = r._task(task["id"])
            r._review_assignment_waits.pop(task["id"], None)
            if not r._still_ours(fresh, mode):
                return False
            task = dict(fresh, _mode=mode)
            if self._call("_awaits_reviewer", self._review_coord().awaits_reviewer, task, mode):
                r._review_assignment_waits[task["id"]] = task
        if self._call("hold_reason", self._gate_coord().hold_reason, task, mode):
            return False
        try:
            single_start.read(r.store, task["id"])
        except single_start.Denied as exc:
            self._call("_log_hold", self._gate_coord().log_hold, "start", task["id"][:8], str(exc))
            return False
        if not recovery and mode == "work" and self._call("_ship_merge_wait", self._merge_coord().ship_merge_wait, task, "work"):
            # handed back after a reviewer's SHIP on the head: the runner declared the merge wait, the gate
            # runs without the author; the author's session starts on the gate's answer (_resume_one)
            return False
        rearm = cap_rearm.pending(r.store, r.agent.name, task["id"]) if mode == "work" else None
        cap = r.cfg.daily_start_cap
        news = ""
        # review feeds have their own refeed rule (_review_hold); the cap is for work starts
        # a decision request is reopened per question of its requester: its starts are answers, not a loop
        if cap and mode != "review" and effects_mod.DECISION_REQUEST_LABEL not in (task.get("labels") or []):
            starts = r.store.starts_today(r.agent.name, task["id"])
            if starts >= cap and self._call("_cap_wait", self._gate_coord().cap_wait, task["id"]):
                # a capped task that got past hold_reason has new input, and that input is the news: one
                # more start, not counted, then the cap again. An operator's rearm is a permission, not
                # news: that start keeps counting (cap_rearm).
                if not rearm:
                    news = r._cap_wake_reasons.get(task["id"]) or "new input after the start cap"
            else:
                # the fingerprint first, the news check second: an event between them is seen by
                # the check, one after them changes the fingerprint and wakes the task
                fp = self._call("_fingerprint_or_none", self._gate_coord().fingerprint_or_none, task) if starts >= cap else None
                news = self._call("_start_news", self._gate_coord().start_news, task)
                if starts >= cap:
                    if news and fp is not None:
                        log.info("%s: #%s start cap not applied: %s", r.agent.name, task["id"][:8], news)
                    else:
                        self._call("_start_cap", self._gate_coord().start_cap, task, cap, fp)
                        return False
        if recovery:
            pending_co = self._marks().is_set(runner_env.CHECKOUT_PENDING_MARK, task["id"])
            if (workspace_scope.metadata_only(task, mode) or pending_co
                    or not checkout_scope.recovery_scope(r, task["id"], recovery["repository"])):
                return False
            try:
                self._call("_fresh_env", self._gate_coord().fresh_env, task["id"])
            except TaskEnvHeld as exc:
                self._call("_log_hold", self._gate_coord().log_hold, "start", task["id"][:8], str(exc))
                return False
            if (not r._still_ours(r._task(task["id"]), "work")
                    or not single_start.pause_matches(r, recovery)
                    or self._call("_outage_paused", self._gate_coord().outage_paused)):
                return False
        # Claim before reserve: a denial or a process crash is a spent permission,
        # including a denial before there is an attempt row to count.
        try:
            single_start_ticket = single_start.claim(
                r.store, r.agent.name, task["id"],
                recovery_id=recovery_permission["id"] if scoped else None)
        except single_start.Denied as exc:
            self._call("_log_hold", self._gate_coord().log_hold, "start", task["id"][:8], str(exc))
            return False
        r._gate_task_only = False
        r._gate_asked = True
        began = time.monotonic()
        reason, gate = self._call("_gate", self._gate_coord().gate, "reserve", task["id"], mode)
        if reason:
            self._call("_turn_end", self._gate_coord().turn_end, task["id"], mode, None, gate, "held")
            # a hold of this one task (a human gate on it) must not stop the agent's other starts;
            # it stands until the task changes (an answer lifts the gate) or 10 min pass
            self._call("_record_gate_hold", self._gate_coord().record_gate_hold, task, reason, gate)
            self._call("_log_hold", self._gate_coord().log_hold, "start", task["id"][:8], reason)
            if mode == "review":
                self._call("_review_gate_refused", self._review_coord().review_gate_refused, task, reason)
            return False
        handoff = prechange_handoff.KEY in gate
        if handoff and (scoped or overflow_retry):
            return False
        if not handoff and (held := self._call("_matching_pool_hold", self._gate_coord().matching_pool_hold, task["id"], gate, env_checked=False)):
            self._call("_turn_end", self._gate_coord().turn_end, task["id"], mode, None, gate, "held")
            self._call("_hold_matching_pool", self._gate_coord().hold_matching_pool, task, mode, held, gate)
            if refusal := held.get("quota_refusal"):
                r.prestart.save_quota(task["id"], mode, refusal)
            return False
        self._call("_clear_hold_log", self._gate_coord().clear_hold_log, task["id"][:8], "start")
        try:
            a = r.store.create(r.agent.name, task["id"], r.agent.harness, task.get("title", ""),
                                  mode=mode, cap_rearm=rearm["id"] if rearm else None,
                                  queue_order=queue_trace, work_class=work_class)
        except sqlite3.IntegrityError:
            self._call("_turn_end", self._gate_coord().turn_end, task["id"], mode, None, gate, "not-started")
            return False
        if handoff:
            return prechange_handoff.start(r, a, gate)
        if overflow_retry:
            r._overflow_attempt = a.id
        self._call("_remember_gate", self._gate_coord().remember_gate, a, gate)
        try:
            single_start.bind(r.store, a, single_start_ticket)
        except single_start.Denied as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), ("starting",))
            return False
        if recovery:
            r.store.event(a.id, "recovery_author_start", recovery_permission["id"])
        if ops:
            r.store.event(a.id, "config_ops_start", recovery_permission["id"])
        mark_store = self._marks()
        if mode == "work":
            mark_store.clear(runner_env.HANDBACK_WAIT_MARK, task["id"])   # this start supersedes it
        if news:
            r.store.event(a.id, "informed_start", news)       # not a start of the daily_start_cap
        woken = self._call("_cap_wait", self._gate_coord().cap_wait, task["id"])
        if woken:
            mark_store.clear(runner_env.CAP_WAIT_MARK, task["id"])      # the new input is being worked
            log.info("%s: #%s woke after %s: %s", r.agent.name, task["id"][:8], woken.get("kind") or "cap",
                     r._cap_wake_reasons.pop(task["id"], "") or "new input")
        r._start_marks = [("", began), ("reserve", time.monotonic())]
        try:
            started = self._call("_start_attempt", self.start_attempt, task, mode, a, backoff, recovery=recovery, ops=ops)
        except BaseException:
            cur = r.store.get(a.id)
            if not (cur and cur.pid):
                self._call("_release_gate", self._gate_coord().release_gate, a, "not-started")
            raise
        finally:
            self._call("_start_mark", self.start_mark, "end")             # from the last named step: the spawn, or an early return
            self._call("_log_slow_start", self.log_slow_start, a)
        generation, projection = r._prep_pending.pop(task["id"], None) or ("", None)
        if started and generation:
            # recorded only now that the attempt really started: a refused start is retried
            next_action.record(r.store, r.agent.name, task["id"], generation, a.id, projection)
            r.store.event(a.id, "next_action_prep", generation)
            log.info("%s: #%s prep started on next-action generation %s", r.agent.name, task["id"][:8], generation)
        if not started:
            self._call("_release_gate", self._gate_coord().release_gate, a, "not-started")
            if not (scoped or overflow_retry) and r._overflow_feed == task["id"]:
                self._call("_lift_overflow_hold", self._gate_coord().lift_overflow_hold, task["id"])
                log.info("%s: #%s slot table full on its profile; overflow fed now",
                         r.agent.name, task["id"][:8])
                return self._call("_overflow_refeed", self.overflow_refeed, task, a)
        return started

    def start_mark(self, name: str) -> None:
        """The end of one step of the start in progress (``_start_one``): a slow start is logged with its
        steps. One start of a lane with twelve repositories took 4 to 14 minutes, and the slow-tick line named
        only the phase ``start``."""
        r = self.runner
        marks = getattr(r, "_start_marks", None)
        if marks is not None:
            marks.append((name, time.monotonic()))

    def log_slow_start(self, a: Attempt) -> None:
        r = self.runner
        marks, r._start_marks = getattr(r, "_start_marks", None) or [], None
        if len(marks) < 2 or marks[-1][1] - marks[0][1] < runner_env.SLOW_START_SECONDS:
            return
        steps = [(name, at - marks[i][1]) for i, (name, at) in enumerate(marks[1:])]
        log.warning("%s: #%s start took %.0fs (%s)", r.agent.name, a.task8, marks[-1][1] - marks[0][1],
                    ", ".join(f"{name} {secs:.0f}s" for name, secs in steps))

    def overflow_refeed(self, task: dict, superseded: Attempt) -> bool:
        """Feed a card again at once after its admit was refused on a full slot table and the gate
        asked for an overflow route. The refused attempt is only superseded, and its lifecycle
        event is written once the overflow feed has answered, so the event log shows a capacity
        hold only for a card that really stays held:

          the overflow feed started it          -> not a hold: "overflow: ... started"
          the overflow feed made its own attempt -> that attempt's end is the one on record
                                                   (a second slot refusal is its capacity hold)
          the overflow feed held before any      -> the refused admit's hold, as before
          attempt (no open profile at reserve)

        One event per attempt either way."""
        r = self.runner
        reason, r._overflow_reason, r._overflow_attempt = r._overflow_reason, "", None
        started = False
        try:
            started = self._call("_start_one", self.start_one, task, overflow_retry=True)
        finally:
            if started:
                note = f"{runner_env.OVERFLOW_SUPERSEDED}; started on its overflow route"
            elif r._overflow_attempt:
                note = f"{runner_env.OVERFLOW_SUPERSEDED}; the overflow feed did not start it either"
            else:
                note = f"held: {reason}"
            r._overflow_attempt = None
            r.emit("aborted", r.store.get(superseded.id) or superseded, note=note[:300])
        return started

    def hold_adopted_start(self, a: Attempt) -> bool:
        # The attempt now owns the transferred journal. Keep it open for resume,
        # including any restored edits, while releasing the card and turn reservation.
        r = self.runner
        self._call("_release_gate", self._gate_coord().release_gate, a, "workspace-admission-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        r.life.to_ready(a, note="workspace admission held after scope refresh")
        self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, "workspace admission held")
        return False

    def start_attempt(self, task: dict, mode: str, a: Attempt, backoff: float,
                       *, recovery: dict | None = None, ops: dict | None = None) -> bool:
        runner = self.runner
        self._marks().set(
            runner_env.WORKSPACE_SCOPE_MARK,
            {"attempt": a.id, "scope": "metadata-only" if workspace_scope.metadata_only(task, mode) else "workspace"},
            a.task_id,
        )
        try:
            route_options = {"scoped_harness": ops["expected_harness"]} if ops and "expected_harness" in ops else {}
            env = self._call("_fresh_env", self._gate_coord().fresh_env, a.task_id, **route_options)
            self._call("_start_mark", self.start_mark, "env")
            if mismatch := self._call("_prechange_env_mismatch", self._gate_coord().prechange_env_mismatch,
                    self._call("_gate_of", self._gate_coord().gate_of, a), env, runner._routed_harness, task_id=a.task_id, mode=a.mode):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, f"prechange route drifted: {mismatch}", ("starting",))
                return False
            if held := self._call("_matching_pool_hold", self._gate_coord().matching_pool_hold, a.task_id, self._call("_gate_of", self._gate_coord().gate_of, a), env_checked=True):
                self._call("_hold_matching_pool", self._gate_coord().hold_matching_pool, task, mode, held, self._call("_gate_of", self._gate_coord().gate_of, a))
                if refusal := held.get("quota_refusal"):
                    runner.prestart.save_quota(a.task_id, mode, refusal, env_checked=True)
                self._call("_finish", self.finish, a, "aborted", f"held: {held['reason']}")
                return False
            if not self._call("_launch_ready", self._gate_coord().launch_ready, a, env, ("starting",)):
                return False
            text_only = self._call("_neurohub_text_scope", self._gate_coord().neurohub_text_scope, a, task, env)
            planned_bob = task.pop("_bob_checkout_pin", None)
            if recovery and (text_only or not single_start.pause_matches(runner, recovery)):
                self._call("_finish", self.finish, a, "aborted", "recovery author admission changed before checkout")
                return False
            if not (text_only or workspace_scope.metadata_only(task, mode)):
                links = None
                if runner.cfg.bob_checkout_scope is not None:
                    scope = checkout_scope.read(runner, task, mode)
                    links = scope.links
                    if planned_bob and scope.pin != planned_bob:
                        runner.life.to_aborted(a, note="Bob checkout scope changed before checkout")
                        runner._task_backoff[a.task_id] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
                        return False
                    planned_bob = scope.pin
                if self._call("_repo_preflight_refused", self._ws_coord().repo_preflight_refused, a, task, backoff, links=links):
                    return False               # before any Mesh checkout, lease or model turn
            self._call("_start_mark", self.start_mark, "preflight")
            acquired = self._call("_acquire", self._ws_coord().acquire, a)
            self._call("_start_mark", self.start_mark, "checkout")
            if not acquired:
                runner.life.to_aborted(a, note="checkout refused")
                runner._task_backoff[task["id"]] = backoff
                return False
            # The pool fetches with the agent's own identity. Reject a known auth
            # hold before taking worktrees or changing product status, including
            # tasks that have never run (and therefore have no progress to park).
            blocked = self._call("_auth_blocked", self._gate_coord().auth_blocked, a, env)
            if blocked:
                # A profile hold is durable even without a fallback policy. Keep
                # one ready attempt so a restart or the next feed tick cannot
                # create another aborted start against the same held profile.
                self._call("_authentication_failed", self._gate_coord().authentication_failed, a, blocked, current_route=True)
                runner._start_held = True
                return False
            # Labels can change between listing and checkout. Only a fresh,
            # still-owned typed request may skip repository admission.
            task = runner._task(a.task_id)
            if not runner._still_ours(task, mode):
                self._call("_finish", self.finish, a, "completed", "task left the agent before starting")
                return False
            if self._call("_awaits_reviewer", self._review_coord().awaits_reviewer, task, mode):
                runner._review_assignment_waits[a.task_id] = task
                self._call("_finish", self.finish, a, "aborted", effects_mod.REVIEW_ASSIGNMENT_REASON)
                return False
            owner_turn = bool(task.get("human_gate") and (runner.agent.policy.human_gate or runner.agent.gate_owner_admission))
            if owner_turn and not self._call("_gate_decision_for", self._gate_coord().gate_decision_for, task, consume=True, attempt_id=a.id):
                self._call("_finish", self.finish, a, "aborted", "waiting for a human decision")
                return False
            if held := self._call("_schedule_hold_reason", self._gate_coord().schedule_hold_reason, a, task, owner_turn=owner_turn):
                # a start_after written after the selection read the card (the selection holds by it only
                # from then on): no turn before that date; the checkout goes back with the attempt
                runner.store.event(a.id, "schedule_held", json.dumps({"reason": held, "at": "start"}))
                log.info("%s: #%s held: %s (start: checkout released, no turn)", runner.agent.name, a.task8, held)
                self._call("_finish", self.finish, a, "aborted", f"held: {held}")
                # a feed that still lags behind the date does not check the card out again every tick
                runner._task_backoff[a.task_id] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
                return False
            text_only = self._call("_neurohub_text_scope", self._gate_coord().neurohub_text_scope, a, task, env)
            no_workspace = text_only or workspace_scope.metadata_only(task, mode)
            if recovery:
                scope = checkout_scope.recovery_scope(runner, a.task_id, recovery["repository"])
                if no_workspace or scope is None or not single_start.pause_matches(runner, recovery):
                    self._call("_finish", self.finish, a, "aborted", "recovery author admission changed after checkout")
                    return False
                planned_bob = None
            else:
                scope = (checkout_scope.Scope([]) if no_workspace else
                         checkout_scope.read(runner, task, mode, fresh=True, expected=planned_bob))
            if planned_bob != scope.pin:
                self._call("_finish", self.finish, a, "aborted", "Bob checkout scope changed after checkout")
                runner._task_backoff[a.task_id] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
                return False
            if not no_workspace and self._call("_repo_preflight_refused", self._ws_coord().repo_preflight_refused, a, task, backoff, links=scope.links, checked_out=True):
                return False
            lane = [] if no_workspace else runner.lane_repos
            targets = scope.targets(runner, lane)
            # a turn-cap continuation goes on in the card's own working copies (``_turn_cap_carry``)
            carried_from, carried = (frozenset(), {}) if no_workspace else self._call("_turn_cap_carry", self._ws_coord().turn_cap_carry, a.task_id, a.id)
            if recovery and recovery.get("archive"):
                if carried:
                    raise InventoryError("recovery archive: separate turn-cap work is still carried")
                from .checkpoint_archive import adopt
                journal = adopt(runner, a, recovery, targets)
            else:
                journal = [] if no_workspace else self._call("_ownership_checkpoints", self._ws_coord().ownership_checkpoints, a, task)
            snapshots = {r["repo"] for r in journal}
            inventory = self._call("_attempt_repos", self._ws_coord().attempt_repos, a) if journal else lane
            plan = repo_admission.workspace_plan(inventory, targets, snapshots | set(carried))
            if recovery and (targets is None or {repo.name for repo in plan} != targets):
                self._call("_finish", self.finish, a, "aborted", "recovery workspace scope changed")
                return False
            if reason := neurohub_work_mod.workspace_limit_reason(runner._routed_harness, env, len(plan)):
                self._call("_hold_task_env", self._gate_coord().hold_task_env, a, reason, ("starting",))
                return False
            inheritable = {name: p for name, p in carried.items()
                           if name not in snapshots and runner.pool.inheritable(p, carried_from)}
            self._marks().set(
                runner_env.WORKSPACE_SCOPE_MARK,
                {"attempt": a.id,
                 "scope": "neurohub-text" if text_only else "metadata-only" if no_workspace else "workspace"},
                a.task_id,
            )
            if runner.pool.disk_hold() or any(runner.pool.full(r.name) and r.name not in inheritable for r in plan):
                if journal:
                    return self._call("_hold_adopted_start", self.hold_adopted_start, a)
                self._call("_finish", self.finish, a, "aborted", "workspace admission held after scope refresh")
                runner._task_backoff[a.task_id] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
                return False
            had_workspaces = bool(runner.pool.leased_to(a.id))
            self._call("_start_mark", self.start_mark, "task")           # auth, the card read again, its checkpoints and carried slots
            previous = {} if no_workspace else {**self._call("_previous_workspaces", self._ws_coord().previous_workspaces, a), **carried}
            if scope.pin:
                bob_checkout_scope.record(runner, a, scope.pin)
            paths = []
            restored_paths: list[str] = []
            if journal:
                # Adoption durably recorded the source inventory before the first restore.
                try:
                    restored_paths, _ = runner.pool.restore(a.id, expected_repos=snapshots,
                                                          pins=local_canon.handback_pins(runner, a))
                except RestoreRefused as e:
                    self._call("_restore_refused", self._ws_coord().restore_refused, a, e)
                    raise
                except WorkspaceError as e:
                    if str(e).startswith("no free worktree") or runner.pool.disk_hold():
                        return self._call("_hold_adopted_start", self.hold_adopted_start, a)
                    raise
                marks = local_canon.restored_marks(runner, a, restored_paths)
                if not runner.pool.activate_restore(a, restored_paths, marks, expect='starting'):
                    raise InventoryError('ownership checkpoint: new attempt changed before restore completed')
                additions = None if targets is None else targets | set(carried)
                repo_admission.resume_repositories(runner, a, additions, previous=previous, inherit_from=carried_from)
                paths = a.workspaces
                if runner.pool.disk_hold() or (additions is not None and len(paths) != len(plan)):
                    return self._call("_hold_adopted_start", self.hold_adopted_start, a)
            else:
                for r in plan:
                    paths.append(str(runner.pool.lease(a.id, r.name, preferred_path=previous.get(r.name),
                                                     inherit_from=carried_from)))
                    runner.pool.between_repos()
            self._call("_start_mark", self.start_mark, "workspaces")
            inherited = [p for p in inheritable.values() if p in paths]
            if inherited:
                runner.store.event(a.id, "turn_cap_carry", json.dumps({"from": sorted(carried_from),
                                                                     "inherited": inherited}))
                log.info("%s: #%s turn-cap continuation goes on in its own held worktree(s): %s",
                         runner.agent.name, a.task8, ", ".join(inherited))
        except single_start.Denied as exc:
            self._call("_finish", self.finish, a, "aborted", str(exc))
            return False
        except MeshError:
            self._call("_finish", self.finish, a, "aborted", "task unreadable after checkout; no turn started")
            runner._task_backoff[a.task_id] = backoff
            return False
        except local_canon.HandbackConfigDrift as exc:
            self._call("_finish", self.finish, a, "aborted", f"workspace: {exc}")
            runner._task_backoff[a.task_id] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
            log.warning("%s: #%s start held: %s", runner.agent.name, a.task8, exc)
            return False
        except WorkspaceError as e:
            if isinstance(e, BranchInUse):
                # No child has launched. Return any partial restore before holding this one
                # ready attempt; its journal, not a fresh lease, drives the retry after release.
                if runner.pool.leased_to(a.id):
                    self._call("_suspend_workspaces", self._ws_coord().suspend_workspaces, a, "start")
                    runner.store.update(a, workspaces=[r["source"] for r in runner.pool._checkpoint_rows(a.id)])
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
                runner.life.to_ready(a, note=str(e))
                self._call("_hold_for_branch", self._ws_coord().hold_for_branch, a, e)
                return False
            if isinstance(e, OwnershipAdmissionRefused):
                runner.prestart.save_ownership(task, mode, e)
            self._call("_finish", self.finish, a, "aborted", f"workspace: {e}")
            if isinstance(e, (InventoryError, RestoreRefused)):
                # this card's snapshots or working copies: hold the card, keep the lane starting the
                # others (live: 7 lanes stood 8 hours behind one such card each)
                if isinstance(e, OwnershipAdmissionRefused):
                    log.warning("%s: #%s start held until repository admission or snapshot changes: %s",
                                runner.agent.name, a.task8, e)
                else:
                    runner._task_backoff[task["id"]] = backoff
                    log.warning("%s: #%s start held %d min: %s", runner.agent.name, a.task8,
                                runner.cfg.abort_backoff_minutes, e)
                # one note per distinct fault of the card, not per attempt or day: the card retries
                # after its backoff, and the same fault on every retry says nothing new
                if self._marks().claim(WORKSPACE_FAULT_MARK, f"{type(e).__name__}: {e}", task["id"]):
                    runner._comment(task["id"], f"cannot start this card: {e}. The lane's other cards go on; an "
                                              "operator must inspect it (`mesh-runner slots`).",
                                  key=f"workspace-task|{a.id}")
                    runner.store.event(a.id, "notified", "workspace task fault")
                return False
            if not str(e).startswith("no free worktree"):
                # fetch/auth/disk: an operator problem of the agent, not of this task —
                # stop starting anything for a while, say it in status, write nothing on tasks
                runner._starts_paused_until = backoff
                runner._start_error = f"workspace: {str(e)[:240]}"
                log.warning("%s: starts paused %d min: %s", runner.agent.name, runner.cfg.abort_backoff_minutes, e)
                return False
            runner._task_backoff[task["id"]] = backoff
            if not runner.store.recent(runner.agent.name, task["id"], "aborted-notified", 86400):
                runner._comment(task["id"], f"cannot start: {e}. An operator must clean or free worktrees "
                                          "(`mesh-runner slots`).", key=f"pool-full|{a.id}")
                runner.store.event(a.id, "notified", "pool full")
                runner.life.to_aborted_notified(a)
            return False
        except TaskEnvHeld as exc:
            self._call("_hold_task_env", self._gate_coord().hold_task_env, a, str(exc), ("starting",))
            return False
        except (RuntimeError, OSError, subprocess.SubprocessError) as e:   # env command refused/missing/hung
            self._call("_finish", self.finish, a, "aborted", str(e)[:300])
            runner._starts_paused_until = backoff
            runner._start_error = str(e)[:240]
            log.warning("%s: starts paused %d min: %s", runner.agent.name, runner.cfg.abort_backoff_minutes, e)
            return False
        runner._start_error = ""
        self._call("_restore_succeeded", self._ws_coord().restore_succeeded, a)           # the card has its working copies: a refusal streak ends
        runner.store.update(a, workspaces=paths)
        a = runner.store.get(a.id) or a
        reason, gate = self._call("_gate", self._gate_coord().gate, "admit", a.task_id, mode, a, self._call("_gate_of", self._gate_coord().gate_of, a))
        self._call("_start_mark", self.start_mark, "admit")
        if gate:
            self._marks().set(runner_env.GATE_MARK, gate, a.task_id)
            if self._call("_is_prechange_gate", self._gate_coord().is_prechange_gate, gate):
                self._call("_remember_prechange_task", self._gate_coord().remember_prechange_task,
                    a.task_id,
                    str(gate.get("RES_PRECHANGE_PROFILE") or ""),
                    str(gate.get("RES_PRECHANGE_DIGEST") or ""),
                    str(gate.get("RES_PRECHANGE_HARNESS") or ""),
                    mode,
                )
        if reason and not (recovery or ops) and runner_env.overflow_requested(gate) and runner._overflow_feed is None:
            runner._overflow_feed = task["id"]          # _start_one feeds it again at once
            runner._overflow_reason = reason
            self._call("_log_hold", self._gate_coord().log_hold, "start at admit", a.task8, reason)
            # superseded, not held: its event waits for the overflow feed's answer (_overflow_refeed)
            self._call("_finish", self.finish, a, "aborted", runner_env.OVERFLOW_SUPERSEDED, emit=False)
            return False
        if reason:
            self._call("_record_gate_hold", self._gate_coord().record_gate_hold, task, reason, gate)
            self._call("_log_hold", self._gate_coord().log_hold, "start at admit", a.task8, reason)
            if refusal := runner._gate_quota_refusal:
                runner.prestart.save_quota(a.task_id, mode, refusal, env_checked=True)
            self._call("_finish", self.finish, a, "aborted", f"held: {reason}")
            if mode == "review":
                self._call("_review_gate_refused", self._review_coord().review_gate_refused, task, reason)
            return False
        self._call("_clear_hold_log", self._gate_coord().clear_hold_log, a.task8)                 # started: every hold episode of this task is over
        if (recovery or ops) and not single_start.pause_matches(runner, recovery or ops):
            self._call("_finish", self.finish, a, "aborted", ("recovery author" if recovery else "config ops")
                         + " admission changed before launch")
            return False
        prompt, before_spawn, observed = first_start_mod.prepare(runner, a, task)
        keep, why, loss = ("", "", {}) if recovery or ops else self._call("_ownership_return_verdict", self._ws_coord().ownership_return_verdict, a, task)
        if why:
            runner.store.event(a.id, "ownership_return", json.dumps({
                "task": a.task_id, "lane": runner.agent.name, "attempt": a.id, "turn": a.turns + 1,
                "previous_attempt": loss.get("attempt", ""), "intent": "resume" if keep else "start",
                "reason": why, "restart_reason": "" if keep else why,
                "observed_assignee": loss.get("observed_assignee", ""),
                "observed_status": loss.get("observed_status", ""),
                "source": "runner_admission"}))
        if keep:
            # spawn keeps the fallback: a harness that does not know the session starts fresh in this turn
            # the kept session belongs to the routed harness (checked by the verdict): carry it on the
            # attempt, else the spawn reads native -> routed as a harness switch and drops the session
            runner.store.update(a, session_id=keep, harness=runner._routed_harness)
            a = runner.store.get(a.id) or a
            first = prompt
            added = sorted(set(a.workspaces) - set(loss.get("workspaces") or []))
            if added:
                prompt += ("\n\n[runner] More working copies are leased to this card now than your session had; "
                           "the earlier ones are unchanged. New: " + ", ".join(added) + "\n")
            if why == "ownership_return_other_owner":
                prompt += ("\n\n[runner] The card returned to this lane after another agent held it; this is "
                           "your own earlier session. What that agent wrote and did is new to you: read the "
                           "card's comments since your last turn, and check your worktree (`git status`, "
                           "`git log`, the merge request head) before continuing, in case the branch moved.\n")
            elif why == "decision_request_reopened":
                prompt += ("\n\n[runner] This decision request was answered and closed, and its asker opened it "
                           "again with the next question; this is your own earlier session on it. The question to "
                           "answer now is in the request's newest comments: answer that one, on the asking card.\n")
            else:
                prompt += ("\n\n[runner] The card returned to this lane after a status roundtrip; this is your "
                           "own earlier session. Re-read the card's latest comments before continuing.\n")
        if not self._call("_spawn", self.spawn, a, prompt, resume=bool(keep), expect=("starting",), env=env,
                           **({"first_prompt": (lambda: first)} if keep else {}),
                           **({"before_spawn": before_spawn} if before_spawn else {})):
            # Routing may reload the Attempt inside _spawn; the Store owns state.
            a = runner.store.get(a.id) or a
            if a.state == "ready" and (a.note.startswith(("launch readiness ", neurohub_work_mod.NEUROHUB_ENV_HOLD))
                                       or a.note.endswith(runner_env.PAUSE_DENIAL)):
                # Only this cold start's fresh leases may be returned. Resume
                # holds retain progress; unsafe fresh slots are held by release().
                # The attempt keeps its restored and inherited working copies.
                protected = set(restored_paths) | set(inherited)
                fresh = [p for p in paths if p not in protected]
                if not had_workspaces and (fresh or not protected):
                    try:
                        runner.pool.release(a.id, paths=fresh if protected else None)
                    except WorkspaceError:
                        runner.store.event(a.id, "launch_readiness_cleanup_held", "workspace release refused")
                    runner.store.update(a, workspaces=runner.pool.leased_paths(a.id))
                return False
            # A sibling could have established the hold after our preflight.
            # Nothing ran, so return these fresh leases instead of filling the pool.
            self._call("_finish", self.finish, a, "aborted", a.note)
            runner._task_backoff[task["id"]] = time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS
            return False
        mark_store = self._marks()
        if why:
            mark_store.clear(runner_env.OWNERSHIP_LOSS_MARK, a.task_id)   # the verdict is spent by a real launch
        if carried_from:
            mark_store.clear(runner_env.TURN_CAP_CARRY_MARK, a.task_id)   # so is the turn-cap carry
        first_start_mod.record_success(runner, a, task, observed)
        return True
