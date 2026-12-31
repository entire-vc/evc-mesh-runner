"""Wait observation, wake predicate evaluation, and wait-declaration dispatch."""
from __future__ import annotations

import copy
import dataclasses
import datetime as dt
import hashlib
import json
import logging
import re
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Callable

from . import (
    acp_lifecycle,
    alert_resolved_wait,
    card_wait,
    card_wait_reconcile,
    deploy_inventory,
    gmail_watch,
    human_gate_return,
    lifecycle_wait,
    marks,
    merge_job,
    named_result_wait,
    native_result_config,
    native_result_rebind,
    native_result_resume,
    native_result_wait,
    next_action,
    observation_budget,
    op_resolve,
    queue_wait,
    recovery_wait,
    shared_result_wait,
    source_review,
    stall_wait,
    task_env_hold,
    waiting_worktrees,
)
from .adapters import neurohub
from .effects import own_schedule
from .gitlab_reads import GitLabReads
from .mesh import MeshError
from .outcome import (
    QUOTA_TIME_WAIT_GUIDANCE,
    Outcome,
    foreign_code_wait,
    mr_merged_wait,
    open_mr_time_wait_guidance,
    quota_time_wait,
)
from .runner_messages import addressed
from .selection import blocking_edges, parse_time
from .store import Attempt, OPEN
from .wake import (
    Delivered,
    GITLAB_MR_URL,
    UnknownJobs,
    blocked_mr_next_step,
    ci_attempt_baseline,
    ci_delivery_key,
    ci_observation,
    ci_observation_gen,
    ci_result_detail,
    foreign_comments,
    foreign_mr_next_step,
    gitlab_mr_targets,
    manual_pipeline_text,
    mr_merge_blocker,
    own_card_comment_event,
    owner_action_delivered,
    pipeline_host,
    red_merge_statuses,
    split_provider,
    target_jobs_state,
    typed_wait,
    wait_generation,
)
from . import progress
from . import prompt as prompts
from . import runner_env
from . import store as store_mod
from . import wake as wake_mod


if TYPE_CHECKING:
    from .runner import AgentRunner

log = logging.getLogger("mesh_runner")

READ_FAILURES_KEY = marks.MarkKey(
    runner_env.READ_FAILURES, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
WAIT_RESOLVE_KEY = marks.MarkKey(
    runner_env.WAIT_RESOLVE, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
WAIT_RESOLVED_KEY = marks.MarkKey(
    runner_env.WAIT_RESOLVED, scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
CYCLE_TOLD_KEY = marks.MarkKey(
    runner_env.CYCLE_TOLD, scope=marks.TASK_WIDE_SCOPE, codec=marks.JSON_LIST, default=None
)
DEAD_PIPELINE_REWAIT_KEY = marks.MarkKey(
    "dead_pipeline_rewait", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
IDLE_CARD_TOLD_KEY = marks.MarkKey("idle_card_told", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
DEPLOYED_WAIT_TOLD_KEY = marks.MarkKey("deployed_wait_told", scope=marks.TASK_SCOPE, codec=marks.STR, default="")



class WakeDispatcher:
    """Dispatch wait checks, observer wakes, wait resolutions, and wait-advice rules."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner
        self._last_phase: dict[str, str] = {}

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> WakeDispatcher:
        coord = getattr(runner, "_wake_dispatcher", None)
        if coord is not None and getattr(coord, "runner", runner) is runner:
            return coord
        return cls(runner)

    def _call(self, name: str, fallback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self.runner, name, None)
        return fn(*args, **kwargs) if fn is not None else fallback(*args, **kwargs)

    def _const(self, name: str) -> Any:
        return getattr(self.runner, name, getattr(runner_env, name))

    def _marks(self) -> marks.MarkStore:
        r = self.runner
        return marks.MarkStore(r.store, agent=getattr(getattr(r, "agent", None), "name", None))

    def wait_temperatures(self, waiting: list[Attempt]) -> dict[str, str]:
        """A pending event makes its target hot until the lane consumes the event."""
        phases = self._wait_phases(waiting)
        dirty = self.runner.owners.wait_events(self.runner.agent.name)
        return {a.id: "cold" if phases[a.id] == "cold" and a.task_id not in dirty else "hot"
                for a in waiting}

    def _wait_phases(self, waiting: list[Attempt]) -> dict[str, str]:
        """Classify locally. An elapsed timer is hot, with a second boundary at its deadline."""
        r = self.runner
        now = store_mod.now()
        mail = set()
        if r.cfg.gmail_watch_v1 and any(a.wait.get("kind") == "gmail" for a in waiting):
            mail = gmail_watch.pending_wakes(r.store.db, r.agent_id)
        phases = {}
        for a in waiting:
            kind = a.wait.get("kind")
            phase = "hot"
            if kind in ("manual", "blocking") or (kind == "gmail" and a.wait.get("gmail_reg") not in mail):
                phase = "cold"
            elif kind == "time":
                until = parse_time(a.wait.get("until"))
                if until and now >= until:
                    phase = "elapsed"
                elif until and (until - now).total_seconds() > r.cfg.time_wait_hot_lead_seconds:
                    phase = "cold"
            phases[a.id] = phase
        return phases

    def check_wakes(self) -> None:
        r = self.runner
        mono = time.monotonic()
        for a in r.store.by_state(r.agent.name, ("failed",)):
            if not a.note.startswith(runner_env.DAILY_CAP_NOTES):
                continue
            if mono - r._last_wake_check.get(a.id, 0) < r.cfg.wake_poll_seconds:
                continue
            r._last_wake_check[a.id] = mono
            r._guard(a, "cap-event", r._check_cap_event)
        self._call("_retry_wait_resolves", self.retry_wait_resolves)
        self._call("_scan_gmail", self.scan_gmail)
        self._call("_scan_lifecycle", self.scan_lifecycle)
        self._call("_scan_recovery", self.scan_recovery)
        self._call("_scan_stall", self.scan_stall)
        task_env_hold.check_wakes(r, mono, runner_env.session_env)
        dirty = r.owners.wait_events(r.agent.name, consume=True)
        waiting = r.store.by_state(r.agent.name, ("waiting",))
        phases = self._wait_phases(waiting)
        previous, self._last_phase = self._last_phase, phases
        waiting_ids = {a.id for a in waiting}
        r._wait_worktrees_to_reconcile.intersection_update(waiting_ids)
        for key in [k for k, j in r._merge_jobs.items()
                    if j["result"] is not None and k not in waiting_ids]:
            del r._merge_jobs[key]              # a finished run of a wait that is gone
        reconciled = False
        wake_fn = getattr(r, "_wake_budgeted", self.wake_budgeted)
        for a in waiting:
            if not reconciled and a.id in r._wait_worktrees_to_reconcile:
                # Reconcile waits written before the upgrade or before a runner restart.
                # Bound the Git work per tick when a lane already has many waiting cards.
                waiting_worktrees.release(r, a)
                reconciled = a.id not in r._wait_worktrees_to_reconcile
            if r._merge_job_service and merge_job.active(a.wait):
                continue                      # the isolated fast observer owns this wait, including its gate job
            phase = phases[a.id]
            interval = r.cfg.wake_poll_seconds
            if phase == "cold" and interval:  # zero disables throttling for embedded callers
                interval = r.cfg.cold_wait_poll_seconds
            last = r._last_wake_check.get(a.id)
            if (last is not None and a.task_id not in dirty and previous.get(a.id) == phase
                    and mono - last < interval):
                continue
            r._last_wake_check[a.id] = time.monotonic()
            progress.beat()
            r._between()                        # a long wake loop holds neither a reservation nor a hand-back
            r._guard(a, "wake", wake_fn)
            current = r.store.get(a.id)
            if current and current.state == "waiting":
                r._guard(current, "workspace-suspend", r._suspend_waiting)
        # Storage maintenance must not depend on admission: pause, memory,
        # capacity, auth or checkout holds can bypass _resume_one entirely.
        # A timed lease defers the ownership read until its hold expires.
        for a in r.store.by_state(r.agent.name, ("ready",)):
            if mono - r._last_wake_check.get(a.id, 0) < r.cfg.wake_poll_seconds:
                continue
            r._last_wake_check[a.id] = mono
            r._guard(a, "ready-workspace-suspend", self.reconcile_ready)

    def reconcile_ready(self, a: Attempt) -> None:
        """Admission may be paused indefinitely. Check closure before any resume gate."""
        r = self.runner
        task = r._coord("ws").suspend_held_ready(a, reconcile=True)
        if not a.wait.get("interactive_prompt_intent"):
            self.retire_closed(a, task)

    def retire_closed(self, a: Attempt, task: dict | None) -> bool:
        r = self.runner
        if (not task or task.get("id") != a.task_id or a.mode == source_review.MODE
                or r.cats.category(task) not in ("done", "cancelled")):
            return False
        queue_wait.cancel(r.store, a)
        r._finish(a, "completed", f"task closed while {a.state}")
        return True

    def gmail_reader(self):
        r = self.runner
        reader = getattr(r, "_gmail_reader_obj", None)
        if reader is None and r.cfg.gmail_watch_reader:
            reader = r._gmail_reader_obj = gmail_watch.SubprocessReader(
                list(r.cfg.gmail_watch_reader), r.cfg.gmail_watch_timeout_seconds)
        return reader

    def gmail_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The registration this card's ``WAIT gmail:`` may bind to: this lane resumes it, this card
        observes it, and it is still active (or fired with its wake not yet delivered, so a message
        that lands between registration and the declaration is kept, not lost). Else None."""
        r = self.runner
        if not r.cfg.gmail_watch_v1 or a.mode != "work":
            return None
        rows = [row for row in gmail_watch.registrations_of(r.store, r.agent_id, ("active", "fired"))
                if row["id"] == outcome.target]
        if not rows or rows[0]["observer_task"] != a.task_id:
            return None
        if rows[0]["state"] == "fired" and not gmail_watch.pending(r.store.db, rows[0]["id"], "wake"):
            return None
        return rows[0]

    def scan_gmail(self) -> None:
        """Advance this lane's active registrations on their own schedule (never an agent turn) and
        deliver pending comments. An observer fault must not stop the lane. With gmail in
        ``service_processes`` this is the gmail process's work: the lane spawns no reader (a read may
        take ``gmail_watch_timeout_seconds``) and only wakes on the rows that process writes."""
        r = self.runner
        if not r.cfg.gmail_watch_v1 or "gmail" in getattr(r.cfg, "service_processes", ()):
            return
        reader = self._call("_gmail_reader", self.gmail_reader)
        if reader is None:
            return
        busy = getattr(r, "_gmail_inflight", None)
        if busy is None:
            busy = r._gmail_inflight = set()   # one read per registration at a time; empty after a restart
        gmail_watch.scan(r.store, reader, r.mesh, r.agent_id, r.cfg.gmail_watch_interval_seconds, busy,
                         lambda reg, cls: r.emit("gmail_alert", None, registration=reg, error_class=cls),
                         r.agent.name)

    def wake_gmail(self, a: Attempt, task: dict) -> None:
        """Wake on the pending wake row of the exact registration this wait declared. The ready
        transition and the outbox ack commit together: an admission refusal or a crash keeps the
        row pending, and a repeat cannot add a second wake."""
        r = self.runner
        if not r.cfg.gmail_watch_v1 or a.mode != "work":
            return
        reg_id = a.wait.get("gmail_reg")
        rows = [row for row in gmail_watch.registrations_of(r.store, r.agent_id) if row["id"] == reg_id]
        if not rows or rows[0]["observer_task"] != a.task_id:
            return
        found = gmail_watch.wake_text(r.store, reg_id)
        if found is None:
            return
        key, event = found

        def ack_if_pending() -> bool:           # runs inside the delivery transaction
            if not any(w["idempotency_key"] == key for w in gmail_watch.pending(r.store.db, reg_id, "wake")):
                return False
            gmail_watch.ack(r.store.db, key)
            return True
        if r.life.to_ready(a, marks={"gmail_delivered": key, **runner_env.MET_WAKE_MARK.as_mark(a.id)}, expect="waiting",
                           expect_wait=a.wait, validate=ack_if_pending,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="gmail delivered")

    def wake_registered_on_address(self, a: Attempt, task: dict) -> None:
        """A line starting with ``@<this lane>`` on the waiting card can wake a gmail, lifecycle,
        recovery, or persisted receipt wait. The address must come from another author.
        For active registrations, the original event remains available to a later wait.
        Stall, queue and native waits keep their own predicate."""
        r = self.runner
        if a.mode != "work" or a.state != "waiting":
            return
        since = parse_time(a.wait.get("since")) or parse_time(a.wait.get("started"))
        if since is None:
            return
        handles = r.own_handles
        found = [c for c in foreign_comments(r.mesh.comments(a.task_id), r.agent_id, since)
                 if any(addressed(c.get("body") or "", h) for h in handles)]
        if not found:
            return
        c = found[-1]
        who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
        kind, target = str(a.wait.get("kind") or ""), str(a.wait.get("target") or "")
        if kind == "receipt":
            guidance = runner_env._RECEIPT_WAIT_RETIRED_GUIDANCE
        else:
            again = (f"wait_for on=registered registration={kind} registration_ref={target}"
                     if kind == "gmail" else f"wait_for on=registered registration={kind}")
            guidance = (f"Your `{kind}:{target}` wait was not ended by its event: its registration is kept as it was. "
                        f"Answer on this card, then declare the same wait again with `{again}`.")
        event = f"{who} commented: {(c.get('body') or '')[:300]}\n{guidance}"
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        r.effects.on_end(a, wait, f"woken: {event[:120]}")
        if r.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected, wait=wait,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event=event[:200], addressed=True)
            log.info("%s: #%s woke on an address on its %s wait: %s", r.agent.name, a.task8, kind,
                     str(c.get("id") or "")[:8])

    def recovery_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT recovery:`` may bind to, else None."""
        r = self.runner
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = recovery_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or recovery_wait.delivered(r.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def scan_recovery(self) -> None:
        """Reconcile every armed recovery registration of this agent with the actual Mesh cards,
        waiting or not: a recovery card created before arming, or finished before the source
        declares its wait, stays pending, never lost. Throttled to the wake poll interval."""
        r = self.runner
        mono = time.monotonic()
        if mono - getattr(r, "_last_recovery_scan", -1e9) < r.cfg.wake_poll_seconds:
            return
        r._last_recovery_scan = mono
        for task_id in r.store.marked(r.agent.name, recovery_wait.REG_KEY):
            try:
                recovery_wait.scan(r.store, r.agent.name, task_id, r.mesh, r.cats.category)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: recovery scan failed: %s", r.agent.name, type(e).__name__)

    def wake_recovery(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the receipt wait)."""
        r = self.runner
        if a.mode != "work":
            return
        try:
            reg = recovery_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return
        # an authorized supersede is bound to the generation this attempt declared; a re-arm that
        # already created a newer generation must not strand it
        declared = a.wait.get("recovery_reg")
        sup = recovery_wait.superseded(r.store, a.agent, a.task_id, declared) if declared else None
        if (sup and a.wait.get("target") == a.task8
                and not recovery_wait.delivered(r.store, a.agent, a.task_id, declared)):
            self._call("_wake_superseded", self.wake_superseded, a, task, declared, sup)
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or reg["reg_id"] != a.wait.get("recovery_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        try:
            evidence = recovery_wait.scan(r.store, a.agent, a.task_id, r.mesh, r.cats.category)
        except Exception as e:                  # noqa: BLE001 - retry next tick
            log.warning("%s: recovery wake scan failed: %s", a.agent, type(e).__name__)
            return
        if (not evidence or evidence.get("reg_id") != reg_id
                or recovery_wait.delivered(r.store, a.agent, a.task_id, reg_id)):
            return

        def still() -> bool:
            try:
                cur = recovery_wait.registration(r.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == r.agent_id
                    and recovery_wait.pending(r.store, a.agent, a.task_id, reg_id) is not None)
        event = recovery_wait.event_text(evidence)
        if r.life.to_ready(a, marks={recovery_wait.DELIVERED_KEY: reg_id, **runner_env.MET_WAKE_MARK.as_mark(a.id)},
                           expect="waiting", expect_wait=a.wait, validate=still,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="recovery delivered")

    def wake_superseded(self, a: Attempt, task: dict, reg_id: str, sup: dict) -> None:
        """An authorized supersede of exactly this generation releases the waiting attempt once
        (same one-shot delivered mark as a real recovery); the gate itself is not satisfied."""
        r = self.runner

        def still() -> bool:
            return recovery_wait.superseded(r.store, a.agent, a.task_id, reg_id) is not None
        if r.life.to_ready(a, marks={recovery_wait.DELIVERED_KEY: reg_id, **runner_env.MET_WAKE_MARK.as_mark(a.id)},
                           expect="waiting", expect_wait=a.wait, validate=still,
                           wake_text=prompts.wake_prompt(task, recovery_wait.supersede_text(sup))):
            r.emit("wake", a, event="recovery gate superseded")

    def stall_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT stall:`` may bind to, else None."""
        r = self.runner
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = stall_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or stall_wait.delivered(r.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def stall_consumed_by_next(self, a: Attempt) -> None:
        """The turn ended with the agent's own ``continue_next`` (``_read_outcome``): the session continues
        now and has the stall result in its comments. That
        delivers the evidence, so the one-shot mark is written here and a later ``WAIT stall:`` of
        the same registration cannot wake a second time on the same event."""
        r = self.runner
        if a.mode != "work":
            return
        try:
            reg = stall_wait.registration(r.store, a.agent, a.task_id)
            if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                    or stall_wait.delivered(r.store, a.agent, a.task_id, reg["reg_id"])):
                return
            if stall_wait.scan(r.store, a.agent, a.task_id, r.mesh):
                r.store.mark(a.agent, a.task_id, stall_wait.DELIVERED_KEY, reg["reg_id"])
        except Exception as e:                  # noqa: BLE001 - fail closed: the wait stays declarable
            log.warning("%s: stall next-consume failed: %s", a.agent, type(e).__name__)

    def scan_stall(self) -> None:
        """Read every armed stall registration of this agent, waiting or not: a result that lands
        between arming and the source's declaration stays pending, never lost."""
        r = self.runner
        mono = time.monotonic()
        if mono - getattr(r, "_last_stall_scan", -1e9) < r.cfg.wake_poll_seconds:
            return
        r._last_stall_scan = mono
        for task_id in r.store.marked(r.agent.name, stall_wait.REG_KEY):
            try:
                stall_wait.scan(r.store, r.agent.name, task_id, r.mesh)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: stall scan failed: %s", r.agent.name, type(e).__name__)

    def wake_stall(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the other event waits)."""
        r = self.runner
        if a.mode != "work":
            return
        try:
            reg = stall_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or reg["reg_id"] != a.wait.get("stall_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        try:
            evidence = stall_wait.scan(r.store, a.agent, a.task_id, r.mesh)
        except Exception as e:                  # noqa: BLE001 - retry next tick, fail closed
            log.warning("%s: stall wake scan failed: %s", a.agent, type(e).__name__)
            return
        if (not evidence or evidence.get("reg_id") != reg_id
                or stall_wait.delivered(r.store, a.agent, a.task_id, reg_id)):
            return

        def still() -> bool:
            try:
                cur = stall_wait.registration(r.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == r.agent_id
                    and stall_wait.pending(r.store, a.agent, a.task_id, reg_id) is not None)
        event = stall_wait.event_text(evidence)
        if r.life.to_ready(a, marks={stall_wait.DELIVERED_KEY: reg_id, **runner_env.MET_WAKE_MARK.as_mark(a.id)},
                           expect="waiting", expect_wait=a.wait, validate=still,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="stall delivered")

    def lifecycle_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT lifecycle:`` may bind to, else None."""
        r = self.runner
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = lifecycle_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or lifecycle_wait.delivered(r.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def scan_lifecycle(self) -> None:
        """Advance every armed lifecycle registration of this agent, waiting or not: an event
        between arming and the declaration stays pending, never lost."""
        r = self.runner
        for task_id in r.store.marked(r.agent.name, lifecycle_wait.REG_KEY):
            try:
                lifecycle_wait.scan(r.store, r.agent.name, task_id)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: lifecycle scan failed: %s", r.agent.name, type(e).__name__)

    def wake_lifecycle(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the receipt wait)."""
        r = self.runner
        if a.mode != "work":
            return
        try:
            reg = lifecycle_wait.registration(r.store, a.agent, a.task_id)
        except ValueError:
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != r.agent_id
                or reg["reg_id"] != a.wait.get("lifecycle_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        evidence = lifecycle_wait.scan(r.store, a.agent, a.task_id)
        if (not evidence or evidence.get("reg_id") != reg_id
                or lifecycle_wait.delivered(r.store, a.agent, a.task_id, reg_id)):
            return

        def still() -> bool:
            # Same transaction as the wake: the registration must still be this generation and owner.
            try:
                cur = lifecycle_wait.registration(r.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == r.agent_id
                    and lifecycle_wait.pending(r.store, a.agent, a.task_id, reg_id) is not None)
        event = lifecycle_wait.event_text(evidence)
        if r.life.to_ready(a, marks={lifecycle_wait.DELIVERED_KEY: reg_id, **runner_env.MET_WAKE_MARK.as_mark(a.id)},
                           expect="waiting", expect_wait=a.wait, validate=still,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="lifecycle delivered")

    def wake_queue(self, a: Attempt, task: dict) -> None:
        # Queue demand never falls through to age/recheck/error-budget wakes.
        r = self.runner
        if a.mode != "work":
            return
        current_time = time.time()
        try:
            req = queue_wait.request(a.wait.get("queue_request"))
        except (ValueError, TypeError, KeyError):
            return
        if req["task_id"] != a.task_id:
            return
        pending = queue_wait.pending(r.store, a, req, r.agent_id)
        if pending is None or not queue_wait.stamp(current_time):
            return
        if current_time < pending["clock_watermark"]:
            return
        labels = task.get("labels")
        if (task.get("id") == a.task_id and r._still_ours(task, a.mode)
                and task.get("assignee_id") == r.agent_id
                and isinstance(labels, list) and all(isinstance(label, str) for label in labels)
                and "fleet-starvation-wake" not in labels):
            # Explicit public withdrawal, not evidence of queue recovery. Unknown
            # task/label shapes and a human/not-before hold cannot grant continuation.
            if (task.get("human_gate") is not False or task.get("completion_signal")
                    or task.get("checked_out_by") not in (None, "", r.agent_id)
                    or task.get("delegation_level") == "supervised"
                    or queue_wait.held(labels, r.cfg.hold_labels)):
                return
            # Our event horizon is cleanup metadata, not an external start gate.
            # _resume_one removes it through the existing guarded on_end path.
            if task.get("start_after") and not own_schedule(task["start_after"], a.wait):
                not_before = parse_time(task["start_after"])
                if not_before is None or not_before.timestamp() > current_time:
                    return
            pending["state"], pending["clock_watermark"] = "cancelled", current_time
            event = "The owner withdrew this queue request by removing fleet-starvation-wake; continue the task under its current instructions. Queue recovery was not asserted."
            if r.life.to_ready(a, marks={
                    queue_wait.key(req): json.dumps(pending),
                    queue_wait.consumed_key(r.agent_id, req["contract"]): "withdrawn"},
                    expect="waiting", expect_wait=a.wait,
                    wake_text=prompts.wake_prompt(task, event)):
                r.emit("wake", a, event="queue request explicitly withdrawn")
            return
        # Receipt reads are local and cheap. Source polling also detects new
        # demand without a receipt, but never retries Mesh each Runner tick.
        try:
            receipt = queue_wait.read_json(r.cfg.state_dir / "queue-wait-receipts.json")
        except (OSError, ValueError, TypeError):
            receipt = None
        checked = pending["source_checked_at"]
        if checked and current_time < checked + queue_wait.SOURCE_INTERVAL:
            return
        pending["clock_watermark"] = pending["source_checked_at"] = current_time
        # Write the attempt before I/O, including errors/429, so restart cannot
        # reset the bounded retry cadence. No mark writes on intervening ticks.
        r.store.mark(a.agent, a.task_id, queue_wait.key(req), json.dumps(pending))
        try:
            source = r._queue_source(task, current_time)
        except MeshError:
            return
        if source and req["contract"].get("mode") == "any":
            # An explicit `WAIT queue:` keeps its event meaning; a served wake leaves its residual.
            source = queue_wait.effective(r.store, a, r.agent_id, source)
        if source != req["contract"]:
            # A new machine demand supersedes this identity without waking an LLM.
            if source and source["observed_at"] > req["contract"]["observed_at"]:
                pending["state"] = "cancelled"
                replacement = queue_wait.new_request(a.task_id, source)
                wait = {k: v for k, v in a.wait.items() if k != "queue_delivery"}
                wait["queue_request"] = replacement
                mark = queue_wait.intent(a, replacement, r.agent_id, current_time)
                mark["source_checked_at"] = current_time
                r.store.update_with_marks(a, {queue_wait.key(req): json.dumps(pending),
                                              queue_wait.key(replacement): json.dumps(mark)},
                                          expect="waiting", expect_wait=a.wait, wait=wait)
            return
        finished = time.time()
        if (not queue_wait.stamp(finished) or finished < current_time
                or not queue_wait.available(
                    receipt, req, finished, queue_wait.published_manifest(r.store))):
            self._call("_first_move", self.first_move, a, task, req, pending, finished)
            return
        pending["state"], pending["clock_watermark"] = "complete", finished
        event = "fresh queue availability verified for the exact requested developers and projects"
        # Ready state IS the durable wake destination. Complete and effect share
        # a transaction, so restart cannot replay the effect-completion gap.

        def still_fresh():
            checked = time.time()
            return checked >= finished and queue_wait.available(
                receipt, req, checked, queue_wait.published_manifest(r.store))
        residual = queue_wait.residual_mark(r.agent_id, req, receipt)
        if r.life.to_ready(a, marks={queue_wait.key(req): json.dumps(pending),
                                     **runner_env.MET_WAKE_MARK.as_mark(a.id),
                    **residual,
                    queue_wait.consumed_key(r.agent_id, req["contract"]): "fulfilled",
                    queue_wait.delivered_key(r.agent_id, req["contract"]): "fulfilled",
                    queue_wait.FLOOR_KEY: queue_wait.raised_floor(
                        r.store, a.agent, a.task_id, req["contract"])},
                expect="waiting", expect_wait=a.wait,
                validate=still_fresh,
                wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event=event)

    def first_move(self, a: Attempt, task: dict, req: dict, pending: dict, current_time: float) -> None:
        """A new refill request is addressed to the lead, who must create the work the queue
        waits for: availability can never arrive before the lead's first turn. Exactly one
        owner turn per source identity, committed with its delivery mark; this wake is not
        fulfilment, the request stays pending for the actual todo/start."""
        r = self.runner
        owner = r.agent_id
        if queue_wait.delivered(r.store, a, owner, req["contract"]):
            return
        start_after = task.get("start_after")
        if start_after and not own_schedule(start_after, a.wait):
            not_before = parse_time(start_after)
            if not_before is None or not_before.timestamp() > current_time:
                return
        event = ("a new queue refill request addressed to you has not been acted on yet: create or "
                 "assign the work for the requested developers and projects now, then wait for it. "
                 "This turn is not a fulfilment, the request stays open until that work is actually available.")
        # READY + wake text is the outbox; the delivered mark rides in the wait and is
        # committed by the spawn, so a refused gate/cap/crash never consumes the first move.
        wait = dict(a.wait, queue_delivery={"key": queue_wait.delivered_key(owner, req["contract"]),
                                            "value": "delivered",
                                            "floor": queue_wait.raised_floor(
                                                r.store, a.agent, a.task_id, req["contract"])})
        if r.life.to_ready(a, marks={queue_wait.key(req): json.dumps(pending)},
                           expect="waiting", expect_wait=a.wait, wait=wait,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="queue refill first move")

    def reconcile_card_wait(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        """True holds this card WAIT for the tick: the formal dependency disagrees with the target the
        wait observes, or the edge set cannot be read. A newer wait replaces this one only through Mesh
        (a typed ``wait_for`` read when the turn settles); text in a comment is never owner intent."""
        r = self.runner
        return card_wait_reconcile.blocks_stale_observation(
            r.mesh.dependencies(a.task_id), a.task_id, a.wait.get("target"))

    def wake_removed_card_edge(self, a: Attempt, task: dict) -> bool:
        """A user deleted the blocks edge this card WAIT created: wake the same attempt once.

        Same attempt/session, no new spawn. Exactly-once by the waiting->ready CAS on
        the exact wait plus a per-edge mark; an unreadable edge set or a remaining
        unsatisfied blocker leaves the WAIT untouched."""
        r = self.runner
        if a.state != "waiting" or not a.wait.get("edge"):
            return False
        try:
            rows = r.mesh.dependencies(a.task_id)
        except MeshError:
            return False
        edge_id = card_wait_reconcile.removed_wait_edge(rows, a.wait, a.task_id)
        if not edge_id:
            return False
        key = "card_edge_removed:" + a.id + ":" + edge_id
        if r.store.mark(r.agent.name, a.task_id, key):
            return False
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        wait.pop("edge", None)
        event = (f"the blocking link to #{wait.get('target')} was removed by a user while that card is "
                 "still open: re-decide the next step of this work from the changed input "
                 "(the removal is neither approval nor completion of the target). First re-read the "
                 "card's current dependencies: if a blocking link to it exists again, wait on it again "
                 "instead of continuing")

        def still_removed():
            # Mesh may restore the link between the read above and this commit; the
            # read is stale then. Re-read inside the CAS transaction and fail closed
            # (WAIT, edge and dedup mark untouched) unless the edge is still provably gone.
            try:
                return card_wait_reconcile.removed_wait_edge(
                    r.mesh.dependencies(a.task_id), expected, a.task_id) == edge_id
            except MeshError:
                return False
        removed_mark = {}
        if wait.get("target"):
            removed_mark.update(runner_env.EDGE_REMOVED_PREFIX.subkey(f":{wait['target']}").as_mark(edge_id))
        if r.life.to_ready(a, marks={key: edge_id, **removed_mark}, expect="waiting", expect_wait=expected,
                           validate=still_removed,
                           wait=wait, wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="card edge removed")
        return True

    def wake_satisfied_card_edge(self, a: Attempt, task: dict) -> bool:
        """A typed verdict releases this wait independently of sibling blockers.
        For an unmet condition, only a confirmed terminal target ends the wait."""
        r = self.runner
        if a.state != "waiting" or not (a.wait.get("edge") or a.wait.get("observe_edge")):
            return False
        try:
            rows = r.mesh.dependencies(a.task_id)
        except MeshError:
            return False
        edge = card_wait_reconcile.typed_wait_edge(rows, a.wait, a.task_id)
        if not edge:
            return False
        key = f"card_edge_satisfied:{a.id}:{edge['id']}:{edge['condition']}"
        if r.store.mark(r.agent.name, a.task_id, key):
            return False
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        if edge["condition_satisfied"]:
            event = card_wait.legacy_edge_event(wait, edge)
        else:
            if edge.get("released_by"):
                return False                         # contradictory projection
            target = r._task(edge["depends_on_task_id"])
            if not target or target.get("id") != edge["depends_on_task_id"]:
                return False
            status = r.cats.category(target)
            if status not in ("done", "cancelled"):
                return False
            event = (f"card #{wait['target']} closed ({status}) with {edge['condition']} unconfirmed. "
                     "Read its closing comment and decide the next step.")

        def still_satisfied():
            try:
                again = card_wait_reconcile.typed_wait_edge(
                    r.mesh.dependencies(a.task_id), expected, a.task_id)
                return again == edge
            except MeshError:
                return False
        marks_out = {key: edge["id"]}
        if edge["condition_satisfied"]:
            marks_out.update(runner_env.MET_WAKE_MARK.as_mark(a.id))
        if r.life.to_ready(a, marks=marks_out, expect="waiting", expect_wait=expected,
                           validate=still_satisfied, wait=wait, wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event="card edge released", condition=edge["condition"])
        return True

    def wake_prep_generation(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        """next-action v1 (opt-in), for a task whose attempt already stands in a card WAIT: a NEW
        projection content (next_action.dispatched) that still says continue_prep wakes the same
        attempt once; a new generation with the recorded content only moves the mark. The
        selector never offers such a task (candidates() skips held attempts), so without this a
        generation change after the first prep would never reach the consumer. Same clearance
        and mark as the first prep; the edges stay open, nothing is released or satisfied here.
        It runs before the stale-observation guard (which holds every open typed edge)."""
        r = self.runner
        if (not getattr(r.agent, "next_action_prep", False) or a.state != "waiting"
                or a.wait.get("kind") != "card"):
            return False
        try:
            pairs = blocking_edges(r.mesh, r.cats, a.task_id)
            if not pairs:
                return False
            projection = r.mesh.next_action(a.task_id)
            generation, _why = next_action.clearance(a.task_id, [e for _b, e in pairs], projection)
        except MeshError:
            return False
        # a generation with the recorded content is not news (this wait re-declared with a new edge
        # id, a push or verdict on the blocker that releases nothing): dispatched() moves the mark
        if not generation or next_action.dispatched(r.store, r.agent.name, a.task_id, generation, projection):
            return False
        expected = copy.deepcopy(a.wait)
        event = (f"the next-action projection of this card has changed (generation {generation}): continue the "
                 "prep stage once; the open typed edges stay open and the final acceptance gates are not released")
        mark = next_action.mark_value(generation, a.id, projection)
        if r.life.to_ready(a, marks={next_action.MARK: mark}, expect="waiting", expect_wait=expected,
                           wait=copy.deepcopy(expected), wake_text=prompts.wake_prompt(task, event)):
            r.store.event(a.id, "next_action_prep", generation)
            r.emit("wake", a, event="next-action prep generation", generation=generation)
        return True

    def wake_budgeted(self, a: Attempt) -> None:
        """One WAIT observation under one shared deadline. A failed read leaves the wait, lease,
        checkpoint and auth hold as they were and is recorded with a safe cause; the next regular
        check runs again (no quarantine: a slow Mesh is not a fault of this attempt).

        Every way a waiting attempt leaves its wait runs through here (``_wake_one`` and the
        ``_wake_*`` observers it dispatches to), so this is where a Mesh wait it observed is resolved."""
        r = self.runner
        mesh_wait = str((a.wait or {}).get("mesh_wait_id") or "")
        met_before = self._marks().get_raw(runner_env.MET_WAKE_MARK, a.task_id) if mesh_wait else None
        try:
            self._call("_wake_observed", self.wake_observed, a)
        finally:
            if mesh_wait:
                try:
                    self._call("_resolve_left_wait", self.resolve_left_wait, a.id, mesh_wait, met_before)
                except Exception as e:               # noqa: BLE001 - bookkeeping never blocks a wake
                    log.warning("%s: #%s Mesh wait %s resolve skipped: %r", r.agent.name, a.task8, mesh_wait, e)

    def wake_observed(self, a: Attempt) -> None:
        r = self.runner
        cause = ""
        with observation_budget.observe(r.cfg.wake_budget_seconds) as obs:
            try:
                if a.wait.get("kind") == "shared_result" and r.cfg.shared_result_waits is not True:
                    # Check only the card lifecycle while the result observer is disabled.
                    if not r._maintenance_held(a):
                        self.retire_closed(a, r._task(a.task_id))
                else:
                    self._call("_wake_one", self.wake_one, a)
            except Exception as e:                       # noqa: BLE001 - classified below
                if not observation_budget.classify(e):
                    raise
                cause = observation_budget.describe(e, obs)
                log.warning("%s: wake #%s: %s", r.agent.name, a.task8, cause)
                r.store.event(a.id, "wake_read_failed", cause)
        if cause:
            self._call("_count_read_failure", self.count_read_failure, a, cause)
        else:
            self._call("_clear_read_failures", self.clear_read_failures, a)

    def read_failure_state(self, a: Attempt) -> dict:
        """The consecutive read failures of the attempt's current wait: memory first, then the durable
        mark (one store read per attempt and process), so a restart does not reset the count."""
        r = self.runner
        state = r._read_failures.get(a.id)
        if state is None:
            state = self._marks().get(READ_FAILURES_KEY, a.task_id)
            if state.get("attempt") != a.id:
                state = {}
            r._read_failures[a.id] = state
        return state

    def clear_read_failures(self, a: Attempt) -> None:
        r = self.runner
        if self._call("_read_failure_state", self.read_failure_state, a):
            r._read_failures[a.id] = {}
            self._marks().clear(READ_FAILURES_KEY, a.task_id)

    def count_read_failure(self, a: Attempt, cause: str) -> None:
        """One more failed check of the wait in a row. At ``WAKE_READ_FAILURES`` spanning at least
        ``WAKE_READ_FAILURE_SPAN`` the owner is woken with the cause, once per wait: the target is
        UNKNOWN, not done, so the owner checks it and declares the next step."""
        r = self.runner
        stored = r.store.get(a.id)
        if stored is None or stored.state != "waiting":
            return
        if alert_resolved_wait.armed(stored.wait):
            return  # Observability errors never consume or satisfy a signed alert wait.
        if stored.wait.get("kind") == "result" and stored.wait.get("result_cancel_request"):
            # After an ambiguous resolve, only the terminal receipt can resume this attempt.
            return
        generation = wait_generation(stored.wait or {})
        state = self._call("_read_failure_state", self.read_failure_state, stored)
        if state.get("generation") != generation:
            state = {"attempt": stored.id, "generation": generation, "n": 0, "first": store_mod.now().isoformat()}
        state["n"] = int(state.get("n", 0) or 0) + 1
        r._read_failures[stored.id] = state
        mark_store = self._marks()
        mark_store.set(READ_FAILURES_KEY, state, stored.task_id)
        first = parse_time(state.get("first")) or store_mod.now()
        span = store_mod.now() - first
        if state["n"] < self._const("WAKE_READ_FAILURES") or span < self._const("WAKE_READ_FAILURE_SPAN"):
            return
        wait = copy.deepcopy(stored.wait or {})
        ref = f"{wait.get('kind') or ''} {wait.get('target') or wait.get('handle') or ''}".strip()
        event = (f"the check of your wait ({ref}) failed {state['n']} times in a row over "
                 f"{span.total_seconds() / 3600:.1f}h, last: {cause}. Its target is UNKNOWN (unread, not done): "
                 "check it yourself and declare the next step, or the same wait again if it still applies")
        try:
            self._call("_end_on_wake", self.end_on_wake, stored, wait, f"woken: {event[:120]}")
        except Exception as e:                   # noqa: BLE001 - the channel may be the broken part
            log.warning("%s: #%s wait cleanup after read failures skipped: %r", r.agent.name, stored.task8, e)
        stub = {"id": stored.task_id, "title": stored.title}
        if r.life.to_ready(stored, marks={}, expect="waiting", expect_wait=stored.wait, wait=wait,
                           wake_text=prompts.wake_prompt(stub, event)):
            r._read_failures[stored.id] = {}
            mark_store.clear(READ_FAILURES_KEY, stored.task_id)
            r.store.event(stored.id, "wake_read_failures_woke", str(state["n"]))
            r.emit("wake", stored, event=event[:200])
            log.info("%s: #%s woke: %s", r.agent.name, stored.task8, event[:200])

    def resolve_left_wait(self, attempt_id: str, wait_id: str, met_before: tuple[str, str] | None) -> None:
        """The attempt observed Mesh wait ``wait_id``; if it no longer does (woken, superseded, ended because
        the card left the lane), tell Mesh: ``met`` when the awaited event arrived, ``cancelled`` otherwise.
        The event arrived when this very observation marked the wake met (``met_wake``) and the wait was not
        superseded by the agent's own NEXT. Mesh would end the wait anyway when the next outcome replaces it
        or the card closes; resolving it now keeps the card's runtime state honest in between."""
        r = self.runner
        current = r.store.get(attempt_id)
        if current and (current.wait or {}).get("kind") == "shared_result":
            # This protocol seals only with a durable claim. Generic met/cancel
            # writes cannot assert proof or substitute for its cancellation API.
            return
        if current is None or (current.state == "waiting"
                               and str((current.wait or {}).get("mesh_wait_id") or "") == wait_id):
            return                                # still observed (or a read failed): nothing ended
        met_after = self._marks().get_raw(runner_env.MET_WAKE_MARK, current.task_id)
        met = (current.state == "ready" and met_after is not None and met_after[0] == attempt_id
               and met_after != met_before and not (current.wait or {}).get("superseded"))
        cause = (prompts.wake_event(current.wake_text) if current.state == "ready" else current.note) or (
            f"the attempt is {current.state}")
        self._call("_queue_wait_resolve", self.queue_wait_resolve, current, wait_id,
                   "met" if met else "cancelled", cause)

    def queue_wait_resolve(self, a: Attempt, wait_id: str, resolution: str, cause: str) -> None:
        """Record the resolve durably, then send it. Best effort: it never blocks the wake it follows."""
        mark_store = self._marks()
        if mark_store.get(WAIT_RESOLVED_KEY, a.task_id) == wait_id:
            return
        pending = {"attempt": a.id, "wait": wait_id, "resolution": resolution,
                   "cause": " ".join(cause.split())[:200], "tries": 0}
        mark_store.set(WAIT_RESOLVE_KEY, pending, a.task_id)
        self._call("_send_wait_resolve", self.send_wait_resolve, a.task_id, pending)

    @staticmethod
    def wait_resolve_record(raw: str | None) -> dict | None:
        """The pending resolve stored under ``WAIT_RESOLVE``, or None when it is missing or malformed.
        ``_queue_wait_resolve`` writes every field, so each is required: a non-empty text ``wait``, a
        ``met``/``cancelled`` ``resolution``, a text ``attempt`` and ``cause``, and non-negative integer
        ``tries``. A field absent, null or of another type makes the whole record malformed; a
        malformed record is never sent as it is."""
        try:
            pending = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            return None
        if not isinstance(pending, dict):
            return None
        tries = pending.get("tries")
        if (not isinstance(pending.get("wait"), str) or not pending["wait"]
                or pending.get("resolution") not in ("met", "cancelled")
                or not all(isinstance(pending.get(k), str) for k in ("attempt", "cause"))
                or isinstance(tries, bool) or not isinstance(tries, int) or tries < 0):
            return None
        return pending

    def retry_wait_resolves(self) -> None:
        """Resend resolves a transient failure left pending (``WAIT_RESOLVE_TRIES`` sends in all). A
        malformed record is dropped; a server-observed wait's resume rebuilds its own."""
        mark_store = self._marks()
        for task_id in mark_store.marked_tasks(WAIT_RESOLVE_KEY):
            raw = mark_store.get_raw(WAIT_RESOLVE_KEY, task_id)
            pending = self._call("_wait_resolve_record", self.wait_resolve_record, raw[0] if raw else None)
            if pending is None:
                mark_store.clear(WAIT_RESOLVE_KEY, task_id)
                continue
            self._call("_send_wait_resolve", self.send_wait_resolve, task_id, pending)

    def settle_wait_resolve(self, a: Attempt, wait_id: str) -> bool:
        """True once Mesh wait ``wait_id`` has a final resolve (``WAIT_RESOLVED``: sent, already ended
        by Mesh, met on its receipt, or given up after ``WAIT_RESOLVE_TRIES``). Until then the resume
        of a server-observed wait keeps its edge (``_end_on_wake``): its removal would end the wait as
        ``invalid`` first. One more try is sent here; a record that is missing, malformed in any field
        (``_wait_resolve_record``) or another wait's is rebuilt for this wait as ``cancelled`` (a held
        server-observed wake is never met), so the budget always runs out and the edge is never held
        for good."""
        if not wait_id:
            return True
        mark_store = self._marks()
        if mark_store.get(WAIT_RESOLVED_KEY, a.task_id) == wait_id:
            return True
        raw = mark_store.get_raw(WAIT_RESOLVE_KEY, a.task_id)
        pending = self._call("_wait_resolve_record", self.wait_resolve_record, raw[0] if raw else None)
        if pending is None or pending["wait"] != wait_id:
            cause = prompts.wake_event(a.wake_text) or "the runner stopped observing it"
            pending = {"attempt": a.id, "wait": wait_id, "resolution": "cancelled",
                       "cause": " ".join(cause.split())[:200], "tries": 0}
            mark_store.set(WAIT_RESOLVE_KEY, pending, a.task_id)
        self._call("_send_wait_resolve", self.send_wait_resolve, a.task_id, pending)
        return mark_store.get(WAIT_RESOLVED_KEY, a.task_id) == wait_id

    def send_wait_resolve(self, task_id: str, pending: dict) -> None:
        """One ``POST /tasks/:id/waits/:wait_id/resolve``. Success, 404 (no such wait) and 409 (the wait
        already ended otherwise) are final; anything else, an unexpected exception included, counts as
        one try and stays pending until the tries are spent, so a pending resolve always ends. A
        failure is logged and recorded as an ``mesh_wait_resolve_failed`` event once per wait."""
        r = self.runner
        mark_store = self._marks()
        wait_id, attempt_id = str(pending["wait"]), str(pending.get("attempt") or "")
        sent = pending.get("tries")
        tries = (sent if isinstance(sent, int) and not isinstance(sent, bool) and sent > 0 else 0) + 1
        try:
            r.mesh.resolve_wait(task_id, wait_id, str(pending.get("resolution") or "cancelled"),
                                str(pending.get("cause") or "") or "the runner stopped observing it")
            error = None
        except MeshError as e:
            error = e
        except Exception as e:                   # noqa: BLE001 - transport outside MeshClient, or a bug: one try
            error = MeshError(0, f"{type(e).__name__}: {str(e)[:200]}")
        final = error is None or error.status in (404, 409) or tries >= self._const("WAIT_RESOLVE_TRIES")
        if error is not None and tries == 1:
            detail = {"wait": wait_id, "resolution": pending.get("resolution"), "status": error.status,
                      "final": final}
            if attempt_id:
                r.store.event(attempt_id, "mesh_wait_resolve_failed", json.dumps(detail))
            log.warning("%s: #%s resolving Mesh wait %s failed: %s%s", r.agent.name, task_id[:8], wait_id,
                        error, "" if final else "; retried on the next ticks")
        if not final:
            mark_store.set(WAIT_RESOLVE_KEY, {**pending, "tries": tries}, task_id)
            return
        mark_store.clear(WAIT_RESOLVE_KEY, task_id)
        mark_store.set(WAIT_RESOLVED_KEY, wait_id, task_id)
        if error is None:
            if attempt_id:
                r.store.event(attempt_id, "mesh_wait_resolved", f"{wait_id}:{pending.get('resolution')}")
            r.emit("mesh_wait_resolved", None, task=task_id, wait=wait_id, resolution=pending.get("resolution"))
        elif tries > 1:
            log.warning("%s: #%s resolving Mesh wait %s: given up after %d tries (%s)", r.agent.name,
                        task_id[:8], wait_id, tries, error)

    def wake_native(self, a: Attempt, task: dict) -> None:
        r = self.runner
        with native_result_config.paths(r.cfg) as native:
            # No generic comment, own NEXT, cycle or age observer on this predicate.
            if a.wait.get("native_delivery_failed"):
                return  # explicit integration repair, never an automatic agent-turn retry
            expected = copy.deepcopy(a.wait)
            wait = copy.deepcopy(expected)
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                ledger = native_result_wait.Ledger(native.journal)
                packet = native_result_wait.observe(ledger, wait.get("target"),
                    dataclasses.asdict(a), task, r.agent_id,
                    channels=native.channels)
            except (native_result_wait.Refused, OSError) as exc:
                blocked = {"owner": r.agent_id, "reason": str(exc)[:512]}
                if wait.get("native_integration_blocked") != blocked:
                    wait["native_integration_blocked"] = blocked
                    if r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait):
                        r.emit("native_integration_blocked", a, **blocked)
                return
            wait.pop("native_integration_blocked", None)
            if packet is not None:
                key = "native_delivery:" + packet["registration"]
                prior = r.store.mark(r.agent.name, a.task_id, key)
                if not prior or prior[0] != packet["event"]:
                    wait["native_packet"] = packet
                    # READY, pending prompt and duplicate-suppression mark are one
                    # normal Store CAS. Source/outbox cursor remains UNACKNOWLEDGED.
                    if r.life.to_ready(a, marks={key: packet["event"]},
                            expect="waiting", expect_wait=expected, wait=wait,
                            wake_text=prompts.wake_prompt(task, native_result_wait.wake_text(packet))):
                        r.emit("wake", a, event="native:" + packet["event"])
                    return
            if wait != expected:
                r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait)

    def hold_native(self, a: Attempt, reason: str) -> None:
        r = self.runner
        wait = copy.deepcopy(a.wait)
        packet = wait.get("native_packet") or (wait.get("native_grant") or {}).get("packet")
        if not packet:
            raise RuntimeError("native delivery hold has no durable packet")
        blocked = {"owner": r.agent_id, "reason": reason[:512]}
        wait.update(kind="native", target=packet["registration"], until="",
                    native_delivery_failed=blocked)
        # Persist failure grounds before the normal controller release path.
        if not r.store.update_with_marks(a, {}, expect=a.state, expect_wait=a.wait,
                wait=wait, note="native transport integration blocked"):
            return
        r.emit("native_delivery_failed", a, **blocked)
        r._comment(a.task_id, "[runner] Native transport integration blocked; "
            + "owner=" + r.agent_id + " registration=" + packet["registration"]
            + " event=" + packet["event"] + ". Reason: " + blocked["reason"]
            + ". Pending transport cursor retained; no timer or automatic agent-turn retry. "
            + "Repair/rebind the native delivery before rearming its wait.", key=f"native-held|{a.id}|{a.turns}")
        r._release_gate(a, "native-integration-held")
        r._release_checkout(a)
        r.life.to_waiting(a, pid=0, stamp="", wake_text="")

    def settle_native(self, a: Attempt, task: dict) -> bool:
        r = self.runner
        with native_result_config.paths(r.cfg) as native:
            grant = (a.wait or {}).get("native_grant")
            if not grant:
                return True
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                ledger = native_result_wait.Ledger(native.journal)
                result = native_result_resume.consume(ledger, grant,
                    dataclasses.asdict(a), task, r.agent_id)
            except (native_result_wait.Refused, OSError) as exc:
                self._call("_hold_native", self.hold_native, a, str(exc))
                return False
            if result["ack"] is None:
                if result["grant"]["source"]["cursor"] != grant["source"]["cursor"]:
                    # Bounded file scan continuation at settle; no new child turn.
                    wait = copy.deepcopy(a.wait)
                    wait["native_grant"] = result["grant"]
                    r.store.update_with_marks(a, {}, expect="running", expect_wait=a.wait, wait=wait)
                else:
                    self._call("_hold_native", self.hold_native, a,
                               "receiver turn ended without source-proven consumption ACK")
                return False
            packet = grant["packet"]
            receipt = {"registration": packet["registration"], "event": packet["event"],
                       "registered_receiver": packet["receiver"], "resumed_receiver": grant["receiver"],
                       "source": result["grant"]["source"], "ack": result["ack"]}
            wait = copy.deepcopy(a.wait)
            wait.pop("native_grant", None)
            wait.pop("native_packet", None)
            # Ledger ACK precedes Store receipt. A crash between them repeats the
            # source-proven ACK idempotently, without another receiver launch.
            if not r.store.update_with_marks(a,
                    {"native_ack:" + packet["registration"]: json.dumps(receipt, sort_keys=True)},
                    expect="running", expect_wait=a.wait, wait=wait):
                return False
            r.emit("native_ack", a, registration=packet["registration"],
                   event=packet["event"], duplicate=result["ack"]["duplicate"])
            return True

    def native_rebind_request(self, request: dict) -> str:
        r = self.runner
        with native_result_config.paths(r.cfg) as native:
            native_result_rebind.validate(request, r.agent.name)
            a = r.store.get(request["attempt"])
            if a is None or a.agent != r.agent.name or a.task_id != request["task"]:
                return "rejected_identity"
            key = "native_rebind:" + request["request_id"]
            prior = r.store.mark(a.agent, a.task_id, key)
            if prior:
                return "applied" if json.loads(prior[0])["request"] == request else "rejected_request_reuse"
            if request["expires"] <= int(time.time()):
                return "expired"
            if r._maintenance_held(a):
                return "rejected_maintenance_hold"
            task = r._task(a.task_id)  # fresh Mesh read; never comment/age-derived authority
            if not r._still_ours(task, a.mode):
                return "rejected_ownership"
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                wait, audit = native_result_rebind.plan(
                    native_result_wait.Ledger(native.journal), request,
                    dataclasses.asdict(a), task, r.agent_id,
                    channels=native.channels)
            except (ValueError, OSError, TypeError, KeyError):
                return "rejected_native_rebind_fence"
            expected = copy.deepcopy(a.wait)

            def same_receiver():
                current = r.store.get(a.id)
                return bool(current and current.agent == r.agent.name
                            and current.task_id == request["task"]
                            and current.session_id == request["session"]
                            and not current.checkout and not current.pid)
            if not r.life.to_waiting(a, marks={key: json.dumps(audit, sort_keys=True)},
                    expect=a.state, expect_wait=expected, validate=same_receiver,
                    wait=wait, wake_text="", note="explicit native rebind"):
                return "rejected_cas"
            r.emit("native_rebind", a, request_id=request["request_id"],
                   registration=request["registration"], old_registration=request["old_registration"])
            return "applied"

    def reject_quota_time_wait(self, a: Attempt, task: dict) -> None:
        """Remove only this attempt's obsolete quota schedule; ordinary admission still applies."""
        self._call("_end_time_wait", self.end_time_wait, a, task, QUOTA_TIME_WAIT_GUIDANCE,
                   why="quota time WAIT rejected", flag="quota_wait_rejected", event="quota_time_wait_rejected")

    def end_time_wait(self, a: Attempt, task: dict, guidance: str, *, why: str, flag: str, event: str) -> None:
        """End this attempt's time wait and resume the same session with ``guidance``: only the
        runner's own schedule of that wait goes (another author's start_after and the gates stay), and
        nothing is counted against the card."""
        r = self.runner
        expected = copy.deepcopy(a.wait)
        current = r.store.get(a.id)
        if (not current or current.agent != r.agent.name or current.task_id != a.task_id
                or current.state != a.state or current.wait != expected):
            return
        wait = copy.deepcopy(expected)
        r.effects.on_end(a, wait, why, close_request=False)
        for key in ("kind", "until", "external_time", "line", "note"):
            wait.pop(key, None)
        wait[flag] = True
        if r.life.to_ready(a, marks={}, expect=a.state, expect_wait=expected,
                           wait=wait, wake_text=prompts.wake_prompt(task, guidance)):
            r.store.event(a.id, event)
            r._open_mr_checked.pop(a.id, None)

    def open_mr_time_wait(self, task: dict, link_count_fresh: bool = False) -> str:
        """The refusal of a time WAIT on ``task`` while one of its merge requests is open
        (``open_mr_time_wait_guidance``); '' accepts the wait.

        Mesh's links name the candidates: every merge request link Mesh does not hold as merged or
        closed (its sync can be hours old either way). The forge decides: only a merge request it reads
        as opened refuses. What cannot be read (the links, the forge, a link on another host, no forge
        observer at all) accepts the timer and is logged: an outage must not turn a valid external
        schedule into a correction. ``link_count_fresh``: ``task`` was just read, so its
        ``vcs_link_count`` of 0 means no links and nothing is read; a task read when the turn started
        may predate the merge request the turn opened."""
        r = self.runner
        tid = str(task.get("id") or "")
        if link_count_fresh and task.get("vcs_link_count") == 0:
            return ""
        try:
            links = r.mesh.vcs_links(tid)
        except Exception as e:  # noqa: BLE001 - fail-open: the timer is accepted, the reason logged
            log.info("%s: #%s time WAIT accepted: merge request links unreadable (%s)", r.agent.name, tid[:8], e)
            return ""
        candidates = [link for link in links if isinstance(link, dict)
                      and str(link.get("link_type") or "pr") not in ("commit", "branch", "reference")
                      and str(link.get("status") or "").lower() not in ("merged", "closed")]
        targets = []
        for link in candidates:
            url = str(link.get("url") or "")
            ref = gitlab_mr_targets([link], r.gitlab.base_url) if r.gitlab else []
            github = runner_env.GITHUB_PR_URL.match(url)
            if ref:
                targets.append(ref[0])
            elif github and r.gitlab:
                targets.append(f"github:{github[1]}!{github[2]}")
            elif GITLAB_MR_URL.match(url) or github:
                log.info("%s: #%s time WAIT accepted for %s: no forge observer reads it", r.agent.name,
                         tid[:8], url[:200])
        reads = GitLabReads(r) if targets else None
        open_mrs = []
        for target in targets:
            try:
                mr = reads.get_mr(target)
                if not isinstance(mr, dict):
                    raise ValueError("merge request unreadable")
            except Exception as e:  # noqa: BLE001 - fail-open, as above (GitLabDown, TargetUnreadable, ...)
                log.info("%s: #%s time WAIT accepted for %s: the forge cannot be read now (%s)", r.agent.name,
                         tid[:8], target, type(e).__name__)
                continue
            if str(mr.get("state") or "") != "opened":
                continue
            head = mr.get("head_pipeline") if isinstance(mr.get("head_pipeline"), dict) else {}
            open_mrs.append({"target": target, "sha": str(mr.get("sha") or head.get("sha") or ""),
                             "pipeline_id": head.get("id"), "pipeline_status": str(head.get("status") or "")})
        return open_mr_time_wait_guidance(open_mrs) if open_mrs else ""

    def persisted_open_mr_refusal(self, a: Attempt, task: dict) -> str:
        """``_open_mr_time_wait`` for a time wait already sleeping (declared before this rule, or before
        its card's merge request was opened), at most once per ``OPEN_MR_RECHECK_SECONDS``."""
        r = self.runner
        mono = time.monotonic()
        if mono < r._open_mr_checked.get(a.id, 0.0):
            return ""
        if len(r._open_mr_checked) > 512:
            r._open_mr_checked = {k: v for k, v in r._open_mr_checked.items() if v > mono}
        r._open_mr_checked[a.id] = mono + runner_env.OPEN_MR_RECHECK_SECONDS
        return self._call("_open_mr_time_wait", self.open_mr_time_wait, task, link_count_fresh=True)

    def wake_server_card(self, a: Attempt, task: dict) -> None:
        # The source receipt is authoritative for the TARGET's event. Never fall through to legacy
        # edge/target readers (the target may sit in a workspace this lane's key cannot read),
        # including when this read fails.
        r = self.runner
        expected = copy.deepcopy(a.wait)
        receipt = r.mesh.wait_receipt(a.task_id, expected["mesh_wait_id"])
        try:
            met, event = card_wait.receipt_event(expected, receipt, a.task_id, r.agent_id)
        except ValueError as exc:
            r.store.event(a.id, "wake_receipt_invalid", str(exc))
            return
        if not event:
            # Pending receipt: the target event stays held, exactly as an open typed edge holds it on a
            # runner-observed wait. What happens on this card itself (an @-mention, a question
            # delivered here by ask_agent, a person) and a wait cycle read from the runner's own store
            # are news for this agent; Mesh never resolves the receipt on them (seen: a server-observed
            # wait slept through a person's question on its own card while the target stayed open).
            wait = copy.deepcopy(expected)
            wait.pop("card_comment_observation", None)
            cycle = self._call("_wait_cycle", self.wait_cycle, a, wait)
            self._call("_wake_held_card", self.wake_held_card, a, task, expected, wait, cycle or own_card_comment_event(
                r.mesh.comments(a.task_id), wait, r.agent_id, store_mod.now(), comment_wake=r.cfg.comment_wake,
                agent_name=r.own_handles, always_from=r.cfg.comment_wake_always_from),
                wait.get("cycle_told") if cycle else None)
            return
        marks_out = runner_env.MET_WAKE_MARK.as_mark(a.id) if met else {}
        if r.life.to_ready(a, marks=marks_out, expect="waiting", expect_wait=expected,
                           wait=copy.deepcopy(expected), wake_text=prompts.wake_prompt(task, event)):
            self._marks().set(WAIT_RESOLVED_KEY, expected["mesh_wait_id"], a.task_id)
            r.emit("wake", a, event=event)

    def wake_neurohub_result(self, a: Attempt, task: dict) -> None:
        """An operator can resume a paid answer. Recover legacy waits with verified empty responses."""
        r = self.runner
        reason = op_resolve.read(r.cfg.state_dir, a.id)
        if reason:
            event = "operator resumed the NeuroHub result: " + reason
        elif a.log_path and not a.wait.get("answer_checked"):
            result = r.adapter_for(a.harness).parse(Path(a.log_path))
            if not (result.finished and not result.is_error and neurohub.no_provider_answer(result)):
                r.store.update_with_marks(a, {}, expect="waiting", expect_wait=a.wait,
                                          wait={**a.wait, "answer_checked": True})
                return
            event = "the previous NeuroHub turn returned no answer. Check the provider error before continuing."
        else:
            return
        if r.life.to_ready(a, marks={}, expect="waiting", expect_wait=a.wait, wait={},
                           wake_text=prompts.wake_prompt(task, event)):
            if reason:
                op_resolve.consume(r.cfg.state_dir, a.id)
            r.store.event(a.id, "neurohub_result_resumed", event)
            r.emit("wake", a, event="neurohub result resumed")

    def wake_one(self, a: Attempt) -> None:
        r = self.runner
        if r._maintenance_held(a):
            return                           # WAIT stays exactly as declared until the owner finishes
        shared = a.wait.get("kind") == "shared_result"
        if shared and (r.cfg.shared_result_waits is not True or not shared_result_wait.current(r, a, a.wait)):
            return
        if a.wait.get("kind") == "result" and not named_result_wait.current(r, a, a.wait):
            return
        task = r._task(a.task_id)
        if self.retire_closed(a, task):
            return
        review_merge = None
        if not r._still_ours(task, a.mode):
            merge = r._coord("merge")
            author_in_review = merge.author_in_review(a, task)
            if author_in_review and (post_merge := merge.post_merge_receipt(a)):
                task = merge.restore_author_work(a, task, post_merge)
                if task is None:
                    return
            elif author_in_review and merge.author_merge_wait(a):
                # The merge webhook can put the card in review before this observer sees the merge.
                # Only a confirmed merge may leave the wait on this path.
                if r.gitlab is None:
                    return
                try:
                    mr = r.gitlab.get_mr(a.wait["target"])
                except Exception as exc:         # GitLab transport or an unreadable target
                    r.store.event(a.id, "post_merge_read_failed", type(exc).__name__)
                    return
                state = mr.get("state") if isinstance(mr, dict) else None
                if state == "merged":
                    review_merge = mr
                elif state not in ("opened", "closed") or merge.merge_review_webhook(a, a.wait):
                    return
            if review_merge is None and not r._still_ours(task, a.mode):
                queue_wait.cancel(r.store, a)
                r._note_ownership_loss(a, task)
                r._finish(a, "completed", "task left the agent while waiting")
                return
        if shared:
            shared_result_wait.observe(r, a, task)
            return                           # no comments, card edges, time or legacy fallback
        if quota_time_wait(a.wait):
            self._call("_reject_quota_time_wait", self.reject_quota_time_wait, a, task)
            return
        if a.mode == "work" and a.wait.get("kind") == "time" and (
                refusal := self._call("_persisted_open_mr_refusal", self.persisted_open_mr_refusal, a, task)):
            self._call("_end_time_wait", self.end_time_wait, a, task, refusal,
                       why="time WAIT on an open merge request ended",
                       flag="open_mr_time_wait_rejected", event="open_mr_time_wait_rejected")
            return
        if a.wait.get("kind") == "card" and a.wait.get("server_observed") is True:
            self._call("_wake_server_card", self.wake_server_card, a, task)
            return
        if a.wait.get("kind") == "result":
            named_result_wait.observe(r, a, task)
            return
        if a.wait.get("kind") == "neurohub-result":
            self.wake_neurohub_result(a, task)
            return
        if a.wait.get("kind") == "ops-review":
            # Retired observer: preserve any legacy wait without a generic comment/time wake.
            return
        if a.wait.get("kind") == "native":
            self._call("_wake_native", self.wake_native, a, task)
            return
        if alert_resolved_wait.armed(a.wait):
            alert_resolved_wait.observe(r, a, task)
            return
        comments = None
        # An open typed edge (or an edge set that cannot be read) holds the TARGET's event only: no
        # "target closed/shipped" and no edge wake while it stands. A comment on this card that may
        # wake it (an @-mention, a question delivered here, a person) and a wait cycle are news for
        # this agent and are still checked below (seen: a typed card wait slept through the question
        # its target's owner asked on it, and both sides waited on each other).
        target_held = False
        if a.mode == "work" and a.wait.get("kind") == "card":
            comments = r.mesh.comments(a.task_id)
            if self._call("_wake_prep_generation", self.wake_prep_generation, a, task, comments):
                return
            target_held = self._call("_reconcile_card_wait", self.reconcile_card_wait, a, task, comments)
            if not target_held and self._call("_wake_removed_card_edge", self.wake_removed_card_edge, a, task):
                return
            # A sibling blocker holds the generic observer, not this exact edge's verdict.
            if self._call("_wake_satisfied_card_edge", self.wake_satisfied_card_edge, a, task):
                return
        if a.mode == "work" and a.wait.get("kind") == "time":
            try:
                source = r._queue_source(task, time.time())
            except MeshError:
                return
            if source and not queue_wait.consumed(r.store, a, r.agent_id, source):
                # The source changes the predicate, not the owner's existing
                # not-before time. Do not unschedule it via on_end or fall into
                # a legacy timer/comment wake while that gate is still future.
                checked = time.time()
                for value in (a.wait.get("until"), task.get("start_after")):
                    if value:
                        until = parse_time(value)
                        if until is None or until.timestamp() > checked:
                            return
                req = queue_wait.new_request(a.task_id, source)
                wait = dict(a.wait, kind="queue", until="", queue_request=req)
                mark = queue_wait.intent(a, req, r.agent_id, time.time())
                # Adopt an already parked typed refill without spending a turn.
                r.effects.on_end(a, wait, "queue WAIT adopted", close_request=False)
                r.store.update_with_marks(a, {queue_wait.key(req): json.dumps(mark)},
                                          expect="waiting", expect_wait=a.wait, wait=wait)
                return
        if a.wait.get("kind") == "queue":
            self._call("_wake_queue", self.wake_queue, a, task)
            return
        if a.wait.get("kind") == "receipt":
            self._call("_wake_registered_on_address", self.wake_registered_on_address, a, task)
            return
        registered = {"gmail": getattr(r, "_wake_gmail", self.wake_gmail),
                      "lifecycle": getattr(r, "_wake_lifecycle", self.wake_lifecycle),
                      "recovery": getattr(r, "_wake_recovery", self.wake_recovery)}.get(a.wait.get("kind"))
        if registered is not None:
            registered(a, task)                # the registration's own event first: it carries the ack
            if a.state == "waiting":
                self._call("_wake_registered_on_address", self.wake_registered_on_address, a, task)
            return
        if a.wait.get("kind") == "stall":
            self._call("_wake_stall", self.wake_stall, a, task)      # its own predicate only: never the generic NEXT/comment path
            return
        # Observers mutate nested seen state. Keep both the live attempt and
        # its CAS baseline isolated from the working observation/effects copy.
        expected_wait = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected_wait)
        wait.pop("ci_observation", None)
        wait.pop("ci_action_observation", None)
        wait.pop("card_comment_observation", None)
        wait.pop("acp_routing_verdict", None)
        merge_event = ""
        if review_merge is not None:
            merge_event = merge.merged_event(a, wait, review_merge)
            if not merge_event:
                # The GitLab observation alone cannot authorize an unbound checkout.
                if wait != expected_wait:
                    r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected_wait, wait=wait)
                return
        self._call("_classify_person_ask", self.classify_person_ask, wait)
        cycle = "" if merge_event else self._call("_wait_cycle", self.wait_cycle, a, wait)
        cycle_sig = wait.get("cycle_told") if cycle else None
        if target_held:
            self._call("_wake_held_card", self.wake_held_card, a, task, expected_wait, wait,
                       cycle or own_card_comment_event(
                           comments, wait, r.agent_id, store_mod.now(), comment_wake=r.cfg.comment_wake,
                           agent_name=r.own_handles, always_from=r.cfg.comment_wake_always_from), cycle_sig)
            return
        # A persisted blocking attempt is excluded from new candidates. Deliver the
        # live ask owner's pending decision here; resume claims its one-turn ledger.
        # This is no human answer: retain the ask and never mark the wait as met.
        owner_decision = (r._gate_decision_for(task)
                          if a.mode == "work" and wait.get("kind") == "blocking" else "")
        owner_event = f"pending owner decision {owner_decision}; human gate remains active" if owner_decision else ""
        event = merge_event or owner_event or cycle
        returned_ask = None
        if not event:
            if wait.get("kind") == "merge":
                event = self._call(
                    "_merge_event",
                    lambda att, w: r._coord("merge").merge_event(att, w),
                    a, wait,
                )
            else:
                if comments is None:
                    comments = r.mesh.comments(a.task_id)
                event = acp_lifecycle.review_wake(r, a, task, wait, comments)
                if not event:
                    event = wake_mod.check(
                        r.mesh, r.cats, r.gitlab, task, wait, r.agent_id, comments, store_mod.now(),
                        max_wait=dt.timedelta(hours=r.cfg.max_wait_hours),
                        first_recheck=dt.timedelta(hours=r.cfg.wait_first_recheck_hours),
                        delivery_reader=lambda key: self._call("_ci_delivered", self.ci_delivered, a.task_id, key),
                        allow_action_required=True, comment_wake=r.cfg.comment_wake, agent_name=r.own_handles,
                        comment_wake_always_from=r.cfg.comment_wake_always_from,
                        decision_wake=r.agent.decision_wake or r.cfg.decision_wake, merge_gate=r.merge_enabled,
                        foreign_mr=lambda target, row: self._call("_foreign_mr_card", self.foreign_mr_card, a, row, target))
                if not event:
                    returned_ask = human_gate_return.observe(r, a, task, wait, comments)
                    if returned_ask:
                        marker, comment = returned_ask
                        wait[human_gate_return.MARK] = marker
                        event = f"Blocking question returned to its owner; human gate remains active: {comment['body'][:300]}"
        negative = wait.pop("negative_observation", None)   # telemetry only, never persisted
        if wait.get("integration_blocked") and not expected_wait.get("integration_blocked"):
            r._comment(a.task_id, "⚠️ Integration blocked: GitLab observer unavailable. "
                       f"The `{wait.get('kind')}:{wait.get('target')}` event wait and baseline "
                       "are retained without a timer/start_after. Restore the observer or "
                       "route the integration repair to its owner.", key=f"gitlab-observer-blocked|{a.id}|{a.turns}")
        met = wait.pop("met", False)
        card_delivery = wait.pop("card_comment_observation", {})
        if met and not card_delivery:
            # the awaited thing happened: whatever the agent declares next is the next step of
            # the work, not churn (counted by daily_step_budget, not daily_wait_budget)
            self._marks().set(runner_env.MET_WAKE_MARK, a.id, a.task_id)   # bound to this attempt
        if wait.pop("recheck_due", False):
            # the agent re-declares the same wait after a re-check: that is not churn, it does
            # not count against the daily wait budget, and later re-checks come less often
            self._marks().set(runner_env.RECHECK_WAKE_MARK,
                              f"{a.id}:{int(wait.get('rechecks', 0) or 0) + 1}", a.task_id)   # bound to this attempt
        if event:
            if not card_delivery:
                r.effects.on_end(a, wait, f"woken: {event[:120]}", close_request=met)
            # A watched-comment claim can still lose its CAS. Retain the edge
            # until READY's existing pending_cleanup path runs on resume; an
            # early delete would itself become a false removed-edge wake.
            delivery = wait.pop("ci_observation", {})
            marks_out = {delivery["key"]: delivery["value"]} if met and delivery else {}
            if met and delivery:
                marks_out.update(delivery.get("terminal_marks", {}))
            if met and card_delivery:
                marks_out.update(runner_env.MET_WAKE_MARK.as_mark(a.id))
            action = wait.pop("ci_action_observation", {})
            if action:
                # READY + wake text is the pending outbox. A gate/cap refusal
                # must not consume it: acknowledge only with a real spawn.
                wait["ci_action_delivery"] = action
            if (met or action) and not card_delivery and not cycle:
                acp_lifecycle.record_verifier_failure(r, a, wait, (delivery or action).get("result", {}))
            # a cycle notice is recorded as told in the same transaction as its wake: a lost wait
            # CAS records nothing, and a signature told meanwhile by another writer does not wake

            def claim():
                if returned_ask:
                    key = human_gate_return.MARK
                    prior = r.store.mark(a.agent, a.task_id, key)
                    if prior and prior[0].partition("|")[0] == marker:
                        return False
                    receipt = f"{marker}|{comment['id']}|{a.id}|{a.turns}|{comment['created_at']}"
                    r.store.mark(a.agent, a.task_id, key, receipt)
                if cycle_sig and self._call("_claim_cycle", self.claim_cycle, a, cycle_sig) is not True:
                    return False
                if card_delivery:
                    # Target comment cursor and READY outbox commit together. A lost
                    # wait CAS or another writer's newer delivery acknowledges nothing.
                    key = card_delivery["key"]
                    if str(self._call("_ci_delivered", self.ci_delivered, a.task_id, key)) != card_delivery["previous"]:
                        return False
                    r.store.mark(r.agent.name, a.task_id, key, card_delivery["value"])
                return True
            # Ф1: a settled pipeline, merge request or merge comes with its result already read
            detail = (ci_result_detail(r.gitlab, str(wait.get("kind") or ""), str(wait.get("target") or ""),
                                       (delivery or action).get('result'))
                      if (met or action) and not card_delivery and not cycle else "")
            if r.life.to_ready(a, marks=marks_out, expect="waiting", expect_wait=expected_wait,
                               validate=claim if returned_ask or cycle_sig or card_delivery else None,
                               wait=wait,
                               wake_text=prompts.wake_prompt(task, event, detail)):
                r.emit("wake", a, event=event[:200])
                log.info("%s: #%s woke: %s", r.agent.name, a.task8, event[:120])
        else:
            dead = self._call("_parked_dead_wait", self.parked_dead_wait, a, wait)
            if dead:
                r.effects.on_end(a, wait, f"sent back: {dead[:120]}")
                if r.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected_wait, wait=wait,
                                   wake_text=prompts.wake_prompt(task, dead)):
                    r.emit("wake", a, event=dead[:200])
                    log.info("%s: #%s woke: %s", r.agent.name, a.task8, dead[:160])
                return
            if not r.effects.adopt(a, task, wait, r.me):
                r.effects.renew(a, wait)
            r.effects.watch_delivered(a, wait)
            if wait != a.wait and not r.store.update_with_marks(
                    a, {}, expect="waiting", expect_wait=expected_wait, wait=wait):
                return                           # state or wait moved under us: the observation is stale
            if negative:
                self._call("_record_suppressed_wake", self.record_suppressed_wake, a, negative)

    def wake_held_card(self, a: Attempt, task: dict, expected_wait: dict, wait: dict, event: str,
                       cycle_sig: str | None) -> None:
        """A card WAIT whose target observation is held (``_reconcile_card_wait``): only a comment on
        this card or a wait cycle may end it. Same READY CAS, cycle claim and edge cleanup as any card
        wake, never ``met`` (the awaited card did not deliver). Without an event nothing is renewed or
        adopted, as before; only a cycle signature told before is kept, so it is not re-read every tick."""
        r = self.runner
        if not event:
            if wait != a.wait:
                r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected_wait, wait=wait)
            return
        self._call("_end_on_wake", self.end_on_wake, a, wait, f"woken: {event[:120]}")

        def claim():
            return not cycle_sig or self._call("_claim_cycle", self.claim_cycle, a, cycle_sig) is True
        if r.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected_wait,
                           validate=claim if cycle_sig else None, wait=wait,
                           wake_text=prompts.wake_prompt(task, event)):
            r.emit("wake", a, event=event[:200], target_held=True)
            log.info("%s: #%s woke (target held by its edge): %s", r.agent.name, a.task8, event[:120])

    def end_on_wake(self, a: Attempt, wait: dict, why: str) -> None:
        """Undo the wait's side effects as it is woken, except the edge of a server-observed card wait.
        For Mesh that edge's removal is an event of the TARGET: ``server_card_wait_dependency_event``
        ends the open wait as ``invalid``/``dependency_removed``, and the ``cancelled`` this wake owes
        (``_resolve_left_wait``) then gets 409. That edge stays on the READY wait instead: the resolve
        runs right after the wake, and ``_resume_one`` removes the edge (``pending_cleanup``) once that
        resolve is final. A lost READY CAS thereby leaves Mesh untouched as well."""
        if wait.get("kind") == "card" and wait.get("server_observed") is True:
            return
        self.runner.effects.on_end(a, wait, why)

    def parked_dead_wait(self, a: Attempt, wait: dict) -> str:
        """The declaration rules of ``_dead_wait_text`` applied once to a typed MR wait that already
        stands, after its evaluator read the target and found nothing new (``observation_state``
        ``unchanged``). A wait declared before a rule existed (a red head re-armed after its one owner
        notice, say) would otherwise park for good: the evaluator gives that notice once per head.
        Once per wait and runner process, so an upgrade re-checks every standing wait; a read failure
        is retried on the next ticks, ``PARKED_CHECK_TRIES`` checks in all. '' = the wait stands."""
        r = self.runner
        if (a.mode != "work" or not typed_wait(wait) or wait.get("kind") != "mr"
                or wait.get("observation_state") != "unchanged" or r.gitlab is None):
            return ""
        key = f"{a.id}:{wait_generation(wait)}"
        tries = r._parked_checked.get(key)
        if tries == 0 or (tries or 0) >= self._const("PARKED_CHECK_TRIES"):
            return ""
        try:
            text = self._call("_dead_wait_text", self.dead_wait_text, a, wait["kind"],
                              str(wait.get("target") or ""), wait.get("ci_change"),
                              wait.get("mr_state"), parked=True)
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands, checked again
            r._parked_checked[key] = (tries or 0) + 1
            log.info("%s: #%s standing %s wait re-check failed, wait kept: %r", r.agent.name, a.task8,
                     wait.get("kind"), exc)
            return ""
        r._parked_checked[key] = 0
        if text:
            r.store.event(a.id, "parked_wait_sent_back", text[:300])
        return text

    def classify_person_ask(self, wait: dict) -> None:
        """Mark a decision wait whose handle is no workspace agent (a person). Waits parked before
        the marker existed carry none. A roster failure leaves the wait unmarked: unknown is
        never taken for a person."""
        r = self.runner
        if wait.get("kind") != "decision" or wait.get("recipient_id") or "person_ask" in wait:
            return
        try:
            if not r.effects._resolve_agent(str(wait.get("handle") or ""), r.me):
                wait["person_ask"] = True
        except MeshError:
            pass

    def record_suppressed_wake(self, a: Attempt, negative: dict) -> None:
        """One ``wake_suppressed`` event per (attempt, wait generation, legacy re-check due
        moment): the age re-check was due, the observer read its target to the end and found
        nothing, so no turn was spent. Reuses the observation already made: no provider call.
        Ids, enums, hashes and times only. A failure here costs the measurement, never the wake."""
        r = self.runner
        try:
            # The observation was made on a copy: only the stored, still-waiting attempt of
            # the SAME wait generation may carry its receipt (a stale read must not).
            stored = r.store.get(a.id)
            if (not stored or stored.state != "waiting"
                    or wait_generation(stored.wait or {}) != negative["generation"]):
                return
            key = "wake_suppressed:" + hashlib.sha256(
                f"{a.id}:{negative['generation']}:{negative['legacy_due_at']}".encode()).hexdigest()[:32]
            if r.store.claim(r.agent.name, a.task_id, key, negative["legacy_due_at"]):
                r.emit("wake_suppressed", a, observer=negative["observer"],
                       wait_kind=negative["wait_kind"], generation=negative["generation"],
                       contract=negative["contract"], legacy_due_at=negative["legacy_due_at"],
                       interval_s=negative["interval_s"])
        except Exception as e:                   # noqa: BLE001 - telemetry must not block waking
            log.debug("wake_suppressed receipt: %s", e)

    def wait_cycle(self, a: Attempt, wait: dict) -> str:
        """A ``card`` wait whose target card is itself waiting on this agent (a decision from
        it, or this card closing) never ends: the other side waits for a word this side can
        only give by working, and every card behind the pair stands with it. The card-waiter
        is woken once per cycle to do its part; the decision-waiter wakes on its comment.

        "Once per cycle" is durable and per card, not per wait: every told cycle signature (the
        other card and what its wait asks) is kept in the task-wide store mark ``CYCLE_TOLD`` (the
        last ``CYCLE_TOLD_KEEP``). A card wait declared again after the notice, by the same or a fresh
        session or by the agent the card was reassigned to, after a restart or a replay, is not woken again for a told signature
        (``cycle_wake_suppressed``), also when the other side returns to an earlier question; a
        question not told before is a new signature and wakes once. ``True`` is a wait told
        before signatures existed: it stays told."""
        r = self.runner
        if wait.get("kind") != "card" or not wait.get("target") or wait.get("cycle_told") is True:
            return ""
        found = self._call("_waiting_on_me", self.waiting_on_me, a, str(wait["target"]))
        if not found:
            return ""
        other, w = found
        sig = runner_env.cycle_signature(str(wait["target"]), other.task_id, w)
        if wait.get("cycle_told") == sig:
            return ""                            # this wait already holds this cycle's notice
        wait["cycle_told"] = sig
        if sig in self._call("_told_cycles", self.told_cycles, a.task_id)[1]:
            r.store.event(a.id, "cycle_wake_suppressed", f"#{wait['target']} {sig}")
            r.emit("cycle_wake_suppressed", a, target=str(wait["target"]), other=other.agent, signature=sig)
            log.info("%s: #%s card wait on #%s kept: the same wait cycle was already told (%s)",
                     r.agent.name, a.task8, wait["target"], sig)
            return ""
        return (f"wait cycle: #{wait['target']} ({other.agent}) is itself waiting on you "
                f"({str(w.get('line') or w.get('kind'))[:160]}). Your wait for it to close can never "
                f"end. Do your part of the work now, and if you then need its answer, wait with "
                f"`ask_agent to={other.agent}` instead of waiting on card #{wait['target']}.")

    def told_cycles(self, task_id: str) -> tuple[str | None, list]:
        """The task-wide ``CYCLE_TOLD`` mark: its raw value (None when absent) and the told signatures."""
        got = self._marks().get_raw(CYCLE_TOLD_KEY, task_id)
        if got is None:
            return None, []
        try:
            told = CYCLE_TOLD_KEY.decode(got[0])
        except (ValueError, TypeError):
            told = [got[0]] if got[0] else []
        return got[0], told

    def claim_cycle(self, a: Attempt, sig: str) -> bool | None:
        """Record ``sig`` among this card's told cycles: True = newly told (wake), False = told
        before (no wake), None = the mark kept moving under us (decide on the next check). The
        mark is task-wide: a card reassigned to another agent keeps what it was already told.
        Called inside the wake's transaction, so it is kept only together with the wake."""
        r = self.runner
        mark_store = self._marks()
        for _ in range(3):
            raw, told = self._call("_told_cycles", self.told_cycles, a.task_id)
            if raw is None:
                if mark_store.add(CYCLE_TOLD_KEY, [sig], a.task_id):
                    return True
                continue
            if sig in told:
                return False
            if r.store.compare_mark(runner_env.TASK_WIDE, a.task_id, CYCLE_TOLD_KEY.name, raw,
                                    CYCLE_TOLD_KEY.encode([*told, sig][-runner_env.CYCLE_TOLD_KEEP:])):
                return True
        return None

    def waiting_on_me(self, a: Attempt, target8: str) -> tuple[Attempt, dict] | None:
        """The other side's waiting attempt on ``target8`` when it waits on this agent (a decision
        from it) or on this card (closing), else None."""
        r = self.runner
        me = {str(h).casefold() for h in (r.agent.name, (r.me or {}).get("name"), (r.me or {}).get("slug")) if h}
        for other in r.store.waiting_on_task(target8):
            w = other.wait or {}
            if other.agent == r.agent.name and other.task_id == a.task_id:
                continue
            if ((w.get("kind") == "decision" and str(w.get("handle") or "").casefold() in me)
                    or (w.get("kind") == "card" and str(w.get("target") or "") == a.task8)):
                return other, w
        return None

    def declared_wait_event(self, task: dict, wait: dict) -> str:
        """Event text when the declared pipeline / merge request wait is satisfied now, else ''.
        The same evaluator the wake of a waiting attempt uses, without comments (a comment is a
        separate input) and without any age re-check. A read that fails is not news."""
        r = self.runner
        if wait.get("kind") == "merge":
            return self._call(
                "_merge_cap_event",
                lambda w: r._coord("merge").merge_cap_event(w),
                wait,
            )
        check = copy.deepcopy(wait)
        check.update(started=store_mod.iso(), rechecks=0)
        check.pop("ci_observation", None)
        check.pop("ci_action_observation", None)
        check.pop("errors", None)
        holder = SimpleNamespace(task_id=task["id"], task8=task["id"][:8])
        try:
            event = wake_mod.check(
                r.mesh, r.cats, r.gitlab, task, check, r.agent_id, [], store_mod.now(),
                max_wait=dt.timedelta(days=36500), first_recheck=dt.timedelta(days=36500),
                delivery_reader=lambda key: self._call("_ci_delivered", self.ci_delivered, task["id"], key),
                allow_action_required=True, merge_gate=r.merge_enabled,
                foreign_mr=lambda target, row: self._call("_foreign_mr_card", self.foreign_mr_card, holder, row, target),
            )
        except MeshError:
            return ""
        # a failed read makes ``check`` report "cannot check the wait" after repeated errors: that is
        # a message about the observer, not the awaited event
        return "" if check.get("errors") else event

    def stale_ci_baseline(self, a, wait: dict) -> str:
        """Text for a typed CI wait whose baseline differs from the current result that the agent was
        already told about: the delivery is durably suppressed, so that wait would sleep for good.
        '' = fine (baseline is current, the result is new to the agent, the predicate would not
        wake on it anyway, or it cannot be read/validated: the normal evaluator owns those)."""
        r = self.runner
        contract = wait["ci_change"]
        if contract.get("jobs") or contract.get("attempt"):
            return ""                           # read from its jobs: _jobs_wait_problem owns this
        try:
            sha, pid, status = ci_observation(r.gitlab, wait["kind"], wait["target"])
            if (sha, pid, status) == (contract["sha"], contract["pipeline"], contract["status"]):
                return ""
            if status not in ("success", "failed", "canceled", "cancelled", "skipped", "manual"):
                return ""
            if contract.get("predicate") == "success" and status != "success":
                # until=success never wakes on a non-success result; the normal evaluator
                # owns that case (owner notice), so do not bounce it here
                return ""
            delivered = self._call("_ci_delivered", self.ci_delivered, a.task_id, ci_delivery_key(wait["target"], pid))
            if delivered != f"{sha}:{pid}:{status}":
                return ""
            state = ("blocked on manual jobs (they start only by your action)" if status == "manual"
                     else f"finished: {status}")
            return (f"{wait['kind']} {wait['target']} already {state} (pipeline {pid}, {str(sha)[:8]}) "
                    f"and you were told. Your baseline after={contract['sha']}:{contract['pipeline']}:"
                    f"{contract['status']} is stale, so this wait would never wake. Act on the result "
                    f"(fix, retry, merge, ROUTE), or wait for a NEW observation with "
                    f"after={sha}:{pid}:{status}")
        except Exception as exc:
            log.warning("%s: #%s stale CI baseline check failed, baseline retained: %r",
                        r.agent.name, a.task8, exc)
            return ""

    def jobs_wait_problem(self, a: Attempt, outcome: Outcome) -> str:
        """Send-back text for a typed wait on named jobs (``jobs=[...]``) that cannot wake: a name
        the pipeline has no job for, a target with no job reads (a GitHub run), or jobs whose final
        result was already delivered to the agent. '' = accept (also: not a jobs wait, or the
        target is unreadable right now — the wait stands). On someone else's MR (``_foreign_mr_card``)
        only a red result under until=change is sent back, with its owner named and no fix asked for:
        the owner makes the next head, and the evaluator wakes any other such wait on it."""
        r = self.runner
        ci = outcome.extra.get("ci_change") or {}
        jobs = ci.get("jobs")
        if outcome.kind not in ("pipeline", "mr") or not jobs or ci.get("attempt") or r.gitlab is None:
            return ""
        target, names = outcome.target, ",".join(jobs)
        try:
            sha, pid, pipeline_status = ci_observation(r.gitlab, outcome.kind, target)
            status, identity = target_jobs_state(r.gitlab, target, pid, jobs, pipeline_status)
        except UnknownJobs as e:
            return (f"{outcome.kind} {target}: {e} (pipeline {pid}, {sha[:8]}), so this wait cannot complete "
                    "and was sent back. Copy the job names from the pipeline, or wait on the pipeline itself.")
        except ValueError as e:
            if getattr(r.gitlab, "github_owns", lambda _t: False)(target):
                return (f"{outcome.kind} {target}: jobs=[...] waits read GitLab pipeline jobs; a GitHub run has "
                        "none. Wait on the run itself, without jobs=.")
            log.info("%s: #%s jobs wait check failed, wait kept: %r", r.agent.name, a.task8, e)
            return ""
        except Exception as e:                  # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s jobs wait check failed, wait kept: %r", r.agent.name, a.task8, e)
            return ""
        if status == "running":
            return ""
        delivered = lambda key: self._call("_ci_delivered", self.ci_delivered, a.task_id, key)  # noqa: E731
        if ci.get("predicate") == "success" and status != "success":
            told = owner_action_delivered(target, sha, pid, f"jobs[{names}]:{status}", delivered, identity)
        else:
            told = delivered(ci_delivery_key(target, pid, jobs)) == f"{sha}:{pid}:{identity}:{status}"
        if not told:
            return ""                           # new to the agent: the evaluator wakes on it
        state = ("are held by a manual job (it starts only by hand)" if status == "manual"
                 else f"already finished: {status}")
        if outcome.kind == "mr":
            try:
                card = self._call("_foreign_mr_card", self.foreign_mr_card, a, None, target)
            except Exception as e:              # noqa: BLE001 - unreadable: the wait stands
                log.info("%s: #%s jobs wait owner check failed, wait kept: %r", r.agent.name, a.task8, e)
                return ""
            if card is not None:
                # someone else's MR, as for the aggregate status (``_dead_wait_text``): a red result
                # under until=change is sent back naming its owner; anything else stands
                if ci.get("predicate") == "change" and status in ("failed", "canceled", "skipped"):
                    return self._call("_foreign_change_text", self.foreign_change_text,
                                      f"{outcome.kind} {target}: job(s) {names} {state} (pipeline {pid}, {sha[:8]})",
                                      card, target)
                return ""
        return (f"{outcome.kind} {target}: job(s) {names} {state} (pipeline {pid}, "
                f"{sha[:8]}) and you were told, so this wait would never wake. Act on the result (fix, "
                "retry the job, merge, ROUTE), then wait on the new state.")

    def missing_pipeline_wait(self, a: Attempt, outcome: Outcome) -> str:
        """Send-back text for a ``pipeline`` wait whose target its host answers 404 for: it can
        never be observed, so parking it would only wait for the error limit. Any other failure
        (timeout, 5xx, unreadable answer) is transient: '' and the wait stands."""
        r = self.runner
        if outcome.kind != "pipeline" or r.gitlab is None:
            return ""
        target = outcome.target
        try:
            r.gitlab.get_pipeline(target)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                log.info("%s: #%s pipeline wait check failed, wait kept: %r", r.agent.name, a.task8, exc)
                return ""
            return (f"pipeline {target} not found on {pipeline_host(r.gitlab, target)}; give a GitLab "
                    "pipeline id or a GitHub Actions run of a GitHub-hosted repo. This wait cannot complete "
                    "on its own and was sent back.")
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s pipeline wait check failed, wait kept: %r", r.agent.name, a.task8, exc)
        return ""

    def canceled_pipeline_wait(self, a: Attempt, outcome: Outcome) -> tuple[str, bool]:
        """(bounce text, dead_again) for a typed ``pipeline`` wait (until=change or until=success)
        on a pipeline in a terminal canceled/skipped state with no queued or running job: no retry
        is coming, so nothing will change it. The agent is told once per (target, status), with
        the newer pipeline of the same ref when there is one. The same dead wait declared again
        after that is kept as an ordinary wait (``dead_again``: the other sent-back checks must not
        bounce it either) and leaves a ``dead_pipeline_rewait`` mark for the hourly report.
        ('', False) = not this case, or unreadable: the wait stands."""
        r = self.runner
        ci = outcome.extra.get("ci_change")
        if outcome.kind != "pipeline" or not ci or ci.get("jobs") or ci.get("attempt") or r.gitlab is None:
            return "", False
        target = outcome.target
        try:
            row = r.gitlab.get_pipeline(target)
            sha, pid, status = ci_observation(r.gitlab, "pipeline", target, row=row)
            if status not in ("canceled", "cancelled", "skipped") or r.gitlab.pipeline_has_active_jobs(target):
                return "", False
            key = f"{target}:{status}"
            # one durable mark per (task, target, status), never truncated; claim() is atomic
            if not r.store.claim(r.agent.name, a.task_id, f"canceled_bounce:{key}", "1"):
                self._marks().set(DEAD_PIPELINE_REWAIT_KEY, key, a.task_id)
                log.info("%s: #%s declared the dead wait on %s again after a bounce; kept as a wait",
                         r.agent.name, a.task8, target)
                return "", True
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.warning("%s: #%s canceled pipeline wait check failed, wait kept: %r", r.agent.name,
                        a.task8, exc)
            return "", False
        project = target.rsplit("#", 1)[0]
        text = (f"pipeline {pid} is {status}; nothing will change it (terminal state at {sha[:8]}, no queued or "
                "running job). Retry it, push, or wait on a newer pipeline")
        try:
            newer = r.gitlab.newer_pipeline(target, row)
        except Exception as exc:                # noqa: BLE001 - the hint is optional
            log.info("%s: #%s newer pipeline lookup failed: %r", r.agent.name, a.task8, exc)
            newer = None
        nsha, nid = (str((newer or {}).get("sha") or ""), (newer or {}).get("id"))
        if newer and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", nsha) and type(nid) is int:
            text = (f"pipeline {pid} is {status}; nothing will change it. Retry it, push, or wait on the newer "
                    f"pipeline {nid} ({str(newer.get('status') or 'unknown')}, {nsha[:8]}) for the same ref: "
                    f"`wait_for on=pipeline project_path={project} pipeline_id={nid} until=changed after_sha={nsha} "
                    f"after_pipeline_id={nid} after_status={newer.get('status')}`")
        elif newer and type(nid) is int:
            text = (f"pipeline {pid} is {status}; nothing will change it. Retry it, push, or wait on the newer "
                    f"pipeline {nid} ({str(newer.get('status') or 'unknown')}) for the same ref")
        else:
            text += " (none exists yet for this ref)."
        return text, False

    def unattended_ci_wait(self, a: Attempt, outcome: Outcome) -> str:
        """Declaration check of a typed CI/MR wait: see ``_dead_wait_text``."""
        r = self.runner
        if outcome.kind not in ("pipeline", "mr") or r.gitlab is None:
            return ""
        try:
            return self._call("_dead_wait_text", self.dead_wait_text, a, outcome.kind, outcome.target,
                              outcome.extra.get("ci_change"), outcome.extra.get("mr_state"))
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.warning("%s: #%s %s wait check failed, wait kept: %r", r.agent.name, a.task8,
                        outcome.kind, exc)
            return ""

    def dead_wait_text(self, a: Attempt, kind: str, target: str, ci, merged, parked: bool = False) -> str:
        """Text for a typed CI/MR wait whose condition nobody will bring about."""
        r = self.runner
        if kind not in ("pipeline", "mr") or r.gitlab is None:
            return ""
        if ci and (ci.get("jobs") or ci.get("attempt")):
            return ""                           # read from its jobs, not the aggregate: _jobs_wait_problem
        if kind == "pipeline" and (parked or not ci):
            # parked: a failed pipeline can still be retried in place by anyone; its evaluator wakes then
            return "" if parked else self._call("_delivered_manual_plain_wait", self.delivered_manual_plain_wait, a, target)
        if kind == "pipeline":
            row = r.gitlab.get_pipeline(target)
            sha, pid, status = ci_observation(r.gitlab, "pipeline", target, row=row)
            if ci.get("predicate") != "success":
                if status not in ("success", "failed", "canceled", "cancelled", "skipped", "manual"):
                    return ""
                if self._call("_result_new_to_agent", self.result_new_to_agent, a, target, ci, sha, pid, status):
                    return ""                   # the evaluator wakes on it
                return self._call("_dead_change_text", self.dead_change_text, "pipeline", target, sha, pid, status)
            if status == "manual":
                # its manual jobs start only after a review (by the merge gate, when there is one)
                return manual_pipeline_text(target, sha, pid, row, r.merge_enabled, sent_back=True)
            if status in ("failed", "canceled", "cancelled"):
                return (f"pipeline {target} already finished: {status} (pipeline {pid}, {sha[:8]}), so "
                        "until=success will not arrive on its own. Fix the cause and push, or retry the "
                        "failed job once, then wait on the new result.")
            return ""
        prefix = r.cfg.review_label_prefix
        is_change = bool(ci and ci.get("predicate") == "change")
        is_success = bool(ci and ci.get("predicate") == "success")
        if not (merged or is_change or is_success) or (parked and is_change):
            return ""                       # parked until=change: its evaluator wakes on any new head
        row = r.gitlab.get_mr(target)
        state = row.get("state") if isinstance(row, dict) else None
        if state in ("merged", "closed", "locked"):
            return ""                       # the evaluator owns these
        if state != "opened":
            raise ValueError("MR state unavailable")
        cause = mr_merge_blocker(row) if merged else ""
        if cause == "need_rebase" and r.merge_enabled and not split_provider(target)[0]:
            cause = ""                      # the merge gate syncs a branch that is only behind
        if cause:
            # a conflict does not resolve itself: only a new head does, made by the MR's owner. A
            # waiter on someone else's MR keeps its wait; the evaluator tells it once whose MR it is
            # (``foreign_mr_notice``) instead of asking it to push into that branch
            if self._call("_foreign_mr_card", self.foreign_mr_card, a, row, target) is not None:
                return ""
            return self._call("_blocked_merge_text", self.blocked_merge_text, target, row, cause)
        reviewed = False
        if prefix:                          # the label check can be turned off; the dead-change checks cannot
            labels = row.get("labels")
            if not isinstance(labels, list):
                raise ValueError("MR labels unavailable")
            names = [x.get("name") if isinstance(x, dict) else x for x in labels]
            if not all(isinstance(n, str) for n in names):
                raise ValueError("MR label unreadable")   # unknown shape: the wait stays parked
            reviewed = any(n.startswith(prefix) for n in names)
        sha, pid, status, generation = ci_observation_gen(r.gitlab, "mr", target, row=row)
        if status not in ("success", "manual", "failed", "canceled", "cancelled", "skipped"):
            return ""
        if parked and status == "manual":
            return ""                       # a reviewer or the merge gate may still start its jobs
        if ci and self._call("_result_new_to_agent", self.result_new_to_agent, a, target, ci, sha, pid, status):
            return ""                       # a result new to the agent: the evaluator wakes on it
        if status in ("failed", "canceled", "cancelled", "skipped"):
            if is_change:
                card = self._call("_foreign_mr_card", self.foreign_mr_card, a, row, target)
                if card is not None:        # someone else's MR: sent back too, never asked to push
                    return self._call("_foreign_change_text", self.foreign_change_text,
                                      f"MR {target}: pipeline {pid} ({sha[:8]}) already finished: {status}",
                                      card, target)
                return self._call("_dead_change_text", self.dead_change_text, "MR", target, sha, pid, status)
            # until=merged/success: a red head not yet told is accepted once, so the evaluator's
            # owner notice reaches the agent; the same red head declared again after it would park
            # for good (the notice is given once per head)
            told = self._call("_red_head_delivered", self.red_head_delivered, a, target, sha, pid, status, generation)
            if not (told and (is_success or (merged and status in red_merge_statuses(r.merge_enabled)))):
                return ""
            if self._call("_foreign_mr_card", self.foreign_mr_card, a, row, target) is not None:
                return ""                   # someone else's MR: its owner pushes the new head; the wait stands
            if is_success:
                return self._call("_red_success_text", self.red_success_text, target, row, sha, pid, status)
            return self._call("_blocked_merge_text", self.blocked_merge_text, target, row, "red", pid, status)
        if is_success:
            return ""                       # a green or manual head: success may still arrive
        if parked:
            return ""                       # a reviewer may still label the MR: no owner lookup needed
        if not self._call("_owns_mr", self.owns_mr, a, row, target):
            return ""                       # someone else's MR: its owner may still review it
        if reviewed or not prefix:
            if status == "manual" and is_change:
                return self._call("_dead_change_text", self.dead_change_text, "MR", target, sha, pid, status)
            return ""
        if merged and r.merge_enabled and self._call(
                "_ship_on_head",
                lambda att, mr_row, tgt: r._coord("merge").ship_on_head(att, mr_row, tgt),
                a, row, target):
            return ""                       # the merge gate reads the SHIP verdict on the head, not the label
        until = "merged" if merged else "change"
        return (f"MR {target} has no review label ({prefix}...) and its head pipeline {pid} is {status} "
                f"({sha[:8]}), so nobody will merge it and until={until} will not arrive on its own. "
                "Run the review, then merge with the project's merge tool.")

    def red_success_text(self, target: str, row: dict, sha: str, pid: int, status: str) -> str:
        """Send-back text for an ``until=success`` wait on an MR whose red head was already told."""
        r = self.runner
        return (f"MR {target} head {sha[:8]} pipeline {pid} finished: {status} and you were already told; "
                "no new head pipeline comes by itself, so this wait for its success cannot complete on its "
                "own and was sent back. " + blocked_mr_next_step(target, "red", r.merge_enabled,
                                                                  str(row.get("sha") or "")))

    def red_head_delivered(self, a: Attempt, target: str, sha: str, pid: int, status: str,
                           generation: str) -> bool:
        """The agent was already told that MR ``target``'s head ``sha`` (pipeline ``pid``) finished
        ``status``: by the owner notice of a wait for its merge, by a delivered ``until=change``
        observation, or by a plain wait on the same MR that woke on that result."""
        reader = lambda key: self._call("_ci_delivered", self.ci_delivered, a.task_id, key)   # noqa: E731
        if owner_action_delivered(target, sha, pid, status, reader, generation):
            return True
        if reader(ci_delivery_key(target, pid)) == f"{sha}:{pid}:{status}":
            return True
        prev = a.wait or {}
        return (prev.get("kind") == "mr" and prev.get("target") == target and not typed_wait(prev)
                and (prev.get("seen") or {}).get("mr_pipeline") == f"{pid}:{status}")

    def blocked_merge_text(self, target: str, row: dict, cause: str, pid: int = 0, status: str = "") -> str:
        """Send-back text for a wait for the merge of an open MR that will not merge as is."""
        r = self.runner
        sha = row.get("sha") if isinstance(row.get("sha"), str) else ""
        head = f" head {sha[:8]}" if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha) else ""
        if cause == "red":
            what = f":{head} pipeline {pid} finished: {status} and you were already told;"
        elif cause == "conflict":
            what = f"{head} has a merge conflict with its target branch;"
        else:
            what = f"{head} is behind its target branch, which merges fast-forward or semi-linear only;"
        return (f"MR {target}{what} it will not merge as is, so this wait for its merge cannot complete on "
                "its own and was sent back. " + blocked_mr_next_step(target, cause, r.merge_enabled, sha))

    def delivered_manual_plain_wait(self, a: Attempt, target: str) -> str:
        """Send-back text for a plain ``pipeline`` wait (the default predicate: wake when it
        settles) declared on a pipeline that is still blocked on manual jobs at the same commit
        after that manual state was already delivered. '' = accept: any other status (running,
        pending, a manual stage someone started), a manual state not yet delivered (the wait's
        own seed tells it once), or a target that cannot be read."""
        r = self.runner
        try:
            row = r.gitlab.get_pipeline(target)
            sha, pid, status, generation = ci_observation_gen(r.gitlab, "pipeline", target, row=row)
            if status != "manual" or not self._call("_manual_state_delivered", self.manual_state_delivered,
                                                    a, target, sha, pid, generation):
                return ""
            return manual_pipeline_text(target, sha, pid, row, r.merge_enabled, sent_back=True)
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s pipeline wait check failed, wait kept: %r", r.agent.name, a.task8, exc)
            return ""

    def manual_state_delivered(self, a: Attempt, target: str, sha: str, pid: int, generation: str) -> bool:
        """The agent was already told that pipeline ``target`` (``pid`` at ``sha``) is blocked on
        manual jobs: by an owner notice of an ``until=success`` wait, by a delivered ``until=change``
        observation, or by a plain wait on the same pipeline that woke on that manual state."""
        reader = lambda key: self._call("_ci_delivered", self.ci_delivered, a.task_id, key)  # noqa: E731
        if owner_action_delivered(target, sha, pid, "manual", reader, generation):
            return True
        if reader(ci_delivery_key(target, pid)) == f"{sha}:{pid}:manual":
            return True
        prev = a.wait or {}
        return (prev.get("kind") == "pipeline" and prev.get("target") == target and not typed_wait(prev)
                and (prev.get("seen") or {}).get("pipeline") == "manual")

    def result_new_to_agent(self, a: Attempt, target: str, ci: dict, sha: str, pid: int, status: str) -> bool:
        """The observation differs from the declared baseline and was never delivered to the agent."""
        if (sha, pid, status) == (ci["sha"], ci["pipeline"], ci["status"]):
            return False
        delivered = self._call("_ci_delivered", self.ci_delivered, a.task_id, ci_delivery_key(target, pid))
        return delivered != f"{sha}:{pid}:{status}"

    @staticmethod
    def foreign_change_text(head: str, card: str, target: str = "") -> str:
        """Send-back text for an until=change wait on the red head of someone else's MR ``target`` (``card``:
        its owner card, '' when none was found): only the owner's push or retry changes it."""
        return (f"{head} and you were told, so until=change will not arrive by itself: nothing changes "
                "without the MR owner's push or retry. This wait was sent back. "
                + foreign_mr_next_step(card, target))

    @staticmethod
    def dead_change_text(kind: str, target: str, sha: str, pid: int, status: str) -> str:
        """Bounce text for an until=change wait on a head that only the agent's own action can move."""
        new = "`after=<full-head-sha>:<pipeline-id>:running`"
        if status == "manual":
            return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) is blocked on manual jobs, so until=change will "
                    "not arrive on its own: nothing changes without your action. Run your merge wrapper or "
                    f"start the job, then wait on the new state ({new}, or until=success).")
        if status in ("failed", "canceled", "cancelled"):
            return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) already finished: {status}, so until=change "
                    "will not arrive on its own: nothing changes without a push or a retry. Fix the cause "
                    f"and push, or retry the failed job once, then wait on the new state ({new}); if the fix "
                    f"is another card's code: {foreign_code_wait()}.")
        return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) already finished: {status}, so until=change "
                "will not arrive on its own: nothing changes without your action. Act on the result "
                f"(merge, hand over), or push and wait on the new state ({new}).")

    def owns_mr(self, a: Attempt, row: dict, target: str) -> bool:
        """The MR belongs to this task: linked to it, naming its id in the title, description
        or source branch, or authored by this agent's GitLab user (``gitlab_username``): an agent
        that opened the MR itself often neither links it nor names the task in it. Authorship
        does not count when the MR is linked in Mesh to another card (``_mr_cards_elsewhere``):
        one lane often holds both cards, and that card has its own reviewer and merge gate."""
        r = self.runner
        if target in gitlab_mr_targets(r.mesh.vcs_links(a.task_id), r.gitlab.base_url):
            return True
        mr_text = self._call("_mr_text", self.mr_text, row)
        if re.search(rf"(?<![0-9a-f]){re.escape(a.task8)}(?![0-9a-f])", mr_text, re.IGNORECASE):
            return True
        mine = (r.agent.gitlab_username or "").casefold()
        author = row.get("author")
        username = author.get("username") if isinstance(author, dict) else None
        if not (mine and isinstance(username, str) and username.casefold() == mine):
            return False
        return not self._call("_mr_cards_elsewhere", self.mr_cards_elsewhere, a, row, target, first=True)

    def foreign_mr_card(self, a, row: dict | None, target: str) -> str | None:
        """None when MR ``target`` is this task's own (``_owns_mr``); otherwise the 8-hex id of the
        card it is linked to in Mesh (``_mr_cards_elsewhere``), '' when none is found. ``row``: the
        MR as read, None to read it. Decides who hears the owner notice of a red or conflicting MR:
        told to every waiter, a task that only waited for another card's MR pushed the same fix
        into that card's branch while its owner pushed its own. ``a``: anything with ``task_id`` and
        ``task8``. A failed read raises: the caller keeps the wait and the notice stays due."""
        r = self.runner
        if row is None:
            row = r.gitlab.get_mr(target)
        if not isinstance(row, dict):
            raise ValueError("MR unavailable")
        if self._call("_owns_mr", self.owns_mr, a, row, target):
            return None
        cards = self._call("_mr_cards_elsewhere", self.mr_cards_elsewhere, a, row, target, first=True)
        return cards[0][:8].lower() if cards else ""

    @staticmethod
    def mr_text(row: dict) -> str:
        return " ".join(str(row.get(k) or "") for k in ("title", "description", "source_branch"))

    def mr_cards_elsewhere(self, a: Attempt, row: dict, target: str, first: bool = False) -> list[str]:
        """Ids of the other cards the MR is linked to in Mesh (vcs link); with ``first`` only the
        first one found (enough to tell the MR is not this task's). Candidates: the 8-hex ids its
        title, description or source branch names (the card an MR delivers is named there), then
        this agent's other open cards; at most ``MR_CARD_PROBES`` of them are read. An id that names
        no card this agent can read (a commit fragment, a date, a card of another workspace: Mesh
        answers 403 for those) is skipped; any other Mesh error raises: the caller keeps the wait."""
        r = self.runner
        mr_text = self._call("_mr_text", self.mr_text, row)
        names = [m.group(0).lower() for m in runner_env.CARD_ID8.finditer(mr_text)]
        others = [x.task_id for x in r.store.by_state(r.agent.name, OPEN) if x.task_id != a.task_id]
        seen, out, probes = {a.task8.lower()}, [], 0
        for cand in names + others:
            if cand[:8].lower() in seen:
                continue
            seen.add(cand[:8].lower())
            if probes >= runner_env.MR_CARD_PROBES:
                break
            probes += 1
            tid = cand
            if len(cand) == 8:
                try:
                    tid = str(r.mesh.task_by_short(cand).get("id") or "")
                except MeshError as e:
                    if e.status in (400, 403, 404, 409, 410):
                        continue                # no card this agent can read, or an ambiguous id
                    raise
            if tid and tid != a.task_id and target in gitlab_mr_targets(r.mesh.vcs_links(tid),
                                                                         r.gitlab.base_url):
                out.append(tid)
                if first:
                    break
        return out

    def bind_ci_attempt(self, outcome: Outcome, at: str) -> Outcome:
        """Capture job identity once, before declaration checks or wait persistence.

        Mesh's wait id is the generation; fallback provenance also survives a
        repeated settlement of the same outcome after a process restart.
        """
        r = self.runner
        ci = outcome.extra.get("ci_change")
        if outcome.kind not in ("pipeline", "mr") or not ci or ci.get("attempt") or r.gitlab is None:
            return outcome
        generation = outcome.typed.get("wait_id") or outcome.typed.get("id") or at
        if not generation:
            return outcome
        try:
            attempt = ci_attempt_baseline(r.gitlab, outcome.kind, outcome.target, ci, at, generation)
        except Exception as exc:  # retry identity capture from the same persisted baseline
            log.warning("%s: CI wait check failed, wait kept: attempt baseline unavailable for %s: %s",
                        r.agent.name, outcome.target, type(exc).__name__)
            attempt = {"generation": generation, "since": at, "pending": True}
        bound = {**ci, "generation": generation}
        if attempt:
            bound["attempt"] = attempt
        return dataclasses.replace(outcome, extra={**outcome.extra, "ci_change": bound})

    def forget_spent_ci_delivery(self, a: Attempt, outcome: Outcome) -> None:
        """A retried pipeline keeps its id and returns to a state the agent was already told about
        (failed, retried, failed again). The durable delivery of the earlier result would swallow the
        second one: when the accepted wait's baseline is the current observation and the stored
        delivery is a different result, that delivery is spent and is dropped."""
        r = self.runner
        ci = outcome.extra.get("ci_change")
        if outcome.kind not in ("pipeline", "mr") or not ci or ci.get("attempt") or r.gitlab is None:
            return
        try:
            sha, pid, status = ci_observation(r.gitlab, outcome.kind, outcome.target)
            if (sha, pid, status) != (ci["sha"], ci["pipeline"], ci["status"]):
                return
            key = ci_delivery_key(outcome.target, pid)
            delivered = self._call("_ci_delivered", self.ci_delivered, a.task_id, key)
            if delivered and delivered != f"{sha}:{pid}:{status}":
                r.store.mark(r.agent.name, a.task_id, key, "")
                log.info("%s: #%s spent CI delivery dropped (%s, now %s)", r.agent.name, a.task8,
                         delivered.rsplit(":", 1)[-1], status)
        except Exception as exc:                # noqa: BLE001 - unreadable: keep the delivery
            log.warning("%s: #%s CI delivery reset failed, kept: %r", r.agent.name, a.task8, exc)

    def card_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        """Text for a ``card`` wait on X when X itself waits on a timer, a measurement window, a
        person or a review (a human gate): these release gates do not hold
        development. '' = accept: X runs, waits on a pipeline/mr/card (code is coming), is an
        epic/umbrella, is closed, or is unknown to this store."""
        r = self.runner
        if outcome.kind != "card" or not outcome.target:
            return ""
        if (outcome.extra or {}).get("card_condition") in ("accepted", "deployed", "shipped"):
            return ""
        if (outcome.extra.get("card_condition") == "artifact_published"
                and str(outcome.extra.get("card_criterion") or "").strip()):
            # A named technical result can arrive independently of the target's release gate.
            # Keep the declared edge; only Mesh evidence can satisfy its condition.
            return ""
        try:
            target = [x for x in r.store.open_on_task(str(outcome.target)) if x.task_id != a.task_id]
            if not target:
                return ""
            idle = ""
            state = []
            for x in target:
                w = x.wait or {}
                kind = w.get("kind")
                ext = w.get("external_time") if kind == "time" else None
                if x.state == "waiting" and isinstance(ext, dict) and ext.get("event") and ext.get("source"):
                    return ""                    # X waits for a published external event
                handle = "@" + str(w.get("handle") or "?").lstrip("@")
                gate = ""
                if x.state == "waiting" and kind == "decision" and self._call("_asks_an_agent", self.asks_an_agent, w):
                    t = r._task(x.task_id)
                    if not (t and t.get("human_gate")):
                        return ""                # X waits for an agent's answer, not a person's
                    idle = idle or f"a person (human gate; decision → {handle})"
                    g = t.get("human_gate_info") if isinstance(t.get("human_gate_info"), dict) else {}
                    gate = str(g.get("marker_comment_id") or g.get("marker_created_at") or t.get("updated_at") or "")
                elif x.state == "waiting" and kind in ("time", "decision", "blocking"):
                    idle = idle or (f"the timer or the measurement window (time until {w.get('until') or '?'})"
                                    if kind == "time" else
                                    f"a person (ask_human → {handle})" if kind == "blocking" else
                                    f"a person (decision → {handle})")
                if x.state == "waiting" and kind in ("time", "decision", "blocking"):
                    state.append("|".join(str(v or "") for v in (
                        x.id, kind, w.get("target"), w.get("handle"), w.get("until"),
                        w.get("mesh_wait_id") or w.get("decision_request_id") or w.get("human_gate_ref"),
                        gate)))
                elif x.state == "ready":
                    t = r._task(x.task_id)
                    if not (t and t.get("human_gate")):
                        return ""
                    idle = idle or "a person (human gate)"
                    # the gate's own identity: a gate cleared and raised again is a new state
                    g = t.get("human_gate_info") if isinstance(t.get("human_gate_info"), dict) else {}
                    state.append("|".join(str(v or "") for v in (
                        x.id, "gate", g.get("marker_comment_id") or g.get("marker_created_at")
                        or t.get("updated_at"))))
                else:
                    return ""                    # running, or waiting for code (pipeline/mr/card/queue)
            t = r._task(target[0].task_id)
            labels = {str(l.get("name") if isinstance(l, dict) else l).casefold() for l in (t or {}).get("labels") or []}
            if not t or labels & {"epic", "umbrella"}:
                return ""
            # the waiting card is a release step (no code left, only the release gate: QA, live
            # acceptance, a person's access): those gates attach to release
            me = r._task(a.task_id)
            mine = {str(l.get("name") if isinstance(l, dict) else l).casefold() for l in (me or {}).get("labels") or []}
            if mine & {"release-batch", "kind:release", "kind:review"}:
                return ""
            told = f"{outcome.target}:" + ";".join(sorted(state))
            if not self._marks().claim(IDLE_CARD_TOLD_KEY, told, a.task_id):
                log.info("%s: #%s card wait on #%s accepted: already told, #%s has not changed",
                         r.agent.name, a.task8, outcome.target, outcome.target)
                return ""
            return (f"#{outcome.target} itself waits for {idle}; a release gate does not "
                    "hold development. Do your part now, or name the code in it that you need and wait "
                    "for its merge (`wait_for on=mr project_path=<group>/<project> mr_iid=<iid> until=merged`).")
        except Exception as exc:                 # noqa: BLE001 - an unreadable target: the wait stands
            log.warning("%s: #%s card wait check failed, wait kept: %r", r.agent.name, a.task8, exc)
            return ""

    def drop_sent_back_card_wait(self, a: Attempt, outcome: Outcome, why: str) -> None:
        """End what Mesh recorded for a card wait the runner sends back at its declaration."""
        r = self.runner
        wait_id = str(outcome.typed.get("wait_id") or "")
        if not wait_id:
            return
        try:
            raw = self._marks().get_raw(WAIT_RESOLVE_KEY, a.task_id)
            pending = self._call("_wait_resolve_record", self.wait_resolve_record, raw[0] if raw else None)
            if pending is None or pending["wait"] == wait_id:
                self._call("_queue_wait_resolve", self.queue_wait_resolve, a, wait_id, "cancelled", why)
            wait = {"kind": "card", "target": outcome.target, "mesh_wait_id": wait_id,
                    "card_condition": (outcome.extra or {}).get("card_condition") or "",
                    "card_dependency": (outcome.extra or {}).get("card_dependency")}
            r.effects.end_unarmed_card_wait(a, wait, f"sent back: {why[:120]}")
        except Exception as e:                   # noqa: BLE001 - bookkeeping never blocks the send-back
            log.warning("%s: #%s sent-back wait %s not ended in Mesh: %r", r.agent.name, a.task8,
                        wait_id[:8], e)

    def deployed_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        """Text for a card wait ``until=deployed`` on X when an open or merged merge request of X is in a
        repository the deploy inventory lists without a live-commit source (``type: none``)."""
        r = self.runner
        if (outcome.kind != "card" or not outcome.target or not r.cfg.deploy_inventory
                or (outcome.extra or {}).get("card_condition") != "deployed"):
            return ""
        try:
            repos = deploy_inventory.load(r.cfg.deploy_inventory)
            if repos is None:
                log.warning("%s: #%s deploy inventory %s unreadable, until=deployed wait kept",
                            r.agent.name, a.task8, r.cfg.deploy_inventory)
                return ""
            target = r.mesh.task_by_short(str(outcome.target))
            tid = (target or {}).get("id")
            if not tid:
                return ""
            gaps: list[str] = []
            mrs: list[str] = []
            for link in r.mesh.vcs_links(tid):
                if (not isinstance(link, dict) or link.get("deployed_at") or link.get("status") == "closed"
                        or link.get("link_type") not in ("pr", "pull_request", "mr", "merge_request")):
                    continue
                m = GITLAB_MR_URL.match(str(link.get("url") or ""))
                why = deploy_inventory.never_deployed(m[2], repos) if m else ""
                if why:
                    mrs.append(f"{m[2]}!{m[3]}")
                    if why not in gaps:
                        gaps.append(why)
            if not gaps:
                return ""
            told = f"{outcome.target}:deployed:" + ",".join(sorted(mrs))
            if not self._marks().claim(DEPLOYED_WAIT_TOLD_KEY, told, a.task_id):
                log.info("%s: #%s until=deployed wait on #%s accepted: already told", r.agent.name,
                         a.task8, outcome.target)
                return ""
            return (f"#{outcome.target} never becomes `deployed`: " + "; ".join(gaps) + ". No deploy is "
                    f"recorded for {', '.join(mrs)}, so this wait would never end. Wait for what does change: "
                    f"its merge request merging ({mr_merged_wait(mrs[0])}), or stack your branch on its "
                    "branch. If you deploy it by hand, record that deploy on the link and declare this wait "
                    "again.")
        except Exception as exc:                 # noqa: BLE001 - an unreadable target: the wait stands
            log.warning("%s: #%s until=deployed check failed, wait kept: %r", r.agent.name, a.task8, exc)
            return ""

    def asks_an_agent(self, w: dict) -> bool:
        """A ``decision`` wait addressed to an agent."""
        r = self.runner
        if w.get("person_ask"):
            return False
        if w.get("decision_request_id") or w.get("recipient_id"):
            return True
        handle = str(w.get("handle") or "").lstrip("@")
        if not handle:
            return False
        if handle.casefold() == r.agent.name.casefold():
            return True
        return bool(r.effects._resolve_agent(handle, r.me))

    def ci_delivered(self, task_id: str, key: str) -> str:
        r = self.runner
        mark = r.store.mark(r.agent.name, task_id, key)
        return Delivered(mark[0], mark[1]) if mark else ""
