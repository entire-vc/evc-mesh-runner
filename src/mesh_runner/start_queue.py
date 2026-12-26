"""Schedule new attempts within a lane's tick budget."""
from __future__ import annotations

import logging
import time

from . import single_start, source_review, work_slots

log = logging.getLogger("mesh_runner")


def start_new(runner, room: int, *, resume_ordinary: bool = False) -> int:
    """With a reserve, resume fast, start fast, then resume and start ordinary work.

    The feed and the per-tick review budget are shared across both groups of new starts.
    """
    runner._pool_hold = ""                   # only what this tick measured
    if room <= 0:
        return room
    paused = runner.paused()
    permissions = []
    if paused:
        runner._break_review_streaks()
        permissions = [
            (tid, permission)
            for tid, permission in single_start.recovery_requests(runner.store, runner.agent.name)
            if single_start.pause_matches(runner, single_start.pause_scope(permission))
        ]
        if not permissions:
            return room
    if time.monotonic() < runner._starts_paused_until or runner._outage_paused():
        runner._break_review_streaks()
        return room
    if runner.host_hold() or not runner.ramp.open():
        runner._break_review_streaks()
        return room                        # host short of memory, overloaded or ramping up: no new sessions
    if runner.pool.disk_hold():
        runner._pool_full()
        runner._break_review_streaks()
        return runner.resume_ready(room, fast=False) if resume_ordinary else room
    reviews = 0
    kept = False                           # the ramp kept this tick's slot for another lane's root
    passed_over: list[str] = []
    runner._ship_declared.clear()
    candidates = (single_start.recovery_candidates(runner, permissions) if paused
                  else ((task, None) for task in runner.queued_candidates()))
    limits = work_slots.Limits.for_lane(runner)
    if work_slots.prioritize_fast(runner):
        candidates = sorted(candidates, key=lambda pair: work_slots.for_task(runner, pair[0]) != "fast")
    for task, permission in candidates:
        work_class = work_slots.for_task(runner, task)
        if resume_ordinary and work_class != "fast":
            room = runner.resume_ready(room, fast=False)
            resume_ordinary = False
            limits = work_slots.Limits.for_lane(runner)
        pause_blocks = single_start.pause_blocks(runner, single_start.pause_scope(permission))
        if (room <= 0 or time.monotonic() < runner._starts_paused_until or pause_blocks
                or not runner.ramp.open()):
            runner._break_review_streaks()
            break                          # a start just paused the agent, an operator token landed, or the ramp spaces starts
        if not limits.allows(room, work_class):
            continue
        runner._between()
        tid = task.get("id") or ""
        if tid in runner._ship_declared:
            continue                       # a pass in this loop parked it on its merge wait: the feed row is stale
        if not runner.ramp.ready(tid, 0 if task.get("human_gate") else runner._ramp_weight(tid)):
            if not kept:
                kept = True
                runner._break_review_streaks()
            continue                       # the ramp keeps the next slot for a heavier wait root
        task.pop("_bob_checkout_pin", None)
        if (task.get("_mode") != source_review.MODE and runner._pool_full()
                and not runner._workspace_candidate_fits(task, task.get("_mode", "work"))):
            if not permission and runner.merge_enabled and task.get("_mode", "work") == "work":
                runner._ship_due_one(tid, task)  # a sessionless merge wait only needs a Mesh checkout
            runner._break_review_streaks()
            continue                       # a later typed decision may need no Git slot
        review = task.get("_mode") == "review"
        if review and reviews >= runner.cfg.review_starts_per_tick:
            continue
        runner._start_held = False
        runner._gate_asked = False
        ordered = "_queue_order_fairness" in task
        if ordered:
            task["_queue_order"] = {"fairness": task.pop("_queue_order_fairness"),
                                    "passed_over": passed_over.copy()}
        try:
            started = (runner._start_one(task, recovery_permission=permission) if permission
                       else runner._start_one(task))
            if review and (started or runner._gate_asked):
                # the per-tick review slot is spent by a review the gate was asked about, not by
                # one held locally: a held review first in the list would otherwise take the only
                # slot every tick, and the reviews after it would never even be tried
                reviews += 1
            if started:
                room -= 1
                limits.started(work_class)
            elif runner._start_held:
                break                          # the gate holds (pool full, …): do not ask per task
            elif ordered:
                passed_over.append(task["id"])
        except Exception as e:
            if review and runner._gate_asked:
                reviews += 1                   # it reached the gate: the slot is spent
            log.warning("%s: start #%s failed: %s", runner.agent.name, task["id"][:8], e)
            runner._backoff_on_input(task, time.monotonic() + runner.cfg.abort_backoff_minutes * 60)
    if resume_ordinary and room > 0:
        return runner.resume_ready(room, fast=False)
    return room
