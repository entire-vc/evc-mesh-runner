"""Prepare the first real turn and record a successful launch."""
from __future__ import annotations

import logging
import re

from . import prompt as prompts
from .store import Attempt

log = logging.getLogger("mesh_runner")
MODEL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-\[\]]{0,63}")   # a name, never a flag
EFFORTS = ("low", "medium", "high", "xhigh", "max")


def prepare(runner, a: Attempt, task: dict) -> tuple:
    """Prepare the first real turn, including recovery before any turn ran."""
    mode, paths = a.mode, a.workspaces
    # a `model:<name>` label picks the model for every turn of this task
    model = next((str(l)[6:].strip() for l in task.get("labels") or [] if str(l).startswith("model:")), "")
    if model and not MODEL_NAME.fullmatch(model):
        log.warning("%s: #%s label model:%s ignored: not a model name", runner.agent.name, a.task8, model[:40])
        model = ""
    if model or runner.store.mark(runner.agent.name, task["id"], "model"):
        runner.store.mark(runner.agent.name, task["id"], "model", model)
    runner.store.mark(runner.agent.name, task["id"], "override_harness",
                    runner._routed_harness)
    # an `effort:<level>` label sets the reasoning effort the same way
    effort = next((str(l)[7:].strip().lower() for l in task.get("labels") or []
                   if str(l).startswith("effort:")), "")
    if effort and effort not in EFFORTS:
        log.warning("%s: #%s label effort:%s ignored: not one of %s", runner.agent.name, a.task8,
                    effort[:20], ",".join(EFFORTS))
        effort = ""
    if effort or runner.store.mark(runner.agent.name, task["id"], "effort"):
        runner.store.mark(runner.agent.name, task["id"], "effort", effort)
    if mode != "review":
        runner._mark_in_progress(task)
    changed = runner._review_why.pop(task["id"], None) if mode == "review" else None   # dict or None
    if changed and changed.get("ci_delivery"):
        runner.store.update(a, wait={**(a.wait or {}), "ci_delivery": changed["ci_delivery"]})
    observed = runner._cap_observation(task["id"])
    prompt = runner._first_prompt(task, mode, paths, changed, attempt_id=a.id)
    before_spawn = None
    if observed and observed.wait.get("cap_wake"):
        wait = dict(observed.wait)
        event = wait.pop("cap_wake")
        override = wait.get("cap_override") if not wait.get("cap_override_consumed") else None
        if override:
            # Reserve this exact instruction for the new attempt before
            # spawning. A crash cannot replay it into another attempt.
            consumed = dict(observed.wait)
            consumed.pop("cap_wake", None)
            consumed["cap_override_consumed"] = a.id
            original = dict(observed.wait)

            def before_spawn():
                runner.store.update(observed, wait=consumed)
                runner.store.event(observed.id, "cap_override_reserved", a.id)

            def undo():
                # a refused launch returns the one-time instruction to the pending state
                current = runner.store.get(observed.id)
                if current and (current.wait or {}).get("cap_override_consumed") == a.id:
                    runner.store.update(current, wait=original)
                    runner.store.event(observed.id, "cap_override_returned", a.id)
            before_spawn.undo = undo
            prompt += ("\n\nProject lead changed instructions (this does not mean the awaited target finished)."
                       f"\nComment {override['comment_id']} by {override['author_id']}:\n{override['body']}")
        else:
            prompt += "\n\n" + prompts.wake_prompt(task, event)
        runner.store.update(a, wait={**(a.wait or {}), **wait})
    return prompt, before_spawn, observed


def record_success(runner, a: Attempt, task: dict, observed) -> None:
    mode = a.mode
    # A cold ownership return can have waited in ready on a branch conflict. Spend the
    # handover only after its first actual launch, just as the immediate start does.
    runner.store.mark(runner.agent.name, a.task_id, runner.OWNERSHIP_LOSS, "")
    if observed:
        runner.store.mark(runner.agent.name, task["id"], "cap_observation", "")
    # marks only once the session really started: a failed start must not hold the task
    if mode == "review":
        runner.store.mark(runner.agent.name, task["id"], "review_fed", a.id)
        runner.store.mark(runner.agent.name, task["id"], "review_gate_hold", "")
        runner.store.mark(runner.agent.name, task["id"], "review_unstartable", "")
        runner.store.mark(runner.agent.name, task["id"], "review_unstartable_sig", "")
        runner.store.mark(runner.agent.name, task["id"], "review_gate_hold_n", "")
    elif int(task.get("subtask_count") or 0):
        runner._remember_children(task)
    runner._hold_cache.pop(task["id"], None)
