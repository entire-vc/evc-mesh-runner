"""Delivery holds and operator resolution shared by ordinary and terminal attempts."""

import json
import logging

from . import delivery_recovery, interactive, lifecycle, op_resolve
from .store import OPEN, Attempt, Store, iso

log = logging.getLogger(__name__)


def needs_codex_resolution(attempt: Attempt, intent: dict) -> bool:
    return (attempt.harness == "codex" and intent.get("kind") == "interactive"
            and intent.get("retryable") is not True)


def claude_pending_outbox(attempt: Attempt, intent: dict) -> bool:
    return (attempt.harness == "claude" and intent.get("kind") == "interactive"
            and intent.get("retryable") is not True)


def needs_terminal_resolution(attempt: Attempt, intent: dict) -> bool:
    return needs_codex_resolution(attempt, intent) or (
        claude_pending_outbox(attempt, intent) and bool(intent.get("resolution")))


def operator_cleanup_pending(attempt: Attempt) -> bool:
    return attempt.id in (attempt.wait.get("delivery_resolution_attempt"),
                          attempt.wait.get("codex_resolution_attempt"))  # before the shared hold


def pending_reason(store: Store, task_id: str, *, own_launch: str = "", preserved: str = "", lane: str = "") -> str:
    for attempt in store.delivery_candidates(task_id):
        if attempt.id == own_launch and attempt.state in ("starting", "running"):
            continue
        if attempt.state == lifecycle.ARCHIVED_UNKNOWN:
            if lane:
                from .neurohub_recovery import armed_previous

                preserved = armed_previous(store, task_id, lane)
            if attempt.id == preserved:
                continue
            return "Codex delivery pending" if attempt.harness == "codex" else "Prompt delivery pending"
        intent = attempt.wait.get("interactive_prompt_intent")
        held = isinstance(intent, dict) and (
            needs_terminal_resolution(attempt, intent)
            or (attempt.state == "unknown" and intent.get("retryable") is not True))
        if operator_cleanup_pending(attempt) or held:
            return "Codex delivery pending" if attempt.harness == "codex" else "Prompt delivery pending"
    return ""


def retire_terminal_intent(runner, attempt: Attempt) -> bool:
    if runner._retire_proven_unsent_intent(attempt) or runner._retire_proven_delivered_intent(attempt):
        return True
    intent = attempt.wait.get("interactive_prompt_intent")
    if (not isinstance(intent, dict) or attempt.state in OPEN or not needs_terminal_resolution(attempt, intent)
            or not runner._turn_gone(attempt)):
        return False
    reason = op_resolve.read(runner.cfg.state_dir, attempt.id)
    if reason is None or not delivery_recovery.native_writer_stopped(
            interactive.agent_dir(runner.cfg.state_dir, runner.agent.name), attempt.id, intent,
            attempt.harness, runner.agent.name, runner._tmux):
        return False
    wait = dict(attempt.wait)
    wait.pop("interactive_prompt_intent")
    archive = "operator_resolved_intent:" + attempt.id
    record = json.dumps({"intent": intent, "reason": reason, "at": iso()})
    if not runner.store.update_with_marks(attempt, {archive: record}, expect=attempt.state,
                                          expect_wait=attempt.wait, wait=wait):
        return False
    runner.store.event(attempt.id, "operator_resolution", reason)
    runner.emit("operator_resolution", attempt, reason=reason[:200])
    op_resolve.consume(runner.cfg.state_dir, attempt.id)
    return True


def operator_resolution(runner, attempt: Attempt) -> None:
    """Consume an operator decision only after the driver is gone and cleanup completes."""
    reason = op_resolve.read(runner.cfg.state_dir, attempt.id)
    if reason is None or attempt.state != "unknown":
        return
    if attempt.pid and not runner._turn_over(attempt):
        return
    if operator_cleanup_pending(attempt):
        # Resume interrupted cleanup of this exact decision without replacing the archived intent.
        runner._close_window(attempt)
        runner._finish(attempt, "completed", "operator resolution: " + reason)
    elif not runner._end_unknown(attempt, reason, "operator_resolution", "operator resolution: " + reason):
        return  # The attempt moved; read the token again next pass.
    runner._comment(attempt.task_id, "OPERATOR RESOLUTION: the attempt whose prompt delivery could not be proven is "
                    f"ended ({reason}). Its pending prompt was not replayed; the card starts in a new attempt.",
                    key=f"operator-resolution|{attempt.id}")
    op_resolve.consume(runner.cfg.state_dir, attempt.id)
    log.info("%s: #%s operator resolution: unknown attempt ended (%s)", runner.agent.name, attempt.task8, reason[:120])


def end_unknown(runner, attempt: Attempt, reason: str, event: str, note: str) -> bool:
    """Archive an unproven intent by compare-and-set, without consuming or replaying it."""
    intent = attempt.wait.get("interactive_prompt_intent")
    wait = {k: v for k, v in attempt.wait.items() if k != "interactive_prompt_intent"}
    if event == "operator_resolution":
        wait["delivery_resolution_attempt"] = attempt.id
    archive = "operator_resolved_intent:" + attempt.id
    record = json.dumps({"intent": intent, "reason": reason, "at": iso()})
    if not runner.store.update_with_marks(attempt, {archive: record}, expect="unknown",
                                          expect_wait=attempt.wait, wait=wait):
        return False
    attempt = runner.store.get(attempt.id)
    runner.store.event(attempt.id, event, reason)
    runner._close_window(attempt)
    runner._finish(attempt, "completed", note)
    return True
