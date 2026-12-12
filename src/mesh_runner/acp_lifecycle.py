"""Runner-side settlement and wake rules for the containerized ACP lane."""

import logging

from . import acp_bridge
from .gitlab_reads import GitLabDown, GitLabReads, TargetUnreadable
from .mesh import MeshError
from .wake import gitlab_mr_targets

log = logging.getLogger("mesh_runner")


def settle_result(runner, attempt, task, result, *, changed_session: bool) -> bool:
    """Reconcile a durable Mesh outcome after an ACP wall timeout or telemetry failure."""
    if (attempt.harness != "acp" or not result.finished or not result.session_id or changed_session
            or result.provider_status not in ("telemetry_failed", "max_wall_minutes")):
        return False

    comments = runner._comments(attempt.task_id)
    read = runner._read_outcome(attempt, result, comments)
    if read.deferred:
        runner._defer_outcome_read(attempt)
        return True

    outcome = read.outcome
    if result.provider_status == "max_wall_minutes":
        why = "the ACP turn exhausted its wall time and cannot be retried"
        if outcome is not None:
            runner._forget_lease_mesh_released(attempt, outcome)
            runner._close_no_outcome_window(attempt)
            if outcome.kind == "card":
                runner._drop_sent_back_card_wait(attempt, outcome, why)
            elif wait_id := outcome.typed.get("wait_id"):
                runner._queue_wait_resolve(attempt, wait_id, "cancelled", why)
        runner._give_up(attempt, task, why)
        return True

    if outcome is None:
        return False
    runner._close_no_outcome_window(attempt)
    runner._settle_outcome(attempt, task, result, comments, read)
    return True


def review_wake(runner, attempt, task, wait: dict, comments: list[dict]) -> str:
    """Wake only for a configured reviewer's rejection of this task's current MR head."""
    config = runner.agent.acp if attempt.harness == "acp" and attempt.mode == "work" else None
    if (not config or not config.routing_reviewer_ids or wait.get("kind") != "mr"
            or task.get("human_gate") or not runner.gitlab):
        return ""
    reviewers = tuple(reviewer for reviewer in config.routing_reviewer_ids if reviewer != runner.agent_id)
    baseline = wait.get("mr_state") or wait.get("ci_change") or {}
    head = str(baseline.get("sha") or "")
    reviewer = acp_bridge.rejecting_reviewer(reviewers, comments, wait.get("since", ""), head)
    if not reviewer:
        return ""

    target = wait.get("target", "")
    if not _is_current_head(runner, attempt.task_id, target, head):
        return ""

    wait["acp_routing_verdict"] = {"turn": attempt.turns + 1, "reviewer": reviewer, "target": target, "sha": head}
    wait["met"] = True
    return f"verified review rejection on the current head of {target}"


def record_verifier_failure(runner, attempt, wait: dict, result: dict) -> None:
    config = runner.agent.acp if attempt.harness == "acp" else None
    if (not config or not runner.gitlab or wait.get("kind") != "mr"
            or not acp_bridge.verifier_failed(config.routing_verifier_job, result)):
        return
    try:
        linked = gitlab_mr_targets(runner.mesh.vcs_links(attempt.task_id), runner.gitlab.base_url)
    except MeshError:
        log.info("%s: #%s could not verify MR link for ACP routing", runner.agent.name, attempt.task8)
        return
    target = wait.get("target")
    if target in linked:
        wait["acp_routing_verdict"] = {"turn": attempt.turns + 1, "job": config.routing_verifier_job,
                                       "target": target, "sha": result["row"]["sha"]}


def current_routing_head(runner, attempt) -> tuple[str, str] | None:
    """Verify the wake receipt again just before building the resumed command."""
    verdict = attempt.wait.get("acp_routing_verdict")
    if not isinstance(verdict, dict) or verdict.get("turn") != attempt.turns + 1:
        return None
    target, head = verdict.get("target"), verdict.get("sha")
    if target == attempt.wait.get("target") and _is_current_head(runner, attempt.task_id, target, head):
        return target, head
    return None


def _is_current_head(runner, task_id: str, target: str, head: str) -> bool:
    if not isinstance(target, str) or not target or not acp_bridge.is_mr_head(head) or not runner.gitlab:
        return False
    try:
        if target not in gitlab_mr_targets(runner.mesh.vcs_links(task_id), runner.gitlab.base_url):
            return False
        mr = GitLabReads(runner).get_mr(target)
    except (MeshError, GitLabDown, TargetUnreadable):
        return False
    return mr.get("state") == "opened" and mr.get("sha") == head
