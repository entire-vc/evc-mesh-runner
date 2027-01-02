"""Runner-side settlement and wake rules for the containerized ACP lane."""

import logging
from pathlib import Path

from . import acp_bridge, acp_deployment, checkout_scope
from .adapters.acp import ACPAdapter
from .gitlab_reads import GitLabDown, GitLabReads, TargetUnreadable
from .merge_coordinator import merge_blockers
from .mesh import MeshError
from .wake import gitlab_mr_targets, named_job_rows, split_provider

log = logging.getLogger("mesh_runner")


def resume_receipt_verified(adapter: ACPAdapter, attempt) -> bool:
    """The latest turn must have committed before evc-cli can load its session."""
    try:
        return bool(attempt.log_path) and adapter.session_receipt_verified(
            Path(attempt.log_path), attempt.session_id, attempt.turns)
    except OSError:
        return False


def settle_result(runner, attempt, task, result, *, changed_session: bool) -> bool:
    """Honor durable Mesh outcomes and stop definitively failed, non-resumable ACP turns."""
    if (attempt.harness != "acp" or not result.finished or not result.is_error or not result.session_id
            or changed_session or result.provider_status == "delivery_unknown"):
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
        adapter = runner.adapter_for(attempt.harness)
        if not isinstance(adapter, ACPAdapter) or resume_receipt_verified(adapter, attempt):
            return False
        runner._give_up(attempt, task, f"ACP turn failed ({result.provider_status}); "
                        "no successful session receipt")
        return True
    runner._close_no_outcome_window(attempt)
    runner._settle_outcome(attempt, task, result, comments, read)
    return True


def publication_guard(runner, attempt, publication: acp_bridge.GitLabPublishTarget) -> str:
    """Disable the publisher for a turn when it could replace a reviewed MR."""
    unavailable = ("[runner] Could not verify the linked GitLab MR's review state. "
                   "Do not replace an existing MR or resubmit it for review until its state is known.")
    try:
        targets = gitlab_mr_targets(runner.mesh.vcs_links(attempt.task_id), runner.cfg.gitlab_url)
        linked = [target for target in targets if target.rpartition("!")[0] == publication.project]
        coordinator = runner._coord("merge")
        receipt = coordinator.post_merge_receipt(attempt)
        if not linked or (receipt and receipt["target"] not in linked):
            return unavailable if receipt else ""
        if not runner.gitlab:
            return unavailable
        reads = GitLabReads(runner)
        approved = []
        has_open = has_merged = False
        for target in linked:
            mr = reads.get_mr(target)
            state, head = mr.get("state"), mr.get("sha")
            if state == "closed":
                continue
            if state not in ("opened", "locked", "merged") or not acp_bridge.is_mr_head(head):
                return unavailable
            if state == "merged":
                has_merged = True
            else:
                has_open = True
            if coordinator.ship_on_head(attempt, mr, target, independent_exact=True):
                approved.append((target, head, mr))
    except (MeshError, OSError, GitLabDown, TargetUnreadable):
        return unavailable
    if not approved:
        return unavailable if receipt or (has_merged and not has_open) else ""

    instruction = ("Do not edit, publish, or call finish_task to=review. "
                   "Preserve the reviewed MR and its approved head.")
    if receipt:
        approved = [item for item in approved if item[0] == receipt["target"]]
        if not approved:
            return unavailable
    if len(approved) != 1:
        return f"[runner] Multiple linked GitLab MRs have a current SHIP verdict. {instruction}"
    target, head, mr = approved[0]
    message = f"[runner] Independent review approved {target} at {head}. {instruction}"
    if mr["state"] == "merged" or receipt:
        commit = checkout_scope.merge_commit(mr)
        if (has_open or mr["state"] != "merged" or not acp_bridge.is_mr_head(commit)
                or mr.get("target_branch") != publication.branch
                or (receipt and receipt["commit"] != commit)):
            return unavailable
        message += f" Merged into {publication.branch} at {commit}."
        return message + "\n" + acp_deployment.instruction(runner.gitlab, publication, commit)
    blockers = ["locked state"] if mr.get("state") == "locked" else merge_blockers(mr)
    if blockers:
        return f"{message} Resolve the MR's {', '.join(blockers)} before merging."
    wait = attempt.wait
    merge = wait.get("merge") or {}
    if wait.get("kind") == "merge" and wait.get("target") == target and merge.get("sha") == head and merge.get("gate_failed"):
        return (f"{message} The merge gate failed on this head. Reuse or file a `kind:ops` blocker "
                "with the owner, or use `hand_off` when appropriate. Do not retry the merge wait "
                "until the cause is resolved.")
    if not runner.merge_enabled:
        return f"{message} Report that the runner's merge gate is unavailable."
    project, _, iid = target.rpartition("!")
    return (f"{message} Call `wait_for on=merge project_path={project} mr_iid={iid} after_sha={head}` "
            "with only those target fields. Do not send `until`, `after_status`, or `vcs_link_id`.")


def review_return(runner, attempt) -> bool:
    """A review handback starts a fresh session without the previous attempt's MR wait."""
    config = runner.agent.acp
    if (not config or not config.routing_reviewer_ids or not runner.gitlab
            or attempt.mode != "work" or attempt.turns):
        return False
    previous = runner.store.previous_work(attempt.agent, attempt.task_id, attempt.id)
    if not previous or previous.state != "completed" or previous.harness != "acp":
        return False
    reviewers = tuple(reviewer for reviewer in config.routing_reviewer_ids if reviewer != runner.agent_id)
    try:
        comments = runner.mesh.comments(attempt.task_id)
        targets = gitlab_mr_targets(runner.mesh.vcs_links(attempt.task_id), runner.gitlab.base_url)
        reads = GitLabReads(runner)
        for target in targets:
            mr = reads.get_mr(target)
            if mr.get("state") == "opened" and acp_bridge.rejecting_reviewer(
                    reviewers, comments, previous.turn_started_at or previous.updated_at, mr.get("sha"), attempt.agent):
                return True
    except (MeshError, OSError, GitLabDown, TargetUnreadable):
        log.info("%s: #%s could not verify review return for ACP routing", attempt.agent, attempt.task8)
    return False


def review_wake(runner, attempt, task, wait: dict, comments: list[dict]) -> str:
    """Wake only for a configured reviewer's rejection of this task's current MR head."""
    config = runner.agent.acp if attempt.harness == "acp" and attempt.mode == "work" else None
    if (not config or not config.routing_reviewer_ids or wait.get("kind") != "mr"
            or task.get("human_gate") or not runner.gitlab):
        return ""
    reviewers = tuple(reviewer for reviewer in config.routing_reviewer_ids if reviewer != runner.agent_id)
    baseline = wait.get("mr_state") or wait.get("ci_change") or {}
    head = str(baseline.get("sha") or "")
    reviewer = acp_bridge.rejecting_reviewer(reviewers, comments, wait.get("since", ""), head, attempt.agent)
    if not reviewer:
        return ""

    target = wait.get("target", "")
    if not _is_current_head(runner, attempt.task_id, target, head):
        return ""

    wait["acp_routing_verdict"] = {"turn": attempt.turns + 1, "reviewer": reviewer, "target": target, "sha": head}
    wait["met"] = True
    return f"verified review rejection on the current head of {target}"


def _pipeline_mr(runner, targets: list[str], pipeline_target: str, head: str) -> tuple[str, dict] | None:
    """Resolve a standalone pipeline only through the task's open MR on that exact head."""
    if not isinstance(pipeline_target, str):
        return None
    provider, bare = split_provider(pipeline_target)
    if provider == "github":
        return None
    project, _, pid = bare.rpartition("#")
    if not project or not pid.isdecimal() or not acp_bridge.is_mr_head(head):
        return None
    reads = GitLabReads(runner)
    for target in targets:
        if target.rsplit("!", 1)[0] != project:
            continue
        mr = reads.get_mr(target)
        pipeline = mr.get("head_pipeline") or {}
        if (mr.get("state") == "opened" and mr.get("sha") == head
                and pipeline.get("sha") == head and str(pipeline.get("id")) == pid):
            return target, mr
    return None


def record_verifier_failure(runner, attempt, wait: dict, result: dict) -> None:
    config = runner.agent.acp if attempt.harness == "acp" else None
    if not config or not config.verifier_jobs or not runner.gitlab or wait.get("kind") not in ("mr", "pipeline"):
        return
    pipeline = result.get("pipeline") or {}
    pid = pipeline.get("id")
    if not result.get("jobs") and (pipeline.get("status") != "failed" or type(pid) is not int or pid <= 0):
        return
    target = wait.get("target")
    try:
        linked = gitlab_mr_targets(runner.mesh.vcs_links(attempt.task_id), runner.gitlab.base_url)
        if wait["kind"] == "pipeline":
            if not isinstance(target, str) or not target.endswith(f"#{pid}"):
                return
            matched = _pipeline_mr(runner, linked, target, pipeline.get("sha"))
            if not matched:
                return
            target, mr = matched
            result = {**result, "row": mr}
        elif target not in linked:
            return
        # Aggregate waits report the pipeline, but omit named job receipts.
        if not result.get("jobs") and not (wait.get("ci_change") or {}).get("jobs"):
            project = target.rsplit("!", 1)[0]
            jobs = named_job_rows(runner.gitlab, f"{project}#{pid}", config.verifier_jobs)
            result = {**result, "jobs": jobs}
    except (MeshError, OSError, ValueError, GitLabDown, TargetUnreadable):
        log.info("%s: #%s could not verify MR jobs for ACP routing", runner.agent.name, attempt.task8)
        return
    job = next((name for name in config.verifier_jobs if acp_bridge.verifier_failed(name, result)), None)
    if job:
        wait["acp_routing_verdict"] = {"turn": attempt.turns + 1, "job": job,
                                       "target": target, "sha": result["row"]["sha"]}


def current_routing_head(runner, attempt) -> tuple[str, str] | None:
    """Verify the wake receipt again just before building the resumed command."""
    verdict = attempt.wait.get("acp_routing_verdict")
    if not isinstance(verdict, dict) or verdict.get("turn") != attempt.turns + 1:
        return None
    target, head = verdict.get("target"), verdict.get("sha")
    if attempt.wait.get("kind") == "pipeline" and verdict.get("job") and runner.gitlab:
        try:
            linked = gitlab_mr_targets(runner.mesh.vcs_links(attempt.task_id), runner.gitlab.base_url)
            matched = _pipeline_mr(runner, linked, attempt.wait.get("target"), head)
        except (MeshError, OSError, GitLabDown, TargetUnreadable):
            return None
        return (target, head) if matched and matched[0] == target else None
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
    except (MeshError, OSError, GitLabDown, TargetUnreadable):
        return False
    return mr.get("state") == "opened" and mr.get("sha") == head
