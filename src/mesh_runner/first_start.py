"""Prepare the first real turn and record a successful launch."""
from __future__ import annotations

import json
import logging
import re

from . import prompt as prompts
from . import shared_result_resume
from .mesh import MeshError
from .selection import parse_time
from .store import Attempt
from .wake import foreign_comments

log = logging.getLogger("mesh_runner")
MODEL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-\[\]]{0,63}")   # a name, never a flag
EFFORTS = ("low", "medium", "high", "xhigh", "max")

GAVE_UP_REFED_NOTE = "gave up: started again in a fresh session"   # note of the attempt that gave up and was re-fed
# attempts that did no work of their own: the task left the agent while it was parked
LEFT_WHILE_IDLE = ("task left the agent while waiting", "task left the agent before resuming")

# Why a fresh session started on a card this lane worked on, in the words the agent reads. Keys are the
# restart reasons the launch records (``_record_launch``: restore_session, ownership_return,
# harness_switch, session_missing, session_restart).
FRESH_START_REASONS = {
    "harness_switch": "this lane now runs on another harness ({detail}) and a session cannot move between "
                      "harnesses",
    "session_missing": "your previous session could not be found under the account this lane runs on now",
    "session_unverified": "the restored checkpoint could not prove that it belongs to your previous session",
    "resume_unsupported": "the harness refused to resume your previous session",
    "path_changed": "your working copies moved to other paths and this launch cannot guard the old ones",
    "cwd_or_harness_changed": "this lane's harness or profile directory changed since your previous session",
    "ownership_return": "the card was closed (done or cancelled) and reopened since your previous session",
    "acp_new_attempt": "the card returned to this lane and ACP starts a new session for each attempt",
    "turn_cap": "your previous attempt stopped at the turn cap ({detail})",
    "context_rotation": "one call of your previous session carried more context than this lane's limit, so "
                        "the runner rotated it; the card, its comments and your working copies hold the "
                        "state",
    "gave_up": "the runner gave up on your previous session ({detail}) and nobody above you can take the "
               "card, so it started again in this fresh session; end every turn with exactly one Mesh "
               "turn command",
}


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


def build_prompt(
    runner, task: dict, mode: str, paths: list[str], changed: dict | None = None, attempt_id: str = ""
) -> str:
    """Build the work or review prompt from the current card and the persisted attempt."""
    if attempt_id:
        paths = runner._issued_paths(attempt_id, paths)
    if not str(task.get("description") or "").strip():
        # K5: the prompt carries the description; a listing row may hold it empty, so read the card once
        try:
            full = runner._task(task["id"]) or {}
        except MeshError:
            full = {}
        task = {**task, **{k: full[k] for k in ("description", "open_dependency_count") if k in full}}
    comments = runner._comments(task["id"])
    if mode == "review":
        protocol = prompts.load_preamble(runner.agent.review_prompt_file) if runner.agent.review_prompt_file else ""
        changed = changed or {}
        news, fresh = "", []
        since = parse_time(changed.get("since"))
        if since:
            fresh = foreign_comments(comments, runner.agent_id, since)
            news = prompts.new_comments_block(fresh)
        out = prompts.review_prompt(
            task, runner.agent.name, paths, comments, runner.preamble, protocol,
            changed=changed.get("event", ""), news=news, news_comments=fresh,
            unreviewed_hours=changed.get("unreviewed_hours"), harness=runner._routed_harness,
        )
        pre_digest = str(getattr(runner, "_prechange_digest", "") or "").strip()
        if pre_digest:
            out += (
                "\n[runner] PRE-CHANGE v2 review: to SHIP, the first line of your verdict comment must be "
                "`Verify: SHIP @<40-hex head_sha>` and the body must include `artifact_id=<uuid>`, "
                "`artifact_sha256=<64-hex>`, and `prechange_digest="
                f"{pre_digest}`.\n"
            )
        return out
    stopped = _where_you_stopped(runner, task, paths, comments, attempt_id) if attempt_id else ""
    return prompts.start_prompt(
        task, runner.agent.name, paths, comments, runner.preamble,
        merge=runner.merge_enabled, harness=runner._routed_harness, stopped=stopped,
        evidence=runner._evidence_edges(task["id"], task["id"][:8]),
        named_result=runner.cfg.named_result_wait_prompts,
        **shared_result_resume.prompt_capabilities(runner),
    )


def _where_you_stopped(runner, task: dict, paths: list[str], comments: list[dict], attempt_id: str) -> str:
    """The "where you stopped" block of a fresh session's first prompt on a card this lane already worked
    on: this attempt ran turns and lost its session, or an earlier attempt of this lane on the card ran
    at least one turn. '' for a card the lane never worked on, for review turns, and when the earlier
    session is about to be kept (an ownership return resumes it)."""
    a = runner.store.get(attempt_id)
    if a is None or a.mode != "work":
        return ""
    prev = None if a.turns else runner.store.previous_work(runner.agent.name, a.task_id, a.id)
    if not a.turns and prev is None:
        return ""
    reason = _fresh_start_reason(runner, a, task, prev)
    if reason is None:
        return ""
    mine = [c for c in comments if (c.get("author_id") or (c.get("author") or {}).get("id")) == runner.agent_id
            and not (c.get("body") or "").startswith("[runner")]
    closing = mine[-1] if mine else None
    line = ((prev or a).wait or {}).get("line") or ""
    write_policy = getattr(runner, "_lane_write_policy", None)
    statuses = [(p, runner._git_status(p, write_policy=write_policy)) for p in paths]
    return prompts.where_you_stopped_block(reason, closing, line, _linked_merge_requests(runner, task), statuses,
                                           harness=runner._routed_harness)


def _fresh_start_reason(runner, a: Attempt, task: dict, prev: Attempt | None) -> str | None:
    """Why this session is new, in plain words; None when the earlier session will be kept."""
    words = runner.FRESH_START_REASONS
    if a.turns:
        code, detail = "session_missing", ""
        for _, kind, raw in runner.store.events(a.id):       # the latest recorded cause wins
            if kind == "restore_session":
                try:
                    info = json.loads(raw)
                except ValueError:
                    continue
                if info.get("intent") == "start":
                    code = info.get("reason") or code
            elif kind == "harness_switch":
                code, detail = kind, raw
            elif kind == "session_missing":
                code = kind
            elif kind == "session_restart":
                code = raw or "session_missing"
        return words.get(code, "your previous session ended ({code})").format(detail=detail, code=code)
    keep, why, _ = runner._ownership_return_verdict(a, task)
    if keep:
        return None
    if why in words:
        return words[why].format(detail="")
    note = (prev.note if prev else "") or ""
    if note.startswith(GAVE_UP_REFED_NOTE):
        return words["gave_up"].format(detail=note[len(GAVE_UP_REFED_NOTE) + 2:][:200])
    if cap := re.search(r"stopped after (\d+) turns", note):
        return words["turn_cap"].format(detail=f"{cap[1]} turns")
    if note.startswith(LEFT_WHILE_IDLE) or note.startswith("task left the agent"):
        return "the card left this lane and came back since your previous attempt ended"
    return ("your previous attempt on this card ended" + (f" ({note[:200]})" if note else "")
            + " and a new attempt started")


def _linked_merge_requests(runner, task: dict) -> list[str]:
    """The card's merge request links, when the task data has them (``vcs_links``) or says it has some
    (``vcs_link_count``); an unreadable list is left out."""
    links = task.get("vcs_links")
    if not isinstance(links, list):
        if not task.get("vcs_link_count"):
            return []
        try:
            links = runner.mesh.vcs_links(task["id"])
        except (MeshError, OSError):
            return []
    out = []
    for link in links:
        if not isinstance(link, dict) or link.get("link_type") not in ("pr", "mr", "merge_request"):
            continue
        state = ", ".join(str(v) for v in (link.get("status"), link.get("pipeline_status")
                                            and f"pipeline {link['pipeline_status']}") if v)
        out.append(f"{link.get('url') or link.get('title') or link.get('external_id')}"
                   + (f" ({state})" if state else ""))
    return out[:10]
