"""Review assignment, verdict evaluation, review cap hand-ups, and hold rules."""
from __future__ import annotations

import datetime as dt
import json
import logging
import re
import uuid
import time
from typing import TYPE_CHECKING, Any, Callable

from . import prechange_verdict, review_cap, source_review
from .delivery_resolution import OPERATOR_RESOLUTION_PREFIX
from .gitlab_reads import GitLabDown, GitLabReads, TargetUnreadable
from .mesh import RUNNER_NOTE_PREFIX, MeshError, automation_comment
from .outcome import Outcome, from_typed
from .selection import parse_time
from .wake import (
    GITLAB_MR_URL,
    changed_since,
    foreign_comment,
    foreign_comments,
    gitlab_mr_targets,
    is_human_comment,
    typed_event,
    typed_wait,
    vcs_event,
)
from . import first_start as first_start_mod
from . import marks
from . import runner_env
from . import runner_messages
from . import store as store_mod
from . import wake as wake_mod


if TYPE_CHECKING:
    from .runner import AgentRunner

log = logging.getLogger("mesh_runner")

REVIEW_UNSTARTABLE = marks.MarkKey("review_unstartable", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
REVIEW_UNSTARTABLE_SIG = marks.MarkKey("review_unstartable_sig", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
REVIEW_GATE_HOLD = runner_env.REVIEW_GATE_HOLD_MARK
REVIEW_GATE_HOLD_N = marks.MarkKey("review_gate_hold_n", scope=marks.TASK_SCOPE, codec=marks.INT, default=None)
REVIEW_UNSTARTABLE_TOLD = marks.MarkKey(
    "review_unstartable_told", scope=marks.TASK_WIDE_SCOPE, codec=marks.STR, default=""
)
REVIEW_FED = marks.MarkKey("review_fed", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
REVIEW_REFEED_UNVERDICTED = marks.MarkKey(
    "review_refeed_unverdicted", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
REVIEW_REJECTED = marks.MarkKey("review_rejected", scope=marks.TASK_SCOPE, codec=marks.BOOL, default=None)


class ReviewCoordinator:
    """Coordinate review queues, verdict parsing, hold gates, and review cap hand-ups."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner

    def _marks(self) -> marks.MarkStore:
        r = self.runner
        return marks.MarkStore(r.store, agent=getattr(getattr(r, "agent", None), "name", None))

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> ReviewCoordinator:
        coord = getattr(runner, "_review_coordinator", None)
        if coord is not None and getattr(coord, "runner", runner) is runner:
            return coord
        return cls(runner)

    def _call(self, name: str, fallback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self.runner, name, None)
        return fn(*args, **kwargs) if fn is not None else fallback(*args, **kwargs)

    @staticmethod
    def qa_infra_refusal(reason: str) -> bool:
        # Finite machine tags only: unknown classes are not reviewer/capacity verdicts.
        # A route sibling's missing pool/controller evidence can recover off-card, and so can a
        # route/quota refusal (a routing rule change, a restored pool, a quota reset).
        # Only the route's explicit temporary class is retryable; the generic strict
        # independence refusal and its diagnostic trace do not prove a temporary cause.
        return bool(re.match(
            r"^(?:route: )?(?:qa_no_selection:(?:sibling_evidence_unknown|no_available_route|"
            r"independent_route_temporarily_unavailable)(?:\s|$)"
            r"|qa_(?:artifact_unresolved|fail_closed):)", reason))

    @staticmethod
    def review_state_sig(task: dict) -> str:
        """What a retry of a refused review can depend on, read off the card: its status, assignee and labels."""
        labels = sorted(str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or [])
        return json.dumps([task.get("status_id") or task.get("status") or "", task.get("assignee_id") or "", labels])

    @staticmethod
    def hours_since(since: dt.datetime) -> int:
        return int((store_mod.now() - since).total_seconds() // 3600)

    @staticmethod
    def heads(targets: list[tuple[str, str]], gl: GitLabReads | None) -> list[str] | None:
        """Heads of the linked merge requests; empty = none known; None = GitLab is down
        right now (a verdict on a commit waits for it)."""
        out = []
        for _kind, target in targets if gl else []:
            try:
                sha = str(gl.get_mr(target).get("sha") or "").lower()
            except GitLabDown:
                return None
            except TargetUnreadable:
                continue
            if sha:
                out.append(sha[:40])
        return out

    def own_hold_hours(self) -> float:
        r = self.runner
        own = r.agent.review_own_hold_hours
        return r.cfg.review_own_hold_hours if own is None else own

    def verdict_re(self, own: bool = False) -> re.Pattern | None:
        r = self.runner
        key = "review_own_verdict_pattern" if own else "review_verdict_pattern"
        raw = getattr(r.agent, key)
        raw = getattr(r.cfg, key) if raw is None else raw
        return re.compile(raw, re.I | re.M) if raw else None

    def has_verdict_candidate(self, comments: list[dict], since: dt.datetime, theirs, mine) -> bool:
        r = self.runner
        for c in reversed(comments):
            at = parse_time(c.get("created_at"))
            if at is None or at < since:
                break
            body = c.get("body") or ""
            if body.lstrip().startswith(("[runner", "[fiddler]", "🤖 auto:")):
                continue
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            pattern = mine if author == r.agent_id else theirs
            if pattern is None:
                continue
            if any(not runner_env.ENUMERATED_VERDICTS.search(runner_messages.verdict_line(body, m)[0]) for m in pattern.finditer(body)):
                return True
        return False

    def verdict_event(self, comments: list[dict], since: dt.datetime, heads, hit: list | None = None,
                      task: dict | None = None) -> str:
        """The newest review verdict written at or after ``since`` by anyone (the author
        may run the reviewer itself and post the verdict as its own comment, then it is
        the anchor of ``since``): after SHIP the author merges, after DO-NOT-SHIP it fixes.
        A verdict naming a commit counts only on the head of a linked merge request when
        those heads are known (``heads()``: shas, empty = no linked MR, None = cannot tell now).
        For task-scoped no-MR PRE-CHANGE reviews, SHIP must pass ``prechange_verdict.validate_verdict``
        (exact contract, route record, actor and native execution attestation).
        ``hit``, when given, receives the comment that carries the verdict."""
        r = self.runner
        theirs = self._call("_verdict_re", self.verdict_re)
        mine = self._call("_verdict_re", lambda own=True: self.verdict_re(own=own), own=True)
        if not self._call("_has_verdict_candidate", self.has_verdict_candidate, comments, since, theirs, mine):
            return ""
        tid = prechange_verdict.infer_task_id(comments, task=task)
        home = prechange_verdict.resolve_home(getattr(r, "cfg", None), task=task)
        mesh = getattr(r, "mesh", None)
        route = prechange_verdict.lookup_route(tid, home, mesh)
        route_record, store_error = route.record, route.error
        durable_prechange = self._call("_has_durable_prechange_mark", r._coord("gate").has_durable_prechange_mark, tid) or route.known
        may_be_truncated = len(comments) >= 20
        if route.inactive:
            closed_at = route.closed_at
            historical = (route.record.get("state") == "signed" and closed_at is not None
                          and since.timestamp() < closed_at)
            # The hand-back still needs its signed proof. Later verdicts belong to a new stage.
            comments = route.stage_comments(comments, historical=historical, since=since.timestamp())
            if not historical:
                route_record, durable_prechange = None, False
        has_marker = prechange_verdict.has_prechange_marker(comments)
        contract_comments = comments
        if (not has_marker and tid and may_be_truncated
                and mesh is not None and hasattr(mesh, "comments_all")):
            try:
                full_comments = mesh.comments_all(tid)
            except MeshError:
                store_error = store_error or "prechange task state unavailable: Mesh comments unreadable"
            else:
                if route.inactive and isinstance(full_comments, list):
                    full_comments = route.stage_comments(full_comments, historical=historical, since=since.timestamp())
                if isinstance(full_comments, list) and prechange_verdict.has_prechange_marker(full_comments):
                    has_marker = True
                    contract_comments = full_comments
        contract, result_comment, contract_err = (
            prechange_verdict.extract_contract_with_comment(contract_comments, task=task, route_record=route_record)
            if (has_marker or route_record is not None or durable_prechange)
            else (None, None, "")
        )
        is_legacy_v1 = bool(contract is not None and contract_err == "v1"
                            and route_record is None and not store_error and not durable_prechange)
        is_prechange_v2 = (not is_legacy_v1) and bool(
            has_marker or route_record is not None or store_error or durable_prechange
        )
        if not is_legacy_v1 and tid and (
                isinstance(route_record, dict)
                or (isinstance(contract, dict) and contract.get("version") == 2)):
            self._call("_remember_prechange_v2_known", r._coord("gate").remember_prechange_v2_known, tid)

        for c in reversed(comments):
            at = parse_time(c.get("created_at"))
            if at is None or at < since:
                break
            body = c.get("body") or ""
            if body.lstrip().startswith(("[runner", "[fiddler]", "🤖 auto:")):
                continue
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            pattern = mine if author == r.agent_id else theirs
            if pattern is None:
                continue
            found = [m for m in pattern.finditer(body)
                     if not runner_env.ENUMERATED_VERDICTS.search(runner_messages.verdict_line(body, m)[0])]
            if not found:
                continue
            m = found[-1]
            groups = m.groupdict()
            sha = (groups.get("sha") or "").lower()
            if sha and not is_prechange_v2:
                known = heads()
                if known is None:
                    continue                    # cannot tell the head now: next pass
                if known and not any(h.startswith(sha) or sha.startswith(h) for h in known):
                    continue                    # a verdict on an older commit
            if is_prechange_v2:
                verdict_token = str(groups.get("verdict") or m.group(0)).upper()
                if "DO-NOT-SHIP" in verdict_token or "DO-NOT-SHIP" in m.group(0).upper():
                    ok, why = prechange_verdict.validate_rejection(
                        None if contract_err else contract, route_record, c,
                        sha=sha, result_comment=result_comment,
                        store_error=store_error or contract_err,
                    )
                else:
                    ok, why = prechange_verdict.validate_verdict(
                        None if contract_err else contract, route_record, c,
                        task=task, result_comment=result_comment,
                        store_error=store_error or contract_err,
                    )
                if not ok:
                    log.warning("%s: #%s prechange verdict rejected (%s)",
                                getattr(getattr(r, "agent", None), "name", "runner"),
                                (tid or "?")[:8], why)
                    continue
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            line = runner_messages.verdict_line(body, m)[1].strip() or m.group(0).strip()
            if hit is not None:
                hit.append(c)
            return f"review verdict {groups.get('verdict') or m.group(0)} by {who}: {line[:200]}"
        return ""

    def own_work(self, task_id: str, comments: list[dict]):
        """The agent's newest work attempt on this task that did work of its own:
        (attempt, end of its last turn, the agent's last comment in it). A task that
        left the agent while it was parked, or an attempt that never ran a turn, is
        not the agent's work. The end is the agent's own last comment in the attempt
        (Mesh clock, the same clock as everyone else's comments); without one, the
        end of its last turn — never when the runner noticed the attempt closed."""
        r = self.runner
        best = None
        completed = (r.store.by_agent_task_state(r.agent.name, task_id, ("completed",))
                     if hasattr(r.store, "by_agent_task_state")
                     else r.store.by_state(r.agent.name, ("completed",)))
        for a in completed:
            if a.task_id != task_id or a.mode != "work" or not a.turns or a.note.startswith(first_start_mod.LEFT_WHILE_IDLE):
                continue
            closed = parse_time(a.updated_at)
            if closed is None:
                continue
            end = min(t for t in (closed, parse_time(a.leader_done_at)) if t)
            begun = parse_time(a.created_at) or end
            last = None
            for c in comments:
                at = parse_time(c.get("created_at"))
                author = c.get("author_id") or (c.get("author") or {}).get("id")
                if (author == r.agent_id and at and begun - runner_env.CLOCK_SLACK <= at <= closed + runner_env.CLOCK_SLACK
                        and not (c.get("body") or "").startswith("[runner")):   # the runner writes as the agent
                    last = c
            if last is not None:
                end = parse_time(last["created_at"])
            if best is None or end > best[1]:
                best = (a, end, last)
        return best

    def task_heads(self, task_id: str) -> list[str] | None:
        """Heads of the task's linked GitLab merge requests (``_heads``); None = cannot tell now."""
        r = self.runner
        try:
            links = r.mesh.vcs_links(task_id)
        except MeshError:
            return None
        gl = GitLabReads(r) if r.gitlab else None
        targets = [("mr", t) for t in gitlab_mr_targets(links, r.gitlab.base_url)] if gl else []
        return self._call("_heads", self.heads, targets, gl)

    def own_declared_wait(self, task: dict) -> Outcome | None:
        """The wait this agent still holds on the card in Mesh (its typed ``wait_for`` / ``ask_human`` /
        ``ask_agent``), as an Outcome; None when it holds none, Mesh cannot be read, or the wait is one this
        runner does not act on. Text in the agent's comments is not read."""
        r = self.runner
        try:
            wait = r.mesh.active_wait(task["id"], r.agent_id)
        except (MeshError, OSError):
            return None
        if not isinstance(wait, dict) or not wait.get("id"):
            return None
        declared = from_typed({"kind": "wait", "wait_id": wait["id"]}, wait, store_mod.now(), task["id"][:8],
                              merge=r.merge_enabled, shared_result=r.cfg.shared_result_waits)
        if declared.extra.get("ci_default") or declared.extra.get("mr_default"):
            declared = r._default_baseline(declared)
        return declared if declared.kind != "unparsed" else None

    def review_event(self, task: dict, since: dt.datetime, declared: Outcome | None, comments: list[dict]) -> str:
        """What happened on this task after ``since`` that the agent has not seen
        ('' = nothing): a review verdict, someone else's comment, a change on its linked merge requests
        (merged, closed, a new head, a pipeline finished), or the wait the agent still holds in Mesh
        (``declared``, see ``_own_declared_wait``) being over."""
        r = self.runner
        if not hasattr(r, "_review_ci_delivery"):
            r._review_ci_delivery = {}
            r._review_ci_observation = {}
        r._review_ci_delivery.pop(task["id"], None)
        if declared and declared.kind == "blocking":
            # a question to a human: only a person's answer (a comment) or the gate it raised
            # being lifted ends it. Under a standing human_gate, agent/bot notes (alerts,
            # @-mentions) do not wake it. When no gate is set on this path (the card went to
            # review in the same turn), "no gate" says nothing; only a seen set -> cleared does.
            foreign = foreign_comments(comments, r.agent_id, since)
            if task.get("human_gate"):
                foreign = [x for x in foreign if is_human_comment(x)]
            c = foreign[-1] if foreign else None
            if c:
                who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
                return f"{who} commented: {(c.get('body') or '')[:300]}"
            if task.get("human_gate"):
                self._marks().set(runner_env.GATE_SEEN_MARK, True, task["id"])
                return ""
            seen = self._marks().get_entry(runner_env.GATE_SEEN_MARK, task["id"])
            seen_at = seen.at if seen else None
            return "the human gate on your question was lifted" if seen_at and seen_at > since else ""
        try:
            links = r.mesh.vcs_links(task["id"])
        except MeshError:
            links = []
        gl = GitLabReads(r) if r.gitlab else None
        targets = [("mr", t) for t in gitlab_mr_targets(links, r.gitlab.base_url)] if gl else []
        event = self._call(
            "_verdict_event",
            self.verdict_event,
            comments,
            since,
            lambda: self._call("_heads", self.heads, targets, gl),
            task=task,
        )
        if event:
            return event
        c = foreign_comment(comments, r.agent_id, since)
        if c:
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            return f"{who} commented: {(c.get('body') or '')[:300]}"
        ci_delivered = lambda key: self._call(
            "_ci_delivered",
            lambda tid, k: r._coord("wake").ci_delivered(tid, k),
            task["id"],
            key,
        )
        if declared and typed_wait(declared.extra):
            r._review_ci_observation[task["id"]] = "unknown"
            try:
                observation = {}
                event = typed_event(gl, declared.kind, declared.target, declared.extra, ci_delivered, observation)
                r._review_ci_observation[task["id"]] = "changed" if event else "unchanged"
                if event:
                    r._review_ci_delivery[task["id"]] = observation
                return event
            except Exception:
                log.info("%s: #%s typed VCS wait UNKNOWN; baseline retained", r.agent.name, task["id"][:8])
                return ""
        event = vcs_event(links, since, runner_env.SELF_ECHO)
        if event:
            return event
        if declared and declared.kind in ("pipeline", "mr"):
            if gl and (declared.kind, declared.target) not in targets:
                targets.insert(0, (declared.kind, declared.target))
        elif declared and declared.is_wait:
            wait = {"kind": declared.kind, "target": declared.target, "handle": declared.handle,
                    "until": declared.until.isoformat() if declared.until else "", "since": store_mod.iso(since),
                    "started": store_mod.iso(since)}
            event = wake_mod.check(r.mesh, r.cats, None, task, wait, r.agent_id, [], store_mod.now(),
                                    max_wait=dt.timedelta(days=3650))
            if event:
                return f"your {declared.line.strip()[:120]} is over: {event}"
        for kind, target in targets:
            try:
                event = changed_since(gl, kind, target, since, runner_env.SELF_ECHO)
            except GitLabDown:
                break
            except Exception as e:        # unreadable: no event, the hold stands
                log.info("%s: #%s %s %s unreadable: %s", r.agent.name, task["id"][:8], kind, target, e)
                continue
            if event:
                return event
        return ""

    def unstartable_hold(self, task: dict, comments: list[dict]) -> str:
        """A refused review sleeps until a comment or its bounded retry.
        Infrastructure recovery can happen without changing the card; reviewer absence cannot."""
        r = self.runner
        mark_store = self._marks()
        stuck = mark_store.get_entry(REVIEW_UNSTARTABLE, task["id"])
        if stuck is not None and r.cfg.review_gate_hold_minutes <= 0:
            mark_store.clear(REVIEW_UNSTARTABLE, task["id"])      # the feature was turned off
            stuck = None
        if stuck is None:
            return ""
        infra = self._call("_qa_infra_refusal", self.qa_infra_refusal, stuck.value)
        label = "QA infrastructure unavailable" if infra else "no reviewer could start it"
        held_since = stuck.at or store_mod.now()
        retry = dt.timedelta(minutes=r.cfg.review_unstartable_retry_minutes)
        tid = task["id"]
        if foreign_comment(comments, r.agent_id, held_since) is None:
            if retry <= dt.timedelta(0) or store_mod.now() - held_since < retry:
                if retry > dt.timedelta(0):          # a cached hold must not outlive the retry moment
                    left = (held_since + retry - store_mod.now()).total_seconds()
                    r._hold_deadline[tid] = time.monotonic() + max(left, 0)
                return f"review: {label}; waits for a new comment or a retry"
            sig = mark_store.get(REVIEW_UNSTARTABLE_SIG, tid)
            # Probe infrastructure again after the retry even if card metadata did not change.
            # The ordinary reviewer-absence hold still needs an observable card change.
            state_sig = self._call("_review_state_sig", self.review_state_sig, task)
            if not infra and sig and sig == state_sig:
                # the retry moment came but nothing on the card moved: the gate would say the same
                r._hold_deadline[tid] = time.monotonic() + retry.total_seconds()
                return "review: no reviewer could start it; waits for a new comment or a change on the card"
            # a retry on a changed card: the streak stays, so a refusal is one hold, not a new grace window
            mark_store.touch(REVIEW_GATE_HOLD, tid)
        else:
            mark_store.clear(REVIEW_GATE_HOLD, tid)
            mark_store.clear(REVIEW_GATE_HOLD_N, tid)
        mark_store.clear(REVIEW_UNSTARTABLE, tid)
        mark_store.clear(REVIEW_UNSTARTABLE_SIG, tid)
        return ""

    def review_hold(self, task: dict) -> str:
        """The queue feeder's review rules: a card this agent just sent to review waits 10 min;
        the agent's own work waits for someone else to review it, until something it
        has not seen happens (a comment, a verdict, its MR merged or its pipeline done,
        its own wait over): then it is fed once with what changed. Past
        ``review_own_hold_hours`` with nothing, it is fed once to route it on. At no age
        is the author given the accept protocol on its own work unless someone else
        commented or a SHIP verdict came since. Once fed it is not fed again for a day
        unless someone else wrote on it."""
        r = self.runner
        r._review_why.pop(task["id"], None)
        comments = r._comments(task["id"])
        standing = self._call("_unstartable_hold", self.unstartable_hold, task, comments)
        if standing:
            return standing
        updated = parse_time(task.get("updated_at"))
        last = comments[-1] if comments else {}
        last_author = last.get("author_id") or (last.get("author") or {}).get("id")
        last_body = str(last.get("body") or "").lstrip().removeprefix(RUNNER_NOTE_PREFIX).lstrip()
        if (updated and store_mod.now() - updated < runner_env.REVIEW_MIN_AGE
                and last_author == r.agent_id and not last_body.startswith(OPERATOR_RESOLUTION_PREFIX)):
            return "review: just sent by this agent"
        mark_store = self._marks()
        fed = mark_store.get_entry(REVIEW_FED, task["id"])
        fed_at = fed.at if fed else None
        ending = self._call("_review_ending", self.review_ending, fed.value) if fed and fed_at else ""
        if ending == "none":
            # the fed review ended without anything it decided (a harness error, an unknown attempt
            # closed by the quiet rule or an operator, no readable outcome): nobody reviewed the card,
            # so it is fed again now, not after the refeed window. Review starts are not under the
            # work start cap, so the same cap bounds these refeeds here; past it the card goes up.
            cap = r.cfg.daily_start_cap
            if cap:
                held = self._call("_review_cap_hold", self.review_cap_hold, task, comments, cap)
                if held:
                    return held
            if mark_store.claim(REVIEW_REFEED_UNVERDICTED, fed.value, task["id"]):
                log.info("%s: #%s review fed again: attempt %s ended without a verdict",
                         r.agent.name, task["id"][:8], fed.value[:8])
            fed_at = None
        elif ending == "verdict" and review_cap.clear_streak(r.store, r.agent.name, task["id"]):
            log.info("%s: #%s review verdict: the run of review hand-ups is over", r.agent.name, task["id"][:8])
        hours = self._call("_own_hold_hours", self.own_hold_hours)
        own = self._call("_own_work", self.own_work, task["id"], comments)
        declared = self._call("_own_declared_wait", self.own_declared_wait, task) if own else None
        own_typed = bool(declared and typed_wait(declared.extra))
        if own and (own_typed or not (fed_at and fed_at > own[1])):
            event_since = max(own[1], fed_at) if own_typed and fed_at else own[1]
            event = self._call("_review_event", self.review_event, task, event_since, declared, comments)
            if event:
                # the next step is the author's (merge, acceptance, a fix, a new request): fed
                # once with what changed; after that the refeed rule below decides. Only a
                # reviewer's word (someone else's comment, a SHIP verdict) lets it accept.
                reviewed = (event.startswith("review verdict SHIP ")
                            or foreign_comment(comments, r.agent_id, own[1]) is not None)
                r._review_why[task["id"]] = {"event": event, "since": store_mod.iso(own[1])}
                # durable (survives a restart): the hold below says so and never retries a rejection
                mark_store.set(REVIEW_REJECTED, event.startswith("review verdict DO-NOT-SHIP "), task["id"])
                if getattr(r, "_review_ci_delivery", {}).get(task["id"]):
                    r._review_why[task["id"]]["ci_delivery"] = r._review_ci_delivery[task["id"]]
                if not reviewed:
                    r._review_why[task["id"]]["unreviewed_hours"] = self._call("_hours_since", self.hours_since, own[1])
                return ""
            if own_typed and getattr(r, "_review_ci_observation", {}).get(task["id"]) == "unknown":
                return "review: typed VCS wait UNKNOWN; baseline retained"
            if store_mod.now() - own[1] < dt.timedelta(hours=hours):
                return "review: the agent's own work; waits for someone else to review it"
            if self._call("_own_wait_pending", self.own_wait_pending, declared, own[1]):
                # the card went to review without the author (its MR merged mid-turn) and the
                # author's last word is a WAIT that is not over: that wait stands. Feeding it as
                # a QA launch of its own work is refused by the gate (author = reviewer) every
                # 10 min; _review_event above already wakes it when the wait ends.
                return "review: the agent's own declared wait is not over"
            # nobody looked at it for the whole window: the author routes it, not accepts it
            self._call("_unreviewed", self.unreviewed, task, own[1])
            return ""
        rejected = mark_store.get(REVIEW_REJECTED, task["id"])
        if fed_at and rejected is True and not foreign_comment(comments, r.agent_id, fed_at):
            # a rejection is never retried: not after a restart, not after the refeed window;
            # only a new comment from someone else reopens it
            return "review: already reviewed (DO-NOT-SHIP); waits for a new comment"
        refeed_max = self._call("_refeed_max", self.refeed_max)
        if fed_at and store_mod.now() - fed_at < refeed_max and not foreign_comment(comments, r.agent_id, fed_at):
            return "review: already reviewed; waits for a new comment"
        if (own and not foreign_comment(comments, r.agent_id, own[1])
                and not self._call(
                    "_ship_since",
                    lambda t, cmts, s: r._coord("merge").ship_since(t, cmts, s),
                    task, comments, own[1],
                )):
            self._call("_unreviewed", self.unreviewed, task, own[1])         # fed again later: still its own, still unreviewed
        return ""

    def review_without_verdict(self, attempt_id: str) -> bool:
        """The review attempt ``attempt_id`` is over and decided nothing: its last word was no verdict
        and it ended as a failure (failed, an unknown delivery closed without proof, or a turn without a
        readable outcome). A verdict is a readable outcome other than NEXT that no failure followed: a
        NEXT, then a turn that died, is no review. A live attempt, one whose last outcome decided, or one
        completed for another reason (the card left review, the author's own resend) keeps its feed. A
        readable outcome recorded without its kind (before this rule) counts as a verdict."""
        return self._call("_review_ending", self.review_ending, attempt_id) == "none"

    def review_ending(self, attempt_id: str) -> str:
        """How the review attempt ``attempt_id`` ended: ``none`` (see ``_review_without_verdict``),
        ``verdict`` (it is over and its last readable outcome decided), or '' (live, unknown, not a
        review, or completed for another reason with nothing decided)."""
        r = self.runner
        a = r.store.get(attempt_id) if attempt_id else None
        if not a or a.mode != "review" or a.state not in (*runner_env.FINISHED_ATTEMPT, "aborted-notified"):
            return ""
        decided, failed = False, a.state == "failed"
        for _at, kind, detail in r.store.events(a.id):
            if kind == "readable_outcome":
                decided = detail != "next"
            elif kind in runner_env.REVIEW_NO_VERDICT_EVENTS:
                decided, failed = False, True
        if decided:
            return "verdict"
        return "none" if failed else ""

    def review_cap_hold(self, task: dict, comments: list[dict], cap: int) -> str:
        """The fed review ended without a verdict: '' feeds it again, else why not.

        ``cap`` review attempts that held a round since the count's floor (UTC midnight, or the last
        reset when later; an attempt the infrastructure stopped before its first round is not counted)
        and the card is not held silently until midnight: it is handed up the chain (lane -> lead ->
        ... -> ops, ``_lead_chain``) with a note on the card and a request card for that lead, and
        waits. Someone else's comment on the card after the hand-up (the lead's word), or an operator's
        ``rearm-review``, starts the count again; a reviewer reassigned by the lead has a count of its
        own. ``review_cap.HANDUPS_PER_LEVEL`` hand-ups in a row without a verdict and the next one goes
        one level up."""
        r = self.runner
        tid, name = task["id"], r.agent.name
        waiting = review_cap.pending(r.store, name, tid)
        if waiting:
            handed_at = parse_time(waiting.get("at")) or store_mod.now()
            answer = next((c for c in reversed(foreign_comments(comments, r.agent_id, handed_at))
                           if not automation_comment(c)), None)
            if answer is not None:
                who = (answer.get("author_name") or (answer.get("author") or {}).get("name")
                       or answer.get("author_id") or "someone")
                rec = review_cap.record_reset(
                    r.store, name, tid, by=str(who), source="comment",
                    reason=f"comment {str(answer.get('id') or '')[:8]} after the hand-up to {waiting.get('to') or 'nobody'}")
                log.info("%s: #%s review count reset by %s's comment after the hand-up (reset %s)",
                         name, tid[:8], who, rec["id"][:8])
                waiting = None
        since = review_cap.floor(r.store, name, tid)
        starts = r.store.review_starts_today(name, tid, since=since)
        if starts < cap:
            return ""
        if waiting:
            if waiting.get("to_id") and not waiting.get("request"):
                self._call("_review_cap_request", self.review_cap_request, task, waiting, since)          # the notice did not land: again
            return (f"review: {starts} review attempts ended without a verdict; handed to "
                    f"{waiting.get('to') or 'nobody'}, waits for a comment on the card or rearm-review")
        return self._call("_review_cap_hand_up", self.review_cap_hand_up, task, starts, since)

    def review_cap_hand_up(self, task: dict, starts: int, since: dt.datetime) -> str:
        r = self.runner
        tid, name = task["id"], r.agent.name
        prior = review_cap.handup(r.store, name, tid)
        streak = int((prior or {}).get("streak") or 0) + 1
        leads, notes = r._lead_chain(task)
        level = min((streak - 1) // review_cap.HANDUPS_PER_LEVEL, len(leads) - 1) if leads else 0
        target = leads[level] if leads else None
        attempts = "\n".join(self._call("_review_attempt_lines", self.review_attempt_lines, tid, since))
        heads = self._call("_review_mr_heads", self.review_mr_heads, tid)
        floor_text = ("UTC midnight" if since == since.replace(hour=0, minute=0, second=0, microsecond=0)
                      else f"the reset at {since.strftime('%H:%M')} UTC")
        text = (f"⏸ REVIEW CAP: {name} ran {starts} review attempts on this card since {floor_text} and none "
                f"ended with a verdict:\n{attempts}\nMR: {heads}. Reviewer: {name}.\n")
        if target:
            above = f", past {leads[level - 1].get('name')}" if level else ""
            text += (f"Handed to {target.get('name')} (hand-up {streak} in a row without a verdict{above}). "
                     f"The card stays in review with {name}; the next review starts after a comment here from "
                     f"someone other than {name}, or after `mesh-runner rearm-review`. To change the reviewer, "
                     "assign the card to another reviewer.")
        else:
            text += ("No lead to hand it to" + (f" ({'; '.join(notes)})" if notes else "") + ". The next review "
                     f"starts after a comment here from someone other than {name}, after `mesh-runner "
                     "rearm-review`, or tomorrow (UTC).")
        if not r._comment(tid, text, key=f"review-cap|{tid}|{store_mod.iso(since)}|{streak}"):
            return f"review: {starts} review attempts ended without a verdict; the hand-up note failed, retried"
        rec = {"id": str(uuid.uuid4()), "at": store_mod.iso(), "streak": streak, "level": level, "attempts": starts,
               "since": store_mod.iso(since), "to": (target or {}).get("name") or "", "to_id": (target or {}).get("id") or "",
               "request": ""}
        review_cap.record_handup(r.store, name, tid, rec)
        log.info("%s: #%s review cap: %s attempts without a verdict; handed to %s (hand-up %s)",
                 name, tid[:8], starts, rec["to"] or "nobody", streak)
        if target:
            self._call("_review_cap_request", self.review_cap_request, task, rec, since)
        return (f"review: {starts} review attempts ended without a verdict; handed to "
                f"{rec['to'] or 'nobody'}, waits for a comment on the card or rearm-review")

    def review_cap_request(self, task: dict, rec: dict, since: dt.datetime) -> None:
        """A request card for the lead the review went up to (a runner note does not reach an
        addressee by itself). Found again by its marker before a second create; the record keeps its id."""
        r = self.runner
        tid, name = task["id"], r.agent.name
        token = f"review-cap-request:{tid}:{rec['id']}"
        marker = f"[runner {token}]"
        try:
            found = None
            for item in r.mesh.find_tasks(task["project_id"], token):
                card = item if marker in (item.get("description") or "") else r.mesh.task(item["id"])
                card = card.get("task", card) if isinstance(card, dict) else {}
                if marker in (card.get("description") or ""):     # a listing may cut the description
                    found = card
                    break
            if found is None:
                todo = next((s["id"] for s in r.mesh.statuses(task["project_id"])
                             if s.get("category") == "todo"), None)
                attempts = "\n".join(self._call("_review_attempt_lines", self.review_attempt_lines, tid, since))
                heads = self._call("_review_mr_heads", self.review_mr_heads, tid)
                fields = {"title": f"[review-cap] #{tid[:8]}: {rec.get('attempts')} review attempts without a verdict",
                          "description": (f"{marker}\nThe review of task #{tid[:8]} «{task.get('title', '')}» ({tid}) "
                                          f"by {name} ended without a verdict {rec.get('attempts')} times since "
                                          f"{rec.get('since')}; the runner holds it instead of starting it again "
                                          f"(hand-up {rec.get('streak')} in a row).\n\n{attempts}\n\n"
                                          f"MR: {heads}.\n\nDecide how to unblock it and say so "
                                          f"with a comment ON TASK #{tid[:8]}: that comment lets the next review start "
                                          f"and the count starts again. To change the reviewer, assign #{tid[:8]} to "
                                          "another reviewer. Then move this card to done."),
                          "assignee_id": rec["to_id"], "assignee_type": "agent", "priority": "high",
                          "labels": list(runner_env.MENTION_LABELS)}
                if todo:
                    fields["status_id"] = todo
                found = r.mesh.create_task(task["project_id"], fields)
            rec = dict(rec, request=str(found.get("id") or ""))
            review_cap.record_handup(r.store, name, tid, rec)
            log.info("%s: #%s review cap: request #%s for %s", name, tid[:8], rec["request"][:8], rec.get("to"))
        except MeshError as e:
            log.warning("%s: #%s review cap: request card for %s failed: %s", name, tid[:8], rec.get("to"), e)

    def review_attempt_lines(self, tid: str, since: dt.datetime) -> list[str]:
        """One line per review attempt of this agent on the task since ``since``: how it ended."""
        r = self.runner
        out = []
        for a in r.store.review_attempts_since(r.agent.name, tid, since):
            at = parse_time(a.created_at)
            when = at.strftime("%H:%M") if at else "?"
            note = " ".join((a.note or "").split())[:120]
            if not r.store.held_round(a.id):
                how = "infrastructure, no round held, not counted"
            else:
                ending = self._call("_review_ending", self.review_ending, a.id)
                how = {"verdict": "verdict", "none": "no verdict"}.get(ending, a.state)
            out.append(f"- `{a.id[:8]}` {when} UTC: {how}" + (f" ({note})" if note else ""))
        return out or ["- (none recorded)"]

    def review_mr_heads(self, tid: str) -> str:
        """The task's open merge requests with their current head ('none linked' / 'unreadable')."""
        r = self.runner
        try:
            links = r.mesh.vcs_links(tid)
        except MeshError:
            return "unreadable"
        out = []
        for link in links or []:
            if (not isinstance(link, dict) or link.get("status") in ("merged", "closed")
                    or link.get("link_type") not in ("pr", "pull_request", "mr", "merge_request")):
                continue
            m = GITLAB_MR_URL.match(str(link.get("url") or ""))
            ref = f"{m[2]}!{m[3]}" if m else str(link.get("url") or link.get("external_id") or "?")
            head = ""
            if m and r.gitlab is not None:
                try:
                    mr = r.gitlab.get_mr(ref)
                    head = str((mr or {}).get("sha") or "") if isinstance(mr, dict) else ""
                except Exception:              # noqa: BLE001 - the head is a courtesy, not a gate
                    head = ""
            out.append(f"{ref} @ {head[:12]}" if head else f"{ref} (head unread)")
        return ", ".join(out) if out else "none linked"

    def refeed_max(self) -> dt.timedelta:
        r = self.runner
        hours = getattr(r.cfg, "review_refeed_hours", 0) or 0
        return dt.timedelta(hours=hours) if hours > 0 else runner_env.REVIEW_REFEED_MAX

    def own_wait_pending(self, declared: Outcome | None, worked: dt.datetime) -> bool:
        """The agent still holds a wait on the card in Mesh (pipeline, mr, card, decision or time) and it
        is still within its bound. The caller has already seen ``_review_event`` return nothing, so the
        wait is not over."""
        if not (declared and declared.is_wait):
            return False
        if typed_wait(declared.extra):
            return True                  # only its explicit predicate or a real external event ends it
        if declared.kind == "time":
            return True                  # _review_event wakes the author when the moment passes
        # _review_event cannot see a pipeline/mr that was already final when the wait was declared,
        # nor anything without a GitLab client: those holds end after a day, never stand for ever
        return store_mod.now() - worked < self._call("_refeed_max", self.refeed_max)

    def review_gate_refused(self, task: dict, reason: str) -> None:
        """The start gate refused a review feed (reviewer absence or unavailable QA infrastructure).
        A card whose QA cannot start is not retried every few minutes for ever:
        refusals are timed from the first one; past ``review_gate_hold_minutes`` the card gets one
        notice and is left alone until someone else writes on it (assigning a reviewer does)."""
        r = self.runner
        minutes = r.cfg.review_gate_hold_minutes
        if minutes <= 0:
            return
        infra = self._call("_qa_infra_refusal", self.qa_infra_refusal, reason)
        mark_store = self._marks()
        if not infra and not re.search(r.cfg.review_gate_hold_pattern, reason):
            # a quota or capacity hold is not "no reviewer can take it" and breaks the streak
            mark_store.clear(REVIEW_GATE_HOLD, task["id"])
            return
        retry = r.cfg.review_unstartable_retry_minutes
        held = r._gate_hold.get(task["id"])
        if retry > 0 and held:
            # a no-reviewer gate hold must not outlast the review's own retry moment
            r._gate_hold[task["id"]] = (held[0], min(held[1], time.monotonic() + retry * 60), *held[2:])
        first = mark_store.get_entry(REVIEW_GATE_HOLD, task["id"])
        last = first.at if first else None
        since = first.value if first else None
        if since is None or last is None or store_mod.now() - last > runner_env.REVIEW_REFUSAL_GAP:
            mark_store.set(REVIEW_GATE_HOLD, store_mod.now(), task["id"])
            mark_store.set(REVIEW_GATE_HOLD_N, 1, task["id"])
            return
        mark_store.touch(REVIEW_GATE_HOLD, task["id"])     # refreshes the last-refusal time
        n = mark_store.get(REVIEW_GATE_HOLD_N, task["id"])
        refusals = (n if n is not None and n >= 0 else 1) + 1
        mark_store.set(REVIEW_GATE_HOLD_N, refusals, task["id"])
        today = store_mod.now().date().isoformat()
        told = mark_store.get(REVIEW_UNSTARTABLE_TOLD, task["id"])
        if not (told == today and refusals >= runner_env.REVIEW_REFUSALS_AFTER_NOTICE):
            # the card has said its piece today: a comment buys two more refusals, not a whole window
            if store_mod.now() - since < dt.timedelta(minutes=minutes):
                return
        if mark_store.claim(REVIEW_UNSTARTABLE_TOLD, today, task["id"]):
            retry = r.cfg.review_unstartable_retry_minutes
            try:
                explanation = ("QA infrastructure could not verify this review" if infra
                               else "No reviewer could be started for this review")
                action = ("Restore artifact/provenance or routing availability; independence remains required. " if infra
                          else "It needs a reviewer other than its author; ")
                cadence = (f"at most every {int(retry)} min" + ("" if infra else ", and only when the card changed,")
                           if retry > 0 else "only")
                r.mesh.add_comment(task["id"], f"[runner] {explanation} in {int(minutes)} min ({reason[:160]}). "
                                   + action + "The runner tries again " + cadence
                                   + " or as soon as someone comments on the card.",
                                   key=f"review-unstartable|{today}")
            except MeshError as e:
                log.warning("%s: comment on #%s failed: %s", r.agent.name, task["id"][:8], e)
                mark_store.clear(REVIEW_UNSTARTABLE_TOLD, task["id"])   # unclaimed
                return                    # no hold without the notice: the next refusal tries again
        mark_store.set(REVIEW_UNSTARTABLE, reason[:200], task["id"])
        state_sig = self._call("_review_state_sig", self.review_state_sig, task)
        mark_store.set(REVIEW_UNSTARTABLE_SIG, state_sig, task["id"])

    def unreviewed(self, task: dict, since: dt.datetime) -> None:
        r = self.runner
        r._review_why[task["id"]] = {
            "event": "",
            "since": store_mod.iso(since),
            "unreviewed_hours": self._call("_hours_since", self.hours_since, since),
        }

    def card_verdict(self, comments: list[dict]) -> str:
        """The newest review verdict on the card ('SHIP', 'DO-NOT-SHIP' or ''), read as the review gate
        reads one: another author's verdict line, the lane's own only as a plain verdict line, never a
        request that lists both verdicts. No commit is required: a rejection of any head is current
        until a newer verdict outranks it."""
        r = self.runner
        theirs = self._call("_verdict_re", self.verdict_re)
        mine = self._call("_verdict_re", lambda own=True: self.verdict_re(own=own), own=True)
        for c in reversed(comments):
            body = c.get("body") or ""
            if body.startswith("[runner"):
                continue
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            pattern = mine if author == r.agent_id else theirs
            if pattern is None:
                continue
            found = [m.groupdict().get("verdict") or "" for m in pattern.finditer(body)
                     if not runner_env.ENUMERATED_VERDICTS.search(runner_messages.verdict_line(body, m)[0])]
            if found:
                return found[-1]
        return ""

    def awaits_reviewer(self, task: dict, mode: str) -> bool:
        r = self.runner
        return (mode == "review" and bool(r.agent_id)
                and task.get("pre_review_assignee_id") == task.get("assignee_id") == r.agent_id)

    def source_review_candidates(self, held: set[str]) -> list[dict]:
        r = self.runner
        command = getattr(r.agent, "source_review_command", [])
        if not command and not r.agent.manifest_review_enabled:
            return []
        identity = getattr(r, "me", None)
        agent_id = identity.get("id") if isinstance(identity, dict) else None
        if not isinstance(agent_id, str) or not agent_id:
            return []  # no external admission without a known reviewer identity
        external = []
        units = source_review.manifest_review.pending(r) + source_review.discover(
            command, agent_id, r.agent.name, getattr(r.agent, "source_review_timeout_seconds", 3))
        for unit in units:
            tid = unit["source_task_id"]
            if tid in held or any(t["id"] == tid for t in external):
                continue
            try:
                task = r._task(tid)
            except MeshError:
                continue  # an unreadable source never changes the ordinary feed
            if (source_review.source_allowed(r, unit, task)
                    and not r.store.mark(r.agent.name, tid, source_review.mark_key(unit))):
                external.append(dict(task, _mode=source_review.MODE, _source_review=unit))
        return external

    def break_review_streaks(self) -> None:
        """A hold of the whole runner (quota pause, memory, full worktree pool) means the start gate was
        not asked this tick: refusals on either side of it are not consecutive, so the streaks start over."""
        r = self.runner
        if r.cfg.review_gate_hold_minutes > 0:
            self._marks().clear_all(REVIEW_GATE_HOLD)
