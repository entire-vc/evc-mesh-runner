"""Merge-gate coordination, lead handoffs, and SHIP merge-wait declarations."""
from __future__ import annotations

import datetime as dt
import json
import logging
import re
import sqlite3
import urllib.error
import threading
import time
from typing import TYPE_CHECKING, Any, Callable

from . import checkout_scope, merge_job, merge_order, prechange_verdict, repo_requirements, reviewer_merge, ship_handoff
from .gitlab_reads import GitLabDown, GitLabReads, TargetUnreadable
from .merge_command import MERGE_QUEUED, MERGE_RIGHTS, merge_404, render_argv
from .mesh import MeshError
from .outcome import from_typed
from .selection import parse_time
from .store import Attempt, OPEN
from .wake import PIPELINE_DONE, foreign_comments, gitlab_mr_targets, wakes_on_comment
from . import __version__
from . import merge_command as merge_command_mod
from . import progress
from . import runner_env
from . import runner_messages
from . import store as store_mod
from . import work_slots


if TYPE_CHECKING:
    from .runner import AgentRunner

log = logging.getLogger("mesh_runner")


def merge_blockers(mr: dict) -> list[str]:
    blockers = ["Draft"] if mr.get("draft") or mr.get("work_in_progress") else []
    if "hold" in (mr.get("labels") or []):
        blockers.append("hold")
    return blockers


def reviewer_wait(a: Attempt, wait: dict) -> bool:
    # A sessionless SHIP wait can be fed to the author from the review queue. Only the
    # runner sets this marker, and an agent's later wait on that attempt has its own payload.
    return a.mode == "review" and (a.turns != 0 or wait.get("runner_declared") != "ship")


class MergeCoordinator:
    """Coordinate merge-gate runs, merge-only lead handoffs, and SHIP merge waits."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> MergeCoordinator:
        coord = getattr(runner, "_merge_coordinator", None)
        if coord is not None and getattr(coord, "runner", runner) is runner:
            return coord
        return cls(runner)

    def _call(self, name: str, fallback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self.runner, name, None)
        return fn(*args, **kwargs) if fn is not None else fallback(*args, **kwargs)

    @staticmethod
    def merge_tail(result: tuple[int, str] | None) -> str:
        return f"\nLast merge gate output (exit {result[0]}):\n{result[1]}" if result and result[1] else ""

    POST_MERGE = "post_merge"

    @staticmethod
    def author_merge_wait(a: Attempt, wait: dict | None = None) -> bool:
        if wait is None:
            wait = getattr(a, "wait", None) or {}
        baseline = wait.get("merge") or {}
        return (wait.get("kind") == "merge" and bool(wait.get("mesh_wait_id"))
                and bool(baseline.get("sha")) and not baseline.get("job_trigger") and a.mode == "work")

    def author_merge_receipt(self, a: Attempt) -> dict | None:
        if self.author_merge_wait(a) and (commit := checkout_scope.merge_wake(self.runner, a)):
            return {"target": a.wait["target"], "since": a.wait["since"], "commit": commit}
        return None

    def post_merge_receipt(self, a: Attempt) -> dict | None:
        if a.mode != "work":
            return None
        wait = getattr(a, "wait", None) or {}
        return wait.get(self.POST_MERGE) or self.author_merge_receipt(a)

    def author_in_review(self, a: Attempt, task: dict | None) -> bool:
        r = self.runner
        return (a.mode == "work" and bool(task and r.agent_id
                         and task.get("pre_review_assignee_id") == task.get("assignee_id") == r.agent_id
                         and r.cats.category(task) == "review"))

    def merge_review_webhook(self, a: Attempt, receipt: dict) -> str:
        since = parse_time(receipt.get("since"))
        iid = str(receipt.get("target") or "").rpartition("!")[2]
        if since is None or not iid.isdecimal():
            return ""
        commit = receipt.get("commit")
        for comment in reversed(self.runner.mesh.comments(a.task_id)):
            at = parse_time(comment.get("created_at"))
            if at is None or at < since:
                continue
            if (comment.get("author_type") != "system" or comment.get("system_code") != "vcs_webhook"
                    or (comment.get("metadata") or {}).get("source") != "gitlab-webhook"):
                continue
            match = re.fullmatch(rf"🤖 Auto: MR !{iid} merged \(commit `([0-9a-f]{{7,64}})`\) → moved to review\.",
                                 comment.get("body") or "")
            if match and (not commit or commit.startswith(match[1])):
                return str(comment.get("id") or "")
        return ""

    def other_review_mr_open(self, links: list[dict], merged_target: str) -> bool | None:
        """Check linked MRs on the merge's GitLab. Wait for uncertain or in-flight states."""
        r = self.runner
        if r.gitlab is None:
            return None
        reads = GitLabReads(r)
        unreadable = False
        for link in links:
            if link.get("link_type") not in repo_requirements.MR_TYPES:
                continue
            # Fiddler excludes the MR a card reviews from the card's own review artifacts.
            metadata = link.get("metadata")
            if link.get("role") == "review" or (isinstance(metadata, dict) and metadata.get("role") == "review"):
                continue
            targets = gitlab_mr_targets([link], r.gitlab.base_url)
            if not targets:
                if link.get("status") in ("open", "opened", "locked"):
                    return True
                continue
            target, = targets
            if target == merged_target:
                continue
            try:
                mr = reads.get_mr(f"gitlab:{target}")
            except (GitLabDown, TargetUnreadable):
                unreadable = True
                continue
            state = mr.get("state") if isinstance(mr, dict) else None
            if state == "opened":
                return True
            if state not in ("merged", "closed"):
                unreadable = True
        return None if unreadable else False

    def restore_author_work(self, a: Attempt, task: dict, receipt: dict) -> dict | None:
        """Restore the author's work after the webhook for this merge. None defers the decision."""
        r = self.runner
        links, complete = r.mesh.vcs_links_for_checkout(a.task_id)
        if not complete:
            return None
        open_mr = self.other_review_mr_open(links, receipt["target"])
        if open_mr is None:
            return None
        if open_mr:
            return task
        webhook = self.merge_review_webhook(a, receipt)
        if not webhook:
            # The status and its webhook comment can become visible on different ticks.
            # Keep the merge receipt available while the transition is unconfirmed.
            return None
        version, source = task.get("version"), task.get("status_id")
        key = f"post-merge-webhook|{a.id}"
        used = r.store.mark(a.agent, a.task_id, key)
        if used and used[0] == webhook:
            return task
        target = next((s["id"] for s in r.mesh.statuses(task["project_id"])
                       if s.get("category") == "in_progress"), "")
        if not isinstance(version, int) or not source or not target:
            raise ValueError("post-merge resume needs a versioned review status and an in-progress status")
        try:
            r.mesh.move(a.task_id, target, expected_version=version, expected_status_id=source)
        except MeshError as exc:
            if exc.status != 409:
                raise
            return None                            # re-read the changed card on the next pass
        r.store.mark(a.agent, a.task_id, key, webhook)
        r._comment(a.task_id, "Returned to in progress so the author can continue after the confirmed merge.",
                   key=f"post-merge-work|{a.id}")
        task = r._task(a.task_id)
        return None if self.author_in_review(a, task) else task

    def merged_event(self, a: Attempt, wait: dict, mr: dict, result: tuple[int, str] | None = None) -> str:
        if wait["merge"].get("job_trigger"):
            return self._call("_merge_job_finished", self.merge_job_finished, a, wait, mr, result)
        commit = checkout_scope.merge_commit(mr)
        if wait.get("mesh_wait_id") and not checkout_scope.record_merge(self.runner, a, wait, mr, commit):
            return ""
        wait["met"] = True
        project, iid = wait["target"].rsplit("!", 1)
        at = commit or mr.get("sha") or "unknown"
        return f"MR !{iid} ({project}) merged at {at}: deploy / verify as the task requires"

    def merge_cap_event(self, wait: dict) -> str:
        """Event text for a declared ``merge`` wait of a capped task, '' while it cannot be told.

        The merge gate runs only from a waiting session, so nothing outside can move a merge request
        that is open at the reviewed head: that state is itself the reason to start (once, as an
        informed start). Merged, closed or a moved head are news as well. A read that fails is not."""
        target = str(wait.get("target") or "")
        sha = str((wait.get("merge") or {}).get("sha") or "")
        if "!" not in target:
            return ""
        try:
            mr = self.runner.gitlab.get_mr(target)
        except Exception:                      # noqa: BLE001 - an unreadable MR is not news
            return ""
        state = mr.get("state") if isinstance(mr, dict) else None
        if state == "merged":
            return f"MR {target} merged"
        if state == "closed":
            return f"MR {target} was closed without merge"
        if state != "opened":
            return ""                          # locked (being merged now) or unreadable
        head = str(mr.get("sha") or "")
        if sha and head and head != sha:
            return f"MR {target}: the head moved to {head[:12]} (the wait was on {sha[:12]})"
        if head and (not sha or head == sha):
            return f"MR {target} is open at the reviewed head; only a waiting session runs the merge gate"
        return ""

    def merge_event(self, a: Attempt, wait: dict) -> str:
        """Wake text for a ``merge`` wait, '' while it holds. Mutates ``wait["merge"]``.

        The runner runs the configured merge gate on the agent's behalf and judges the outcome by
        a fresh read of the merge request, never by the command's text: merged (wake with the
        merge commit), closed, a head that is not the reviewed one, a gate that refuses or fails
        (wake with its tail) wake the agent; a gate that says it is queued behind a pipeline
        (``⏳ WAIT pipeline:<project>#<id>`` as its last line) keeps the agent asleep until that
        pipeline or the merge request's head pipeline settles, or ``merge_rerun_minutes`` pass."""
        r = self.runner
        m = wait.setdefault("merge", {})
        target = str(wait.get("target") or "")
        since = parse_time(wait.get("since")) or store_mod.now()
        comments = r.mesh.comments(a.task_id)
        foreign = foreign_comments(comments, r.agent_id, since)
        if foreign and r.cfg.comment_wake == "addressed":
            foreign = [x for x in foreign
                       if wakes_on_comment(x, wait, r.own_handles, r.cfg.comment_wake_always_from)]
        c = foreign[-1] if foreign else None
        comment_event = ""
        if c:
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            comment_event = f"{who} commented: {(c.get('body') or '')[:300]}"
        author_wait = self.author_merge_wait(a, wait)
        if (comment_event and not author_wait) or r.gitlab is None \
                or not m.get("sha") or "!" not in target:
            return comment_event
        job = r._merge_jobs.get(a.id)
        result = job["result"] if job else None
        running = job is not None and result is None
        if running and not comment_event:
            return ""                          # the gate is running
        try:
            mr = r.gitlab.get_mr(target)
            state = mr.get("state") if isinstance(mr, dict) else None
            if state not in ("opened", "locked", "merged", "closed"):
                raise ValueError("MR state unavailable")
        except Exception as e:                 # noqa: BLE001 - transient or misconfigured: count, then tell
            m["errors"] = int(m.get("errors", 0)) + 1
            if m["errors"] >= 5 and not running:
                # A temporary read error cannot give the comment priority over a pending merge.
                if author_wait and self.author_in_review(a, r._task(a.task_id)):
                    return ""
                return comment_event or f"cannot read MR {target} ({type(e).__name__}); check the merge request yourself"
            return ""
        m["errors"] = 0
        # The webhook may have changed the card while comments were read. Prefer
        # the merge receipt, and keep observing until it can be bound to the card.
        if running and state != "merged":
            return ""
        if job and not running:
            del r._merge_jobs[a.id]
            if job["target"] != target or job["sha"] != m["sha"]:
                result = None
        if state == "merged":
            return self.merged_event(a, wait, mr, result)
        if state == "locked":
            return ""                          # GitLab is merging it right now
        if comment_event:
            # GitLab may have read the open MR before the webhook changed the card.
            # Re-observe the merge instead of cancelling its wait from that stale snapshot.
            if author_wait and not r._still_ours(r._task(a.task_id), a.mode):
                return ""
            return comment_event
        if state == "closed":
            return f"MR {target} was closed without merge" + self._call("_merge_tail", self.merge_tail, result)
        blockers = merge_blockers(mr)
        if blockers:
            return (f"MR {target} is blocked by {' and '.join(blockers)}. "
                    "The author should file or reuse a kind:ops card for the hold owner to lift the block, "
                    "then use `wait_for on=card`. A reviewer on an ordinary card should use "
                    "`hand_off` to return it to the author.")
        if reviewer_wait(a, wait):
            refusal = self._call("_merge_only_refusal", self.merge_only_refusal, a, wait, m, None)
            if refusal != "":
                return refusal or ""
        head = str(mr.get("sha") or "")
        if not (m.get("job_trigger") or m.get("external_ship")) and head != m["sha"] \
                and re.fullmatch(r"[0-9a-f]{40,64}", head) \
                and int(m.get("follows", 0) or 0) < runner_env.MERGE_FOLLOWS:
            # A server rebase moved the head. Not a verdict: the gate re-reads the review evidence
            # and carries the SHIP over only when the MR's own diff is unchanged, else it refuses
            # and that refusal wakes the author. Bounded, so a head that keeps moving still wakes.
            m["history"] = (list(m.get("history") or []) + [f"{store_mod.iso()} head {m['sha'][:12]} -> {head[:12]}"])[-runner_env.MERGE_HISTORY:]
            m.update(sha=head, runs=0, follows=int(m.get("follows", 0) or 0) + 1)
            for k in ("obs", "pipeline", "first_run", "last_run", "delegate", "delegate_errors"):
                m.pop(k, None)             # a lead's merge-only card names the old head: its gate refuses it
            result = None
        if head != m["sha"]:
            return (f"MR {target}: the head moved to {head[:12] or 'an unknown commit'} (you waited on "
                    f"{m['sha'][:12]}); the review covers the old head, a new review is needed")
        if result is not None:
            return self._call("_merge_result", self.merge_result, a, wait, m, mr, result)
        if m.get("job_trigger") and r.store.mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(wait)):
            return self._call("_merge_job_finished", self.merge_job_finished, a, wait, mr, None)
        if m.get("delegate"):
            return self._call("_merge_delegated", self.merge_delegated, a, wait, m)
        return self._call("_merge_start", self.merge_start, a, wait, m, mr)

    def merge_obs(self, mr: dict, pipeline: str | None, prev: dict | None = None) -> dict:
        """What a re-run is measured against: the head pipeline of the MR and the pipeline the gate
        said it is queued behind, each reduced to ``active`` or its final status. A read that fails
        keeps the previous value: an unreadable pipeline is not a change."""
        head = mr.get("head_pipeline") or {}
        status = head.get("status")
        obs = {"mr": f"{head.get('id')}:{status if status in PIPELINE_DONE else 'active'}"}
        if pipeline:
            try:
                status = self.runner.gitlab.get_pipeline(pipeline).get("status")
                obs["p"] = f"{pipeline}:{status if status in PIPELINE_DONE else 'active'}"
            except Exception:                  # noqa: BLE001
                obs["p"] = (prev or {}).get("p", f"{pipeline}:?")
        return obs

    def merge_result(self, a: Attempt, wait: dict, m: dict, mr: dict, result: tuple[int, str]) -> str:
        rc, tail = result
        if m.get("job_trigger"):
            if rc != 0:
                m["gate_failed"] = True
            # One source event buys one gate invocation, never a delayed CI retry, a
            # rights handoff or a second dispatch after restart.
            return (self._call("_merge_job_finished", self.merge_job_finished, a, wait, mr, result)
                    + self._call("_merge_tail", self.merge_tail, result))
        lines = [ln for ln in tail.splitlines() if ln.strip()]
        last = lines[-1] if lines else ""
        m["history"] = (list(m.get("history") or []) + [f"{store_mod.iso()} exit {rc}: {last.strip()[:160]}"])[-runner_env.MERGE_HISTORY:]
        queued = MERGE_QUEUED.match(last)
        if queued:
            pipeline = queued["target"]
            observed = m.get("obs") or {}
            if pipeline != m.get("pipeline") or not observed:
                # Bind the newly named pipeline but preserve the head observation
                # from before the gate so the next tick can detect a change.
                readback = self._call("_merge_obs", self.merge_obs, mr, pipeline)
                if "mr" in observed:
                    readback["mr"] = observed["mr"]
                m["obs"] = readback
            m["pipeline"] = pipeline
            return ""                          # queued behind other work: nothing for a model to do
        rights = MERGE_RIGHTS.match(last)
        if rights and rc != 0 and rights["target"] == wait["target"]:
            event = self._call("_merge_to_lead", self.merge_to_lead, a, wait, m, result)
            if event:
                m["gate_failed"] = True
            return event
        # A terminal result on an open MR must reach the resumed ACP turn with its wait pin.
        m["gate_failed"] = True
        if rc != 0 and merge_404(tail, wait["target"].rsplit("!", 1)[1]):
            return self._call("_merge_no_access", self.merge_no_access, a, wait, m, result)
        state = "is still open" if rc == 0 else f"failed (exit {rc})"
        return (f"the merge gate for MR {wait['target']} {state} and did not merge it."
                f"{self._call('_merge_tail', self.merge_tail, result)}")

    def merge_no_access(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        """The gate under this lane's identity got 404 for the merge request that the runner's own read
        just found open: the merge request exists, this identity cannot see its project. Not a vanished
        MR and not a merge to hand on: the lane needs access (a ``kind:ops`` card for the access
        owner). On a merge-only card the runner also leaves a note there, so the author's side quotes
        the cause if that card is closed anyway."""
        r = self.runner
        target = wait["target"]
        project = target.rsplit("!", 1)[0]
        user = r.agent.gitlab_username
        who = f"{r.agent.name}'s GitLab identity" + (f" (`{user}`)" if user else "")
        m["history"] = (list(m.get("history") or []) + [f"{store_mod.iso()} {runner_env.MERGER_NO_ACCESS}"])[-runner_env.MERGE_HISTORY:]
        try:
            task = r.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else {}
            labels = [str(l.get("name") if isinstance(l, dict) else l) for l in (task or {}).get("labels") or []]
        except Exception:                      # noqa: BLE001 - the note is extra; the wake carries the cause
            labels = []
        merge_only = reviewer_merge.LABEL in labels
        if merge_only:
            r._comment(a.task_id, f"{runner_env.NO_ACCESS_NOTE} {target} @{m['sha']}: {who} gets 404 for this merge "
                       f"request, which the runner reads as open: no access to {project} "
                       f"({runner_env.MERGER_NO_ACCESS}).", key=f"merge-no-access|{a.id}|{m['sha']}")
        keep = "Do not close this merge-only card: reuse" if merge_only else "Reuse"
        tail = self._call("_merge_tail", self.merge_tail, result)
        return (f"{runner_env.MERGER_NO_ACCESS}: the merge gate for MR {target} got 404 under {who}, while the runner "
                f"reads the merge request as open: this identity cannot see {project}. It is not a missing MR. "
                f"{keep} or file a `kind:ops` access card for the access owner to give "
                f"{user or 'this identity'} access to {project}, `wait_for on=card` on it, then declare "
                f"`wait_for on=merge` again.{tail}")

    def merge_only_closed(self, card: str, lane: str, target: str, t: dict | None = None) -> tuple[str, str]:
        """(category, cause) when the merge-only card ``card`` is done or cancelled; ('', '') when it is
        open; raises when the card cannot be read. The cause is that card's last comment by its assignee
        (the lead closing it says why), else its last comment, bounded; comments that cannot be read
        leave the cause unnamed rather than hold the wake."""
        r = self.runner
        if t is None:
            t = r.mesh.task(card)
            t = t.get("task", t) if isinstance(t, dict) else None
        if not isinstance(t, dict) or t.get("id") != card:
            raise ValueError("card unavailable")
        cat = r.cats.category(t)
        if cat not in ("done", "cancelled"):
            return "", ""
        try:
            notes = [c for c in r.mesh.comments(card) or [] if str(c.get("body") or "").strip()]
        except MeshError:
            notes = []
        owner = str(t.get("assignee_id") or "")
        own = [c for c in notes if owner and str(c.get("author_id") or (c.get("author") or {}).get("id") or "") == owner]
        said = [c for c in own if not str(c.get("body") or "").lstrip().startswith("[runner]")]
        pick = (said or own or notes)[-1:]          # the lead's own words beat a runner note after them
        cause = " ".join(str(pick[0].get("body") or "").split()) if pick else ""
        if len(cause) > runner_env.MERGE_ONLY_REASON_CHARS:
            cause = cause[:runner_env.MERGE_ONLY_REASON_CHARS - 1] + "…"
        if any(runner_env.NO_ACCESS_NOTE in str(c.get("body") or "") and target in str(c.get("body") or "") for c in notes):
            cause = f"({runner_env.MERGER_NO_ACCESS}) " + cause
        return cat, cause or "no comment says why"

    def merge_to_lead(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        """Every gate check passed, but this lane's GitLab identity may not merge into the target
        (the gate's last line ``⛔ MERGE RIGHTS``: a protected branch, a Developer author). Waking the
        author spends a turn on a merge it cannot do. The merge goes to the
        card's nearest lead that this runner runs, as one merge-only card (``reviewer_merge``): the
        lead's runner runs the same gate under the lead's own env and checks its GitLab user before
        anything is merged. The author keeps sleeping on the merge request and wakes when it is
        merged, closed or moved, or when that card closes without the merge.

        '' = handed over, or a transient failure retried with the next gate run; else the wake text."""
        r = self.runner
        target = wait["target"]
        project, iid = target.rsplit("!", 1)

        def tell(why: str) -> str:
            m.pop("delegate_errors", None)
            tail = self._call("_merge_tail", self.merge_tail, result)
            return (f"the merge gate for MR {target} passed every check, but this lane's GitLab identity may "
                    f"not merge into its target, and {why}. A maintainer of {project} must merge it.{tail}")

        def retry(why: str) -> str:
            m["delegate_errors"] = int(m.get("delegate_errors", 0) or 0) + 1
            return tell(why) if m["delegate_errors"] >= runner_env.MERGE_ENV_RETRIES else ""

        try:
            task = r.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id:
                raise ValueError("card unavailable")
        except Exception as e:                 # noqa: BLE001
            return retry(f"the card could not be read to find its lead ({type(e).__name__})")
        labels = [str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or []]
        if reviewer_merge.LABEL in labels:
            # the lead may not merge either: the lead is woken here, and the note on this card is
            # what the author's wait reads (``_merge_delegated``); a note not written is retried
            if not r._comment(a.task_id, f"merge gate: ⛔ MERGE RIGHTS {target} @{m['sha']}: {r.agent.name}'s "
                              f"GitLab identity may not merge into its target either. A maintainer of {project} "
                              "must merge it.", key=f"merge-rights-lead|{a.id}|{m['sha']}"):
                return retry("the refusal could not be written on this merge-only card")
            return tell("this is a merge-only card already: it is not handed on again")
        try:
            leads, notes = r._lead_chain(task)
        except MeshError as e:
            return retry(f"the workspace agents could not be read ({e.status})")
        pick = None
        for lead in leads:
            ours = next((ag for ag in r.cfg.agents
                         if ag.name.casefold() == str(lead.get("name") or "").casefold()), None)
            if (ours is not None and ours.gitlab_username and lead.get("id")
                    and ours.name.casefold() != r.agent.name.casefold()):
                pick = (lead, ours)
                break
        if pick is None:
            return tell("no lead of this card is a lane of this runner with a GitLab identity"
                        + (f" ({'; '.join(notes)})" if notes else ""))
        lead, ours = pick
        req = {"key": reviewer_merge.request_key(a.task_id, project, iid, m["sha"]), "source_task": a.task_id,
               "project": project, "iid": iid, "sha": m["sha"], "reviewer_lane": ours.name,
               "reviewer_username": ours.gitlab_username, "reason": reviewer_merge.RIGHTS_REASON,
               "author_lane": r.agent.name, "author_family": ""}
        try:
            card = self._call("_merge_only_card", self.merge_only_card, task, req, str(lead["id"]))
        except (MeshError, reviewer_merge.Refused) as e:
            return retry(f"the merge-only card for {ours.name} could not be filed "
                         f"({e if isinstance(e, reviewer_merge.Refused) else e.status})")
        try:
            closed = self._call("_merge_only_closed", self.merge_only_closed, card, ours.name, target)
        except Exception as e:                 # noqa: BLE001
            return retry(f"the merge-only card #{card[:8]} could not be read ({type(e).__name__})")
        if closed[0]:
            # This head was handed over before and that card closed without the merge. Handing it to
            # the same closed card again only wakes the author at once, on every re-arm, with no new
            # attempt by the lead: say why it closed, once, and how a new attempt starts.
            cat, cause = closed
            m.pop("delegate_errors", None)
            m["history"] = (list(m.get("history") or [])
                            + [f"{store_mod.iso()} merge-only #{card[:8]} already {cat}"])[-runner_env.MERGE_HISTORY:]
            r._comment(a.task_id, f"merge gate: MR {target} @{m['sha'][:12]}: the merge-only card #{card[:8]} "
                       f"({ours.name}) for this head is already {cat} without the merge; it is not handed on "
                       f"again. Cause: {cause}",
                       key=f"merge-only-closed|{a.id}|{card}")   # identity: this attempt, this card
            r.emit("merge_only_closed", a, target=target, sha=m["sha"], lane=ours.name, card=card, category=cat)
            return (f"the merge gate for MR {target} passed every check, but this lane's GitLab identity may not "
                    f"merge into its target, and the merge-only card #{card[:8]} ({ours.name}) for this head is "
                    f"already {cat} without the merge. Cause: {cause}\nRe-arming `wait_for on=merge` on this head "
                    f"hands nothing on while #{card[:8]} stays closed. Deal with the cause first (an access card: "
                    f"`wait_for on=card` on it); then move #{card[:8]} back to todo and declare `wait_for on=merge` "
                    "again, and the lead's gate runs anew.")
        m.pop("delegate_errors", None)
        m["delegate"] = {"card": card, "lane": ours.name, "lead_id": str(lead["id"]), "at": store_mod.iso()}
        m["history"] = (list(m.get("history") or [])
                        + [f"{store_mod.iso()} handed to {ours.name}: #{card[:8]}"])[-runner_env.MERGE_HISTORY:]
        r._comment(a.task_id, f"merge gate: MR {target} @{m['sha'][:12]} passed every check, but this lane's "
                   f"GitLab identity may not merge into its target. The merge goes to {ours.name}: merge-only "
                   f"card #{card[:8]}, run under {ours.name}'s identity. This card keeps waiting on the merge "
                   "request and wakes when it is merged, or when that card closes without the merge.",
                   key=f"merge-to-lead|{a.id}|{req['key']}")
        r.emit("merge_to_lead", a, target=target, sha=m["sha"], lane=ours.name, card=card)
        log.info("%s: #%s merge of %s handed to %s: merge-only #%s", r.agent.name, a.task8, target,
                 ours.name, card[:8])
        return ""

    def merge_only_card(self, task: dict, req: dict, lead_id: str) -> str:
        """The one merge-only card of ``req`` (stable key): found, or created and assigned to the lead.
        A found open card that lost its assignee is assigned again; a closed one is left as it is (its
        closure wakes the author with the lead's reason)."""
        r = self.runner
        project_id = str(task.get("project_id") or "")
        if not project_id:
            raise reviewer_merge.Refused("card-project-unknown")
        with reviewer_merge._serialized(str(r.cfg.state_dir / "reviewer-merge"), req["key"]):
            for t in r.mesh.find_tasks(project_id, req["key"]):
                found = reviewer_merge.parse_request(t.get("description"))
                if not found or found["key"] != req["key"]:
                    continue
                if found["reviewer_lane"].casefold() != req["reviewer_lane"].casefold():
                    raise reviewer_merge.Refused(f"merge-only #{t['id'][:8]} names {found['reviewer_lane']}")
                if t.get("assignee_id") != lead_id and r.cats.category(t) not in ("done", "cancelled"):
                    r.mesh.assign(t["id"], lead_id)
                return t["id"]
            todo = reviewer_merge.resolve_todo(r.mesh.statuses(project_id))
            made = r.mesh.create_task(project_id, reviewer_merge.card_fields(req, project_id, todo))
            if not made.get("id"):
                raise reviewer_merge.Refused("card-not-created")
            r.mesh.assign(made["id"], lead_id)
            return made["id"]

    def merge_delegated(self, a: Attempt, wait: dict, m: dict) -> str:
        """The author's merge wait after the merge went to a lead: no gate runs on this side; the MR is
        observed by the caller (merged, closed, moved wake as before) and the lead's merge-only card
        here. It closed while the MR is still open: the lead did not merge, its comment says why. The
        lead's own gate said MERGE RIGHTS for this head (the lead's runner note on that card, written
        by the lead): nobody in the chain can merge, the author is told as well as the lead."""
        r = self.runner
        d = m["delegate"]
        card, lane = str(d.get("card") or ""), str(d.get("lane") or "the lead")
        target = wait["target"]
        try:
            t = r.mesh.task(card)
            t = t.get("task", t) if isinstance(t, dict) else None
            if not isinstance(t, dict) or t.get("id") != card:
                raise ValueError("card unavailable")
            cat, cause = self._call("_merge_only_closed", self.merge_only_closed, card, lane, target, t)
            notes = [] if cat else r.mesh.comments(card)
        except Exception as e:                 # noqa: BLE001
            m["delegate_errors"] = int(m.get("delegate_errors", 0) or 0) + 1
            if m["delegate_errors"] >= runner_env.MERGE_DELEGATE_READS:
                return (f"cannot read the merge-only card #{card[:8]} ({lane}) for MR {target} "
                        f"({type(e).__name__}); check it and the merge request yourself")
            return ""
        m.pop("delegate_errors", None)
        if cat:
            return (f"the merge-only card #{card[:8]} ({lane}) for MR {target} is {cat}, and the MR is "
                    f"still open. Cause: {cause}\nRe-arming `wait_for on=merge` on this head hands nothing on "
                    f"while #{card[:8]} stays closed: deal with the cause first, then move #{card[:8]} back to "
                    "todo and declare `wait_for on=merge` again.")
        lead_id = str(d.get("lead_id") or t.get("assignee_id") or "")
        # only a note of this hand-over: a card moved back to todo still carries the note of its earlier
        # attempt, and that one must not end the new wait at once (a minute of clock skew allowed)
        handed = parse_time(d.get("at"))
        floor = handed - dt.timedelta(minutes=1) if handed else None
        for c in notes if lead_id else ():
            hit = runner_env.LEAD_RIGHTS_NOTE.match(str(c.get("body") or ""))
            author = str(c.get("author_id") or (c.get("author") or {}).get("id") or "")
            made = parse_time(c.get("created_at"))
            if floor and made and made < floor:
                continue
            if hit and hit["target"] == target and hit["sha"] == m.get("sha") and author == lead_id:
                return (f"the merge gate of {lane} on the merge-only card #{card[:8]} refused too: {lane}'s GitLab "
                        f"identity may not merge MR {target} into its target either. A maintainer of "
                        f"{target.rsplit('!', 1)[0]} must merge it; {lane} was woken on that card with the gate output.")
        return ""

    def merge_start(self, a: Attempt, wait: dict, m: dict, mr: dict) -> str:
        """Start the next gate run when one is due ('' = not now, or a wake text)."""
        r = self.runner
        if r.paused() or (m.get("external_ship") and r.pool.disk_hold()):
            return ""                          # observe the MR while starts are held
        runs = int(m.get("runs", 0) or 0)
        last = parse_time(m.get("last_run"))
        if runs:
            obs = self._call("_merge_obs", self.merge_obs, mr, m.get("pipeline"), m.get("obs"))
            if obs == m.get("obs") and last and store_mod.now() - last < dt.timedelta(minutes=r.cfg.merge_rerun_minutes):
                return ""
            started = parse_time(m.get("first_run"))
            if started and store_mod.now() - started >= dt.timedelta(hours=r.cfg.merge_queue_hours):
                history = "\n".join(m.get("history") or [])
                return (f"the merge gate ran {runs} times for MR {wait['target']} and it is still queued after "
                        f"{r.cfg.merge_queue_hours:g} h. Re-arm with `wait_for on=merge` (not on=mr, which never runs "
                        f"the gate) once the cause is dealt with. Recent runs:\n{history}")
        order = self._call("_merge_order_hold", self.merge_order_hold, a, m)
        if order is None:
            return ""                          # a predecessor is not merged: the wait stands, no gate run
        if order:
            return order
        try:
            env = r._fresh_env(a.task_id if r.agent.harness == "acp" else "", reason="merge-gate")
        except Exception as e:                 # noqa: BLE001 - the lane's identity could not be built
            m["env_errors"] = int(m.get("env_errors", 0)) + 1
            if m["env_errors"] >= runner_env.MERGE_ENV_RETRIES:
                m["gate_failed"] = True
                return f"cannot run the merge gate for MR {wait['target']}: {str(e)[:200]}"
            return ""
        m.pop("env_errors", None)
        refusal = self._call("_merge_only_refusal", self.merge_only_refusal, a, wait, m, env)
        if refusal is None:
            return ""                          # the card could not be read just now: try again later
        if refusal:
            return refusal
        if r.paused() or (m.get("external_ship") and r.pool.disk_hold()):
            return ""                          # a token may have arrived during environment/identity reads
        receipt = None
        if m.get("job_trigger"):
            source = m["job_trigger"]
            try:
                observed = merge_job.read(r.gitlab, source)
                state, why = merge_job.condition(observed, wait.get("since", ""), store_mod.now())
            except ValueError as e:
                return f"merge-on-job refused: {e}; no gate run, overlap=false"
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500 and e.code != 429:
                    return f"merge-on-job refused: source HTTP {e.code}; no gate run, overlap=false"
                raise
            if state == "pending":
                return ""
            if state != "running":
                return f"merge-on-job refused: {why}; no gate run, overlap=false"
            receipt = {"phase": "claimed", "runner_version": __version__,
                       "source": merge_job.reference(source),
                       "target": wait["target"], "target_sha": m["sha"],
                       "registered_at": wait.get("since"), "source_started_at": observed["started_at"],
                       "observed_at": store_mod.iso(), "overlap": False}
            # Persist intent BEFORE creating any subprocess. Ambiguous crash outcomes
            # fail closed instead of replaying the source event.
            if not r.store.add_mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(wait), json.dumps(receipt)):
                return self._call("_merge_job_finished", self.merge_job_finished, a, wait, mr, None)
            m["job_receipt"] = receipt
        m["runs"], m["last_run"] = runs + 1, store_mod.iso()
        m.setdefault("first_run", m["last_run"])
        m["obs"] = self._call("_merge_obs", self.merge_obs, mr, m.get("pipeline"), m.get("obs"))
        argv = render_argv(r.cfg.merge_command, wait["target"], m["sha"])
        job = {"result": None, "target": wait["target"], "sha": m["sha"]}

        def work() -> None:
            try:
                result = self._call("_run_merge_command", self.run_merge_command, argv, env)
            except Exception as e:             # noqa: BLE001 - a result is always recorded
                result = (-1, f"merge command crashed: {type(e).__name__}")
            if receipt is not None:
                # This thread has its own connection; never interleave a lane's
                # transaction with the durable completion of an external effect.
                try:
                    store = store_mod.Store(r.store.path)
                    try:
                        done = dict(receipt, phase="finished", rc=result[0], completed_at=store_mod.iso())
                        store.mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(wait), json.dumps(done))
                    finally:
                        store.close()
                except Exception:              # claim remains durable; never repeat an ambiguous dispatch
                    result = (-1, "merge-job completion could not be persisted; inspect the merge request")
            job["result"] = result              # publish only after durable completion

        job["thread"] = threading.Thread(target=work, name=f"merge-{a.task8}", daemon=True)
        r._merge_jobs[a.id] = job
        job["thread"].start()
        log.info("%s: #%s merge gate run %s for %s", r.agent.name, a.task8, m["runs"], wait["target"])
        return ""

    def merge_job_finished(self, a: Attempt, wait: dict, mr: dict,
                           result: tuple[int, str] | None) -> str:
        """The persisted invocation receipt plus fresh exact source and target evidence."""
        r = self.runner
        mark = r.store.mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(wait))
        receipt = json.loads(mark[0]) if mark else {"phase": "not_dispatched", "overlap": False}
        receipt.update(target=wait["target"], target_sha=wait["merge"]["sha"],
                       source=merge_job.reference(wait["merge"]["job_trigger"]),
                       target_state=mr.get("state"), actual_sha=mr.get("sha"),
                       merged_at=mr.get("merged_at"), overlap=False)
        if result is not None:
            receipt.update(phase="finished", rc=result[0])
        try:
            source = merge_job.read(r.gitlab, wait["merge"]["job_trigger"])
            receipt["source_result"] = source
            receipt["overlap"] = merge_job.overlap(receipt, mr, source)
        except (ValueError, OSError):
            receipt["source_result"] = "unavailable: overlap not established"
        wait["merge"]["job_receipt"] = receipt
        if mark:
            r.store.mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(wait), json.dumps(receipt))
        if mr.get("state") == "merged" and mr.get("sha") == wait["merge"]["sha"] and mark:
            wait["met"] = True
        return ("merge-on-job receipt: " + json.dumps(receipt, sort_keys=True)
                + "; overlap=" + str(receipt["overlap"]).lower()
                + ". This event is consumed; no automatic retry. Verify the result before registering a new source.")

    def merge_order_hold(self, a: Attempt, m: dict) -> str | None:
        """The card's merge order before a gate run (``merge_order``): '' = none or met, None = held (the
        wait stands; ``m["order"]`` says by what), or a wake text when it can no longer be met or the card
        stays unreadable. Read fresh every time: a ``merge-after:`` line added or removed while the wait
        stands counts at the next run."""
        r = self.runner
        try:
            task = r.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id:
                raise ValueError("card unavailable")
            text = merge_order.description(task)
        except Exception as e:                 # noqa: BLE001 - unreadable: never assumed without an order
            m["order_errors"] = int(m.get("order_errors", 0) or 0) + 1
            if m["order_errors"] >= runner_env.MERGE_ENV_RETRIES:
                return (f"cannot read the card to check its merge order ({type(e).__name__}); the merge gate "
                        "did not run. Declare `wait_for on=merge` again once the card reads.")
            return None
        m.pop("order_errors", None)
        order = merge_order.refs(text, m.get("after"))
        state, why = merge_order.evaluate(order, r.mesh, r.gitlab, r.cats) if order else (merge_order.MET, "")
        if state != merge_order.MISSING:
            m.pop("order_missing", None)
        if state == merge_order.MET:
            if m.pop("order", None):
                log.info("%s: #%s merge order met (%s): the merge gate may run", r.agent.name, a.task8, why)
            return ""
        if state == merge_order.MISSING:
            m["order_missing"] = int(m.get("order_missing", 0) or 0) + 1
            if m["order_missing"] >= runner_env.MERGE_ENV_RETRIES:
                state = merge_order.BROKEN
        if state == merge_order.BROKEN:
            m.pop("order", None)
            return (f"merge order: {why}. The merge gate did not run and will not while the card names it: "
                    "the card's lead corrects or removes the `merge-after:` line, then declare `wait_for on=merge` "
                    "again.")
        if m.get("order") != why:
            log.info("%s: #%s merge gate held by the merge order: %s", r.agent.name, a.task8, why)
            m["order"] = why
        return None

    def merge_only_refusal(self, a: Attempt, wait: dict, m: dict, env: dict | None) -> str | None:
        """Check the card's merge role, then validate identity and target when given a gate environment.

        An empty result allows the wait to proceed; None means the card could not be read yet."""
        r = self.runner
        try:
            task = r.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id or not isinstance(task.get("labels"), list):
                raise ValueError("card unavailable")      # absent, foreign or partial answer: unreadable, never "ordinary"
            text = merge_order.description(task)          # Mesh leaves an empty one out; one not sent is unreadable
        except Exception as e:                 # noqa: BLE001
            # Not a refusal: an ordinary merge wait must not depend on this read. The run is only
            # deferred (the card might be merge-only, and then its identity is checked first);
            # a read that keeps failing wakes the agent like an unbuildable env does.
            m["task_errors"] = int(m.get("task_errors", 0)) + 1
            if m["task_errors"] >= runner_env.MERGE_ENV_RETRIES:
                return f"cannot read the card to check the merge request ({type(e).__name__}); not merging"
            return None
        labelled = reviewer_merge.LABEL in [str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or []]
        if reviewer_wait(a, wait) and not labelled:
            return ("Use `hand_off` to return the card to the author. "
                    "`wait_for on=merge` is for the author or a merge-only card.")
        if env is None:
            return ""
        m.pop("task_errors", None)
        if m.get("external_ship"):
            if (task.get("assignee_id") != r.agent_id or r.cats.category(task) not in runner_env.WORKING
                    or task.get("human_gate") or not ship_handoff.repo_allowed(
                        r.mesh, r.gitlab.base_url, r.lane_repos, r.access.current, a.task_id, wait["target"])):
                return "external SHIP: the author or repository no longer admits this merge"
            try:
                reviewer_merge.check_gitlab_identity(env, r.agent.gitlab_username, r.cfg.gitlab_url)
            except reviewer_merge.Refused as e:
                return f"external SHIP: author identity check failed ({e})"
        if not labelled and reviewer_merge.MARKER not in text:
            return ""
        if not labelled:
            return "merge-only request block without the merge-only label; not merging"
        req = reviewer_merge.parse_request(text)
        if req is None:
            return "merge-only card without a valid request block; not merging"
        if f"{req['project']}!{req['iid']}" != wait["target"] or req["sha"] != m["sha"]:
            return (f"merge-only card is for {req['project']}!{req['iid']} @{req['sha'][:12]}, "
                    f"the wait names {wait['target']} @{str(m['sha'])[:12]}; not merging")
        if str(req["reviewer_lane"]).casefold() != r.agent.name.casefold():
            return f"merge-only card names reviewer {req['reviewer_lane']}, this lane is {r.agent.name}; not merging"
        expected = r.agent.gitlab_username      # the lane's own config, never the card's editable copy
        if not expected or str(req["reviewer_username"]).casefold() != expected.casefold():
            return "merge-only request names a GitLab user other than this lane's configured one; not merging"
        try:
            reviewer_merge.check_identity(env, {**req, "reviewer_username": expected}, r.cfg.gitlab_url)
        except reviewer_merge.Refused as e:
            return f"merge-only identity check failed ({e}); not merging"
        return ""

    def run_merge_command(self, argv: list[str], env: dict) -> tuple[int, str]:
        r = self.runner
        return merge_command_mod.run(argv, env, cwd=r.cfg.merge_command_cwd,
                                      timeout_minutes=r.cfg.merge_timeout_minutes,
                                      write_policy=r._lane_write_policy)

    def ship_since(self, task: dict, comments: list[dict], since: dt.datetime) -> bool:
        """A SHIP verdict on the current head was posted after ``since``."""
        r = self.runner
        verdict = self._call(
            "_verdict_event",
            lambda *a, **kw: r._coord("review").verdict_event(*a, **kw),
            comments,
            since,
            lambda: self._call(
                "_task_heads",
                lambda tid: r._coord("review").task_heads(tid),
                task["id"],
            ),
            task=task,
        )
        return verdict.startswith("review verdict SHIP ")

    def ship_on_head(self, a: Attempt, row: dict, target: str, *, independent_exact: bool = False) -> bool:
        """The newest review verdict naming the MR's head across its cards (this task and the other
        cards the MR is linked to) is SHIP: what the merge gate reads (``Verify: SHIP @<sha>``), not
        a label. A newer DO-NOT-SHIP on any of them wins over an older SHIP on another. A verdict
        without a commit does not count; the agent's own comment counts only as a plain verdict line
        (``review_own_verdict_pattern``), as in ``_verdict_event``. ACP's publication guard requires
        an independent verdict naming the full head."""
        r = self.runner
        sha = str(row.get("sha") or "").lower()
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
            return False
        rev_coord = r._coord("review")
        theirs = self._call("_verdict_re", lambda: rev_coord.verdict_re())
        mine = self._call("_verdict_re", lambda own=True: rev_coord.verdict_re(own=own), own=True)
        home = prechange_verdict.resolve_home(getattr(r, "cfg", None))
        opened_at = parse_time(row.get("created_at"))
        newest: tuple[dt.datetime, str] | None = None
        elsewhere = self._call(
            "_mr_cards_elsewhere",
            lambda att, mr_row, tgt: r._coord("wake").mr_cards_elsewhere(att, mr_row, tgt),
            a, row, target,
        )
        for tid in [a.task_id] + elsewhere:
            route = prechange_verdict.lookup_route(tid, home, r.mesh)
            if route.error or (not route.inactive and (route.known or self._call("_has_durable_prechange_mark", r._coord("gate").has_durable_prechange_mark, tid))):
                return False
            if not independent_exact:
                card_comments = r.mesh.comments(tid, limit=100)
            elif opened_at is not None:
                card_comments = r.mesh.comments_since(tid, opened_at.isoformat())
            else:
                card_comments = r.mesh.comments_all(tid)
            if route.inactive and (route.closed_at is not None or opened_at is not None):
                # The MR opening scopes review if the route has no closing date.
                # If both dates are missing, retain the exact-head verdict history.
                card_comments = route.stage_comments(
                    card_comments, since=opened_at.timestamp() if opened_at is not None else None)
            if prechange_verdict.has_prechange_marker(card_comments):
                return False
            for c in reversed(card_comments):
                body = c.get("body") or ""
                if body.lstrip().startswith("[runner"):
                    continue
                author = c.get("author_id") or (c.get("author") or {}).get("id")
                if independent_exact and (not author or author == r.agent_id):
                    continue
                pattern = mine if author == r.agent_id else theirs
                if pattern is None:
                    continue
                verdicts = []
                for m in pattern.finditer(body):
                    line = runner_messages.verdict_line(body, m)[0]
                    named = (m.groupdict().get("sha") or "").lower()
                    matches_head = named == sha if independent_exact else named and sha.startswith(named)
                    if matches_head and not runner_env.ENUMERATED_VERDICTS.search(line):
                        verdicts.append(m.groupdict().get("verdict") or "")
                if verdicts:
                    at = parse_time(c.get("created_at"))
                    if at is None:
                        if verdicts[-1] != "SHIP":
                            return False        # a rejection of unknown age is not outranked
                    elif (newest is None or at > newest[0]
                          or (independent_exact and at == newest[0] and verdicts[-1] == "DO-NOT-SHIP")):
                        newest = (at, verdicts[-1])
                    break                       # this card's newest verdict on the head
        return newest is not None and newest[1] == "SHIP"

    def ship_review_refusal(self, task_id: str, target: str, head: str) -> str:
        """Ask the configured gate to resolve review evidence before declaring a wait."""
        r = self.runner
        argv = merge_command_mod.review_check_argv(r.cfg.merge_command, target, head)
        if not argv:
            return "configured merge gate has no supported read-only check"
        try:
            # ACP's environment command may require a task even for a host-side merge check.
            env = r._fresh_env(task_id if r.agent.harness == "acp" else "", reason="merge-gate")
            result = merge_command_mod.run(argv, env, cwd=r.cfg.merge_command_cwd,
                                           timeout_minutes=min(0.25, r.cfg.merge_timeout_minutes),
                                           write_policy=r._lane_write_policy)
        except Exception as exc:  # noqa: BLE001 - unavailable evidence goes to the author
            return f"read-only merge gate check unavailable ({type(exc).__name__})"
        return merge_command_mod.review_check_refusal(result)

    def ship_merge_wait(self, task: dict, mode: str = "review") -> bool:
        """A reviewer's SHIP verdict on the head of the card's one open merge request has reached the author:
        its next step is ``wait_for on=merge`` on that head, and the merge gate runs from a waiting attempt
        without a session. The runner declares that wait itself, as this agent through its own checkout, and
        parks a sessionless attempt on it; its first wake check, and so the gate, runs at once in the same
        tick. The author's session starts
        only on the gate's answer (merged, refused, the head moved), with that event (``_resume_one``).

        Two ways the verdict reaches the author, one rule for both:
        - ``review``: the card stayed in review and the review feed (``_review_hold``) is about to give it
          to the author with that verdict;
        - ``work``: the reviewer handed the card back (todo / in progress) and the work start would open
          the author's session on it; the verdict is the newest one since the author's own last work.
          For work outside this runner, require the independent handoff and the author's GitLab push.
        False = not this case, or the declaration failed: the author's session starts as before. Never for
        the author's own verdict, a gated card, a paused lane, a verdict someone else spoke after (the
        author reads that in a session), or a second time for the same verdict."""
        r = self.runner
        tid = task["id"]
        if not r.merge_enabled or task.get("human_gate") or r.paused():
            return False
        external = None
        if mode == "review":
            fed = str((r._review_why.get(tid) or {}).get("event") or "")
            if not fed.startswith(runner_env.SHIP_PREFIX):
                return False
            since = parse_time((r._review_why.get(tid) or {}).get("since"))
            comments = r._comments(tid)
        elif mode == "work":
            fed = ""
            if r.store.previous_work(r.agent.name, tid, "") is None:
                if task.get("assignee_id") != r.agent_id or r.cats.category(task) not in runner_env.WORKING:
                    return False
                review = r.store.latest_review(tid)
                if not review or not review.turns or review.state != "completed" or review.agent == r.agent.name:
                    return False
                reviewer = next((ar.agent_id for ar in r.lanes if ar.agent.name == review.agent), "")
                if not reviewer or reviewer == r.agent_id:
                    return False
                external = ship_handoff.latest(r.mesh, tid, review, reviewer, runner_env.CLOCK_SLACK)
                if external is None:
                    return False
                since = external[1]
                comments = r._comments(tid)
            else:
                comments = r._comments(tid)
                own = self._call(
                    "_own_work",
                    lambda t_id, cmts: r._coord("review").own_work(t_id, cmts),
                    tid, comments,
                )
                since = own[1] if own else None
        else:
            return False
        if since is None:
            return False
        hit: list = []
        rev_coord = r._coord("review")
        # For an external handoff a newer stale verdict still supersedes an older one. Check the
        # current head only after selecting the newest verdict.
        event = self._call(
            "_verdict_event",
            lambda *a, **kw: rev_coord.verdict_event(*a, **kw),
            comments,
            since,
            lambda: [] if external else self._call("_task_heads", rev_coord.task_heads, tid),
            hit,
            task=task,
        )
        if not event.startswith(runner_env.SHIP_PREFIX) or not hit or (fed and event != fed):
            return False
        verdict = hit[0]
        signature = f"{verdict.get('id') or verdict.get('created_at') or ''}|{event}"[:400]
        seen = r.store.mark(r.agent.name, tid, runner_env.SHIP_MERGE_MARK)
        if seen and seen[0] == signature:
            return False                       # once per verdict: declared or refused already
        by = verdict.get("author_id") or (verdict.get("author") or {}).get("id")
        who, _, line = event[len(runner_env.SHIP_PREFIX):].partition(": ")
        if by == r.agent_id or who.strip().casefold() in {h.casefold() for h in (*r.own_handles,
                                                                                      r.agent_id) if h}:
            return False                       # the author's own verdict passes no merge gate
        after = comments[comments.index(verdict) + 1:] if verdict in comments else []
        for c in after:
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            if author not in (by, r.agent_id) and not (c.get("body") or "").startswith("[runner"):
                return False                   # someone else spoke after the verdict: the author reads it
        named = runner_env.SHIP_SHA.search(line)
        if not named:
            return False
        try:
            target = ship_handoff.merge_target(
                r.mesh, r.gitlab.base_url, GitLabReads(r).get_mr, tid, named.group(1).lower())
        except (MeshError, OSError, GitLabDown, TargetUnreadable):
            return False
        if target is None:
            return False
        project, iid, head, mr = target
        if merge_blockers(mr):
            return False
        external_key = ""
        evidence = {}
        if external:
            handoff, review_started_at, handed_at = external
            verdict_at = parse_time(verdict.get("created_at"))
            if (not verdict.get("id") or by != handoff["agent_id"] or not verdict_at or verdict_at > handed_at
                    or named.group(1).lower() != head
                    or not ship_handoff.to_author(
                        r.me.get("name") or r.agent.name, handoff, handed_at, [verdict, *after])):
                return False
            external_key = f"ship_external_verdict:{verdict['id']}"
            if r.store.mark(r.agent.name, tid, external_key):
                return False
            if not ship_handoff.repo_allowed(r.mesh, r.gitlab.base_url, r.lane_repos,
                                             r.access.current, tid, f"{project}!{iid}"):
                return False
            push = ship_handoff.author_push(r.gitlab, r.agent.gitlab_username, project, mr, head, review_started_at)
            if push is None:
                return False
            evidence = {"verdict": verdict["id"], "handoff": handoff["id"], "push_event": push}
        target_ref = f"{project}!{iid}"
        if refusal := self.ship_review_refusal(tid, target_ref, head):
            log.info("%s: #%s SHIP on %s @%s: no automatic merge wait: %s",
                     r.agent.name, tid[:8], target_ref, head[:12], refusal)
            r.store.mark(r.agent.name, tid, runner_env.SHIP_MERGE_MARK, signature)
            return False
        if r.paused():
            return False                       # an operator may have paused the lane during the check
        try:
            fresh = GitLabReads(r).get_mr(target_ref)
        except (GitLabDown, TargetUnreadable):
            return False
        if fresh.get("state") != "opened" or fresh.get("sha") != head or merge_blockers(fresh):
            return False
        after = merge_order.carried_wait(r.mesh, tid, r.agent_id, target_ref)
        if after is None:
            # the merge wait replaces the author's wait in Mesh: one not read is never replaced (and its
            # order never lost); the runner declares nothing and the verdict goes the ordinary way
            log.info("%s: #%s SHIP: the author's wait cannot be read; no runner merge wait, the author reads "
                     "the verdict", r.agent.name, task["id"][:8])
            return False
        note = merge_order.verdict_note(r.mesh, r.gitlab, r.cats, task, after, head)
        outcome = from_typed({"kind": "wait"}, {"kind": "merge", "project_path": project, "mr_iid": iid,
                                                "after_sha": head, "note": note}, store_mod.now(), task["id"][:8], merge=True)
        if outcome.kind != "merge":
            return False
        if after:
            outcome.extra["merge"]["after"] = after
        if evidence:
            outcome.extra["merge"]["external_ship"] = evidence
        try:
            a = r.store.create(r.agent.name, task["id"], r.agent.harness, task.get("title", ""),
                               mode=mode, work_class=work_slots.for_task(r, task, mode))
        except sqlite3.IntegrityError:
            return False
        if not r._acquire(a):
            r.life.to_aborted(a, note="runner merge wait: checkout refused")
            return False
        if external_key and not r.store.add_mark(r.agent.name, tid, external_key, signature):
            r._finish(a, "aborted", "runner merge wait: external verdict already used")
            return False
        try:
            res = r.mesh.wait_for(task["id"], {"on": "merge", "project_path": project, "mr_iid": iid,
                                               "after_sha": head, "note": note, "session_id": a.id})
        except (MeshError, OSError) as e:
            log.info("%s: #%s runner merge wait refused (%s); the author is fed", r.agent.name, task["id"][:8], e)
            # once per verdict: the ordinary path takes over
            r.store.mark(r.agent.name, tid, runner_env.SHIP_MERGE_MARK, signature)
            r._finish(r.store.get(a.id) or a, "aborted", f"runner merge wait refused: {e}"[:300])
            return False
        r.store.update(a, checkout={})        # Mesh released it with the declaration
        row = (res or {}).get("wait") or {}
        started = store_mod.iso()
        wait = {"kind": "merge", "target": outcome.target, "handle": "", "line": outcome.line[:400], "until": "",
                "since": str(row.get("created_at") or started), "started": started, "note": outcome.note,
                "merge": {**outcome.extra["merge"], "runs": 0}, "runner_declared": "ship",
                "ship": event[:300]}
        if row.get("id"):
            wait["mesh_wait_id"] = str(row["id"])
        # never started: the start is set aside (starting -> ready) and parked without a turn (ready -> waiting)
        r.life.to_ready(a, note="merge wait declared by the runner on SHIP")
        r.life.to_waiting(a, wait=wait)
        r.store.mark(r.agent.name, tid, runner_env.SHIP_MERGE_MARK, signature)
        if mode == "review":
            r.store.mark(r.agent.name, tid, "review_fed", a.id)
            r._review_why.pop(tid, None)
        else:
            # the author's session on this attempt starts on the gate's answer: news, not a restart
            r.store.event(a.id, "informed_start", "runner merge wait on SHIP")
        r.store.event(a.id, "runner_merge_wait", f"{outcome.target} after={head}")
        r.emit("wait", a, event=f"runner merge wait {outcome.target}")
        log.info("%s: #%s SHIP on %s: merge wait %s declared by the runner, no session",
                 r.agent.name, task["id"][:8], head[:12], outcome.target)
        # The first wake check runs now, in this tick: the gate starts at the declaration instead of one
        # tick later (17.11, live: 20 s of 77 s from SHIP to the first gate run). The gate itself runs in
        # its thread; the next regular check comes after wake_poll_seconds, as for any waiting attempt.
        current = r.store.get(a.id)
        if current and current.state == "waiting":
            r._last_wake_check[a.id] = time.monotonic()
            wake_fn = getattr(r, "_wake_budgeted", None) or r._coord("wake").wake_budgeted
            r._guard(current, "wake", wake_fn)
        return True

    def ship_due_pass(self) -> None:
        """Between the steps of a tick (and between the cards of its long loops): the cards that may have
        come back to this lane with a reviewer's SHIP (``ShipDue``) get the runner's merge wait now. The
        same rule as the work start (``hold_reason`` then ``_ship_merge_wait``), only sooner: before, the
        hand-back waited for the start phase of the next tick, which on a busy lane came minutes later.
        Nothing to do costs one lock; a card the reviewer's turn still holds is looked at again shortly."""
        r = self.runner
        if r._ship_pass:
            return
        due = r.ship_due.take(r.agent.name)
        if not due:
            return
        r._ship_pass = True
        step = progress.current_step()
        progress.step("ship")
        try:
            for tid in due:
                try:
                    keep = r.merge_enabled and self._call("_ship_due_one", self.ship_due_one, tid)
                except Exception as e:         # never cost the step that called it
                    log.warning("%s: hand-back #%s: %s", r.agent.name, tid[:8], e)
                    keep = False
                if not keep:
                    r.ship_due.drop(r.agent.name, tid)
        finally:
            r._ship_pass = False
            if step:
                progress.step(step)

    def ship_due_one(self, tid: str, task: dict | None = None) -> bool:
        """One handed-back card; True = look again shortly while the review settles."""
        r = self.runner
        if r.store.open_for_task(r.agent.name, tid):
            return False                       # an attempt holds the card: its own paths read the verdict
        if r._local_writer(tid):
            return True                        # the reviewer's turn still holds the card's writer slot
        review = r.store.latest_review(tid)
        if review and review.state in OPEN and r.store.previous_work(r.agent.name, tid, "") is None:
            return True                        # external work needs a settled review, even after writer release
        try:
            task = task if task is not None else r._task(tid)
            if not task:
                return False
            category = r.cats.category(task)
        except (MeshError, OSError):
            return False                       # the start path reads it again
        if task.get("assignee_id") != r.agent_id or category not in runner_env.WORKING:
            return False                       # not handed back to this lane (a review stays with the feed)
        if r.hold_reason(task, "work"):
            return False
        if self._call("_ship_merge_wait", self.ship_merge_wait, task, "work"):
            r._ship_declared.add(tid)
        return False

    def ship_handed_back(self, a: Attempt) -> None:
        """A review turn let its card go: the authors of the card on this runner look at it at their next
        step (a hand-back with SHIP gets its merge wait then) and a lane asleep between ticks wakes."""
        r = self.runner
        if a.mode != "review" or not r.lanes:
            return
        here = {ar.agent.name for ar in r.lanes}
        authors = [n for n in r.store.work_agents(a.task_id) if n != r.agent.name and n in here]
        try:
            task = r._safe_task(a.task_id)
        except OSError:
            task = None
        if task and r.cats.category(task) in runner_env.WORKING:
            authors.extend(ar.agent.name for ar in r.lanes if ar.agent.name not in (*authors, r.agent.name)
                           and ar.agent_id and ar.agent_id == task.get("assignee_id"))
        r.ship_due.add(authors, a.task_id, poke=True)
