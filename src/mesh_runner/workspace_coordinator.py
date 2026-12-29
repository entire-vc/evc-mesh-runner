"""Workspace slot lifecycle, checkpoint suspend/restore, repo admission/preflight, and checkout/fence coordination."""
from __future__ import annotations

import dataclasses
import datetime as dt
import json
import logging
import os
import re
import sqlite3
import uuid
from pathlib import Path
import subprocess
import time
from typing import TYPE_CHECKING, Any, Callable

from .mesh import MeshError
from .workspace import MaintenanceHeld, OwnershipAdmissionRefused, WorkspaceError
from . import checkout_fence
from . import checkout_scope
from . import config as config_mod
from . import delivery_recovery
from . import delivery_resolution
from . import effects as effects_mod
from . import interactive
from . import local_canon
from . import marks
from . import mesh as mesh_mod
from . import named_result_wait
from . import path_guard
from . import prompt as prompts
from . import repo_access
from . import repo_admission
from . import repo_requirements
from . import runner_env
from . import runner_messages
from . import selection as selection_mod
from . import single_start
from . import start_gate as start_gate_mod
from . import store as store_mod
from . import waiting_worktrees
from . import workspace as workspace_mod
from . import workspace_requests
from . import workspace_scope
from .adapters import base as adapters_base


if TYPE_CHECKING:
    from . import checkout_fence
    from .lane_write_policy import LaneWritePolicy
    from .outcome import Outcome
    from .runner import AgentRunner
    from .store import Attempt
    from .workspace import BranchInUse

log = logging.getLogger("mesh_runner")

RESTORE_REFUSALS_KEY = marks.MarkKey(
    runner_env.RESTORE_REFUSALS, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
SUSPEND_REFUSALS_KEY = marks.MarkKey(
    runner_env.SUSPEND_REFUSALS, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
LEASE_RETAINED_NOTICE_PREFIX = marks.MarkKey(
    "lease_retained_notice:", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
RELEASE_PENDING_KEY = marks.MarkKey(
    runner_env.RELEASE_PENDING, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
REPO_ADMISSION_PREFIX = marks.MarkKey(
    "repo_admission:", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
WORKSPACE_MOVES_KEY = marks.MarkKey(
    runner_env.WORKSPACE_MOVES, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
REPO_PREFLIGHT_KEY = marks.MarkKey(runner_env.REPO_PREFLIGHT, scope=marks.TASK_SCOPE, codec=marks.STR, default="")



class WorkspaceCoordinator:
    """Workspace slot lifecycle, checkpoint suspend/restore, repo admission/preflight, and checkout/fence coordination."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> WorkspaceCoordinator:
        coord = getattr(runner, "_workspace_coordinator", None)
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

    def _life_coord(self):
        return self.runner._coord("life")

    def _marks(self, store: Any = None, agent: str | None = None) -> marks.MarkStore:
        r = self.runner
        raw_store = store if store is not None else r.store
        resolved_agent = agent if agent is not None else getattr(getattr(r, "agent", None), "name", None)
        return marks.MarkStore(raw_store, agent=resolved_agent)

    def restore_refused(self, a: Attempt, e: Exception) -> None:
        """Count one refused restore of this card's working copies. A store mark, so a runner
        restart does not reset the streak; status.json carries it (``restore_refusals``) and the
        fleet alerts on it, where a quiet retry with a growing pause used to hide it for hours."""
        r = self.runner
        try:
            mark_store = self._marks()
            prev = mark_store.get(RESTORE_REFUSALS_KEY, a.task_id)
            at = store_mod.iso()
            streak = {"count": int(prev.get("count", 0)) + 1, "first": prev.get("first") or at, "last": at,
                      "target": getattr(e, "target", "") or prev.get("target", ""), "error": str(e)[:300]}
            mark_store.set(RESTORE_REFUSALS_KEY, streak, a.task_id)
        except sqlite3.Error as err:
            log.warning("%s: #%s restore refusal not counted: %s", r.agent.name, a.task8, err)
            return
        log.warning("%s: #%s restore refused %d time(s) in a row (%s): %s", r.agent.name, a.task8,
                    streak["count"], streak["target"] or "target unknown", e)

    def restore_succeeded(self, a: Attempt) -> None:
        """This card got its working copies (restored, or a fresh start): its refusal streak ends."""
        r = self.runner
        try:
            mark_store = self._marks()
            if mark_store.is_set(RESTORE_REFUSALS_KEY, a.task_id):
                mark_store.clear(RESTORE_REFUSALS_KEY, a.task_id)
        except sqlite3.Error as err:
            log.warning("%s: #%s restore refusal streak not cleared: %s", r.agent.name, a.task8, err)

    def restore_refusal_rows(self) -> list[dict]:
        """The cards whose restore was refused lately, for status.json (the alert reads ``count``)."""
        cutoff = store_mod.now() - dt.timedelta(seconds=runner_env.RESTORE_REFUSALS_REPORT_SECONDS)
        try:
            marked = self._marks().marked(RESTORE_REFUSALS_KEY)
        except sqlite3.Error:
            return []
        rows = []
        for task_id, streak in sorted(marked.items()):
            try:
                if dt.datetime.fromisoformat(streak["last"]) < cutoff:
                    continue
                rows.append({"task": task_id[:8], "task_id": task_id, "count": int(streak["count"]),
                             "since": str(streak.get("first", "")), "last": str(streak["last"]),
                             "target": str(streak.get("target", "")), "error": str(streak.get("error", ""))})
            except (ValueError, KeyError, TypeError):
                continue
        return rows

    def suspend_workspaces(self, a: Attempt, site: str) -> None:
        """Snapshot this attempt's working copies and return its leases (``WorkspacePool.suspend``).
        A refusal keeps the leases and is counted in the card's durable streak (``suspend_refusals``);
        the exception goes on to the caller's step boundary unchanged. ``site`` names the caller:
        ownership (settle of a card that left the lane), wait, resume or start."""
        r = self.runner
        try:
            from .revoked_lease_capture import capture
            r.pool.suspend(a.id, self._call("_suspend_metadata", self.suspend_metadata, a), writer_stopped=True,
                              capture_revoked=lambda slots: capture(r, a, slots))
        except MaintenanceHeld:
            raise                       # an open maintenance window: nothing was refused
        except WorkspaceError as e:
            e.suspend_refused = True    # _notice_retained_lease says it on the card
            self._call("_suspend_refused", self.suspend_refused, a, site, e)
            raise
        self._call("_suspend_succeeded", self.suspend_succeeded, a)

    def suspend_refused(self, a: Attempt, site: str, e: Exception) -> None:
        """Count one refused snapshot of this card's working copies. The refusal keeps
        the slot leased and the step retries with a growing pause; a slot the runner could not
        capture (an embedded submodule repository) was held for three days with only runner.log
        lines. A store mark, so a restart keeps the streak; status.json carries it
        (``suspend_refusals``) and the fleet alerts on it. A new attempt starts a new streak."""
        r = self.runner
        try:
            mark_store = self._marks()
            prev = mark_store.get(SUSPEND_REFUSALS_KEY, a.task_id)
            try:
                count = int(prev.get("count", 0)) if prev.get("attempt") == a.id else 0
            except (ValueError, TypeError, AttributeError):
                prev, count = {}, 0
            at = store_mod.iso()
            streak = {"count": count + 1, "first": (prev.get("first") if count else None) or at, "last": at,
                      "attempt": a.id, "site": site, "error": str(e)[:300]}
            mark_store.set(SUSPEND_REFUSALS_KEY, streak, a.task_id)
        except sqlite3.Error as err:
            log.warning("%s: #%s suspend refusal not counted: %s", r.agent.name, a.task8, err)
            return
        log.warning("%s: #%s snapshot refused %d time(s) in a row (%s), lease retained: %s", r.agent.name,
                    a.task8, streak["count"], site, e)

    def suspend_succeeded(self, a: Attempt) -> None:
        """The card's working copies were captured and their leases returned: its refusal streak ends."""
        r = self.runner
        try:
            mark_store = self._marks()
            if mark_store.is_set(SUSPEND_REFUSALS_KEY, a.task_id):
                mark_store.clear(SUSPEND_REFUSALS_KEY, a.task_id)
        except sqlite3.Error as err:
            log.warning("%s: #%s suspend refusal streak not cleared: %s", r.agent.name, a.task8, err)

    def suspend_refusal_rows(self) -> list[dict]:
        """The cards whose snapshot was refused lately and whose attempt still holds a slot, for
        status.json (the alert reads ``count``; ``target`` = the slots the attempt still holds, the
        refusal's own text names only the path inside the slot). A slot given back by any path ends
        the report."""
        r = self.runner
        cutoff = store_mod.now() - dt.timedelta(seconds=runner_env.RESTORE_REFUSALS_REPORT_SECONDS)
        try:
            marked = self._marks().marked(SUSPEND_REFUSALS_KEY)
        except sqlite3.Error:
            return []
        rows = []
        for task_id, streak in sorted(marked.items()):
            try:
                if dt.datetime.fromisoformat(streak["last"]) < cutoff:
                    continue
                held = sorted(r.pool.leased_to(str(streak["attempt"])))
                if not held:
                    continue
                rows.append({"task": task_id[:8], "task_id": task_id, "count": int(streak["count"]),
                             "since": str(streak.get("first", "")), "last": str(streak["last"]),
                             "site": str(streak.get("site", "")), "target": ", ".join(held),
                             "error": str(streak.get("error", ""))})
            except (ValueError, KeyError, TypeError, AttributeError, sqlite3.Error):
                continue
        return rows

    def notice_retained_lease(self, a: Attempt, what: str, e: Exception) -> None:
        """A capture that keeps the lease fails the same way on every pass until someone repairs
        the worktree or the runner: say so on the card once per attempt (a durable mark, so a
        runner restart does not repeat it), with the finite cause only, never paths or output.
        A refused snapshot (``_suspend_workspaces``) is said whatever step met it: settle and
        prompt-delivery snapshot a card that left the lane, and their refusals said nothing."""
        r = self.runner
        text = str(e)
        retained = what in ("resume", "workspace-suspend", "ready-workspace-suspend") and "lease retained" in text
        if not (retained or getattr(e, "suspend_refused", False)):
            return
        found = re.search(r"checkpoint: slim capture failed \(([a-z-]+)/([a-z-]+)", text)
        refused = re.match(r"checkpoint: ([a-z][a-z -]* unsupported(?: \([a-z .]+\))?)", text)
        cause = (f"{found.group(1)}/{found.group(2)}" if found else
                 refused.group(1) if refused else "checkpoint")
        notice_key = LEASE_RETAINED_NOTICE_PREFIX.subkey(a.id)
        mark_store = self._marks(agent=a.agent)
        if mark_store.is_set(notice_key, a.task_id) or not mark_store.claim(notice_key, cause, a.task_id):
            return
        try:
            r.mesh.add_comment(a.task_id, f"[runner] Workspace snapshot keeps failing ({what}: {cause}); the "
                                             "worktree lease is retained and the step is retried with a growing "
                                             "backoff. Nothing is lost; the runner owner must repair the cause.",
                                  key=f"lease-retained|{a.id}")
        except MeshError as err:
            # Not said: release the claim so the next failing pass says it, instead of staying silent.
            mark_store.compare_and_clear(notice_key, cause, a.task_id)
            log.warning("%s: retained-lease notice on #%s failed: %s", r.agent.name, a.task_id[:8], err)

    def note_ownership_loss(self, a: Attempt, task: dict | None) -> None:
        """The attempt ends because the card left this lane: keep what a later return of the card to
        this same lane needs to decide, with a stated reason, whether the native session may be kept
        (``_ownership_return_verdict``). Only ids and observed state, no prompts or tokens."""
        r = self.runner
        if not a.turns:
            return                        # never ran a turn: nothing to carry or explain
        holder = (task.get("assignee_id") or (task.get("assignee") or {}).get("id") or "") if task else ""
        status = r.cats.category(task) if task else ""
        # a decision request is closed (done) when answered and may be reopened by its asker with the next
        # question, which keeps the session (``decision_request_reopened``): the pool keeps its slots aside
        # for that return as for any card that may come back (``WorkspacePool._returning_sources``)
        request = effects_mod.DECISION_REQUEST_LABEL in (((task or {}).get("labels")) or [])
        note = {"task": a.task_id, "lane": r.agent.name, "attempt": a.id, "turn": a.turns,
                "session_id": a.session_id, "harness": a.harness, "cwd": str(r.agent.profile_dir),
                "workspaces": list(a.workspaces), "observed_assignee": holder, "observed_status": status,
                "decision_request": request, "source": "runner_settle"}
        released = waiting_worktrees.released(r, a)
        if released:
            note["session_workspaces"] = sorted(set(a.workspaces) | set(released.values()))
        if a.workspaces and (status not in ("done", "cancelled") or status == "done" and request):
            # A preferred slot alone carries no git state: a different task can reuse it before
            # this card returns. Snapshot while this attempt still owns its leases, never by
            # inspecting an old path after release. Reuse the ordinary WAIT checkpoint protocol.
            proc = r.procs.get(a.id)
            if proc is not None:
                proc.poll()
            if adapters_base.group_alive(a.pid, a.stamp):
                raise WorkspaceError("ownership checkpoint: writer group still alive; lease retained")
            self._call("_suspend_workspaces", self.suspend_workspaces, a, "ownership")
            note["checkpointed"] = True
            if a.mode == "work" and status == "review":
                _, previous = self._call("_ownership_checkpoint_note", self.ownership_checkpoint_note, a.task_id, task)
                pins = (previous.get("local_canon_review", {}) if previous.get("attempt") == a.id
                        else local_canon.review_handback_pins(r, a))
                if pins:
                    note["local_canon_review"] = pins
        self._marks().set(runner_env.OWNERSHIP_LOSS_MARK, note, a.task_id)
        r.store.event(a.id, self._const("OWNERSHIP_LOSS"), json.dumps({k: v for k, v in note.items() if k != "session_id"}))

    def previous_workspaces(self, a: Attempt) -> dict[str, str]:
        """repo name -> the working copy this lane's previous attempt on the card held, from the ownership-loss
        note. A card that comes back (a review returned, a decision request reopened, a status roundtrip) can
        continue its session only on the same paths (``_ownership_return_verdict``); its old slots are usually
        free by then, but the pool hands out the first free slot. Asking for the old ones first keeps the
        paths, and with them the session. Only a preference among this pool's free slots: a slot that is
        leased, held or gone is not taken, and the start then is a fresh one as before."""
        runner = self.runner
        note = self._marks().get(runner_env.OWNERSHIP_LOSS_MARK, a.task_id) or {}
        if not note.get("attempt") or note.get("attempt") == a.id:
            return {}
        repos = {r.name for r in runner.lane_repos}
        return {Path(p).parent.name: p for p in note.get("session_workspaces", note.get("workspaces")) or []
                if isinstance(p, str) and Path(p).parent.name in repos}

    def ownership_checkpoint_note(self, task_id: str, task: dict, attempt_id: str = "") -> tuple:
        mark_store = self._marks()
        raw = mark_store.get_raw(runner_env.OWNERSHIP_LOSS_MARK, task_id)
        if raw is None:
            return None, {}
        try:
            note = runner_env.OWNERSHIP_LOSS_MARK.decode(raw[0])
        except (ValueError, TypeError):
            return None, {}
        if not note.get("checkpointed") or not note.get("attempt") or note["attempt"] == attempt_id:
            return None, {}
        reopened = (note.get("observed_status") == "done"
                    and effects_mod.DECISION_REQUEST_LABEL in (task.get("labels") or []))
        if note.get("observed_status") in ("done", "cancelled") and not reopened:
            return None, {}
        return raw, note

    def ownership_checkpoints(self, a: Attempt, task: dict) -> list[dict]:
        """Adopt a completed owner's snapshots before any fresh lease. Legacy loss notes without
        snapshots retain their path preference; a reused old path is never treated as a snapshot."""
        runner = self.runner
        raw, note = self._call("_ownership_checkpoint_note", self.ownership_checkpoint_note, a.task_id, task, a.id)
        if not note:
            return []
        source_rows, source = runner.pool._checkpoint_rows(note["attempt"]), runner.store.get(note["attempt"])
        if not runner.pool._checkpoint_rows(a.id) and (
                not source_rows or (source is not None and sorted(r["source"] for r in source_rows)
                                    != sorted(source.workspaces))):
            source_paths = source.workspaces if source else note.get('workspaces', [])
            source_names = {Path(p).parent.name for p in source_paths}
            if runner.access.mesh or source_names - {repo.name for repo in runner.lane_repos}:
                missing = sorted(source_names - {r['repo'] for r in source_rows})
                raise OwnershipAdmissionRefused(
                    f"ownership checkpoint: {', '.join(missing) or 'source'}: "
                    'snapshot inventory incomplete; recover the original journal before retrying')
            # Nothing whole is left to adopt (an older checkpoint pass removed all or some of the
            # snapshots): refusing would refuse forever. Start from the preferred paths as a legacy note does, say it on the card.
            note["checkpointed"], note["checkpoint_lost"] = False, a.id
            self._marks().set(runner_env.OWNERSHIP_LOSS_MARK, note, a.task_id)
            log.warning("%s: #%s ownership snapshots of %s are gone; starting on its previous paths",
                        runner.agent.name, a.task8, note["attempt"])
            runner._comment(a.task_id, "The working-copy snapshots of this card's previous run are gone; it "
                                     "starts on its previous paths. Uncommitted work may be lost: check the "
                                     "branch and the MR before going on.",
                          key=f"ownership-snapshots-lost|{note['attempt']}")
            return []
        from .checkpoint_handover import adopt_ownership
        return adopt_ownership(runner, a, task, raw, note, source, source_rows)

    def turn_cap_carry(self, task_id: str, attempt_id: str = "") -> tuple[frozenset[str], dict[str, str]]:
        """(attempts whose held slots the next start of the card inherits, repo name -> path) after a
        turn-cap continuation (``_turn_cap``). The continued attempt ends and its slots are released;
        one with uncommitted work (an unfinished merge, staged edits, ignored state) is held under the
        old attempt, and a plain lease would give the fresh session a clean slot instead and strand the
        card's work. The session is new, the paths are the same: the start asks
        for them and takes such a held slot as it is.

        Valid until a later attempt of the card launches (the launch spends the mark). Attempts that
        ended before their first turn (a start refused after its lease) pass the slot on: their held
        slots are inherited too. A card closed in between is not started, and the dead-slot pass
        archives the slot as before (``_dead_slot_reason``); a slot it freed is only a preferred path."""
        runner = self.runner
        note = self._marks().get(runner_env.TURN_CAP_CARRY_MARK, task_id) or {}
        if not note.get("attempt") or note["attempt"] == attempt_id:
            return frozenset(), {}
        lane = [b for b in runner.store.on_task(task_id) if b.agent == runner.agent.name and b.id != attempt_id]
        ids = [b.id for b in lane]
        if note["attempt"] not in ids:
            return frozenset(), {}
        capped, later = lane[ids.index(note["attempt"])], lane[ids.index(note["attempt"]) + 1:]
        if capped.state != "completed" or any(b.turns or b.state not in runner_env.FINISHED_ATTEMPT for b in later):
            return frozenset(), {}
        repos = {r.name for r in runner.lane_repos}
        paths = {Path(p).parent.name: p for p in note.get("workspaces") or []
                 if isinstance(p, str) and Path(p).parent.name in repos}
        return frozenset([capped.id, *(b.id for b in later)]), paths

    def workspace_candidate_fits(self, task: dict, mode: str) -> bool:
        r = self.runner
        try:
            single_start.read(r.store, task["id"])
        except (OSError, ValueError):
            return False
        return checkout_scope.candidate_fits(r, task, mode)

    def ownership_return_verdict(self, a: Attempt, task: dict) -> tuple[str, str, dict]:
        """(session to keep or "", reason, loss note) for the first turn of an attempt admitted after
        this lane's previous attempt on the card ended by ownership/status loss. No record: a real
        first start ("" , "").

        ACP starts a fresh session on each attempt because its turn sequence restarts at one.
        Other harnesses keep the lane's own session when the harness, native root and writable paths
        match and the card was not closed in between. That covers a status-only roundtrip
        (``ownership_return_same_lane``) and a card that another agent held meanwhile and gave back
        (``ownership_return_other_owner``): a review returned with remarks is the common case, and the
        author answering it in the session that wrote the change needs the reviewer's words, not a cold
        re-read of the whole card. What the other holder did is new to the session and the start prompt
        says so. A card that went to done or cancelled starts fresh: that work was closed, a reopening
        is new work. The one exception is a decision request answered (done) and reopened by its asker
        with the next question (``decision_request_reopened``): it is the same conversation, and the
        addressee who answers a series of questions on one card needs what it already read, not a cold
        start per question. Every refusal carries its own reason."""
        r = self.runner
        note = self._marks().get(runner_env.OWNERSHIP_LOSS_MARK, a.task_id) or {}
        if not note.get("attempt") or note["attempt"] == a.id:
            return "", "", {}
        prev = r.store.get(note["attempt"])
        if prev is None or prev.state != "completed" or prev.task_id != a.task_id or prev.agent != a.agent:
            return "", "ownership_return", note
        sid = note.get("session_id") or ""
        if not sid:
            return "", "session_missing", note
        # the harness this turn runs on is the routed one (set by the start's env build); a new
        # attempt still carries the lane's native harness until the spawn applies the route
        if note.get("harness") != r._routed_harness or note.get("cwd") != str(r.agent.profile_dir):
            return "", "cwd_or_harness_changed", note
        reopened_request = (note.get("observed_status") == "done"
                            and effects_mod.DECISION_REQUEST_LABEL in ((task or {}).get("labels") or []))
        if note.get("observed_status") in ("done", "cancelled") and not reopened_request:
            return "", "ownership_return", note                # a terminal card in between
        # the session may go on while every working copy it knew is leased to it again at the same path;
        # copies added since (another repository joined the card's scope) are new to it and the start
        # prompt names them. A path it knew and no longer holds is where it would write into other work.
        if not set(note.get("session_workspaces", note.get("workspaces")) or []).issubset(a.workspaces):
            return "", "path_changed", note
        if r._routed_harness == "acp":
            # evc-cli binds turn 1 to the original request and only loads a session on later turns.
            return "", "acp_new_attempt", note
        if reopened_request:
            return sid, "decision_request_reopened", note
        if note.get("observed_assignee") not in ("", r.agent_id):
            return sid, "ownership_return_other_owner", note
        return sid, "ownership_return_same_lane", note

    def release_checkout(self, a: Attempt) -> None:
        """Give the Mesh checkout back. A definitive answer (2xx, or 403/404/409: already released
        or taken over) forgets the token. A transport failure (timeout, 5xx, ...) does NOT: Mesh may
        still hold the lease, and without the token it can be neither released nor replaced until it
        expires, so the token moves to a per-task ``release_pending`` mark that ``retry_releases``
        and the next checkout of the task use."""
        r = self.runner
        self._call("_revoke_artifact_peer", self._life_coord().revoke_artifact_peer, a)
        if not a.checkout.get("token"):
            return
        lease = {"token": a.checkout["token"], "generation": a.checkout.get("generation"),
                 "session_id": a.checkout.get("session_id", a.id), "request_id": a.checkout.get("request_id", "")}
        try:
            self._call("_send_release", self.send_release, a.task_id, lease)
        except MeshError as e:
            first = store_mod.now()
            ttl = dt.timedelta(minutes=r.cfg.checkout_ttl_minutes + 1)   # last heartbeat was at most now
            self._call("_write_pending", self.write_pending, a.task_id, dict(lease, attempt=a.id, tries=0, first_at=store_mod.iso(first),
                                                next_at=store_mod.iso(first + dt.timedelta(seconds=runner_env.RELEASE_RETRY_SECONDS[0])),
                                                deadline=store_mod.iso(first + ttl), last_reason=str(e)[:200]))
            r.store.event(a.id, "release_pending", str(e))
            log.warning("%s: release #%s failed (%s); token kept, retrying", r.agent.name, a.task8, e)
        self._call("_withdraw_fence", self.withdraw_fence, a)
        r.store.update(a, checkout={})

    def fence(self) -> checkout_fence.FenceDir:
        """This lane's fence directory; disabled by ``[runner] checkout_fence = false``."""
        r = self.runner
        root = checkout_fence.default_dir() if r.cfg.checkout_fence else None
        return checkout_fence.FenceDir(root, r.agent_id)

    def publish_fence(self, a: Attempt, *, require_revision: bool = False) -> bool:
        """Write the attempt's lock and the task's current ``input_revision`` for the MCP. False when the
        fence is on and the file could not be written: the turn must not start unfenced (fail closed).
        A fenced ACP turn requires a token and a readable ``input_revision``."""
        r = self.runner
        fence = self._call("_fence", self.fence)
        if not fence.enabled or not a.checkout.get("token"):
            return not require_revision
        revision = None
        try:
            task = r._task(a.task_id) or {}
            revision = task.get("input_revision") if type(task.get("input_revision")) is int else None
        except MeshError as e:
            log.info("%s: #%s input_revision not read (%s)", r.agent.name, a.task8, e)
        if require_revision and (revision is None or revision < 0):
            return False
        try:
            fence.publish(a.task_id, a.id, a.checkout, revision, turn=a.turns + 1)
        except (OSError, ValueError) as e:
            log.warning("%s: #%s fence file not written (%s): start held", r.agent.name, a.task8, e)
            r.store.event(a.id, "fence_publish_failed", f"{type(e).__name__}: {e}"[:300])
            return False
        r.store.event(a.id, "fence_published", json.dumps(
            {"generation": a.checkout.get("generation"), "input_revision": revision, "turn": a.turns + 1}))
        return True

    def withdraw_fence(self, a: Attempt) -> None:
        r = self.runner
        try:
            self._call("_fence", self.fence).withdraw(a.task_id, a.id)
        except (OSError, ValueError) as e:
            log.warning("%s: #%s fence file not removed: %s", r.agent.name, a.task8, e)

    def sweep_fences(self) -> None:
        """Once per process: drop fence files of attempts that no longer hold their lock (a crash)."""
        r = self.runner
        if r._fence_swept or not r.agent_id:
            return
        r._fence_swept = True
        active = {a.task_id: a.id for a in r.store.by_state(r.agent.name, store_mod.ACTIVE) if a.checkout.get("token")}
        try:
            removed = self._call("_fence", self.fence).sweep(active)
        except OSError as e:
            log.warning("%s: fence sweep: %s", r.agent.name, e)
            return
        if removed:
            log.info("%s: fence files of ended attempts removed: %s", r.agent.name,
                     ", ".join(t[:8] for t in removed))

    def holding(self, task_id: str) -> Attempt | None:
        r = self.runner
        for a in r.store.by_state(r.agent.name, store_mod.ACTIVE):
            if a.task_id == task_id and a.checkout.get("token"):
                return a
        return None

    def fence_headers(self, task_id: str) -> dict:
        """Headers of the lock this lane holds on ``task_id`` for the Runner's own writes ({} when none).
        The Runner's notes never send ``input_revision``: a banner is not the agent's result."""
        r = self.runner
        if not r.cfg.checkout_fence:
            return {}
        a = self._call("_holding", self.holding, task_id)
        return checkout_fence.headers(a.checkout) if a is not None else {}

    def fence_refused(self, task_id: str, code: str, body) -> None:
        """Mesh refused one of the Runner's own fenced writes."""
        r = self.runner
        a = self._call("_holding", self.holding, task_id)
        if a is None or code != checkout_fence.LOCK_LOST:
            return
        self._call("_revoke_artifact_peer", self._life_coord().revoke_artifact_peer, a)
        task = r._safe_task(a.task_id)
        why = self._call("_lock_loss_reason", self.lock_loss_reason, a, task, body)
        self._call("_lock_lost", self.lock_lost, a, why, task)
        current = r.store.get(a.id)
        if r._settling != a.id:
            return
        if current is None or current.state not in store_mod.ACTIVE:
            raise runner_env.LockLost(f"checkout lost: {why}")       # settle() stops: nothing more under this attempt
        if not current.checkout:
            # the lock went with the card (review, or the turn's own command): this settle pass stops at the
            # refused write; the next one reads the card again and settles it without the fence
            raise runner_env.LockLost(f"checkout released ({why}): settled again on the next tick")

    def lock_loss_reason(self, a: Attempt, task: dict | None, body=None) -> str:
        """Why the lock is gone, from the task as Mesh shows it now (one line, no secrets)."""
        r = self.runner
        ctx = (body or {}).get("context") if isinstance(body, dict) else None
        if isinstance(ctx, dict) and ctx.get("reassigned"):
            return "reassigned: the card was given to another assignee while the turn ran"
        if not task:
            return "lock gone; the card could not be read"
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        holder = task.get("checked_out_by")
        if assignee and assignee != r.agent_id:
            return "reassigned: the card was given to another assignee while the turn ran"
        if holder == r.agent_id and task.get("checkout_session_id") != a.checkout.get("session_id", a.id):
            return ("self-checkout: the card was checked out again under this agent's identity "
                    "(same identity, new lock), not by the Runner")
        if holder and holder != r.agent_id:
            return "taken over: another holder has the lock"
        return "released or expired: nobody holds the lock this turn worked under"

    def lock_lost(self, a: Attempt, why: str, task: dict | None = None) -> None:
        """The lock of the running attempt is gone and the card is not closed: stop the turn. Nothing more
        is written under this attempt; settle ends it with ``why`` (see ``_lock_loss_stop``).
        ``task``: the card as Mesh shows it now, when the caller read it."""
        r = self.runner
        self._call("_revoke_artifact_peer", self._life_coord().revoke_artifact_peer, a)
        if self._call("_lock_loss_stop", self.lock_loss_stop, a) is not None:
            return                                   # already stopping this turn
        own = self._call("_released_by_own_turn", self.released_by_own_turn, a)
        if own is None:
            return                                   # Mesh unreadable: keep the token, ask again next beat
        if own:
            # The turn's own command (wait_for, finish_task, hand_off) let the lock go in Mesh while a
            # child of the session still runs: the turn has its outcome, settle reads it. Not a lost lock.
            r.store.event(a.id, "checkout_released_by_turn", own)
            self._call("_withdraw_fence", self.withdraw_fence, a)
            r.store.update(a, checkout={})
            return
        if self._call("_left_to_review", self.left_to_review, a, task):
            # Handed over, not taken: the work card is in review (the agent's own move_task, or Mesh moving
            # a parent whose last subtask closed, which lets the lock go too). The turn ends on its own and
            # settle completes it as a card that left the working statuses.
            r.store.event(a.id, "checkout_released_by_review", why)
            self._call("_withdraw_fence", self.withdraw_fence, a)
            r.store.update(a, checkout={})
            return
        log.warning("%s: #%s lock lost (%s): stopping the turn", r.agent.name, a.task8, why)
        r.store.event(a.id, "checkout_lost", why)
        r.store.event(a.id, "lock_lost_stop", json.dumps({"turn": a.turns, "why": why}))
        r.emit("lock_lost_stop", a, reason=why)
        self._call("_withdraw_fence", self.withdraw_fence, a)
        r.store.update(a, checkout={})
        if a.state == "running" and r._settling != a.id:
            if a.pid and adapters_base.group_alive(a.pid, a.stamp):
                r.store.event(a.id, "kill", f"checkout lost: {why}")
                self._call("_kill", self._life_coord().kill, a)
                if isinstance(r.adapter_for(a.harness), interactive.InteractiveAdapter):
                    self._call("_close_window", self._life_coord().close_window, a)
            return              # settle (the next tick) ends it with ``why``
        # not running, or settle() is ending this turn now: the attempt ends here
        note = f"checkout lost: {why}"
        intent = a.wait.get("interactive_prompt_intent")
        if isinstance(intent, dict) and delivery_resolution.claude_pending_outbox(a, intent):
            directory = interactive.agent_dir(r.cfg.state_dir, r.agent.name)
            if not (self._call("_turn_gone", self._life_coord().turn_gone, a) and delivery_recovery.proven_unsent(
                    directory, a.id, intent, r.store.other_sessions(a.id))):
                resolution = intent.get("resolution") or "checkout-lost-before-reconciliation"
                wait = {**a.wait, "interactive_prompt_intent": {**intent, "resolution": resolution}}
                if not r.store.update_with_marks(a, {}, expect=a.state, expect_wait=a.wait, wait=wait):
                    return
                note += f"; HOLD: mandatory delivery pending: {resolution}"
                self._call("_unknown_alert", self._life_coord().unknown_alert, a, intent, resolution, delivery_recovery.journal_accepted(directory, a.id, intent))
        self._call("_finish", self._life_coord().finish, a, "failed", note, lock_lost=True)

    def left_to_review(self, a: Attempt, task: dict | None) -> bool:
        """A work turn's card is in ``review`` now, whoever is its assignee."""
        r = self.runner
        return a.mode == "work" and bool(task) and r.cats.category(task) == "review"

    def released_by_own_turn(self, a: Attempt) -> str | None:
        """The kind and id of a turn command of this agent, recorded in Mesh since this turn started, that
        released the lock (``MESH_RELEASED_ROWS``); "" when there is none; None when Mesh could not be read."""
        r = self.runner
        started = ""
        for at, kind, _ in reversed(r.store.events(a.id)):
            if kind == "fence_published":
                started = at
                break
        start = selection_mod.parse_time(started or self._call("_turn_wall_start", self._life_coord().turn_wall_start, a))
        try:
            rows = r.mesh.turn_outcomes(a.task_id)
        except MeshError as e:
            return "" if e.status in (404, 405, 501) else None
        except OSError:
            return None
        for row in rows:
            at = selection_mod.parse_time(row.get("created_at"))
            if at is None or (start is not None and at <= start):
                break                                    # newest first: the rest predate this turn
            if row.get("agent_id") == r.agent_id and row.get("kind") in self._const("MESH_RELEASED_ROWS"):
                return f"{row.get('kind')}:{row.get('id') or ''}"
        return ""

    def lock_loss_stop(self, a: Attempt) -> str | None:
        """The reason the current turn was stopped for a lost lock, if it was. Keyed by the turn number:
        the delivery acknowledgement of the same turn may record ``running`` again after the stop."""
        r = self.runner
        for _, kind, detail in reversed(r.store.events(a.id)):
            if kind != "lock_lost_stop":
                continue
            try:
                row = json.loads(detail)
            except ValueError:
                continue
            if isinstance(row, dict) and row.get("turn") == a.turns:
                return str(row.get("why") or "")
            return None
        return None

    def fence_refusals(self, a: Attempt) -> list:
        try:
            return self._call("_fence", self.fence).refusals(a.task_id, a.id, since=self._call("_turn_wall_start", self._life_coord().turn_wall_start, a), turn=a.turns)
        except (OSError, ValueError):
            return []

    def watch_fence(self, a: Attempt) -> None:
        """Each tick for a running turn: a fenced write the agent's MCP saw refused for a lost lock
        stops the turn now, not at the next heartbeat."""
        runner = self.runner
        if not runner.cfg.checkout_fence or not a.checkout.get("token"):
            return
        lost = [r for r in self._call("_fence_refusals", self.fence_refusals, a) if r.code == checkout_fence.LOCK_LOST]
        if lost:
            self._call("_revoke_artifact_peer", self._life_coord().revoke_artifact_peer, a)
            task = runner._safe_task(a.task_id)
            if task is not None and runner.cats.category(task) in ("done", "cancelled"):
                return                               # closed: the heartbeat's closed path stops it
            body = {"context": {"reassigned": True}} if any(r.reassigned for r in lost) else None
            self._call("_lock_lost", self.lock_lost, a, self._call("_lock_loss_reason", self.lock_loss_reason, a, task, body), task)

    def forget_lease_mesh_released(self, a: Attempt, outcome: Outcome | None) -> None:
        """Drop the token of a lease Mesh already released with the turn's own command.

        Whatever the runner does with the outcome next, that token is dead. A path that puts the
        attempt back to ``ready`` (a wait sent back, a correction turn) must make the resume
        acquire a new lease for the same session: ``_resume_one`` acquires only when the attempt
        carries no token, so a kept dead token resumed the session without a checkout and every
        turn command it called got 409."""
        r = self.runner
        row_kind = str(((outcome.typed if outcome is not None else None) or {}).get("kind") or "")
        if row_kind not in self._const("MESH_RELEASED_ROWS") or not a.checkout.get("token"):
            return
        r.store.event(a.id, "checkout_released_by_mesh", row_kind)
        self._call("_withdraw_fence", self.withdraw_fence, a)
        r.store.update(a, checkout={})

    def send_release(self, task_id: str, lease: dict) -> None:
        r = self.runner
        r.mesh.release(mesh_mod.Checkout(task_id, lease["token"], lease.get("generation"), "",
                                   lease.get("session_id", ""), lease.get("request_id", "")))

    def read_pending(self, task_id: str) -> dict | None:
        data = self._marks().get(RELEASE_PENDING_KEY, task_id)
        return data if isinstance(data, dict) and data.get("token") else None

    def write_pending(self, task_id: str, data: dict | None) -> None:
        mark_store = self._marks()
        if data:
            mark_store.set(RELEASE_PENDING_KEY, data, task_id)
        else:
            mark_store.clear(RELEASE_PENDING_KEY, task_id)

    def retry_release(self, task_id: str, pend: dict, forced: bool = False) -> bool:
        """One more try of a pending release, at most once per backoff step unless ``forced``.
        True when the record is gone (Mesh answered definitively, or the lease must have expired)."""
        r = self.runner
        t = store_mod.now()
        if not forced and (selection_mod.parse_time(pend.get("next_at")) or t) > t:
            return False
        tries = int(pend.get("tries") or 0) + 1
        try:
            self._call("_send_release", self.send_release, task_id, pend)
        except MeshError as e:
            reason = str(e)[:200]
            if (selection_mod.parse_time(pend.get("deadline")) or t) <= t:
                self._call("_write_pending", self.write_pending, task_id, None)
                log.warning("%s: release #%s still failing: %s; lease expired by now, giving up after %d tries",
                            r.agent.name, task_id[:8], reason, tries)
                return True
            step = runner_env.RELEASE_RETRY_SECONDS[min(tries, len(runner_env.RELEASE_RETRY_SECONDS) - 1)]
            if reason != pend.get("last_reason"):
                log.warning("%s: release #%s still failing: %s", r.agent.name, task_id[:8], reason)
            self._call("_write_pending", self.write_pending, task_id, dict(pend, tries=tries, last_reason=reason,
                                              next_at=store_mod.iso(t + dt.timedelta(seconds=step))))
            return False
        self._call("_write_pending", self.write_pending, task_id, None)
        log.info("%s: release #%s retried: ok (try %d)", r.agent.name, task_id[:8], tries)
        return True

    def retry_releases(self) -> None:
        """Each tick: resend the releases that failed on the wire, on their own backoff."""
        r = self.runner
        for task_id in list(self._marks().marked_tasks(RELEASE_PENDING_KEY)):
            pend = self._call("_read_pending", self.read_pending, task_id)
            if pend is None:
                self._call("_write_pending", self.write_pending, task_id, None)       # unreadable record: nothing to retry with
                continue
            try:
                self._call("_retry_release", self.retry_release, task_id, pend)
            except Exception as e:                       # never cost the rest of the tick
                log.warning("%s: release retry #%s: %s", r.agent.name, task_id[:8], e)

    def pending_checkout(self, a: Attempt) -> tuple[str, str] | None:
        """(session_id, request_id) of an acquire whose answer was lost, if one is remembered for this task."""
        data = self._marks().get(runner_env.CHECKOUT_PENDING_MARK, a.task_id) or {}
        if data.get("session_id") and data.get("request_id"):
            return str(data["session_id"]), str(data["request_id"])
        return None

    def acquire(self, a: Attempt, *, fresh_once: bool = False, replay_only: bool = False) -> bool:
        """Take the Mesh checkout idempotently across a lost response.

        Mesh treats a repeat POST with the same holder, session_id and request_id on a live checkout
        as a replay and returns the original lease and token. A POST whose answer never arrived
        (timeout, 5xx) may still have created the checkout, so its (session_id, request_id) is
        written down BEFORE the request, kept on an ambiguous failure and sent again on the next
        acquire of this task, even from a later attempt. Any other answer is definitive and
        forgets it; a refused replay (the lease was released or expired) is retried once with
        fresh ids. A cleanup replay is bound to this attempt and never requests fresh ids."""
        r = self.runner
        pending = self._call("_pending_checkout", self.pending_checkout, a)
        if replay_only and (not pending or pending[0] != a.id or fresh_once):
            return False
        if fresh_once and (pending or self._call("_read_pending", self.read_pending, a.task_id) is not None):
            return False
        flushed = False
        for _ in range(1 if fresh_once or replay_only else 3):
            replay = pending is not None
            session_id, request_id = pending or (a.id, str(uuid.uuid4()))
            mark_store = self._marks()
            mark_store.set(runner_env.CHECKOUT_PENDING_MARK, {"session_id": session_id, "request_id": request_id}, a.task_id)
            try:
                co = r.mesh.checkout(a.task_id, session_id, request_id, r.cfg.checkout_ttl_minutes)
            except MeshError as e:
                r.store.event(a.id, "checkout_refused", str(e))
                if e.status == 0 or e.status == 408 or e.status >= 500:
                    log.warning("%s: checkout #%s answer lost (%s); kept request %s%s",
                                r.agent.name, a.task8, e, request_id[:8],
                                " for reconciliation" if fresh_once else " for replay")
                    return False                  # may exist on the server: keep the ids
                held = self._call("_read_pending", self.read_pending, a.task_id) if e.status == 409 and not flushed and not fresh_once and not replay_only else None
                if held is not None:
                    # Mesh still holds the lease whose release never got through: release it with
                    # the kept token, then ask again in this same tick.
                    flushed = True
                    if self._call("_retry_release", self.retry_release, a.task_id, held, forced=True):
                        continue
                mark_store.clear(runner_env.CHECKOUT_PENDING_MARK, a.task_id)
                if replay and e.status == 409:
                    pending = None                # the old lease is gone, or never was ours: start over
                    continue
                return False
            # Persist the lease first: until the token is on the attempt, the pending ids are the
            # only way back to it (a crash or a failed update here must not lose both).
            incarnation = json.dumps({"attempt": a.id, "generation": co.generation,
                                      "session_id": co.session_id, "request_id": co.request_id}, sort_keys=True)
            checkout = {"token": co.token, "generation": co.generation,
                        "session_id": co.session_id, "request_id": co.request_id}
            if self._call("_needs_peer_lease_expiry", self._life_coord().needs_peer_lease_expiry):
                checkout["expires_at"] = co.expires_at
            r.store.update_with_marks(a, {named_result_wait.CHECKOUT_INCARNATION: incarnation},
                                         checkout=checkout)
            mark_store.clear(runner_env.CHECKOUT_PENDING_MARK, a.task_id)
            if self._call("_read_pending", self.read_pending, a.task_id) is not None:
                self._call("_write_pending", self.write_pending, a.task_id, None)      # a new lease: the old token is dead for good
            return True
        return False

    def suspend_waiting(self, a: Attempt, *, requested: bool = False) -> None:
        # This pending delivery is bound to the verified restored paths. A
        # second checkpoint generation before its ACK would erase that binding.
        runner = self.runner
        if "unsent_scope_recovery" in (a.wait or {}):
            return
        if runner._maintenance_held(a):
            return
        own = runner.agent.workspace_wait_release_minutes
        threshold = runner.cfg.workspace_wait_release_minutes if own is None else own
        started = selection_mod.parse_time(a.wait.get("started")) or selection_mod.parse_time(a.updated_at)
        if not requested and self._call("_umbrella_waits", self.umbrella_waits, a):
            requested = True                # an umbrella sleeps on its children: no lease, no delay
        if not requested and (threshold <= 0 or not started or store_mod.now() - started < dt.timedelta(minutes=threshold)):
            return
        if not requested and not self._call("_wait_frees_workspace", self.wait_frees_workspace, a.wait, threshold):
            return
        # POSIX does not reuse a pid while a process group with that id exists. A live process
        # with this pid and a start time other than the stored stamp therefore means the
        # attempt's original group is gone. Without a stamp the answer stays conservative.
        proc = runner.procs.get(a.id)
        if proc is not None:
            proc.poll()
        if adapters_base.group_alive(a.pid, a.stamp):
            raise WorkspaceError("checkpoint: writer group still alive; lease retained")
        rows = runner.pool._checkpoint_rows(a.id)
        if rows and all(r["phase"] == "released" for r in rows) and not runner.pool.leased_to(a.id):
            return
        self._call("_suspend_workspaces", self.suspend_workspaces, a, "wait")
        if runner.pool._checkpoint_rows(a.id):
            runner.store.event(a.id, "workspace_suspended", "verified durable snapshot; leases returned")

    def suspend_metadata(self, a: Attempt) -> dict:
        """What a checkpoint manifest records about the attempt it suspends. ``task`` names
        the card in the slim fallback log line."""
        r = self.runner
        return {"session_id": a.session_id, "harness": a.harness, "task": a.task_id,
                "checkpoint_generation": workspace_requests.generation(a),
                "cwd": str(r.agent.profile_dir), "workspaces": a.workspaces, "wait": a.wait}

    def umbrella_waits(self, a: Attempt) -> bool:
        """A parent task with open children waiting on something other than CI: it only resumes
        when a child changes or someone writes (see ``_family_hold``), so it keeps no worktree
        lease meanwhile. Unreadable children are uncertainty: the lease stays."""
        r = self.runner
        if a.mode != "work" or not a.wait.get("kind") or not a.workspaces:
            return False
        if not self._call("_wait_frees_workspace", self.wait_frees_workspace, a.wait, 0):      # CI waits and unknown deadlines keep the tree
            return False
        if r.pool.leased_to(a.id) == []:
            return False                    # nothing left to give back
        try:
            task = r._task(a.task_id)
            if not int(task.get("subtask_count") or 0):
                return False
            return any(r.cats.category(k) in runner_env.OPEN_CHILD for k in r.mesh.subtasks(a.task_id))
        except MeshError:
            return False

    @staticmethod
    def wait_frees_workspace(wait: dict, threshold_minutes: float) -> bool:
        """Only waits that do not need the working copy soon give the slot back.

        pipeline waits, and mr waits that watch CI (``ci_change``), resume right after CI and
        edit the same tree, so they keep it. A ``merge`` wait is driven by the runner's own gate
        (run from ``merge_command_cwd``, never in the task tree) and an ``mr`` wait on the
        ``merged`` contract only watches the MR state, so both give the slot back; an ``mr`` wait
        with no readable contract keeps it (uncertainty is never permission to release).
        A time wait that ends within the threshold would just re-lease at once;
        one with a missing or unreadable deadline keeps the slot too.
        """
        kind = wait.get("kind")
        if kind == "pipeline":
            return False
        if kind == "mr":
            contract = wait.get("mr_state")
            # the same contract typed_event accepts; anything else is uncertainty, kept
            if (wait.get("ci_change") or not isinstance(contract, dict)
                    or contract.get("predicate") != "merged" or contract.get("state") != "opened"):
                return False
        if wait.get("kind") == "time":
            until = selection_mod.parse_time(wait.get("until"))
            # An unknown remainder is uncertainty, never permission to release.
            if until is None or until - store_mod.now() < dt.timedelta(minutes=threshold_minutes):
                return False
        return True

    def suspend_held_ready(self, a: Attempt, *, reconcile: bool = False) -> dict | None:
        """Apply the existing opt-in release policy to an admission-held ready attempt.

        Keep readiness and the original WAIT intact. The hold clock belongs to
        this exact attempt and survives restart; checkout bookkeeping must not
        restart it on every refused admission. Return the ownership read for
        closure checks. Only scheduled reconciliation needs a read without a timer.
        """
        r = self.runner
        own = r.agent.workspace_wait_release_minutes
        threshold = r.cfg.workspace_wait_release_minutes if own is None else own
        if a.state != "ready" or r._maintenance_held(a):
            return
        if threshold <= 0 or not r.pool.leased_to(a.id):
            return r._task(a.task_id) if reconcile else None
        mark_store = self._marks(agent=a.agent)
        value = mark_store.get(runner_env.WORKSPACE_READY_HOLD_MARK, a.task_id) or {}
        started = selection_mod.parse_time(value.get("since")) if value.get("attempt") == a.id else None
        if started is None:
            mark_store.set(runner_env.WORKSPACE_READY_HOLD_MARK, {"attempt": a.id, "since": store_mod.iso()}, a.task_id)
            return
        if store_mod.now() - started < dt.timedelta(minutes=threshold):
            return
        # A hold never grants ownership. Re-read immediately before capture;
        # unknown ownership retains the source rather than releasing it.
        task = r._task(a.task_id)
        if r._still_ours(task, a.mode):
            self._call("_suspend_waiting", self.suspend_waiting, a, requested=True)
        return task

    def admission_drift(self, repo_name: str, *, local=False):
        """Fresh canonical config vs. the one this process runs. Only the requested repo may differ;
        credentials are not compared (rotation is not drift)."""
        runner = self.runner
        if runner.cfg.source is None:
            return "no config source", None
        try:
            fresh = config_mod.load(runner.cfg.source)
        except Exception:
            return "config unreadable", None

        def plain(agent):
            # Names always count; values only for non-credential variables (PATH etc. are config).
            def scrub(values):
                return {k: ("" if re.search(r"KEY|TOKEN|SECRET|PASS|AUTH|CRED", k, re.I) else v)
                        for k, v in (values or {}).items()}
            env = scrub(agent.declared_env)
            return dataclasses.replace(agent, repos=[], env=env, declared_env=env,
                                       inline_env=scrub(agent.inline_env), key="")

        def top(cfg):
            skip = {f.name for f in dataclasses.fields(cfg) if any(w in f.name for w in ("token", "secret", "key", "auth", "credential"))}
            return dataclasses.replace(cfg, agents=[], **{n: "" for n in skip})

        if top(fresh) != top(runner.cfg):
            return "runner config drift", None
        mine = {x.name: x for x in runner.cfg.agents}
        theirs = {x.name: x for x in fresh.agents}
        if mine.keys() != theirs.keys() or any(plain(mine[n]) != plain(theirs[n]) for n in mine):
            return "agent config drift", None
        for n in mine:
            if n != runner.agent.name and mine[n].repos != theirs[n].repos:
                return "agent config drift", None
        have = [r for r in runner.agent.repos if r.name != repo_name]
        want = [r for r in theirs[runner.agent.name].repos if r.name != repo_name]
        if have != want:
            return "repository config drift", None
        if local:
            try:
                return "", local_canon.configured_source(fresh, repo_name)
            except ValueError:
                return "local canonical source not registered", None
        specs = runner.access.lane_repos(theirs[runner.agent.name].repos, fresh.host_repositories)
        spec = next((r for r in specs if r.name == repo_name), None)
        return ("" if spec else "repository not configured"), spec

    def repo_admission_request(self, request: dict) -> str | dict:
        """Attach one newly configured repo to a waiting attempt. Existing leases, session and
        checkpoint are untouched; intent mark + lease + commit make a crash at any point retryable."""
        runner = self.runner
        a = runner.store.get(request['attempt'])
        if (a is None or a.agent != runner.agent.name or a.task_id != request['task']
                or a.state != 'waiting'):
            return 'rejected_identity_or_state'
        if workspace_requests.generation(a) != request['generation']:
            return 'rejected_wait_generation'
        if runner._maintenance_held(a):
            return 'rejected_maintenance_hold'
        repo = request['repo']
        # per attempt+repo: a new request id adopts a crashed one's lease
        adm_key = REPO_ADMISSION_PREFIX.subkey(f"{a.id}:{repo}")
        mark_store = self._marks(agent=a.agent)
        stage = 'validate'
        try:
            journal = mark_store.get(adm_key, a.task_id)
            finished = bool(journal and journal.get('phase') == 'done')
            if journal is None and request['expires'] <= int(time.time()):
                return 'expired'
            if a.pid and adapters_base.group_alive(a.pid, a.stamp):
                return 'rejected_active_writer'
            if repo_admission.journal_unsafe(runner.pool, runner.store, a, repo):
                return 'rejected_checkpointed'
            if not a.workspaces:
                return 'rejected_no_workspaces'
            if not runner._still_ours(runner._task(a.task_id), a.mode):
                return 'rejected_ownership'
            reason, spec = self._call("_admission_drift", self.admission_drift, repo)
            if reason:
                return 'rejected_config'
            if runner.access.mesh and not any(
                    s.name == repo and repo_admission.spec_digest(s) == repo_admission.spec_digest(spec)
                    for s in runner.lane_repos):
                return 'rejected_config'          # under Mesh access a config entry alone grants nothing
            if repo_admission.spec_digest(spec) != request['spec']:
                return 'rejected_spec_mismatch'
            pool_name = runner.pool._pool(repo)
            rows = [r for r in runner.pool.rows() if r['attempt'] == a.id]
            target = [r for r in rows if r['pool'] == pool_name]
            others = [r for r in rows if r['pool'] != pool_name]
            if target and all(r['path'] in a.workspaces for r in target):
                # Idempotent success only for a consistent inventory: every lease still ours.
                if any(r['state'] != 'leased' for r in rows) or sorted(r['path'] for r in rows) != sorted(a.workspaces):
                    return 'rejected_foreign_lease'
                return 'admitted' if finished else 'already_admitted'
            if finished:
                return 'rejected_foreign_lease'      # journal says attached, leases/workspaces disagree
            if (any(r['state'] != 'leased' for r in rows) or len(target) > 1
                    or sorted(r['path'] for r in others) != sorted(a.workspaces)
                    or (target and journal is None)):
                return 'rejected_foreign_lease'
            registered = repo not in runner.pool.repos
            if registered:
                if any(r.name == repo for r in runner.agent.repos):
                    return 'rejected_config'
                if runner.pool.disk_hold():
                    return 'rejected_disk'
                runner.pool.repos[repo] = spec
                if runner.pool.full(repo):
                    del runner.pool.repos[repo]
                    return 'rejected_pool_full'
            if journal is None:
                mark_store.set(adm_key, {'phase': 'intent', 'attempt': a.id, 'repo': repo}, a.task_id)
            stage = 'lease'
            try:
                path = str(target[0]['path']) if target else str(runner.pool.lease(a.id, repo))
            except Exception:
                if not any(r['attempt'] == a.id and r['pool'] == pool_name for r in runner.pool.rows()):
                    if registered:
                        runner.pool.repos.pop(repo, None)
                    mark_store.clear(adm_key, a.task_id)
                raise
            stage = 'commit'
            if not any(r.name == repo for r in runner.agent.repos):
                runner.agent.repos.append(spec)
            adm_marks = {
                **adm_key.as_mark({'phase': 'done', 'attempt': a.id, 'repo': repo, 'path': path}),
                **runner_env.ADMISSION_NOTICE_MARK.as_mark({'attempt': a.id, 'repo': repo, 'path': path}),
            }
            if not runner.store.update_with_marks(
                    a, adm_marks,
                    expect='waiting', expect_wait=a.wait, workspaces=list(a.workspaces) + [path]):
                return 'failed_preserved'
            runner.emit('workspace', a, event=f'repository {repo} admitted')
            return 'admitted'
        except Exception as exc:
            message = str(exc)
            # No traceback or raw subprocess output: both can carry credentials. Mask known
            # credential values before the existing bounded, token/URL-aware error excerpt.
            secrets = [v for k, v in runner.env.items()
                       if re.search(r'KEY|TOKEN|SECRET|PASS|AUTH|CRED', k, re.I) and v]
            secrets.append(runner.agent.key)
            for value in sorted(set(secrets), key=len, reverse=True):
                if value:
                    message = message.replace(value, '[redacted]')
            error = {'stage': stage, 'type': type(exc).__name__,
                     'message': runner_messages.startup_error_excerpt(message)}
            log.warning('repo admission failed: request=%s attempt=%s repo=%s stage=%s %s: %s; '
                        'existing workspaces and leases preserved', request['request_id'], a.id,
                        repo, stage, error['type'], error['message'])
            return {'status': 'failed_preserved', 'at': int(time.time()), 'error': error}

    def admission_notice(self, a: Attempt, *, reissued: dict[str, str] | None = None) -> str:
        n = self._marks(agent=a.agent).get(runner_env.ADMISSION_NOTICE_MARK, a.task_id) or {}
        if n.get('attempt') != a.id:
            return ""
        added = n.get('added') or [{'repo': n.get('repo'), 'path': n.get('path')}]
        return "".join("\n[runner] Repository " + str(x.get('repo')) + " was added to this task; its leased "
                       "workspace is " + prompts.workspace_paths([str(x.get('path'))], a.harness)[0]
                       + ". Existing workspaces are unchanged."
                       for x in added if isinstance(x, dict) and x.get('repo') not in (reissued or {}))

    def workspace_request(self, request: dict) -> str:
        r = self.runner
        a = r.store.get(request['attempt'])
        if (a is None or a.agent != r.agent.name or a.task_id != request['task']
                or a.state != 'waiting'):
            return 'rejected_identity_or_state'
        if workspace_requests.generation(a) != request['generation']:
            return 'rejected_wait_generation'
        if r._maintenance_held(a):
            return 'rejected_maintenance_hold'
        try:
            rows = r.pool._checkpoint_rows(a.id)
            leases = r.pool.leased_to(a.id)
            if rows and all(row['phase'] == 'released' for row in rows) and not leases:
                return 'suspended'  # crash after release, before receipt (even past TTL)
            if request['expires'] <= int(time.time()):
                return 'expired'
            if not leases:
                return 'rejected_no_lease'
            # A request releases storage only, never the task's hold or checkout.
            task = r._task(a.task_id)
            if not r._still_ours(task, a.mode):
                return 'rejected_ownership'
            if request['expires'] <= int(time.time()):
                return 'expired'
            self._call("_suspend_waiting", self.suspend_waiting, a, requested=True)
            return 'suspended' if not r.pool.leased_to(a.id) else 'rejected_no_release'
        except Exception:
            # Keep receipts allowlisted: exception strings may contain paths or
            # external response bodies. Existing checkpoint journal is the proof.
            log.warning('workspace request failed for attempt %s; inspect checkpoint journal', a.id)
            return 'failed_preserved'

    def recheck_checkpoint_quarantine(self, a: Attempt) -> None:
        """One ordinary admission after this exact failed suspension was repaired.

        Released journals are written only after replay verification and lease
        return. Manifests bind new captures (including failures before the first
        journal) to the attempt's generation; partial captures keep their IDs.
        This removes only the exception backoff, never any admission/native gate.
        """
        runner = self.runner
        key = (a.id, "resume")
        held = runner._checkpoint_quarantine.get(key)
        if not held or held["deadline"] != runner._quarantine.get(key):
            return
        if (a.state != "ready" or a.agent != runner.agent.name
                or held["attempt"] != a.id or held["generation"] != workspace_requests.generation(a)
                or not held["sources"] or held["sources"] != sorted(a.workspaces)
                or adapters_base.group_alive(a.pid, a.stamp) or runner.pool.leased_to(a.id)):
            return
        rows = runner.pool._checkpoint_rows(a.id)
        if (not rows or any(r["phase"] != "released" for r in rows)
                or sorted(r["source"] for r in rows) != held["sources"]
                or any(held["checkpoints"].get(r["repo"], r["checkpoint"]) != r["checkpoint"] for r in rows)
                or set(held["checkpoints"]) - {r["repo"] for r in rows}):
            return
        try:
            for row in rows:
                data = runner.pool._checkpoints().read(Path(row["checkpoint"]))
                meta = data.get("metadata", {})
                if (meta.get("checkpoint_generation") != held["generation"]
                        or meta.get("attempt") != a.id or meta.get("task") != a.task_id
                        or meta.get("repo") != row["repo"] or data.get("source") != row["source"]):
                    return
        except (WorkspaceError, OSError, ValueError, TypeError):
            return
        del runner._checkpoint_quarantine[key]      # consume before re-entering admission
        runner._quarantine.pop(key, None)
        runner._errors.pop(key, None)
        # _resume_one also backs off this same suspension exception. Preserve a
        # newer admission hold if another reason has superseded that failure.
        if held["resume_hold"] is not None and runner._resume_hold.get(a.id) == held["resume_hold"]:
            self._call("_clear_resume_hold", self._gate_coord().clear_resume_hold, a.id)
        runner.store.event(a.id, "checkpoint_quarantine_recheck", json.dumps({
            "step": "resume", "generation": held["generation"], "cause": held["cause"],
            "checkpoints": [r["checkpoint"] for r in rows]}))

    def branch_blocked(self, a: Attempt) -> bool:
        """The resume waits for the live attempt whose slot has its branch checked out. A cheap store
        check per tick, no git: the wait ends when that attempt ends or releases the slot (and is
        re-examined after TASK_HOLD_SECONDS, in case the holder moved to another branch)."""
        r = self.runner
        wait = r._branch_wait.get(a.id)
        if wait is None:
            return False
        holder, path, recheck = wait
        if time.monotonic() < recheck and r.pool.attempt_holds_slot(holder, path):
            return True
        del r._branch_wait[a.id]
        return False

    def hold_for_branch(self, a: Attempt, exc: BranchInUse) -> None:
        """The branch to restore is checked out elsewhere: a hold, not a failed resume."""
        r = self.runner
        if exc.live:
            r._branch_wait[a.id] = (exc.holder_attempt, exc.holder_path,
                                       time.monotonic() + start_gate_mod.TASK_HOLD_SECONDS)
        else:
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, str(exc)[:200])
        self._call("_log_hold", self._gate_coord().log_hold, "resume", a.task8, str(exc), episode="resume branch")

    def restore_session_verdict(self, a: Attempt, paths: list[str], restored: list[dict]) -> tuple[bool, str]:
        """(keep the native session, reason) after a checkpoint restore of this attempt.

        Kept when every restored workspace is at the very path the session ran in, the
        checkpoint recorded this attempt's own session/harness/cwd, and nothing changed since.
        A restore into other slots also keeps a Claude session when its launch carries the path
        guard (``_moved_restore_guarded``); otherwise the moved session starts fresh.
        """
        r = self.runner
        if not a.session_id:
            return False, "session_missing"
        meta = [m.get("metadata", {}) for m in restored]
        if not meta or any(m.get("session_id") != a.session_id for m in meta):
            return False, "session_unverified"
        if any(m.get("harness") != a.harness or m.get("cwd") != str(r.agent.profile_dir) for m in meta):
            return False, "cwd_or_harness_changed"
        if sorted(paths) != sorted(a.workspaces) or any(sorted(m.get("workspaces", [])) != sorted(paths) for m in meta):
            if self._call("_moved_restore_guarded", self.moved_restore_guarded, a, paths, meta):
                return True, "workspace_restore_moved"
            return False, "path_changed"
        return True, "workspace_restore_same_path"

    def moved_restore_guarded(self, a: Attempt, paths: list[str], meta: list[dict]) -> bool:
        """The restore put this session's own working copies into other slots, and the session can be kept.

        The old paths are all over the session's history and may now hold another attempt's work; the
        agents skip permission prompts. So the session is kept only when its launch installs the path
        guard that refuses those paths (an interactive Claude session), and the checkpoint proves which
        path moved where. Everything else starts fresh, as before."""
        if any(sorted(m.get("workspaces", [])) != sorted(a.workspaces) for m in meta):
            return False                 # the checkpoint did not record the paths this session ran in
        return bool(self._call("_restore_moves", self.restore_moves, a, paths)) and self._call("_path_guard_ready", self.path_guard_ready, a)

    def path_guard_ready(self, a: Attempt) -> bool:
        """This attempt's next launch can carry the PreToolUse path guard: a Claude session started by the
        interactive driver, whose per-session settings take hooks (tui_driver.harness_argv). Headless
        ``claude -p`` and Codex get no such hook from the runner."""
        r = self.runner
        adapter = r.adapter_for(a.harness)
        return (a.harness == "claude" and getattr(adapter, "name", "") == "claude"
                and isinstance(adapter, interactive.InteractiveAdapter) and interactive.GUARD.is_file())

    def restore_moves(self, a: Attempt, paths: list[str]) -> dict[str, str]:
        """{old: new} of the slots this restore changed, from the checkpoint journal; {} when the journal
        does not account for exactly the attempt's old paths and the restored ones."""
        runner = self.runner
        rows = runner.pool._checkpoint_rows(a.id)
        if (sorted(r["source"] for r in rows) != sorted(a.workspaces)
                or sorted(r["target"] or "" for r in rows) != sorted(paths)):
            return {}
        return {r["source"]: r["target"] for r in rows if r["source"] != r["target"]}

    def session_moves(self, a: Attempt, key: str | marks.MarkKey[dict[str, Any]]) -> dict[str, str] | None:
        """The moves a ``WORKSPACE_MOVES``/``MOVED_NOTICE`` mark holds for this attempt's native session:
        {} when none, None when the mark cannot be read (the caller fails closed)."""
        if isinstance(key, marks.MarkKey):
            mkey = key
        elif key == runner_env.MOVED_NOTICE:
            mkey = runner_env.MOVED_NOTICE_MARK
        elif key == runner_env.WORKSPACE_MOVES:
            mkey = WORKSPACE_MOVES_KEY
        else:
            mkey = marks.MarkKey(key, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
        raw = self._marks(agent=a.agent).get_raw(mkey, a.task_id)
        if raw is None:
            return {}
        try:
            data = mkey.decode(raw[0])
        except (ValueError, TypeError):
            return None
        if not isinstance(data.get("moves"), dict):
            return None
        if not a.session_id or data.get("session_id") != a.session_id:
            return {}                    # another session's moves: this one never saw those paths
        if mkey.name == runner_env.MOVED_NOTICE and data.get("attempt") != a.id:
            return {}
        return data["moves"]

    def moved_marks(self, a: Attempt, paths: list[str]) -> tuple[dict[str, str], int]:
        """The marks that record a guarded moved restore, and how many slots moved. Each move is recorded
        under the old path and its physical path (the session may have been told either), leading to the
        path the session is told now; earlier moves of the same session follow it (``path_guard.chain``)."""
        moves = self._call("_restore_moves", self.restore_moves, a, paths)
        told = dict(zip(paths, self._call("_issued_paths", self.issued_paths, a.id, paths)))
        fresh = {stale: told[new] for old, new in moves.items()
                 for stale in dict.fromkeys((old, os.path.realpath(old)))}
        current = set(paths) | set(told.values())
        marks_out = {}
        for mkey in (WORKSPACE_MOVES_KEY, runner_env.MOVED_NOTICE_MARK):
            chained = path_guard.chain(self._call("_session_moves", self.session_moves, a, mkey.name) or {}, fresh, current)
            marks_out.update(mkey.as_mark({"session_id": a.session_id, "attempt": a.id, "moves": chained}))
        return marks_out, len(moves)

    def moved_notice(self, a: Attempt) -> str:
        """The block that opens the first resumed turn after a move ("" when there is nothing to tell)."""
        moves = self._call("_session_moves", self.session_moves, a, self._const("MOVED_NOTICE")) or {}
        return prompts.moved_workspaces_block(moves, harness=a.harness)

    def path_guard_launch(self, a: Attempt) -> str | None:
        """Prepare the path guard for resuming ``a``'s session: "" when the session has no moved working
        copies, the map file the driver installs the guard from, or None when the session has moves but
        this launch cannot carry the guard (then it must not resume)."""
        r = self.runner
        moves = self._call("_session_moves", self.session_moves, a, self._const("WORKSPACE_MOVES"))
        if moves == {}:
            return ""
        if moves is None or not self._call("_path_guard_ready", self.path_guard_ready, a):
            return None
        path = path_guard.moves_path(interactive.agent_dir(r.cfg.state_dir, r.agent.name), a.id)
        try:
            path_guard.write(path, moves)
        except OSError as exc:
            log.warning("%s: #%s path guard map not written: %s", r.agent.name, a.task8, exc)
            return None
        return str(path)

    def issued_paths(self, attempt_id: str, paths: list[str]) -> list[str]:
        """Paths as the session must see them. A refusal keeps the recorded path in the text only:
        _spawn refuses the same slot before any process starts."""
        r = self.runner
        try:
            return [r.pool.issue(attempt_id, p) for p in paths]
        except WorkspaceError:
            return list(paths)

    def pool_alias_notice(self, a: Attempt, issued: list[str], prefix: str) -> str:
        r = self.runner
        inventory = {spec.name: spec for spec in r.lane_repos}
        projects = {spec.project for spec in inventory.values() if spec.pool_alias_of}
        if not projects:
            return ''
        paths = dict(zip(a.workspaces, issued))
        receipt = []
        for row in r.pool.rows():
            spec = inventory.get(row['pool'].split('/', 1)[1])
            if (row['attempt'] != a.id or row['state'] != 'leased' or row['path'] not in paths
                    or spec is None or spec.project not in projects):
                continue
            path = Path(paths[row['path']])
            receipt.append({'pool': spec.name, 'pool_alias_of': spec.pool_alias_of,
                            'project': spec.project._asdict(), 'workspace': prompts.workspace_paths([str(path)], a.harness)[0],
                            'head': r.pool.run_git(path, 'rev-parse', 'HEAD', env=r.pool.env),
                            'branch': r.pool.run_git(path, 'rev-parse', '--symbolic-full-name', 'HEAD',
                                                        env=r.pool.env)})
        if not receipt:
            return ''
        return '\n' + prefix + json.dumps({
            'workspaces': receipt, 'instruction': 'These are separate workspaces of the same admitted project. '
            'Preserve each HEAD and WIP separately.'}, sort_keys=True) + '\n'

    @staticmethod
    def git_status(path: str, *, write_policy: LaneWritePolicy | None = None) -> list[str] | None:
        """``git status --short`` of a working copy: its lines, or None when it cannot be read."""
        try:
            if write_policy is not None:
                # Git's short format has significant leading spaces on the first line.
                done = workspace_mod._run_git(["git", "-C", path, "status", "--short"], env=dict(os.environ),
                                         timeout=15, write_policy=write_policy)
            else:
                done = subprocess.run(["git", "-C", path, "status", "--short"], capture_output=True, text=True,
                                      timeout=15)
        except (OSError, WorkspaceError, subprocess.SubprocessError):
            return None
        if done.returncode != 0:
            return None
        return [line for line in done.stdout.splitlines() if line.strip()]

    def pool_full(self) -> bool:
        """Record disk pressure or full repositories. Callers apply the task's workspace plan."""
        runner = self.runner
        full = [r.name for r in runner.lane_repos if runner.pool.full(r.name)]
        disk = runner.pool.disk_hold()
        hold = disk
        if full and not disk:
            held = len(runner.store.by_state(runner.agent.name, store_mod.ACTIVE + ("waiting", "ready")))
            hold = f"worktree pool full: {', '.join(full)} ({held} open tasks hold them)"
            if stuck := runner.pool.held_slots(full):
                hold += "; held: " + "; ".join(stuck)
        if bool(hold) != runner._pool_hold_logged:        # log the edges, not every tick
            runner._pool_hold_logged = bool(hold)
            log.info("%s: %s", runner.agent.name, hold or "workspace capacity available")
        runner._pool_hold = hold
        return bool(hold)

    def repo_preflight_refused(self, a: Attempt, task: dict, backoff: float, resume: bool = False, *,
                                links: list[dict] | None = None, checked_out: bool = False) -> bool:
        """Refuse a code/review start whose required repository this lane cannot reach, before any
        lease or model turn. One durable handoff comment per distinct fact set; transient slot
        waits are left to the existing pool hold. Never changes config, clones or other leases."""
        runner = self.runner
        if not runner.gitlab:
            return False
        if links is None:
            links = checkout_scope.visible_links(runner, a.task_id)
        if not links:
            return False                       # unreadable or absent: the normal path decides
        approved = [s for ag in runner.cfg.agents for s in ag.repos]
        leased = {r["pool"].split("/", 1)[1] for r in runner.pool.rows()
                  if r["attempt"] == a.id and r["state"] == "leased"}
        verdict = repo_requirements.check(
            links, runner.gitlab.base_url, agent_repos=list(runner.lane_repos), approved_repos=approved,
            leased_repos=leased, checkpoint_open=bool(runner.pool._checkpoint_rows(a.id)),
            resuming=bool(a.workspaces), pool_full=runner.pool.full, config_only=resume,
            access=runner.access.current)
        if not verdict.durable:
            return False
        mark_store = self._marks()
        seen = mark_store.get(REPO_PREFLIGHT_KEY, a.task_id)
        key = self._call("_repo_preflight_key", self.repo_preflight_key, verdict)
        if seen != key:
            mark_store.set(REPO_PREFLIGHT_KEY, key, a.task_id)
            self._call("_repo_preflight_note", self.repo_preflight_note, a.task_id, verdict)
            runner.store.event(a.id, "repo_preflight_refused", json.dumps(verdict.as_dict()))
        if resume:
            self._call("_set_resume_hold", self._gate_coord().set_resume_hold, a, backoff, f"repository preflight: {verdict.reason}")
            if verdict.needs_access:
                runner._access_resume_hold[a.id] = backoff
            return True
        note = f"repository preflight: {verdict.reason}"
        if checked_out:
            self._call("_finish", self._life_coord().finish, a, "aborted", note)
        else:
            runner.life.to_aborted(a, note=note)
        runner._task_backoff[a.task_id] = backoff
        if verdict.needs_access:
            runner._access_backoff[a.task_id] = backoff
        return True

    def repo_access_contact(self) -> str:
        """Who grants this lane repository access: the first of ``repo_access_contacts`` that is not
        this lane itself (by lane name or Mesh name; a lane's own mention files no card). "" = none."""
        r = self.runner
        own = {r.agent.name.casefold(), str((r.me or {}).get("name") or "").casefold()}
        return next((c for c in r.cfg.repo_access_contacts if c.casefold() not in own), "")

    def repo_preflight_key(self, verdict) -> str:
        """The stored handoff mark: the fingerprint, plus the addressee of an access refusal, so the
        same facts are handed off once per addressee (a card refused before addressing existed, or
        under another contact, is addressed once more)."""
        contact = self._call("_repo_access_contact", self.repo_access_contact) if verdict.needs_access else ""
        return verdict.fingerprint + (f"@{contact}" if contact else "")

    def repo_preflight_note(self, task_id: str, verdict) -> None:
        """The one handoff comment of a refusal. An access refusal opens with ``@<contact>`` at the
        start of a line and no ``[runner`` prefix, so the contact's runner files a request card for
        it (``deliver_mentions``); runner-side reasons keep the plain runner comment."""
        r = self.runner
        contact = self._call("_repo_access_contact", self.repo_access_contact) if verdict.needs_access else ""
        facts = verdict.as_dict()
        key = r._note_key(task_id, "repo-preflight")
        if not contact:
            if r._comment(task_id, verdict.text() + "\n\nrepo_preflight=" + json.dumps(facts), key=key):
                r._note_delivered(task_id, "repo-preflight")
            return
        tail = "\n\nrepo_preflight=" + json.dumps({**facts, "next_actor": contact})
        lane = str((r.me or {}).get("name") or "") or r.agent.name
        try:
            r.mesh.add_comment(task_id, verdict.text(addressee=contact, lane=lane) + tail, key=key)
            r._note_delivered(task_id, "repo-preflight")
        except MeshError as e:
            log.warning("%s: comment on #%s failed: %s", r.agent.name, task_id[:8], e)

    def repo_preflight_hold(self, task: dict, mode: str) -> str:
        """A card already refused for a repository this lane cannot reach is held, without a new attempt.

        The refusal is durable: only an operator's config change or a change of the card's merge request
        links ends it. The start path used to learn that again every backoff period by reserving an
        attempt, refusing it and aborting it. Once the start path has refused a card
        (the ``repo_preflight`` mark), the same
        check runs here, before any attempt exists, and the card shows why it is not started.

        The facts are re-read at most every ``REPO_HOLD_RECHECK_SECONDS`` or when the card changes. A new
        durable fact set is handed off once, like the first one; when nothing durable blocks any more the
        mark is cleared and the ordinary start decides. Unreadable links hold nothing."""
        r = self.runner
        if not r.gitlab or workspace_scope.metadata_only(task, mode):
            return ""
        tid = task["id"]
        mark_store = self._marks()
        seen = mark_store.get(REPO_PREFLIGHT_KEY, tid)
        if not seen:
            return ""
        # the card's version, this lane's repositories and its access revision: any change asks again at once
        stamp = ((task.get("updated_at") or "") + "|" + ",".join(sorted(spec.name for spec in r.lane_repos))
                 + "|" + r.access.stamp())
        cached = r._repo_hold_checked.get(tid)
        if cached and cached[0] == stamp and time.monotonic() - cached[1] < self._const("REPO_HOLD_RECHECK_SECONDS"):
            return cached[2]
        try:
            links = r.mesh.vcs_links(tid)
        except (MeshError, OSError):
            return ""
        approved = [spec for agent in r.cfg.agents for spec in agent.repos]
        # durable facts only: a full pool is a transient fact of the start path, and letting it into this
        # fingerprint would hand the same refusal off again every time a slot fills or frees
        verdict = repo_requirements.check(links, r.gitlab.base_url, agent_repos=list(r.lane_repos),
                                          approved_repos=approved, access=r.access.current)
        reason = ""
        if verdict.durable:
            key = self._call("_repo_preflight_key", self.repo_preflight_key, verdict)
            if key != seen:
                self._call("_repo_preflight_note", self.repo_preflight_note, tid, verdict)
                mark_store.set(REPO_PREFLIGHT_KEY, key, tid)
            reason = f"repository preflight: {verdict.reason}; required={verdict.project or '-'}"
        else:
            mark_store.clear(REPO_PREFLIGHT_KEY, tid)
        r._repo_hold_checked[tid] = (stamp, time.monotonic(), reason)
        return reason

    def recheck_slots(self) -> None:
        r = self.runner
        if time.monotonic() - r._last_recheck < 600:
            return
        r._last_recheck = time.monotonic()
        open_ids = {a.id for a in r.store.by_state(r.agent.name, store_mod.ACTIVE + ("waiting", "ready"))}
        try:
            r.pool.audit_admin()             # holds and logs free slots whose admin link went bad
        except Exception as e:
            log.warning("%s: worktree admin audit: %s", r.agent.name, e)
        try:
            r.pool.lock_slots()              # a locked admin entry survives a foreign `git worktree prune`
        except Exception as e:
            log.warning("%s: worktree lock pass: %s", r.agent.name, e)
        try:
            for path in r.pool.recover_orphans(open_ids):
                log.info("%s: orphaned worktree %s recovered; the next lease makes a fresh slot",
                         r.agent.name, path)
        except Exception as e:
            log.warning("%s: orphaned worktree pass: %s", r.agent.name, e)
        try:
            for path in r.pool.recheck_held(open_ids):
                log.info("%s: worktree %s is clean again, returned to the pool", r.agent.name, path)
        except Exception as e:
            log.warning("%s: worktree recheck: %s", r.agent.name, e)
        try:
            self._call("free_dead_slots", self.free_dead_slots)
        except Exception as e:
            log.warning("%s: dead worktree pass: %s", r.agent.name, e)
        try:
            self._call("retire_ownership_snapshots", self.retire_ownership_snapshots)
        except Exception as e:
            log.warning("%s: ownership snapshot pass: %s", r.agent.name, e)

    def dead_slot_reason(self, slot: dict) -> str:
        """Why a held slot's work can no longer resume in it; '' when it may still matter or cannot
        be told. A held slot is leased again only by the next start of its own card after a turn-cap
        continuation (``_turn_cap_carry``; leases otherwise take free rows only, and a WAIT restores
        into a fresh lease), so only its attempt's own task decides whether anyone will want it."""
        r = self.runner
        a = r.store.get(slot["attempt"]) if slot["attempt"] else None
        if a is None or a.agent != r.agent.name or a.state not in runner_env.FINISHED_ATTEMPT:
            return ""
        try:
            task = r._task(a.task_id)
            if task is None:
                return "task no longer exists"
            category = r.cats.category(task)
        except MeshError:
            return ""                                   # unreadable now: decide on a later pass
        if category in ("done", "cancelled"):
            return f"task is {category}"
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        if assignee != r.agent_id:
            return "task is no longer assigned to this agent"
        # still the agent's: an open attempt on the task (waiting, ready, running) is the one that
        # resumes it, and nothing here may disturb its context
        if r.store.open_for_task(r.agent.name, a.task_id):
            return ""
        hours = r.cfg.dead_slot_hours
        held_since = selection_mod.parse_time(slot["updated_at"])
        if hours > 0 and held_since and store_mod.now() - held_since >= dt.timedelta(hours=hours):
            newer = [b for b in r.store.on_task(a.task_id)
                     if b.agent == r.agent.name and b.id != a.id and b.created_at > a.created_at]
            if not newer:
                return f"held for over {hours:g}h with no newer attempt on the task"
        return ""

    def free_dead_slots(self) -> list[str]:
        """Free held slots left dirty by finished attempts whose work cannot resume there, after
        saving the work on a never-pushed ref. Each slot is looked at once an hour, a few per pass;
        a slot whose work cannot be saved stays held."""
        r = self.runner
        freed, budget, at = [], runner_env.DEAD_SLOT_PER_TICK, time.monotonic()
        for slot in r.pool.rows():
            if budget <= 0:
                break
            path = slot["path"]
            if slot["state"] != "held" or slot["note"] != workspace_mod.DIRTY_HOLD_NOTE or not slot["attempt"]:
                r._dead_slot_seen.pop(path, None)
                continue
            if at - r._dead_slot_seen.get(path, -runner_env.DEAD_SLOT_RECHECK) < runner_env.DEAD_SLOT_RECHECK:
                continue
            r._dead_slot_seen[path] = at
            budget -= 1
            why = self._call("_dead_slot_reason", self.dead_slot_reason, slot)
            if not why:
                continue
            try:
                ref = r.pool.archive_and_free(path, expect_attempt=slot["attempt"])
            except WorkspaceError as e:
                log.warning("%s: worktree %s (attempt %s, task #%s) stays held: %s; %s", r.agent.name, path,
                            slot["attempt"][:8], (r.store.get(slot["attempt"]).task_id or "")[:8], why, e)
                continue
            freed.append(path)
            log.info("%s: worktree %s returned to the pool (%s): attempt %s, task #%s, uncommitted work saved as %s",
                     r.agent.name, path, why, slot["attempt"][:8],
                     r.store.get(slot["attempt"]).task_id[:8], ref or "(nothing to save)")
        return freed

    def ownership_retire_reason(self, task_id: str, note: dict) -> str:
        """Why the snapshots an unspent ownership-loss note keeps no longer need keeping; '' to keep.
        The note pins them for OWNERSHIP_KEEP_DAYS (``pool_ops._ownership_kept``), but it is written once,
        when the card leaves, and a card that never returns kept 7.9k snapshots (10 GiB, live 28.11).
        Released: snapshots that hold no work at all (``WorkspacePool.checkpoints_hold_work``), and a card
        closed since (done, cancelled, gone; a done decision request may still be reopened and keeps them,
        as at settle). A decision request saved as one keeps even empty snapshots: its reopening continues
        the same session, and its few notes cost little. An unreadable card keeps them for a later pass."""
        r = self.runner
        if not note.get("snapshot_work") and note.get("decision_request") is not True:
            if not r.pool.checkpoints_hold_work(str(note["attempt"])):
                return "snapshots hold no work"
            note["snapshot_work"] = True              # decided once: the stored bytes never change
        try:
            task = r._task(task_id)
        except MeshError:
            return ""
        if task is None:
            return "task no longer exists"
        category = r.cats.category(task)
        request = note.get("decision_request") is True or effects_mod.DECISION_REQUEST_LABEL in (task.get("labels") or [])
        if category == "cancelled" or (category == "done" and not request):
            return f"task is {category}"
        return ""

    def retire_ownership_snapshots(self) -> list[str]:
        """Stop keeping the snapshots of this lane's ownership-loss notes that nothing will adopt
        (``_ownership_retire_reason``). The note itself stays, so a return still prefers its old paths and
        decides on its session as before; it only stops naming snapshots (``checkpointed`` false, the reason
        in ``checkpoint_released``), and the ordinary age rule of the checkpoint pass removes them. Written
        only over the very note read (a newer departure is never overwritten) and without moving its time,
        which also orders slots (``WorkspacePool._returning_sources``). A card with an open attempt is left
        alone: that attempt adopts or has adopted the snapshots."""
        r = self.runner
        from .pool_ops import OWNERSHIP_KEEP_DAYS
        since = store_mod.iso(store_mod.now() - dt.timedelta(days=OWNERSHIP_KEEP_DAYS))
        rows = r.store.db.execute(
            "SELECT task_id, value FROM marks WHERE agent=? AND key=? AND value<>'' AND at>=? ORDER BY at",
            (r.agent.name, self._const("OWNERSHIP_LOSS"), since)).fetchall()
        retired, budget, at = [], runner_env.OWNERSHIP_RETIRE_PER_PASS, time.monotonic()
        for task_id, value in rows:
            if budget <= 0:
                break
            try:
                note = json.loads(value)
            except ValueError:
                continue
            if not isinstance(note, dict) or not note.get("checkpointed") or not note.get("attempt"):
                continue
            if at - r._ownership_seen.get(task_id, -runner_env.OWNERSHIP_RETIRE_RECHECK) < runner_env.OWNERSHIP_RETIRE_RECHECK:
                continue
            r._ownership_seen[task_id] = at
            budget -= 1
            if r.store.open_for_task(r.agent.name, task_id):
                continue
            had_verdict = bool(note.get("snapshot_work"))
            try:
                why = self._call("_ownership_retire_reason", self.ownership_retire_reason, task_id, note)
            except Exception as e:           # noqa: BLE001 - one odd note keeps its snapshots, never the pass
                log.warning("%s: #%s ownership snapshots kept: %s", r.agent.name, task_id[:8], e)
                continue
            if why:
                note["checkpointed"], note["checkpoint_released"] = False, why
            elif note.get("snapshot_work") == had_verdict:
                continue
            changed = r.store.db.execute(
                "UPDATE marks SET value=? WHERE agent=? AND task_id=? AND key=? AND value=?",
                (json.dumps(note), r.agent.name, task_id, self._const("OWNERSHIP_LOSS"), value)).rowcount
            if changed and why:
                retired.append(task_id)
                log.info("%s: #%s ownership snapshots of attempt %s released: %s", r.agent.name,
                         task_id[:8], str(note["attempt"])[:8], why)
        return retired

    def attempt_repos(self, a: Attempt) -> list:
        """Ordinary lane grants plus local bindings owned by this exact attempt."""
        r = self.runner
        local = local_canon.attempt_specs(r, a)
        names = {s.name for s in r.lane_repos}
        if names & {s.name for s in local}:
            raise WorkspaceError("local canonical binding conflicts with lane inventory")
        return [*r.lane_repos, *local]

    def apply_access(self) -> None:
        """Hot-apply the permission: register newly allowed inventory clones in the pool. A revoked
        repository stays registered while this lane holds rows of it, so running leases, release
        and restore keep working; only new starts and turns see the narrower list."""
        r = self.runner
        if hasattr(r, "_repo_hold_checked"):
            r._repo_hold_checked.clear()       # a new revision re-reads every held card at once
        # and lifts the failed-start backoff an access refusal set: the grant is the input that refusal
        # waited for. A deadline replaced since (another failure) is that failure's and stays.
        for held, mine in ((getattr(r, "_task_backoff", None), getattr(r, "_access_backoff", None)),
                           (getattr(r, "_resume_hold", None), getattr(r, "_access_resume_hold", None))):
            if not mine:
                continue
            for key, until in mine.items():
                if held is not None and held.get(key) == until:
                    held.pop(key, None)
                    if held is getattr(r, "_resume_hold", None):
                        getattr(r, "_resume_hold_reason", {}).pop(key, None)
            mine.clear()
        local_canon.register_held(r)
        if not r.access.mesh:
            return
        lane = r.lane_repos
        repo_access.sync_pool_inventory(r.pool, r.cfg.host_repositories, lane)
        r.access.note_legacy_drift(r.agent.repos, lane)
