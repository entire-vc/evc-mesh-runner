"""Blocking human-gate waits ignore agent/bot comments; held ready attempts publish stopped."""
import datetime as dt
import json
import sys
import unittest
from unittest.mock import patch

from mesh_runner.effects import Effects, runtime_state, skip_state
from mesh_runner.outcome import Outcome
from mesh_runner.store import Attempt
from mesh_runner.wake import check as wake_check
from mesh_runner.workspace_scope import RECEIPT_KEY
from fakes import AGENT_ID, FakeMesh, FakeProfileAdapter, calls, next_turn, task, wait_time, write_replies
from test_runner import Bench

SINCE = "2026-10-18T00:00:00+00:00"
NOW = dt.datetime(2026, 10, 18, 0, 5, tzinfo=dt.timezone.utc)
RETURN_AUTHOR = "c0000001-0000-4000-8000-000000000001"
RETURN_PREFIX = "↩ Access question returned (fixture):"


def blocking_wait(**extra):
    return {"kind": "blocking", "handle": "operator", "since": SINCE, "started": SINCE,
            "target": "", "until": "", **extra}


def comment(author="other-agent", body="note", kind="agent", minute=1, **extra):
    c = {"id": f"c{minute}", "author_id": author, "author_name": author, "body": body,
         "created_at": f"2026-10-18T00:0{minute}:00+00:00", **extra}
    if kind is not None:
        c["author_type"] = kind
    return c


class BlockingHumanGateWake(unittest.TestCase):
    def test_agent_and_bot_comments_do_not_wake_blocking_wait_under_human_gate(self):
        gated = {"human_gate": True}
        cases = [
            comment("notifier", "🔔 Immediate alert sent to operator in Telegram", kind="agent"),
            comment("other-agent", "@builder please check this card", kind="agent"),
            comment("other-agent", "Answer: proceed now", kind="agent"),
            comment("coordinator", "FYI status update", kind="agent"),
            comment("alert-bot", "automated reminder", kind="bot"),
            comment("unknown-actor", "untyped automated note", kind=None),
        ]
        for mode in ("all", "addressed"):
            for c in cases:
                with self.subTest((mode, c["author_name"], c.get("author_type"), c["body"][:20])):
                    w = blocking_wait()
                    out = wake_check(None, None, None, gated, w, "me", [c], NOW,
                                     comment_wake=mode, agent_name="builder",
                                     comment_wake_always_from=("coordinator",))
                    self.assertEqual(out, "")
                    self.assertFalse(w.get("met"))

    def test_human_comment_still_wakes_blocking_wait_under_human_gate(self):
        gated = {"human_gate": True}
        w = blocking_wait()
        out = wake_check(None, None, None, gated, w, "me",
                         [comment("operator", "approved, go ahead", kind="user")], NOW,
                         comment_wake="addressed", agent_name="builder")
        self.assertIn("operator commented: approved, go ahead", out)
        self.assertTrue(w.get("met"))

    def test_agent_alert_after_human_comment_does_not_mask_human_answer(self):
        gated = {"human_gate": True}
        w = blocking_wait()
        comments = [
            comment("operator", "yes, ship it", kind="user", minute=1),
            comment("notifier", "🔔 Immediate alert sent", kind="agent", minute=2),
        ]
        out = wake_check(None, None, None, gated, w, "me", comments, NOW,
                         comment_wake="all", agent_name="builder")
        self.assertIn("operator commented: yes, ship it", out)
        self.assertTrue(w.get("met"))

    def test_lifted_human_gate_ends_blocking_wait(self):
        w = blocking_wait()
        out = wake_check(None, None, None, {"human_gate": False}, w, "me", [], NOW)
        self.assertEqual(out, "the human gate was lifted")
        self.assertTrue(w.get("met"))


class ReturnedGateLifecycle(Bench):
    def reopen(self, runner):
        self._runners.remove(runner)
        runner.store.db.close()
        resumed = self.runner(runner.mesh)
        resumed.refresh_me()
        return resumed

    def prepared(self, case="returned"):
        self.agent.harness = "codex"
        self.agent.policy.human_gate = False
        self.agent.inline_env["HOME"] = str(self.root)
        self.adapter = FakeProfileAdapter(self.adapter.script, "fixture", native="codex")
        self.cfg.human_gate_return_author_id = RETURN_AUTHOR
        self.cfg.human_gate_return_prefix = RETURN_PREFIX
        # mock: external boundary — record the gate phases without resolving production tasks.
        start_gate = self.root / "start-gate.py"
        self.gate_log = self.root / "gate.log"
        start_gate.write_text(
            "import os\n"
            f"with open({str(self.gate_log)!r}, 'a') as log:\n"
            "    print(os.environ['MESH_RUNNER_PHASE'], file=log)\n"
        )
        self.agent.start_gate_command = [sys.executable, str(start_gate)]
        t = task(1, cat="in_progress", human_gate=True)
        mesh = FakeMesh([t], max_concurrent=1)
        marker = mesh.add_comment(t["id"], "Blocking question to the operator", at=dt.datetime.fromisoformat(SINCE))
        marker["author_type"] = "agent"
        if case != "ordinary-question":
            author = RETURN_AUTHOR if case != "untrusted-return" else "peer"
            body = RETURN_PREFIX + " follow the access card" if case != "ordinary-comment" else "Answer: proceed"
            ret = mesh.add_comment(t["id"], body, author=author, at=NOW)
            ret["author_type"] = "agent"
        if case == "old-marker":
            marker = mesh.add_comment(t["id"], "A new blocking question", at=NOW + dt.timedelta(seconds=1))
            marker["author_type"] = "agent"
        if case == "owner-replied":
            mesh.add_comment(t["id"], "I saw the return", at=NOW + dt.timedelta(seconds=1))["author_type"] = "agent"
        mesh.add_comment(t["id"], "Access team follow-up", author="access-team",
                         at=NOW + dt.timedelta(seconds=2))["author_type"] = "agent"
        gate = {"owner_agent_id": "peer" if case == "different-owner" else AGENT_ID,
                "clear_path": "withdraw_marker", "decision_pending": False, "marker_comment_id": marker["id"]}
        mesh.tasks[t["id"]]["human_gate_info"] = gate
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create(self.agent.name, t["id"], "codex")
        paths = [str(r.pool.lease(a.id, "app"))]
        r.store.update(a, state="waiting", turns=1, session_id="saved-session", workspaces=paths,
                       wait=blocking_wait(fx=True, human_gate_ref="comment:" + marker["id"],
                                          mesh_wait_id="wait-for-operator"))
        r.store.mark(self.agent.name, t["id"], RECEIPT_KEY, json.dumps({"attempt": a.id, "scope": "workspace"}))
        transcript = self.root / ".claude" / "projects" / "fixture" / "saved-session.jsonl"
        transcript.parent.mkdir(parents=True, exist_ok=True)
        transcript.write_text("{}\n")
        write_replies(self.replies, {t["id"][:8] + ":resume": next_turn("read the returned question")})
        return r, t["id"], a.id, gate

    def test_return_after_wait_resumes_saved_session_once_even_across_restart(self):
        r, tid, aid, gate = self.prepared()
        r = self.reopen(r)
        r.check_wakes()
        a = r.store.get(aid)
        self.assertEqual(a.state, "ready")
        self.assertFalse(a.wait.get("met"))
        self.assertIn("returned", a.wake_text)
        self.assertEqual([(t, w, result) for t, w, result, _ in r.mesh.resolved],
                         [(tid, "wait-for-operator", "cancelled")])
        r = self.reopen(r)
        r.tick()
        self.assertEqual(r.store.get(aid).state, "running", r.store.events(aid))
        self.finish_turn(r)
        r = self.reopen(r)
        r.tick()
        r.tick()
        self.assertEqual([(c["resume"], c["sid"]) for c in calls(self.calls)], [(True, "saved-session")])
        self.assertEqual(r.store.get(aid).turns, 2)
        self.assertIs(r.mesh.tasks[tid]["human_gate"], True)
        self.assertEqual(r.mesh.tasks[tid]["human_gate_info"], gate)
        self.assertEqual(r.mesh.tasks[tid]["assignee_id"], AGENT_ID)

    def test_human_answer_after_the_return_turn_reaches_external_gate(self):
        r, tid, aid, gate = self.prepared()
        r.check_wakes()
        r.tick()
        a = self.finish_turn(r)
        r.life.to_waiting(a, wait=blocking_wait(since=(NOW + dt.timedelta(seconds=3)).isoformat(),
                                               human_gate_ref="comment:" + gate["marker_comment_id"],
                                               mesh_wait_id="later-operator-wait"))
        r.mesh.add_comment(tid, "Operator answer", author="operator",
                           at=NOW + dt.timedelta(seconds=4))["author_type"] = "user"
        self.gate_log.write_text("")
        r = self.reopen(r)
        r.check_wakes()
        a = r.store.get(aid)
        self.assertEqual(a.state, "ready")
        self.assertIn("operator commented: Operator answer", a.wake_text)
        self.assertEqual([(t, w, result) for t, w, result, _ in r.mesh.resolved],
                         [(tid, "wait-for-operator", "cancelled"), (tid, "later-operator-wait", "met")])
        r.tick()
        self.assertEqual(r.store.get(aid).state, "running", r.store.events(aid))
        self.finish_turn(r)
        phases = self.gate_log.read_text().splitlines()
        self.assertEqual(phases[0], "reserve")
        self.assertIn("admit", phases)
        self.assertEqual([(c["resume"], c["sid"]) for c in calls(self.calls)], [(True, "saved-session")] * 2)
        self.assertIs(r.mesh.tasks[tid]["human_gate"], True)

    def test_pending_decision_without_marker_reaches_external_gate_after_return(self):
        r, tid, aid, _ = self.prepared()
        r.check_wakes()
        r.tick()
        self.finish_turn(r)
        r.mesh.tasks[tid]["human_gate_info"] = {"decision_pending": True}
        self.gate_log.write_text("")
        r = self.reopen(r)
        r.tick()
        self.assertEqual(r.store.get(aid).state, "running", r.store.events(aid))
        self.finish_turn(r)
        phases = self.gate_log.read_text().splitlines()
        self.assertEqual(phases[0], "reserve")
        self.assertIn("admit", phases)

    def test_only_trusted_return_of_current_unanswered_marker_wakes(self):
        for case in ("ordinary-comment", "old-marker", "different-owner", "ordinary-question",
                     "untrusted-return", "owner-replied"):
            with self.subTest(case=case):
                r, _, aid, _ = self.prepared(case)
                r.check_wakes()
                self.assertEqual(r.store.get(aid).state, "waiting")
                self.assertEqual(r.store.get(aid).turns, 1)
                self.assertFalse(getattr(r.mesh, "resolved", []))
                r.life.to_completed(r.store.get(aid))
                r.pool.release(aid)

    def test_return_cannot_resume_after_gate_marker_changes_between_wake_and_admission(self):
        r, tid, aid, _ = self.prepared()
        r.check_wakes()
        self.assertEqual(r.store.get(aid).state, "ready")
        r.mesh.tasks[tid]["human_gate_info"]["marker_comment_id"] = "new-marker"
        r = self.reopen(r)
        r.tick()
        self.assertEqual(r.store.get(aid).turns, 1)
        self.assertEqual(calls(self.calls), [])


class RuntimeStateResumeHold(unittest.TestCase):
    def test_runtime_state_for_held_ready_attempt_reports_stopped(self):
        a = Attempt(id="att-1", agent="builder", task_id="t-1", harness="claude", state="ready")
        self.assertEqual(runtime_state(a, "builder"), {"kind": "queued", "lane": "builder"})
        for reason in ("waits for a human decision", "waiting for a human decision",
                       "gate: waits for a human decision"):
            with self.subTest(reason=reason):
                self.assertEqual(
                    runtime_state(a, "builder", hold_reason=reason),
                    {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
                )
        self.assertEqual(
            skip_state("gate: waits for a human decision", "builder"),
            {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
        )
        self.assertEqual(
            runtime_state(a, "builder", hold_reason="runtime capacity unavailable"),
            {"kind": "stopped", "reason": "runtime capacity unavailable"},
        )
        self.assertEqual(
            runtime_state(a, "builder", hold_reason="paused"),
            {"kind": "stopped", "reason_code": "pause", "reason": "operator pause"},
        )

    def test_effects_publish_uses_resume_holds(self):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        fx = Effects(mesh, None, "builder")
        a = Attempt(id="att-1", agent="builder", task_id=t["id"], harness="claude", state="ready")
        fx.publish([a], holds={a.id: "waits for a human decision"})
        self.assertEqual(
            mesh.runtime[t["id"]],
            {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
        )


class RunnerBlockingAndResumeHold(Bench):
    def test_agent_comment_on_gated_blocking_wait_keeps_waiting_without_cancelling_mesh_wait(self):
        t = task(1, human_gate=True)
        mesh = FakeMesh([t], max_concurrent=1)
        r = self.runner(mesh)
        r.refresh_me()
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).isoformat()
        wait = {"kind": "blocking", "handle": "operator", "since": since, "started": since,
                "mesh_wait_id": "wait-human-1"}
        a = r.store.create("builder", t["id"], "claude", title=t["title"])
        r.store.update(a, state="waiting", wait=wait)
        c1 = mesh.add_comment(t["id"], "🔔 Immediate alert sent to operator in Telegram", author="agent-notifier",
                              at=dt.datetime.now(dt.timezone.utc))
        c1["author_type"] = "agent"
        c2 = mesh.add_comment(t["id"], "@builder status?", author="agent-peer",
                              at=dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1))
        c2["author_type"] = "agent"

        resolved = []
        mesh.resolve_wait = lambda *args, **kw: resolved.append((args, kw))

        r.check_wakes()
        after = r.store.get(a.id)
        self.assertEqual(after.state, "waiting")
        self.assertEqual(resolved, [])

        # Human answer wakes the blocking wait
        c3 = mesh.add_comment(t["id"], "approved", author="operator",
                              at=dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=2))
        c3["author_type"] = "user"
        r._last_wake_check.clear()
        r.check_wakes()
        self.assertEqual(r.store.get(a.id).state, "ready")

    def test_review_event_ignores_agent_and_bot_comments_under_human_gate(self):
        t = task(1, human_gate=True)
        mesh = FakeMesh([t], max_concurrent=1)
        r = self.runner(mesh)
        r.refresh_me()
        since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)
        declared = Outcome("blocking", handle="operator", note="approve?")
        agent_comments = [
            {"id": "c1", "author_id": "agent-notifier", "author_name": "notifier", "author_type": "agent",
             "body": "🔔 Immediate alert sent", "created_at": (since + dt.timedelta(minutes=1)).isoformat()},
            {"id": "c2", "author_id": "agent-peer", "author_name": "peer", "author_type": "agent",
             "body": "@builder ping", "created_at": (since + dt.timedelta(minutes=2)).isoformat()},
            {"id": "c3", "author_id": "bot-1", "author_name": "alert-bot", "author_type": "bot",
             "body": "reminder", "created_at": (since + dt.timedelta(minutes=3)).isoformat()},
            {"id": "c3b", "author_id": "unknown-1", "author_name": "unknown",
             "body": "untyped note", "created_at": (since + dt.timedelta(minutes=3, seconds=30)).isoformat()},
        ]
        self.assertEqual(r._review_event(t, since, declared, agent_comments), "")

        human_comment = {"id": "c4", "author_id": "user-1", "author_name": "operator", "author_type": "user",
                         "body": "approved", "created_at": (since + dt.timedelta(minutes=4)).isoformat()}
        self.assertIn("operator commented: approved",
                      r._review_event(t, since, declared, agent_comments + [human_comment]))
        # Agent comment after the human comment does not hide the human comment
        trailing_agent = {"id": "c5", "author_id": "agent-notifier", "author_name": "notifier", "author_type": "agent",
                          "body": "noted", "created_at": (since + dt.timedelta(minutes=5)).isoformat()}
        self.assertIn("operator commented: approved",
                      r._review_event(t, since, declared, agent_comments + [human_comment, trailing_agent]))

        # Lifting the gate after gate_seen wakes even without a human comment
        t_lifted = dict(t, human_gate=False)
        self.assertEqual(r._review_event(t_lifted, since, declared, []),
                         "the human gate on your question was lifted")

    def test_tick_publishes_stopped_human_gate_for_ready_attempt_held_by_start_gate(self):
        t = task(1, human_gate=True)
        mesh = FakeMesh([t], max_concurrent=1)
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create("builder", t["id"], "claude", title=t["title"])
        r.store.update(a, state="ready")
        with patch.object(r, "_gate", return_value=("waits for a human decision", {})):
            r.tick()
            self.assertEqual(r.store.get(a.id).state, "ready")
            self.assertEqual(
                mesh.runtime[t["id"]],
                {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
            )
            # Second tick while _resume_hold suppresses _resume_one still keeps stopped/human_gate
            r.tick()
            self.assertEqual(
                mesh.runtime[t["id"]],
                {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
            )

    def test_tick_publishes_stopped_human_gate_for_ready_attempt_held_by_policy_and_recovers(self):
        t = task(1, human_gate=True)
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: wait_time(why="external event")})
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create("builder", t["id"], "claude", title=t["title"])
        r.store.update(a, state="ready")
        r.store.mark("builder", t["id"], RECEIPT_KEY, json.dumps({"attempt": a.id, "scope": "workspace"}))
        r.tick()
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertEqual(
            mesh.runtime[t["id"]],
            {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human decision"},
        )
        # Lifting human_gate and clearing backoff resumes normally and clears stopped state
        mesh.tasks[t["id"]]["human_gate"] = False
        r._resume_hold.clear()
        r.tick()
        self.assertIn(r.store.get(a.id).state, ("running", "waiting"))
        self.assertNotEqual(mesh.runtime[t["id"]].get("reason_code"), "human_gate")
        self.settle_all(r)

    def test_tick_publishes_stopped_for_non_human_resume_hold(self):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create("builder", t["id"], "claude", title=t["title"])
        r.store.update(a, state="ready")
        with patch.object(r, "_gate", return_value=("runtime capacity unavailable", {})):
            r.tick()
            self.assertEqual(r.store.get(a.id).state, "ready")
            self.assertEqual(
                mesh.runtime[t["id"]],
                {"kind": "stopped", "reason": "runtime capacity unavailable"},
            )
            # Once the hold deadline expires with no active hold, stale reason is cleared
            r._resume_hold[a.id] = 0
            self.assertEqual(r._resume_holds([r.store.get(a.id)]), {})
            self.assertNotIn(a.id, r._resume_hold_reason)


if __name__ == "__main__":
    unittest.main()
