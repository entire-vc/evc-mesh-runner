"""A persisted blocking owner wait gets one real resume per pending decision."""
import copy
import json

from fakes import FakeMesh, FakeProfileAdapter, calls, next_turn, task, write_replies
from mesh_runner import gate_owner
from mesh_runner.store import iso
from mesh_runner.workspace_scope import RECEIPT_KEY
from test_gate_owner_admission import info
from test_runner import Bench


class PersistedOwnerWait(Bench):
    def reopen(self, r):
        mesh = r.mesh
        self._runners.remove(r)
        r.store.db.close()
        r = self.runner(mesh)
        r.refresh_me()
        return r

    def prepared(self, gate_info=None, mode="work"):
        self.agent.harness = "codex"
        self.agent.policy.human_gate = True
        self.agent.inline_env["HOME"] = str(self.root)
        # External provider CLI: real child process emitting native Codex events.
        self.adapter = FakeProfileAdapter(self.adapter.script, "fixture", native="codex")
        t = task(1, cat="review" if mode == "review" else "in_progress", human_gate=True,
                 human_gate_info=info() if gate_info is None else gate_info)
        r = self.runner(FakeMesh([t], max_concurrent=1))
        r.refresh_me()
        a = r.store.create(self.agent.name, t["id"], "codex", mode=mode)
        paths = [str(r.pool.lease(a.id, "app"))]
        wait = {"kind": "blocking", "handle": "person", "since": iso(), "started": iso(), "fx": True,
                "human_gate_ref": "comment:c0000003-0000-4000-8000-000000000003"}
        r.store.update(a, state="waiting", turns=7, session_id="existing-owner-session",
                       workspaces=paths, wait=wait)
        r.store.mark(self.agent.name, t["id"], RECEIPT_KEY,
                     json.dumps({"attempt": a.id, "scope": "workspace"}))
        # The external CLI fixture inherits Claude's transcript lookup.
        transcript = self.root / ".claude" / "projects" / "fixture" / (a.session_id + ".jsonl")
        transcript.parent.mkdir(parents=True)
        transcript.write_text("{}\n")
        write_replies(self.replies, {t["id"][:8] + ":resume": next_turn("owner decision inspected")})
        return self.reopen(r), t, a.id, copy.deepcopy(wait)

    def test_persisted_seven_turn_owner_wait_resumes_once_and_keeps_session(self):
        r, t, aid, wait = self.prepared()
        before = copy.deepcopy(r.mesh.tasks[t["id"]])
        r.tick()
        a = r.store.get(aid)
        self.assertEqual(a.state, "running", r.store.events(aid))
        self.assertEqual((a.id, a.session_id, a.turns), (aid, "existing-owner-session", 8), r.store.events(aid))
        claim = r.store.mark(self.agent.name, t["id"], gate_owner.MARK)[0]
        self.assertEqual(claim, info()["decision_comment_id"] + "|" + aid + "|7")
        self.finish_turn(r)
        self.assertEqual([(c["resume"], c["sid"]) for c in calls(self.calls)],
                         [(True, "existing-owner-session")])
        r = self.reopen(r)
        r.tick()
        r.tick()
        self.assertEqual(len(calls(self.calls)), 1, "same pending ID must not dispatch twice")
        self.assertEqual(r.store.get(aid).turns, 8)
        self.assertEqual(r.store.mark(self.agent.name, t["id"], gate_owner.MARK)[0], claim)
        self.assertEqual(r.mesh.tasks[t["id"]]["assignee_id"], before["assignee_id"])
        self.assertTrue(r.mesh.tasks[t["id"]]["human_gate"])
        self.assertEqual(r.mesh.tasks[t["id"]]["human_gate_info"], before["human_gate_info"])
        self.assertEqual(r.store.get(aid).wait["human_gate_ref"], wait["human_gate_ref"])
        self.assertEqual(r.store.get(aid).wait["handle"], wait["handle"])
        self.assertEqual(len(r.store.by_state(self.agent.name, ("ready", "waiting", "running"))), 1)

    def assert_held(self, gate_info=None, mode="work"):
        r, t, aid, wait = self.prepared(gate_info, mode)
        # Agent comments remain a negative control under the live human gate.
        r.mesh.add_comment(t["id"], "@builder technical acceptance complete", author="another-agent")
        r.tick()
        r.tick()
        a = r.store.get(aid)
        self.assertEqual((a.state, a.turns, a.session_id), ("waiting", 7, "existing-owner-session"))
        self.assertEqual(a.wait, wait)
        self.assertEqual(calls(self.calls), [])
        self.assertIsNone(r.store.mark(self.agent.name, t["id"], gate_owner.MARK))

    def test_foreign_gate_owner_does_not_resume(self):
        self.assert_held(info(owner="another-agent"))

    def test_no_pending_decision_does_not_resume(self):
        self.assert_held(info(pending=False))

    def test_review_attempt_does_not_take_owner_work_turn(self):
        self.assert_held(mode="review")
