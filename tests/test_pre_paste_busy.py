"""An idle timeout precedes paste and must not relaunch the same prompt forever."""
import hashlib
import io
import json

from fakes import FakeMesh, task, calls
from mesh_runner import interactive, delivery_recovery
from mesh_runner.tui_driver import Driver, DriverError
from test_codex_startup_wait import FakeClock, ScriptedTmux, WORKING
from test_runner import Bench


class PrePasteBusy(Bench):
    def prepare(self, harness="codex", turn=2):
        self.agent.harness = harness
        self.t = task(1, cat="in_progress")
        self.mesh = FakeMesh([self.t])
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.a = self.r.store.create(self.agent.name, self.t["id"], harness)
        self.directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.prompt = "Pending wake: resume only after the exact failed pipeline."
        self.intent = {"version": 1, "kind": "interactive", "harness": harness, "token": "fixture-busy-token",
                       "sha256": hashlib.sha256(self.prompt.encode()).hexdigest(), "prompt": self.prompt,
                       "turn": turn, "log_path": str(self.root / "turn.jsonl"),
                       "prior": {"turns": turn - 1, "session_id": "old", "log_path": "", "turn_started_at": ""}}
        self.pending = {"ci_delivery": {"key": "fixture-pending-ci", "value": "sha:failed"}}
        self.r.store.update(self.a, state="running", turns=turn, pid=0, log_path=self.intent["log_path"],
                            wait={**self.pending, "interactive_prompt_intent": self.intent})
        interactive.write_delivery(self.directory, self.a.id,
                                   {"token": self.intent["token"], "sha256": self.intent["sha256"], "phase": "received"})
        clock = FakeClock()
        tmux = ScriptedTmux(clock, lambda elapsed: WORKING)
        driver = Driver(harness, self.agent.name, self.directory, tmux, 1, self.root, "old", "resume",
                        self.a.id, [], out=io.StringIO(), clock=clock.time, sleep=clock.sleep,
                        env={"HOME": str(self.root), "_MESH_RUNNER_PROMPT_INTENT": self.intent["token"],
                             "_MESH_RUNNER_PROMPT_SHA256": self.intent["sha256"]},
                        timeouts={"busy_wait": 3, "settle": 0.1, "beat": 3600})
        with self.assertRaisesRegex(DriverError, "the session stayed busy"):
            driver.turn(self.prompt)
        self.assertIsNone(tmux.pasted_at)
        self.assertFalse(tmux.keys("Enter"))
        self.assertLess(clock.now, 1004)
        return driver

    def test_timeout_has_a_typed_durable_non_delivery_proof(self):
        self.prepare()
        journal = interactive.read_delivery(self.directory, self.a.id)
        self.assertEqual((journal["phase"], journal.get("failure_kind")), ("pre-send-failed", "busy"))
        self.assertEqual(delivery_recovery.recover(self.directory, self.a.id, self.intent,
                                                  self.agent.name, None), "busy-unsent")
        self.assertTrue(delivery_recovery.proven_unsent(self.directory, self.a.id, self.intent))

    def assert_hands_up(self, harness):
        self.prepare(harness)
        self.assertFalse(self.r._reconcile_interactive_prompt(self.r.store.get(self.a.id)))
        ended = self.r.store.get(self.a.id)
        self.assertIn(ended.state, ("failed", "completed"))
        self.assertNotIn("interactive_prompt_intent", ended.wait)
        archive = self.r.store.mark(self.agent.name, self.t["id"], "busy_unsent_intent:" + self.a.id)
        self.assertEqual(json.loads(archive[0])["intent"], self.intent)
        self.assertIsNone(self.r.store.mark(self.agent.name, self.t["id"], "fixture-pending-ci"))
        bodies = " ".join(c["body"] for c in self.mesh.comment_log.get(self.t["id"], []))
        self.assertIn("RUNNER GAVE UP", bodies)
        self.assertIn("before paste", bodies)
        self.assertNotIn(self.prompt, bodies)
        # A new Runner process sees the same SQLite state and Mesh history.
        restarted = self.runner(self.mesh)
        for _ in range(4):
            restarted.tick()
        self.assertEqual(calls(self.calls), [])
        kinds = [kind for _, kind, _ in restarted.store.events(self.a.id)]
        self.assertNotIn("prompt_unsent_reconciled", kinds)
        self.assertEqual(kinds.count("prompt_ended_before_paste_busy"), 1)
        self.assertEqual(restarted.store.starts_today(self.agent.name, self.t["id"]), 1)

    def test_codex_recovery_hands_up_once_and_never_replays_pending_prompt(self):
        self.assert_hands_up("codex")

    def test_claude_recovery_hands_up_once_and_never_replays_pending_prompt(self):
        self.assert_hands_up("claude")

    def test_terminal_first_turn_busy_refusal_does_not_consume_start_cap(self):
        self.prepare("claude", turn=1)
        self.assertFalse(self.r._reconcile_interactive_prompt(self.r.store.get(self.a.id)))
        restarted = self.runner(self.mesh)
        self.assertEqual(restarted.store.get(self.a.id).turns, 1)
        self.assertEqual(restarted.store.starts_today(self.agent.name, self.t["id"]), 0)

    def test_a_card_that_left_during_hand_up_is_not_reassigned_or_replayed(self):
        self.prepare()
        self.mesh.tasks[self.t["id"]]["assignee_id"] = "another-owner"
        self.assertFalse(self.r._reconcile_interactive_prompt(self.r.store.get(self.a.id)))
        ended = self.r.store.get(self.a.id)
        self.assertEqual(ended.state, "completed")
        self.assertNotIn("interactive_prompt_intent", ended.wait)
        self.assertEqual(self.mesh.tasks[self.t["id"]]["assignee_id"], "another-owner")
        self.assertIsNone(self.r.store.mark(self.agent.name, self.t["id"], "fixture-pending-ci"))
        self.assertEqual(calls(self.calls), [])

    def test_driver_cannot_overwrite_a_journal_that_already_began_sending(self):
        driver = self.prepare()
        journal = interactive.read_delivery(self.directory, self.a.id)
        interactive.write_delivery(self.directory, self.a.id, {**journal, "phase": "send-intent"})
        with self.assertRaisesRegex(DriverError, "cannot prove this prompt was unsent"):
            driver.turn(self.prompt)
        self.assertEqual(interactive.read_delivery(self.directory, self.a.id)["phase"], "send-intent")
        self.assertIsNone(driver.tmux.pasted_at)

    def test_mismatched_or_post_send_journal_cannot_claim_busy_unsent(self):
        self.prepare()
        journal = interactive.read_delivery(self.directory, self.a.id)
        journal.update(cwd=str(self.root), native_base=0, session_id="old",
                       native_prefix=hashlib.sha256(json.dumps([], sort_keys=True).encode()).hexdigest())
        for changed in ({"token": "other"}, {"sha256": "other"}, {"phase": "send-intent"},
                        {"harness": "other"}, {"failure_kind": "unrecognized"}):
            with self.subTest(changed=changed):
                interactive.write_delivery(self.directory, self.a.id, {**journal, **changed})
                self.assertNotEqual(delivery_recovery.recover(self.directory, self.a.id, self.intent,
                                                             self.agent.name, None), "busy-unsent")
                self.assertFalse(delivery_recovery.proven_unsent(self.directory, self.a.id, self.intent))
