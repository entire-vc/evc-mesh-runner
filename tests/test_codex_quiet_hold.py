"""A dead interactive Codex driver does not prove that the prompt was never sent."""

import hashlib
import json
import os
import subprocess
from dataclasses import replace
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

from fakes import FakeMesh, task
from mesh_runner import delivery_requests, interactive, op_resolve
from mesh_runner.runner import AgentRunner
from test_runner import Bench


class CodexQuietHold(Bench):
    def setUp(self):
        super().setUp()
        self.card = task(1, cat="in_progress")
        self.other = task(2, cat="in_progress")
        self.mesh = FakeMesh([self.card, self.other])
        self.r = self.runner(self.mesh)
        a = self.r.store.create(self.agent.name, self.card["id"], "codex")
        log = self.root / "exact-codex-turn.jsonl"
        log.write_text("")
        self.intent = {
            "version": 1, "kind": "interactive", "harness": "codex", "turn": 1,
            "prompt": "Mesh test prompt", "token": uuid4().hex, "sha256": "1" * 64,
            "source_read_at": "", "log_path": str(log), "session_id": "", "resume": False,
        }
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        interactive.write_delivery(directory, a.id, {
            "version": 1, "harness": "codex", "phase": "send-intent", "cwd": str(self.root),
            "token": self.intent["token"], "sha256": self.intent["sha256"], "session_id": "",
            "native_base": 0, "native_prefix": hashlib.sha256(b"[]").hexdigest(),
        })
        self.r.store.update(a, expect="starting", state="running", log_path=str(log),
                            turns=1, wait={"interactive_prompt_intent": self.intent})
        self.a = self.r.store.get(a.id)

    def settle_and_age(self):
        self.r.settle_finished()
        current = self.r.store.get(self.a.id)
        self.assertEqual(current.state, "unknown")
        self.assertEqual(current.wait["interactive_prompt_intent"]["resolution"], "session-unbound")
        evidence = delivery_requests.evidence(self.cfg.state_dir, current)
        self.r.store.mark(self.agent.name, self.card["id"], "unknown_quiet:" + self.a.id,
                          json.dumps({"evidence": evidence, "since": 1}))

    def test_quiet_does_not_authorize_another_start(self):
        self.settle_and_age()
        self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "unknown")
        self.assertEqual(a.wait["interactive_prompt_intent"]["token"], self.intent["token"])
        self.assertNotIn("quiet_resolution", [kind for _, kind, _ in self.r.store.events(a.id)])
        self.assertTrue(any("operator resolution" in c["body"] and "starts again" not in c["body"]
                            for c in self.mesh.comment_log[self.card["id"]]))

    def test_scope_is_one_card_and_survives_reload(self):
        self.settle_and_age()
        duplicate = self.runner(self.mesh)
        duplicate.agent = replace(duplicate.agent, name="second-lane")
        self.assertIn("Codex delivery pending", duplicate._gate("reserve", self.card["id"], "work")[0])
        self.assertIn("Codex delivery pending", duplicate._gate("admit", self.card["id"], "work")[0])
        self.assertEqual(duplicate._gate("reserve", self.other["id"], "work")[0], "")

    def test_explicit_operator_resolution_is_still_available(self):
        self.settle_and_age()
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.parent.mkdir()
        decision.write_text("operator: native evidence reconciled")
        self.r.settle_finished()
        self.assertFalse(decision.exists())
        finished = self.r.store.get(self.a.id)
        self.assertEqual(finished.state, "completed")
        self.assertEqual(self.r._gate("reserve", self.card["id"], "work")[0], "")
        archive = self.r.store.mark(self.agent.name, self.card["id"], "operator_resolved_intent:" + self.a.id)
        self.assertEqual(json.loads(archive[0])["intent"]["token"], self.intent["token"])

    def test_interrupted_operator_cleanup_still_holds_then_recovers(self):
        self.settle_and_age()
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.parent.mkdir()
        decision.write_text("operator: native evidence reconciled")
        # mock: external tmux boundary fails during the real window cleanup.
        with mock.patch.object(self.r._tmux, "kill_window", side_effect=OSError("cleanup interrupted")):
            self.r.settle_finished()
        interrupted = self.r.store.get(self.a.id)
        self.assertEqual(interrupted.state, "unknown")
        self.assertIn("Codex delivery pending", self.r._gate("reserve", self.card["id"], "work")[0])
        self.assertTrue(decision.exists())
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "completed")
        self.assertFalse(decision.exists())
        archive = self.r.store.mark(self.agent.name, self.card["id"], "operator_resolved_intent:" + self.a.id)
        self.assertEqual(json.loads(archive[0])["intent"]["token"], self.intent["token"])

    def test_delivery_fence_survives_checkout_loss_and_terminal_state(self):
        self.settle_and_age()
        lost = self.r.store.get(self.a.id)
        self.r._finish(lost, "failed", "checkout lost", lock_lost=True)
        duplicate = self.runner(self.mesh)
        duplicate.agent = replace(duplicate.agent, name="second-lane")
        self.assertIn("Codex delivery pending", duplicate._gate("reserve", self.card["id"], "work")[0])
        self.assertEqual(duplicate._gate("reserve", self.other["id"], "work")[0], "")
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.parent.mkdir()
        decision.write_text("operator: native evidence reconciled after checkout loss")
        self.r._terminal_intent_next = 0
        self.r.settle_finished()
        self.assertTrue(decision.exists(), "unbound terminal writer is not verified stopped")
        self.assertIn("Codex delivery pending", duplicate._gate("reserve", self.card["id"], "work")[0])
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        journal = interactive.read_delivery(directory, self.a.id)
        journal["session_id"] = str(uuid4())
        interactive.write_delivery(directory, self.a.id, journal)
        occupied = [(interactive.session_name(self.agent.name), self.a.id)]
        for windows in (None, occupied):
            self.r._terminal_intent_next = 0
            # mock: external tmux inventory can be unreadable or still occupied.
            with mock.patch.object(self.r._tmux, "windows_strict", return_value=windows):
                self.r.settle_finished()
            self.assertTrue(decision.exists())
        self.r._terminal_intent_next = 0
        run = subprocess.run

        def process_inventory(args, **kwargs):
            if args == ["/bin/ps", "-ax", "-o", "pid=,uid="]:
                return subprocess.CompletedProcess(args, 0, stdout=f"{os.getpid()} {os.geteuid()}\n", stderr="")
            return run(args, **kwargs)

        # mock: external tmux and process inventory; inspect the real current process argv.
        with mock.patch.object(self.r._tmux, "windows_strict", return_value=[]), \
             mock.patch("mesh_runner.delivery_recovery.subprocess.run", side_effect=process_inventory):
            self.r.settle_finished()
        self.assertFalse(decision.exists())
        self.assertEqual(self.r.store.get(self.a.id).state, "failed")
        self.assertEqual(duplicate._gate("reserve", self.card["id"], "work")[0], "")

    def test_minimal_terminal_host_requires_operator_and_stopped_writer(self):
        self.settle_and_age()
        self.r._finish(self.r.store.get(self.a.id), "failed", "checkout lost", lock_lost=True)
        host = SimpleNamespace(
            cfg=self.r.cfg, agent=self.r.agent, store=self.r.store, emit=self.r.emit,
            _tmux=self.r._tmux, _turn_gone=self.r._turn_gone,
            _retire_proven_unsent_intent=self.r._retire_proven_unsent_intent,
            _retire_proven_delivered_intent=self.r._retire_proven_delivered_intent,
        )

        def retire():
            return AgentRunner._retire_terminal_intent(host, self.r.store.get(self.a.id))

        self.assertFalse(retire())
        self.assertIn("Codex delivery pending", self.r._gate("reserve", self.card["id"], "work")[0])
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.parent.mkdir()
        decision.write_text("operator: native evidence reconciled")
        self.assertFalse(retire(), "an operator token alone does not exclude the native writer")
        self.assertTrue(decision.exists())
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        journal = interactive.read_delivery(directory, self.a.id)
        journal["session_id"] = str(uuid4())
        interactive.write_delivery(directory, self.a.id, journal)
        run = subprocess.run

        def process_inventory(args, **kwargs):
            if args == ["/bin/ps", "-ax", "-o", "pid=,uid="]:
                return subprocess.CompletedProcess(args, 0, stdout=f"{os.getpid()} {os.geteuid()}\n", stderr="")
            return run(args, **kwargs)

        # mock: external tmux and process inventory; inspect the real current process argv.
        with mock.patch.object(self.r._tmux, "windows_strict", return_value=[]), \
             mock.patch("mesh_runner.delivery_recovery.subprocess.run", side_effect=process_inventory):
            self.assertTrue(retire())
        finished = self.r.store.get(self.a.id)
        self.assertEqual(finished.state, "failed")
        self.assertNotIn("interactive_prompt_intent", finished.wait)
        self.assertFalse(decision.exists())
        self.assertEqual(self.r._gate("reserve", self.card["id"], "work")[0], "")
        archive = self.r.store.mark(self.agent.name, self.card["id"], "operator_resolved_intent:" + self.a.id)
        self.assertEqual(json.loads(archive[0])["intent"]["token"], self.intent["token"])
