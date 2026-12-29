"""Drive Driver.turn with synthetic terminal and Codex session boundaries."""
from datetime import timedelta
from io import StringIO
from pathlib import Path
import os
from subprocess import CompletedProcess
import time
import tempfile
import unittest
from uuid import UUID

from mesh_runner.delivery_recovery import recover
from mesh_runner.interactive import read_delivery, write_delivery
from mesh_runner.tui_driver import DriverError, ROLLOUT_HEAD
from codex_rollout_fixture import Fixture, NATIVE_TURN, PROMPT, append_jsonl

THREAD = str(UUID(int=1))


class Terminal:
    # mock: external terminal boundary; the real driver reads native JSONL and its journal.
    def __init__(self, case):
        self.case = case
        self.enters = 0
        self.busy_captures = 0

    def run(self, *args):
        if args[0] == "load-buffer":
            self.buffer = Path(args[-1]).read_bytes()
        if (args[0] == "paste-buffer" and self.buffer.endswith(b"\x1b[201~\r")
                or args[0] == "send-keys" and args[-1] == "Enter"):
            self.enters += 1
            if self.enters == 1:
                self.case.on_send()
        if (args[0] == "capture-pane" and self.case.case in ("busy-first", "busy-only")
                and self.enters == 1 and not self.busy_captures):
            self.busy_captures += 1
            return CompletedProcess(args, 0, stdout="Working (1s) · esc to interrupt\n", stderr="")
        if args[0] == "capture-pane" and self.enters == 1 and self.case.case in ("queued", "queued-unknown"):
            if self.case.now - self.case.sent_at < self.case.queue_duration:
                return CompletedProcess(args, 0, stdout="  ⇧← edit last queued message\n"
                                                       "› Ask Codex to do anything\n", stderr="")
            return CompletedProcess(args, 0, stdout="› " + PROMPT[-32:] + "\n", stderr="")
        return CompletedProcess(args, 0, stdout="› [Pasted Content]\n", stderr="")


class Caller(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.fixture = Fixture(Path(directory.name).resolve())
        self.driver = self.fixture.driver
        self.driver.tmux = self.terminal = Terminal(self)
        self.driver.out = StringIO()
        self.driver.marks = {}
        self.driver.prompt_intent = "synthetic-intent"
        self.driver.prompt_sha256 = "synthetic-digest"
        write_delivery(self.driver.dir, self.driver.key, {
            "token": self.driver.prompt_intent, "sha256": self.driver.prompt_sha256, "phase": "received"
        })
        self.driver.t.update(poll=0.1, accept=0.3, settle=0.1, first_settle=0.1, beat=0.05, scan=10,
                             startup_wait=1.5)
        self.now = self.fixture.now.timestamp()
        self.driver.progress["started"] = self.fixture.now.timestamp() - 0.1
        self.driver.clock = lambda: self.now
        self.driver.sleep = self.sleep
        self.case = ""
        self.sent_at = None
        self.queue_duration = float("inf")
        self.native_delay = 1.05
        self.path = None
        self.hold_polls = 0

    def event(self, type_, payload, when=None):
        timestamp = self.fixture.now + timedelta(seconds=self.now - self.fixture.now.timestamp())
        return {"timestamp": (when or timestamp).isoformat(), "type": type_, "payload": payload}

    def root(self, number=1, child=False, old=False):
        thread = str(UUID(int=number))
        file = self.fixture.session_dir / f"rollout-example-{thread}.jsonl"
        append_jsonl(file, [self.event("session_meta", {
            "id": thread, "cwd": str(self.fixture.cwd), "source": "subagent" if child else "cli",
        }, self.fixture.now - timedelta(days=1) if old else None)])
        return file

    def native_turn(self, file, text=PROMPT, start=True, old=False):
        records = []
        when = self.fixture.now - timedelta(days=1) if old else self.fixture.now + timedelta(
            seconds=max(2, self.now - self.fixture.now.timestamp())
        )
        if start:
            records.append(self.event("event_msg", {"type": "task_started", "turn_id": NATIVE_TURN}, when))
        records += [
            self.event("response_item", {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": text}
            ]}, when),
            self.event("response_item", {"type": "reasoning"}, when),
        ]
        append_jsonl(file, records)
        os.utime(file, (time.time(), self.now + 2))

    def bind_existing(self):
        self.path = self.root()
        self.driver.meta["session_id"] = THREAD

    def on_send(self):
        self.sent_at = self.now
        if self.case in ("queued", "queued-unknown"):
            return
        self.fixture.notify("Generate a short title: " + PROMPT[:850], str(UUID(int=7)))
        if self.case == "wrong-session":
            self.native_turn(self.root(9))
            return
        if self.path is None:
            self.path = self.root(child=self.case == "child", old=self.case == "stale")
        if self.case == "rewritten-prefix":
            text = self.path.read_text().replace('"cli"', '"tui"')
            self.path.write_text(text)
        if self.case == "delayed-native":
            return
        if self.case in ("preparing", "preparing-refused", "preparing-unknown", "preparing-wrong-prompt"):
            append_jsonl(self.path, [
                self.event("event_msg", {"type": "thread_settings_applied", "thread_id": THREAD}),
                self.event("event_msg", {"type": "task_started", "turn_id": NATIVE_TURN}),
            ])
            return
        if self.case == "duplicate":
            self.native_turn(self.root(9))
        if self.case in ("tool-only", "foreign-notify", "busy-only"):
            append_jsonl(self.path, [self.event("response_item", {
                "type": "function_call_output", "output": PROMPT
            })])
            if self.case == "foreign-notify":
                self.fixture.notify(PROMPT, NATIVE_TURN)
            return
        if self.case == "historical":
            return
        text = {
            "prefix": PROMPT + " extra",
            "interior-space": PROMPT.replace("Example record", "Example  record", 1),
            "normalized": "  <pasted_content>\r\n" + PROMPT.replace("\n", "\r\n") + "</pasted_content> ",
        }.get(self.case, PROMPT)
        self.native_turn(self.path, text, start=self.case != "no-start", old=self.case == "stale-input")
        if self.case in ("additional-user", "additional-task"):
            self.native_turn(self.path, "Different follow-up", start=self.case == "additional-task")
        if self.case == "context-after":
            self.native_turn(self.path, "<environment_context>Later input</environment_context>", start=False)
        if self.case == "over-budget":
            append_jsonl(self.path, [self.event("response_item", {
                "type": "function_call_output", "output": "x" * ROLLOUT_HEAD
            })])
            self.native_turn(self.path, "Beyond the proof window")
        if self.case == "incomplete":
            with self.path.open("ab") as stream:
                stream.write(b'{"type":"response_item","payload":')

    def sleep(self, seconds):
        if self.case in ("foreign-notify", "busy-only") and self.driver.prompt_taken:
            journal = read_delivery(self.driver.dir, self.driver.key)
            self.fail(f"Unproven Codex request accepted: {journal['phase']}, turn={self.driver.turn_id!r}")
        self.now += seconds
        if (self.sent_at is not None and self.case == "queued" and self.path is None
                and self.now - self.sent_at >= self.native_delay):
            self.assertEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "send-intent")
            self.path = self.root()
            self.native_turn(self.path)
        if self.sent_at is not None and self.case == "delayed-native" and self.now - self.sent_at >= 0.46:
            if not getattr(self, "native_published", False):
                self.native_turn(self.path)
                self.native_published = True
        if self.sent_at is not None and self.case in ("preparing", "preparing-refused", "preparing-wrong-prompt"):
            if self.now - self.sent_at >= 1.05 and not getattr(self, "native_published", False):
                self.assertEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "send-intent")
                text = PROMPT + " other input" if self.case == "preparing-wrong-prompt" else PROMPT
                self.native_turn(self.path, text, start=False)
                self.native_published = True
        if self.sent_at is None or self.now - self.sent_at < 0.8:
            return
        if self.case in ("fresh", "bound", "normalized", "typed-error", "busy-first", "delayed-native", "queued",
                         "incomplete", "preparing", "preparing-refused") and self.driver.prompt_taken:
            self.hold_polls += 1
            self.assertIsNone(self.driver.done(0), "title notify must not end the accepted task")
            if self.hold_polls == 1:
                self.fixture.notify(PROMPT, NATIVE_TURN)
                self.assertIsNone(self.driver.done(0), "wrong-thread notify must not end the accepted task")
                if self.case in ("typed-error", "preparing-refused"):
                    append_jsonl(self.path, [self.event("event_msg", {
                        "type": "task_complete", "turn_id": NATIVE_TURN,
                        "error": {"codex_error_info": "provider", "message": "synthetic failure"},
                    })])
                else:
                    if self.case == "incomplete":
                        with self.path.open("ab") as stream:
                            stream.write(b'{"type":"function_call_output","output":"continued"}}\n')
                    append_jsonl(self.path, [self.event("event_msg", {
                        "type": "task_complete", "turn_id": NATIVE_TURN,
                        "last_agent_message": "Synthetic completion",
                    })])

    def positive(self, case):
        self.case = case
        self.hold_polls = 0
        result = self.driver.turn(PROMPT)
        self.assertTrue(self.driver.prompt_taken)
        self.assertEqual(self.terminal.enters, 1)
        self.assertGreater(self.hold_polls, 0)
        journal = read_delivery(self.driver.dir, self.driver.key)
        self.assertEqual(journal["phase"], "accepted")
        self.assertEqual(journal["turn_id"], NATIVE_TURN)
        self.assertEqual(journal["rollout"], str(self.path))
        self.assertEqual(journal["session_id"], THREAD)
        self.assertEqual(self.driver.out.getvalue(), "")
        return result

    def test_fresh_waits_for_its_terminal_event(self):
        result = self.positive("fresh")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_delayed_native_receipt_is_not_submitted_twice(self):
        result = self.positive("delayed-native")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_queued_first_prompt_waits_for_exact_native_receipt(self):
        result = self.positive("queued")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_slow_first_input_without_visible_queue(self):
        self.driver.t.update(poll=1, accept=30, startup_wait=300)
        self.queue_duration = 0
        self.native_delay = 185.6
        result = self.positive("queued")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_slow_first_input_after_queue_disappears(self):
        self.driver.t.update(poll=1, accept=30, startup_wait=300)
        self.queue_duration = 10
        self.native_delay = 168.6
        result = self.positive("queued")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_first_input_without_queue_or_native_evidence_is_bounded(self):
        self.queue_duration = 0
        self.assertIn("queued_seen=0", self.refused("queued-unknown"))
        self.assertAlmostEqual(self.now - self.sent_at, self.driver.t["startup_wait"], delta=0.2)
        self.assertEqual(self.terminal.enters, 1)
        self.assertEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "send-intent")

    def test_queued_first_prompt_without_rollout_stays_operator_held(self):
        self.queue_duration = 0.2
        self.assertIn("queued_seen=1", self.refused("queued-unknown"))
        self.assertGreaterEqual(self.now - self.sent_at, self.driver.t["startup_wait"])
        self.assertLess(self.now - self.sent_at, self.driver.t["startup_wait"] + 0.3)
        self.assertEqual(self.terminal.enters, 1)
        journal = read_delivery(self.driver.dir, self.driver.key)
        self.assertEqual(journal["phase"], "send-intent")
        self.assertEqual(recover(self.driver.dir, self.driver.key, {"token": journal["token"],
                         "sha256": journal["sha256"], "prompt": PROMPT}, self.driver.agent, self.terminal),
                         "session-unbound")

    def test_unconfirmed_codex_waits_for_evidence_without_reenter(self):
        self.refused("tool-only")
        self.assertEqual(self.terminal.enters, 1)

    def test_foreign_exact_notify_cannot_bypass_root_turn_proof(self):
        self.refused("foreign-notify")
        self.assertEqual(self.terminal.enters, 1)
        self.assertNotEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "accepted")

    def test_busy_screen_cannot_bypass_root_turn_proof(self):
        self.refused("busy-only")
        self.assertEqual(self.terminal.enters, 1)
        self.assertEqual(self.terminal.busy_captures, 1)
        self.assertNotEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "accepted")

    def test_preserves_other_harness_retry(self):
        self.driver.harness = "claude"
        self.refused("tool-only")
        self.assertEqual(self.terminal.enters, 2)

    def test_exact_receipt_wins_over_first_busy_screen(self):
        result = self.positive("busy-first")
        self.assertEqual(self.terminal.busy_captures, 1)
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_bound_waits_for_its_terminal_event(self):
        self.bind_existing()
        self.native_turn(self.path, "previous synthetic input")
        append_jsonl(self.path, [self.event("event_msg", {"type": "task_complete", "turn_id": NATIVE_TURN})])
        result = self.positive("bound")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_paste_normalization(self):
        self.positive("normalized")

    def test_typed_terminal_error_is_preserved(self):
        result = self.positive("typed-error")
        self.assertIn("provider: synthetic failure", result["event"]["no-reply"])

    def test_resume_waits_for_exact_input_during_preturn_compaction(self):
        self.bind_existing()
        result = self.positive("preparing")
        self.assertEqual(result["event"]["last-assistant-message"], "Synthetic completion")

    def test_resume_reports_typed_refusal_after_matching_input(self):
        self.bind_existing()
        result = self.positive("preparing-refused")
        self.assertIn("provider: synthetic failure", result["event"]["no-reply"])

    def test_resume_with_only_a_task_start_remains_unproven(self):
        self.bind_existing()
        self.refused("preparing-unknown")
        self.assertGreaterEqual(self.now - self.sent_at, self.driver.t["startup_wait"])
        self.assertLess(self.now - self.sent_at, self.driver.t["startup_wait"] + 0.5)
        self.assertEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "send-intent")
        self.assertEqual(self.terminal.enters, 1)

    def test_resume_does_not_accept_different_input_after_preparation(self):
        self.bind_existing()
        self.refused("preparing-wrong-prompt")
        self.assertTrue(self.native_published)
        self.assertEqual(read_delivery(self.driver.dir, self.driver.key)["phase"], "send-intent")
        self.assertEqual(self.terminal.enters, 1)

    def refused(self, case):
        self.case = case
        with self.assertRaisesRegex(DriverError, "did not take the prompt") as error:
            self.driver.turn(PROMPT)
        self.assertFalse(self.driver.prompt_taken)
        self.assertEqual(self.driver.out.getvalue(), "")
        return str(error.exception)

    def test_child(self):
        self.refused("child")

    def test_duplicate_roots(self):
        self.refused("duplicate")

    def test_additional_task(self):
        self.refused("additional-task")

    def test_additional_user(self):
        self.refused("additional-user")

    def test_context_message_after_exact_prompt(self):
        self.refused("context-after")

    def test_over_budget_tail_can_hide_second_task(self):
        self.refused("over-budget")

    def test_incomplete_tail_can_hide_second_request(self):
        self.refused("incomplete")

    def test_interior_whitespace_change(self):
        self.refused("interior-space")

    def test_prefix(self):
        self.refused("prefix")

    def test_stale_root(self):
        self.refused("stale")

    def test_stale_input_in_fresh_root(self):
        self.refused("stale-input")

    def test_missing_native_start(self):
        self.refused("no-start")

    def test_wrong_session(self):
        self.bind_existing()
        self.refused("wrong-session")

    def test_title_tool_output(self):
        self.refused("tool-only")

    def test_rewritten_prefix(self):
        self.bind_existing()
        self.refused("rewritten-prefix")

    def test_previous_exact_input_is_outside_bound_cursor(self):
        self.bind_existing()
        self.native_turn(self.path)
        append_jsonl(self.path, [self.event("event_msg", {"type": "task_complete", "turn_id": NATIVE_TURN})])
        self.refused("historical")


if __name__ == "__main__":
    unittest.main(verbosity=2)
