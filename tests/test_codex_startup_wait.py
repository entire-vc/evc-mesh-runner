"""Codex start-up on a loaded host: the driver waits for it instead of failing the turn.

On a saturated host, a resumed Codex can show its prompt box at once ("Resuming session…"); a
prompt entered then is queued under "Waiting for startup · esc cancel", and start-up can take 30-130 s. The
driver ran on a scripted tmux and a fake clock, so minutes of waiting cost no time.
"""
import io
import json
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from mesh_runner.hostmem import LoadGate, LoadThresholds, decide_load
from mesh_runner.interactive import read_delivery, write_delivery
from mesh_runner.tui_driver import DriverError, Driver, CODEX_STARTUP_RE

PROMPT = "Continue the card and report back."
THREAD = "11111111-2222-3333-4444-555555555555"
IDLE = "› Ask Codex to do anything\n\n  gpt · ~/work\n  ? for shortcuts\n"
RESUMING = ("Resuming session…\n› [Pasted Content 34 chars]\n\n  gpt · ~/work\n"
            "  Waiting for startup · esc cancel\n")
RESUMING_EMPTY = "Resuming session…\n› Ask Codex to do anything\n\n  gpt · ~/work\n  ? for shortcuts\n"
WORKING = "• Working (3s • esc to interrupt)\n› [Pasted Content 34 chars]\n"


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class ScriptedTmux:
    """Answers the few tmux calls a Codex turn makes. `screen(elapsed_since_paste)` is the pane."""

    def __init__(self, clock, screen):
        self.clock, self.screen = clock, screen
        self.pasted_at = None
        self.pastes = []
        self.calls = []

    def run(self, *args, **kw):
        self.calls.append(args)
        cmd = args[0]
        out = ""
        if cmd == "capture-pane":
            out = self.screen(None if self.pasted_at is None else self.clock.now - self.pasted_at)
        elif cmd == "list-panes":
            out = "0 \n"
        elif cmd == "load-buffer":
            self.buffer = Path(args[-1]).read_bytes()
        elif cmd == "paste-buffer":
            self.pastes.append(self.buffer)
            self.pasted_at = self.clock.now
        return subprocess.CompletedProcess(args, 0, out, "")

    def keys(self, key):
        return [c for c in self.calls if c[0] == "send-keys" and key in c]

    def killed(self):
        return [c for c in self.calls if c[0] == "kill-window"]


class StartupWait(unittest.TestCase):
    def assert_submitted_once(self, tmux):
        self.assertEqual(tmux.pastes, [b"\x1b[200~" + PROMPT.encode() + b"\x1b[201~\r"])
        self.assertEqual(tmux.keys("Enter"), [])

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.clock = FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def native_root(self):
        stamp = datetime.fromtimestamp(self.clock.now, timezone.utc)
        path = self.root / "codex" / "sessions" / stamp.strftime("%Y/%m/%d") / f"rollout-example-{THREAD}.jsonl"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"type": "session_meta", "timestamp": stamp.isoformat(),
                                       "payload": {"id": THREAD, "cwd": str(self.root), "source": "cli"}}) + "\n")
        return path

    def driver(self, screen, **timeouts):
        tmux = ScriptedTmux(self.clock, screen)
        out = io.StringIO()
        d = Driver(harness="codex", agent="builder", state=self.root / "state", tmux=tmux, max_sessions=10,
                   cwd=self.root, session_id="", mode="resume", key="att-1", argv=["codex"], out=out,
                   env={"HOME": str(self.root), "CODEX_HOME": str(self.root / "codex")},
                   clock=self.clock.time, sleep=self.clock.sleep,
                   timeouts={"beat": 3600, "paste": 5, **timeouts})
        d.private_dir()
        d.ensure_session = lambda: None
        d.marks = {}
        published = False

        def native_screen(elapsed):
            nonlocal published
            captured = screen(elapsed)
            # External harness simulation: starting a task also writes the native input/start,
            # while the startup marker alone writes neither. Notifications remain separate.
            if not published and elapsed is not None and (captured == WORKING or d.events.exists()):
                stamp = datetime.fromtimestamp(self.clock.now, timezone.utc).isoformat()
                with self.native_root().open("a") as stream:
                    for payload in ({"type": "task_started", "turn_id": "x"},
                                    {"type": "message", "role": "user",
                                     "content": [{"type": "input_text", "text": PROMPT}]}):
                        kind = "event_msg" if payload["type"] == "task_started" else "response_item"
                        stream.write(json.dumps({"type": kind, "timestamp": stamp, "payload": payload}) + "\n")
                published = True
            return captured

        tmux.screen = native_screen
        return d, tmux, out

    def test_defaults(self):
        d, _, _ = self.driver(lambda e: IDLE)
        self.assertEqual((d.t["ready"], d.t["startup_wait"]), (180, 300))

    def test_idle_history_with_completed_rollout_sends_exactly_once(self):
        idle = "• runtime=working (get_task 19:09Z)\n• Worked for 13s\n\n" + IDLE
        d = None

        def screen(elapsed):
            if elapsed is not None and elapsed >= 1 and not d.events.exists():
                d.events.write_text(json.dumps({"type": "agent-turn-complete", "thread-id": THREAD, "turn-id": "x",
                                                "input-messages": [PROMPT], "last-assistant-message": "ok"}) + "\n")
            return idle if elapsed is None or elapsed >= 1 else WORKING

        d, tmux, _ = self.driver(screen, settle=0.1, busy_wait=1800)
        rollout = self.native_root()
        with rollout.open("a") as stream:
            stream.write(json.dumps({"type": "event_msg", "payload": {"type": "task_complete"}}) + "\n")
        d.rollout = str(rollout)
        start = self.clock.now
        self.assertTrue(d.wait_idle(1800))
        self.assertLess(self.clock.now - start, 1)
        done = d.turn(PROMPT)
        self.assertEqual(done["event"]["last-assistant-message"], "ok")
        self.assertLess(tmux.pasted_at - start, 2)
        self.assertLess(self.clock.now - start, 30)
        self.assert_submitted_once(tmux)


    def test_ack_after_first_deadline_uses_grace_without_second_enter(self):
        d = None

        def screen(elapsed):
            if elapsed is None:
                return IDLE
            if elapsed >= 2.0 and not d.events.exists():
                d.events.write_text(json.dumps({
                    "type": "agent-turn-complete", "thread-id": THREAD, "turn-id": "x",
                    "input-messages": [PROMPT], "last-assistant-message": "ok",
                }) + "\n")
            return "› [Pasted Content 34 chars]\n"

        d, tmux, _ = self.driver(screen, accept=1.5, poll=0.1, settle=0.1)
        done = d.turn(PROMPT)
        self.assertEqual(done["event"]["last-assistant-message"], "ok")
        self.assertGreater(self.clock.now - tmux.pasted_at, 2)
        self.assert_submitted_once(tmux)

    def test_no_ack_does_not_resubmit_pending_codex_prompt(self):
        d, tmux, _ = self.driver(lambda elapsed: IDLE if elapsed is None else "› [Pasted Content 34 chars]\n",
                                 accept=1.5, poll=0.1)
        with self.assertRaisesRegex(DriverError, "did not take the prompt") as raised:
            d.turn(PROMPT)
        self.assertIn("first=chip last=chip", str(raised.exception))
        self.assertIn("rollout_delta=unbound", str(raised.exception))
        self.assertTrue(raised.exception.close)
        self.assertFalse(d.prompt_taken)
        self.assertGreaterEqual(self.clock.now - tmux.pasted_at, 3)
        self.assert_submitted_once(tmux)

    def test_missing_paste_redraw_does_not_repeat_codex_input(self):
        d, tmux, _ = self.driver(lambda elapsed: IDLE, accept=1.5, poll=0.1)
        with self.assertRaisesRegex(DriverError, "did not take the prompt"):
            d.turn(PROMPT)
        self.assertFalse(d.prompt_taken)
        self.assert_submitted_once(tmux)

    def test_new_resume_waits_for_exact_input_after_two_idle_intervals(self):
        def screen(elapsed):
            if elapsed is not None and elapsed >= 65 and not d.events.exists():
                d.events.write_text(json.dumps({"type": "agent-turn-complete", "thread-id": THREAD, "turn-id": "x",
                                                "input-messages": [PROMPT], "last-assistant-message": "ok"}) + "\n")
            return IDLE

        d, tmux, _ = self.driver(screen)
        d.sid = THREAD
        d.resumed_history = True
        d.rollout = str(self.native_root())
        done = d.turn(PROMPT)
        self.assertEqual(done["event"]["last-assistant-message"], "ok")
        self.assertTrue(d.prompt_taken)
        self.assertEqual(d.turn_id, "x")
        self.assertGreaterEqual(self.clock.now - tmux.pasted_at, 65)
        self.assert_submitted_once(tmux)

    def test_resume_without_evidence_holds_the_single_send(self):
        for new_pane, limit in ((True, 300), (False, 60)):
            with self.subTest(new_pane=new_pane):
                d, tmux, _ = self.driver(lambda elapsed: IDLE)
                d.sid = THREAD
                d.resumed_history = new_pane
                d.rollout = str(self.native_root())
                with self.assertRaisesRegex(DriverError, "rollout_delta=0 notify_delta=0") as error:
                    d.turn(PROMPT)
                self.assertIn(f"new_resume={int(new_pane)}", str(error.exception))
                if new_pane:
                    self.assertIn("without a first native receipt", str(error.exception))
                self.assertFalse(d.prompt_taken)
                self.assertAlmostEqual(self.clock.now - tmux.pasted_at, limit, delta=2)
                self.assert_submitted_once(tmux)

    def test_bootstrap_error_after_paste_cannot_authorize_another_send(self):
        error = "Error: account/read failed during TUI bootstrap: timed out"
        d, tmux, _ = self.driver(lambda elapsed: IDLE if elapsed is None else error)
        d.sid = THREAD
        d.resumed_history = True
        d.rollout = str(self.native_root())
        d.prompt_intent = "intent"
        d.prompt_sha256 = "digest"
        write_delivery(d.dir, d.key, {"token": "intent", "sha256": "digest", "phase": "received"})
        d.window_state = lambda: "alive" if tmux.pasted_at is None else "dead"
        run = tmux.run

        def terminal(*args, **kwargs):
            if args[0] == "list-panes" and tmux.pasted_at is not None:
                return subprocess.CompletedProcess(args, 0, "1 1\n", "")
            return run(*args, **kwargs)

        tmux.run = terminal
        self.assertEqual(d.run(PROMPT), 1)
        self.assert_submitted_once(tmux)
        self.assertEqual(read_delivery(d.dir, d.key)["phase"], "send-intent")

    def test_resume_rechecks_startup_after_the_first_ready_screen(self):
        start = self.clock.now

        def screen(elapsed):
            return RESUMING_EMPTY if 0.4 <= self.clock.now - start < 5 else IDLE

        d, tmux, _ = self.driver(screen, poll=0.1, settle=0.5)
        d.sid = THREAD
        d.resumed_history = True
        d.wait_ready()
        self.assertTrue(d.wait_idle(20))
        self.assertGreaterEqual(self.clock.now - start, 5)
        self.assertIsNone(tmux.pasted_at)

    def test_unconfirmed_codex_input_reports_only_terminal_and_native_metadata(self):
        prompt = "Synthetic private text — " + "абв" * 1500 + " private-suffix-1234567890"

        def screen(elapsed):
            if elapsed is None:
                return "› [Pasted Content 6000 chars]\n" + IDLE
            if elapsed < 0.2:
                return "› [Pasted Content 4500 chars]\n"
            return "› " + prompt[-44:] + "\n  private terminal text\n"

        d, tmux, out = self.driver(screen, accept=0.3, poll=0.1)
        d.sid = THREAD
        self.native_root()
        self.assertEqual(d.run(prompt), 1)
        events = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(events[-1]["type"], "turn.failed")
        self.assertFalse(any(event["type"] == "mesh_runner.prompt_ack" for event in events))
        message = events[-1]["error"]["message"]
        self.assertNotIn("private", message)
        self.assertIn(f"frame_bytes={len(prompt.encode()) + 13}", message)
        self.assertIn("cr_requested=1", message)
        self.assertIn("paste_rc=0", message)
        self.assertIn("before=idle", message)
        self.assertIn("first=chip", message)
        self.assertIn("last=tail", message)
        self.assertIn("rollout_delta=0", message)
        self.assertIn("notify_delta=0", message)
        self.assertEqual(tmux.pastes, [b"\x1b[200~" + prompt.encode() + b"\x1b[201~\r"])
        self.assertEqual(tmux.keys("Enter"), [])

    def test_codex_prompt_with_paste_delimiter_is_not_written(self):
        d, tmux, _ = self.driver(lambda elapsed: IDLE)
        with self.assertRaisesRegex(DriverError, "contains a bracketed paste delimiter"):
            d.paste("literal delimiter: \x1b[201~")
        self.assertEqual(tmux.calls, [])

    def test_marker_shown_for_two_minutes_then_cleared_takes_the_prompt(self):
        d = None

        def screen(elapsed):
            if elapsed is None:
                return IDLE
            if elapsed < 120:
                return RESUMING
            if d.events.exists() is False and elapsed >= 124:
                d.events.write_text(json.dumps({"type": "agent-turn-complete", "thread-id": THREAD, "turn-id": "x",
                                                "input-messages": [PROMPT], "last-assistant-message": "ok"}) + "\n")
            return WORKING if elapsed < 125 else IDLE
        d, tmux, _ = self.driver(screen)
        done = d.turn(PROMPT)
        self.assertEqual(done["event"]["last-assistant-message"], "ok")
        self.assertTrue(d.prompt_taken)
        self.assert_submitted_once(tmux)
        self.assertGreaterEqual(self.clock.now - tmux.pasted_at, 120)

    def test_marker_past_the_cap_fails_retryably_and_keeps_the_window(self):
        d, tmux, out = self.driver(lambda e: IDLE if e is None else RESUMING)
        start = self.clock.now
        self.assertEqual(d.run(PROMPT), 1)
        waited = self.clock.now - start
        self.assertTrue(300 <= waited < 330, waited)
        self.assertFalse(d.prompt_taken)
        self.assertEqual(tmux.killed(), [])                  # close=False: the window stays
        events = [json.loads(x) for x in out.getvalue().splitlines()]
        message = events[-1]["error"]["message"]
        self.assertEqual(events[-1]["type"], "turn.failed")
        self.assertIn("start-up stalled", message)
        self.assertIn("host load average", message)

    def test_stall_is_a_driver_error_without_close(self):
        d, _, _ = self.driver(lambda e: IDLE if e is None else RESUMING, startup_wait=20)
        with self.assertRaises(DriverError) as raised:
            d.turn(PROMPT)
        self.assertFalse(raised.exception.close)
        self.assertFalse(d.prompt_taken)

    def test_a_queued_prompt_is_not_taken_just_because_the_marker_is_there(self):
        d, _, _ = self.driver(lambda e: IDLE if e is None else RESUMING, startup_wait=20)
        self.assertFalse(d.accepted(0, False))
        self.assertFalse(d.busy())                           # the marker is not a running turn

    def test_wait_ready_does_not_return_while_resuming_is_shown(self):
        d, _, _ = self.driver(lambda e: RESUMING_EMPTY, ready=40)
        with self.assertRaises(DriverError) as raised:
            d.wait_ready()
        self.assertIn("did not become ready", str(raised.exception))
        self.assertGreaterEqual(self.clock.now - 1000.0, 40)

    def test_wait_ready_returns_once_resuming_is_gone(self):
        start = self.clock.now
        d, _, _ = self.driver(lambda e: RESUMING_EMPTY if self.clock.now - start < 70 else IDLE)
        d.wait_ready()
        self.assertGreaterEqual(self.clock.now - start, 70)
        self.assertLess(self.clock.now - start, 75)

    def test_first_prompt_waits_for_a_trust_menu_drawn_after_ready(self):
        d = tmux = None
        start = self.clock.now

        def screen(elapsed):
            if elapsed is not None:
                return WORKING
            if self.clock.now - start >= 0.4 and not tmux.keys("Enter"):
                return "Trust this folder?\n› 1. Trust and continue\n  2. Quit\n"
            return IDLE

        d, tmux, _ = self.driver(screen, poll=0.1, settle=0.5)
        d.mode = "start"
        d.wait_ready()
        self.assertTrue(d.wait_idle(20))
        self.assertEqual(len(tmux.keys("Enter")), 1)
        self.assertIsNone(tmux.pasted_at)

    def test_markers_count_in_the_last_lines_only(self):
        d, _, _ = self.driver(lambda e: IDLE)
        old = "Resuming session…\nWaiting for startup\n" + "history line\n" * 12 + IDLE
        self.assertFalse(d.starting(old))
        self.assertTrue(d.starting("history\n" * 12 + RESUMING))
        self.assertTrue(CODEX_STARTUP_RE.search("Waiting for startup · esc cancel"))
        self.assertTrue(CODEX_STARTUP_RE.search("waiting for startup"))

    def test_claude_is_never_starting(self):
        d, _, _ = self.driver(lambda e: RESUMING)
        d.harness = "claude"
        self.assertFalse(d.starting(RESUMING))


class LoadGateTests(unittest.TestCase):
    T = LoadThresholds(hold_per_cpu=4.0)

    def test_decide_hysteresis_and_off(self):
        self.assertTrue(decide_load(False, 50.0, 10, self.T))        # 5.0 per CPU > 4.0
        self.assertFalse(decide_load(False, 30.0, 10, self.T))       # 3.0 per CPU
        self.assertFalse(decide_load(False, 40.0, 10, self.T))       # exactly the threshold is not over it
        self.assertTrue(decide_load(True, 35.0, 10, self.T))         # still above 0.75 * 4 = 3.0
        self.assertFalse(decide_load(True, 25.0, 10, self.T))
        self.assertTrue(decide_load(True, 37.0, 10, LoadThresholds(4.0, 3.6)))   # explicit release value
        self.assertFalse(decide_load(False, 500.0, 10, LoadThresholds()))        # 0 = off
        self.assertFalse(decide_load(True, None, 10, self.T))                    # no reading: open

    def test_gate_holds_above_the_threshold_and_not_below(self):
        reading = [(30.0, 10)]
        now = [0.0]
        gate = LoadGate(self.T, reader=lambda: reading[0], clock=lambda: now[0])
        with self.assertLogs("mesh_runner", "WARNING") as logs:
            self.assertFalse(gate.check())                            # 3.0 per CPU
            reading[0], now[0] = (300.0, 10), 31.0
            self.assertTrue(gate.check())                             # 30 per CPU
            now[0] = 40.0
            self.assertTrue(gate.check())                             # cached for 30 s, one log line
            reading[0], now[0] = (10.0, 10), 80.0
            self.assertFalse(gate.check())
        self.assertEqual(len(logs.records), 2)
        self.assertIn("host load: HOLD new sessions", logs.output[0])
        self.assertIn("host load: resume new sessions", logs.output[1])
        self.assertNotIn("host memory", "".join(logs.output))

    def test_unreadable_load_and_zero_threshold_do_not_hold(self):
        def broken():
            raise OSError("no load")
        self.assertFalse(LoadGate(self.T, reader=broken).check())
        self.assertFalse(LoadGate(LoadThresholds(), reader=lambda: (900.0, 1)).check())


if __name__ == "__main__":
    unittest.main()
