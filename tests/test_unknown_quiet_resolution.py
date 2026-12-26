"""A turn whose driver gave up after the paste leaves its prompt delivery unproven (``unknown``).

- the transition signals the operator once and tells the card in plain words what happens next;
- the hold survives driver exit, silence and runner restart until native evidence or an operator decision;
- a driver claims its window under the host start lock, so another driver's make_room cannot close the window of
  a turn that has begun; a window whose prompt went in and whose driver is gone is never closed as idle;
- no window starts while the host is under the memory floor, read right before the window (not a cached reading).
"""
import errno
import hashlib
import json
import os
import stat
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import replace
from unittest import mock
from pathlib import Path

from fakes import FakeMesh, ask_agent, calls, task, wait_time, write_replies
from mesh_runner import delivery_requests, host_admission, hostmem, interactive, op_resolve, runner_messages, tui_driver
from mesh_runner.adapters.base import interrupt_group, proc_stamp
from test_runner import Bench


def dead_pid():
    p = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    stamp = proc_stamp(p.pid)
    p.wait(timeout=10)
    return p.pid, stamp


class UnknownAfterPaste(Bench):
    """The incident's exact state: journal at ``send-intent`` (pasted), no UserPromptSubmit, driver gone."""

    MODE, CATEGORY, PHASE = "work", "in_progress", "send-intent"

    def setUp(self):
        super().setUp()
        self.t = task(1, cat=self.CATEGORY)
        self.mesh = FakeMesh([self.t])
        self.r = self.runner(self.mesh)
        self.children = []
        self.directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.register_ambiguous_attempt()

    def register_ambiguous_attempt(self):
        a = self.r.store.create(self.agent.name, self.t["id"], "claude", self.t["title"], mode=self.MODE)
        log = self.root / f"{a.id}.turn2.claude.jsonl"
        log.write_text(json.dumps({"type": "result", "subtype": "error_during_execution", "is_error": True,
                                   "result": "the session did not take the prompt: ..."}) + "\n")
        self.intent = {"version": 1, "token": uuid.uuid4().hex, "sha256": "2" * 64, "turn": 2,
                       "kind": "interactive", "harness": "claude", "log_path": str(log), "prompt": "PROMPT",
                       "session_id": str(uuid.uuid4()), "source_read_at": "", "resume": True,
                       "prior": {"turns": 1, "session_id": "", "log_path": "", "turn_started_at": "",
                                 "source_read_at": ""}}
        interactive.write_delivery(self.directory, a.id, {
            "version": 1, "token": self.intent["token"], "sha256": self.intent["sha256"], "phase": self.PHASE,
            "harness": "claude", "session_id": self.intent["session_id"], "cwd": str(self.root),
            "native_base": 0, "native_prefix": hashlib.sha256(json.dumps([], sort_keys=True).encode()).hexdigest(),
            "offset": 0, "meta": {}})
        pid, stamp = dead_pid()
        self.assertTrue(self.r.store.update(a, expect="starting", state="running", pid=pid, stamp=stamp, turns=2,
                                            log_path=str(log), wait={"interactive_prompt_intent": self.intent}))
        self.a = self.r.store.get(a.id)

    def tearDown(self):
        for p in self.children:
            if p.poll() is None:
                interrupt_group(p.pid, 9)
            p.wait(timeout=5)
        super().tearDown()

    def alerts(self):
        path = self.cfg.state_dir / "events.jsonl"
        if not path.exists():
            return []
        rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
        return [r for r in rows if r["kind"] == "operator_alert"]

    def comments(self):
        return [c["body"] for c in self.mesh.comment_log.get(self.t["id"], [])]

    def age_quiet_clock(self, minutes):
        key = "unknown_quiet:" + self.a.id
        mark = {"evidence": delivery_requests.evidence(self.cfg.state_dir, self.r.store.get(self.a.id)),
                "since": time.time() - minutes * 60}
        self.r.store.mark(self.agent.name, self.t["id"], key, json.dumps(mark))

    def test_expired_quiet_clocks_never_readmit_the_same_input(self):
        self.r.settle_finished()
        restarted = self.runner(self.mesh)
        a = self.r.store.get(self.a.id)
        self.age_quiet_clock(runner_messages.UNKNOWN_QUIET_MINUTES + 1)
        for _ in range(3):
            restarted.tick()
        self.assertEqual(len(restarted.store.on_task(self.t["id"])), 1)
        self.assertEqual(restarted.store.get(self.a.id).state, "unknown")
        self.assertEqual(restarted.store.get(self.a.id).updated_at, a.updated_at)
        self.assertIn("HOLD: mandatory delivery pending", a.note)
        self.assertEqual(restarted.store.open_for_task(self.agent.name, self.t["id"]).id, self.a.id)
        self.assertEqual(calls(self.calls), [])
        self.assertEqual(len(self.alerts()), 1)
        self.assertEqual([k for _, k, _ in restarted.store.events(a.id)].count("prompt_delivery_unknown"), 1)
        self.assertEqual(restarted.store.starts_today(self.agent.name, self.t["id"]), int(self.MODE == "work"))
        restarted.agent = replace(restarted.agent, name="second-lane")
        self.assertEqual(restarted._gate("reserve", self.t["id"], "work")[0], "Prompt delivery pending")
        self.assertEqual(restarted._gate("admit", self.t["id"], "work")[0], "Prompt delivery pending")

    def test_unknown_signals_once_and_explains_itself(self):
        for _ in range(3):
            self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "unknown")
        self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], "acceptance-unproven")
        self.assertEqual(len(self.alerts()), 1, "one operator signal per event, not per tick")
        self.assertIn(self.a.id, self.alerts()[0]["alert"])
        held = [c for c in self.comments() if "MANDATORY DELIVERY PENDING" in c]
        self.assertEqual(len(held), 1)
        self.assertIn("did not confirm that it received the last prompt", held[0])
        self.assertIn("is not sent again", held[0])
        self.assertIn("native delivery evidence or operator resolution", held[0])

    def test_only_the_held_attempts_operator_token_ends_it_without_replay(self):
        self.r.settle_finished()
        unrelated = op_resolve.path(self.cfg.state_dir, str(uuid.uuid4()))
        unrelated.parent.mkdir(exist_ok=True)
        unrelated.write_text("decision for another attempt\n")
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.write_text("operator checked this turn\n")
        self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "completed")
        self.assertNotIn("interactive_prompt_intent", a.wait)
        self.assertIn("operator_resolution", [k for _, k, _ in self.r.store.events(a.id)])
        archived = json.loads(self.r.store.mark(self.agent.name, self.t["id"], "operator_resolved_intent:" + a.id)[0])
        self.assertEqual(archived["intent"]["token"], self.intent["token"])
        self.assertTrue(unrelated.exists())
        self.assertFalse(decision.exists())
        self.assertEqual(self.r._gate("reserve", self.t["id"], "work")[0], "")
        self.assertEqual(calls(self.calls), [])

    def test_late_exact_ack_resumes_the_original_attempt(self):
        self.r.settle_finished()
        log = Path(self.intent["log_path"])
        ack = {"type": "mesh_runner.prompt_ack", "token": self.intent["token"], "sha256": self.intent["sha256"]}
        with log.open("a") as fh:
            fh.write(json.dumps({**ack, "token": "another-launch"}) + "\n")
        self.assertFalse(self.r._reconcile_interactive_prompt(self.r.store.get(self.a.id)))
        with log.open("a") as fh:
            fh.write(json.dumps(ack) + "\n")
        self.assertTrue(self.r._reconcile_interactive_prompt(self.r.store.get(self.a.id)))
        running = self.r.store.get(self.a.id)
        self.assertEqual((running.state, running.turns), ("running", self.intent["turn"]))
        self.assertNotIn("interactive_prompt_intent", running.wait)
        self.assertEqual(calls(self.calls), [])

    def test_a_live_process_keeps_the_attempt(self):
        self.r.settle_finished()
        self.r.settle_finished()
        self.age_quiet_clock(runner_messages.UNKNOWN_QUIET_MINUTES + 5)
        p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        self.children.append(p)
        a = self.r.store.get(self.a.id)
        self.assertTrue(self.r.store.update(a, pid=p.pid, stamp=proc_stamp(p.pid)))
        for _ in range(2):
            self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")
        self.assertNotIn("quiet_resolution", [k for _, k, _ in self.r.store.events(self.a.id)])


class TakenThenFailed(UnknownAfterPaste):
    """The driver saw the session take the prompt (journal ``accepted``), the session worked and then failed with no
    native record of the prompt. The same delivery hold applies, with a reason that records the prompt was taken."""

    PHASE = "accepted"

    def test_instruction_survives_restart_and_requires_an_operator_decision(self):
        self.r.settle_finished()
        marker = op_resolve.path(self.cfg.state_dir, self.a.id)
        instructions = marker.read_text()
        self.assertIn("prompt-taken-session-failed", instructions)
        self.assertIn(f"/t/{self.t['id']}", instructions)
        self.assertIn("native", instructions)
        self.assertIn("operator", instructions)
        self.assertNotIn(self.intent["token"], instructions)
        self.assertIsNone(op_resolve.read(self.cfg.state_dir, self.a.id))
        restarted = self.runner(self.mesh)
        restarted.settle_finished()
        self.assertEqual(restarted.store.get(self.a.id).state, "unknown")
        self.assertEqual(marker.read_text(), instructions)
        self.assertEqual(calls(self.calls), [])
        marker.write_text("operator checked this turn\n")
        restarted.settle_finished()
        self.assertEqual(restarted.store.get(self.a.id).state, "completed")
        self.assertFalse(marker.exists())

    def test_missing_instruction_is_repaired_without_repeating_the_alert(self):
        self.r.settle_finished()
        marker = op_resolve.path(self.cfg.state_dir, self.a.id)
        marker.unlink(missing_ok=True)
        self.runner(self.mesh).settle_finished()
        self.assertTrue(marker.exists())
        self.assertEqual(len(self.alerts()), 1)

    def test_existing_decision_survives_unknown_transition(self):
        marker = op_resolve.path(self.cfg.state_dir, self.a.id)
        marker.parent.mkdir()
        marker.write_text("operator checked this turn\n")
        self.r.settle_finished()
        self.assertEqual(marker.read_text(), "operator checked this turn\n")
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "completed")

    def test_late_exact_ack_resumes_the_original_attempt(self):
        super().test_late_exact_ack_resumes_the_original_attempt()
        self.assertFalse(op_resolve.path(self.cfg.state_dir, self.a.id).exists())

    def test_failed_instruction_write_cannot_commit_unknown(self):
        directory = self.cfg.state_dir / "resolve.d"
        directory.touch()
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "running")
        directory.unlink()
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")
        self.assertTrue(op_resolve.path(self.cfg.state_dir, self.a.id).exists())

    def test_unknown_signals_once_and_explains_itself(self):
        for _ in range(3):
            self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "unknown")
        reason = a.wait["interactive_prompt_intent"]["resolution"]
        self.assertEqual(reason, "prompt-taken-session-failed")
        self.assertEqual([d for _, k, d in self.r.store.events(a.id) if k == "prompt_delivery_unknown"], [reason])
        self.assertEqual(len(self.alerts()), 1, "one operator signal per event, not per tick")
        alert = self.alerts()[0]
        self.assertIn("took the prompt, worked and then failed", alert["text"])
        self.assertNotIn("did not confirm", alert["text"])
        held = [c for c in self.comments() if "MANDATORY DELIVERY PENDING" in c]
        self.assertEqual(len(held), 1)
        self.assertIn("took the last prompt and worked on it, then failed", held[0])
        self.assertNotIn("did not confirm", held[0])
        self.assertIn("is not sent again", held[0])

    def test_two_prompts_of_this_session_stay_unproven(self):
        # positive control: an ambiguous native record is not "taken then failed", whatever the journal says
        with open(self.directory / f"{self.a.id}.events.jsonl", "a") as fh:
            for _ in range(2):
                fh.write(json.dumps({"hook_event_name": "UserPromptSubmit", "session_id": self.intent["session_id"],
                                     "prompt_id": str(uuid.uuid4()), "prompt": "PROMPT"}) + "\n")
        self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], "acceptance-unproven")


class ReviewUnknownAfterNext(UnknownAfterPaste):
    """A reviewer's NEXT remains readable while its second turn is held for delivery evidence."""

    MODE, CATEGORY = "review", "review"

    def review_hold(self):
        self.r._hold_cache.clear()
        return self.r.hold_reason(dict(self.mesh.tasks[self.t["id"]], _mode="review"), "review")

    def test_review_with_next_is_fed_again_after_operator_resolution(self):
        self.r.refresh_me()
        self.r.store.event(self.a.id, "readable_outcome", "next")       # what settle writes for turn 1's NEXT
        self.r.store.mark(self.agent.name, self.t["id"], "review_fed", self.a.id)
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")
        self.assertEqual(self.review_hold(), "Prompt delivery pending")
        decision = op_resolve.path(self.cfg.state_dir, self.a.id)
        decision.parent.mkdir(exist_ok=True)
        decision.write_text("operator checked this review turn\n")
        self.r.settle_finished()
        # Approximate Mesh's card timestamp immediately after it accepted the runner note.
        self.mesh.tasks[self.t["id"]]["updated_at"] = self.mesh.comment_log[self.t["id"]][-1]["created_at"]
        self.assertEqual(self.review_hold(), "")

        self.mesh.add_comment(self.t["id"], "Sent to review")
        self.assertEqual(self.review_hold(), "review: just sent by this agent")

    def test_a_review_whose_last_word_decided_still_holds(self):
        # positive control: the turn decided (a hand-off) and the attempt ended on it, not on a failure
        self.r.store.event(self.a.id, "readable_outcome", "handoff")
        self.r.store.mark(self.agent.name, self.t["id"], "review_fed", self.a.id)
        self.r._finish(self.r.store.get(self.a.id), "completed", "routed")
        self.assertEqual(self.review_hold(), "review: already reviewed; waits for a new comment")


class FakeTmux:
    def __init__(self, windows):
        self.windows, self.killed = list(windows), []

    def all_windows(self):
        return list(self.windows)

    def kill_window(self, session, window):
        self.killed.append((session, window))

    def run(self, *args, **kw):
        return subprocess.CompletedProcess(args, 1, "", "")


class WindowClaim(Bench):
    def driver(self, key, tmux, cap=1, **kw):
        d = tui_driver.Driver(harness="claude", agent="builder", state=self.root / "interactive" / "builder",
                              tmux=tmux, max_sessions=cap, cwd=self.root, session_id="", mode="resume", key=key,
                              argv=["claude"], env={}, **kw)
        return d

    def test_a_claim_waits_for_the_start_lock_and_then_protects_the_window(self):
        tmux = FakeTmux([("mr-builder", "turn-a")])
        a = self.driver("turn-a", tmux)
        a.private_dir()
        interactive.write_meta(a.dir, "turn-a", {"busy_pid": 0, "last_end": 1.0})
        done = threading.Event()
        with host_admission.start_lock(a.dir.parent):        # another driver counts and evicts right now
            th = threading.Thread(target=lambda: (a.claim_window(), done.set()))
            th.start()
            self.assertFalse(done.wait(0.3), "the claim must not land inside another driver's make_room")
            self.assertEqual(interactive.read_meta(a.dir, "turn-a")["busy_pid"], 0)
        th.join(5)
        self.assertTrue(done.is_set())
        other = self.driver("turn-b", tmux)
        with host_admission.start_lock(a.dir.parent):
            self.assertFalse(other.make_room(), "the claimed window of a begun turn is not idle")
        self.assertEqual(tmux.killed, [])

    def test_a_window_with_an_unresolved_paste_is_not_closed_as_idle(self):
        tmux = FakeTmux([("mr-builder", "turn-a")])
        a = self.driver("turn-a", tmux)
        a.private_dir()
        interactive.write_meta(a.dir, "turn-a", {"busy_pid": 0, "last_end": 1.0})
        interactive.write_delivery(a.dir, "turn-a", {"version": 1, "token": "t", "sha256": "0" * 64,
                                                     "phase": "send-intent"})
        self.assertFalse(self.driver("turn-b", tmux).make_room())
        self.assertEqual(tmux.killed, [])
        interactive.write_delivery(a.dir, "turn-a", {"version": 1, "token": "t", "sha256": "0" * 64,
                                                     "phase": "accepted"})
        self.assertTrue(self.driver("turn-b", tmux).make_room())
        self.assertEqual(tmux.killed, [("mr-builder", "turn-a")])


class MemoryFloor(Bench):
    def test_no_window_starts_under_the_memory_floor(self):
        clock = [0.0]
        created = []
        reads = []

        def reader():
            reads.append(clock[0])
            return 10.0, 72.0                     # 10 % free, 72 MB swap free: 2026-11-11 22:28
        d = tui_driver.Driver(harness="claude", agent="builder", state=self.root / "interactive" / "builder",
                              tmux=FakeTmux([]), max_sessions=22, cwd=self.root, session_id="", mode="start",
                              key="turn-a", argv=["claude"], env={}, clock=lambda: clock[0],
                              sleep=lambda s: clock.__setitem__(0, clock[0] + s),
                              memory_floor=(15.0, 300.0), memory_reader=reader)
        d.new_window = lambda cmd: created.append(cmd)
        d.wait_ready = lambda: None
        d.beat = lambda *a, **k: None
        with self.assertRaises(tui_driver.DriverError) as e:
            d.start_window()
        self.assertIn("host short of memory", str(e.exception))
        self.assertEqual(created, [])
        self.assertGreater(len(reads), 2, "read at every attempt, under the lock, not cached")

    def test_a_window_starts_when_memory_is_back(self):
        state = {"free": 10.0, "swap": 72.0}
        created = []
        d = tui_driver.Driver(harness="claude", agent="builder", state=self.root / "interactive" / "builder",
                              tmux=FakeTmux([]), max_sessions=22, cwd=self.root, session_id="", mode="start",
                              key="turn-a", argv=["claude"], env={}, clock=time.time,
                              sleep=lambda s: state.update(free=40.0, swap=900.0),
                              memory_floor=(15.0, 300.0), memory_reader=lambda: (state["free"], state["swap"]))
        d.new_window = lambda cmd: created.append(cmd)
        d.wait_ready = lambda: None
        d.beat = lambda *a, **k: None
        d.start_window()
        self.assertEqual(len(created), 1)

    def test_the_runner_gate_reads_fresh_before_a_spawn(self):
        values = iter([(50.0, 5000.0), (10.0, 72.0)])
        clock = [0.0]
        gate = hostmem.MemoryGate(hostmem.Thresholds(15, 20, 300, 600), reader=lambda: next(values),
                                  clock=lambda: clock[0])
        self.assertFalse(gate.check())
        self.assertFalse(gate.check(), "cached for 30 s")
        self.assertTrue(gate.check(fresh=True), "the spawn's look reads the host now")

    def test_short_now_is_stateless_and_fails_open(self):
        self.assertEqual(hostmem.short_now(0, 300, lambda: (1.0, 1.0)), "")
        self.assertEqual(hostmem.short_now(15, 300, lambda: (50.0, 72.0)), "")   # swap counts only when free is low
        self.assertIn("swap free 72MB", hostmem.short_now(15, 300, lambda: (10.0, 72.0)))
        self.assertEqual(hostmem.short_now(15, 300, lambda: (None, None)), "")

    def test_the_driver_gets_the_floor_on_its_command_line(self):
        base = self.adapter
        wrapped = interactive.InteractiveAdapter(base, "builder", self.cfg.state_dir, memory_floor=(15.0, 300.0)) \
            if hasattr(base, "interactive_argv") else None
        if wrapped is None:
            self.skipTest("fake adapter has no interactive mode")
        argv = wrapped.start_argv("", self.root, [])
        head = argv[:argv.index("--")]
        self.assertEqual(head[head.index("--memory-hold-swap-mb") + 1], "300")
        opts, _ = tui_driver.parse_args(head[2:] + ["--key", "k", "--", "x"])
        self.assertEqual(opts["memory_hold_free_pct"], "15")


class HostGateBeforeAWindow(Bench):
    """The look right before a window reads memory and load now, for a resume as for a new start:
    resumes admitted by an open tick went into a CPU overload minutes later and never took their
    prompt. The held attempt keeps its card as it is and starts once the host is back and settled."""

    def waiting_card(self):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: ask_agent("lead", "ready?"),
                                     t["id"][:8] + ":resume": wait_time(why="soak window")})
        r = self.runner(mesh)
        r.tick()
        self.settle_all(r)
        self.assertEqual(self.states(r)[t["id"][:8]], "waiting")
        return t, mesh, r

    def overload_after_the_tick(self, r):
        """The tick's cached reading says open; the host is at 9.3 per CPU when the window would start."""
        reading = [(30.0, 10)]
        r.loadgate.t.hold_per_cpu, r.loadgate.t.release_per_cpu = 8.0, 5.0
        r.loadgate._read = lambda: reading[0]
        r.loadgate._at = None
        self.assertFalse(r.loadgate.check())
        reading[0] = (93.0, 10)
        return reading

    def test_a_resume_under_a_load_hold_starts_no_window(self):
        t, mesh, r = self.waiting_card()
        reading = self.overload_after_the_tick(r)
        before = (mesh.tasks[t["id"]].get("status_id"), dict(mesh.tasks[t["id"]]).get("category"))
        mesh.add_comment(t["id"], "SHIP: looks good", author="lead")
        with self.assertLogs("mesh_runner", "INFO") as logs:
            r.tick()                                              # wake; the resume meets the fresh reading
        self.assertEqual([x["resume"] for x in calls(self.calls)], [False], "no window for the resume")
        self.assertTrue(any("start held: host overloaded (load5 93.0" in m for m in logs.output), logs.output)
        self.assertNotIn(self.states(r)[t["id"][:8]], ("running", "unknown"))
        self.assertEqual((mesh.tasks[t["id"]].get("status_id"), dict(mesh.tasks[t["id"]]).get("category")), before)
        [a] = r.store.by_state(self.agent.name, ("starting", "running", "ready", "waiting", "unknown"))
        self.assertNotIn("prompt_delivery_unknown", [k for _, k, _ in r.store.events(a.id)])
        # the host is back: once settled the same attempt resumes the same session
        reading[0] = (30.0, 10)
        r.loadgate.settle_seconds, r.ramp.interval, r.loadgate._at = 0, 0, None
        r._resume_hold.clear()
        r.tick()
        self.settle_all(r)
        c = calls(self.calls)
        self.assertEqual([x["resume"] for x in c], [False, True])
        self.assertEqual(c[0]["sid"], c[1]["sid"])

    def test_a_memory_hold_holds_a_resume_the_same_way(self):
        # positive control on the memory side of the same look
        t, mesh, r = self.waiting_card()
        r.memgate.t.hold_free_pct, r.memgate.t.release_free_pct = 15, 20
        r.memgate._read = lambda: (50.0, None)
        r.memgate._at = None
        self.assertFalse(r.memgate.check())
        r.memgate._read = lambda: (10.0, None)
        mesh.add_comment(t["id"], "SHIP: looks good", author="lead")
        with self.assertLogs("mesh_runner", "INFO") as logs:
            r.tick()
        self.assertEqual([x["resume"] for x in calls(self.calls)], [False])
        self.assertTrue(any("start held: host short of memory" in m for m in logs.output), logs.output)


class MissingDeliveryJournal(UnknownAfterPaste):
    """After an abrupt host crash, the delivery journal may be absent on disk while the attempt row is already
    in SQLite and its process group is dead. Missing journal must yield a stable evidence digest so quiet
    resolution closes the held attempt instead of resetting the quiet timer forever."""

    def setUp(self):
        super().setUp()
        interactive.delivery_path(self.directory, self.a.id).unlink()

    def test_unknown_signals_once_and_explains_itself(self):
        for _ in range(3):
            self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "unknown")
        self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], "native-evidence-unreadable")
        self.assertEqual(len(self.alerts()), 1)

    def test_missing_journal_yields_stable_evidence_and_keeps_the_hold(self):
        digest_a = delivery_requests.evidence(self.cfg.state_dir, self.a)
        digest_b = delivery_requests.evidence(self.cfg.state_dir, self.a)
        self.assertEqual(len(digest_a), 64)
        self.assertEqual(digest_a, digest_b)

        self.r.settle_finished()
        a = self.r.store.get(self.a.id)
        self.assertEqual(a.state, "unknown")
        self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], "native-evidence-unreadable")
        self.age_quiet_clock(runner_messages.UNKNOWN_QUIET_MINUTES + 1)
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(a.id).state, "unknown")

    def test_corrupt_journal_keeps_the_hold(self):
        self.r.settle_finished()
        self.age_quiet_clock(runner_messages.UNKNOWN_QUIET_MINUTES + 5)
        interactive.delivery_path(self.directory, self.a.id).write_text("{corrupt")
        with self.assertRaises(ValueError):
            delivery_requests.evidence(self.cfg.state_dir, self.a)
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")

    def test_io_error_reading_journal_keeps_the_hold(self):
        self.r.settle_finished()
        self.age_quiet_clock(runner_messages.UNKNOWN_QUIET_MINUTES + 5)
        with mock.patch.object(interactive, "read_delivery", side_effect=PermissionError("denied")):
            with self.assertRaises(PermissionError):
                delivery_requests.evidence(self.cfg.state_dir, self.a)
            self.r.settle_finished()
        self.assertEqual(self.r.store.get(self.a.id).state, "unknown")


class WriteDeliveryDurability(Bench):
    def test_darwin_uses_fullfsync_for_file_and_directory(self):
        directory = self.root / "delivery-darwin"
        kinds = []

        def record_fcntl(fd, op):
            self.assertEqual(op, 51)
            mode = os.fstat(fd).st_mode
            kinds.append("dir" if stat.S_ISDIR(mode) else "file" if stat.S_ISREG(mode) else "other")
            return 0

        with mock.patch.object(interactive.sys, "platform", "darwin"), \
             mock.patch.object(interactive.fcntl, "F_FULLFSYNC", 51, create=True), \
             mock.patch.object(interactive.fcntl, "fcntl", side_effect=record_fcntl) as fcntl_mock, \
             mock.patch.object(interactive.os, "fsync") as fsync_mock:
            interactive.write_delivery(directory, "attempt-1", {"version": 1, "phase": "reserved"})

        self.assertEqual(kinds, ["file", "dir"])
        self.assertEqual(fcntl_mock.call_count, 2)
        fsync_mock.assert_not_called()
        self.assertEqual(interactive.read_delivery(directory, "attempt-1"), {"version": 1, "phase": "reserved"})

    def test_darwin_falls_back_to_fsync_when_fullfsync_unsupported(self):
        directory = self.root / "delivery-fallback"
        fsync_kinds = []

        def record_fsync(fd):
            mode = os.fstat(fd).st_mode
            fsync_kinds.append("dir" if stat.S_ISDIR(mode) else "file" if stat.S_ISREG(mode) else "other")

        with mock.patch.object(interactive.sys, "platform", "darwin"), \
             mock.patch.object(interactive.fcntl, "F_FULLFSYNC", 51, create=True), \
             mock.patch.object(interactive.fcntl, "fcntl",
                               side_effect=OSError(errno.ENOTSUP, "not supported")) as fcntl_mock, \
             mock.patch.object(interactive.os, "fsync", side_effect=record_fsync):
            interactive.write_delivery(directory, "attempt-2", {"version": 1, "phase": "send-intent"})

        self.assertEqual(fcntl_mock.call_count, 2)
        self.assertEqual(fsync_kinds, ["file", "dir"])
        self.assertEqual(interactive.read_delivery(directory, "attempt-2"), {"version": 1, "phase": "send-intent"})

    def test_non_darwin_uses_fsync_for_file_and_directory(self):
        directory = self.root / "delivery-linux"
        fsync_kinds = []

        def record_fsync(fd):
            mode = os.fstat(fd).st_mode
            fsync_kinds.append("dir" if stat.S_ISDIR(mode) else "file" if stat.S_ISREG(mode) else "other")

        with mock.patch.object(interactive.sys, "platform", "linux"), \
             mock.patch.object(interactive.fcntl, "fcntl") as fcntl_mock, \
             mock.patch.object(interactive.os, "fsync", side_effect=record_fsync):
            interactive.write_delivery(directory, "attempt-3", {"version": 1, "phase": "received"})

        fcntl_mock.assert_not_called()
        self.assertEqual(fsync_kinds, ["file", "dir"])
        self.assertEqual(interactive.read_delivery(directory, "attempt-3"), {"version": 1, "phase": "received"})


