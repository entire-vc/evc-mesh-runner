"""The native CLI process boundary, with real Runner launch, delivery and session reporting."""
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import errno
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import fakes

from fakes import FakeMesh, task
from mesh_runner import (auth, checkout_scope, delivery_requests, delivery_resolution, host_bridge_admission, interactive, lane_write_policy,
                         neurohub_work, op_resolve, spend_attribution, start_hold)
from mesh_runner.adapters import base as adapters_base, neurohub
from mesh_runner.adapters.base import LaunchProbeDenied
from mesh_runner.execution_observations import launch_route
from mesh_runner.runner import AgentRunner, make_adapter, make_alt_adapter
from mesh_runner.store import Store
from mesh_runner.runner_messages import UNKNOWN_QUIET_MINUTES
from mesh_runner.turn_usage import launch_facts
from test_runner import Bench
from test_workspace import make_repo


WRAPPER = r'''
import argparse
import datetime
import json
import os
import runpy
import sys
from pathlib import Path
from uuid import uuid4

parser = argparse.ArgumentParser()
parser.add_argument("--model")
parser.add_argument("--add-dir", action="append", default=[])
parser.add_argument("--read-only", action="store_true")
parser.add_argument("--session-id")
parser.add_argument("--resume")
parser.add_argument("--runner-pi-boundary-v1", action="store_true")
a = parser.parse_args()
assert a.runner_pi_boundary_v1 == ("MESH_RUNNER_NEUROHUB_PI_BOUNDARY" in os.environ)
if a.runner_pi_boundary_v1:
    handoff = json.loads(os.environ["MESH_RUNNER_NEUROHUB_PI_BOUNDARY"])
    assert handoff["attempt_id"] == os.environ["MESH_RUNNER_ATTEMPT"]
assert a.read_only == (os.environ.get("FIXTURE_EXPECT_READ_ONLY", "0") == "1")
assert os.environ["MESH_RUNNER_TASK"] == os.environ["FIXTURE_TASK"]
assert os.environ["MESH_RUNNER_LANE"] == os.environ["FIXTURE_LANE"]
prompt = sys.stdin.read()
assert prompt and bool(a.session_id) != bool(a.resume)
turn_token = os.environ["MESH_RUNNER_NEUROHUB_TURN"]
assert len(turn_token) == 32 and all(c in "0123456789abcdef" for c in turn_token)
root = Path(os.environ["FIXTURE_ROOT"])
session = a.session_id or a.resume
status = os.environ.get("FIXTURE_STATUS", "ok")
if status in ("auth", "quota", "rate_limit", "delivery_unknown") or (status == "session_missing" and a.resume):
    print(json.dumps({"type": "result", "status": status, "retry_after_seconds": 240}))
    sys.exit(1)
if a.resume:
    assert (root / "session").read_text() == session
else:
    (root / "session").write_text(session)
with (root / "sessions.jsonl").open("a") as fh:
    payment_env = {key: value for key, value in os.environ.items()
                   if key.startswith("MESH_RUNNER_GATE_") or key in
                   ("MESH_RUNNER_AGENT_ID", "MESH_RUNNER_ATTEMPT", "MESH_RUNNER_MODE",
                    "MESH_RUNNER_NEUROHUB_PAYMENT_CONTEXT")}
    fh.write(json.dumps({"session": session, "resume": bool(a.resume), "prompt": prompt,
                         "caller_turn": turn_token,
                         "dirs": a.add_dir, "read_only": a.read_only,
                         "scope": os.environ.get("MESH_RUNNER_NEUROHUB_SCOPE"),
                         "role_context": bool(os.environ.get("MESH_RUNNER_NEUROHUB_ROLE_CONTEXT")),
                         "payment_env": payment_env,
                         "spend_journal": os.environ.get("_MESH_RUNNER_SPEND_JOURNAL")}) + "\n")

print(json.dumps({"type": "session", "session_id": session}))
if path := os.environ.get("_MESH_RUNNER_SPEND_JOURNAL"):
    writer_cls = runpy.run_path(os.environ["_MESH_RUNNER_SPEND_MODULE"])["BridgeWriter"]
    writer = writer_cls(path, turn_token, os.environ["MESH_RUNNER_AGENT"], os.environ["MESH_RUNNER_AGENT_ID"],
                        os.environ["MESH_RUNNER_TASK"], os.environ["MESH_RUNNER_MODE"],
                        os.environ["MESH_RUNNER_GATE_RES_SPEND_HEAD"])
    operation = writer.before_dispatch()
    writer.observe_response(operation, [str(uuid4())])
    writer.complete_dispatch(operation)
    writer.close(1)
if status == "invalid_argument":
    print(json.dumps({"type": "model_call", "request_id": "call-1", "model": "gemini-4-neon",
                      "usage": {"input_tokens": 0, "output_tokens": 0}, "cost_usd": 0}))
    print(json.dumps({"type": "assistant", "text":
          "⚠ INVALID_ARGUMENT (code 400): parameters.properties[labels].items: missing field."}))
    print(json.dumps({"type": "result", "status": "ok"}))
    sys.exit(0)
usage = {"input_tokens": 140, "output_tokens": 9, "cached_input_tokens": 120, "reasoning_output_tokens": 2}
model = (os.environ.get("FIXTURE_MODEL")
         or ("deepseek-v4-pro" if os.environ.get("MESH_RUNNER_NEUROHUB_ACCOUNT") == "deepseek/neurohub" else "qwen4-max"))
receipt = {"type": "model_call", "request_id": "call-1", "model": model,
           "usage": usage, "cost_usd": 0.0015}
print(json.dumps(receipt))
print(json.dumps(receipt))
if status in ("post_delivery_unknown", "renew_conflict"):
    if os.environ.get("FIXTURE_FINISH_REVIEW"):
        row = {"kind": "review", "id": str(uuid4()), "agent_id": os.environ["MESH_RUNNER_AGENT_ID"],
               "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat()}
        (root / "outcomes.jsonl").write_text(json.dumps({"task8": os.environ["FIXTURE_TASK"][:8],
                                                         "row": row, "wait": None}) + "\n")
    if status == "renew_conflict":
        print(json.dumps({"type": "diagnostic", "stage": "transport",
                          "code": "neurohub_payment_capacity_renew_unknown",
                          "status": "delivery_unknown", "http_status": 409}))
    print(json.dumps({"type": "result", "status": "delivery_unknown"}))
    sys.exit(1)
print(json.dumps({"type": "assistant", "text": "No quota change"}))
if status == "interrupted":
    sys.exit(1)
print(json.dumps({"type": "result", "status": "ok"}))
if status == "wrong_exit":
    sys.exit(1)
'''


GATE = r'''
import os
import sys
from pathlib import Path

route, capacity, variant = map(Path, sys.argv[1:])
harness = route.read_text()
case = variant.read_text()
phase = os.environ["MESH_RUNNER_PHASE"]
if phase == "end":
    with (route.parent / "releases").open("a") as out:
        out.write(os.environ.get("MESH_RUNNER_GATE_RES_PROFILE", "") + "\n")
    print("RELEASE_CONFIRMED=1")
    sys.exit(0)
ordinary = route.parent / "ordinary-card"
if ordinary.exists() and ordinary.read_text() == os.environ.get("MESH_RUNNER_TASK"):
    sys.exit(0)
if harness == "deepseek" and not capacity.exists():
    print("ACCOUNT_CAPACITY_READY=0")
    sys.exit(0)
print("ACCOUNT_CAPACITY_READY=1")
if case == "bare_ack":
    sys.exit(0)
if phase == "reserve":
    print("RES_ID=5684a97d-e226-4146-a109-b5159b5ca4c3")
    actual_profile = (
        case.removeprefix("pi:") + "/api"
        if harness == "pi" and case.startswith("pi:")
        else harness + "/neurohub/api"
    )
    profile = "grok/neurohub/api" if case == "wrong_profile" else actual_profile
    print("RES_PROFILE=" + profile)
    if profile == "neurohub/gemini/api":
        print("RES_SPEND_HEAD=" + ("a" * 40 if os.environ["MESH_RUNNER_MODE"] == "review" else "-"))
        if not (route.parent / "old-spend-gate").exists():
            print("RES_SPEND_PROTOCOL=2")
    print("RES_TASK_ROUTE_GENERATION=" + ("1234.5" if harness == "qwen" else "1234.6"))
    print("RES_TASK_ROUTE=" + ("grok/neurohub/api" if case == "wrong_task_route" else profile))
    print("RES_BACKEND=" + ("local" if case == "local" else "server"))
    if case == "stale":
        print("RES_CONSUMED=1")
        print("RES_ADMITTED=1")
        print("RES_GENERATION=1")
elif phase == "admit" and case != "stale":
    print("RES_CONSUMED=1")
    print("RES_ADMITTED=1")
    expected = os.environ["MESH_RUNNER_CHECKOUT_GENERATION"]
    print("RES_GENERATION=" + (str(int(expected) + 1) if case == "wrong_generation" else expected))
    if case.startswith("switch:"):
        variant.write_text(case.removeprefix("switch:"))
'''


class NeuroHubDelivery(Bench):
    def setUp(self):
        super().setUp()
        self.ordinary_adapter, self.ordinary_env = self.adapter, dict(self.agent.env)
        self.agent.harness = "qwen"
        self.configured_repos = list(self.agent.repos)
        self.agent.repos = []
        self.agent.api_optin = True
        self.agent.args = ["--model", "requested-alias"]
        card = task(995, cat="in_progress")
        self.agent.inline_env = {
            neurohub.ACCOUNT_VAR: "qwen/neurohub",
            neurohub.PILOT_VAR: "1",
            neurohub.ROUTE_GENERATION_VAR: "1234.5",
            "FIXTURE_ROOT": str(self.root),
            "FIXTURE_TASK": card["id"],
            "FIXTURE_LANE": self.agent.name,
            "MESH_RUNNER_TASK": card["id"],
            "MESH_RUNNER_LANE": self.agent.name,
        }
        self.agent.env = dict(self.agent.inline_env)
        self.cfg.spend_report_turn_fields = True
        native = self.root / "mesh-neurohub-qwen"
        native.write_text(f"#!{sys.executable}\n{WRAPPER}")
        native.chmod(0o700)
        self.agent.binary = str(native)
        self.route = self.root / "route"
        self.route.write_text("qwen")
        self.capacity = self.root / "admit"
        self.gate_variant = self.root / "gate-variant"
        self.gate_variant.write_text("valid")
        gate = self.root / "gate.py"
        gate.write_text(GATE)
        command = [sys.executable, str(gate), str(self.route), str(self.capacity), str(self.gate_variant)]
        self.agent.start_gate_command = command
        self.agent.turn_end_command = command
        self.adapter = make_adapter(self.agent)
        self.mesh = FakeMesh([card])  # mock: external boundary — Mesh API receives actual Runner reports
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.a = self.r.store.create(self.agent.name, card["id"], self.agent.harness)
        self.r.store.update(self.a, state="ready", wake_text="Exact pending wake.")

    def current(self):
        return self.r.store.get(self.a.id)

    def run_turn(self, status="ok"):
        self.agent.inline_env["FIXTURE_STATUS"] = status
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual(a.state, "running", a.note)
        self.assertEqual(self.r.procs[a.id].wait(timeout=10), 0)
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        code = interactive.read_delivery(directory, a.id)["returncode"]
        self.r.settle_finished()
        return code, self.current()

    def pi_probe_runner(self, *cards):
        self.agent.harness = "pi"
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/claude")
        self.agent.inline_env.update({
            neurohub.ACCOUNT_VAR: "neurohub/claude",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
        })
        self.mesh.tasks.update({card["id"]: card for card in cards})
        self.adapter = make_adapter(self.agent)
        runner = self.runner(self.mesh)
        self.addCleanup(runner.store.db.close)
        runner.refresh_me()

        opened = datetime(2026, 12, 15, 16, 21, tzinfo=timezone.utc)
        now = opened + timedelta(minutes=start_hold.PROBE_MINUTES + 1)
        self.enterContext(patch.object(start_hold, "_now", side_effect=lambda at=None: at or now))
        fp = runner._start_fingerprint("pi", cards[0]["id"])
        start_hold.observe(runner.store, "pi", "one", "first", fp, "native CLI failed", now=opened)
        held, _ = start_hold.observe(runner.store, "pi", "two", "second", fp, "native CLI failed", now=opened)
        return runner, held

    def test_pi_probe_survives_checkout_fence_and_pre_exec_failures(self):
        first, second, exec_failure, output_failure, pipe_failure, healthy = (
            task(n, cat="in_progress") for n in range(1017, 1023)
        )
        runner, held = self.pi_probe_runner(first, second, exec_failure, output_failure, pipe_failure, healthy)

        self.agent.inline_env.update(FIXTURE_TASK=first["id"], MESH_RUNNER_TASK=first["id"])
        with patch.object(runner, "_publish_fence", return_value=False) as fence:
            self.assertFalse(runner._start_one(first))
        fence.assert_called_once()
        self.assertFalse(runner.procs)
        self.assertTrue(start_hold.probe_available(runner.store, "pi", held))

        self.agent.inline_env.update(FIXTURE_TASK=second["id"], MESH_RUNNER_TASK=second["id"])
        with patch.object(self.adapter, "spawn", side_effect=LaunchProbeDenied("fixture-denial")) as spawn:
            self.assertFalse(runner._start_one(second))
        spawn.assert_called_once()
        self.assertFalse(runner.procs)
        self.assertTrue(start_hold.probe_available(runner.store, "pi", held))

        native = Path(self.agent.binary)
        original_script = native.read_bytes()
        spawn_real = self.adapter.spawn

        def spawn_with_missing_interpreter(launch, log_path):
            # Lose the interpreter after the Runner's readiness check.
            native.write_text(f"#!{self.root / 'absent-python'}\n")
            try:
                return spawn_real(launch, log_path)
            finally:
                native.write_bytes(original_script)

        self.agent.inline_env.update(FIXTURE_TASK=exec_failure["id"], MESH_RUNNER_TASK=exec_failure["id"])
        with patch.object(self.adapter, "spawn", side_effect=spawn_with_missing_interpreter):
            self.assertFalse(runner._start_one(exec_failure))
        failed, = runner.store.on_task(exec_failure["id"])
        self.assertIn(
            ("launch_readiness_held", f"exec-denied:intended-exec-failed:{errno.ENOENT}"),
            [(kind, detail) for _, kind, detail in runner.store.events(failed.id)],
        )
        self.assertFalse(runner.procs)
        self.assertTrue(start_hold.probe_available(runner.store, "pi", held))

        def spawn_with_unwritable_stderr(launch, log_path):
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_path.with_suffix(".stderr").mkdir()
            return spawn_real(launch, log_path)

        self.agent.inline_env.update(FIXTURE_TASK=output_failure["id"], MESH_RUNNER_TASK=output_failure["id"])
        with patch.object(self.adapter, "spawn", side_effect=spawn_with_unwritable_stderr):
            with self.assertRaises(IsADirectoryError):
                runner._start_one(output_failure)
        self.assertFalse(runner.procs)
        self.assertTrue(start_hold.probe_available(runner.store, "pi", held))

        popen = subprocess.Popen

        def spawn_without_stdin_pipe(argv, *args, **kwargs):
            if any(Path(arg).name == "spawn_gate.py" for arg in argv):
                # Exercise Popen's own pipe setup after Adapter.spawn has prepared its resources.
                with patch.object(os, "pipe", side_effect=OSError(errno.EMFILE, "fixture stdin pipe failure")):
                    return popen(argv, *args, **kwargs)
            return popen(argv, *args, **kwargs)

        self.agent.inline_env.update(FIXTURE_TASK=pipe_failure["id"], MESH_RUNNER_TASK=pipe_failure["id"])
        with patch.object(subprocess, "Popen", side_effect=spawn_without_stdin_pipe):
            with self.assertRaisesRegex(OSError, "fixture stdin pipe failure"):
                runner._start_one(pipe_failure)
        self.assertFalse(runner.procs)

        self.assert_pi_probe_starts_on_other_lane(healthy, held)

    def assert_pi_probe_starts_on_other_lane(self, healthy, held):
        second_agent = replace(self.agent, name="second-lane", inline_env={
            **self.agent.inline_env,
            "FIXTURE_TASK": healthy["id"], "MESH_RUNNER_TASK": healthy["id"],
            "FIXTURE_LANE": "second-lane", "MESH_RUNNER_LANE": "second-lane",
        })
        other_runner = AgentRunner(self.cfg, second_agent, Store(self.root / "state" / "r.sqlite"),
                                   mesh=FakeMesh([healthy]), adapter=make_adapter(second_agent))
        self._runners.append(other_runner)
        self.addCleanup(other_runner.store.db.close)
        other_runner.refresh_me()
        self.assertTrue(start_hold.probe_available(other_runner.store, "pi", held))
        self.assertTrue(other_runner._start_one(healthy), other_runner.store.on_task(healthy["id"]))
        launched, = other_runner.store.on_task(healthy["id"])
        self.assertEqual(other_runner.procs[launched.id].wait(timeout=10), 0)
        self.assertIn("start_hold_probe", [kind for _, kind, _ in other_runner.store.events(launched.id)])
        self.assertFalse(start_hold.probe_available(other_runner.store, "pi", held))

    def test_pi_probe_returns_after_confirmed_native_popen_resource_error(self):
        self.assert_pi_probe_returns_after_gate_resource_error(
            "native-popen", "native-exec-error", "native-start-failed",
        )

    def test_pi_probe_returns_after_confirmed_native_stdin_setup_error(self):
        self.assert_pi_probe_returns_after_gate_resource_error(
            "native-stdin", "received", "native-prepare-failed",
        )

    def assert_pi_probe_returns_after_gate_resource_error(self, operation, phase, reason):
        first, healthy = (task(n, cat="in_progress") for n in (1025, 1026))
        runner, held = self.pi_probe_runner(first, healthy)
        self.agent.inline_env.update(FIXTURE_TASK=first["id"], MESH_RUNNER_TASK=first["id"])
        with self.gate_with_resource_error(operation):
            self.assertFalse(runner._start_one(first))
        attempt, = runner.store.on_task(first["id"])
        journal = interactive.read_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), attempt.id)
        self.assertEqual(journal["phase"], phase)
        if phase == "native-exec-error":
            self.assertEqual(journal["errno"], errno.EMFILE)
        events = [(kind, detail) for _, kind, detail in runner.store.events(attempt.id)]
        self.assertIn(("launch_probe_denied", f"{reason}:{errno.EMFILE}"), events)
        self.assertNotIn("launch_readiness_held", [kind for kind, _ in events])
        self.assertFalse(runner.procs)
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assert_pi_probe_starts_on_other_lane(healthy, held)

    def gate_with_resource_error(self, operation):
        shim = self.root / "gate_with_native_fd_limit.py"
        shim.write_text('''\
import os
import resource
import subprocess
import sys
import tempfile
from pathlib import Path

gate = sys.argv.pop(1)
operation = sys.argv.pop(1)
sys.path.insert(0, str(Path(gate).parent.parent))
from mesh_runner import spawn_gate

def at_fd_limit(func):
    def run(*args, **kwargs):
        limit = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (3, limit[1]))
        try:
            return func(*args, **kwargs)
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, limit)
    return run

if operation == "native-popen":
    subprocess.Popen = at_fd_limit(subprocess.Popen)
elif operation == "native-stdin":
    tempfile.gettempdir()  # Resolve the temp directory before exhausting file descriptors.
    tempfile.TemporaryFile = at_fd_limit(tempfile.TemporaryFile)
elif operation == "native-confirmation":
    write_delivery = spawn_gate.write_delivery
    def write_journal(directory, key, data):
        if data["phase"] == "native-exec-confirmed":
            os.wait()  # Let the native child complete before failing the confirmation.
            return at_fd_limit(write_delivery)(directory, key, data)
        return write_delivery(directory, key, data)
    spawn_gate.write_delivery = write_journal
raise SystemExit(spawn_gate.main([gate, *sys.argv[1:]]))
''')
        popen = subprocess.Popen

        def spawn_with_limited_gate(argv, *args, **kwargs):
            if len(argv) > 1 and Path(argv[1]).name == "spawn_gate.py":
                argv = [argv[0], str(shim), argv[1], operation, *argv[2:]]
            return popen(argv, *args, **kwargs)

        return patch.object(subprocess, "Popen", side_effect=spawn_with_limited_gate)

    def test_pi_probe_stays_claimed_when_supervisor_cannot_record_native_exec(self):
        card = task(1027, cat="in_progress")
        runner, held = self.pi_probe_runner(card)
        self.agent.inline_env.update(FIXTURE_TASK=card["id"], MESH_RUNNER_TASK=card["id"])
        with self.gate_with_resource_error("native-confirmation"):
            with self.assertRaisesRegex(RuntimeError, "native-exec-handoff-unconfirmed"):
                runner._start_one(card)
        attempt, = runner.store.on_task(card["id"])
        self.assertEqual(runner.procs[attempt.id].wait(timeout=10), 1)
        self.assertTrue((self.root / "sessions.jsonl").exists())
        self.assertFalse(start_hold.probe_available(runner.store, "pi", held))

    def test_pi_probe_stays_claimed_when_exec_handoff_is_unconfirmed(self):
        card = task(1022, cat="in_progress")
        runner, held = self.pi_probe_runner(card)
        self.agent.inline_env.update(FIXTURE_TASK=card["id"], MESH_RUNNER_TASK=card["id"])
        read_status = adapters_base._read_status_line

        def lose_exec_confirmation(fd):
            self.assertEqual(json.loads(read_status(fd)), {"exec_confirmed": True})
            return b""

        with patch.object(adapters_base, "_read_status_line", side_effect=lose_exec_confirmation):
            with self.assertRaisesRegex(RuntimeError, "native-exec-handoff-unconfirmed"):
                runner._start_one(card)
        launched, = runner.store.on_task(card["id"])
        self.assertEqual(runner.procs[launched.id].wait(timeout=10), 0)
        self.assertFalse(start_hold.probe_available(runner.store, "pi", held))

    def test_pi_probe_survives_stdin_feeder_start_failure(self):
        card = task(1023, cat="in_progress")
        runner, held = self.pi_probe_runner(card)
        self.agent.inline_env.update(FIXTURE_TASK=card["id"], MESH_RUNNER_TASK=card["id"])
        start_thread = threading.Thread.start

        def fail_feeder(thread):
            if thread.name == "adapter-stdin":
                raise RuntimeError("fixture feeder start failure")
            return start_thread(thread)

        with patch.object(threading.Thread, "start", fail_feeder):
            with self.assertRaisesRegex(RuntimeError, "fixture feeder start failure"):
                runner._start_one(card)
        attempt, = runner.store.on_task(card["id"])
        self.assertIsNotNone(runner.procs[attempt.id].poll())
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertTrue(start_hold.probe_available(runner.store, "pi", held))

    def test_pi_does_not_send_prompt_after_losing_probe_to_another_lane(self):
        card = task(1024, cat="in_progress")
        runner, held = self.pi_probe_runner(card)
        self.agent.inline_env.update(FIXTURE_TASK=card["id"], MESH_RUNNER_TASK=card["id"])
        spawn_real = self.adapter.spawn

        other_store = Store(self.root / "state" / "r.sqlite")
        with closing(other_store.db):
            def spawn_after_other_claim(launch, log_path):
                # Another lane wins after the early preview but before our actual claim.
                self.assertTrue(start_hold.probe(other_store, "pi", held))
                return spawn_real(launch, log_path)

            with patch.object(self.adapter, "spawn", side_effect=spawn_after_other_claim):
                self.assertFalse(runner._start_one(card))

        attempt, = runner.store.on_task(card["id"])
        self.assertEqual((attempt.state, attempt.turns, attempt.pid), ("aborted", 0, 0))
        self.assertIn(("launch_probe_denied", "harness-start-held"),
                      [(kind, detail) for _, kind, detail in runner.store.events(attempt.id)])
        self.assertFalse(runner.procs)
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(start_hold.probe_available(runner.store, "pi", held))

    def test_start_resume_and_two_turn_costs(self):
        code, initial = self.run_turn()
        self.assertEqual((code, initial.state, initial.turns), (0, "ready", 1))
        code, resumed = self.run_turn()
        self.assertEqual((code, resumed.state, resumed.turns), (0, "completed", 2))
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual([(x["session"], x["resume"]) for x in launches],
                         [(initial.session_id, False), (initial.session_id, True)])
        self.assertNotEqual(launches[0]["caller_turn"], launches[1]["caller_turn"])
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        self.assertEqual(launches[1]["caller_turn"], interactive.read_delivery(directory, self.a.id)["token"])
        self.assertEqual(self.mesh.report_ids, [f"{self.a.id}:1", f"{self.a.id}:2"])
        for report, turn in zip(self.mesh.reports, self.mesh.report_turns, strict=True):
            self.assertEqual((report["in"], report["out"], report["model"], report["cost"]),
                             (140, 9, "qwen4-max", 0.0015))
            self.assertEqual((turn["provider"], turn["account_ref"], turn["billing_mode"], turn["cache_read"]),
                             ("alibaba", "qwen/neurohub", "api", 120))

    def test_rate_limit_preserves_exact_input_and_retry_uses_new_log(self):
        code, failed = self.run_turn(status="rate_limit")
        self.assertEqual((code, failed.state, failed.turns), (1, "ready", 0))
        pending = failed.wait["interactive_prompt_intent"]
        self.assertTrue(pending["retryable"])
        self.assertTrue(pending["neurohub_retry_after"])
        self.assertFalse(self.mesh.reports)
        # Reuse the production retry path with elapsed backoff.
        self.r.store.update(failed, wait={**failed.wait, "interactive_prompt_intent":
                                {**pending, "neurohub_retry_after": 0}})
        self.r._clear_resume_hold(failed.id)
        code, retried = self.run_turn()
        self.assertEqual((code, retried.state, retried.turns), (0, "ready", 1))
        self.assertIn("-retry", Path(retried.log_path).name)
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual(len(launches), 1)
        self.assertIn(pending["prompt"], launches[0]["prompt"])

    def test_unacknowledged_delivery_does_not_erase_actual_spend(self):
        for status, expected in (("interrupted", "headless-native-result-incomplete"),
                                 ("wrong_exit", "headless-native-exit-mismatch")):
            with self.subTest(status=status):
                self.r.store.update(self.current(), state="ready", wait={})
                code, a = self.run_turn(status=status)
                self.assertEqual((code, a.state), (1, "unknown"))
                self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], expected)
        self.assertEqual([(r["in"], r["out"]) for r in self.mesh.reports], [(140, 9), (140, 9)])

    def test_typed_auth_holds_exact_account_without_consuming_turn(self):
        code, failed = self.run_turn(status="auth")
        self.assertEqual((code, failed.state, failed.turns), (1, "ready", 0))
        self.assertTrue(failed.wait["interactive_prompt_intent"]["retryable"])
        self.assertFalse(self.r._quota_admission_required(failed))
        self.assertFalse(self.mesh.reports)
        profile = self.r._auth_profile_id("qwen", self.agent.env)
        self.assertTrue(auth.held(self.r.store, profile))
        self.assertEqual(auth.account(self.r.store, profile), "qwen/neurohub")

    def test_missing_session_starts_fresh_with_exact_pending_input(self):
        _, initial = self.run_turn()
        code, missing = self.run_turn(status="session_missing")
        self.assertEqual((code, missing.state, missing.turns), (1, "ready", 1))
        pending = missing.wait["interactive_prompt_intent"]
        self.assertTrue(pending["retryable"])
        code, restarted = self.run_turn()
        self.assertEqual((code, restarted.turns), (0, 2))
        self.assertNotEqual(restarted.session_id, initial.session_id)
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual([(x["session"], x["resume"]) for x in launches],
                         [(initial.session_id, False), (restarted.session_id, False)])
        self.assertIn(pending["prompt"], launches[1]["prompt"])

    def test_alt_harness_quota_switch_waits_for_new_capacity_and_keeps_exact_prompt(self):
        native = self.agent.binary
        self.agent.harness = "codex"
        self.agent.binary = ""
        self.agent.alt = {
            "deepseek": {"binary": native, "args": ["--model", "deepseek-v4-pro"]},
            "qwen": {"binary": native, "args": ["--model", "qwen4-max"]},
        }
        self.agent.inline_env = {k: v for k, v in self.agent.inline_env.items() if k.startswith("FIXTURE_")}
        route = self.route
        env_hook = self.root / "env.py"
        env_hook.write_text(
            "import os, sys\nfrom pathlib import Path\n"
            "assert os.environ['MESH_RUNNER_TASK'] == sys.argv[2]\n"
            "harness = Path(sys.argv[1]).read_text()\n"
            "print('MESH_RUNNER_HARNESS=' + harness)\n"
            "print('MESH_RUNNER_NEUROHUB_ACCOUNT=' + harness + '/neurohub')\n"
            "print('MESH_RUNNER_NEUROHUB_PILOT=1')\n"
            "print('MESH_RUNNER_TASK=' + os.environ['MESH_RUNNER_TASK'])\n"
            "print('MESH_RUNNER_LANE=' + os.environ['MESH_RUNNER_LANE'])\n"
            "print('MESH_RUNNER_NEUROHUB_ROUTE_GENERATION=' + ('1234.5' if harness == 'qwen' else '1234.6'))\n"
            "print('FIXTURE_STATUS=' + ('quota' if harness == 'qwen' else 'ok'))\n")
        on_limit = self.root / "limit.py"
        on_limit.write_text(
            "import os, sys\nfrom pathlib import Path\n"
            "assert os.environ['MESH_RUNNER_TASK'] == sys.argv[2]\n"
            "assert os.environ['MESH_RUNNER_LIMIT_SOURCE'] == 'neurohub_quota'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ACCOUNT'] == 'qwen/neurohub'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ATTEMPT'] == sys.argv[3]\n"
            "assert os.environ['MESH_RUNNER_LIMIT_TURN'] == '1'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ROUTE_GENERATION'] == '1234.5'\n"
            "Path(sys.argv[1]).write_text('deepseek')\n")
        self.agent.env_command = [sys.executable, str(env_hook), str(route), self.a.task_id]
        self.agent.on_limit_command = [sys.executable, str(on_limit), str(route), self.a.task_id, self.a.id]
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.r.store.update(self.current(), harness="codex")
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual((a.state, a.harness), ("running", "qwen"))
        self.r.procs[a.id].wait(timeout=10)
        self.r.settle_finished()
        refused = self.current()
        self.assertEqual((refused.state, refused.turns, route.read_text()), ("ready", 0, "deepseek"))
        self.assertTrue(self.r._quota_admission_required(refused))
        pending = refused.wait["interactive_prompt_intent"]["prompt"]
        self.r._resume_one(refused)
        self.assertEqual(self.current().state, "ready")
        self.assertIn("account capacity admission", self.r._resume_hold_reason[refused.id])
        self.assertFalse(self.mesh.reports)
        self.r._clear_resume_hold(refused.id)
        self.capacity.touch()
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual((a.state, a.harness), ("running", "deepseek"))
        self.r.procs[a.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(self.current().harness, "deepseek")
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual(self.mesh.reports[0]["model"], "deepseek-v4-pro")
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "deepseek/neurohub")
        launched = json.loads((self.root / "sessions.jsonl").read_text())
        self.assertIn(pending, launched["prompt"])

    def test_upstream_delivery_unknown_preserves_input_without_automatic_retry(self):
        code, a = self.run_turn(status="delivery_unknown")
        self.assertEqual((code, a.state), (1, "unknown"))
        pending = a.wait["interactive_prompt_intent"]
        self.assertEqual(pending["resolution"], "headless-native-delivery-unknown")
        self.assertFalse(pending.get("retryable"))
        self.assertFalse(self.mesh.reports)
        expired = time.time() - (UNKNOWN_QUIET_MINUTES + 5) * 60
        evidence = delivery_requests.evidence(self.cfg.state_dir, a)
        self.r.store.mark(self.agent.name, a.task_id, f"unknown_quiet:{a.id}",
                          json.dumps({"evidence": evidence, "since": expired}))
        self.r.settle_finished()
        self.assertEqual(self.current().state, "unknown")
        self.assertEqual(self.current().wait["interactive_prompt_intent"], pending)
        Path(a.log_path).write_text("")
        self.r.settle_finished()
        self.assertEqual(self.current().wait["interactive_prompt_intent"], pending)
        comments = [c["body"] for c in self.mesh.comment_log[a.task_id]]
        self.assertTrue(any("delivery evidence or operator resolution" in c for c in comments))

        self.agent.harness = "claude"
        self.agent.repos = self.configured_repos
        self.agent.start_gate_command = self.agent.turn_end_command = []
        self.agent.inline_env = self.ordinary_env
        self.adapter = self.ordinary_adapter
        restarted = self.runner(self.mesh)
        restarted.tick()
        still_held, = restarted.store.on_task(a.task_id)
        self.assertEqual((still_held.id, still_held.state, still_held.wait["interactive_prompt_intent"]),
                         (a.id, "unknown", pending))
        self.assertEqual(restarted.procs, {})

    def test_nonscoped_route_never_spawns_native(self):
        self.agent.inline_env.pop(neurohub.PILOT_VAR)
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual(a.state, "ready", a.note)
        self.assertIn("scoped pilot route", a.note)
        self.assertFalse((self.root / "sessions.jsonl").exists())

    def test_first_start_uses_fresh_admit_and_writer_bound_task(self):
        self.r.store.update(self.current(), state="aborted")
        card = self.mesh.tasks[self.a.task_id]
        self.assertTrue(self.r._start_one(card))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((started.task_id, started.harness, started.workspaces), (card["id"], "qwen", []))
        self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0, Path(started.log_path).read_text())
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "qwen/neurohub")

    def test_spawn_passes_exact_parent_payment_fence(self):
        self.run_turn()
        record = json.loads((self.root / "sessions.jsonl").read_text().splitlines()[0])
        evidence = record['payment_env']
        self.assertEqual(evidence['MESH_RUNNER_GATE_RES_PROFILE'], 'qwen/neurohub/api')
        self.assertEqual(evidence['MESH_RUNNER_GATE_RES_BACKEND'], 'server')
        self.assertEqual(evidence['MESH_RUNNER_GATE_RES_CONSUMED'], '1')
        self.assertEqual(evidence['MESH_RUNNER_GATE_RES_TASK_ROUTE_GENERATION'], '1234.5')
        self.assertEqual(evidence['MESH_RUNNER_AGENT_ID'], self.r.agent_id)
        self.assertEqual(evidence['MESH_RUNNER_ATTEMPT'], self.a.id)
        context = json.loads(evidence['MESH_RUNNER_NEUROHUB_PAYMENT_CONTEXT'])
        self.assertEqual(context['task_id'], self.a.task_id)
        self.assertEqual(context['project_id'], 'p1')
        self.assertEqual(context['vcs'], [])

    def repo_lane(self):
        self.agent.repos = self.configured_repos
        self.agent.inline_env.update(MESH_RUNNER_TASK=self.a.task_id, MESH_RUNNER_LANE=self.agent.name)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()

    def working_repo_lane(self):
        self.agent.neurohub_work_tasks = True
        self.agent.inline_env.update(MESH_RUNNER_NEUROHUB_WORK="1",
                                    MESH_RUNNER_NEUROHUB_ROLE_CONTEXT='{"synthetic_role":true}')
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")

    def configure_repos(self, count):
        for i in range(1, count):
            root = self.root / f"repo-{i}"
            root.mkdir()
            self.configured_repos.append(replace(self.configured_repos[0], name=root.name, base=make_repo(root)))

    def multi_repo_review(self, count):
        self.enterContext(patch.object(fakes, "AGENT_ID", str(uuid4())))
        card = self.mesh.tasks[self.a.task_id]
        card.update(task(995, cat="review"), _mode="review")
        self.agent.harness = "pi"
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/gemini")
        self.agent.inline_env.update({
            neurohub.ACCOUNT_VAR: "neurohub/gemini",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            "FIXTURE_MODEL": "gemini-4-neon",
            "FIXTURE_EXPECT_READ_ONLY": "1",
        })
        self.adapter = make_adapter(self.agent)
        self.configure_repos(count)
        self.working_repo_lane()
        return card

    def test_pi_review_at_workspace_limit(self):
        card = self.multi_repo_review(16)
        self.assertTrue(self.r._start_one(card), self.r.store.on_task(card["id"]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0)
        record = json.loads((self.root / "sessions.jsonl").read_text())
        scope = json.loads(record["scope"])
        self.assertTrue(record["read_only"])
        self.assertEqual(record["dirs"], scope["workspaces"])
        self.assertEqual(len(record["dirs"]), 16)
        self.assertEqual(scope["git_scopes"], [self.r.pool.native_scope(started.id, p) for p in started.workspaces])

    def assert_workspace_hold(self, attempt, count):
        current = self.r.store.get(attempt.id)
        self.assertEqual((current.state, current.turns, current.no_outcome), ("ready", 0, 0))
        self.assertTrue(current.note.startswith(neurohub_work.NEUROHUB_ENV_HOLD))
        self.assertIn(f"{count} workspaces", current.note)
        self.assertIn("limit 16", current.note)
        self.assertFalse(current.checkout.get("token"))
        self.assertFalse(self.r._neurohub_admits)
        self.assertFalse(self.r.procs)
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(self.mesh.reports)
        self.assertEqual(self.r.store.review_starts_today(self.agent.name, current.task_id), 0)
        self.assertFalse(any("RUNNER GAVE UP" in c["body"] for c in self.mesh.comments(current.task_id)))

    def test_pi_review_over_workspace_limit(self):
        card = self.multi_repo_review(17)
        self.assertFalse(self.r._start_one(card), "Pi launched with 17 workspaces")
        held, = self.r.store.by_state(self.agent.name, ("ready",))
        for retry in range(3):
            if retry:
                self.r._clear_resume_hold(held.id)
                self.r._resume_one(self.r.store.get(held.id))
            self.assert_workspace_hold(held, 17)
            self.assertFalse(self.r.pool.leased_to(held.id))

    def test_pi_review_resume_checks_scope_before_pool_capacity(self):
        self.configured_repos[0] = replace(self.configured_repos[0], max_slots=1)
        card = self.multi_repo_review(17)
        self.assertFalse(self.r._start_one(card))
        held, = self.r.store.by_state(self.agent.name, ("ready",))
        other = self.r.store.create(self.agent.name, task(996)["id"], "claude")
        self.r.store.update(other, state="waiting")
        busy = self.configured_repos[0].name
        path = self.r.pool.lease(other.id, busy)
        self.assertTrue(self.r.pool.full(busy))
        targets = {repo.name for repo in self.configured_repos}
        with patch.object(checkout_scope.Scope, "targets", return_value=targets):
            for _ in range(2):
                self.r._clear_resume_hold(held.id)
                self.r._resume_one(self.r.store.get(held.id))
                self.assertIn("requires 17 workspaces, bridge limit 16", self.r._resume_hold_reason[held.id])
                self.assert_workspace_hold(held, 17)
            targets.remove(self.configured_repos[-1].name)
            self.r._clear_resume_hold(held.id)
            self.r._resume_one(self.r.store.get(held.id))
            self.assertEqual(self.r._resume_hold_reason[held.id], "no free worktree")
        self.assertEqual(self.r.pool.leased_to(other.id), [str(path)])
        self.assertFalse(self.r.pool.leased_to(held.id))

    def test_pi_review_resume_preserves_existing_lease_when_scope_grows_to_24(self):
        card = self.multi_repo_review(24)
        held = self.r.store.create(self.agent.name, card["id"], "pi", mode="review")
        path = str(self.r.pool.lease(held.id, self.configured_repos[0].name))
        self.r.store.update(held, state="ready", workspaces=[path], wake_text="Resume review.")
        self.r.store.mark(held.agent, held.task_id, f"neurohub_work_rule:{held.id}", "1")
        for _ in range(2):
            self.r._clear_resume_hold(held.id)
            self.r._resume_one(self.r.store.get(held.id))
            self.assert_workspace_hold(held, 24)
            self.assertEqual(self.r.pool.leased_to(held.id), [path])

    def test_ordinary_route_keeps_all_24_workspaces(self):
        self.configure_repos(24)
        card = self.mesh.tasks[self.a.task_id]
        (self.root / "ordinary-card").write_text(card["id"])
        self.agent.harness = "claude"
        self.agent.inline_env = self.ordinary_env
        self.adapter = self.ordinary_adapter
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        self.assertTrue(self.r._start_one(card), self.r.store.on_task(card["id"]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0)
        self.assertEqual(started.harness, "claude")
        self.assertEqual({Path(p).parent.name for p in started.workspaces}, {r.name for r in self.configured_repos})
        self.assertCountEqual(self.r.pool.leased_to(started.id), started.workspaces)

    def test_working_start_passes_only_writer_issued_git_scope(self):
        self.working_repo_lane()
        self.assertTrue(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.r.procs[started.id].wait(timeout=10)
        record = json.loads((self.root / "sessions.jsonl").read_text().splitlines()[0])
        scope = json.loads(record['scope'])
        self.assertEqual(record['dirs'], scope['workspaces'])
        self.assertEqual(len(record['dirs']), 1)
        self.assertNotIn(str(self.agent.profile_dir), record['dirs'])
        self.assertEqual(scope['git_scopes'], [self.r.pool.native_scope(started.id, started.workspaces[0])])
        self.assertEqual(scope['task_id'], started.task_id)
        self.assertEqual(scope['attempt_id'], started.id)
        self.assertEqual(scope['checkout_generation'], str(started.checkout['generation']))
        self.assertEqual(scope['checkout_request'], started.checkout['request_id'])
        self.assertEqual(scope['checkout_session'], started.checkout['session_id'])
        self.assertEqual(scope['lane'], self.agent.name)
        self.assertFalse(scope['read_only'])
        self.assertTrue(record['role_context'])

    def test_working_marker_cannot_bypass_disabled_runner_rule(self):
        self.working_repo_lane()
        self.agent.neurohub_work_tasks = False
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertFalse((self.root / "sessions.jsonl").exists())

    def test_working_intake_evidence_allows_vcs_but_preserves_legacy(self):
        self.agent.neurohub_work_tasks = True
        self.mesh.tasks[self.a.task_id]['labels'] = ['kind:code']
        self.mesh.links = {self.a.task_id: [{'link_type': 'pr', 'url': 'https://forge.example/a/1'}]}
        key = 'MESH_RUNNER_NEUROHUB_WORK_ELIGIBLE'
        self.assertEqual(self.r._hook_env(self.a.task_id, 'work', 'reserve').get(key), '1')
        self.r.store.update(self.current(), turns=1)
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))
        self.r.store.mark(self.agent.name, self.a.task_id, 'neurohub_work_rule', self.a.id)
        self.assertEqual(self.r._hook_env(self.a.task_id, 'work', 'reserve').get(key), '1')
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'end'))

    def test_working_intake_ignores_only_unstarted_aborted_workspace_paths(self):
        self.agent.neurohub_work_tasks = True
        key = 'MESH_RUNNER_NEUROHUB_WORK_ELIGIBLE'
        cases = (
            ({'state': 'aborted'}, '1'),
            ({'state': 'aborted', 'turns': 1}, None),
            ({'state': 'aborted', 'log_path': '/tmp/pi.log'}, None),
            ({'state': 'aborted', 'source_read_at': '2026-12-16T00:00:00Z'}, None),
            ({'state': 'unknown', 'workspaces': [],
              'wait': {'interactive_prompt_intent': {'kind': 'headless'}}}, None),
            ({'state': 'ready'}, None),
        )
        for i, (fields, eligible) in enumerate(cases, 980):
            with self.subTest(fields=fields):
                card = task(i, cat='in_progress')
                self.mesh.tasks[card['id']] = card
                previous = self.r.store.create(self.agent.name, card['id'], 'pi')
                self.assertTrue(self.r.store.update(previous, **{'workspaces': ['/tmp/slot-old'], **fields}))
                self.assertEqual(self.r._hook_env(card['id'], 'work', 'reserve').get(key), eligible)

    def test_working_intake_survives_closed_review_and_own_work_while_refusing_legacy(self):
        self.agent.neurohub_work_tasks = True
        key = 'MESH_RUNNER_NEUROHUB_WORK_ELIGIBLE'
        # Prior closed review attempt by another lane must not block working intake.
        rev = self.r.store.create('reviewer-1', self.a.task_id, 'codex', mode='review')
        self.r.store.update(rev, state='completed', turns=1)
        self.assertEqual(self.r._hook_env(self.a.task_id, 'work', 'reserve').get(key), '1')
        # An open foreign attempt still blocks.
        foreign_open = self.r.store.create('other-lane', self.a.task_id, 'codex', mode='work')
        self.r.store.update(foreign_open, state='waiting')
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))
        self.r.store.update(foreign_open, state='completed')
        # Simulate an earlier neurohub_work_rule attempt that finished review and returned as a new attempt.
        first = self.current()
        self.r.store.update(first, turns=1, state='completed', workspaces=['/tmp/slot-old'])
        self.r.store.mark(self.agent.name, self.a.task_id, 'neurohub_work_rule', first.id)
        self.r.store.mark(self.agent.name, self.a.task_id, f'neurohub_work_rule:{first.id}', '1')
        second = self.r.store.create(self.agent.name, self.a.task_id, 'qwen', mode='work')
        self.r.store.update(second, state='ready')
        self.assertEqual(self.r._hook_env(self.a.task_id, 'work', 'reserve').get(key), '1')
        # An unmarked legacy attempt still refuses adoption once open work is closed.
        self.r.store.update(second, state='completed')
        legacy = self.r.store.create(self.agent.name, self.a.task_id, 'codex', mode='work')
        self.r.store.update(legacy, state='completed', turns=1, workspaces=['/tmp/slot-legacy'])
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))
        self.assertEqual(second.task_id, self.a.task_id)

    def test_working_intake_evidence_refuses_unreadable_or_revoked_scope(self):
        self.agent.neurohub_work_tasks = True
        key = 'MESH_RUNNER_NEUROHUB_WORK_ELIGIBLE'
        task = self.mesh.tasks[self.a.task_id]
        task['human_gate'] = True
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))
        task['human_gate'] = False
        self.mesh.links = {self.a.task_id: [{'url': 'missing type'}]}
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))
        self.mesh.links = {}
        self.agent.neurohub_work_tasks = False
        self.assertNotIn(key, self.r._hook_env(self.a.task_id, 'work', 'reserve'))

    def test_payment_context_normalizes_mesh_links_and_refuses_conflicting_alias(self):
        task = self.mesh.tasks[self.a.task_id]
        url = 'https://forge.example/a/1'
        canonical = neurohub.payment_context(task, [{'link_type': 'pr', 'url': url}])
        self.assertEqual(canonical, neurohub.payment_context(task, [{'type': 'pr', 'url': url}]))
        self.assertEqual(canonical['vcs'], [{'type': 'pr', 'url': url}])
        with self.assertRaises(ValueError):
            neurohub.payment_context(task, [{'link_type': 'pr', 'type': 'branch', 'url': url}])

    def test_working_answer_without_mesh_command_holds_and_preserves_diff(self):
        self.working_repo_lane()
        self.assertTrue(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        path = Path(self.r.pool.issue(started.id, started.workspaces[0])) / 'pending-diff.txt'
        path.write_text('preserve pending code\n')
        self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0)
        self.r.settle_finished()
        held = self.r.store.get(started.id)
        self.assertEqual(held.state, 'waiting')
        self.assertEqual(held.wait['kind'], 'neurohub-result')
        receipt = json.loads(Path(held.wait['receipt']).read_text())
        self.assertEqual(receipt['calls'][0]['request_id'], 'call-1')
        self.assertEqual(receipt['model'], 'qwen4-max')
        self.assertEqual(path.read_text(), 'preserve pending code\n')
        self.assertEqual(self.r.pool.leased_to(held.id), started.workspaces)
        self.r.tick()
        self.assertEqual(len((self.root / 'sessions.jsonl').read_text().splitlines()), 1)
        self.assertEqual(len(self.mesh.reports), 1)

    def start_working_bridge(self):
        agent_id = str(uuid4())
        self.enterContext(patch.object(fakes, "AGENT_ID", agent_id))
        card = self.mesh.tasks[self.a.task_id]
        card["assignee_id"] = agent_id
        self.agent.harness = "pi"
        self.agent.inline_env[neurohub.ACCOUNT_VAR] = "neurohub/gemini"
        self.agent.inline_env[neurohub.ROUTE_GENERATION_VAR] = "1234.6"
        self.agent.inline_env["FIXTURE_MODEL"] = "gemini-4-neon"
        self.agent.args = ["--model", "gemini-4-neon"]
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/gemini")
        self.adapter = make_adapter(self.agent)
        self.working_repo_lane()
        self.assertTrue(self.r._start_one(card), self.r.store.on_task(card["id"]))
        running, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(self.r.procs[running.id].wait(timeout=10), 0)
        return card, running

    def test_external_bridge_settles_finish_task(self):
        card, running = self.start_working_bridge()
        row, wait = fakes.turn_rows(fakes.finish(to="review"))
        fakes.OUTCOME_SINK.write_text(json.dumps({"task8": card["id"][:8], "row": row, "wait": wait}) + "\n")
        self.r.settle_finished()
        settled = self.r.store.get(running.id)
        self.assertEqual((settled.state, settled.no_outcome, settled.turns), ("completed", 0, 1))
        self.assertEqual(len(self.mesh.reports), 1)

    def test_pi_delivery_unknown_after_finish_task_releases_attempt(self):
        self.agent.inline_env["FIXTURE_STATUS"] = "renew_conflict"
        card, running = self.start_working_bridge()
        row, wait = fakes.turn_rows(fakes.finish(to="done"))
        fakes.OUTCOME_SINK.write_text(json.dumps({"task8": card["id"][:8], "row": row, "wait": wait}) + "\n")
        self.r.settle_finished()

        settled = self.r.store.get(running.id)
        self.assertEqual(self.r.cats.category(self.r._task(card["id"])), "done")
        self.assertEqual(settled.state, "completed")
        self.assertNotIn("interactive_prompt_intent", settled.wait)
        self.assertFalse(any(key.startswith("unknown|") for key in getattr(self.mesh, "comment_keys", [])))
        self.assertEqual(len(self.mesh.reports), 1)

    def start_pi_review_handoff(self):
        self.agent.inline_env.update(FIXTURE_STATUS="renew_conflict", FIXTURE_FINISH_REVIEW="1")
        card, running = self.start_working_bridge()
        tid = card["id"]
        self.mesh.shows_runtime = True
        self.r.effects.publish([running])
        self.assertEqual(self.mesh.runtime[tid]["lane"], self.agent.name)
        row = json.loads(fakes.OUTCOME_SINK.read_text())["row"]
        self.assertEqual(self.mesh.category(self.mesh.task(tid)), "review")
        self.mesh.assign(tid, str(uuid4()))
        return card, running, row

    def test_pi_review_handoff_before_renew_conflict_admits_independent_review(self):
        card, running, row = self.start_pi_review_handoff()
        tid = card["id"]
        self.r.settle_finished()

        settled = self.r.store.get(running.id)
        self.assertEqual(delivery_resolution.pending_reason(self.r.store, tid), "")
        self.assertEqual(settled.state, "completed")
        self.assertFalse(settled.checkout)
        self.assertFalse(self.r.pool.leased_to(running.id))
        self.assertEqual(len((self.root / "releases").read_text().splitlines()), 1)
        journal = interactive.read_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), running.id)
        self.assertEqual(journal["phase"], "native-exited")
        self.assertEqual(journal["returncode"], 1)
        archive, _ = self.r.store.mark(self.agent.name, tid, "review_handoff_intent:" + settled.id)
        record = json.loads(archive)
        self.assertEqual(record["intent"], running.wait["interactive_prompt_intent"])
        self.assertEqual(record["receipt"], row["id"])
        self.assertEqual([d for _, k, d in self.r.store.events(running.id) if k == "outcome"], ["review"])
        self.assertNotIn(tid, self.mesh.runtime)
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual(len((self.root / "sessions.jsonl").read_text().splitlines()), 1)
        self.assertFalse(any(key.startswith("unknown|") for key in getattr(self.mesh, "comment_keys", [])))

        self.agent = replace(self.agent, name="reviewer", harness="claude", args=[],
                             env=self.ordinary_env, inline_env={}, start_gate_command=None, turn_end_command=None)
        self.adapter = fakes.FakeAdapter(self.root / "agent.py")
        self.enterContext(patch.object(fakes, "AGENT_ID", card["assignee_id"]))
        reviewer = self.runner(self.mesh)
        self.addCleanup(reviewer.store.db.close)
        reviewer.refresh_me()
        self.assertTrue(reviewer._start_one(dict(card, _mode="review")), reviewer.store.on_task(tid))
        review, = reviewer.store.by_state(self.agent.name, ("running",))
        self.assertEqual(review.mode, "review")
        reviewer.effects.publish([review])
        self.assertEqual(self.mesh.runtime[tid]["lane"], "reviewer")
        self.assertEqual(reviewer.procs[review.id].wait(timeout=10), 0)
        reviewer.settle_finished()

    def test_pi_review_handoff_recovers_after_restart_and_preserves_reviewer_state(self):
        card, running, _ = self.start_pi_review_handoff()
        tid = card["id"]
        self.mesh.typed_error = OSError("Mesh unavailable")
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(running.id).state, "unknown")
        self.assertEqual(delivery_resolution.pending_reason(self.r.store, tid), "Prompt delivery pending")
        self.mesh.typed_error = None
        self.r.store.db.close()
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        with patch.object(self.r, "_finish") as finish:
            self.r.settle_finished()
        finish.assert_called_once()
        self.assertEqual(delivery_resolution.pending_reason(self.r.store, tid), "Prompt delivery pending")
        self.r.store.db.close()
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.mesh.typed_error = OSError("Mesh unavailable")
        self.mesh.runtime[tid] = {"kind": "working", "lane": "reviewer"}
        self.r.effects.publish([self.r.store.get(running.id)])
        self.assertEqual(self.mesh.runtime[tid]["lane"], "reviewer")
        self.r.settle_finished()
        self.assertEqual(self.r.store.get(running.id).state, "completed")
        self.assertEqual(delivery_resolution.pending_reason(self.r.store, tid), "")
        self.assertEqual(self.mesh.runtime[tid]["lane"], "reviewer")
        self.assertFalse(self.r.pool.leased_to(running.id))
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual([d for _, k, d in self.r.store.events(running.id) if k == "outcome"], ["review"])
        self.assertEqual(len((self.root / "sessions.jsonl").read_text().splitlines()), 1)

    def test_pi_review_without_current_author_receipt_retains_delivery_fence(self):
        card, running, row = self.start_pi_review_handoff()
        tid = card["id"]
        fakes.OUTCOME_SINK.unlink()
        for mismatch in ({"agent_id": card["assignee_id"]}, {"created_at": running.turn_started_at},
                         {"task_id": str(uuid4())}, {"session_id": str(uuid4())}, {"turn_id": "2"},
                         {"id": ""}, {"id": " "}, {"kind": "next"}):
            with self.subTest(mismatch=mismatch):
                self.mesh.outcomes = {tid: [{**row, **mismatch}]}
                self.r.settle_finished()
                self.assertEqual(self.r.store.get(running.id).state, "unknown")
                self.assertEqual(delivery_resolution.pending_reason(self.r.store, tid), "Prompt delivery pending")

    def test_closed_card_ends_a_preexisting_pi_unknown(self):
        self.agent.inline_env["FIXTURE_STATUS"] = "renew_conflict"
        card, running = self.start_working_bridge()
        self.r.settle_finished()
        unknown = self.r.store.get(running.id)
        self.assertEqual(unknown.state, "unknown")
        self.mesh.move(card["id"], fakes.CAT_TO_STATUS["done"])

        # A restart can interrupt resource cleanup after the intent has been archived.
        with patch.object(self.r, "_finish") as finish:
            self.r.settle_finished()
        finish.assert_called_once()
        self.assertNotIn("interactive_prompt_intent", self.r.store.get(running.id).wait)
        self.r.settle_finished()

        settled = self.r.store.get(running.id)
        self.assertEqual(settled.state, "completed")
        self.assertEqual(settled.note, "card closed during uncertain NeuroHub delivery")
        self.assertNotIn("interactive_prompt_intent", settled.wait)
        archive, _ = self.r.store.mark(self.agent.name, card["id"], "closed_card_intent:" + settled.id)
        self.assertEqual(json.loads(archive)["intent"], unknown.wait["interactive_prompt_intent"])
        self.assertEqual(len(self.mesh.reports), 1)

    def test_pi_zero_token_invalid_argument_never_waits_for_acceptance(self):
        self.agent.inline_env["FIXTURE_STATUS"] = "invalid_argument"
        card, running = self.start_working_bridge()
        self.r.settle_finished()

        settled = self.r.store.get(running.id)
        self.assertEqual(settled.state, "ready")
        self.assertNotEqual(settled.wait.get("kind"), "neurohub-result")
        self.assertFalse(list(self.cfg.state_dir.glob("neurohub-result-*.json")))
        self.assertFalse(any(key.startswith("neurohub-result|") for key in getattr(self.mesh, "comment_keys", [])))

    def test_legacy_zero_token_result_wait_becomes_ready(self):
        self.agent.inline_env["FIXTURE_STATUS"] = "invalid_argument"
        card, running = self.start_working_bridge()
        old_wait = {"kind": "neurohub-result", "receipt": str(self.root / "receipt.json")}
        self.r.store.update(running, state="waiting", wait=old_wait)

        self.r._wake_one(self.r.store.get(running.id))

        ready = self.r.store.get(running.id)
        self.assertEqual(ready.state, "ready")
        self.assertIn("returned no answer", ready.wake_text)
        self.assertFalse(ready.wait)

    def test_external_bridge_settles_wait_for(self):
        card, running = self.start_working_bridge()
        target = task(996)
        self.mesh.tasks[target["id"]] = target
        row, wait = fakes.turn_rows(fakes.wait_card(target["id"]))
        fakes.OUTCOME_SINK.write_text(json.dumps({"task8": card["id"][:8], "row": row, "wait": wait}) + "\n")

        self.r.settle_finished()
        settled = self.r.store.get(running.id)
        self.assertEqual((settled.state, settled.no_outcome, settled.turns), ("waiting", 0, 1))
        detail, = [json.loads(detail) for _, event, detail in self.r.store.events(running.id)
                   if event == "outcome_source"]
        self.assertEqual(detail, {"source": "typed", "kind": "card", "harness": self.agent.harness})
        self.assertEqual(settled.wait["kind"], "card")

    def test_standing_env_drops_parent_only_working_context(self):
        incoming = {"MESH_RUNNER_NEUROHUB_WORK": "1",
                    "MESH_RUNNER_NEUROHUB_ROLE_CONTEXT": "synthetic context",
                    "MESH_RUNNER_NEUROHUB_SCOPE": "stale writer"}
        clean, _, _ = self.r._route_env(incoming)
        self.assertFalse(any(k in clean for k in incoming))

    def test_text_pilot_start_and_resume_on_repo_lane(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        self.assertTrue(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.a = started
        self.assertEqual(started.workspaces, [])
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)
        self.run_turn()
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.assertEqual(len(self.mesh.reports), 2)

    def auto_rule(self):
        self.repo_lane()
        self.agent.neurohub_text_tasks = True
        self.agent.inline_env["MESH_RUNNER_NEUROHUB_TEXT_RULE"] = "1"
        self.mesh.tasks[self.a.task_id]["labels"] = ["runner:text-only"]

    def test_auto_rule_requires_explicit_type_and_lane_optin(self):
        self.auto_rule()
        for enabled, labels in ((False, ["runner:text-only"]), (True, []),
                                (True, ["runner:text-only", "runner:workspace-required"])):
            with self.subTest(enabled=enabled, labels=labels):
                self.agent.neurohub_text_tasks = enabled
                self.mesh.tasks[self.a.task_id]["labels"] = labels
                self.r._resume_one(self.current())
                self.assertEqual(self.current().state, "ready")
                self.assertFalse((self.root / "sessions.jsonl").exists())
                self.assertEqual(self.r.pool.leased_to(self.a.id), [])
                self.r._clear_resume_hold(self.a.id)

    def test_auto_rule_context_excludes_review_unreadable_and_legacy(self):
        self.auto_rule()
        self.assertTrue(self.r._neurohub_rule_eligible(self.a.task_id))
        self.assertFalse(self.r._neurohub_rule_eligible(self.a.task_id, "review"))
        self.mesh.links = {self.a.task_id: [{"link_type": "pr"}]}
        self.assertFalse(self.r._neurohub_rule_eligible(self.a.task_id))
        self.mesh.links = {}
        self.r.store.update(self.current(), turns=1)
        self.assertFalse(self.r._neurohub_rule_eligible(self.a.task_id))

    def test_auto_rule_answer_waits_without_paid_correction(self):
        self.auto_rule()
        self.run_turn()
        accepted = self.current()
        self.assertEqual(accepted.state, "waiting")
        self.assertEqual(accepted.wait["kind"], "neurohub-result")
        receipt = json.loads(Path(accepted.wait["receipt"]).read_text())
        self.assertEqual(receipt["text"], "No quota change")
        self.assertEqual(receipt["attempt"], self.a.id)
        self.assertEqual(receipt["calls"][0]["request_id"], "call-1")
        self.assertEqual(len(receipt["calls"]), 1)
        self.assertTrue(any("No quota change" in c["body"]
                            for c in self.mesh.comment_log[self.a.task_id]))
        # A new Runner instance reads the durable wait, even after the rule is off.
        self.agent.neurohub_text_tasks = False
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        for _ in range(3):
            self.r.tick()
        self.assertEqual(len((self.root / "sessions.jsonl").read_text().splitlines()), 1)
        self.assertEqual(len(self.mesh.reports), 1)

    def test_operator_can_resume_a_paid_answer_wait(self):
        self.auto_rule()
        self.run_turn()
        waiting = self.current()
        self.assertEqual(waiting.wait.get("kind"), "neurohub-result")
        decision = op_resolve.path(self.cfg.state_dir, waiting.id)
        decision.parent.mkdir(exist_ok=True)
        decision.write_text("operator requested a follow-up\n")

        self.r._wake_one(waiting)

        ready = self.current()
        self.assertEqual(ready.state, "ready")
        self.assertIn("operator requested a follow-up", ready.wake_text)
        self.assertFalse(decision.exists())
        self.assertEqual(len(self.mesh.reports), 1)

    def test_text_pilot_refuses_required_repo_before_lease_or_native(self):
        self.repo_lane()
        self.mesh.tasks[self.a.task_id]["labels"] = ["runner:workspace-required"]
        self.r.store.update(self.current(), state="aborted")
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(any(row["state"] == "leased" for row in self.r.pool.rows()))

    def test_text_pilot_refuses_vcs_intent_and_unreadable_intent(self):
        self.repo_lane()
        # mock: external boundary — typed Mesh VCS responses, including transport failure.
        for links in ([{"link_type": "pr", "url": "https://git.invalid/g/app/-/merge_requests/1"}], None):
            with self.subTest(links=links):
                if links is None:
                    def unreadable(tid):
                        from mesh_runner.mesh import MeshError
                        raise MeshError(503, "transport unavailable")
                    self.mesh.vcs_links = unreadable
                else:
                    self.mesh.links = {self.a.task_id: links}
                self.r._resume_one(self.current())
                self.assertEqual(self.current().state, "ready")
                self.assertEqual(self.r.pool.leased_to(self.a.id), [])
                self.assertFalse((self.root / "sessions.jsonl").exists())
                self.r._clear_resume_hold(self.a.id)

    def test_text_scope_requires_exact_card_and_lane(self):
        self.repo_lane()
        for key in ("MESH_RUNNER_TASK", "MESH_RUNNER_LANE"):
            with self.subTest(key=key):
                original = self.agent.inline_env[key]
                self.agent.inline_env[key] = "other"
                self.r._resume_one(self.current())
                self.assertIn("exact-card", self.current().note)
                self.assertEqual(self.r.pool.leased_to(self.a.id), [])
                self.assertFalse((self.root / "sessions.jsonl").exists())
                self.agent.inline_env[key] = original
                self.r._clear_resume_hold(self.a.id)

    def test_text_scope_preserves_existing_git_lease(self):
        self.repo_lane()
        path = str(self.r.pool.lease(self.a.id, self.configured_repos[0].name))
        self.r.store.update(self.current(), workspaces=[path])
        self.r._resume_one(self.current())
        self.assertIn("existing repository evidence", self.current().note)
        self.assertEqual(self.r.pool.leased_to(self.a.id), [path])
        self.assertFalse((self.root / "sessions.jsonl").exists())

    def test_adapter_rejects_nonempty_pilot_scope(self):
        for method in (self.adapter.start_argv, self.adapter.resume_argv):
            argv = method("12345678-1234-1234-1234-123456789abc", self.root, [self.root])
            with self.assertRaisesRegex(ValueError, "empty repository scope"):
                self.adapter.with_runner_env(argv, {})

    def test_second_exact_card_deepseek_text_start_on_repo_lane(self):
        self.r.store.update(self.current(), state="aborted")
        card = task(994, cat="in_progress")
        self.mesh.tasks[card["id"]] = card
        self.agent.harness = "deepseek"
        self.route.write_text("deepseek")
        self.capacity.touch()
        self.agent.inline_env.update({neurohub.ACCOUNT_VAR: "deepseek/neurohub",
                                     neurohub.ROUTE_GENERATION_VAR: "1234.6",
                                     "MESH_RUNNER_TASK": card["id"],
                                     "FIXTURE_TASK": card["id"]})
        self.agent.repos = self.configured_repos
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.assertTrue(self.r._start_one(card))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(started.workspaces, [])
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(self.mesh.reports[0]["model"], "deepseek-v4-pro")
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "deepseek/neurohub")

    def test_repo_intent_refreshed_before_native_launch(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        reads = []
        # mock: external boundary — Mesh adds typed VCS intent after checkout.
        def links(tid):
            reads.append(tid)
            return [] if len(reads) < 3 else [{"link_type": "pr"}]
        self.mesh.vcs_links = links
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertGreaterEqual(len(reads), 3)
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(any(row["state"] == "leased" for row in self.r.pool.rows()))

    def test_text_pilot_starts_when_git_pool_is_full(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        for number in range(self.configured_repos[0].max_slots):
            other = self.r.store.create(self.agent.name, task(980 + number)["id"], "claude")
            self.r.store.update(other, state="waiting")
            self.r.pool.lease(other.id, self.configured_repos[0].name)
        self.assertTrue(self.r._pool_full())
        self.r.start_new(1)
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((started.task_id, started.workspaces), (self.a.task_id, []))
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)

    def test_paid_launch_requires_current_exact_server_reservation(self):
        for case in ("bare_ack", "local", "wrong_profile", "wrong_task_route", "wrong_generation", "stale"):
            with self.subTest(case=case):
                self.gate_variant.write_text(case)
                self.r._clear_resume_hold(self.a.id)
                self.r._resume_one(self.current())
                a = self.current()
                self.assertEqual((a.state, a.turns), ("ready", 0), a.note)
                if case in ("wrong_profile", "wrong_task_route"):
                    self.assertIn("the admitted route changed", a.note)
                else:
                    self.assertIn("consumed server reservation for the exact paid profile", a.note)
                self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(self.mesh.reports)

    def test_expired_pilot_releases_reserve_and_ordinary_card_can_start(self):
        self.r.store.update(self.current(), state="aborted")
        pilot = self.mesh.tasks[self.a.task_id]
        ordinary = task(996, cat="in_progress")
        self.mesh.tasks[ordinary["id"]] = ordinary
        (self.root / "ordinary-card").write_text(ordinary["id"])
        self.agent.alt = {"qwen": {"binary": self.agent.binary, "args": self.agent.args}}
        self.agent.harness = "claude"
        self.agent.repos = self.configured_repos
        self.agent.inline_env = self.ordinary_env
        self.agent.env_command = [
            sys.executable, "-c",
            "import os, sys\n"
            "if os.environ['MESH_RUNNER_TASK'] == sys.argv[1]:\n"
            "    print('TASK_ENV_HOLD=neurohub_pilot_not_admitted')\n"
            "    sys.exit(76)\n",
            pilot["id"],
        ]
        self.adapter = self.ordinary_adapter
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.assertFalse(self.r._start_one(pilot))
        held, = self.r.store.by_state(self.agent.name, ("ready",))
        self.assertEqual((held.task_id, held.turns, held.checkout), (pilot["id"], 0, {}))
        self.assertIn("the card is no longer admitted", held.note)
        self.assertEqual((self.root / "releases").read_text().splitlines(), ["qwen/neurohub/api"])
        self.assertEqual(self.r._starts_paused_until, 0.0)
        self.assertFalse(self.r._start_held)
        self.assertEqual(self.r.start_new(1), 0)
        running, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((running.task_id, running.harness), (ordinary["id"], "claude"))
        self.assertEqual(len(running.workspaces), 1)

    def test_env_hold_retires_when_pilot_flag_changes_with_same_base_harness(self):
        self.assert_pilot_hold_retires(
            "TASK_ENV_HOLD=neurohub_pilot_not_admitted", 76, "the card is no longer admitted",
        )

    def test_work_scope_hold_retires_when_pilot_flag_changes_with_same_base_harness(self):
        self.assert_pilot_hold_retires(
            "\n".join(("MESH_RUNNER_HARNESS=pi", f"{neurohub.ACCOUNT_VAR}=neurohub/gemini",
                       f"{neurohub.PILOT_VAR}=1", f"{neurohub.WORK_VAR}=1",
                       f"{neurohub.ROUTE_GENERATION_VAR}=1234.6")),
            0, "NeuroHub working scope no longer admitted",
        )

    def assert_pilot_hold_retires(self, pilot_env, exit_code, hold_reason):
        self.r.store.update(self.current(), state="aborted")
        card = self.mesh.tasks[self.a.task_id]
        pilot = self.root / "pilot-enabled"
        pilot.touch()
        self.agent.harness = "claude"
        self.agent.alt = {"pi": {"binary": self.agent.binary, "args": self.agent.args}}
        self.agent.repos = self.configured_repos
        self.agent.inline_env = self.ordinary_env
        self.agent.env_command = [
            sys.executable, "-c",
            "import pathlib, sys\n"
            "if pathlib.Path(sys.argv[1]).exists():\n"
            "    print(sys.argv[2])\n"
            "    sys.exit(int(sys.argv[3]))\n"
            "print('MESH_RUNNER_HARNESS=claude')\n",
            str(pilot), pilot_env, str(exit_code),
        ]
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/gemini")
        self.adapter = self.ordinary_adapter
        runner = self.runner(self.mesh)
        self.addCleanup(runner.store.db.close)
        runner.refresh_me()
        self.assertFalse(runner._start_one(card))
        held, = runner.store.by_state(self.agent.name, ("ready",))
        self.assertEqual((held.harness, held.turns), ("claude", 0))
        self.assertIn(hold_reason, held.note)
        self.assertEqual((self.root / "releases").read_text().splitlines(), ["neurohub/gemini/api"])

        pilot.unlink()
        (self.root / "ordinary-card").write_text(card["id"])
        runner.tick()
        self.assertEqual(runner.store.get(held.id).note, "config_drift_unsent_retired")
        running, = runner.store.by_state(self.agent.name, ("running",))
        self.assertEqual((running.task_id, running.harness), (card["id"], "claude"))
        self.assertNotEqual(running.id, held.id)

    def test_regular_env_failure_preserves_lane_pause(self):
        self.r.store.update(self.current(), state="aborted")
        self.agent.env_command = [
            sys.executable, "-c",
            "import sys; print('TASK_ENV_HOLD=neurohub_pilot_not_admitted'); sys.exit(3)",
        ]
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertEqual(self.r.store.by_state(self.agent.name, ("ready",)), [])
        self.assertGreater(self.r._starts_paused_until, time.monotonic())

    def test_paid_admit_cannot_be_used_after_the_task_route_changes(self):
        self.agent.alt = {"qwen": {"binary": self.agent.binary, "args": self.agent.args}}
        self.agent.harness = "codex"
        self.agent.binary = sys.executable
        self.adapter = make_adapter(self.agent)
        self.agent.inline_env = {k: v for k, v in self.agent.inline_env.items() if k.startswith("FIXTURE_")}
        self.agent.env_command = [
            sys.executable, "-c",
            "import pathlib, sys\n"
            "change = pathlib.Path(sys.argv[1]).read_text()\n"
            "if change == 'expired':\n"
            "    print('TASK_ENV_HOLD=neurohub_pilot_not_admitted')\n"
            "    sys.exit(76)\n"
            "if change == 'base':\n"
            "    sys.exit(0)\n"
            "print('MESH_RUNNER_HARNESS=qwen')\n"
            "print('MESH_RUNNER_NEUROHUB_ACCOUNT=qwen/neurohub')\n"
            "print('MESH_RUNNER_NEUROHUB_PILOT=1')\n"
            "print('MESH_RUNNER_NEUROHUB_ROUTE_GENERATION=' + ('1234.6' if change == 'repinned' else '1234.5'))\n",
            str(self.gate_variant),
        ]
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        for change, reason in (("expired", "the card is no longer admitted"),
                               ("base", "the admitted route changed"), ("repinned", "the admitted route changed")):
            with self.subTest(change=change):
                self.gate_variant.write_text(f"switch:{change}")
                self.r._clear_resume_hold(self.a.id)
                self.r._resume_one(self.current())
                held = self.current()
                self.assertEqual((held.state, held.turns, held.checkout), ("ready", 0, {}), held.note)
                self.assertIn(reason, held.note)
                self.assertEqual(held.wake_text, "Exact pending wake.")
                self.assertEqual(self.r._gate_of(held), {})
                self.assertEqual(self.r.procs, {})
        self.assertEqual((self.root / "releases").read_text().splitlines(), ["qwen/neurohub/api"] * 3)
        self.assertEqual(self.r._starts_paused_until, 0.0)
        self.assertFalse(self.mesh.reports)

    def test_actual_provider_observation_and_no_cross_harness_billing(self):
        env = {neurohub.ACCOUNT_VAR: "deepseek/neurohub"}
        self.assertEqual(launch_facts("deepseek", env)["provider"], "deepseek")
        self.assertEqual(launch_facts("grok", env), {})
        for harness in neurohub.PROVIDERS:
            with self.subTest(harness=harness):
                adapter = make_alt_adapter(harness, {"args": ["--model=first"]})
                argv = adapter.start_argv("12345678-1234-1234-1234-123456789abc", self.root, [])
                argv = adapter.with_model(argv, "second")
                self.assertEqual(argv[-2:], ["--model", "second"])
                self.assertEqual(launch_route(harness, argv).harness, harness)

    def test_pi_harness_routes_review_and_work_with_decoupled_providers(self):
        # Emulate the UUID returned by the real Mesh identity endpoint.
        self.enterContext(patch.object(fakes, "AGENT_ID", "192de449-076b-4eab-9294-3e84e407f8bb"))
        self.configured_repos[0] = replace(self.configured_repos[0], max_slots=6)
        from mesh_runner.config import HARNESSES as CONFIG_HARNESSES
        self.assertIn("pi", neurohub.HARNESSES)
        self.assertIn("pi", CONFIG_HARNESSES)
        self.assertIn("neurohub/claude/api", neurohub.PROFILE_REFS)
        self.assertIn("neurohub/gemini/api", neurohub.PROFILE_REFS)
        self.assertEqual(launch_facts("pi", {neurohub.ACCOUNT_VAR: "deepseek/neurohub"}), {})
        self.assertEqual(launch_facts("pi", {neurohub.ACCOUNT_VAR: "neurohub/claude"})["provider"], "anthropic")
        self.assertEqual(launch_facts("pi", {neurohub.ACCOUNT_VAR: "neurohub/gemini"})["provider"], "google")

        for idx, (acct, mode, model, want_provider, ro, status) in enumerate((
            ("neurohub/claude", "review", "claude-sonnet-5-5", "anthropic", True, "ok"),
            ("neurohub/gemini", "work", "gemini-4-neon", "google", False, "ok"),
            ("neurohub/gemini", "review", "gemini-4-neon", "google", True, "ok"),
            ("neurohub/kimi", "work", "kimi-test-fixture", "moonshot", False, "ok"),
            ("neurohub/gemini", "review", "gemini-4-neon", "google", True, "post_delivery_unknown"),
            ("neurohub/gemini", "work", "gemini-4-neon", "google", False, "old_gate"),
        )):
            with self.subTest(account=acct, mode=mode, status=status):
                (self.root / "sessions.jsonl").unlink(missing_ok=True)
                self.agent.harness = "pi"
                self.agent.binary = str(self.root / "mesh-neurohub-qwen")
                self.agent.neurohub_work_tasks = True
                self.route.write_text("pi")
                self.gate_variant.write_text(f"pi:{acct}")
                card = task(1010 + idx, cat="review" if ro else "in_progress")
                if ro:
                    card["_mode"] = "review"
                self.mesh = FakeMesh([card])
                self.agent.inline_env.update({
                    neurohub.ACCOUNT_VAR: acct,
                    neurohub.ROUTE_GENERATION_VAR: "1234.6",
                    neurohub.WORK_VAR: "1",
                    neurohub.ROLE_CONTEXT_VAR: '{"synthetic_role":true}',
                    "FIXTURE_MODEL": model,
                    "FIXTURE_STATUS": status,
                    "FIXTURE_TASK": card["id"],
                    "FIXTURE_EXPECT_READ_ONLY": "1" if ro else "0",
                    "MESH_RUNNER_TASK": card["id"],
                    "MESH_RUNNER_LANE": self.agent.name,
                })
                self.agent.repos = self.configured_repos
                self.adapter = make_adapter(self.agent)
                self.r = self.runner(self.mesh)
                self.addCleanup(self.r.store.db.close)
                self.r.store.update(self.current(), state="aborted")
                self.r.refresh_me()
                if status == "old_gate":
                    (self.root / "old-spend-gate").touch()
                    self.r._start_one(card)
                    self.assertFalse(self.r.procs)
                    attempt, = self.r.store.on_task(card["id"])
                    self.assertIn("neurohub_spend_journal_unavailable", attempt.note)
                    continue
                self.assertTrue(self.r._start_one(card), self.r.store.on_task(card["id"]))
                started, = self.r.store.by_state(self.agent.name, ("running",))
                self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0)
                self.r.settle_finished()
                rec = json.loads((self.root / "sessions.jsonl").read_text().splitlines()[0])
                scope = json.loads(rec["scope"])
                self.assertEqual(scope["read_only"], ro)
                self.assertEqual(rec["read_only"], ro)
                self.assertEqual(scope["checkout_generation"], str(started.checkout["generation"]))
                self.assertEqual(scope["checkout_request"], started.checkout["request_id"])
                self.assertEqual(scope["checkout_session"], started.checkout["session_id"])
                payment = rec["payment_env"]
                self.assertEqual(payment["MESH_RUNNER_GATE_RES_PROFILE"], f"{acct}/api")
                self.assertEqual(payment["MESH_RUNNER_GATE_RES_BACKEND"], "server")
                self.assertEqual(payment["MESH_RUNNER_GATE_RES_CONSUMED"], "1")
                self.assertEqual(payment["MESH_RUNNER_GATE_RES_GENERATION"], scope["checkout_generation"])
                if acct == "neurohub/gemini":
                    db_path = self.cfg.state_dir / "spend-attribution.sqlite"
                    self.assertEqual(rec["spend_journal"], str(db_path))
                    journal = spend_attribution.read(db_path, self.agent.name.casefold(), self.r.agent_id, card["id"])
                    turn, = journal["turns"]
                    self.assertEqual(turn["turn_id"], rec["caller_turn"])
                    self.assertEqual(turn["artifact_id"], card["id"] if ro else None)
                    self.assertEqual(turn["artifact_revision"], "a" * 40 if ro else None)
                    op, = turn["operations"]
                    self.assertTrue(op["gateway_request_id"].startswith("client:"))
                    if status == "post_delivery_unknown":
                        self.assertEqual(turn["status"], "incomplete")
                        self.assertEqual(op["status"], "pending")
                        self.assertIsNone(journal["journal_through"])
                        self.assertEqual(self.r.store.get(started.id).state, "unknown")
                        continue
                    self.assertEqual(turn["status"], "enumerated")
                    self.assertEqual(op["status"], "correlated")
                    self.assertEqual(journal["journal_through"], turn["closed_at"])
                else:
                    self.assertIsNone(rec["spend_journal"])
                self.assertEqual(self.mesh.reports, [
                    {"task": card["id"], "in": 140, "out": 9, "model": model, "cost": 0.0015},
                ])
                self.assertEqual(self.mesh.report_turns[0]["provider"], want_provider)
                self.assertEqual(self.mesh.report_turns[0]["account_ref"], acct)
                self.assertEqual(self.mesh.report_turns[0]["billing_mode"], "api")
                self.assertEqual(self.mesh.report_turns[0]["cache_read"], 120)

        # Negative control: grok remains refused for working scope
        self.agent.harness = "grok"
        self.route.write_text("grok")
        self.agent.inline_env.update({neurohub.ACCOUNT_VAR: "grok/neurohub"})
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        a_grok = self.r.store.create(self.agent.name, task(1001)["id"], "grok")
        with self.assertRaisesRegex(Exception, "NeuroHub working scope no longer admitted"):
            self.r._neurohub_work_scope(a_grok, self.agent.inline_env)

    def _native_qa_fixture(self):
        tid = self.a.task_id
        self.agent.neurohub_work_tasks = False
        self.r._routed_harness = "pi"
        self.r.store.update(self.a, mode="review")
        a = self.current()
        scope = {"artifact_id": tid, "artifact_revision": "b" * 40,
                 "required_capabilities": ["pi"], "preview_digest": "a" * 64}
        gate = {"RES_BACKEND": "server", "RES_TASK_ROUTE": "neurohub/claude/api",
                "RES_PROFILE": "neurohub/claude/api", "RES_TASK_ROUTE_GENERATION": "1234.5",
                "RES_NATIVE_QA": "1",
                "RES_ORDINARY_REVIEW": json.dumps(scope)}
        self.r._remember_gate(a, gate)
        env = {**self.agent.inline_env, neurohub.ACCOUNT_VAR: "neurohub/claude",
               neurohub.WORK_VAR: "1", neurohub.ROLE_CONTEXT_VAR: "{}",
               "MESH_RUNNER_NATIVE_QA_ROLE": "1"}
        return a, scope, gate, env

    def test_native_qa_scope_is_separate_from_work_and_rejects_legacy(self):
        from mesh_runner.neurohub_work import TaskEnvHeld

        a, scope, gate, env = self._native_qa_fixture()
        tid = a.task_id
        self.assertIn("MESH_RUNNER_NATIVE_QA_ELIGIBLE", self.r._hook_env(tid, "review", "reserve", a))
        self.assertTrue(self.r._neurohub_work_scope(a, env))
        for bad in ({**scope, "artifact_id": task(996)["id"]}, {**scope, "preview_digest": ""}):
            self.r.store.mark(self.agent.name, tid, "gate",
                              json.dumps({**gate, "RES_ORDINARY_REVIEW": json.dumps(bad)}))
            with self.assertRaises(TaskEnvHeld):
                self.r._neurohub_work_scope(a, env)
        self.r.store.mark(self.agent.name, tid, "gate", json.dumps(gate))
        self.r.store.update(a, turns=1)
        legacy = self.current()
        self.assertNotIn("MESH_RUNNER_NATIVE_QA_ELIGIBLE",
                         self.r._hook_env(tid, "review", "reserve", legacy))
        with self.assertRaises(TaskEnvHeld):
            self.r._neurohub_work_scope(legacy, env)
        self.agent.neurohub_work_tasks = True
        self.r.store.update(legacy, mode="work")
        with self.assertRaises(TaskEnvHeld):
            self.r._neurohub_work_scope(self.current(), env)

    def test_native_qa_new_revision_requires_a_fresh_attempt(self):
        from mesh_runner.neurohub_work import TaskEnvHeld

        original, scope, gate, env = self._native_qa_fixture()
        tid = original.task_id
        self.assertTrue(self.r._neurohub_work_scope(original, env))
        neurohub_work.record_scope(self.r, original, env)
        self.assertIsNone(self.r.store.mark(self.agent.name, tid, "neurohub_work_rule"))

        revised = {**scope, "artifact_revision": "c" * 40, "preview_digest": "d" * 64}
        new_gate = {**gate, "RES_ORDINARY_REVIEW": json.dumps(revised)}
        self.r.store.mark(self.agent.name, tid, "gate", json.dumps(new_gate))
        with self.assertRaisesRegex(TaskEnvHeld, "native QA scope changed"):
            self.r._neurohub_work_scope(original, env)

        self.assertTrue(self.r.life.to_completed(original, turns=1))
        fresh = self.r.store.create(self.agent.name, tid, "pi", mode="review")
        self.assertIn("MESH_RUNNER_NATIVE_QA_ELIGIBLE", self.r._hook_env(tid, "review", "reserve", fresh))
        self.assertTrue(self.r._neurohub_work_scope(fresh, env))
        neurohub_work.record_scope(self.r, fresh, env)

        for attempt, expected in ((original, scope), (fresh, revised)):
            mark = self.r.store.mark(self.agent.name, tid, f"neurohub_native_qa:{attempt.id}")
            self.assertEqual(json.loads(mark[0]), expected)

    def test_gemini_spend_settlement_retries_after_sqlite_lock_and_runner_restart(self):
        self.enterContext(patch.object(fakes, "AGENT_ID", "192de449-076b-4eab-9294-3e84e407f8bb"))
        self.agent.harness = "pi"
        self.agent.neurohub_work_tasks = True
        self.agent.repos = self.configured_repos
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/gemini")
        card = task(1010, cat="in_progress")
        self.mesh = FakeMesh([card])
        self.agent.inline_env.update({
            neurohub.ACCOUNT_VAR: "neurohub/gemini",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            neurohub.WORK_VAR: "1",
            neurohub.ROLE_CONTEXT_VAR: '{"synthetic_role":true}',
            "FIXTURE_MODEL": "gemini-4-neon",
            "FIXTURE_TASK": card["id"],
            "MESH_RUNNER_TASK": card["id"],
        })
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.r.store.update(self.current(), state="aborted")
        self.r.refresh_me()
        self.assertTrue(self.r._start_one(card), self.r.store.on_task(card["id"]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(self.r.procs[started.id].wait(timeout=10), 0)
        intent = started.wait["interactive_prompt_intent"]
        path = self.cfg.state_dir / "spend-attribution.sqlite"
        subject = (self.agent.name.casefold(), self.r.agent_id, card["id"])

        with closing(sqlite3.connect(path)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            self.r.settle_finished()
            held = self.r.store.get(started.id)
            pending = spend_attribution.read(path, *subject)
            turn, = pending["turns"]
            op, = turn["operations"]
            self.assertEqual(held.state, "running")
            self.assertEqual(held.wait["interactive_prompt_intent"]["token"], intent["token"])
            self.assertEqual(pending["journal_status"], "incomplete")
            self.assertIsNone(pending["journal_through"])
            self.assertEqual((turn["turn_id"], op["status"]), (intent["token"], "pending"))
            self.assertTrue(op["gateway_request_id"].startswith("client:"))
            self.assertFalse(self.mesh.reports)

        self.r.store.db.close()
        restarted = self.runner(self.mesh)
        restarted.refresh_me()
        restarted.settle_finished()
        self.assertNotIn("interactive_prompt_intent", restarted.store.get(started.id).wait)
        confirmed = spend_attribution.read(path, *subject)
        recovered, = confirmed["turns"]
        correlated, = recovered["operations"]
        self.assertEqual(recovered["turn_id"], intent["token"])
        self.assertEqual(correlated, {**op, "status": "correlated"})
        self.assertEqual(confirmed["journal_status"], "enumerated")
        self.assertEqual(confirmed["journal_through"], recovered["closed_at"])
        self.assertEqual(len((self.root / "sessions.jsonl").read_text().splitlines()), 1)
        self.assertEqual(len(self.mesh.reports), 1)
        with closing(sqlite3.connect(path)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            spend_attribution.confirm_settle(path, intent["token"], *subject)
        self.assertEqual(spend_attribution.read(path, *subject)["turns"], confirmed["turns"])

    def test_kimi_paid_route_cannot_take_over_existing_attempt(self):
        self.agent.alt = {"pi": {"binary": self.agent.binary, "args": self.agent.args}}
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        _, initial = self.run_turn()
        self.assertEqual((initial.state, initial.turns), ("ready", 1))

        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/kimi")
        self.agent.inline_env.update({
            "MESH_RUNNER_HARNESS": "pi",
            neurohub.ACCOUNT_VAR: "neurohub/kimi",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            "FIXTURE_MODEL": "kimi-test-fixture",
        })
        self.r._resume_one(initial)

        held = self.current()
        self.assertEqual((held.state, held.turns, held.harness, held.session_id, held.checkout),
                         ("ready", 1, initial.harness, initial.session_id, {}))
        self.assertIn("the admitted route changed", held.note)
        self.assertEqual(self.r.procs, {})
        self.assertEqual(len(self.mesh.reports), 1)

    def test_kimi_paid_session_cannot_resume_on_another_pi_account(self):
        self.agent.alt = {"pi": {"binary": self.agent.binary, "args": self.agent.args}}
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/kimi")
        self.agent.inline_env.update({
            "MESH_RUNNER_HARNESS": "pi",
            neurohub.ACCOUNT_VAR: "neurohub/kimi",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            "FIXTURE_MODEL": "kimi-test-fixture",
        })
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        _, initial = self.run_turn()
        self.assertEqual((initial.state, initial.turns, initial.harness), ("ready", 1, "pi"))

        self.gate_variant.write_text("pi:neurohub/claude")
        self.agent.inline_env.update({
            neurohub.ACCOUNT_VAR: "neurohub/claude",
            "FIXTURE_MODEL": "claude-sonnet-5-5",
        })
        self.r._resume_one(initial)

        held = self.current()
        self.assertEqual((held.state, held.turns, held.session_id, held.checkout),
                         ("ready", 1, initial.session_id, {}))
        self.assertIn("the admitted route changed", held.note)
        self.assertEqual(self.r.procs, {})
        self.assertEqual(len(self.mesh.reports), 1)

        card = self.mesh.tasks[held.task_id]
        self.r._note_ownership_loss(held, card)
        self.r._finish(held, "completed", "task left the lane")
        self.assertFalse(self.r._start_one(card))

        returned, = self.r.store.by_state(self.agent.name, ("ready",))
        self.assertNotEqual(returned.id, held.id)
        self.assertEqual((returned.turns, returned.harness, returned.session_id, returned.checkout),
                         (0, "pi", initial.session_id, {}))
        self.assertIn("the admitted route changed", returned.note)
        self.assertEqual(self.r.procs, {})
        self.assertEqual(len(self.mesh.reports), 1)

    def test_kimi_paid_route_resumes_its_own_session(self):
        self.run_kimi_start_and_resume()

    def test_signed_pi_route_runs_and_resumes_through_the_native_gate(self):
        self.run_kimi_start_and_resume(guarded=True)

    def run_kimi_start_and_resume(self, *, guarded=False):
        self.agent.alt = {"pi": {"binary": self.agent.binary, "args": self.agent.args}}
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/kimi")
        self.agent.inline_env.update({
            "MESH_RUNNER_HARNESS": "pi",
            neurohub.ACCOUNT_VAR: "neurohub/kimi",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            "FIXTURE_MODEL": "kimi-test-fixture",
        })
        self.r = self.runner(self.mesh)
        if guarded:
            root = self.root.resolve()
            state = self.cfg.state_dir.resolve()
            config = root / "runner.toml"
            config.touch()
            self.cfg.workspace_pool_root = root / "external"
            self.cfg.pool_root.mkdir()
            boundary = lane_write_policy.BoundarySettings(
                (), state / "tmux.sock", root / "provenance.sock", loopback_tcp=True)
            self.cfg.lane_write_boundary = boundary
            self.r._lane_write_policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([state, config]), config)
            binding = {"state": str(state), "release": str(root), "config": str(config),
                       host_bridge_admission.PROOF: {"pi": {"fixture": True}}}
            self.cfg.guarded_reload = SimpleNamespace(startup_binding=json.dumps(binding))
            self.enterContext(patch.object(host_bridge_admission, "_verify_dispatch", return_value=binding))
            self.enterContext(patch.object(host_bridge_admission, "_pi_assets",
                                           return_value=(Path(sys.executable).resolve(),
                                                         Path(self.agent.binary).resolve(), 1)))
        self.r.refresh_me()

        _, initial = self.run_turn()
        # A previous launch may have recorded its facts before the process was started.
        launch = self.r.store.mark(self.agent.name, initial.task_id, "turn_launch")
        facts = json.loads(launch[0])
        facts["turn"] = initial.turns + 1
        self.r.store.mark(self.agent.name, initial.task_id, "turn_launch", json.dumps(facts))
        _, resumed = self.run_turn()

        self.assertEqual((resumed.harness, resumed.turns, resumed.session_id),
                         ("pi", 2, initial.session_id))
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual([entry["resume"] for entry in launches], [False, True])

    def test_pi_quota_switch_and_delivery_unknown(self):
        native = self.agent.binary
        self.agent.harness = "pi"
        self.agent.binary = native
        self.route.write_text("pi")
        self.gate_variant.write_text("pi:neurohub/claude")
        on_limit = self.root / "pi-limit.py"
        on_limit.write_text(
            "import os, sys\nfrom pathlib import Path\n"
            "assert os.environ['MESH_RUNNER_LIMIT_SOURCE'] == 'neurohub_quota'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ACCOUNT'] == 'neurohub/claude'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ROUTE_GENERATION'] == '1234.6'\n"
            "Path(sys.argv[1]).write_text('switched')\n"
        )
        switch_flag = self.root / "pi-switched"
        self.agent.on_limit_command = [sys.executable, str(on_limit), str(switch_flag)]
        self.agent.inline_env.update({
            neurohub.ACCOUNT_VAR: "neurohub/claude",
            neurohub.ROUTE_GENERATION_VAR: "1234.6",
            "FIXTURE_MODEL": "claude-sonnet-5-5",
            "FIXTURE_STATUS": "quota",
        })
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.r.store.update(self.current(), harness="pi")
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual((a.state, a.harness), ("running", "pi"))
        self.r.procs[a.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(switch_flag.read_text(), "switched")
        refused = self.current()
        self.assertEqual((refused.state, refused.turns), ("ready", 0))
        self.assertTrue(refused.wait["interactive_prompt_intent"].get("prompt"))
        self.assertFalse(self.mesh.reports)

        # Delivery unknown on pi keeps input without automatic retry or double spend
        self.r.store.update(refused, wait={})
        self.r._clear_resume_hold(refused.id)
        self.r.store.mark(self.agent.name, refused.task_id, "quota_admission_required", "")
        code, unk = self.run_turn(status="delivery_unknown")
        self.assertEqual((code, unk.state), (1, "unknown"))
        self.assertEqual(unk.wait["interactive_prompt_intent"]["resolution"], "headless-native-delivery-unknown")
        self.assertFalse(self.mesh.reports)
