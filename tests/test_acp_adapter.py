import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fakes import FakeMesh, task, turn_rows, wait_card
from mesh_runner.adapters.base import TurnResult
from mesh_runner.config import AgentConfig, ConfigError, load
from mesh_runner.runner import AgentRunner, make_adapter
from test_runner import Bench

SESSION = "b5a24f06-770d-4c48-b860-e3c035501339"
TASK = "10edbf1e-5cc5-45eb-83d6-d188b1798667"
ATTEMPT = "cca86294-42a4-4c06-bc22-a339a01ab5c2"


class ACPWaitSettlement(Bench):
    def test_ingest_failure_cannot_discard_the_current_turn_wait(self):
        source, target = task(1), task(2)
        mesh = FakeMesh([source, target], max_concurrent=1)
        runner = self.runner(mesh)
        self.addCleanup(runner.store.db.close)
        runner.tick()
        attempt = runner.store.by_state(self.agent.name, ("running",))[0]
        runner.procs[attempt.id].wait(timeout=10)
        runner.store.update(attempt, harness="acp", session_id=SESSION)
        row, wait = turn_rows(wait_card(target["id"][:8]))
        row.update(task_id=attempt.task_id, session_id=attempt.id, turn_id=str(attempt.turns))
        wait.update(target_task_id=target["id"])
        mesh.outcomes = {attempt.task_id: [row]}
        mesh.waits = {attempt.task_id: wait}
        result = TurnResult(session_id=SESSION, finished=True, is_error=True,
                            error="telemetry_failed", provider_status="telemetry_failed")
        with patch.object(runner.adapter, "parse_turn", return_value=result):
            runner.settle(attempt)
        settled = runner.store.get(attempt.id)
        self.assertEqual((settled.state, settled.session_id, settled.no_outcome), ("waiting", SESSION, 0))
        self.assertEqual(settled.wait["target"], target["id"][:8])


class ACPConfigTests(unittest.TestCase):
    def config(self, *, backend="docker", mode="build", launch="headless", extra="", harness="acp"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "key"
            key.write_text("fixture")
            key.chmod(0o600)
            path = root / "runner.toml"
            path.write_text(f"""
[runner]
mesh_url = "https://mesh.test"
state_dir = "{root}"
[[agents]]
name = "ACP lane"
key_file = "{key}"
profile_dir = "{root}"
harness = "{harness}"
launch_mode = "{launch}"
binary = "/opt/evc/evc-cli"
api_optin = true
{extra}
[agents.acp]
backend = "{backend}"
mode_id = "{mode}"
sidecar_image = "sha256:{'a' * 64}"
workspace_image = "sha256:{'b' * 64}"
provider = "neurohub"
endpoint = "https://provider.test"
model = "fixture"
secret_env = "TEST_ACP_KEY"
max_turn_usd = 1.0
max_task_usd = 2.0
max_wall_minutes = 2.0
input_usd_per_mtok = 1.0
output_usd_per_mtok = 1.0
""")
            return load(path).agents[0]

    def test_refuses_host_write_and_unverified_modes_before_creating_an_adapter(self):
        for kwargs in ({"backend": "host"}, {"mode": "workspace-write"}, {"launch": "interactive"},
                       {"extra": 'chat = { command = "opencode acp" }'},
                       {"extra": 'args = ["--backend", "host"]'}, {"harness": "codex"}):
            with self.subTest(**kwargs), self.assertRaisesRegex(ConfigError, "ACP"):
                self.config(**kwargs)

    def test_direct_adapter_construction_cannot_bypass_config_gate(self):
        agent = AgentConfig("ACP lane", "", "acp", Path("/private/lane"), [])
        with self.assertRaisesRegex(ValueError, "ACP"):
            make_adapter(agent)

    def test_container_pair_has_typed_adapter(self):
        adapter = make_adapter(self.config())
        self.assertEqual(adapter.name, "acp")
        self.assertTrue(adapter.session_id_known_upfront)
        slot = Path("/private/leased-slot")
        argv = adapter.start_argv(SESSION, Path("/private/profile"), [slot])
        self.assertEqual(argv[:8], ["/opt/evc/evc-cli", "headless", "--harness", "acp",
                                    "--workdir", str(slot), "--acp-session", SESSION])
        self.assertEqual(adapter.resume_argv(SESSION, Path("/private/profile"), [slot]), argv)
        with self.assertRaises(NotImplementedError):
            adapter.with_slot_confined(argv)

    def test_cli_mcp_binding_comes_from_the_current_attempt(self):
        adapter = make_adapter(self.config())
        current = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1)
        path = Path("/private/state/attempt.turn2.acp.jsonl")
        flags = adapter.bind_turn(["evc-cli"], path.parent, path, current, "https://mesh.test/")
        self.assertIn("--acp-mesh-task", flags)
        self.assertEqual(flags[flags.index("--acp-mesh-task") + 1], TASK)
        self.assertEqual(flags[flags.index("--acp-mesh-attempt") + 1], ATTEMPT)
        self.assertEqual(flags[flags.index("--acp-mesh-url") + 1], "https://mesh.test/mcp")
        self.assertEqual(flags[flags.index("--acp-turn") + 1], "2")
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            adapter.bind_turn(["evc-cli"], path.parent, path, current, "http://mesh.test/")

    def test_only_the_current_acp_turn_can_park_the_attempt(self):
        created_at = "2026-12-11T00:01:00Z"
        started = dt.datetime(2026, 12, 11, tzinfo=dt.timezone.utc)
        row = dict(id="outcome-1", kind="wait", task_id=TASK, agent_id="agent", wait_id="wait-1",
                   session_id=ATTEMPT, turn_id="2", created_at=created_at)
        wait = dict(id="wait-1", task_id=TASK, agent_id="agent", kind="card",
                    target_task_id="a3fad445-2673-494d-a0b1-ae1189291648")
        attempt = SimpleNamespace(harness="acp", task_id=TASK, task8=TASK[:8], id=ATTEMPT, turns=2)
        mesh = SimpleNamespace(turn_outcomes=lambda _: [row], active_wait=lambda *_: wait)
        runner = SimpleNamespace(mesh=mesh, agent_id="agent", merge_enabled=False,
                                 cfg=SimpleNamespace(shared_result_waits=False),
                                 store=SimpleNamespace(event=lambda *_: None))
        for field in ("task_id", "session_id", "turn_id"):
            for value in ("", "another"):
                with self.subTest(field=field, value=value), patch.dict(row, {field: value}):
                    self.assertIsNone(AgentRunner._typed_outcome(runner, attempt, started))
                    self.assertIsNone(AgentRunner._typed_outcome(runner, attempt, started, prompt_wait=True))
        result, at = AgentRunner._typed_outcome(runner, attempt, started)
        self.assertEqual((result.kind, result.target, at), ("card", wait["target_task_id"][:8], created_at))

    def test_exact_terminal_result_is_required_to_ack_a_start(self):
        adapter = make_adapter(self.config())
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "turn.acp.jsonl"
            intent = dict(log_path=str(log), token="token", sha256="hash", turn=2, session_id=SESSION)
            journal = dict(token="token", sha256="hash", phase="native-exited", returncode=0)
            runner = SimpleNamespace(cfg=SimpleNamespace(state_dir=log.parent),
                                     agent=SimpleNamespace(name="fixture"), adapter_for=lambda h: adapter)
            attempt = SimpleNamespace(id="attempt", harness="acp")
            terminal = dict(type="acp_result", version=1, session_id=SESSION, turn=2, status="passed",
                            usage=dict(input_tokens=12, cache_read_input_tokens=2, output_tokens=3))
            log.write_text(json.dumps(terminal) + "\n")
            self.assertEqual(adapter.parse(log).usage["input_tokens"], 12)
            self.assertTrue(adapter.session_receipt_verified(log, SESSION, 2))
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 1))
            self.assertFalse(adapter.session_receipt_verified(log, "a" + SESSION[1:], 2))
            log.write_text(json.dumps(dict(terminal, status="telemetry_failed")) + "\n")
            trace = log.with_suffix(".trace.jsonl")
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
            trace.write_text(json.dumps(dict(event="run_finish", status="failed")) + "\n")
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
            trace.write_text(json.dumps(dict(event="run_finish", status="passed")) + "\n")
            self.assertTrue(adapter.session_receipt_verified(log, SESSION, 2))
            log.write_text(json.dumps(terminal) + "\n")
            with patch("mesh_runner.interactive.read_delivery", return_value=journal):
                self.assertEqual(AgentRunner._headless_verdict(runner, attempt, intent),
                                 ("completed", "headless.bound-terminal"))
                for rows in ([dict(terminal, turn=1)], [dict(terminal, status="delivery_unknown")],
                             [terminal, terminal], []):
                    with self.subTest(rows=rows):
                        log.write_text("".join(json.dumps(row) + "\n" for row in rows))
                        self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
                        self.assertNotEqual(AgentRunner._headless_verdict(runner, attempt, intent)[0], "completed")
