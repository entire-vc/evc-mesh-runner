"""Execution attestation and task-scoped PRE-CHANGE launch continuity tests."""
import datetime as dt
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from fakes import FakeMesh, task
from test_runner import Bench

from mesh_runner import execution_observations as eo
from mesh_runner import prechange_verdict
from mesh_runner import runner as runner_mod
from mesh_runner import turn_usage
from mesh_runner.config import RunnerConfig
from mesh_runner.store import Attempt, Store
from mesh_runner.adapters.base import proc_stamp
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.adapters.zcode import ZCodeAdapter


WS = "11111111-2222-3333-4444-555555555555"
PROJECT = "22222222-2222-3333-4444-555555555555"
AGENT = "33333333-2222-3333-4444-555555555555"
TASK = "44444444-2222-3333-4444-555555555555"

TURN_START_ISO = "2026-12-01T20:00:00.000+00:00"
TURN_START_MS = round(dt.datetime.fromisoformat(TURN_START_ISO).timestamp() * 1000)


class ZCodeModelAttestationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)

    def test_zcode_parse_reads_explicit_model_from_stream_when_present(self):
        log = self.dir / "turn.jsonl"
        events = [
            {"type": "turn.started", "sessionId": "sess_1", "payload": {"turnNumber": 1, "model": "glm-5.3"}},
            {"type": "turn.completed", "sessionId": "sess_1", "payload": {"response": "ok", "usage": {"outputTokens": 10}}},
        ]
        log.write_text("\n".join(json.dumps(e) for e in events) + "\n")
        res = ZCodeAdapter().parse(log)
        self.assertEqual(res.model, "glm-5.3")

    def test_zcode_observed_context_enforces_turn_boundary_and_read_only(self):
        zdir = self.dir / "zcode-lane"
        db_path = zdir / "cli" / "db" / "db.sqlite"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db_path) as db:
            db.execute("CREATE TABLE model_usage (session_id TEXT, model_id TEXT, status TEXT, started_at INTEGER)")
            # Historical row before current turn
            db.execute("INSERT INTO model_usage VALUES ('sess_resumed', 'glm-5.3', 'completed', 1)")
            # Current turn rows: one failed/running (must not attest), one completed
            db.execute("INSERT INTO model_usage VALUES ('sess_cur', 'glm-5.3', 'completed', ?)", (TURN_START_MS + 500,))
            db.execute("INSERT INTO model_usage VALUES ('sess_err', 'glm-5.3', 'error', ?)", (TURN_START_MS + 500,))
            db.execute("INSERT INTO model_usage VALUES ('sess_run', 'glm-5.3', 'running', ?)", (TURN_START_MS + 500,))
        env = {"ZCODE_DATA_BASE_DIR": str(zdir)}
        # Missing turn boundary fails closed (never attests old row)
        self.assertEqual(ZCodeAdapter().observed_context("sess_resumed", env), {})
        # Unknown session must return {}
        self.assertEqual(ZCodeAdapter().observed_context("new", env, TURN_START_ISO), {})
        # Resumed session with only historical started_at=1 must not attest current turn
        self.assertEqual(ZCodeAdapter().observed_context("sess_resumed", env, TURN_START_ISO), {})
        # Incomplete / errored rows after turn start must not attest
        self.assertEqual(ZCodeAdapter().observed_context("sess_err", env, TURN_START_ISO), {})
        self.assertEqual(ZCodeAdapter().observed_context("sess_run", env, TURN_START_ISO), {})
        # Current turn completed row attests model and timestamp
        ctx = ZCodeAdapter().observed_context("sess_cur", env, TURN_START_ISO)
        self.assertEqual(ctx.get("model"), "glm-5.3")
        self.assertTrue(ctx.get("at"))

    def test_zcode_observed_context_refuses_missing_status_column_or_non_numeric_timestamp(self):
        zdir = self.dir / "zcode-no-status"
        db_path = zdir / "cli" / "db" / "db.sqlite"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db_path) as db:
            db.execute("CREATE TABLE model_usage (session_id TEXT, model_id TEXT, started_at INTEGER)")
            db.execute("INSERT INTO model_usage VALUES ('sess_cur', 'glm-5.3', ?)", (TURN_START_MS + 500,))
        env = {"ZCODE_DATA_BASE_DIR": str(zdir)}
        # Without `status`, completion cannot be proven -> must fail closed
        self.assertEqual(ZCodeAdapter().observed_context("sess_cur", env, TURN_START_ISO), {})

        # Adding `status` column: NULL/running must refuse; completed must attest; text started_at must refuse
        with sqlite3.connect(db_path) as db:
            db.execute("ALTER TABLE model_usage ADD COLUMN status TEXT")
            db.execute("INSERT INTO model_usage VALUES ('sess_null', 'glm-5.3', ?, NULL)", (TURN_START_MS + 500,))
            db.execute("INSERT INTO model_usage VALUES ('sess_bad_ts', 'glm-5.3', 'invalid', 'completed')")
        self.assertEqual(ZCodeAdapter().observed_context("sess_cur", env, TURN_START_ISO), {})
        self.assertEqual(ZCodeAdapter().observed_context("sess_null", env, TURN_START_ISO), {})
        self.assertEqual(ZCodeAdapter().observed_context("sess_bad_ts", env, TURN_START_ISO), {})
        with sqlite3.connect(db_path) as db:
            db.execute("UPDATE model_usage SET status = 'completed' WHERE session_id = 'sess_cur'")
        ctx = ZCodeAdapter().observed_context("sess_cur", env, TURN_START_ISO)
        self.assertEqual(ctx.get("model"), "glm-5.3")
        self.assertTrue(ctx.get("at"))

    def test_execution_observations_accept_native_cli_harnesses(self):
        for harness in ("kimi", "zcode", "agy"):
            self.assertIn(harness, eo.HARNESSES)

    def test_prechange_gate_profile_mismatch_is_refused(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.agent = SimpleNamespace(harness="codex", name="reviewer-lane", alt={"zcode": ZCodeAdapter()}, start_gate_command="")
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        gate = {
            "RES_PRECHANGE_PROFILE": "glm-zcode/account-1/subscription",
            "RES_PRECHANGE_HARNESS": "zcode",
            "RES_PRECHANGE_DIGEST": "a" * 64,
        }
        # Matching env passes check
        matched_env = {
            runner_mod.HARNESS_VAR: "zcode",
            runner_mod.TASK_PROFILE_VAR: "glm-zcode/account-1/subscription",
            runner_mod.PRECHANGE_DIGEST_VAR: "a" * 64,
        }
        _, harness, _ = ar._route_env(matched_env)
        self.assertEqual(harness, "zcode")
        self.assertEqual(ar._prechange_env_mismatch(gate, matched_env, "zcode"), "")

        # Drift to default codex profile must refuse fail-closed
        drifted_env = {
            runner_mod.HARNESS_VAR: "codex",
            runner_mod.PROFILE_VAR: "reviewer-lane",
        }
        _, bad_harness, _ = ar._route_env(drifted_env)
        self.assertNotEqual(ar._prechange_env_mismatch(gate, drifted_env, bad_harness), "")

        # PRE-CHANGE env without gate reservation must refuse even when start_gate_command is unset
        self.assertEqual(
            ar._prechange_env_mismatch({}, {runner_mod.PRECHANGE_DIGEST_VAR: "a" * 64}, "codex"),
            "prechange task env lacks matching gate reservation",
        )
        self.assertEqual(
            ar._prechange_env_mismatch({}, {runner_mod.TASK_PROFILE_VAR: "glm-zcode/account-1/subscription"}, "zcode"),
            "prechange task env lacks matching gate reservation",
        )
        ar_hook = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar_hook.agent = SimpleNamespace(harness="codex", name="reviewer-lane", alt={}, start_gate_command="operator-gate")
        ar_hook.alt_adapters = {}
        self.assertEqual(
            ar_hook._prechange_env_mismatch({}, {runner_mod.PRECHANGE_DIGEST_VAR: "a" * 64}, "codex"),
            "prechange task env lacks matching gate reservation",
        )
        # Positive control: ordinary untyped route stays accepted with or without start_gate_command
        self.assertEqual(ar._prechange_env_mismatch({}, {"OPENAI_API_KEY": "x"}, "codex"), "")
        self.assertEqual(ar_hook._prechange_env_mismatch({}, {"OPENAI_API_KEY": "x"}, "codex"), "")

        # P1 regression: once typed PRE-CHANGE digest/profile is known, empty gate & empty env MUST refuse
        ar._prechange_digest = "a" * 64
        self.assertNotEqual(ar._prechange_env_mismatch({}, {}, "codex"), "")
        ar._prechange_digest = ""
        ar._task_profile = "glm-zcode/account-1/subscription"
        self.assertNotEqual(ar._prechange_env_mismatch({}, {}, "codex"), "")

    def test_turn_usage_launch_facts_records_zcode_provider_when_task_profile_set(self):
        facts = turn_usage.launch_facts(
            "zcode",
            {"ZCODE_DATA_BASE_DIR": "/tmp/lane", "MESH_RUNNER_TASK_PROFILE": "glm-zcode/account-1/subscription"},
        )
        self.assertEqual(facts.get("provider"), "zai")
        self.assertEqual(facts.get("billing_mode"), "subscription")
        self.assertEqual(facts.get("account_ref"), "glm-zcode/account-1")

    def test_apply_env_marks_task_profile_card_routed_without_global_directory_sync(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", alt={"zcode": ZCodeAdapter()}, env={})
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        ar.pool = SimpleNamespace(env={})
        env = {
            runner_mod.HARNESS_VAR: "zcode",
            runner_mod.TASK_PROFILE_VAR: "glm-zcode/account-1/subscription",
            runner_mod.PRECHANGE_DIGEST_VAR: "b" * 64,
            "ZCODE_DATA_BASE_DIR": "/tmp/zcode-dir",
        }
        applied = ar._apply_env(env)
        self.assertEqual(ar._routed_harness, "zcode")
        self.assertTrue(ar._card_routed)
        self.assertEqual(ar._task_profile, "glm-zcode/account-1/subscription")
        self.assertEqual(ar._prechange_digest, "b" * 64)
        self.assertEqual(applied.get("ZCODE_DATA_BASE_DIR"), "/tmp/zcode-dir")

    def test_settle_attaches_zcode_sqlite_model_attestation_to_turn_end_hook(self):
        zdir = self.dir / "zcode-home"
        db_path = zdir / "cli" / "db" / "db.sqlite"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(db_path)
        conn.execute("CREATE TABLE model_usage (session_id TEXT, model_id TEXT, status TEXT, started_at INTEGER)")
        conn.execute("INSERT INTO model_usage VALUES ('sess_z_1', 'glm-5.3', 'completed', ?)", (TURN_START_MS + 100,))
        conn.commit()
        conn.close()

        log = self.dir / "turn.jsonl"
        log.write_text('{"type":"turn.completed","sessionId":"sess_z_1","payload":{"response":"ok"}}\n')

        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.cfg = RunnerConfig(mesh_url="", state_dir=self.dir, agents=[])
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", alt={"zcode": ZCodeAdapter()},
                                   turn_end_command="true", policy=SimpleNamespace(), cfg=None)
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        ar.observations = None
        ar.procs = {}
        ar._obs_home = {"att-1": {"ZCODE_DATA_BASE_DIR": str(zdir)}}
        ar._lane_route = {"att-1": False}
        ar._gate_returned = set()
        ar._held_ended = set()
        ar._prechange_end_meta = {}
        ar._agent_gate_hold = None
        ar._pool_gate_hold = {}
        gate_doc = {
            "RES_ID": "res-1",
            "RES_PRECHANGE_PROFILE": "glm-zcode/account-1/subscription",
            "RES_PRECHANGE_HARNESS": "zcode",
            "RES_PRECHANGE_DIGEST": "c" * 64,
        }
        marks = {"gate": json.dumps(gate_doc)}
        captured_hook_envs = []

        class FakeStore:
            def mark(self, agent, task_id, key, val=None):
                if val is None:
                    return (marks[key],) if key in marks and marks[key] else None
                marks[key] = val
                return None
            def update(self, *a, **k):
                pass
            def event(self, *a, **k):
                pass

        ar.store = FakeStore()
        ar.me = {"id": AGENT}
        ar.mesh = FakeMesh([])
        ar._turn_wall_start = lambda a: TURN_START_ISO
        ar._note_context_overheat = lambda a, r: None
        ar._report_spend = lambda a, r: None
        ar._settle_api = lambda a, r, b: None
        ar._record_rate_limit = lambda a, r: None
        ar._lock_loss_stop = lambda a: None
        ar._task = lambda tid: {"id": tid}
        ar._still_ours = lambda t, m: False
        ar._handed_back = lambda t: False
        ar.cats = SimpleNamespace(category=lambda t: "review")
        ar._note_ownership_loss = lambda a, t: None
        ar._end_limit_streak = lambda a: None
        ar._finish = lambda *a, **k: None
        ar._ship_handed_back = lambda a: None
        ar._put_pending = lambda *a, **k: None
        ar._drop_pending = lambda *a, **k: None

        def fake_run_hook(cmd, env, timeout=60):
            captured_hook_envs.append(dict(env))
            return 0, "", ""

        ar._run_hook = fake_run_hook
        attempt = Attempt(
            id="att-1", agent=ar.agent.name, task_id=TASK, harness="zcode", state="running",
            mode="review", turns=1, log_path=str(log), session_id="sess_z_1", turn_started_at=TURN_START_ISO,
        )
        # Early release must wait for settle when PRE-CHANGE gate is armed
        self.assertFalse(ar._settles_on_its_ack(attempt))
        ar._settle(attempt)
        self.assertEqual(len(captured_hook_envs), 1)
        hook_env = captured_hook_envs[0]
        self.assertEqual(hook_env.get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")
        self.assertEqual(hook_env.get("MESH_RUNNER_ACTUAL_PROVIDER"), "zai")
        self.assertEqual(hook_env.get("MESH_RUNNER_ACTUAL_FAMILY"), "glm")
        self.assertEqual(hook_env.get("MESH_RUNNER_ACTUAL_SOURCE"), "adapter_turn_context")
        self.assertEqual(hook_env.get("MESH_RUNNER_GATE_RES_PRECHANGE_DIGEST"), "c" * 64)

    def test_resumed_zcode_turn_without_fresh_telemetry_stays_unattested(self):
        zdir = self.dir / "zcode-home-resumed"
        db_path = zdir / "cli" / "db" / "db.sqlite"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db_path) as conn:
            conn.execute("CREATE TABLE model_usage (session_id TEXT, model_id TEXT, status TEXT, started_at INTEGER)")
            conn.execute("INSERT INTO model_usage VALUES ('sess_old', 'glm-5.3', 'completed', 1)")

        log = self.dir / "turn2.jsonl"
        log.write_text('{"type":"turn.completed","sessionId":"sess_old","payload":{"response":"ok"}}\n')

        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.cfg = RunnerConfig(mesh_url="", state_dir=self.dir, agents=[])
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", alt={"zcode": ZCodeAdapter()},
                                   turn_end_command="true", policy=SimpleNamespace(), cfg=None)
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        ar.observations = None
        ar.procs = {}
        ar._obs_home = {"att-r": {"ZCODE_DATA_BASE_DIR": str(zdir)}}
        ar._lane_route = {"att-r": False}
        ar._gate_returned = set()
        ar._held_ended = set()
        ar._prechange_end_meta = {}
        ar._agent_gate_hold = None
        ar._pool_gate_hold = {}
        gate_doc = {
            "RES_ID": "res-r",
            "RES_PRECHANGE_PROFILE": "glm-zcode/account-1/subscription",
            "RES_PRECHANGE_HARNESS": "zcode",
            "RES_PRECHANGE_DIGEST": "e" * 64,
        }
        marks = {"gate": json.dumps(gate_doc)}
        captured_hook_envs = []

        class FakeStore:
            def mark(self, agent, task_id, key, val=None):
                if val is None:
                    return (marks[key],) if key in marks and marks[key] else None
                marks[key] = val
                return None
            def update(self, *a, **k):
                pass
            def event(self, *a, **k):
                pass

        ar.store = FakeStore()
        ar.me = {"id": AGENT}
        ar.mesh = FakeMesh([])
        ar._turn_wall_start = lambda a: TURN_START_ISO
        ar._note_context_overheat = lambda a, r: None
        ar._report_spend = lambda a, r: None
        ar._settle_api = lambda a, r, b: None
        ar._record_rate_limit = lambda a, r: None
        ar._lock_loss_stop = lambda a: None
        ar._task = lambda tid: {"id": tid}
        ar._still_ours = lambda t, m: False
        ar._handed_back = lambda t: False
        ar.cats = SimpleNamespace(category=lambda t: "review")
        ar._note_ownership_loss = lambda a, t: None
        ar._end_limit_streak = lambda a: None
        ar._finish = lambda *a, **k: None
        ar._ship_handed_back = lambda a: None
        ar._put_pending = lambda *a, **k: None
        ar._drop_pending = lambda *a, **k: None
        ar._run_hook = lambda cmd, env, timeout=60: captured_hook_envs.append(dict(env)) or (0, "", "")

        attempt = Attempt(
            id="att-r", agent=ar.agent.name, task_id=TASK, harness="zcode", state="running",
            mode="review", turns=2, log_path=str(log), session_id="sess_old", turn_started_at=TURN_START_ISO,
        )
        ar._settle(attempt)
        self.assertEqual(len(captured_hook_envs), 1)
        self.assertNotIn("MESH_RUNNER_ACTUAL_MODEL", captured_hook_envs[0])
        self.assertNotIn("MESH_RUNNER_ACTUAL_FAMILY", captured_hook_envs[0])

    def test_prechange_attestation_never_falls_back_to_configured_codex_profile_model(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.alt_adapters = {}
        codex_dir = self.dir / "codex-home"
        codex_dir.mkdir()
        (codex_dir / "config.toml").write_text('model = "gpt-6.1-sol"\n')
        adapter = CodexAdapter("codex", profile="common-reviewer-codex")
        ar.adapter = adapter
        ar.adapter_for = lambda h: adapter
        ar._obs_home = {"att-c": {"CODEX_HOME": str(codex_dir)}}
        ar._turn_wall_start = lambda a: TURN_START_ISO
        # Rollout has only a stale turn_context from before this turn
        sess_dir = codex_dir / "sessions" / "2026" / "12" / "01"
        sess_dir.mkdir(parents=True)
        sid = "00000000-0000-4000-8000-000000000001"
        (sess_dir / f"rollout-2026-12-01T10-00-00-{sid}.jsonl").write_text(
            json.dumps({"timestamp": "2026-12-01T10:00:00Z", "type": "turn_context",
                        "payload": {"model": "gpt-6.1-sol", "effort": "high"}}) + "\n"
        )
        log = self.dir / "codex.jsonl"
        log.write_text(json.dumps({"type": "thread.started", "thread_id": sid}) + "\n")
        with mock.patch.dict(os.environ, {"CODEX_HOME": str(codex_dir)}):
            res = adapter.parse(log)
        self.assertEqual(res.model, "gpt-6.1-sol")  # configured profile model in TurnResult
        a = SimpleNamespace(id="att-c", harness="codex", session_id=sid)
        observed = ar._observed_turn(a, res)
        self.assertEqual(observed[0], {})
        att = ar._prechange_attestation(a, res, observed)
        self.assertEqual(att["actual_model"], "")

    def test_spawn_refuses_prechange_drift_without_executing_child(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.cfg = RunnerConfig(mesh_url="", state_dir=self.dir, agents=[])
        ar._lane_write_policy = None
        ar._writer_lock = None
        ar.store = Store(self.dir / "runner.sqlite")
        self.addCleanup(ar.store.db.close)
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", alt={"zcode": ZCodeAdapter()},
                                   start_gate_command="true", turn_end_command="")
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        ar._routed_harness = "codex"
        ar._neurohub_admits = {}
        held = []
        gate_doc = {
            "RES_PRECHANGE_PROFILE": "glm-zcode/account-1/subscription",
            "RES_PRECHANGE_HARNESS": "zcode",
            "RES_PRECHANGE_DIGEST": "d" * 64,
        }
        ar._gate_of = lambda a: gate_doc
        ar._hold_task_env = lambda a, note, expect: held.append((note, expect))
        attempt = SimpleNamespace(id="att-2", task_id=TASK, task8=TASK[:8], harness="codex", mode="review", workspaces=(), wait={})
        with mock.patch("subprocess.Popen", side_effect=AssertionError("must never launch drifted harness")):
            ok = ar._spawn(attempt, "review prompt", resume=False, expect=("starting",), env={"HOME": "/tmp"})
        self.assertFalse(ok)
        self.assertEqual(len(held), 1)
        self.assertIn("prechange route drifted", held[0][0])

    def test_spawn_refuses_prechange_env_without_gate_even_when_start_gate_unset(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.cfg = RunnerConfig(mesh_url="", state_dir=self.dir, agents=[])
        ar._lane_write_policy = None
        ar._writer_lock = None
        ar.store = Store(self.dir / "runner.sqlite")
        self.addCleanup(ar.store.db.close)
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", alt={"zcode": ZCodeAdapter()},
                                   start_gate_command="", turn_end_command="")
        ar.adapter = SimpleNamespace()
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        ar._routed_harness = "zcode"
        ar._neurohub_admits = {}
        held = []
        ar._gate_of = lambda a: {}
        ar._hold_task_env = lambda a, note, expect: held.append((note, expect))
        attempt = SimpleNamespace(id="att-2b", task_id=TASK, task8=TASK[:8], harness="codex", mode="review", workspaces=(), wait={})
        env = {
            "HOME": "/tmp",
            runner_mod.TASK_PROFILE_VAR: "glm-zcode/account-1/subscription",
            runner_mod.PRECHANGE_DIGEST_VAR: "d" * 64,
        }
        with mock.patch("subprocess.Popen", side_effect=AssertionError("must never launch without reservation")):
            ok = ar._spawn(attempt, "review prompt", resume=False, expect=("starting",), env=env)
        self.assertFalse(ok)
        self.assertEqual(len(held), 1)
        self.assertIn("prechange task env lacks matching gate reservation", held[0][0])

    def test_first_prompt_includes_prechange_digest_only_when_bound(self):
        ar = runner_mod.AgentRunner.__new__(runner_mod.AgentRunner)
        ar.agent = SimpleNamespace(harness="codex", name="common-reviewer-codex", review_prompt_file="")
        ar.preamble = ""
        ar._routed_harness = "zcode"
        ar._comments = lambda tid: []
        t_obj = {"id": TASK, "title": "PRE-CHANGE", "description": "desc"}
        ar._prechange_digest = ""
        plain = ar._first_prompt(t_obj, "review", [])
        self.assertNotIn("PRE-CHANGE v2 review", plain)
        ar._prechange_digest = "f" * 64
        bound = ar._first_prompt(t_obj, "review", [])
        self.assertIn("prechange_digest=" + ("f" * 64), bound)


class PrechangeBenchTests(Bench):
    def setUp(self):
        super().setUp()
        self.agent.harness = "codex"
        self.agent.alt = {"zcode": {"binary": "zcode", "args": []}}
        self.agent.start_gate_command = ["operator-gate"]
        self.agent.turn_end_command = ["operator-end"]
        self.t = task(1, cat="review")
        self.mesh = FakeMesh([self.t])
        self.r = self.runner(self.mesh)
        self.r.me = self.mesh.me()
        self.zdir = self.root / "zcode-home"
        db_path = self.zdir / "cli" / "db" / "db.sqlite"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db_path) as db:
            db.execute("CREATE TABLE model_usage (session_id TEXT, model_id TEXT, status TEXT, started_at INTEGER)")
            future_ms = round((dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=5)).timestamp() * 1000)
            db.execute("INSERT INTO model_usage VALUES ('sess_bench', 'glm-5.3', 'completed', ?)", (future_ms,))

    def _dead_pid(self):
        p = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        stamp = proc_stamp(p.pid)
        p.wait(timeout=10)
        return p.pid, stamp

    def _gate_doc(self, res_id="res-pre-1", admitted="1"):
        return {
            "RES_ID": res_id,
            "RES_BACKEND": "server",
            "RES_ADMITTED": admitted,
            "RES_CONSUMED": admitted,
            "RES_PRECHANGE_PROFILE": "glm-zcode/account-1/subscription",
            "RES_PRECHANGE_HARNESS": "zcode",
            "RES_PRECHANGE_DIGEST": "f" * 64,
        }

    def test_early_release_blocked_for_acked_interactive_and_headless_prechange_intents(self):
        pid, stamp = self._dead_pid()
        log = self.root / "turn.zcode.jsonl"
        prompt = "REVIEW EXACT"
        tok = "tok-1"
        sha = hashlib.sha256(prompt.encode()).hexdigest()
        log.write_text(
            json.dumps({"type": "mesh_runner.prompt_ack", "token": tok, "sha256": sha}) + "\n"
            + json.dumps({"type": "turn.completed", "sessionId": "sess_bench", "payload": {"response": "ok"}}) + "\n"
        )
        gate_doc = self._gate_doc()
        self.r.store.mark(self.agent.name, self.t["id"], "gate", json.dumps(gate_doc))
        a = self.r.store.create(self.agent.name, self.t["id"], "zcode", self.t["title"], mode="review")
        self.r._obs_home[a.id] = {"ZCODE_DATA_BASE_DIR": str(self.zdir)}

        # Case 1: matching acked interactive intent
        acked_intent = {"version": 1, "token": tok, "turn": 1, "log_path": str(log),
                        "sha256": sha, "prompt": prompt, "kind": "interactive"}
        self.assertTrue(self.r.store.update(
            a, state="running", pid=pid, stamp=stamp, turns=1,
            log_path=str(log), session_id="sess_bench", wait={"interactive_prompt_intent": acked_intent},
        ))
        self.assertFalse(self.r._settles_on_its_ack(self.r.store.get(a.id)))

        # Case 2: completed headless intent
        headless_intent = {"version": 1, "token": "other", "turn": 1, "log_path": str(log),
                           "sha256": sha, "prompt": prompt, "kind": "headless"}
        self.assertTrue(self.r.store.update(
            a, wait={"interactive_prompt_intent": headless_intent},
        ))
        with mock.patch.object(self.r, "_headless_verdict", return_value=("completed", "ok")):
            self.assertFalse(self.r._settles_on_its_ack(self.r.store.get(a.id)))

        # _release_ended keeps gate intact; _settle releases it with actual GLM attestation
        hook_envs = []
        with mock.patch.object(self.r, "_run_hook",
                               side_effect=lambda cmd, env, timeout=60: hook_envs.append(dict(env)) or (0, "RELEASE_CONFIRMED=1\n", "")):
            ended = self.r._release_ended()
            self.assertEqual(ended, [a.id])
            self.assertEqual(hook_envs, [])
            self.assertNotEqual(self.r._gate_of(a), {})
            self.r.settle(self.r.store.get(a.id))
        self.assertEqual(len(hook_envs), 1)
        self.assertEqual(hook_envs[0].get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")
        self.assertEqual(hook_envs[0].get("MESH_RUNNER_ACTUAL_PROVIDER"), "zai")
        self.assertEqual(hook_envs[0].get("MESH_RUNNER_ACTUAL_FAMILY"), "glm")

    def test_unconfirmed_end_hook_preserves_attestation_across_cleanup_and_restart_retry(self):
        pid, stamp = self._dead_pid()
        log = self.root / "turn-unconf.zcode.jsonl"
        log.write_text(json.dumps({"type": "turn.completed", "sessionId": "sess_bench", "payload": {"response": "ok"}}) + "\n")
        gate_doc = self._gate_doc(res_id="res-retry-1", admitted="1")
        self.r.store.mark(self.agent.name, self.t["id"], "gate", json.dumps(gate_doc))
        a = self.r.store.create(self.agent.name, self.t["id"], "zcode", self.t["title"], mode="review")
        self.r._obs_home[a.id] = {"ZCODE_DATA_BASE_DIR": str(self.zdir)}
        self.assertTrue(self.r.store.update(
            a, state="running", pid=pid, stamp=stamp, turns=1, log_path=str(log), session_id="sess_bench",
        ))
        a = self.r.store.get(a.id)

        first_envs = []
        with mock.patch.object(self.r, "_run_hook",
                               side_effect=lambda cmd, env, timeout=60: first_envs.append(dict(env)) or (1, "", "down")):
            self.r.settle(a)
        self.assertEqual(first_envs[0].get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")
        # _prechange_end_meta was cleaned up in finally, yet pending release retains attestation
        self.assertNotIn(a.id, self.r._prechange_end_meta)
        pending = self.r._pending_releases(self.t["id"])
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["attestation"]["actual_model"], "glm-5.3")

        # _hook_env after settle cleanup still emits attestation while pending release exists
        after_env = self.r._hook_env(self.t["id"], "review", "end", a, gate_doc)
        self.assertEqual(after_env.get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")
        self.assertEqual(after_env.get("MESH_RUNNER_ACTUAL_FAMILY"), "glm")

        # Simulate runner restart (fresh AgentRunner sharing the same SQLite store)
        restarted = self.runner(self.mesh)
        pending[0]["next_at"] = "2020-01-01T00:00:00+00:00"
        restarted._save_pending(self.t["id"], pending)
        retry_envs = []
        with mock.patch.object(restarted, "_run_hook",
                               side_effect=lambda cmd, env, timeout=60: retry_envs.append(dict(env)) or (0, "RELEASE_CONFIRMED=1\n", "")):
            restarted.retry_gate_releases()
        self.assertEqual(len(retry_envs), 1)
        self.assertEqual(retry_envs[0].get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")
        self.assertEqual(retry_envs[0].get("MESH_RUNNER_ACTUAL_PROVIDER"), "zai")
        self.assertEqual(retry_envs[0].get("MESH_RUNNER_ACTUAL_FAMILY"), "glm")
        self.assertEqual(retry_envs[0].get("MESH_RUNNER_ACTUAL_SOURCE"), "adapter_turn_context")
        # Confirmed retry clears pending release and its stored attestation
        self.assertEqual(restarted._pending_releases(self.t["id"]), [])
        cleared_env = restarted._hook_env(self.t["id"], "review", "end", a, gate_doc)
        self.assertNotIn("MESH_RUNNER_ACTUAL_MODEL", cleared_env)

    def test_harness_only_incomplete_prechange_gate_never_settles_early_and_settle_reads_observed(self):
        pid, stamp = self._dead_pid()
        log = self.root / "turn-harness-only.zcode.jsonl"
        prompt = "REVIEW EXACT HARNESS ONLY"
        tok = "tok-harness-only"
        sha = hashlib.sha256(prompt.encode()).hexdigest()
        log.write_text(
            json.dumps({"type": "mesh_runner.prompt_ack", "token": tok, "sha256": sha}) + "\n"
            + json.dumps({"type": "turn.completed", "sessionId": "sess_bench", "payload": {"response": "ok"}}) + "\n"
        )
        harness_only_gate = {"RES_ID": "res-h-only", "RES_BACKEND": "server", "RES_ADMITTED": "1",
                             "RES_PRECHANGE_HARNESS": "zcode"}
        self.r.store.mark(self.agent.name, self.t["id"], "gate", json.dumps(harness_only_gate))
        a = self.r.store.create(self.agent.name, self.t["id"], "zcode", self.t["title"], mode="review")
        self.r._obs_home[a.id] = {"ZCODE_DATA_BASE_DIR": str(self.zdir)}
        intent = {"version": 1, "token": tok, "turn": 1, "log_path": str(log),
                  "sha256": sha, "prompt": prompt, "kind": "interactive"}
        self.assertTrue(self.r.store.update(
            a, state="running", pid=pid, stamp=stamp, turns=1,
            log_path=str(log), session_id="sess_bench", wait={"interactive_prompt_intent": intent},
        ))
        a = self.r.store.get(a.id)
        # Incomplete HARNESS-only PRE-CHANGE gate must fail closed before early release
        self.assertFalse(self.r._settles_on_its_ack(a))

        hook_envs = []
        with mock.patch.object(self.r, "_run_hook",
                               side_effect=lambda cmd, env, timeout=60: hook_envs.append(dict(env)) or (0, "RELEASE_CONFIRMED=1\n", "")):
            self.assertEqual(self.r._release_ended(), [a.id])
            self.assertEqual(hook_envs, [])
            self.assertNotEqual(self.r._gate_of(a), {})
            self.r.settle(self.r.store.get(a.id))
        self.assertEqual(len(hook_envs), 1)
        self.assertEqual(hook_envs[0].get("MESH_RUNNER_ACTUAL_MODEL"), "glm-5.3")

    def test_prechange_verdict_event_rejects_unattested_wrong_sha_and_accepts_bound_ship(self):
        tid = "95134349-ba5e-471d-b4a2-ba20f65832db"
        pid = "e93b8e1a-ee44-4399-8e8a-0bdda460b4a0"
        ws = "df814cd2-ca4b-47d6-9522-820e4eb47dc3"
        aid = "8652951d-8269-40f1-9f4f-e6ae70984817"
        author_id = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
        reviewer_id = "44444444-5555-4666-8777-888888888888"
        head_sha = "b68a8949980f25168e7dd7470c3e00f2e4d134a1"
        base_sha = "1111111122222222333333334444444455555555"
        art_sha = "404422689b4e0bf7cfbbac6755b65b4db437ab80ddfb91c6674bbe6b6fdea0ad"
        prov_rev = "b" * 64
        binding_fp = "e" * 64
        contract = {
            "version": 2,
            "scope": "PRE-CHANGE",
            "own_mr": None,
            "source_task_id": tid,
            "project_id": pid,
            "workspace_id": ws,
            "artifact_id": aid,
            "artifact_sha256": art_sha,
            "repo": "ops-repo",
            "head_sha": head_sha,
            "base_sha": base_sha,
            "provenance_revision": prov_rev,
            "source_mrs": ["https://git.entire.host/example/repo/-/merge_requests/1"],
        }
        digest = prechange_verdict.compute_prechange_digest(contract, "glm-zcode/account-1/subscription", binding_fp)
        result_comment = {
            "id": "res-1",
            "task_id": tid,
            "author_id": author_id,
            "author_type": "agent",
            "author_name": "ops-author",
            "created_at": "2026-12-01T12:00:00Z",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
            "body": ("**Result: review**\n\n"
                     "Unreviewed-delivery: exact PRE-CHANGE package\n"
                     "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)),
        }
        since = dt.datetime(2026, 12, 1, 12, 5, tzinfo=dt.timezone.utc)
        route_home = self.root / "runtime-catalog"
        route_home.mkdir(parents=True, exist_ok=True)

        t_obj = {
            "id": tid,
            "project_id": pid,
            "workspace_id": ws,
            "labels": ["kind:ops"],
            "pre_review_assignee_id": author_id,
        }
        mesh = FakeMesh([t_obj], max_concurrent=1)
        ar = self.runner(mesh)
        ar.me = {"id": author_id, "name": "ops-author", "slug": "ops-author"}

        def write_route(execution=None, *, ctr=None, dig=None, rec_patch=None):
            use_ctr = ctr or contract
            use_dig = dig or prechange_verdict.compute_prechange_digest(use_ctr, "glm-zcode/account-1/subscription", binding_fp)
            rec = {
                "version": 1,
                "kind": "prechange_task_profile",
                "lane": "reviewer-lane",
                "agent_id": reviewer_id,
                "task_id": tid,
                "project_id": pid,
                "workspace_id": ws,
                "author_lane": "ops-author",
                "author_id": author_id,
                "author_families": ["codex", "kimi"],
                "artifact_id": use_ctr["artifact_id"],
                "artifact_sha256": use_ctr["artifact_sha256"],
                "repo": "ops-repo",
                "head_sha": head_sha,
                "base_sha": base_sha,
                "provenance_revision": prov_rev,
                "profile_id": "glm-zcode/account-1/subscription",
                "harness": "zcode",
                "provider": "zai",
                "family": "glm",
                "binding_fingerprint": binding_fp,
                "prechange_digest": use_dig,
                "execution": execution,
            }
            if rec_patch:
                rec.update(rec_patch)
            (route_home / "prechange-routes.json").write_text(
                json.dumps({"schema_version": 1, "routes": {tid: rec}})
            )

        valid_exec = {
            "attempt": "att-1",
            "checkout_request_id": "req-1",
            "checkout_generation": 1,
            "reviewer_id": reviewer_id,
            "profile_id": "glm-zcode/account-1/subscription",
            "harness": "zcode",
            "actual_model": "glm-5.3",
            "actual_provider": "zai",
            "actual_family": "glm",
            "attestation_source": "adapter_turn_context",
            "prechange_digest": digest,
        }

        with mock.patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(route_home)}):
            # 1. Wrong SHA + missing route/execution receipt -> MUST reject
            wrong_sha_verdict = {
                "id": "v-bad-sha",
                "task_id": tid,
                "author_id": reviewer_id,
                "author_type": "agent",
                "author_name": "Reviewer",
                "created_at": "2026-12-01T12:10:00Z",
                "body": f"Verify: SHIP @{'a' * 40}",
            }
            self.assertEqual(ar._verdict_event([result_comment, wrong_sha_verdict], since, lambda: []), "")

            # 2. Exact HEAD SHA, but no execution receipt yet -> MUST reject
            good_ship_body = (
                f"Verify: SHIP @{head_sha}\n"
                f"source_task_id={tid} artifact_id={aid} sha256={art_sha} prechange_digest={digest}"
            )
            valid_comment = {
                "id": "v-good",
                "task_id": tid,
                "author_id": reviewer_id,
                "author_type": "agent",
                "author_name": "common-reviewer-codex",
                "created_at": "2026-12-01T12:10:00Z",
                "body": good_ship_body,
            }
            write_route(execution=None)
            self.assertEqual(ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj), "")

            # 3. Negative execution/provider/binding/inline-object cases -> all MUST reject
            for bad_exec, bad_comment in [
                ({**valid_exec, "actual_model": ""}, valid_comment),
                ({**valid_exec, "actual_provider": ""}, valid_comment),
                ({**valid_exec, "actual_provider": "openai"}, valid_comment),
                ({**valid_exec, "attestation_source": "config"}, valid_comment),
                ({**valid_exec, "actual_model": "gpt-6.1-sol", "actual_provider": "openai", "actual_family": "codex"}, valid_comment),
                ({**valid_exec, "prechange_digest": "d" * 64}, valid_comment),
                (valid_exec, {**valid_comment, "author_id": "other-reviewer"}),
                (valid_exec, {**valid_comment, "author_type": "user"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nsource_task_id={tid} artifact_id={aid} sha256={art_sha}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nsource_task_id={tid} sha256={art_sha} prechange_digest={digest}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nsource_task_id={tid} artifact_id={aid} prechange_digest={digest}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nartifact_id={'1' * 8}-1111-4111-8111-111111111111 sha256={art_sha} prechange_digest={digest}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nartifact_id={aid} sha256={'e' * 64} prechange_digest={digest}"}),
                (valid_exec, {**valid_comment, "body": f"Verify: SHIP @{head_sha}\nartifact_id={aid} sha256={art_sha} prechange_digest={'d' * 64}"}),
                (valid_exec, {**valid_comment, "body": "Review done: verdict SHIP"}),
            ]:
                write_route(execution=bad_exec)
                self.assertEqual(
                    ar._verdict_event([result_comment, bad_comment], since, lambda: [], task=t_obj),
                    "",
                    msg=f"expected rejection for {bad_exec!r} / {bad_comment!r}",
                )

            # Empty route provider must also reject even when actual_provider matches empty
            write_route(execution={**valid_exec, "actual_provider": ""}, rec_patch={"provider": ""})
            self.assertEqual(ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj), "")

            # 4. Corrupt route store -> fail closed
            (route_home / "prechange-routes.json").write_text("{corrupt")
            self.assertEqual(ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj), "")

            # 5. Valid route + native execution receipt + exact bound SHIP -> accepted
            write_route(execution=valid_exec)
            got = ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj)
            self.assertTrue(got.startswith("review verdict SHIP by common-reviewer-codex:"), got)
            self.assertTrue(ar._ship_since(t_obj, [result_comment, valid_comment], since))
            self.assertTrue(
                ar._review_event(t_obj, since, None, [result_comment, valid_comment]).startswith("review verdict SHIP by ")
            )

            # 5b. Package B on same HEAD: older A verdict (bound or SHA-only) & post-B verdict citing A MUST reject
            aid_b = "9763062e-9370-4102-a050-f7bf81095928"
            art_sha_b = "5" * 64
            contract_b = {**contract, "artifact_id": aid_b, "artifact_sha256": art_sha_b}
            digest_b = prechange_verdict.compute_prechange_digest(contract_b, "glm-zcode/account-1/subscription", binding_fp)
            self.assertNotEqual(digest, digest_b)
            result_b = {
                **result_comment,
                "id": "res-2",
                "created_at": "2026-12-01T12:20:00Z",
                "body": ("**Result: review**\n\n"
                         "Unreviewed-delivery: exact PRE-CHANGE package B\n"
                         "Prechange-ops-review: " + json.dumps(contract_b, sort_keys=True)),
            }
            exec_b = {**valid_exec, "attempt": "att-2", "checkout_request_id": "req-2", "checkout_generation": 2, "prechange_digest": digest_b}
            write_route(execution=exec_b, ctr=contract_b, dig=digest_b)
            sha_only_old = {**valid_comment, "id": "v-sha-old", "body": f"Verify: SHIP @{head_sha}"}
            self.assertEqual(ar._verdict_event([result_comment, valid_comment, result_b], since, lambda: [], task=t_obj), "")
            self.assertEqual(ar._verdict_event([result_comment, sha_only_old, result_b], since, lambda: [], task=t_obj), "")
            ship_a_after_b = {**valid_comment, "id": "v-a-late", "created_at": "2026-12-01T12:25:00Z"}
            self.assertEqual(ar._verdict_event([result_comment, result_b, ship_a_after_b], since, lambda: [], task=t_obj), "")
            ship_b = {
                **valid_comment,
                "id": "v-b-good",
                "created_at": "2026-12-01T12:30:00Z",
                "body": f"Verify: SHIP @{head_sha}\nsource_task_id={tid} artifact_id={aid_b} sha256={art_sha_b} prechange_digest={digest_b}",
            }
            got_b = ar._verdict_event([result_comment, valid_comment, result_b, ship_b], since, lambda: [], task=t_obj)
            self.assertTrue(got_b.startswith("review verdict SHIP by common-reviewer-codex:"), got_b)
            write_route(execution=valid_exec)

            # 6. Reviewer DO-NOT-SHIP on exact HEAD -> accepted so author wakes to fix; wrong actor or pre-Result ignored
            reject_comment = {
                "id": "v-reject",
                "task_id": tid,
                "author_id": reviewer_id,
                "author_type": "agent",
                "author_name": "common-reviewer-codex",
                "created_at": "2026-12-01T12:12:00Z",
                "body": f"Verify: DO-NOT-SHIP @{head_sha}\nP1 fix",
            }
            self.assertEqual(
                ar._verdict_event(
                    [result_comment, {**reject_comment, "author_id": "stranger"}], since, lambda: [], task=t_obj
                ),
                "",
            )
            self.assertEqual(
                ar._verdict_event(
                    [result_comment, {**reject_comment, "created_at": "2026-12-01T11:59:00Z"}],
                    dt.datetime(2026, 12, 1, 11, 50, tzinfo=dt.timezone.utc), lambda: [], task=t_obj
                ),
                "",
            )
            rej = ar._verdict_event([result_comment, reject_comment], since, lambda: [], task=t_obj)
            self.assertTrue(rej.startswith("review verdict DO-NOT-SHIP by common-reviewer-codex:"), rej)

            # 6b. P1 regression: missing author_id in route_record & task.pre_review_assignee_id MUST reject
            # even when reviewer posts both Prechange-ops-review Result and Verify: SHIP
            self_result = {
                **result_comment,
                "id": "res-self",
                "author_id": reviewer_id,
                "author_name": "reviewer",
                "created_at": "2026-12-01T12:08:00Z",
            }
            self_ship = {
                **valid_comment,
                "id": "v-self-ship",
                "author_name": "reviewer",
                "created_at": "2026-12-01T12:10:00Z",
            }
            t_no_author = {**t_obj}
            t_no_author.pop("pre_review_assignee_id", None)
            write_route(execution=valid_exec, rec_patch={"author_id": ""})
            self.assertEqual(ar._verdict_event([self_result, self_ship], since, lambda: [], task=None), "")
            self.assertEqual(ar._verdict_event([self_result, self_ship], since, lambda: [], task=t_no_author), "")
            # Incomplete route record without author_id or binding_fingerprint rejects even with real author Result + task
            self.assertEqual(ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj), "")
            write_route(execution=valid_exec, rec_patch={"binding_fingerprint": ""})
            self.assertEqual(ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj), "")
            # Self Result with known author_id rejects; original author + independent reviewer succeeds
            write_route(execution=valid_exec)
            self.assertEqual(ar._verdict_event([self_result, self_ship], since, lambda: [], task=t_obj), "")
            self.assertEqual(
                ar._verdict_event(
                    [result_comment, valid_comment], since, lambda: [],
                    task={**t_obj, "pre_review_assignee_id": "other-author-id"},
                ),
                "",
            )
            self.assertTrue(
                ar._verdict_event([result_comment, valid_comment], since, lambda: [], task=t_obj)
                .startswith("review verdict SHIP by ")
            )

            # 7. Positive control: ordinary no-MR research without Prechange-ops-review stays untouched
            other_tid = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
            other_ship = {
                "id": "v-ord",
                "task_id": other_tid,
                "author_id": reviewer_id,
                "author_type": "agent",
                "author_name": "Reviewer",
                "created_at": "2026-12-01T12:10:00Z",
                "body": f"Verify: SHIP @{'b' * 40}",
            }
            self.assertTrue(ar._verdict_event([other_ship], since, lambda: []).startswith("review verdict SHIP by "))

    def test_prechange_task_persistence_survives_route_disappearance_and_requires_full_gate(self):
        tid_pre = "95134349-ba5e-471d-b4a2-ba20f65832db"
        tid_ord = "11111111-2222-4333-8444-555555555555"
        author_id = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
        reviewer_id = "44444444-5555-4666-8777-888888888888"
        contract = {
            "version": 2,
            "scope": "PRE-CHANGE",
            "own_mr": None,
            "source_task_id": tid_pre,
            "project_id": "e93b8e1a-ee44-4399-8e8a-0bdda460b4a0",
            "workspace_id": "df814cd2-ca4b-47d6-9522-820e4eb47dc3",
            "artifact_id": "8652951d-8269-40f1-9f4f-e6ae70984817",
            "artifact_sha256": "404422689b4e0bf7cfbbac6755b65b4db437ab80ddfb91c6674bbe6b6fdea0ad",
            "repo": "ops-repo",
            "head_sha": "b68a8949980f25168e7dd7470c3e00f2e4d134a1",
            "base_sha": "1111111122222222333333334444444455555555",
            "provenance_revision": "b" * 64,
            "source_mrs": [],
        }
        pre_result = {
            "id": "res-pre-1",
            "task_id": tid_pre,
            "author_id": author_id,
            "author_type": "agent",
            "created_at": "2026-12-01T12:00:00Z",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
            "body": ("**Result: review**\n\nUnreviewed-delivery: exact\n"
                     "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)),
        }
        t_pre = {"id": tid_pre, "project_id": contract["project_id"], "workspace_id": contract["workspace_id"],
                 "labels": ["kind:ops"], "pre_review_assignee_id": author_id,
                 "status_id": "review", "assignee_id": reviewer_id}
        t_ord = {"id": tid_ord, "project_id": contract["project_id"], "workspace_id": contract["workspace_id"],
                 "labels": [], "status_id": "review", "assignee_id": reviewer_id}
        mesh = FakeMesh([t_pre, t_ord])
        mesh.comment_log[tid_pre] = [pre_result]
        mesh.comment_log[tid_ord] = [{"id": "c-ord", "task_id": tid_ord, "author_id": "a", "body": "**Result: review**"}]

        ar = self.runner(mesh)
        ar.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
        ar.alt_adapters = {"zcode": ZCodeAdapter()}
        route_home = self.root / "missing-route-home"
        route_home.mkdir(parents=True, exist_ok=True)
        with mock.patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(route_home)}):
            # 1. Previously seen prechange env persists across subsequent empty _fresh_env when route vanishes
            with mock.patch.object(ar, "_read_env", return_value={
                runner_mod.HARNESS_VAR: "zcode",
                runner_mod.TASK_PROFILE_VAR: "glm-zcode/account-1/subscription",
                runner_mod.PRECHANGE_DIGEST_VAR: "e" * 64,
            }):
                ar._fresh_env(tid_pre, reason="start")
            with mock.patch.object(ar, "_read_env", return_value={runner_mod.HARNESS_VAR: "codex"}):
                empty_env = ar._fresh_env(tid_pre, reason="resume")
            self.assertEqual(ar._prechange_digest, "")
            self.assertNotEqual(
                ar._prechange_env_mismatch({}, empty_env, "codex", task_id=tid_pre, mode="review"), "",
            )
            # Ordinary task on the same runner stays unaffected
            with mock.patch.object(ar, "_read_env", return_value={runner_mod.HARNESS_VAR: "codex"}):
                ord_env = ar._fresh_env(tid_ord, reason="start")
            self.assertEqual(ar._prechange_env_mismatch({}, ord_env, "codex", task_id=tid_ord, mode="review"), "")
            # Author's work turn on the prechange card stays allowed without reviewer gate
            self.assertEqual(ar._prechange_env_mismatch({}, empty_env, "codex", task_id=tid_pre, mode="work"), "")

            # 2. Fresh runner after restart without route store: Mesh PRE-CHANGE v2 marker alone requires full gate
            fresh = self.runner(mesh)
            fresh.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            fresh.agent.start_gate_command = []
            r_no_hook, _ = fresh._gate("reserve", tid_pre, "review")
            self.assertIn("capable start gate", r_no_hook)
            self.assertEqual(fresh._gate("reserve", tid_ord, "review"), ("", {}))
            self.assertEqual(fresh._gate("reserve", tid_pre, "work"), ("", {}))

            fresh.agent.start_gate_command = ["true"]
            with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=r1\n", "")):
                r_empty_gate, _ = fresh._gate("reserve", tid_pre, "review")
                self.assertIn("not confirmed", r_empty_gate)
                self.assertEqual(fresh._gate("reserve", tid_ord, "review")[0], "")

            full_out = ("RES_ID=r2\nRES_PRECHANGE_PROFILE=glm-zcode/account-1/subscription\n"
                        "RES_PRECHANGE_HARNESS=zcode\nRES_PRECHANGE_DIGEST=" + "d" * 64 + "\n")
            with mock.patch.object(fresh, "_run_hook", return_value=(0, full_out, "")):
                ok_res, gate_res = fresh._gate("reserve", tid_pre, "review")
                self.assertEqual(ok_res, "")
                # admit without RES_PRECHANGE_ADMITTED=1 must still fail closed
                no_adm, _ = fresh._gate("admit", tid_pre, "review", None, gate_res)
                self.assertIn("admit", no_adm)
            with mock.patch.object(fresh, "_run_hook", return_value=(0, full_out + "RES_PRECHANGE_ADMITTED=1\n", "")):
                ok_adm, _ = fresh._gate("admit", tid_pre, "review", None, gate_res)
                self.assertEqual(ok_adm, "")

            # 3. _spawn holds fail-closed when gate/env markers vanish
            a = fresh.store.create(fresh.agent.name, tid_pre, "codex", "prechange", mode="review")
            with mock.patch.object(fresh, "_read_env", return_value={runner_mod.HARNESS_VAR: "codex"}), \
                 mock.patch.object(fresh, "_release_checkout"), \
                 mock.patch.object(fresh, "_turn_end", return_value=True):
                self.assertFalse(fresh._spawn(a, "review", resume=False, expect=("starting",)))
            held = fresh.store.get(a.id)
            self.assertEqual(held.state, "ready")
            self.assertIn("prechange route drifted", held.note)

            # 4. Author accepting own card after valid independent SHIP is NOT blocked on author's lane
            binding_fp = "f" * 64
            digest = prechange_verdict.compute_prechange_digest(contract, "glm-zcode/account-1/subscription", binding_fp)
            (route_home / "prechange-routes.json").write_text(json.dumps({
                "schema_version": 1,
                "routes": {
                    tid_pre: {
                        "version": 1, "kind": "prechange_task_profile", "lane": "common-reviewer-codex",
                        "agent_id": reviewer_id, "task_id": tid_pre, "project_id": contract["project_id"],
                        "workspace_id": contract["workspace_id"], "author_id": author_id,
                        "author_families": ["codex", "kimi"], "artifact_id": contract["artifact_id"],
                        "artifact_sha256": contract["artifact_sha256"], "repo": contract["repo"],
                        "head_sha": contract["head_sha"], "base_sha": contract["base_sha"],
                        "provenance_revision": contract["provenance_revision"],
                        "profile_id": "glm-zcode/account-1/subscription", "harness": "zcode",
                        "provider": "zai", "family": "glm", "binding_fingerprint": binding_fp,
                        "prechange_digest": digest,
                        "execution": {
                            "attempt": "att-rev", "checkout_request_id": "req-rev", "checkout_generation": 1,
                            "reviewer_id": reviewer_id, "profile_id": "glm-zcode/account-1/subscription",
                            "harness": "zcode", "actual_model": "glm-5.3", "actual_provider": "zai",
                            "actual_family": "glm", "attestation_source": "adapter_turn_context",
                            "prechange_digest": digest,
                        },
                    }
                },
            }))
            author_runner = self.runner(mesh)
            author_runner.agent = SimpleNamespace(**{**vars(author_runner.agent), "name": "ops-author", "start_gate_command": []})
            author_runner.me = {"id": author_id, "name": "ops-author", "slug": "ops-author"}
            # Before SHIP, author cannot bypass
            self.assertIn("capable start gate", author_runner._gate("reserve", tid_pre, "review")[0])
            # After valid independent SHIP, author acceptance proceeds without reviewer gate
            mesh.comment_log[tid_pre].append({
                "id": "v-ship-auth", "task_id": tid_pre, "author_id": reviewer_id,
                "author_type": "agent", "author_name": "common-reviewer-codex",
                "created_at": "2026-12-01T12:10:00Z",
                "body": (f"Verify: SHIP @{contract['head_sha']}\n"
                         f"artifact_id={contract['artifact_id']} sha256={contract['artifact_sha256']} "
                         f"prechange_digest={digest}"),
            })
            self.assertEqual(author_runner._gate("reserve", tid_pre, "review"), ("", {}))

            # The next phase submits a regular linked GitLab MR on the same card.
            t_pre["labels"] = ["kind:change"]
            mr_url = "https://gitlab.example.test/example/ops/-/merge_requests/51"
            mesh.links = {tid_pre: [{"provider": "gitlab", "link_type": "pr", "status": "open", "url": mr_url}]}
            mr_result = {
                **pre_result,
                "id": "res-mr",
                "created_at": "2026-12-14T06:43:11Z",
                "metadata": {"command": "finish_task", "result_kind": "change", "to": "review"},
                "body": "**Result: review** · result kind `change`\n\nMR: " + mr_url,
            }
            mesh.comment_log[tid_pre].append(mr_result)
            route_path = route_home / "prechange-routes.json"
            route_doc = json.loads(route_path.read_text())
            route_doc["known_tasks"] = {tid_pre: 1}

            # A change result cannot replace an unsigned legacy route.
            signed = mesh.comment_log[tid_pre].pop(-2)
            with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=mr\n", "")):
                self.assertIn("admission was not confirmed", fresh._gate("reserve", tid_pre, "review")[0])
            mesh.comment_log[tid_pre].insert(-1, signed)

            # A route with an explicit active state still requires PRE-CHANGE admission.
            legacy_route = route_doc["routes"][tid_pre]
            route_doc["routes"][tid_pre] = {**legacy_route, "state": "active"}
            route_path.write_text(json.dumps(route_doc))
            with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=mr\n", "")):
                self.assertIn("admission was not confirmed", fresh._gate("reserve", tid_pre, "review")[0])
            route_doc["routes"][tid_pre] = legacy_route

            for keep_route in (True, False):
                with self.subTest(legacy_route_still_present=keep_route):
                    if not keep_route:
                        route_doc["routes"] = {}
                    route_path.write_text(json.dumps(route_doc))
                    self.assertEqual(fresh._prechange_task_status(tid_pre, "review"), ("no", ""))
                    with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=mr\n", "")):
                        self.assertEqual(fresh._gate("reserve", tid_pre, "review"), ("", {"RES_ID": "mr"}))
                        self.assertEqual(fresh._gate("admit", tid_pre, "review")[0], "")
                    self.assertEqual(fresh._prechange_env_mismatch(
                        {}, {}, "codex", task_id=tid_pre, mode="review"), "")

            with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=mr\n", "")):
                for key, value in (("status", "closed"), ("provider", "github")):
                    with self.subTest(key=key, value=value):
                        link = mesh.links[tid_pre][0]
                        mesh.links[tid_pre] = [{**link, key: value}]
                        self.assertIn("admission was not confirmed", fresh._gate("reserve", tid_pre, "review")[0])
                        mesh.links[tid_pre] = [link]
                mesh.comment_log[tid_pre][-1] = {**mr_result, "metadata": {}}
                self.assertIn("admission was not confirmed", fresh._gate("reserve", tid_pre, "review")[0])
                mesh.comment_log[tid_pre][-1] = mr_result

            # A new PRE-CHANGE result after the MR restores the requirement even with the MR still open.
            mesh.comment_log[tid_pre].append({
                **pre_result, "id": "res-pre-2", "created_at": "2026-12-15T08:00:00Z",
            })
            with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=mr\n", "")):
                self.assertIn("admission was not confirmed", fresh._gate("reserve", tid_pre, "review")[0])

    def test_first_observation_mesh_error_fails_closed_without_poisoning_ordinary_recovery(self):
        from mesh_runner.mesh import MeshError

        tid_pre = "95134349-ba5e-471d-b4a2-ba20f65832db"
        tid_ord = "11111111-2222-4333-8444-555555555555"
        author_id = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
        reviewer_id = "44444444-5555-4666-8777-888888888888"
        contract = {
            "version": 2,
            "scope": "PRE-CHANGE",
            "own_mr": None,
            "source_task_id": tid_pre,
            "project_id": "e93b8e1a-ee44-4399-8e8a-0bdda460b4a0",
            "workspace_id": "df814cd2-ca4b-47d6-9522-820e4eb47dc3",
            "artifact_id": "8652951d-8269-40f1-9f4f-e6ae70984817",
            "artifact_sha256": "404422689b4e0bf7cfbbac6755b65b4db437ab80ddfb91c6674bbe6b6fdea0ad",
            "repo": "ops-repo",
            "head_sha": "b68a8949980f25168e7dd7470c3e00f2e4d134a1",
            "base_sha": "1111111122222222333333334444444455555555",
            "provenance_revision": "b" * 64,
            "source_mrs": [],
        }
        pre_result = {
            "id": "res-pre-1",
            "task_id": tid_pre,
            "author_id": author_id,
            "author_type": "agent",
            "created_at": "2026-12-01T12:00:00Z",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
            "body": ("**Result: review**\n\nUnreviewed-delivery: exact\n"
                     "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)),
        }
        t_pre = {"id": tid_pre, "project_id": contract["project_id"], "workspace_id": contract["workspace_id"],
                 "labels": ["kind:ops"], "pre_review_assignee_id": author_id,
                 "status_id": "review", "assignee_id": reviewer_id}
        t_ord = {"id": tid_ord, "project_id": contract["project_id"], "workspace_id": contract["workspace_id"],
                 "labels": [], "status_id": "review", "assignee_id": reviewer_id}
        mesh = FakeMesh([t_pre, t_ord])
        mesh.comment_log[tid_pre] = [pre_result]
        mesh.comment_log[tid_ord] = [{"id": "c-ord", "task_id": tid_ord, "author_id": "a", "body": "**Result: review**"}]

        route_home = self.root / "first-obs-empty-home"
        route_home.mkdir(parents=True, exist_ok=True)
        with mock.patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(route_home)}):
            fresh = self.runner(mesh)
            fresh.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            fresh.agent.start_gate_command = []
            # 1. First observation with MeshError on comments MUST fail closed across _gate, _prechange_env_mismatch, _spawn
            with mock.patch.object(mesh, "comments", side_effect=MeshError(503, "comments unavailable")):
                res_reason, res_gate = fresh._gate("reserve", tid_pre, "review")
                self.assertIn("Mesh comments unreadable", res_reason)
                self.assertEqual(res_gate, {})
                self.assertTrue(fresh._gate_task_only)
                adm_reason, _ = fresh._gate("admit", tid_pre, "review")
                self.assertIn("Mesh comments unreadable", adm_reason)
                self.assertIn("Mesh comments unreadable", fresh._prechange_env_mismatch(
                    {}, {runner_mod.HARNESS_VAR: "codex"}, "codex", task_id=tid_pre, mode="review",
                ))
                # Even with a hook returning rc=0 without RES_PRECHANGE_*, unknown comment state refuses
                fresh.agent.start_gate_command = ["true"]
                with mock.patch.object(fresh, "_run_hook", return_value=(0, "RES_ID=r1\n", "")):
                    hook_reason, _ = fresh._gate("reserve", tid_pre, "review")
                    self.assertIn("Mesh comments unreadable", hook_reason)
                fresh.agent.start_gate_command = []
                # _spawn holds fail-closed without executing child
                a = fresh.store.create(fresh.agent.name, tid_pre, "codex", "prechange-err", mode="review")
                with mock.patch.object(fresh, "_read_env", return_value={runner_mod.HARNESS_VAR: "codex"}), \
                     mock.patch.object(fresh, "_release_checkout"), \
                     mock.patch.object(fresh, "_turn_end", return_value=True):
                    self.assertFalse(fresh._spawn(a, "review", resume=False, expect=("starting",)))
                self.assertEqual(fresh.store.get(a.id).state, "ready")
                # Work mode remains unblocked
                self.assertEqual(fresh._gate("reserve", tid_pre, "work"), ("", {}))
            # Failed read must not poison PRECHANGE_TASK_MARK on either card
            self.assertIsNone(fresh.store.mark(fresh.agent.name, tid_pre, runner_mod.PRECHANGE_TASK_MARK))
            self.assertIsNone(fresh.store.mark(fresh.agent.name, tid_ord, runner_mod.PRECHANGE_TASK_MARK))

            # 2. Recovery: ordinary card stays ordinary; typed PRE-CHANGE v2 card requires capable gate
            self.assertEqual(fresh._gate("reserve", tid_ord, "review"), ("", {}))
            self.assertEqual(fresh._prechange_env_mismatch(
                {}, {runner_mod.HARNESS_VAR: "codex"}, "codex", task_id=tid_ord, mode="review",
            ), "")
            self.assertIn("capable start gate", fresh._gate("reserve", tid_pre, "review")[0])
            self.assertTrue(fresh.store.mark(fresh.agent.name, tid_pre, runner_mod.PRECHANGE_TASK_MARK)[0])

            # 3. MeshError on mesh.task after marker detection also fails closed without caching mark
            fresh.store.mark(fresh.agent.name, tid_pre, runner_mod.PRECHANGE_TASK_MARK, "")
            fresh2 = self.runner(mesh)
            fresh2.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            fresh2.agent.start_gate_command = []
            with mock.patch.object(mesh, "task", side_effect=MeshError(503, "task unavailable")):
                self.assertIn("Mesh task unreadable", fresh2._gate("reserve", tid_pre, "review")[0])
                self.assertIn("Mesh task unreadable", fresh2._prechange_env_mismatch(
                    {}, {runner_mod.HARNESS_VAR: "codex"}, "codex", task_id=tid_pre, mode="review",
                ))
            self.assertEqual(fresh2.store.mark(fresh2.agent.name, tid_pre, runner_mod.PRECHANGE_TASK_MARK), ("", fresh2.store.mark(fresh2.agent.name, tid_pre, runner_mod.PRECHANGE_TASK_MARK)[1]))

            # 4. Long thread (>= 20 newer comments after Prechange-ops-review) still discovers marker via comments_all
            mesh.comment_log[tid_pre].extend(
                {"id": f"pad-{i}", "task_id": tid_pre, "author_id": "a", "body": f"note {i}"}
                for i in range(25)
            )
            fresh3 = self.runner(mesh)
            fresh3.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            fresh3.agent.start_gate_command = []
            self.assertIn("capable start gate", fresh3._gate("reserve", tid_pre, "review")[0])

    def test_verdict_event_rejects_bare_ship_after_route_and_marker_loss_via_durable_mark(self):
        tid_pre = "95134349-ba5e-471d-b4a2-ba20f65832db"
        tid_ord = "11111111-2222-4333-8444-555555555555"
        author_id = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
        reviewer_id = "44444444-5555-4666-8777-888888888888"
        pid = "e93b8e1a-ee44-4399-8e8a-0bdda460b4a0"
        ws = "df814cd2-ca4b-47d6-9522-820e4eb47dc3"
        aid = "8652951d-8269-40f1-9f4f-e6ae70984817"
        head_sha = "b68a8949980f25168e7dd7470c3e00f2e4d134a1"
        base_sha = "1111111122222222333333334444444455555555"
        art_sha = "404422689b4e0bf7cfbbac6755b65b4db437ab80ddfb91c6674bbe6b6fdea0ad"
        prov_rev = "b" * 64
        binding_fp = "e" * 64
        contract = {
            "version": 2,
            "scope": "PRE-CHANGE",
            "own_mr": None,
            "source_task_id": tid_pre,
            "project_id": pid,
            "workspace_id": ws,
            "artifact_id": aid,
            "artifact_sha256": art_sha,
            "repo": "ops-repo",
            "head_sha": head_sha,
            "base_sha": base_sha,
            "provenance_revision": prov_rev,
            "source_mrs": [],
        }
        digest = prechange_verdict.compute_prechange_digest(contract, "glm-zcode/account-1/subscription", binding_fp)
        pre_result = {
            "id": "res-pre-1",
            "task_id": tid_pre,
            "author_id": author_id,
            "author_type": "agent",
            "author_name": "ops-author",
            "created_at": "2026-12-01T12:00:00Z",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
            "body": ("**Result: review**\n\nUnreviewed-delivery: exact\n"
                     "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)),
        }
        t_pre = {"id": tid_pre, "project_id": pid, "workspace_id": ws, "labels": ["kind:ops"],
                 "pre_review_assignee_id": author_id, "status_id": "review", "assignee_id": author_id}
        t_ord = {"id": tid_ord, "project_id": pid, "workspace_id": ws, "labels": [],
                 "status_id": "review", "assignee_id": author_id}
        mesh = FakeMesh([t_pre, t_ord])
        since = dt.datetime(2026, 12, 1, 12, 5, tzinfo=dt.timezone.utc)
        bare_ship = {
            "id": "v-bare-ship",
            "task_id": tid_pre,
            "author_id": reviewer_id,
            "author_type": "agent",
            "author_name": "Reviewer",
            "created_at": "2026-12-01T12:10:00Z",
            "body": f"Verify: SHIP @{'b' * 40}",
        }
        bare_reject = {
            "id": "v-bare-reject",
            "task_id": tid_pre,
            "author_id": reviewer_id,
            "author_type": "agent",
            "author_name": "Reviewer",
            "created_at": "2026-12-01T12:11:00Z",
            "body": f"Verify: DO-NOT-SHIP @{'b' * 40}\nP1",
        }
        ord_ship = {
            "id": "v-ord-ship",
            "task_id": tid_ord,
            "author_id": reviewer_id,
            "author_type": "agent",
            "author_name": "Reviewer",
            "created_at": "2026-12-01T12:10:00Z",
            "body": f"Verify: SHIP @{'b' * 40}",
        }
        route_home = self.root / "empty-route-home"
        route_home.mkdir(parents=True, exist_ok=True)
        with mock.patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(route_home)}):
            ar = self.runner(mesh)
            ar.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            ar._remember_prechange_task(
                tid_pre, profile="glm-zcode/account-1/subscription",
                digest="e" * 64, harness="zcode", mode="review",
            )
            self.assertEqual(ar._prechange_task_status(tid_pre, "review"), ("yes", ""))
            # Same process, empty route store and bare verdict without Prechange-ops-review marker -> MUST reject
            self.assertEqual(ar._verdict_event([bare_ship], since, lambda: [], task=t_pre), "")
            self.assertEqual(ar._verdict_event([bare_reject], since, lambda: [], task=t_pre), "")
            self.assertEqual(ar._verdict_event([bare_ship], since, lambda: ["b" * 40], task=t_pre), "")

            # Restarted runner (no _prechange_tasks in memory): durable SQLite mark still blocks bare verdict
            fresh = self.runner(mesh)
            fresh.me = {"id": reviewer_id, "name": "builder", "slug": "builder"}
            self.assertEqual(fresh._prechange_task_status(tid_pre, "review"), ("yes", ""))
            self.assertEqual(fresh._verdict_event([bare_ship], since, lambda: [], task=t_pre), "")
            self.assertEqual(fresh._verdict_event([bare_ship], since, lambda: []), "")
            self.assertFalse(fresh._ship_since(t_pre, [bare_ship], since))
            self.assertEqual(fresh._review_event(t_pre, since, None, [bare_ship]), "")

            # Cross-lane author runner sharing the same Store also rejects bare verdict after route/marker loss
            author_runner = self.runner(mesh)
            author_runner.agent = SimpleNamespace(**{**vars(author_runner.agent), "name": "ops-author", "start_gate_command": []})
            author_runner.me = {"id": author_id, "name": "ops-author", "slug": "ops-author"}
            self.assertEqual(author_runner._verdict_event([bare_ship], since, lambda: [], task=t_pre), "")
            self.assertFalse(author_runner._ship_since(t_pre, [bare_ship], since))
            self.assertFalse(author_runner._review_event(t_pre, since, None, [bare_ship]).startswith("review verdict "))
            self.assertIn("capable start gate", author_runner._gate("reserve", tid_pre, "review")[0])
            fake_attempt = author_runner.store.create(author_runner.agent.name, tid_pre, "codex", "prechange", mode="review")
            mesh.comment_log[tid_pre] = [bare_ship]
            self.assertFalse(author_runner._ship_on_head(fake_attempt, {"sha": "b" * 40}, "g/p!1"))

            # Long thread (>= 20 newer comments) without marker in recent tail:
            # 1) without route -> rejects bare SHIP; 2) with valid route & attested bound SHIP -> still accepts via comments_all
            pad = [
                {"id": f"pad-{i}", "task_id": tid_pre, "author_id": "a", "created_at": "2026-12-01T12:06:00Z", "body": f"note {i}"}
                for i in range(25)
            ]
            mesh.comment_log[tid_pre] = [pre_result, *pad, bare_ship]
            self.assertEqual(author_runner._verdict_event([*pad, bare_ship], since, lambda: [], task=t_pre), "")
            # Missing route record with contract present must still fail closed on DO-NOT-SHIP/BLOCKED
            self.assertEqual(ar._verdict_event([pre_result, bare_reject], since, lambda: [], task=t_pre), "")

            valid_ship = {
                "id": "v-valid-ship",
                "task_id": tid_pre,
                "author_id": reviewer_id,
                "author_type": "agent",
                "author_name": "common-reviewer-codex",
                "created_at": "2026-12-01T12:15:00Z",
                "body": f"Verify: SHIP @{head_sha}\nsource_task_id={tid_pre} artifact_id={aid} sha256={art_sha} prechange_digest={digest}",
            }
            (route_home / "prechange-routes.json").write_text(json.dumps({
                "schema_version": 1,
                "routes": {
                    tid_pre: {
                        "version": 1, "kind": "prechange_task_profile", "lane": "common-reviewer-codex",
                        "agent_id": reviewer_id, "task_id": tid_pre, "project_id": pid,
                        "workspace_id": ws, "author_id": author_id, "author_families": ["codex", "kimi"],
                        "artifact_id": aid, "artifact_sha256": art_sha, "repo": "ops-repo",
                        "head_sha": head_sha, "base_sha": base_sha, "provenance_revision": prov_rev,
                        "profile_id": "glm-zcode/account-1/subscription", "harness": "zcode",
                        "provider": "zai", "family": "glm", "binding_fingerprint": binding_fp,
                        "prechange_digest": digest,
                        "execution": {
                            "attempt": "att-1", "checkout_request_id": "req-1", "checkout_generation": 1,
                            "reviewer_id": reviewer_id, "profile_id": "glm-zcode/account-1/subscription",
                            "harness": "zcode", "actual_model": "glm-5.3", "actual_provider": "zai",
                            "actual_family": "glm", "attestation_source": "adapter_turn_context",
                            "prechange_digest": digest,
                        },
                    }
                },
            }))
            # Missing contract with route record present must still fail closed on DO-NOT-SHIP/BLOCKED
            mesh.comment_log[tid_pre] = [bare_reject]
            self.assertEqual(ar._verdict_event([bare_reject], since, lambda: [], task=t_pre), "")
            mesh.comment_log[tid_pre] = [pre_result, *pad, valid_ship]
            self.assertTrue(
                author_runner._verdict_event([*pad, valid_ship], since, lambda: [], task=t_pre)
                .startswith("review verdict SHIP by common-reviewer-codex:")
            )
            self.assertEqual(author_runner._gate("reserve", tid_pre, "review"), ("", {}))

            # Positive control: ordinary unmarked card still accepts bare SHIP across restarted/author runners
            self.assertTrue(fresh._verdict_event([ord_ship], since, lambda: [], task=t_ord).startswith("review verdict SHIP by "))
            self.assertTrue(author_runner._verdict_event([ord_ship], since, lambda: [], task=t_ord).startswith("review verdict SHIP by "))


if __name__ == "__main__":
    unittest.main()
