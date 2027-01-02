"""Idle CPU and held-card env_command avoidance tests."""
import json
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fakes import FakeMesh, task
from test_runner import Bench
from mesh_runner import runner_env, shared_result_resume
from mesh_runner.adapters import neurohub
from mesh_runner.neurohub_work import TaskEnvHeld
from mesh_runner.runner import GATE_RELEASE_PENDING
from mesh_runner.start_gate import GATE_HOLD_SECONDS
from mesh_runner.store import Store


class ResumeHeldSkipsEnvCommand(Bench):
    def test_local_writer_hold_skips_fresh_env_and_wakes_when_cleared(self):
        t = task(1)
        mesh = FakeMesh([t])
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create(self.agent.name, t["id"], self.agent.harness, t["title"])
        r.store.update(a, state="ready", session_id="s-1")
        r.store.mark(
            self.agent.name,
            t["id"],
            GATE_RELEASE_PENDING,
            json.dumps([{"gate": {"RES_ID": "r1"}, "escalated": True}]),
        )

        env_calls: list[tuple] = []
        orig_fresh = r._fresh_env

        def spy_fresh(*args, **kwargs):
            env_calls.append((args, kwargs))
            return orig_fresh(*args, **kwargs)

        with patch.object(r, "_fresh_env", side_effect=spy_fresh):
            r._resume_one(r.store.get(a.id))

        self.assertEqual(env_calls, [], "local_writer hold must not invoke env_command")
        self.assertGreater(r._resume_hold.get(a.id, 0), time.monotonic())
        self.assertIn("card writer still active", r._resume_hold_reason.get(a.id, ""))

        # Once the writer clears and the hold expires, resume proceeds to _fresh_env.
        r.store.mark(self.agent.name, t["id"], GATE_RELEASE_PENDING, "")
        r._clear_resume_hold(a.id)
        with patch.object(r, "_fresh_env", side_effect=spy_fresh), \
             patch.object(r, "_launch_ready", return_value=False):
            r._resume_one(r.store.get(a.id))

        self.assertEqual(len(env_calls), 1)
        self.assertEqual(env_calls[0][1].get("reason"), "resume")

    def test_expired_non_flag_human_hold_rechecks_gate_before_fresh_env(self):
        t = task(2)
        t["human_gate"] = False
        mesh = FakeMesh([t])
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create(self.agent.name, t["id"], self.agent.harness, t["title"])
        r.store.update(a, state="ready", session_id="s-2")

        # Simulate an expired standing human-decision hold (e.g. comment-ask without human_gate=True).
        sig = r._coord("gate").gate_signature(t)
        r._resume_gate_hold[a.id] = (
            "waits for a human decision: comment-ask:123",
            time.monotonic() - 10,
            sig,
            None,
        )

        env_calls: list[tuple] = []
        gate_first_calls: list[str] = []

        def fake_gate_first(attempt, task_obj):
            gate_first_calls.append(attempt.id)
            return "waits for a human decision: comment-ask:123"

        with patch.object(r, "_fresh_env", side_effect=lambda *a, **kw: env_calls.append((a, kw)) or {}), \
             patch.object(r._coord("gate"), "resume_gate_first", side_effect=fake_gate_first):
            r._resume_one(r.store.get(a.id))

        self.assertEqual(gate_first_calls, [a.id])
        self.assertEqual(env_calls, [], "re-held comment-ask card must not invoke env_command")

        # When the gate lifts (returns ""), resume proceeds to _fresh_env.
        r._resume_gate_hold[a.id] = (
            "waits for a human decision: comment-ask:123",
            time.monotonic() - 10,
            sig,
            None,
        )
        with patch.object(r, "_fresh_env", side_effect=lambda *a, **kw: env_calls.append((a, kw)) or {}), \
             patch.object(r._coord("gate"), "resume_gate_first", return_value=""), \
             patch.object(r, "_launch_ready", return_value=False):
            r._resume_one(r.store.get(a.id))

        self.assertEqual(len(env_calls), 1)

    def test_retired_shared_result_intent_does_not_trigger_legacy_handoff(self):
        t = task(5)
        mesh = FakeMesh([t])
        r = self.runner(mesh)
        r.refresh_me()
        r.cfg.shared_result_waits = True
        r.cfg.shared_result_native_readback = True
        r._routed_harness = "codex"
        a = r.store.create(self.agent.name, t["id"], "claude", t["title"])
        r.store.update(
            a,
            state="ready",
            session_id="s-5",
            wait={
                "kind": "shared_result",
                "interactive_prompt_intent": {"harness": "claude", "retryable": True, "session_id": "s-5"},
            },
        )

        def fake_retire(attempt):
            attempt.wait.pop("interactive_prompt_intent", None)

        prepare_calls: list[str] = []

        def fake_prepare(runner_obj, attempt):
            prepare_calls.append(attempt.id)
            return None  # stop cleanly right after reaching shared_result_resume.prepare

        with patch.object(r, "_fresh_env", return_value={}), \
             patch.object(r, "_launch_ready", return_value=True), \
             patch.object(r._coord("life"), "retire_proven_unsent_intent", side_effect=fake_retire), \
             patch.object(shared_result_resume, "prepare", side_effect=fake_prepare):
            r._resume_one(r.store.get(a.id))

        self.assertEqual(prepare_calls, [a.id], "retired intent must not trigger legacy handoff hold")
        self.assertNotIn("legacy unsent writer", r._resume_hold_reason.get(a.id, ""))


class WorkspaceFreeCandidateCache(Bench):
    def test_caches_probe_per_task_updated_at_and_invalidates_on_change(self):
        t = task(3)
        t["updated_at"] = "2027-01-02T09:00:00Z"
        r = self.runner(FakeMesh([t]))
        self.agent.api_optin = True
        calls: list[tuple] = []

        def fake_read_env(task_id="", task_harness="", chat_harnesses=(), reason=""):
            calls.append((task_id, reason))
            return {}

        with patch.object(r, "_read_env", side_effect=fake_read_env):
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0], (t["id"], "workspace-probe"))

            # Card update invalidates immediately.
            t_updated = dict(t, updated_at="2027-01-02T09:01:00Z")
            self.assertFalse(r._workspace_free_candidate(t_updated, "work"))
            self.assertEqual(len(calls), 2)

            # Route change invalidates immediately.
            r._routed_harness = "codex"
            self.assertFalse(r._workspace_free_candidate(t_updated, "work"))
            self.assertEqual(len(calls), 3)

            # TTL expiry invalidates.
            key = (t_updated["id"], t_updated["updated_at"], r._routed_harness)
            r._workspace_free_cache[key] = (False, time.monotonic() - 1)
            self.assertFalse(r._workspace_free_candidate(t_updated, "work"))
            self.assertEqual(len(calls), 4)

    def test_transient_read_env_error_is_not_cached(self):
        t = task(4)
        t["updated_at"] = "2027-01-02T09:00:00Z"
        r = self.runner(FakeMesh([t]))
        self.agent.api_optin = True
        calls = 0

        def flaky(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("transient")
            return {
                runner_env.HARNESS_VAR: "pi",
                neurohub.ACCOUNT_VAR: neurohub.KIMI_ACCOUNT,
                neurohub.PILOT_VAR: "1",
                neurohub.ROUTE_GENERATION_VAR: "1",
                "MESH_RUNNER_TASK": t["id"],
                "MESH_RUNNER_LANE": self.agent.name,
            }

        with patch.object(r, "_read_env", side_effect=flaky):
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertTrue(r._workspace_free_candidate(t, "work"))
            self.assertEqual(calls, 2)

    def test_explicit_task_env_held_is_cached_and_invalidated_on_update(self):
        t = task(6)
        t["updated_at"] = "2027-01-02T09:00:00Z"
        r = self.runner(FakeMesh([t]))
        self.agent.api_optin = True
        calls = 0

        def held_read_env(*args, **kwargs):
            nonlocal calls
            calls += 1
            raise TaskEnvHeld("card held")

        with patch.object(r, "_read_env", side_effect=held_read_env):
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertFalse(r._workspace_free_candidate(t, "work"))
            self.assertEqual(calls, 1, "explicit TaskEnvHeld must be cached until card update or TTL")

            t_updated = dict(t, updated_at="2027-01-02T09:02:00Z")
            self.assertFalse(r._workspace_free_candidate(t_updated, "work"))
            self.assertEqual(calls, 2)


class StoreQueryPlans(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(self.id().replace(".", "_"))
        self.db_path = Path("/tmp") / f"test_store_plans_{int(time.time() * 1e6)}.sqlite"
        self.store = Store(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(self.db_path) + suffix)
            if p.exists():
                p.unlink()

    def _plan(self, sql: str, params: tuple = ()) -> list[str]:
        return [r[3] for r in self.store.db.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()]

    def test_cache_size_and_indexes_avoid_table_scans(self):
        cache_size = self.store.db.execute("PRAGMA cache_size").fetchone()[0]
        self.assertEqual(cache_size, -32768)

        marked_plan = self._plan(
            "SELECT task_id, value FROM marks WHERE agent=? AND key=? AND value!=''",
            ("a", "k"),
        )
        self.assertTrue(any("marks_agent_key_nonempty" in p for p in marked_plan), marked_plan)

        holders_plan = self._plan(
            "SELECT agent, value FROM marks WHERE task_id=? AND key=? AND value!=''",
            ("t", "k"),
        )
        self.assertTrue(any("marks_task_key_nonempty" in p for p in holders_plan), holders_plan)

        intent_plan = self._plan(
            "SELECT * FROM attempts WHERE agent=? AND state NOT IN ('running') "
            "AND instr(wait, 'interactive_prompt_intent') > 0",
            ("a",),
        )
        self.assertTrue(any("attempts_agent_intent" in p for p in intent_plan), intent_plan)

        ats_plan = self._plan(
            "SELECT * FROM attempts WHERE agent=? AND task_id=? AND state IN ('completed') ORDER BY created_at",
            ("a", "t"),
        )
        self.assertTrue(any("attempts_agent_task_state" in p for p in ats_plan), ats_plan)

        events_plan = self._plan(
            "SELECT COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt=a.id WHERE a.task_id=? AND e.kind=?",
            ("t", "launch"),
        )
        self.assertTrue(any("attempts_task" in p for p in events_plan), events_plan)
        self.assertTrue(any("events_attempt_kind_at" in p for p in events_plan), events_plan)

    def test_by_agent_task_state_and_terminal_with_intent_behavior(self):
        a1 = self.store.create("agentA", "task1", "codex")
        self.store.update(a1, state="completed")
        a2 = self.store.create("agentA", "task2", "codex")
        self.store.update(a2, state="completed", wait={"interactive_prompt_intent": {"id": "1"}})
        a3 = self.store.create("agentB", "task1", "codex")
        self.store.update(a3, state="completed")

        got = self.store.by_agent_task_state("agentA", "task1", ("completed",))
        self.assertEqual([x.id for x in got], [a1.id])

        with_intent = self.store.terminal_with_intent("agentA")
        self.assertEqual([x.id for x in with_intent], [a2.id])

        self.store.event(a1.id, "launch", "1")
        self.assertEqual(self.store.events_on_task("task1", "launch"), 1)
