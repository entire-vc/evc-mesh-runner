"""Unit tests for typed MarkStore, codecs, sentinel scopes, and Store parity."""
from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path

from mesh_runner import (
    attempt_lifecycle,
    effects,
    effort_policy,
    marks,
    runner,
    runner_env,
    wake_dispatcher,
    workspace_coordinator,
    workspace_scope,
)
from mesh_runner.store import Store


class CodecTests(unittest.TestCase):
    def test_str_codec_round_trip_and_type_checks(self) -> None:
        self.assertEqual(marks.STR.encode("hello"), "hello")
        self.assertEqual(marks.STR.decode("hello"), "hello")
        with self.assertRaises(TypeError):
            marks.STR.encode(123)  # type: ignore[arg-type]

    def test_int_codec_round_trip_and_rejects_bool(self) -> None:
        for val, raw in ((0, "0"), (42, "42"), (-7, "-7")):
            self.assertEqual(marks.INT.encode(val), raw)
            self.assertEqual(marks.INT.decode(raw), val)
        for bad in (True, False, 1.5, "1"):
            with self.assertRaises(TypeError):
                marks.INT.encode(bad)  # type: ignore[arg-type]
        for raw in ("", "1.5", "abc"):
            with self.assertRaises(ValueError):
                marks.INT.decode(raw)

    def test_float_codec_round_trip_and_rejects_non_finite_or_bool(self) -> None:
        self.assertEqual(marks.FLOAT.decode(marks.FLOAT.encode(0.0)), 0.0)
        self.assertEqual(marks.FLOAT.decode(marks.FLOAT.encode(3.25)), 3.25)
        self.assertEqual(marks.FLOAT.decode(marks.FLOAT.encode(2)), 2.0)
        for bad in (True, False, "1.5"):
            with self.assertRaises(TypeError):
                marks.FLOAT.encode(bad)  # type: ignore[arg-type]
        for non_finite in (float("nan"), float("inf"), float("-inf")):
            with self.assertRaises(ValueError):
                marks.FLOAT.encode(non_finite)
        for raw in ("nan", "inf", "-Infinity", "not-a-float", ""):
            with self.assertRaises(ValueError):
                marks.FLOAT.decode(raw)

    def test_bool_codec_uses_binary_digits_and_accepts_canonical_text(self) -> None:
        self.assertEqual(marks.BOOL.encode(True), "1")
        self.assertEqual(marks.BOOL.encode(False), "0")
        for raw, want in (("1", True), ("true", True), (" TRUE ", True), ("0", False), ("false", False), (" False ", False)):
            self.assertEqual(marks.BOOL.decode(raw), want)
        for bad in (1, 0, "1"):
            with self.assertRaises(TypeError):
                marks.BOOL.encode(bad)  # type: ignore[arg-type]
        for raw in ("", "yes", "no", "2"):
            with self.assertRaises(ValueError):
                marks.BOOL.decode(raw)

    def test_json_codecs_round_trip_and_reject_invalid_containers(self) -> None:
        payload = {"b": [1, 2, None], "a": {"ok": True}}
        raw = marks.JSON.encode(payload)
        self.assertEqual(raw, '{"a": {"ok": true}, "b": [1, 2, null]}')
        self.assertEqual(marks.JSON.decode(raw), payload)
        self.assertIsNone(marks.JSON.decode(marks.JSON.encode(None)))

        self.assertEqual(marks.JSON_DICT.decode(marks.JSON_DICT.encode({"k": 1})), {"k": 1})
        self.assertEqual(marks.JSON_DICT_ORDERED.encode({"z": 1, "a": 2}), '{"z": 1, "a": 2}')
        self.assertEqual(marks.JSON_DICT_ORDERED.decode('{"z": 1, "a": 2}'), {"z": 1, "a": 2})
        self.assertEqual(marks.JSON_LIST.decode(marks.JSON_LIST.encode([1, "x"])), [1, "x"])
        with self.assertRaises(TypeError):
            marks.JSON_DICT.encode([1, 2])  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            marks.JSON_LIST.encode({"k": 1})  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            marks.JSON.encode({"bad": float("nan")})
        for raw_bad in ("{bad", "NaN", "Infinity"):
            with self.assertRaises(ValueError):
                marks.JSON.decode(raw_bad)
        with self.assertRaises(ValueError):
            marks.JSON_DICT.decode("[1, 2]")
        with self.assertRaises(ValueError):
            marks.JSON_LIST.decode('{"a": 1}')

    def test_iso_codec_normalizes_utc_and_parses_variants(self) -> None:
        aware = dt.datetime(2026, 12, 14, 23, 13, 33, 456000, tzinfo=dt.timezone.utc)
        encoded = marks.ISO.encode(aware)
        self.assertEqual(encoded, "2026-12-14T23:13:33.456+00:00")
        self.assertEqual(marks.ISO.decode(encoded), aware)
        self.assertEqual(marks.ISO.decode("2026-12-14T23:13:33.456Z"), aware)

        naive = dt.datetime(2026, 12, 14, 23, 13, 33, 456000)
        self.assertEqual(marks.ISO.encode(naive), encoded)
        self.assertEqual(marks.ISO.decode("2026-12-14T23:13:33.456"), aware)

        with self.assertRaises(TypeError):
            marks.ISO.encode("2026-12-14T00:00:00Z")  # type: ignore[arg-type]
        for bad in ("", "not-a-timestamp"):
            with self.assertRaises(ValueError):
                marks.ISO.decode(bad)


class ScopeResolutionTests(unittest.TestCase):
    def test_task_agent_and_global_sentinel_scopes(self) -> None:
        self.assertEqual(marks.TASK_SCOPE.resolve(agent="builder", task_id="t1"), ("builder", "t1"))
        self.assertEqual(marks.TASK_SCOPE.resolve(default_agent="builder", task_id="t1"), ("builder", "t1"))
        self.assertEqual(marks.TASK_WIDE_SCOPE.resolve(default_agent="builder", task_id="t1"), ("*", "t1"))
        self.assertEqual(marks.DECISION_SCOPE.resolve(default_agent="builder", task_id="req1"), ("_decision", "req1"))
        self.assertEqual(marks.MENTIONS_SCOPE.resolve(default_agent="builder"), ("builder", "_mentions"))
        self.assertEqual(marks.EFFECTS_SCOPE.resolve(agent="builder"), ("builder", "_effects"))
        self.assertEqual(marks.REPO_ACCESS_SCOPE.resolve(agent="builder"), ("builder", "_repo_access"))
        self.assertEqual(marks.QUEUE_SCOPE.resolve(default_agent="builder"), ("__runner__", "__queue__"))
        self.assertEqual(
            marks.RUNTIME_OUTAGE_SCOPE.resolve(default_agent="builder"),
            ("_runtime", "_provider_outage"),
        )

        auth_route = marks.AgentMark(task_prefix="_auth_profile_")
        self.assertEqual(auth_route.resolve(default_agent="builder", task_id="abcd"), ("builder", "_auth_profile_abcd"))
        auth_hold = marks.GlobalMark(marks.RUNTIME_OWNER, task_prefix="_auth_profile_")
        self.assertEqual(auth_hold.resolve(default_agent="builder", task_id="abcd"), ("_runtime", "_auth_profile_abcd"))

    def test_scope_guards_reject_mismatched_or_missing_identifiers(self) -> None:
        with self.assertRaises(ValueError):
            marks.TASK_SCOPE.resolve(task_id="t1")
        with self.assertRaises(ValueError):
            marks.TASK_SCOPE.resolve(agent="builder", task_id="")
        with self.assertRaises(ValueError):
            marks.TASK_WIDE_SCOPE.resolve(agent="builder", task_id="t1")
        with self.assertRaises(ValueError):
            marks.DECISION_SCOPE.resolve(agent="builder", task_id="t1")
        with self.assertRaises(ValueError):
            marks.MENTIONS_SCOPE.resolve(agent="builder", task_id="wrong")
        with self.assertRaises(ValueError):
            marks.QUEUE_SCOPE.resolve(agent="builder")
        with self.assertRaises(ValueError):
            marks.RUNTIME_OUTAGE_SCOPE.resolve(task_id="wrong")
        with self.assertRaises(ValueError):
            marks.AgentMark()
        with self.assertRaises(ValueError):
            marks.AgentMark(task_id="_a", task_prefix="_b")
        with self.assertRaises(ValueError):
            marks.GlobalMark("", task_id="_a")


class MarkStoreParityTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name) / "runner.sqlite")
        self.addCleanup(self.store.close)
        self.marks = marks.MarkStore(self.store, agent="builder")

    def test_schema_columns_are_unchanged(self) -> None:
        cols = [(r[1], r[2], r[3], r[5]) for r in self.store.db.execute("PRAGMA table_info(marks)")]
        self.assertEqual(
            cols,
            [
                ("agent", "TEXT", 1, 1),
                ("task_id", "TEXT", 1, 2),
                ("key", "TEXT", 1, 3),
                ("value", "TEXT", 1, 0),
                ("at", "TEXT", 1, 0),
            ],
        )

    def test_round_trip_parity_with_raw_store_and_sentinel_scopes(self) -> None:
        outage_key = marks.MarkKey("pause_until", scope=marks.RUNTIME_OUTAGE_SCOPE, codec=marks.ISO, default=None)
        decision_key = marks.MarkKey("decision_request", scope=marks.DECISION_SCOPE, codec=marks.JSON_DICT, default=None)
        queue_key = marks.MarkKey("manifest", scope=marks.QUEUE_SCOPE, codec=marks.JSON_DICT, default=None)
        mentions_key = marks.MarkKey("floor", scope=marks.MENTIONS_SCOPE, codec=marks.ISO, default=None)
        task_wide_flag = marks.MarkKey("prechange_v2_known", scope=marks.TASK_WIDE_SCOPE, codec=marks.BOOL, default=False)
        count_key = marks.MarkKey("outage_n", scope=marks.TASK_SCOPE, codec=marks.INT, default=0)
        ratio_key = marks.MarkKey("ratio", scope=marks.TASK_SCOPE, codec=marks.FLOAT, default=1.0)

        when = dt.datetime(2026, 12, 14, 10, 20, 30, 123000, tzinfo=dt.timezone.utc)
        self.marks.set(outage_key, when)
        self.marks.set(decision_key, {"state": "open", "request_id": "req-1"}, "src-1")
        self.marks.set(queue_key, {"items": ["a", "b"]})
        self.marks.set(mentions_key, when)
        self.marks.set(task_wide_flag, True, "task-1")
        self.marks.set(count_key, 0, "task-1")
        self.marks.set(ratio_key, 0.5, "task-1")

        # Verify exact raw SQLite / Store.mark parity.
        self.assertEqual(
            self.store.mark("_runtime", "_provider_outage", "pause_until")[0],
            "2026-12-14T10:20:30.123+00:00",
        )
        self.assertEqual(
            json.loads(self.store.mark("_decision", "src-1", "decision_request")[0]),
            {"state": "open", "request_id": "req-1"},
        )
        self.assertEqual(
            json.loads(self.store.mark("__runner__", "__queue__", "manifest")[0]),
            {"items": ["a", "b"]},
        )
        self.assertEqual(
            self.store.mark("builder", "_mentions", "floor")[0],
            "2026-12-14T10:20:30.123+00:00",
        )
        self.assertEqual(self.store.mark("*", "task-1", "prechange_v2_known")[0], "1")
        self.assertEqual(self.store.mark("builder", "task-1", "outage_n")[0], "0")
        self.assertEqual(self.store.mark("builder", "task-1", "ratio")[0], "0.5")

        # Verify reading raw-written rows back through MarkStore.
        self.store.mark("_runtime", "_provider_outage", "pause_until", "2026-12-15T00:00:00Z")
        self.assertEqual(
            self.marks.get(outage_key),
            dt.datetime(2026, 12, 15, 0, 0, tzinfo=dt.timezone.utc),
        )
        self.assertEqual(self.marks.get(count_key, "task-1"), 0)
        self.assertEqual(self.marks.get(ratio_key, "task-1"), 0.5)
        self.assertTrue(self.marks.get(task_wide_flag, "task-1"))

        entry = self.marks.get_entry(decision_key, "src-1")
        self.assertIsNotNone(entry)
        assert entry is not None
        self.assertEqual(entry.value, {"state": "open", "request_id": "req-1"})
        self.assertIsNotNone(entry.at)

    def test_defaults_mutable_isolation_clear_and_touch(self) -> None:
        dict_key = marks.MarkKey("meta", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict)
        copy_key = marks.MarkKey("copy_meta", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default={"a": 1})
        hold_key = marks.MarkKey("review_gate_hold", scope=marks.TASK_SCOPE, codec=marks.ISO, default=None)

        got1 = self.marks.get(dict_key, "t1")
        got1["mutated"] = True
        self.assertEqual(self.marks.get(dict_key, "t1"), {})

        got2 = self.marks.get(copy_key, "t1")
        got2["a"] = 99
        self.assertEqual(self.marks.get(copy_key, "t1"), {"a": 1})

        # touch preserves microsecond raw string while updating `at`, and returns False on unset/cleared.
        self.assertFalse(self.marks.touch(hold_key, "t1"))
        precise = "2026-12-14T10:00:00.123456+00:00"
        self.store.mark("builder", "t1", "review_gate_hold", precise)
        self.store.db.execute("UPDATE marks SET at='2026-12-14T09:00:00.000+00:00' WHERE task_id='t1'")
        self.assertTrue(self.marks.touch(hold_key, "t1"))
        raw_after = self.store.mark("builder", "t1", "review_gate_hold")
        self.assertEqual(raw_after[0], precise)
        self.assertNotEqual(raw_after[1], "2026-12-14T09:00:00.000+00:00")

        self.marks.clear(hold_key, "t1")
        self.assertIsNone(self.marks.get(hold_key, "t1"))
        self.assertIsNone(self.marks.get_entry(hold_key, "t1"))
        self.assertIsNone(self.marks.get_raw(hold_key, "t1"))
        self.assertFalse(self.marks.is_set(hold_key, "t1"))
        self.assertFalse(self.marks.touch(hold_key, "t1"))

    def test_malformed_values_fall_back_safely_while_preserving_presence_checks(self) -> None:
        int_key = marks.MarkKey("n", scope=marks.TASK_SCOPE, codec=marks.INT, default=7)
        bool_key = marks.MarkKey("flag", scope=marks.TASK_SCOPE, codec=marks.BOOL, default=False)
        json_key = marks.MarkKey("doc", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
        iso_key = marks.MarkKey("ts", scope=marks.TASK_SCOPE, codec=marks.ISO, default=None)

        self.store.mark("builder", "t-bad", "n", "not-an-int")
        self.store.mark("builder", "t-bad", "flag", "maybe")
        self.store.mark("builder", "t-bad", "doc", "{bad-json")
        self.store.mark("builder", "t-bad", "ts", "not-iso")
        self.store.mark("builder", "t-good", "doc", json.dumps({"ok": 1}))
        self.store.mark("other", "t-bad", "doc", json.dumps({"ok": 2}))

        with self.assertNoLogs("mesh_runner", "WARNING"):
            self.assertEqual(self.marks.get(int_key, "t-bad"), 7)
            self.assertFalse(self.marks.get(bool_key, "t-bad"))
            self.assertIsNone(self.marks.get(json_key, "t-bad"))
            self.assertIsNone(self.marks.get_entry(iso_key, "t-bad"))

        # Fail-closed presence and holder checks still see malformed non-empty rows.
        self.assertTrue(self.marks.is_set(json_key, "t-bad"))
        self.assertEqual(self.marks.get_raw(json_key, "t-bad")[0], "{bad-json")
        self.assertEqual(self.marks.marked(json_key), {"t-good": {"ok": 1}})
        self.assertEqual(sorted(self.marks.marked_tasks(json_key)), ["t-bad", "t-good"])
        self.assertEqual(self.marks.holders(json_key, "t-bad"), {"other": {"ok": 2}})
        self.assertEqual(self.marks.holder_agents(json_key, "t-bad"), ["builder", "other"])
        self.assertTrue(self.marks.has_holders(json_key, "t-bad"))

    def test_atomic_operations_bulk_clear_subkey_and_single_tuple_fake_store(self) -> None:
        told = marks.MarkKey("told", scope=marks.TASK_WIDE_SCOPE, codec=marks.STR, default="")
        gate = marks.MarkKey("gate", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
        perm = marks.MarkKey("permission_hold:", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
        resume_perm = perm.subkey("resume")

        self.assertEqual(resume_perm.name, "permission_hold:resume")
        self.assertEqual(gate.as_mark({"RES_ID": "r1"}), {"gate": '{"RES_ID": "r1"}'})

        self.assertTrue(self.marks.claim(told, "2026-12-14", "t1"))
        self.assertFalse(self.marks.claim(told, "2026-12-14", "t1"))
        self.assertTrue(self.marks.claim(told, "2026-12-15", "t1"))

        self.assertTrue(self.marks.add(gate, {"RES_ID": "r1"}, "t1"))
        self.assertFalse(self.marks.add(gate, {"RES_ID": "r2"}, "t1"))
        self.assertFalse(self.marks.compare_and_set(gate, {"RES_ID": "wrong"}, {"RES_ID": "r2"}, "t1"))
        self.assertTrue(self.marks.compare_and_set(gate, {"RES_ID": "r1"}, {"RES_ID": "r2"}, "t1"))
        self.assertTrue(self.marks.compare_and_clear(gate, {"RES_ID": "r2"}, "t1"))
        self.assertIsNone(self.marks.get(gate, "t1"))

        self.marks.set(gate, {"RES_ID": "r3"}, "t1")
        self.marks.set(gate, {"RES_ID": "r4"}, "t2")
        self.marks.clear_all(gate)
        self.assertEqual(self.marks.marked(gate), {})

        # Compatibility with minimal test FakeStore returning 1-tuple `(value,)`
        raw_rows = {"gate": '{"RES_ID": "fake"}'}

        class MiniFakeStore:
            def mark(self, agent: str, task_id: str, key: str, value: str | None = None):
                if value is None:
                    return (raw_rows[key],) if key in raw_rows and raw_rows[key] else None
                raw_rows[key] = value
                return None

        fake_marks = marks.MarkStore(MiniFakeStore(), agent="builder")
        self.assertEqual(fake_marks.get(gate, "t1"), {"RES_ID": "fake"})
        fake_entry = fake_marks.get_entry(gate, "t1")
        self.assertIsNotNone(fake_entry)
        assert fake_entry is not None
        self.assertIsNone(fake_entry.at)
        fake_marks.clear(gate, "t1")
        self.assertIsNone(fake_marks.get(gate, "t1"))


class MigratedMarkKeysParityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "runner.sqlite")
        self.addCleanup(self.store.close)
        self.marks = marks.MarkStore(self.store, agent="builder")

    def test_every_migrated_static_mark_key_round_trips_with_sqlite_parity(self) -> None:
        when = dt.datetime(2026, 12, 15, 1, 2, 3, 456000, tzinfo=dt.timezone.utc)
        note_seq_key = runner.NOTE_SEQ_PREFIX.subkey("repo-preflight")
        edge_denied_key = effects.EDGE_DENIED_PREFIX.subkey("del:e-1")
        edge_removed_key = runner_env.EDGE_REMOVED_PREFIX.subkey(":12345678")
        retained_key = workspace_coordinator.LEASE_RETAINED_NOTICE_PREFIX.subkey("att-1")
        admission_key = workspace_coordinator.REPO_ADMISSION_PREFIX.subkey("att-1:bob")

        # (label, descriptor_or_subkey, task_arg, sample_value, expected_raw_check_agent, expected_raw_task, expected_default, bad_raw)
        cases = [
            # runner_env shared descriptors (excluding pre-existing GATE_SEEN_MARK tested separately)
            ("runner_env.OUTAGE_SINCE_MARK", runner_env.OUTAGE_SINCE_MARK, "t1", when, "builder", "t1", None, "not-iso"),
            ("runner_env.AUTH_LAUNCH_MARK", runner_env.AUTH_LAUNCH_MARK, "t1", {"attempt": "a1", "turn": 1}, "builder", "t1", None, "{bad"),
            ("runner_env.START_PAUSE_MARK", runner_env.START_PAUSE_MARK, "t1", {"attempt": "a1", "until": "x"}, "builder", "t1", None, "{bad"),
            ("runner_env.START_REFUSED_MARK", runner_env.START_REFUSED_MARK, "t1", {"attempt": "a1", "count": 2}, "builder", "t1", {}, "[]"),
            ("runner_env.API_SPEND_MARK", runner_env.API_SPEND_MARK, "t1", {"attempt": "a1", "profile": "p"}, "builder", "t1", None, "{bad"),
            ("runner_env.TURN_LAUNCH_MARK", runner_env.TURN_LAUNCH_MARK, "t1", {"attempt": "a1", "turn": 2}, "builder", "t1", None, "{bad"),
            ("runner_env.GATE_MARK", runner_env.GATE_MARK, "t1", {"RES_ID": "r1"}, "builder", "t1", None, "{bad"),
            ("runner_env.CAP_WAIT_MARK", runner_env.CAP_WAIT_MARK, "t1", {"kind": "cap"}, "builder", "t1", None, "{bad"),
            ("runner_env.CAP_OBSERVATION_MARK", runner_env.CAP_OBSERVATION_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("runner_env.CAP_REASSIGNED_MARK", runner_env.CAP_REASSIGNED_MARK, "t1", "2026-12-15", "builder", "t1", "", None),
            ("runner_env.HANDBACK_WAIT_MARK", runner_env.HANDBACK_WAIT_MARK, "t1", {"attempt": "a1", "wait": {"kind": "merge"}}, "builder", "t1", None, "{bad"),
            ("runner_env.GAVE_UP_REFED_MARK", runner_env.GAVE_UP_REFED_MARK, "t1", "2026-12-15", "builder", "t1", "", None),
            ("runner_env.QUOTA_ADMISSION_REQUIRED_MARK", runner_env.QUOTA_ADMISSION_REQUIRED_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("runner_env.CHILDREN_MARK", runner_env.CHILDREN_MARK, "t1", "c1:todo", "builder", "t1", "", None),
            ("runner_env.LAUNCH_READINESS_HOLD_MARK", runner_env.LAUNCH_READINESS_HOLD_MARK, "t1", {"kind": "exec-denied"}, "builder", "t1", None, "{bad"),
            ("runner_env.NEUROHUB_TEXT_RULE_MARK", runner_env.NEUROHUB_TEXT_RULE_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("runner_env.NEUROHUB_WORK_RULE_MARK", runner_env.NEUROHUB_WORK_RULE_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("runner_env.WORKSPACE_SCOPE_MARK", runner_env.WORKSPACE_SCOPE_MARK, "t1", {"attempt": "a1", "scope": "workspace"}, "builder", "t1", None, "{bad"),
            ("runner_env.ADMISSION_NOTICE_MARK", runner_env.ADMISSION_NOTICE_MARK, "t1", {"attempt": "a1", "repo": "bob"}, "builder", "t1", None, "{bad"),
            ("runner_env.OWNERSHIP_LOSS_MARK", runner_env.OWNERSHIP_LOSS_MARK, "t1", {"attempt": "a1", "checkpointed": True}, "builder", "t1", None, "{bad"),
            ("runner_env.TURN_CAP_CARRY_MARK", runner_env.TURN_CAP_CARRY_MARK, "t1", {"attempt": "a1", "workspaces": []}, "builder", "t1", None, "{bad"),
            ("runner_env.MOVED_NOTICE_MARK", runner_env.MOVED_NOTICE_MARK, "t1", {"session_id": "s1", "attempt": "a1", "moves": {}}, "builder", "t1", None, "{bad"),
            ("runner_env.WORKSPACE_READY_HOLD_MARK", runner_env.WORKSPACE_READY_HOLD_MARK, "t1", {"attempt": "a1", "since": "x"}, "builder", "t1", None, "{bad"),
            ("runner_env.MET_WAKE_MARK", runner_env.MET_WAKE_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("runner_env.RECHECK_WAKE_MARK", runner_env.RECHECK_WAKE_MARK, "t1", "att-1:2", "builder", "t1", "", None),
            ("runner_env.TURN_WORK_MARK", runner_env.TURN_WORK_MARK, "t1", "deadbeef", "builder", "t1", "", None),
            ("runner_env.NO_OUTCOME_WINDOW_MARK", runner_env.NO_OUTCOME_WINDOW_MARK, "t1", {"attempt": "a1", "turn": 1, "since": "x"}, "builder", "t1", None, "{bad"),
            ("runner_env.CONTEXT_ROTATE_KEY", runner_env.CONTEXT_ROTATE_KEY, "t1", {"session": "s1", "peak": 100}, "builder", "t1", None, "{bad"),
            ("runner_env.EDGE_REMOVED_PREFIX", edge_removed_key, "t1", "edge-1", "builder", "t1", "", None),
            ("runner_env.CHECKOUT_PENDING_MARK", runner_env.CHECKOUT_PENDING_MARK, "t1", {"session_id": "s1", "request_id": "r1"}, "builder", "t1", None, "{bad"),
            ("runner_env.REVIEW_GATE_HOLD_MARK", runner_env.REVIEW_GATE_HOLD_MARK, "t1", when, "builder", "t1", None, "not-iso"),
            # effects
            ("effects.DECISION_KEY", effects.DECISION_KEY, "t1", {"state": "open", "lane": "builder"}, "_decision", "t1", {}, "{bad"),
            ("effects.DECISION_RECENT_KEY", effects.DECISION_RECENT_KEY, "t1", {"rec-1": {"request": {"id": "req-1"}}}, "_decision", "t1", {}, "[]"),
            ("effects.CLOSE_BLOCKED_KEY", effects.CLOSE_BLOCKED_KEY, "req-1", {"at": "2026-12-15T00:00:00Z", "gate": "human_gate"}, "_decision", "req-1", {}, "{bad"),
            ("effects.SKIP_KEY", effects.SKIP_KEY, "t1", {"kind": "waiting", "ref": "time"}, "builder", "t1", None, "{bad"),
            ("effects.SKIP_SEEDED_KEY", effects.SKIP_SEEDED_KEY, None, "2026-12-15T00:00:00+00:00", "builder", "_effects", "", None),
            ("effects.UNSCHEDULE_KEY", effects.UNSCHEDULE_KEY, "t1", {"scheduled": ["2026-12-16T00:00:00Z"], "receipts": {}}, "builder", "t1", None, "{bad"),
            ("effects.EDGE_DENIED_PREFIX", edge_denied_key, "t1", "403", "builder", "t1", "", None),
            # runner
            ("runner.NOTE_SEQ_PREFIX", note_seq_key, "t1", 3, "builder", "t1", 0, "abc"),
            ("runner.MENTIONS_FLOOR", runner.MENTIONS_FLOOR, None, "2026-12-15T00:00:00.000+00:00", "builder", "_mentions", "", None),
            ("runner.MENTION_STATE", runner.MENTION_STATE, "c-1", "handled", "builder", "_mention:c-1", "", None),
            ("runner.MENTION_REPLAY_TASK", runner.MENTION_REPLAY_TASK, "c-1", "task-created", "builder", "_mention:c-1", "", None),
            # workspace_coordinator
            ("workspace_coordinator.RESTORE_REFUSALS_KEY", workspace_coordinator.RESTORE_REFUSALS_KEY, "t1", {"count": 1, "last": "2026-12-15T00:00:00+00:00"}, "builder", "t1", {}, "{bad"),
            ("workspace_coordinator.SUSPEND_REFUSALS_KEY", workspace_coordinator.SUSPEND_REFUSALS_KEY, "t1", {"count": 2, "attempt": "a1"}, "builder", "t1", {}, "{bad"),
            ("workspace_coordinator.LEASE_RETAINED_NOTICE_PREFIX", retained_key, "t1", "checkpoint", "builder", "t1", "", None),
            ("workspace_coordinator.RELEASE_PENDING_KEY", workspace_coordinator.RELEASE_PENDING_KEY, "t1", {"token": "tok-1", "tries": 1}, "builder", "t1", None, "{bad"),
            ("workspace_coordinator.REPO_ADMISSION_PREFIX", admission_key, "t1", {"phase": "done", "attempt": "a1", "repo": "bob"}, "builder", "t1", None, "{bad"),
            ("workspace_coordinator.WORKSPACE_MOVES_KEY", workspace_coordinator.WORKSPACE_MOVES_KEY, "t1", {"session_id": "s1", "moves": {}}, "builder", "t1", None, "{bad"),
            ("workspace_coordinator.REPO_PREFLIGHT_KEY", workspace_coordinator.REPO_PREFLIGHT_KEY, "t1", "fp@ops", "builder", "t1", "", None),
            # wake_dispatcher
            ("wake_dispatcher.READ_FAILURES_KEY", wake_dispatcher.READ_FAILURES_KEY, "t1", {"attempt": "a1", "n": 2}, "builder", "t1", {}, "{bad"),
            ("wake_dispatcher.WAIT_RESOLVE_KEY", wake_dispatcher.WAIT_RESOLVE_KEY, "t1", {"attempt": "a1", "wait": "w1", "resolution": "met", "cause": "ok", "tries": 0}, "builder", "t1", None, "{bad"),
            ("wake_dispatcher.WAIT_RESOLVED_KEY", wake_dispatcher.WAIT_RESOLVED_KEY, "t1", "w-1", "builder", "t1", "", None),
            ("wake_dispatcher.CYCLE_TOLD_KEY", wake_dispatcher.CYCLE_TOLD_KEY, "t1", ["sig-1", "sig-2"], "*", "t1", None, "{bad"),
            ("wake_dispatcher.DEAD_PIPELINE_REWAIT_KEY", wake_dispatcher.DEAD_PIPELINE_REWAIT_KEY, "t1", "proj#1:canceled", "builder", "t1", "", None),
            ("wake_dispatcher.IDLE_CARD_TOLD_KEY", wake_dispatcher.IDLE_CARD_TOLD_KEY, "t1", "abcd1234:waiting", "builder", "t1", "", None),
            ("wake_dispatcher.DEPLOYED_WAIT_TOLD_KEY", wake_dispatcher.DEPLOYED_WAIT_TOLD_KEY, "t1", "abcd1234:deployed:g/p!1", "builder", "t1", "", None),
            # attempt_lifecycle
            ("attempt_lifecycle.SPEND_MARK", attempt_lifecycle.SPEND_MARK, "t1", "a1:1", "builder", "t1", "", None),
            ("attempt_lifecycle.SPEND_TURN_MARK", attempt_lifecycle.SPEND_TURN_MARK, "t1", {"turn": "a1:1", "fields": {}}, "builder", "t1", {}, "{bad"),
            ("attempt_lifecycle.RUNTIME_RENDEZVOUS_UNAVAILABLE_MARK", attempt_lifecycle.RUNTIME_RENDEZVOUS_UNAVAILABLE_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("attempt_lifecycle.SESSION_RESTART_MARK", attempt_lifecycle.SESSION_RESTART_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("attempt_lifecycle.OUTCOME_READ_DEFERRED_MARK", attempt_lifecycle.OUTCOME_READ_DEFERRED_MARK, "t1", "att-1:1", "builder", "t1", "", None),
            ("attempt_lifecycle.OUTCOME_SOURCE_MARK", attempt_lifecycle.OUTCOME_SOURCE_MARK, "t1", "att-1:1", "builder", "t1", "", None),
            ("attempt_lifecycle.COMPACTIONS_MARK", attempt_lifecycle.COMPACTIONS_MARK, "t1", "att-1:2", "builder", "t1", "", None),
            ("attempt_lifecycle.ASK_POSTED_MARK", attempt_lifecycle.ASK_POSTED_MARK, "t1", "h1,h2", "builder", "t1", "", None),
            ("attempt_lifecycle.ASK_NOT_RAISED_MARK", attempt_lifecycle.ASK_NOT_RAISED_MARK, "t1", "no-marker:decision", "builder", "t1", "", None),
            ("attempt_lifecycle.LOGIN_ASK_REFUSED_MARK", attempt_lifecycle.LOGIN_ASK_REFUSED_MARK, "t1", "hash-1", "builder", "t1", "", None),
            ("attempt_lifecycle.ASK_REDIRECTED_MARK", attempt_lifecycle.ASK_REDIRECTED_MARK, "t1", "redir-1", "builder", "t1", "", None),
            ("attempt_lifecycle.ASK_INVALID_MARK", attempt_lifecycle.ASK_INVALID_MARK, "t1", "att-1", "builder", "t1", "", None),
            ("attempt_lifecycle.HANDED_UP_MARK", attempt_lifecycle.HANDED_UP_MARK, "t1", "2026-12-15", "builder", "t1", "", None),
            ("attempt_lifecycle.LOOP_STREAK_MARK", attempt_lifecycle.LOOP_STREAK_MARK, "t1", {"log": [], "sig": "s"}, "builder", "t1", {}, "{bad"),
            ("attempt_lifecycle.OPERATOR_ALERT_MARK", attempt_lifecycle.OPERATOR_ALERT_MARK, "unknown:a1:t1", when, "_runtime", "_operator_alert_unknown:a1:t1", None, "not-iso"),
            ("attempt_lifecycle.MODEL_OVERRIDE_MARK", attempt_lifecycle.MODEL_OVERRIDE_MARK, "t1", "opus", "builder", "t1", "", None),
            ("attempt_lifecycle.OVERRIDE_HARNESS_MARK", attempt_lifecycle.OVERRIDE_HARNESS_MARK, "t1", "claude", "builder", "t1", "", None),
            ("attempt_lifecycle.EFFORT_OVERRIDE_MARK", attempt_lifecycle.EFFORT_OVERRIDE_MARK, "t1", "high", "builder", "t1", "", None),
            ("attempt_lifecycle.EFFORT_POLICY_MARK", attempt_lifecycle.EFFORT_POLICY_MARK, "t1", "medium", "builder", "t1", "", None),
            ("attempt_lifecycle.WORKSPACE_FAULT_MARK", attempt_lifecycle.WORKSPACE_FAULT_MARK, "t1", "WorkspaceError: bad", "builder", "t1", "", None),
        ]

        # Exhaustiveness check: every MarkKey defined on these modules is covered.
        prefix_bases = {
            runner.NOTE_SEQ_PREFIX,
            effects.EDGE_DENIED_PREFIX,
            runner_env.EDGE_REMOVED_PREFIX,
            workspace_coordinator.LEASE_RETAINED_NOTICE_PREFIX,
            workspace_coordinator.REPO_ADMISSION_PREFIX,
        }
        tested = {c[1] for c in cases} | prefix_bases | {runner_env.GATE_SEEN_MARK}
        for mod_name, mod in (
            ("runner_env", runner_env),
            ("effects", effects),
            ("runner", runner),
            ("workspace_coordinator", workspace_coordinator),
            ("wake_dispatcher", wake_dispatcher),
            ("attempt_lifecycle", attempt_lifecycle),
        ):
            for attr, obj in vars(mod).items():
                if isinstance(obj, marks.MarkKey):
                    self.assertIn(obj, tested, f"{mod_name}.{attr} missing from parity test matrix")

        for label, key, task_arg, value, raw_agent, raw_task, expected_default, bad_raw in cases:
            with self.subTest(key=label):
                self.marks.clear(key, task_arg)
                self.assertFalse(self.marks.is_set(key, task_arg))
                self.assertEqual(self.marks.get(key, task_arg), expected_default)

                self.marks.set(key, value, task_arg)
                self.assertTrue(self.marks.is_set(key, task_arg))
                self.assertEqual(self.marks.get(key, task_arg), value)
                raw = self.store.mark(raw_agent, raw_task, key.name)
                self.assertIsNotNone(raw)
                assert raw is not None
                self.assertEqual(key.decode(raw[0]), value)

                self.store.db.execute(
                    "UPDATE marks SET at='2026-12-01T00:00:00.000+00:00' WHERE agent=? AND task_id=? AND key=?",
                    (raw_agent, raw_task, key.name),
                )
                self.assertTrue(self.marks.touch(key, task_arg))
                touched = self.store.mark(raw_agent, raw_task, key.name)
                self.assertIsNotNone(touched)
                self.assertEqual(touched[0], raw[0])
                self.assertNotEqual(touched[1], "2026-12-01T00:00:00.000+00:00")

                if bad_raw is not None:
                    self.store.mark(raw_agent, raw_task, key.name, bad_raw)
                    self.assertTrue(self.marks.is_set(key, task_arg))
                    self.assertIsNone(self.marks.get_entry(key, task_arg))
                    self.assertEqual(self.marks.get(key, task_arg), expected_default)

                self.marks.clear(key, task_arg)
                self.assertFalse(self.marks.is_set(key, task_arg))
                self.assertEqual(self.marks.get(key, task_arg), expected_default)
                cleared_row = self.store.mark(raw_agent, raw_task, key.name)
                self.assertEqual(cleared_row[0], "" if cleared_row else "")

        # Verify shared constants stay aligned with their canonical string definitions.
        self.assertEqual(runner_env.WORKSPACE_SCOPE_MARK.name, workspace_scope.RECEIPT_KEY)
        self.assertEqual(runner_env.EDGE_REMOVED_PREFIX.name, effects.EDGE_REMOVED_MARK)
        self.assertEqual(attempt_lifecycle.EFFORT_POLICY_MARK.name, effort_policy.MARK)
        self.assertEqual(effects.SKIP_KEY.decode("null"), None)
        self.marks.set(effects.SKIP_KEY, None, "t-null")
        self.assertTrue(self.marks.is_set(effects.SKIP_KEY, "t-null"))
        self.assertEqual(self.store.mark("builder", "t-null", effects.SKIP_MARK)[0], "null")
        self.assertEqual(self.marks.marked_tasks(effects.SKIP_KEY), ["t-null"])


if __name__ == "__main__":
    unittest.main()
