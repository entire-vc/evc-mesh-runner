"""Unit tests for typed MarkStore, codecs, sentinel scopes, and Store parity."""
from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path

from mesh_runner import marks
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


if __name__ == "__main__":
    unittest.main()
