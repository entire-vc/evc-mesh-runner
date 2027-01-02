"""Unit tests for SQLite schema indexes and query plans in mesh_runner.store."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from mesh_runner.store import Store


def _event_indexes(db: sqlite3.Connection) -> set[str]:
    return {row[1] for row in db.execute("PRAGMA index_list(events)")}


def _capture_query_plans(store: Store, fn) -> list[str]:
    queries: list[tuple[str, tuple]] = []
    real_db = store.db

    class _Tracer:
        def execute(self, sql: str, params: tuple = ()):
            queries.append((sql, params))
            return real_db.execute(sql, params)

    store.db = _Tracer()
    try:
        fn()
    finally:
        store.db = real_db
    plans: list[str] = []
    for sql, params in queries:
        for row in real_db.execute(f"EXPLAIN QUERY PLAN {sql}", params):
            plans.append(str(row["detail"]))
    return plans


class TestStoreEventIndexes(unittest.TestCase):
    def test_fresh_db_has_event_indexes(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            store = Store(Path(d) / "runner.sqlite")
            try:
                indexes = _event_indexes(store.db)
                self.assertIn("events_attempt_kind_at", indexes)
                self.assertIn("events_kind_at", indexes)
            finally:
                store.db.close()

    def test_preexisting_db_gets_event_indexes_on_open(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            db_path = Path(d) / "legacy.sqlite"
            raw = sqlite3.connect(str(db_path))
            try:
                raw.executescript(
                    """
                    CREATE TABLE events (
                        at TEXT NOT NULL,
                        attempt TEXT NOT NULL,
                        kind TEXT NOT NULL,
                        detail TEXT NOT NULL DEFAULT ''
                    );
                    INSERT INTO events(at, attempt, kind, detail)
                    VALUES ('2026-01-01T00:00:00Z', 'att-1', 'outcome', 'done');
                    """
                )
                raw.commit()
                self.assertEqual(_event_indexes(raw), set())
            finally:
                raw.close()

            store = Store(db_path)
            try:
                indexes = _event_indexes(store.db)
                self.assertIn("events_attempt_kind_at", indexes)
                self.assertIn("events_kind_at", indexes)
                row = store.db.execute("SELECT COUNT(*) FROM events").fetchone()
                self.assertEqual(row[0], 1)
            finally:
                store.db.close()

    def test_explain_query_plan_uses_event_indexes(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            store = Store(Path(d) / "runner.sqlite")
            try:
                outcomes_plans = _capture_query_plans(
                    store, lambda: store.outcomes_today("agent-a", "task-1")
                )
                starts_plans = _capture_query_plans(
                    store, lambda: store.starts_today("agent-a", "task-1")
                )
                task_event_plans = _capture_query_plans(
                    store, lambda: store.events_on_task("task-1", "outcome")
                )
            finally:
                store.db.close()

        self.assertTrue(
            any("events_attempt_kind_at" in detail for detail in outcomes_plans),
            outcomes_plans,
        )
        self.assertTrue(
            any("events_attempt_kind_at" in detail for detail in starts_plans),
            starts_plans,
        )
        self.assertTrue(
            any("events_attempt_kind_at" in detail for detail in task_event_plans),
            task_event_plans,
        )

    def test_update_state_and_event_are_atomic(self) -> None:
        from unittest import mock

        with tempfile.TemporaryDirectory() as d:
            store = Store(Path(d) / "runner.sqlite")
            try:
                attempt = store.create("builder", "task-1", "claude")
                with mock.patch.object(store, "event", side_effect=RuntimeError("boom")):
                    with self.assertRaisesRegex(RuntimeError, "boom"):
                        store.update(attempt, state="running")
                saved = store.get(attempt.id)
                self.assertEqual(saved.state, "starting")
                self.assertEqual(attempt.state, "starting")
                self.assertTrue(store.update(attempt, state="running"))
                rows = store.db.execute(
                    "SELECT detail FROM events WHERE attempt=? AND kind='state'", (attempt.id,)
                ).fetchall()
                self.assertEqual([r[0] for r in rows], ["running"])
            finally:
                store.db.close()

    def test_outcome_uses_begin_immediate_before_savepoint(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            store = Store(Path(d) / "runner.sqlite")
            try:
                attempt = store.create("builder", "task-1", "claude")
                seen_sql: list[str] = []
                real_db = store.db

                class _Trace:
                    @property
                    def in_transaction(self):
                        return real_db.in_transaction

                    def execute(self, sql: str, params: tuple = ()):
                        seen_sql.append(sql)
                        return real_db.execute(sql, params)

                store.db = _Trace()
                try:
                    store.outcome(attempt, "step", ci_progress="mr:1:sha")
                finally:
                    store.db = real_db
                self.assertEqual(seen_sql[0], "BEGIN IMMEDIATE")
                self.assertEqual(seen_sql[1], "SAVEPOINT task_outcome")
                self.assertEqual(seen_sql[-1], "COMMIT")
            finally:
                store.db.close()


if __name__ == "__main__":
    unittest.main()
