"""Retention against a real WAL registry, including a pre-existing SQLite file."""
import datetime as dt
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from mesh_runner import lifecycle, retention
from mesh_runner.store import Store, iso

OLD = "2026-01-01T00:00:00.000+00:00"
CURRENT = dt.datetime(2026, 4, 1, tzinfo=dt.timezone.utc)


class Retention(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "runner.sqlite"
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.db = self.store.db

    def seed(self, task, state="completed", *, agent="a", wait="{}", at=OLD):
        attempt = self.store.create(agent, task, "claude")
        self.db.execute("UPDATE attempts SET state=?, updated_at=?, created_at=?, wait=? WHERE id=?",
                        (state, at, at, wait, attempt.id))
        self.store.mark(agent, task, "outcome_source", "hook")
        self.db.execute("UPDATE marks SET at=? WHERE task_id=?", (at, task))
        self.store.event(attempt.id, "outcome", "done")
        self.db.execute("UPDATE events SET at=? WHERE attempt=?", (at, attempt.id))
        return attempt.id

    def test_only_old_settled_history_expires(self):
        expired = self.seed("old")
        self.store.mark("a", "old", "custom_receipt", "token")
        self.store.mark("_runtime", "old", "claim", "1")
        self.db.execute("UPDATE marks SET at=?", (OLD,))
        protected = [self.seed(state, state) for state in (*lifecycle.LIVE, "failed", "archived-unknown")]
        protected.append(self.seed("fresh", at=iso(CURRENT - dt.timedelta(days=30))))
        protected.append(self.seed("intent", wait='{"interactive_prompt_intent":{}}'))
        protected.append(self.seed("mixed"))
        protected.append(self.seed("mixed", "waiting", agent="b"))
        protected.append(self.seed("new-event"))
        self.store.event(protected[-1], "late")
        protected.append(self.seed("new-mark"))
        self.store.mark("a", "new-mark", "outcome_source", "new")
        self.store.mark("a", "_queue", "outcome_source", "global")
        self.db.execute("UPDATE marks SET at=? WHERE task_id='_queue'", (OLD,))
        self.db.execute("INSERT INTO events VALUES (?,?,?,?)", (OLD, "other", "notice", ""))
        retention.sweep(self.path, CURRENT)
        self.assertIsNone(self.store.get(expired))
        self.assertEqual(self.store.events(expired), [])
        self.assertIsNone(self.store.mark("a", "old", "outcome_source"))
        self.assertTrue(self.store.mark("a", "old", "custom_receipt"))
        self.assertTrue(self.store.mark("_runtime", "old", "claim"))
        self.assertTrue(self.store.mark("a", "_queue", "outcome_source"))
        self.assertTrue(self.store.events("other"))
        for key in protected:
            attempt = self.store.get(key)
            self.assertTrue(self.store.events(key))
            self.assertTrue(self.store.mark(attempt.agent, attempt.task_id, "outcome_source"))

    def test_unsettled_references_pin_the_entire_task(self):
        lease = self.seed("leased")
        self.db.execute("UPDATE attempts SET checkout=? WHERE id=?", ('{"token":"test"}', lease))
        pending = self.seed("pending")
        self.store.mark("a", "pending", "checkout_pending", "token")
        self.db.execute("UPDATE marks SET at=?", (OLD,))
        slot = self.seed("slot")
        self.db.execute("CREATE TABLE slots (attempt TEXT)")
        self.db.execute("INSERT INTO slots VALUES (?)", (slot,))
        target = self.seed("target")
        self.seed("blocked", "waiting", wait='{"kind":"card","target":"target"}')
        malformed = self.seed("malformed", wait="broken")
        retention.sweep(self.path, CURRENT)
        for key in (lease, pending, slot, target, malformed):
            self.assertTrue(self.db.execute("SELECT 1 FROM attempts WHERE id=?", (key,)).fetchone())
            self.assertTrue(self.store.events(key))

    def test_batched_delete_is_resumable_and_honors_stop(self):
        key = self.seed("long")
        self.db.executemany("INSERT INTO events VALUES (?,?,?,?)",
                            [(OLD, key, "turn", "")] * retention.EVENT_LIMIT)
        stop = threading.Event()
        stop.set()
        retention.sweep(self.path, CURRENT, stop)
        self.assertEqual(len(self.store.events(key)), retention.EVENT_LIMIT + 2)
        retention.sweep(self.path, CURRENT)
        self.assertIsNotNone(self.store.get(key))
        self.assertEqual(len(self.store.events(key)), 2)
        retention.sweep(self.path, CURRENT)
        self.assertIsNone(self.store.get(key))
        self.assertFalse(self.store.events(key))

    def test_unreadable_live_wait_keeps_possible_targets(self):
        key = self.seed("target")
        self.seed("blocked", "waiting", wait="broken")
        retention.sweep(self.path, CURRENT)
        self.assertTrue(self.store.events(key))
        self.assertIsNotNone(self.store.get(key))

    def test_busy_writer_is_skipped_and_retry_is_atomic(self):
        key = self.seed("busy")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            retention.sweep(self.path, CURRENT)
        finally:
            self.db.rollback()
        self.assertIsNotNone(self.store.get(key))
        self.assertTrue(self.store.events(key))
        self.db.execute("CREATE TRIGGER refuse BEFORE DELETE ON attempts BEGIN SELECT RAISE(ABORT,'retry'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            retention.sweep(self.path, CURRENT)
        self.assertTrue(self.store.events(key))
        self.assertTrue(self.store.mark("a", "busy", "outcome_source"))
        self.db.execute("DROP TRIGGER refuse")
        retention.sweep(self.path, CURRENT)
        self.assertIsNone(self.store.get(key))

    def test_incremental_reclaim_with_live_reader(self):
        key = self.seed("large")
        self.db.execute("UPDATE events SET detail=zeroblob(524288) WHERE attempt=?", (key,))
        pages = self.db.execute("PRAGMA page_count").fetchone()[0]
        self.db.execute("BEGIN")
        self.assertTrue(self.store.events(key))
        try:
            retention.sweep(self.path, CURRENT)
            self.assertTrue(self.store.events(key))
        finally:
            self.db.rollback()
        self.assertLess(self.db.execute("PRAGMA page_count").fetchone()[0], pages)
        self.assertEqual(self.db.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_legacy_reuses_pages_without_rebuilding_the_live_file(self):
        self.store.close()
        self.path.unlink()
        with sqlite3.connect(self.path) as db:
            db.execute("PRAGMA auto_vacuum=NONE")
            db.execute("CREATE TABLE legacy (id INTEGER PRIMARY KEY)")
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.db = self.store.db
        key = self.seed("legacy")
        self.db.execute("UPDATE events SET detail=zeroblob(524288)")
        retention.sweep(self.path, CURRENT)
        self.assertIsNone(self.store.get(key))
        self.assertGreater(self.db.execute("PRAGMA freelist_count").fetchone()[0], 0)
        pages = self.db.execute("PRAGMA page_count").fetchone()[0]
        self.seed("next")
        self.db.execute("UPDATE events SET detail=zeroblob(524288)")
        self.assertEqual(self.db.execute("PRAGMA page_count").fetchone()[0], pages)
        self.assertEqual(self.db.execute("PRAGMA auto_vacuum").fetchone()[0], 0)
