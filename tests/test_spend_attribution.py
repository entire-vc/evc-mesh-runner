from contextlib import closing, redirect_stdout
from io import StringIO
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from mesh_runner import spend_attribution as spend
from mesh_runner.cli import main


class SpendAttributionTest(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(self.temp) / "spend.sqlite"
        self.agent, self.task = (str(uuid4()) for _ in range(2))
        self.head = "a" * 40
        self.subject = spend.Subject("test-lane", self.agent, self.task, self.task, self.head)

    def test_durable_dispatch_recovery_isolated_by_subject_and_revision(self):
        journal = self.enterContext(spend.Journal(self.path))
        old_turn, current_turn, foreign_turn = "1" * 32, "2" * 32, "3" * 32
        new_head = "b" * 40
        newer = spend.Subject("test-lane", self.agent, self.task, self.task, new_head)
        foreign = spend.Subject("other-lane", self.agent, self.task)
        journal.prepare(old_turn, self.subject)
        journal.prepare(current_turn, newer)
        journal.prepare(foreign_turn, foreign)
        journal.open_bridge(old_turn, self.subject)
        journal.open_bridge(current_turn, newer)
        journal.open_bridge(foreign_turn, foreign)
        old_op, current_op, foreign_op = (str(uuid4()) for _ in range(3))
        journal.before_dispatch(old_turn, old_op)
        journal.before_dispatch(current_turn, current_op)
        journal.before_dispatch(foreign_turn, foreign_op)
        journal.observe(old_turn, old_op, "usage-old")
        journal.complete_dispatch(old_turn, old_op)
        journal.close_turn(old_turn, expected_calls=1)
        journal.confirm_settle(old_turn, "test-lane", self.agent, self.task)

        restarted = self.enterContext(spend.Journal(self.path))
        restarted.prepare(current_turn, newer)
        with self.assertRaises(spend.Refused):
            restarted.before_dispatch(current_turn, current_op)
        with self.assertRaises(spend.Refused):
            restarted.observe(current_turn, foreign_op, "usage-foreign")

        readback = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(readback["journal_status"], "incomplete")
        self.assertEqual([turn["artifact_revision"] for turn in readback["turns"]],
                         [self.head, new_head])
        self.assertEqual(readback["turns"][0]["operations"][0]["gateway_request_id"], "usage-old")
        self.assertEqual(readback["turns"][1]["operations"][0]["status"], "pending")
        self.assertEqual(spend.read(self.path, "test-lane", self.agent, str(uuid4()))["turns"], [])

        restarted.observe(current_turn, current_op, "usage-current")
        restarted.observe(current_turn, current_op, "usage-current")
        restarted.complete_dispatch(current_turn, current_op)
        restarted.close_turn(current_turn, expected_calls=1)
        restarted.confirm_settle(current_turn, "test-lane", self.agent, self.task)
        readback = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(readback["journal_status"], "enumerated")
        self.assertEqual(readback["charge_reconciliation"], "unknown")
        self.assertEqual(len(readback["turns"][1]["operations"]), 1)

    def test_conflicting_turn_and_gateway_id_fail_closed(self):
        journal = self.enterContext(spend.Journal(self.path))
        turn, another = "1" * 32, "2" * 32
        journal.prepare(turn, self.subject)
        conflicting = spend.Subject("test-lane", self.agent, self.task, self.task, "c" * 40)
        with self.assertRaises(spend.Refused):
            journal.prepare(turn, conflicting)
        self.assertEqual(spend.read(self.path, "test-lane", self.agent, self.task)["journal_status"],
                         "incomplete")

        other_task = str(uuid4())
        other_subject = spend.Subject("test-lane", self.agent, other_task)
        journal.prepare(another, other_subject)
        journal.open_bridge(another, other_subject)
        first_op, second_op = (str(uuid4()) for _ in range(2))
        journal.before_dispatch(another, first_op)
        journal.before_dispatch(another, second_op)
        journal.observe(another, first_op, "same-usage-row")
        with self.assertRaises(spend.Refused):
            journal.observe(another, second_op, "same-usage-row")
        journal.close_turn(another, expected_calls=2)
        readback = spend.read(self.path, "test-lane", self.agent, other_task)
        self.assertEqual(readback["journal_status"], "incomplete")
        self.assertEqual(readback["turns"][0]["operations"][1]["status"], "conflict")

    def test_paid_launch_anchors_exact_gate_head_and_turn(self):
        turn = "1" * 32
        carrier = spend.prepare_launch(self.path, turn, "test-lane", self.agent, self.task,
                                       "review", self.head)
        self.assertEqual(carrier, {spend.JOURNAL_VAR: str(self.path),
                                   spend.MODULE_VAR: str(Path(spend.__file__).resolve())})
        carrier_on_resume = spend.prepare_launch(self.path, turn, "test-lane", self.agent, self.task,
                                                 "review", self.head)
        self.assertEqual(carrier_on_resume, carrier)
        with self.assertRaises(spend.Refused):
            spend.prepare_launch(self.path, "2" * 32, "test-lane", self.agent, self.task,
                                 "review", "-")
        with self.assertRaises(spend.Refused):
            spend.prepare_launch(self.path, "3" * 32, "test-lane", self.agent, self.task,
                                 "work", self.head)
        turns = spend.read(self.path, "test-lane", self.agent, self.task)["turns"]
        self.assertEqual([(t["turn_id"], t["artifact_id"], t["artifact_revision"], t["status"])
                          for t in turns], [(turn, self.task, self.head, "incomplete")])

    def test_paid_ops_review_anchors_exact_result_on_source_card(self):
        turn = "1" * 32
        result = "ops-result:" + str(uuid4())
        spend.prepare_launch(self.path, turn, "test-lane", self.agent, self.task, "review", result)

        for task, mode, revision in (
            (str(uuid4()), "review", result),
            (self.task, "review", "ops-result:" + str(uuid4())),
            (self.task, "review", self.head),
            (self.task, "work", result),
            (self.task, "source-review", result),
        ):
            with self.subTest(task=task, mode=mode, revision=revision), self.assertRaises(spend.Refused):
                spend.BridgeWriter(self.path, turn, "test-lane", self.agent, task, mode, revision)
        for invalid in (result.removeprefix("ops-result:"), "ops-result:" + "0" * 36,
                        "ops-result:" + self.head):
            with self.subTest(invalid=invalid), self.assertRaises(spend.Refused):
                spend.prepare_launch(self.path, "2" * 32, "test-lane", self.agent, self.task,
                                     "review", invalid)

        writer = spend.BridgeWriter(self.path, turn, "test-lane", self.agent, self.task, "review", result)
        writer.close(0)
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual([(t["artifact_id"], t["artifact_revision"], t["operations"])
                          for t in snapshot["turns"]], [(self.task, result, [])])

    def test_bridge_claim_is_exact_and_dispatch_count_cannot_be_lost(self):
        turn = "1" * 32
        with spend.Journal(self.path) as journal:
            journal.prepare(turn, self.subject)
            foreign = spend.Subject("other-lane", self.agent, self.task, self.task, self.head)
            with self.assertRaises(spend.Refused):
                journal.open_bridge(turn, foreign)
            journal.open_bridge(turn, self.subject)
            with self.assertRaises(spend.Refused):
                journal.open_bridge(turn, self.subject)
            with self.assertRaises(spend.Refused):
                journal.close_turn(turn, expected_calls=1)
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(snapshot["journal_status"], "incomplete")
        self.assertEqual(snapshot["turns"][0]["operations"], [])

    def test_gateway_header_survives_an_unfinished_operation(self):
        turn = "1" * 32
        spend.prepare_launch(self.path, turn, "Work-Lane", self.agent, self.task, "review", self.head)
        writer = spend.BridgeWriter(self.path, turn, "Work-Lane", self.agent, self.task, "review", self.head)
        op_id = writer.before_dispatch()
        request_id = str(uuid4())
        writer.observe_response(op_id, [request_id])
        snapshot = spend.read(self.path, "work-lane", self.agent, self.task)
        operation = snapshot["turns"][0]["operations"][0]
        self.assertEqual(operation["gateway_request_id"], f"client:{request_id}")
        self.assertEqual(operation["status"], "pending")
        self.assertIsNone(snapshot["journal_through"])

        writer.complete_dispatch(op_id)
        writer.close(1)
        snapshot = spend.read(self.path, "work-lane", self.agent, self.task)
        self.assertEqual(snapshot["journal_status"], "incomplete")
        self.assertIsNone(snapshot["journal_through"])
        self.assertEqual(snapshot["turns"][0]["operations"][0]["status"], "pending")
        self.assertEqual(snapshot["turns"][0]["operations"][0]["gateway_request_id"], f"client:{request_id}")

        with spend.Journal(self.path) as journal:
            journal.confirm_settle(turn, "work-lane", self.agent, self.task)
        snapshot = spend.read(self.path, "work-lane", self.agent, self.task)
        self.assertEqual(snapshot["turns"][0]["operations"][0]["status"], "correlated")
        self.assertEqual(snapshot["journal_through"], snapshot["turns"][0]["closed_at"])
        self.assertLess(snapshot["journal_through"], snapshot["observed_at"])
        self.assertEqual(spend.read(self.path, "work-lane", self.agent, self.task)["journal_through"],
                         snapshot["journal_through"])
        self.assertIsNone(snapshot["reconciled_through"])

    def test_new_runner_epoch_cannot_extend_prior_coverage_across_rollback(self):
        old_turn, new_turn = "1" * 32, "2" * 32
        newer = spend.Subject("test-lane", self.agent, self.task, self.task, "b" * 40)
        with spend.Journal(self.path) as journal:
            for turn_id, subject, epoch in ((old_turn, self.subject, "a" * 32), (new_turn, newer, "b" * 32)):
                journal.prepare(turn_id, subject, coverage_epoch=epoch)
                journal.open_bridge(turn_id, subject)
                operation = str(uuid4())
                journal.before_dispatch(turn_id, operation)
                journal.observe(turn_id, operation, f"client:{operation}")
                journal.complete_dispatch(turn_id, operation)
                journal.close_turn(turn_id, expected_calls=1)
                journal.confirm_settle(turn_id, "test-lane", self.agent, self.task)
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        old, new = snapshot["turns"]
        self.assertEqual([old["artifact_revision"], new["artifact_revision"]], [self.head, "b" * 40])
        self.assertEqual(snapshot["coverage_since"], new["prepared_at"])
        self.assertGreater(snapshot["coverage_since"], old["settled_at"])
        self.assertEqual(snapshot["journal_through"], new["closed_at"])

    def test_schema_one_replay_preserves_ids_without_certifying_legacy_coverage(self):
        old_turn, new_turn, request_id = "1" * 32, "2" * 32, f"client:{uuid4()}"
        self.path.touch(mode=0o600)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                PRAGMA user_version=1;
                CREATE TABLE turns (turn_id TEXT PRIMARY KEY, lane TEXT, agent_id TEXT, task_id TEXT,
                                    artifact_id TEXT, artifact_revision TEXT, prepared_at TEXT,
                                    opened_at TEXT, closed_at TEXT, conflict INTEGER DEFAULT 0);
                CREATE TABLE operations (operation_id TEXT PRIMARY KEY, turn_id TEXT REFERENCES turns,
                                         dispatch_at TEXT, gateway_request_id TEXT, observed_at TEXT,
                                         completed_at TEXT, conflict INTEGER DEFAULT 0);
            """)
            db.execute("INSERT INTO turns VALUES (?, 'test-lane', ?, ?, ?, ?, '1', '2', '4', 0)",
                       (old_turn, self.agent, self.task, self.task, self.head))
            db.execute("INSERT INTO operations VALUES (?, ?, '2', ?, '3', '4', 0)",
                       (str(uuid4()), old_turn, request_id))
        before = self.path.read_bytes()
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(snapshot["journal_status"], "incomplete")
        self.assertIsNone(snapshot["journal_through"])

        spend.prepare_launch(self.path, new_turn, "test-lane", self.agent, self.task, "review", "b" * 40)
        with spend.Journal(self.path) as journal:
            journal.confirm_settle(old_turn, "test-lane", self.agent, self.task)
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(snapshot["journal_status"], "incomplete")
        self.assertIsNone(snapshot["journal_through"])
        legacy = snapshot["turns"][0]
        self.assertIsNone(legacy["settled_at"])
        self.assertEqual(legacy["operations"][0]["gateway_request_id"], request_id)

    def test_missing_and_ambiguous_gateway_header_fail_closed(self):
        turn = "1" * 32
        spend.prepare_launch(self.path, turn, "Work-Lane", self.agent, self.task, "review", self.head)
        writer = spend.BridgeWriter(self.path, turn, "Work-Lane", self.agent, self.task, "review", self.head)
        for headers in ([], [str(uuid4()), str(uuid4())], ["untrusted-value"]):
            op_id = writer.before_dispatch()
            writer.observe_response(op_id, headers)
            writer.complete_dispatch(op_id)
        writer.close(3)
        snapshot = spend.read(self.path, "work-lane", self.agent, self.task)
        self.assertEqual(snapshot["journal_status"], "incomplete")
        operations = snapshot["turns"][0]["operations"]
        self.assertEqual(sorted(op["status"] for op in operations), ["conflict", "conflict", "pending"])
        self.assertTrue(all(op["gateway_request_id"] is None for op in operations))

    def test_bad_qa_binding_and_missing_read_fail_closed(self):
        with self.assertRaises(spend.Refused):
            spend.Subject("test-lane", self.agent, self.task, str(uuid4()), self.head)
        with self.assertRaises(spend.Refused):
            spend.Subject("test-lane", self.agent, self.task, self.task, self.head[:7])
        snapshot = spend.read(self.path, "test-lane", self.agent, self.task)
        self.assertEqual(snapshot["journal_status"], "unknown")
        self.assertIsNone(snapshot["observed_at"])
        self.assertFalse(self.path.exists())

    def test_installed_cli_readback_does_not_open_a_writer(self):
        turn = "1" * 32
        with spend.Journal(self.path) as journal:
            journal.prepare(turn, self.subject)
        digest_before = self.path.read_bytes()
        output = StringIO()
        with redirect_stdout(output):
            status = main(["spend-attribution", "--journal", str(self.path), "--lane", "test-lane",
                           "--agent-id", self.agent, "--task-id", self.task])
        self.assertEqual(status, 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result["journal_status"], "incomplete")
        self.assertEqual(result["turns"][0]["artifact_revision"], self.head)
        self.assertEqual(self.path.read_bytes(), digest_before)
