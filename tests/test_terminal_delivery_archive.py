import contextlib
import io
import json
import os
import uuid
from unittest.mock import patch

from fakes import FakeMesh, task
from mesh_runner import delivery_requests, interactive, launch_guard, terminal_delivery_archive as archive, workspace_requests
from mesh_runner.adapters.neurohub import NeuroHubAdapter
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store
from test_runner import Bench


class TerminalHeadlessArchive(Bench):
    def setUp(self):
        super().setUp()
        self.source = task(31, cat="done")
        self.ops = task(32, cat="in_progress", assignee_id=str(uuid.uuid4()))
        self.mesh = FakeMesh([self.source, self.ops])
        self.store = Store(self.cfg.state_dir / "runner.sqlite")
        self.addCleanup(self.store.close)
        self.r = AgentRunner(self.cfg, self.agent, self.store, mesh=self.mesh, adapter=self.adapter)
        self.r.refresh_me()
        self.r.alt_adapters["pi"] = NeuroHubAdapter("pi", "fixture-bridge")
        self.a = self.store.create("builder", self.source["id"], "pi")
        self.path = self.root / "original-turn.jsonl"
        self.path.write_text(json.dumps({"type": "result", "status": "unavailable"}) + "\n")
        self.directory = interactive.agent_dir(self.cfg.state_dir, "builder")
        self.intent = {"kind": "headless", "harness": "pi", "token": uuid.uuid4().hex,
                       "sha256": "1" * 64, "turn": 1, "log_path": str(self.path)}
        self.journal = {"version": 1, "token": self.intent["token"], "sha256": self.intent["sha256"],
                        "phase": "native-exited", "native_pid": 2147483647, "native_stamp": "",
                        "returncode": 1}
        self.write_journal()
        self.remaining = {"ci_delivery": {"key": "fixture-pending", "value": "unchanged"}}
        self.store.update(self.a, state="aborted", turns=0, log_path="separate-history-path",
                          wait={**self.remaining, "interactive_prompt_intent": self.intent},
                          note="original outcome", session_id=str(uuid.uuid4()),
                          checkout={"bound": "receipt"}, workspaces=[{"repo": "fixture"}])
        self.events = self.store.events(self.a.id)

    def write_journal(self):
        interactive.write_delivery(self.directory, self.a.id, self.journal)

    def publish(self, *, approved=True):
        observed = archive.snapshot(self.cfg.state_dir, self.store, self.a)
        scope = {"task": self.ops["id"], "comment": str(uuid.uuid4()), "author": str(uuid.uuid4()),
                 **{key: observed[key] for key in archive.PREIMAGE_FIELDS}}
        request_id = str(uuid.uuid4())
        line = archive.approval_line({**observed, "archive": scope, "request_id": request_id})
        if approved:
            self.mesh.comment_log[self.ops["id"]] = [
                {"id": scope["comment"], "author_id": scope["author"], "body": line}
            ]
        return delivery_requests.submit(self.cfg.state_dir, {**observed, "archive": scope}, request_id, 300)["request"]

    def consume(self, request):
        delivery_requests.consume(self.cfg.state_dir, "builder", self.r._delivery_recheck_request)
        root = workspace_requests.directory(self.cfg.state_dir, "builder", delivery_requests.SPOOL)
        return json.loads((root / (request["request_id"] + ".receipt.json")).read_text())["status"]

    def assert_pending(self):
        self.assertEqual(self.store.get(self.a.id).wait["interactive_prompt_intent"], self.intent)
        self.assertEqual(self.store.events(self.a.id), self.events)
        self.assertIsNone(self.store.mark("builder", self.source["id"], "terminal_delivery_archive:" + self.a.id))

    def test_owner_tick_archives_only_the_pinned_intent_and_retries_idempotently(self):
        self.assertEqual(self.r._headless_verdict(self.a, self.intent), ("neurohub-backoff-unsent", ""))
        request = self.publish()
        original = self.store.get(self.a.id)
        journal_bytes = interactive.delivery_path(self.directory, self.a.id).read_bytes()
        log_bytes = self.path.read_bytes()
        self.assert_pending()
        self.assertIn("builder", launch_guard.pending_agents(self.cfg.state_dir))
        self.r.tick()
        self.assertEqual(self.consume(request), "resolved:terminal-headless-archived")
        current = self.store.get(self.a.id)
        self.assertEqual(vars(current), {**vars(original), "wait": self.remaining, "updated_at": current.updated_at})
        value, _ = self.store.mark("builder", self.source["id"], "terminal_delivery_archive:" + self.a.id)
        self.assertEqual(json.loads(value)["intent"], self.intent)
        self.assertEqual(self.r._delivery_recheck_request(request), "resolved:terminal-headless-archived")
        new_events = self.store.events(self.a.id)
        self.assertEqual(new_events[:-1], self.events)
        self.assertEqual(new_events[-1][1], "terminal_delivery_archive")
        self.assertEqual([a.id for a in self.store.on_task(self.source["id"])], [self.a.id])
        self.assertEqual(interactive.delivery_path(self.directory, self.a.id).read_bytes(), journal_bytes)
        self.assertEqual(self.path.read_bytes(), log_bytes)
        self.assertEqual(self.r.procs, {})
        self.assertNotIn("builder", launch_guard.pending_agents(self.cfg.state_dir))

    def test_unapproved_or_retargeted_requests_leave_the_intent_pending(self):
        self.assertEqual(self.consume(self.publish(approved=False)), "rejected_archive_approval")
        request = self.publish()
        self.assertEqual(self.r._delivery_recheck_request({**request, "attempt": str(uuid.uuid4())}),
                         "rejected_owner")
        self.assertEqual(self.r._delivery_recheck_request({**request, "request_id": str(uuid.uuid4())}),
                         "rejected_archive_approval")
        self.assert_pending()

    def test_wait_journal_and_log_drift_each_refuse_archive(self):
        for drift in ("wait", "journal", "log"):
            with self.subTest(drift=drift):
                request = self.publish()
                if drift == "wait":
                    self.store.update(self.a, wait={**self.a.wait, "changed": True})
                elif drift == "journal":
                    self.journal["changed"] = True
                    self.write_journal()
                else:
                    with self.path.open("a") as out:
                        out.write("{}\n")
                self.assertEqual(self.consume(request), "rejected_archive_preimage")
                self.assert_pending()

    def test_live_native_writer_and_missing_unsent_proof_refuse_archive(self):
        self.journal["native_pid"] = os.getpid()
        self.write_journal()
        self.assertEqual(self.consume(self.publish()), "rejected_archive_native_proof")
        self.journal["native_pid"] = 2147483647
        self.write_journal()
        self.path.write_text(json.dumps({"type": "result", "status": "error"}) + "\n")
        self.assertEqual(self.consume(self.publish()), "rejected_archive_native_proof")
        self.assert_pending()

    def test_active_source_or_changed_attempt_history_refuses_archive(self):
        request = self.publish()
        self.mesh.tasks[self.source["id"]]["status_id"] = self.ops["status_id"]
        self.assertEqual(self.consume(request), "rejected_archive_source")
        self.mesh.tasks[self.source["id"]]["status_id"] = task(33, cat="done")["status_id"]
        request = self.publish()
        self.store.create("builder", self.source["id"], "pi")
        self.assertEqual(self.consume(request), "rejected_archive_preimage")
        self.assert_pending()

    def test_compare_and_set_refuses_a_wait_change_after_native_verdict(self):
        request = self.publish()
        original = self.r._headless_verdict
        changed_wait = {**self.a.wait, "changed": True}

        def append_wait_entry(a, intent):
            self.store.update(self.store.get(a.id), wait=changed_wait)
            return original(a, intent)

        with patch.object(self.r, "_headless_verdict", side_effect=append_wait_entry):
            self.assertEqual(self.consume(request), "rejected_archive_cas")
        self.assertEqual(self.store.get(self.a.id).wait, changed_wait)
        self.assert_pending()

    def test_cli_previews_then_reads_the_receipt_without_exposing_the_intent(self):
        author = str(uuid.uuid4())
        comment = str(uuid.uuid4())
        request = str(uuid.uuid4())
        args = ["--config", "fixture.toml", "--agent", self.a.agent, "--attempt", self.a.id, "--request-id", request]
        approval = ["--approval-author", author, "--approval-task", self.ops["id"]]

        def command(extra):
            out = io.StringIO()
            with patch("mesh_runner.config.load", return_value=self.cfg), contextlib.redirect_stdout(out):
                result = archive.command(args + extra)
            self.assertNotIn(self.intent["token"], out.getvalue())
            return result, json.loads(out.getvalue())

        result, preview = command(approval)
        self.assertEqual(result, 0)
        self.assertFalse(workspace_requests.directory(self.cfg.state_dir, self.a.agent, delivery_requests.SPOOL).exists())
        line = preview["approval_line"]
        self.mesh.comment_log[self.ops["id"]] = [{"id": comment, "author_id": author, "body": line}]
        result, _ = command(approval + ["--approval-comment", comment, "--expected-sha256", line.split("=")[1]])
        self.assertEqual(result, 0)
        self.assert_pending()
        self.r.tick()
        result, receipt = command(["--receipt"])
        self.assertEqual(result, 0)
        self.assertEqual(receipt["status"], archive.SUCCESS)
