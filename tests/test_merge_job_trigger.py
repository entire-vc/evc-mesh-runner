"""Exact job running dispatches the existing merge gate once, without an owner turn."""
import copy
import datetime as dt
import json
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mesh_runner.store import iso
from mesh_runner.runner import Runner
from mesh_runner import merge_job
from mesh_runner.wake import GitLab
from fakes import AGENT_ID, task, typed, wait_merge
from test_merge_wait import MergeBench, PROJECT, SHA, TARGET, mr_row

SOURCE_SHA = "c" * 40
NOTE = f"merge-on-job: g/deploy#71/91@{SOURCE_SHA}"


class Parser(MergeBench):
    def test_exact_source_is_part_of_the_merge_wait(self):
        out = typed(wait_merge(PROJECT, 56, SHA, note=NOTE), merge=True)
        self.assertEqual(out.extra["merge"]["job_trigger"],
                         {"project": "g/deploy", "pipeline": 71, "job": 91, "sha": SOURCE_SHA})

    def test_malformed_trigger_never_falls_through_to_immediate_merge(self):
        for note in ("merge-on-job:", NOTE + " extra", NOTE.replace("/91@", "/0@"),
                     NOTE.replace(SOURCE_SHA, "abc"), "prefix " + NOTE,
                     NOTE.replace("g/deploy", "../deploy"), NOTE.replace("#71", "#0")):
            with self.subTest(note=note):
                self.assertEqual(typed(wait_merge(PROJECT, 56, SHA, note=note), merge=True).kind,
                                 "unparsed")


class Trigger(MergeBench):
    def setUp(self):
        super().setUp()
        self.source = {"id": 71, "project_id": 9, "sha": SOURCE_SHA, "status": "running"}
        self.job = {"id": 91, "status": "pending", "started_at": None, "finished_at": None,
                    "pipeline": copy.deepcopy(self.source), "commit": {"id": SOURCE_SHA}}
        self.mr = mr_row(head=(10, "success"))
        self.pending_read = threading.Event()
        self.receipt_read = threading.Event()
        self.task = task(1, cat="in_progress", status_category="in_progress")
        rows = {"/api/v4/projects/g%2Fdeploy/pipelines/71": self.source,
                "/api/v4/projects/g%2Fdeploy/jobs/91": self.job,
                "/api/v4/projects/g%2Fapp/merge_requests/56": self.mr,
                "/api/v1/agents/me": {"id": AGENT_ID, "name": "builder"},
                f"/api/v1/tasks/{self.task['id']}": self.task,
                f"/api/v1/tasks/{self.task['id']}/comments": {"items": []}}

        # mock: external boundary — GitLab HTTP, not runner dispatch or persistence.
        class Handler(BaseHTTPRequestHandler):
            def do_GET(handler):
                path = handler.path.split("?", 1)[0]
                body = rows.get(path)
                handler.send_response(200 if body is not None else 404)
                handler.end_headers()
                handler.wfile.write(json.dumps(body or {}).encode())
                if path.endswith("/jobs/91"):
                    if self.job["status"] == "pending":
                        self.pending_read.set()
                    if self.mr["state"] == "merged":
                        self.receipt_read.set()

            def do_POST(handler):
                if handler.path == "/gate":
                    self.mr.update(state="merged", merged_at=iso())
                    handler.send_response(200)
                    handler.end_headers()
                    handler.wfile.write(b"{}")
                else:
                    handler.send_response(404)
                    handler.end_headers()

            def log_message(handler, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.thread.join, 2)
        self.addCleanup(self.http.shutdown)

    def armed(self):
        r, a, t, _ = self.waiting()
        r.gitlab = GitLab(f"http://127.0.0.1:{self.http.server_port}", "test")
        out = typed(wait_merge(PROJECT, 56, SHA, note=NOTE), merge=True)
        self.assertIn("job_trigger", out.extra["merge"])
        wait = copy.deepcopy(a.wait)
        wait["since"] = iso(dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=1))
        wait["merge"] = {**out.extra["merge"], "runs": 0}
        r.store.update(a, wait=wait)
        return r, a

    def running(self):
        self.job.update(status="running", started_at=iso())

    def test_pending_then_running_runs_gate_without_starting_owner(self):
        r, a = self.armed()
        a = self.check(r, a)
        self.assertEqual(self.runs(), [])
        self.running()
        a = self.check(r, a)
        self.assertEqual(len(self.runs()), 1)
        self.assertEqual((a.state, a.turns), ("waiting", 0))
        self.assertEqual(a.wait["merge"]["sha"], SHA)
        self.check(r, a)
        self.assertEqual(len(self.runs()), 1)

    def test_wrong_source_and_missed_source_do_not_run(self):
        changes = ({"id": 92}, {"pipeline": {**self.source, "id": 72}},
                   {"commit": {"id": "d" * 40}}, {"status": "success"},
                   {"status": "running", "started_at": iso(dt.datetime.now(dt.timezone.utc)
                                                           - dt.timedelta(minutes=1))},
                   {"status": "running", "started_at": None},
                   {"status": "running", "started_at": 42}, {"pipeline": [71]}, {"commit": "bad"})
        for patch in changes:
            with self.subTest(patch=patch):
                original = copy.deepcopy(self.job)
                self.job.update(patch)
                r, a = self.armed()
                a = self.check(r, a)
                self.assertEqual(self.runs(), [])
                self.assertEqual(a.state, "ready")
                self.assertNotIn("overlap=true", a.wake_text)
                r.store.update(a, state="completed")
                self.job.clear()
                self.job.update(original)

    def test_new_head_is_never_followed(self):
        r, a = self.armed()
        self.running()
        self.mr["sha"] = "d" * 40
        a = self.check(r, a)
        self.assertEqual(self.runs(), [])
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["merge"]["sha"], SHA)

    def test_isolated_observer_merges_while_main_lane_does_not_tick(self):
        url = f"http://127.0.0.1:{self.http.server_port}"
        self.cfg.mesh_url = self.cfg.gitlab_url = url
        self.cfg.mesh_effects = False
        # mock: external gate executable — reports its actual merge to the GitLab HTTP fixture.
        self.gate.write_text(self.gate.read_text().replace(
            "out = here", f"import urllib.request\nurllib.request.urlopen(urllib.request.Request({url + '/gate'!r},"
            " method='POST'), timeout=2).read()\nout = here"))
        root = Runner(self.cfg, lock=False)
        self.addCleanup(root.store.close)
        self.addCleanup(root.agents[0].store.close)
        ar = root.agents[0]
        ar.legacy_pause = set()
        ar._merge_job_service = True
        a = root.store.create(self.agent.name, self.task["id"], "claude")
        trigger = typed(wait_merge(PROJECT, 56, SHA, note=NOTE), merge=True).extra["merge"]
        root.store.update(a, state="waiting", wait={"kind": "merge", "target": TARGET,
            "merge": trigger, "since": iso(dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=1))})
        stop = threading.Event()
        observer = threading.Thread(target=root._merge_job_loop, args=(ar, stop), daemon=True)
        observer.start()
        try:
            self.assertTrue(self.pending_read.wait(5), "isolated observer did not read the armed source")
            self.assertEqual(self.runs(), [])
            self.running()
            self.assertTrue(self.receipt_read.wait(15), "no merge receipt without a main-lane tick")
        finally:
            stop.set()
            observer.join(5)
        self.assertFalse(observer.is_alive())
        a = root.store.get(a.id)
        self.assertEqual((a.state, a.turns), ("ready", 0))
        self.assertEqual(len(self.runs()), 1)
        self.assertTrue(a.wait["merge"]["job_receipt"]["overlap"])
        self.assertFalse(ar._merge_job_service)

    def test_successful_gate_is_not_itself_overlap_proof(self):
        r, a = self.armed()
        self.running()
        a = self.check(r, a)
        self.mr.update(state="merged", merged_at=iso())
        self.job.update(status="success", finished_at=self.job["started_at"])
        a = self.check(r, a)
        self.assertIn("overlap=false", a.wake_text)
        self.assertEqual(len(self.runs()), 1)

    def test_restart_after_claim_does_not_repeat_gate(self):
        r, a = self.armed()
        self.running()
        a = self.check(r, a)
        self.assertEqual(len(self.runs()), 1)
        r._merge_jobs.clear()  # process-local threads disappear on restart; SQLite remains.
        a = self.check(r, a)
        self.assertEqual(len(self.runs()), 1)
        self.assertEqual(a.state, "ready")

    def test_crash_after_durable_claim_never_dispatches_again(self):
        r, a = self.armed()
        self.running()
        r.store.add_mark(merge_job.CLAIM_OWNER, a.task_id, merge_job.key(a.wait), json.dumps({"phase": "claimed"}))
        a = self.check(r, a)
        self.assertEqual(self.runs(), [])
        self.assertEqual(a.state, "ready")
        self.assertIn("overlap=false", a.wake_text)

    def test_re_registering_the_same_pair_cannot_replay_it(self):
        r, a = self.armed()
        self.running()
        a = self.check(r, a)
        a = self.check(r, a)
        r.store.update(a, state="waiting", wait={**a.wait, "merge": {
            "sha": SHA, "job_trigger": copy.deepcopy(a.wait["merge"]["job_trigger"]), "runs": 0}})
        a = self.check(r, a)
        self.assertEqual(len(self.runs()), 1)
        self.assertEqual(a.state, "ready")

    def replay_with_new_owner(self, rc):
        r, a = self.armed()
        original_wait = copy.deepcopy(a.wait)
        self.say("blocked by hold" if rc else "", rc)
        self.running()
        a = self.check(r, a)
        a = self.check(r, a)
        self.assertEqual(len(self.runs()), 1)
        r.store.update(a, state="completed")
        r.agent = replace(r.agent, name="new-owner-lane")
        next_attempt = r.store.create(r.agent.name, a.task_id, "claude")
        r.store.update(next_attempt, state="waiting", wait=original_wait)
        next_attempt = self.check(r, next_attempt)
        self.assertEqual(len(self.runs()), 1)
        self.assertEqual(next_attempt.state, "ready")
        self.assertEqual(next_attempt.wait["merge"]["job_receipt"]["rc"], rc)

    def test_owner_change_cannot_replay_a_finished_gate(self):
        self.replay_with_new_owner(0)

    def test_owner_change_cannot_replay_a_refused_gate(self):
        self.replay_with_new_owner(1)

    def refused(self, output, rc):
        r, a = self.armed()
        self.running()
        self.say(output, rc)
        a = self.check(r, a)
        a = self.check(r, a)
        self.assertEqual(a.state, "ready")
        self.assertIn("overlap=false", a.wake_text)
        self.assertEqual(len(self.runs()), 1)

    def test_hold_refusal_does_not_retry_an_event(self):
        self.refused("blocked by hold", 1)

    def test_ci_refusal_does_not_retry_an_event(self):
        self.refused("required CI failed", 1)

    def test_queue_does_not_retry_an_event(self):
        self.refused("⏳ WAIT pipeline:g/app#10", 3)
