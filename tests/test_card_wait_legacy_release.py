"""Legacy same-workspace edge wakes through real HTTP, SQLite and Lifecycle.

Only Mesh's external HTTP boundary is simulated; no lifecycle or storage methods are replaced.
"""
import copy
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from fakes import AGENT_ID, task
from mesh_runner.mesh import MeshClient
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store
from test_runner import Bench


class LegacyRelease(Bench):
    def flow(self, released_by="closure_without_evidence", condition="artifact_published"):
        source = task(1, cat="in_progress", status_category="in_progress", workspace_id="ws1")
        target = task(3, cat="done", status_category="done", workspace_id="ws1", artifacts=[])
        edge = {"id": "edge-1", "task_id": source["id"], "depends_on_task_id": target["id"],
                "dependency_type": "blocks", "condition": condition, "condition_satisfied": True,
                "generation": 1, "owner_wait_id": "wait-1"}
        if released_by is not None:
            edge["released_by"] = released_by
        paths, reads, changes = [], [], {}

        # mock: external boundary — Mesh dependency projections arrive over HTTP as JSON.
        class Handler(BaseHTTPRequestHandler):
            def do_GET(handler):
                path = urlsplit(handler.path).path.removeprefix("/api/v1")
                paths.append(path)
                if path == "/agents/me":
                    result = {"id": AGENT_ID, "name": "builder", "workspace_id": "ws1"}
                elif path == f"/tasks/{source['id']}":
                    result = source
                elif path == f"/tasks/{target['id']}":
                    result = target
                elif path == f"/tasks/{source['id']}/comments":
                    result = {"items": []}
                elif path == f"/tasks/{source['id']}/dependencies":
                    reads.append(copy.deepcopy(edge))
                    if len(reads) == changes.get("at"):
                        edge.update(changes["fields"])
                    result = {"outgoing": [] if changes.get("deleted") else [edge], "incoming": []}
                else:
                    handler.send_error(404)
                    return
                data = json.dumps(result).encode()
                handler.send_response(200)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(data)))
                handler.end_headers()
                handler.wfile.write(data)

            def do_DELETE(handler):
                parsed = urlsplit(handler.path)
                predicates = parse_qs(parsed.query)
                if (parsed.path == f"/api/v1/tasks/{source['id']}/dependencies/edge-1"
                        and predicates == {"expected_generation": ["1"], "expected_owner_wait_id": ["wait-1"]}):
                    changes["deleted"] = True
                    handler.send_response(204)
                    handler.end_headers()
                else:
                    handler.send_error(409)

            def log_message(handler, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
        self.addCleanup(stop)
        mesh = MeshClient(f"http://{server.server_address[0]}:{server.server_port}", "test-key")
        self.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        store = Store(self.root / f"legacy-{server.server_port}.sqlite")
        self.addCleanup(store.db.close)
        runner = AgentRunner(self.cfg, self.agent, store, mesh=mesh, adapter=self.adapter)
        runner.refresh_me()
        attempt = store.create(self.agent.name, source["id"], "claude")
        wait = {"kind": "card", "target": target["id"][:8], "target_id": target["id"],
                "card_condition": condition, "card_criterion": "  issued checkout\n receipt ",
                "mesh_wait_id": "wait-1", "edge": "edge-1", "edge_condition": condition,
                "edge_generation": 1, "edge_owner_wait": "wait-1", "fx": True,
                "since": "2026-11-09T00:00:00Z", "started": "2026-11-09T00:00:00Z"}
        store.update(attempt, state="waiting", session_id="native-session", wait=wait)
        source["checkout_session_id"] = attempt.id
        return runner, attempt, edge, paths, reads, changes

    def assert_one_wake(self, runner, attempt):
        ready = runner.store.get(attempt.id)
        self.assertEqual((ready.state, ready.id, ready.session_id), ("ready", attempt.id, "native-session"))
        before = runner.store.events(attempt.id)
        runner._wake_one(copy.deepcopy(attempt))
        self.assertEqual(runner.store.events(attempt.id), before)
        events = [json.loads(line) for line in (self.cfg.state_dir / "events.jsonl").read_text().splitlines()]
        self.assertEqual(len([e for e in events if e["kind"] == "wake" and e.get("attempt") == attempt.id]), 1)
        return ready

    def test_closure_wakes_once_without_claiming_the_checkout_was_issued(self):
        runner, attempt, edge, paths, _reads, _changes = self.flow()
        stale = copy.deepcopy(attempt)
        runner._wake_one(attempt)
        self.assertNotIn(f"/tasks/{edge['depends_on_task_id']}", paths)
        ready = self.assert_one_wake(runner, stale)
        self.assertIn("without the named result «issued checkout receipt»", ready.wake_text)
        self.assertIn("card #00000003", ready.wake_text)
        self.assertIn("closure_without_evidence", ready.wake_text)
        self.assertNotIn("is satisfied", ready.wake_text)
        self.assertNotIn("condition as met", ready.wake_text)
        self.assertIn("artifact_published", ready.wake_text)
        self.assertEqual(ready.wait, stale.wait)  # cleanup still belongs to the existing owner-checked path

    def test_evidence_keeps_the_met_wake(self):
        runner, attempt, _edge, _paths, _reads, _changes = self.flow("evidence")
        runner._wake_one(attempt)
        ready = self.assert_one_wake(runner, attempt)
        self.assertIn("typed condition artifact_published", ready.wake_text)
        self.assertIn("is satisfied", ready.wake_text)
        self.assertNotIn("without the named result", ready.wake_text)

    def test_missing_unknown_or_unrelated_release_basis_is_not_an_attestation(self):
        for basis in (None, "", "unknown", "task_done", "status", True, ["evidence"]):
            with self.subTest(basis=basis):
                runner, attempt, _edge, _paths, _reads, _changes = self.flow(basis)
                runner._wake_one(attempt)
                ready = self.assert_one_wake(runner, attempt)
                self.assertNotIn("is satisfied", ready.wake_text)
                self.assertIn("is not attested", ready.wake_text)
                self.assertIn("issued checkout receipt", ready.wake_text)
                self.assertIn("#00000003", ready.wake_text)

    def test_ordinary_typed_conditions_keep_their_legacy_verdict(self):
        for condition in ("accepted", "shipped", "deployed", "access_ready", "contract_ready"):
            with self.subTest(condition=condition):
                runner, attempt, _edge, _paths, _reads, _changes = self.flow(None, condition)
                runner._wake_one(attempt)
                ready = self.assert_one_wake(runner, attempt)
                self.assertIn(f"typed condition {condition}", ready.wake_text)
                self.assertIn("is satisfied", ready.wake_text)

    def test_unrelated_edge_cannot_attest_the_requested_result(self):
        runner, attempt, edge, _paths, _reads, _changes = self.flow("evidence")
        edge["depends_on_task_id"] = task(4)["id"]
        runner._wake_one(attempt)
        self.assertNotIn("typed condition artifact_published", runner.store.get(attempt.id).wake_text)

    def test_unsatisfied_edge_still_holds_even_with_evidence_reason(self):
        runner, attempt, edge, _paths, _reads, _changes = self.flow("evidence")
        edge["condition_satisfied"] = False
        runner._wake_one(attempt)
        self.assertEqual(runner.store.get(attempt.id).state, "waiting")
        self.assertEqual(runner.store.get(attempt.id).wake_text, "")

    def test_release_basis_change_during_cas_cannot_commit_a_stale_attestation(self):
        runner, attempt, _edge, _paths, reads, changes = self.flow("evidence")
        changes.update(at=4, fields={"released_by": "closure_without_evidence"})
        runner._wake_one(attempt)
        self.assertEqual(len(reads), 4)  # reconcile, removed, satisfied, transaction validation
        self.assertEqual(runner.store.get(attempt.id).state, "waiting")
        runner._wake_one(runner.store.get(attempt.id))
        ready = self.assert_one_wake(runner, attempt)
        self.assertIn("without the named result", ready.wake_text)
