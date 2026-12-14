import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from mesh_runner.mesh import MeshClient, MeshError
from mesh_runner.prechange_verdict import has_prechange_marker, lookup_route


class PrechangeRouteTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.task_id = "00000001-0000-4000-8000-000000000001"
        self.local = {"kind": "prechange_task_profile", "lane": "local"}
        (self.home / "prechange-routes.json").write_text(json.dumps({
            "schema_version": 1, "routes": {self.task_id: self.local},
        }))
        self.mesh = MeshClient("https://mesh.test/api/v1", "fixture")
        # mock: external boundary — supply Mesh REST responses without a running Mesh server.
        self.mesh.request = Mock()

    def lookup(self):
        result = lookup_route(self.task_id, self.home, self.mesh)
        self.mesh.request.assert_called_once_with("GET", f"/tasks/{self.task_id}/prechange-route")
        self.mesh.request.reset_mock()
        return result

    def test_api_record_takes_precedence_and_preserves_verdict_fields(self):
        self.mesh.request.return_value = {"route": {
            "task_id": self.task_id, "state": "active", "version": 2,
            "reviewer_lane": "api-lane", "reviewer_id": "api-reviewer",
            "metadata": {"execution": {"attempt": "native"}, "review_policy": {"version": 1},
                         "reviewer_id": "untrusted-metadata"},
        }}
        route = self.lookup()
        self.assertFalse(route.inactive)
        self.assertTrue(route.known)
        self.assertEqual(route.error, "")
        self.assertEqual(route.record["lane"], "api-lane")
        self.assertEqual(route.record["reviewer_id"], "api-reviewer")
        self.assertEqual(route.record["execution"], {"attempt": "native"})
        self.assertEqual(route.record["review_policy"], {"version": 1})

    def test_terminal_route_is_inactive_even_with_stale_local_record(self):
        for state in ("signed", "superseded", "closed"):
            with self.subTest(state=state):
                self.mesh.request.return_value = {"task_id": self.task_id, "state": state, "version": 2}
                route = self.lookup()
                self.assertTrue(route.inactive)
                self.assertEqual(route.record["state"], state)
                self.assertEqual(route.error, "")

    def test_only_unsupported_api_statuses_allow_local_fallback(self):
        for status in (404, 501, 403, 500):
            with self.subTest(status=status):
                self.mesh.request.side_effect = MeshError(status, "fixture")
                route = self.lookup()
                self.assertEqual(route.record, self.local if status in (404, 501) else None)
                self.assertEqual(bool(route.error), status not in (404, 501))

    def test_invalid_api_response_blocks_instead_of_using_local_route(self):
        for route in (None, {}, {"task_id": "other", "state": "active", "version": 2},
                      {"task_id": self.task_id, "state": "unknown", "version": 2}):
            with self.subTest(route=route):
                self.mesh.request.return_value = route
                response = self.lookup()
                self.assertIsNone(response.record)
                self.assertTrue(response.error)


class PrechangeMarkerTests(unittest.TestCase):
    def test_requires_standalone_marker_line(self):
        marker = 'Prechange-ops-review: {"version": 2}'
        for body in (
            "The `Prechange-ops-review:` marker applies to ops cards.",
            f"For example, {marker}",
            f"Previous comment:\n> {marker}",
            "Prechange-ops-review: see the previous response",
        ):
            with self.subTest(body=body):
                self.assertFalse(has_prechange_marker([{"body": body}]))
        self.assertTrue(has_prechange_marker([{"body": f"Review request\n{marker}\nDetails"}]))
