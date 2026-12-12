import unittest

from mesh_runner.prechange_verdict import has_prechange_marker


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
