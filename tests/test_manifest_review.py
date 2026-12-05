"""Native manifest requests keep ownership and distinguish delivery from verdicts."""
import copy
import json
import sqlite3
import unittest
from types import SimpleNamespace

from mesh_runner import manifest_review as review
from mesh_runner.config import AgentConfig
from fakes import FakeMesh, task, calls
from test_runner import Bench


OWNER = "11111111-1111-4111-8111-111111111111"
REVIEWER = "22222222-2222-4222-8222-222222222222"
PROJECT = "33333333-3333-4333-8333-333333333333"
WORKSPACE = "44444444-4444-4444-8444-444444444444"
COMMENT = "55555555-5555-4555-8555-555555555555"


def manifest_unit(source):
    unit = dict(version=1, type="manifest-review", purpose="scope-review",
                source_task_id=source["id"], result_task_id=source["id"],
                project_id=PROJECT, workspace_id=WORKSPACE, delivery_owner_id=OWNER,
                reviewer_id=REVIEWER, reviewer_lane="builder", release="0.2.123",
                scope="private-ci", subject="private pipeline at pinned source",
                subject_sha256="a" * 64, manifest=dict(commit="b" * 40,
                path="config/releases/export.json"), source_sha="c" * 40,
                bundle=dict(artifact_id="66666666-6666-4666-8666-666666666666", sha256="d" * 64))
    return dict(unit, job_id=review.digest(unit))


class ManifestMesh(FakeMesh):
    def __init__(self, source, who):
        super().__init__([source])
        self.who = who

    def me(self):
        return dict(id=self.who, workspace_id=WORKSPACE)


class ManifestReviewTests(Bench):
    def setUp(self):
        super().setUp()
        self.agent.manifest_review_enabled = True
        self.owner = AgentConfig(name="owner", key="owner-key", harness="claude", profile_dir=self.root, repos=[])
        self.cfg.agents.append(self.owner)
        self.source = task(1, cat="in_progress", assignee_id=OWNER, project_id=PROJECT,
                           workspace_id=WORKSPACE, human_gate=True)
        self.unit = manifest_unit(self.source)
        self.owner_mesh = ManifestMesh(self.source, OWNER)
        self.mesh = ManifestMesh(self.source, REVIEWER)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()

    def advertise(self):
        review.advertise(self.r)
        return self.r._source_review_candidates(set())

    def submit(self, unit=None):
        return review.submit(self.cfg, self.owner, self.owner_mesh, unit or self.unit)

    def test_strict_schema_rejects_recomputed_invalid_requests(self):
        for change in ({"scope": "external-source-refresh"}, {"purpose": "delta-review"},
                       {"version": True}, {"reviewer_id": OWNER}, {"result_task_id": task(2)["id"]},
                       {"manifest": {"commit": "b" * 40, "path": "../export.json"}},
                       {"release": "latest"}, {"extra": "unsupported"},
                       {"source_sha": "c" * 39}, {"subject_sha256": 123},
                       {"bundle": {"artifact_id": "invalid", "sha256": "d" * 64}}):
            unit = dict(self.unit, **change)
            unit["job_id"] = review.digest(unit)
            with self.subTest(change=change), self.assertRaises(ValueError):
                review.validate(unit, REVIEWER, "builder")

    def test_no_consumer_disabled_and_wrong_identity_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "consumer"):
            self.submit()
        self.advertise()
        self.agent.manifest_review_enabled = False
        with self.assertRaisesRegex(ValueError, "disabled"):
            self.submit()
        self.agent.manifest_review_enabled = True
        with self.assertRaisesRegex(ValueError, "identity"):
            review.submit(self.cfg, self.owner, self.mesh, self.unit)
        self.owner_mesh.tasks[self.source["id"]]["assignee_id"] = REVIEWER
        with self.assertRaisesRegex(ValueError, "owner"):
            self.submit()

    def test_durable_idempotent_exact_request_and_changed_pins(self):
        self.advertise()
        first = self.submit()
        self.assertEqual(first["state"], "accepted")
        self.assertEqual(first["unit"], self.unit)
        self.assertEqual(first, self.submit())
        self.assertEqual(first, review.receipt(self.cfg, self.owner, self.owner_mesh, self.unit["job_id"]))
        changed = copy.deepcopy(self.unit)
        changed["bundle"]["sha256"] = "e" * 64
        changed["job_id"] = review.digest(changed)
        second = self.submit(changed)
        self.assertNotEqual(first["unit"]["job_id"], second["unit"]["job_id"])
        self.assertEqual(second["state"], "accepted")
        self.assertNotIn("comment_id", second)

    def test_expired_consumer_never_accepts_new_work(self):
        self.advertise()
        with sqlite3.connect(review.path(self.cfg)) as db:
            db.execute("UPDATE consumers SET seen=0")
        with self.assertRaisesRegex(ValueError, "consumer"):
            self.submit()

    def test_validation_refusal_is_durable_and_pending_jobs_are_serialized_per_card(self):
        self.advertise()
        self.submit()
        changed = dict(self.unit, subject_sha256="e" * 64)
        changed["job_id"] = review.digest(changed)
        self.submit(changed)
        candidates = self.advertise()
        self.assertEqual(len(candidates), 1)
        self.agent.manifest_review_enabled = False
        self.assertFalse(self.r._start_one(candidates[0]))
        receipt = review.receipt(self.cfg, self.owner, self.owner_mesh, self.unit["job_id"])
        self.assertEqual(receipt["state"], "failed")
        self.assertIn("validation refused", receipt["error"])
        self.agent.manifest_review_enabled = True
        self.assertEqual(self.advertise()[0]["_source_review"], changed)

    def test_native_consumer_runs_once_without_owner_or_gate_changes(self):
        before = copy.deepcopy(self.mesh.tasks)
        self.advertise()
        self.submit()
        candidate = self.advertise()[0]
        self.assertTrue(self.r._start_one(candidate))
        receipt = review.receipt(self.cfg, self.owner, self.owner_mesh, self.unit["job_id"])
        self.assertEqual(receipt["state"], "consumed")
        self.assertTrue(receipt["attempt_id"])
        self.assertEqual(self.mesh.tasks, before)
        self.assertEqual(self.mesh.created, [])
        self.assertEqual(review.pending(self.r), [])
        # A successful worker exit without an authored comment is not a result.
        attempt = self.finish_turn(self.r)
        self.assertEqual(attempt.state, "failed")
        receipt = review.receipt(self.cfg, self.owner, self.owner_mesh, self.unit["job_id"])
        self.assertEqual(receipt["state"], "failed")
        self.assertEqual(self.mesh.tasks, before)
        self.assertEqual(self.submit(), receipt)
        prompt = calls(self.calls)[0]["prompt"]
        self.assertIn(self.unit["subject_sha256"], prompt)
        self.assertIn("manifest-review record", prompt)
        self.assertNotIn("review-source-refresh", prompt)

    def test_record_requires_live_reviewer_comment_and_exact_consumed_attempt(self):
        self.advertise()
        self.submit()
        with self.assertRaisesRegex(ValueError, "consumed"):
            review.record(self.cfg, self.agent, self.mesh, self.unit["job_id"], COMMENT)
        self.assertTrue(self.r._start_one(self.advertise()[0]))
        body = review.marker(self.unit) + "\nIndependent inspection: rejected; missing evidence."
        comment = dict(id=COMMENT, task_id=self.source["id"], author_id=OWNER, body=body)
        self.mesh.comment_log[self.source["id"]] = [comment]
        with self.assertRaisesRegex(ValueError, "comment"):
            review.record(self.cfg, self.agent, self.mesh, self.unit["job_id"], COMMENT)
        comment["author_id"] = REVIEWER
        comment["body"] = body.replace("a" * 64, "f" * 64)
        with self.assertRaisesRegex(ValueError, "comment"):
            review.record(self.cfg, self.agent, self.mesh, self.unit["job_id"], COMMENT)
        comment["body"] = body
        got = review.record(self.cfg, self.agent, self.mesh, self.unit["job_id"], COMMENT)
        self.assertEqual(got["state"], "result-recorded")
        self.assertEqual(got["comment_id"], COMMENT)
        self.assertEqual(got, review.record(self.cfg, self.agent, self.mesh, self.unit["job_id"], COMMENT))
        attempt = self.finish_turn(self.r)
        self.assertEqual(attempt.state, "completed")
        self.assertEqual(attempt.workspaces, [])
        self.assertEqual(self.mesh.tasks[self.source["id"]], self.source)
        self.assertEqual(self.advertise(), [])
