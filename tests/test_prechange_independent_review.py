"""Versioned actor independence preserves exact execution and legacy contracts."""
import copy
import datetime as dt
import hashlib
import json
import os
import unittest
from unittest import mock

from fakes import FakeMesh
from test_runner import Bench
from mesh_runner import prechange_verdict as pv
from test_prechange_scoped_authorization import bind, fixture


def policy_route():
    contract, route = fixture()
    del route["same_family_authorization"]
    route["review_policy"] = {
        "version": 1,
        "family_preference": "other-family-first",
        "author_id": route["author_id"],
        "reviewer_id": route["agent_id"],
        "excluded_actor_ids": [route["author_id"]],
        "author_families": ["codex"],
    }
    return contract, route


def policy_bind(contract, route):
    # Build the producer's wire commitment independently of the consumer helper.
    comment = bind(contract, route)
    payload = {key: contract.get(key) for key in (
        "source_task_id", "project_id", "workspace_id", "artifact_id", "artifact_sha256",
        "repo", "head_sha", "base_sha", "provenance_revision",
    )}
    payload.update(profile_id=route["profile_id"], binding_fingerprint=route["binding_fingerprint"])
    if route.get("same_family_authorization") is not None:
        payload["same_family_authorization"] = route["same_family_authorization"]
    payload["review_policy"] = route["review_policy"]
    digest = hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode()).hexdigest()
    comment["body"] = comment["body"].replace(route["prechange_digest"], digest)
    route["prechange_digest"] = route["execution"]["prechange_digest"] = digest
    return comment


class IndependentReviewTests(unittest.TestCase):
    def test_same_family_native_verdict_with_independent_actor_policy(self):
        contract, route = policy_route()
        self.assertEqual(pv.validate_verdict(contract, route, policy_bind(contract, route)), (True, "ok"))

    def test_cross_family_uses_the_same_policy_contract(self):
        contract, route = policy_route()
        route["author_families"] = route["review_policy"]["author_families"] = ["claude"]
        self.assertEqual(pv.validate_verdict(contract, route, policy_bind(contract, route)), (True, "ok"))

    def test_multiple_author_families_and_other_preparation_actors(self):
        contract, route = policy_route()
        route["author_families"] = route["review_policy"]["author_families"] = ["claude", "codex"]
        route["review_policy"]["excluded_actor_ids"].append("77777777-7777-7777-7777-777777777777")
        self.assertEqual(pv.validate_verdict(contract, route, policy_bind(contract, route)), (True, "ok"))

    def test_codex_verdict_with_google_in_author_journal(self):
        for route_families in (["codex", "google"], ["codex", "gemini"]):
            with self.subTest(route_families=route_families):
                contract, route = policy_route()
                route["author_families"] = route_families
                route["review_policy"]["author_families"] = ["codex", "google"]
                comment = policy_bind(contract, route)
                saved_route = copy.deepcopy(route)
                self.assertEqual(pv.validate_verdict(contract, route, comment), (True, "ok"))
                self.assertEqual(route, saved_route)

    def test_gemini_receipt_for_google_route(self):
        contract, route = policy_route()
        route.update(profile_id="agy/account/subscription", harness="agy", family="google", provider="google")
        comment = policy_bind(contract, route)
        route["execution"].update(actual_model="gemini-3-pro", actual_provider="google", actual_family="gemini")
        self.assertEqual(pv.validate_verdict(contract, route, comment), (True, "ok"))

        for field, value in (("actual_provider", "openai"), ("actual_model", "gpt-6.2-sol"),
                             ("actual_model", "unregistered-runtime"), ("actual_family", "unregistered"),
                             ("checkout_request_id", ""), ("reviewer_id", route["author_id"])):
            with self.subTest(field=field, value=value):
                bad_route = copy.deepcopy(route)
                bad_route["execution"][field] = value
                self.assertFalse(pv.validate_verdict(contract, bad_route, comment)[0])

    def test_google_and_gemini_overlap_without_independent_policy(self):
        contract, route = fixture()
        del route["same_family_authorization"]
        route.update(profile_id="agy/account/subscription", harness="agy", family="gemini", provider="google")
        comment = bind(contract, route)
        route["execution"].update(actual_model="gemini-3-pro", actual_provider="google", actual_family="gemini")
        route["author_families"] = ["codex"]
        self.assertEqual(pv.validate_verdict(contract, route, comment), (True, "ok"))

        route["author_families"] = ["google"]
        self.assertEqual(pv.validate_verdict(contract, route, comment), (False, "actual model overlaps author family"))

    def test_digest_matches_the_producer_wire_format(self):
        contract, route = policy_route()
        policy_bind(contract, route)
        self.assertEqual(route["prechange_digest"], pv.compute_prechange_digest(
            contract, route["profile_id"], route["binding_fingerprint"],
            review_policy=route["review_policy"],
        ))

    def test_policy_is_committed_and_cannot_be_removed_or_changed(self):
        for mutation in ("remove", "participants", "families", "identity", "version"):
            with self.subTest(mutation=mutation):
                contract, route = policy_route()
                comment = policy_bind(contract, route)
                policy = route["review_policy"]
                if mutation == "remove":
                    del route["review_policy"]
                elif mutation == "participants":
                    policy["excluded_actor_ids"].append("77777777-7777-7777-7777-777777777777")
                elif mutation == "families":
                    policy["author_families"] = ["claude"]
                elif mutation == "identity":
                    policy["reviewer_id"] = route["author_id"]
                else:
                    policy["version"] = 2
                self.assertFalse(pv.validate_verdict(contract, route, comment)[0])

    def test_malformed_policy_is_refused_even_with_a_new_commitment(self):
        mutations = [
            ("version", True), ("version", 2),
            ("family_preference", "same-family-first"),
            ("author_id", "77777777-7777-7777-7777-777777777777"),
            ("reviewer_id", "77777777-7777-7777-7777-777777777777"),
            ("author_families", []), ("author_families", ["claude"]),
            ("author_families", ["codex", "codex"]),
            ("author_families", ["unregistered"]),
            ("author_families", [["codex"]]),
            ("excluded_actor_ids", []), ("excluded_actor_ids", "author"),
            ("excluded_actor_ids", ["not-an-identity"]),
            ("excluded_actor_ids", [{"id": "author"}]),
        ]
        for field, value in mutations:
            with self.subTest(field=field, value=value):
                contract, route = policy_route()
                route["review_policy"][field] = value
                self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])
        for policy in (None, {}, [], "independent"):
            with self.subTest(policy=policy):
                contract, route = policy_route()
                route["review_policy"] = policy
                self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])
        contract, route = policy_route()
        route["review_policy"]["extra"] = True
        self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])

    def test_author_and_preparation_participant_cannot_review(self):
        for role in ("author", "participant"):
            with self.subTest(role=role):
                contract, route = policy_route()
                if role == "author":
                    route["agent_id"] = route["author_id"]
                    route["review_policy"]["reviewer_id"] = route["author_id"]
                else:
                    route["review_policy"]["excluded_actor_ids"].append(route["agent_id"])
                self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])

    def test_package_provenance_profile_and_identity_drift_are_refused(self):
        for field in ("source_task_id", "project_id", "workspace_id", "artifact_id", "artifact_sha256",
                      "repo", "head_sha", "base_sha", "provenance_revision", "profile_id",
                      "binding_fingerprint", "agent_id", "author_id"):
            with self.subTest(field=field):
                contract, route = policy_route()
                comment = policy_bind(contract, route)
                changed = contract if field == "source_task_id" else route
                changed[field] = "changed"
                self.assertFalse(pv.validate_verdict(contract, route, comment)[0])

    def test_invalid_reviewer_identity_cannot_be_committed_as_independent(self):
        contract, route = policy_route()
        route["agent_id"] = route["review_policy"]["reviewer_id"] = "not-an-identity"
        self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])

    def test_native_receipt_and_comment_must_match_the_selected_reviewer(self):
        mutations = {
            "reviewer_id": "77777777-7777-7777-7777-777777777777", "profile_id": "other-profile",
            "harness": "other", "attempt": "", "checkout_request_id": "", "checkout_generation": None,
            "actual_model": "claude-opus-4-6", "actual_provider": "anthropic", "actual_family": "claude",
            "attestation_source": "config", "prechange_digest": "0" * 64,
        }
        for field, value in mutations.items():
            with self.subTest(field=field):
                contract, route = policy_route()
                comment = policy_bind(contract, route)
                route["execution"][field] = value
                self.assertFalse(pv.validate_verdict(contract, route, comment)[0])
        contract, route = policy_route()
        comment = policy_bind(contract, route)
        comment["author_id"] = route["author_id"]
        self.assertFalse(pv.validate_verdict(contract, route, comment)[0])

    def test_legacy_authorization_and_cross_family_digests_are_unchanged(self):
        contract, route = fixture()
        self.assertEqual(pv.validate_verdict(contract, route, bind(contract, route)), (True, "ok"))
        del route["same_family_authorization"]
        route["author_families"] = ["claude"]
        self.assertEqual(pv.validate_verdict(contract, route, bind(contract, route)), (True, "ok"))
        route["author_families"] = ["codex"]
        self.assertFalse(pv.validate_verdict(contract, route, bind(contract, route))[0])

    def test_policy_and_legacy_authorization_cannot_be_combined(self):
        contract, route = policy_route()
        _, legacy = fixture()
        route["same_family_authorization"] = copy.deepcopy(legacy["same_family_authorization"])
        self.assertFalse(pv.validate_verdict(contract, route, policy_bind(contract, route))[0])


class IndependentReviewFinalizationTests(Bench):
    def test_api_route_verifies_signed_stage_and_releases_later_review(self):
        contract, route = policy_route()
        verdict = policy_bind(contract, route)
        tid = contract["source_task_id"]
        task = {"id": tid, "project_id": contract["project_id"], "labels": ["kind:ops"],
                "workspace_id": contract["workspace_id"], "pre_review_assignee_id": route["author_id"]}
        result = {"id": "author-result", "task_id": tid, "author_id": route["author_id"],
                  "author_type": "agent", "created_at": "2026-12-01T11:00:00Z",
                  "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
                  "body": "**Result: review**\n\nUnreviewed-delivery: exact package\n"
                          "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)}
        api_route = dict(route, state="active", version=2, reviewer_id=route["agent_id"], reviewer_lane="builder")
        api_route["metadata"] = {key: api_route.pop(key) for key in pv.ROUTE_METADATA_FIELDS if key in api_route}
        mesh = FakeMesh([task])
        runner = self.runner(mesh)
        runner.refresh_me()
        heads = lambda: [contract["head_sha"]]
        original_stage = dt.datetime.fromisoformat("2026-12-01T11:30:00+00:00")
        later_stage = dt.datetime.fromisoformat("2026-12-02T00:00:00+00:00")
        later_verdict = dict(verdict, body=f"Verify: SHIP @{contract['head_sha']}",
                             created_at="2026-12-02T01:00:00Z")

        # mock: external boundary — Mesh returns the canonical route from its REST endpoint.
        with mock.patch.object(mesh, "request", return_value={"route": api_route}):
            self.assertTrue(runner._is_prechange_task(tid, "review", task=task, comments=[result, verdict]))
            self.assertTrue(runner._verdict_event([result, verdict], original_stage, heads, task=task))
            api_route.update(state="signed", closed_at="2026-12-01T23:00:00Z")
            self.assertTrue(runner._verdict_event([result, verdict], original_stage, heads, task=task))
            for state in ("signed", "superseded", "closed"):
                with self.subTest(state=state):
                    api_route["state"] = state
                    self.assertFalse(runner._is_prechange_task(tid, "review", task=task, comments=[result, verdict]))
                    self.assertTrue(runner._verdict_event([result, verdict, later_verdict], later_stage, heads, task=task))
                    new_result = dict(result, created_at="2026-12-02T00:30:00Z")
                    self.assertTrue(runner._is_prechange_task(tid, "review", task=task, comments=[result, new_result]))
                    self.assertFalse(runner._verdict_event([result, verdict, new_result, later_verdict],
                                                           later_stage, heads, task=task))
            api_route.pop("closed_at")
            api_route.pop("updated_at", None)
            hit = []
            event = runner._verdict_event([result, verdict, later_verdict], later_stage, heads, hit, task=task)
            self.assertTrue(event.startswith("review verdict SHIP"))
            self.assertEqual(hit, [later_verdict])
            self.assertFalse(runner._verdict_event([result, verdict, new_result, later_verdict],
                                                   later_stage, heads, task=task))

    def test_persisted_policy_controls_verdict_event_and_author_gate(self):
        contract, route = policy_route()
        route.update(kind="prechange_task_profile", lane="independent-reviewer", version=1)
        verdict = policy_bind(contract, route)
        tid = contract["source_task_id"]
        task = {"id": tid, "project_id": contract["project_id"],
                "workspace_id": contract["workspace_id"], "labels": ["kind:ops"],
                "pre_review_assignee_id": route["author_id"]}
        result = {"id": "author-result", "task_id": tid, "author_id": route["author_id"],
                  "author_type": "agent", "created_at": "2026-12-01T11:00:00Z",
                  "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
                  "body": "**Result: review**\n\nUnreviewed-delivery: exact package\n"
                          "Prechange-ops-review: " + json.dumps(contract, sort_keys=True)}
        runner = self.runner(FakeMesh([task], max_concurrent=1))
        runner.me = {"id": route["author_id"], "name": "package-author"}
        route_home = self.root / "runtime-catalog"
        route_home.mkdir()
        since = dt.datetime(2026, 12, 1, 11, 30, tzinfo=dt.timezone.utc)
        heads = mock.Mock(side_effect=AssertionError("task-scoped verdict must use its package"))

        def persist():
            (route_home / "prechange-routes.json").write_text(json.dumps({
                "schema_version": 1, "routes": {tid: route},
            }))

        with mock.patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(route_home)}):
            persist()
            comments = [result, verdict]
            self.assertTrue(runner._verdict_event(comments, since, heads, task=task).startswith(
                "review verdict SHIP by "))
            self.assertFalse(runner._is_prechange_task(tid, "review", task=task, comments=comments))

            # Even a new matching execution commitment cannot make a participant independent.
            route["review_policy"]["excluded_actor_ids"].append(route["agent_id"])
            comments = [result, policy_bind(contract, route)]
            persist()
            self.assertEqual(runner._verdict_event(comments, since, heads, task=task), "")
            self.assertTrue(runner._is_prechange_task(tid, "review", task=task, comments=comments))


if __name__ == "__main__":
    unittest.main()
