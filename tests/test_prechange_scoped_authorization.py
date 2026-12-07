"""An exact authorization waives family overlap, never execution or identity proof."""
import copy
import unittest

from mesh_runner import prechange_verdict as pv


def fixture():
    author, reviewer, approver = [f"{n * 8}-{n * 4}-{n * 4}-{n * 4}-{n * 12}" for n in "123"]
    contract = dict(version=2, scope="PRE-CHANGE", own_mr=None,
                    source_task_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                    project_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
                    workspace_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
                    artifact_id="dddddddd-dddd-dddd-dddd-dddddddddddd",
                    artifact_sha256="a" * 64, repo="ops", head_sha="b" * 40,
                    base_sha="c" * 40, provenance_revision="d" * 64, source_mrs=[])
    def proof(n, actor):
        return dict(comment_id=f"{n * 8}-{n * 4}-{n * 4}-{n * 4}-{n * 12}",
                    author_id=actor, author_type="agent", task_id=contract["source_task_id"],
                    body_sha256="e" * 64, created_at="2026-12-01T10:00:00Z")
    auth = dict(version=1, allow_provenance_refresh=True, contract=copy.deepcopy(contract), author_id=author,
                reviewer_id=reviewer, family="codex", decision=proof("4", approver),
                technical_review=proof("5", reviewer), author_result=proof("6", author))
    route = dict(contract, task_id=contract["source_task_id"], author_id=author,
                 agent_id=reviewer, author_families=["codex"], profile_id="codex/account/subscription",
                 harness="codex", provider="openai", family="codex", binding_fingerprint="f" * 64,
                 same_family_authorization=auth)
    return contract, route


def bind(contract, route):
    digest = pv.compute_prechange_digest(contract, route["profile_id"], route["binding_fingerprint"],
                                         authorization=route.get("same_family_authorization"))
    route["prechange_digest"] = digest
    route["execution"] = dict(attempt="review-attempt", checkout_request_id="request",
                              checkout_generation=1, reviewer_id=route["agent_id"],
                              profile_id=route["profile_id"], harness=route["harness"],
                              actual_model="gpt-6.1-sol", actual_provider="openai", actual_family="codex",
                              attestation_source="adapter_turn_context", prechange_digest=digest)
    comment = dict(author_id=route["agent_id"], author_type="agent", created_at="2026-12-01T12:00:00Z",
                   body=f"Verify: SHIP @{contract['head_sha']}\n"
                        f"source_task_id={contract['source_task_id']} artifact_id={contract['artifact_id']} "
                        f"sha256={contract['artifact_sha256']} prechange_digest={digest}")
    return comment


class ScopedAuthorizationTests(unittest.TestCase):
    def test_exact_authorization_and_native_execution_allow_finalization(self):
        contract, route = fixture()
        comment = bind(contract, route)
        self.assertEqual(pv.validate_verdict(contract, route, comment), (True, "ok"))

    def test_refreshed_author_result_after_existing_decision_and_review(self):
        contract, route = fixture()
        route["same_family_authorization"]["author_result"]["created_at"] = "2026-12-01T11:00:00Z"
        comment = bind(contract, route)
        latest = dict(author_id=route["author_id"], author_type="agent", created_at="2026-12-01T11:30:00Z")
        self.assertEqual(pv.validate_verdict(contract, route, comment, result_comment=latest), (True, "ok"))
        latest["created_at"] = comment["created_at"]
        self.assertFalse(pv.validate_verdict(contract, route, comment, result_comment=latest)[0])

    def test_refreshed_provenance_requires_new_execution_commitment(self):
        contract, route = fixture()
        stale = bind(contract, route)
        contract["provenance_revision"] = route["provenance_revision"] = "f" * 64
        self.assertFalse(pv.validate_verdict(contract, route, stale)[0])
        self.assertEqual(pv.validate_verdict(contract, route, bind(contract, route)), (True, "ok"))
        route["same_family_authorization"]["allow_provenance_refresh"] = False
        self.assertFalse(pv.validate_verdict(contract, route, bind(contract, route))[0])

    def test_native_verdict_must_follow_pinned_author_result_too(self):
        contract, route = fixture()
        route["same_family_authorization"]["author_result"]["created_at"] = "2026-12-01T13:00:00Z"
        self.assertFalse(pv.validate_verdict(contract, route, bind(contract, route))[0])

    def test_every_scope_and_identity_change_refused_even_with_new_digest(self):
        for field in ("source_task_id", "project_id", "workspace_id", "artifact_id", "artifact_sha256",
                      "repo", "head_sha", "base_sha", "provenance_revision", "source_mrs"):
            with self.subTest(field=field):
                contract, route = fixture()
                route["same_family_authorization"]["contract"][field] = "changed"
                comment = bind(contract, route)
                self.assertFalse(pv.validate_verdict(contract, route, comment)[0])
        for field in ("author_id", "reviewer_id", "family"):
            with self.subTest(field=field):
                contract, route = fixture()
                route["same_family_authorization"][field] = "changed"
                self.assertFalse(pv.validate_verdict(contract, route, bind(contract, route))[0])

    def test_no_approval_no_self_review_no_fabricated_attestation(self):
        for mutation in ("absent", "self", "source", "attempt", "lease", "provider", "model", "proof"):
            with self.subTest(mutation=mutation):
                contract, route = fixture()
                if mutation == "absent":
                    del route["same_family_authorization"]
                if mutation == "self":
                    route["agent_id"] = route["author_id"]
                    route["same_family_authorization"]["reviewer_id"] = route["author_id"]
                if mutation == "proof":
                    route["same_family_authorization"]["decision"]["body_sha256"] = ""
                comment = bind(contract, route)
                changes = {"source": ("attestation_source", "config"), "attempt": ("attempt", ""),
                           "lease": ("checkout_generation", None), "provider": ("actual_provider", ""),
                           "model": ("actual_model", "")}
                if mutation in changes:
                    k, v = changes[mutation]
                    route["execution"][k] = v
                self.assertFalse(pv.validate_verdict(contract, route, comment)[0])

    def test_authorization_is_committed_by_execution_digest(self):
        contract, route = fixture()
        comment = bind(contract, route)
        route["same_family_authorization"]["decision"]["comment_id"] = "77777777-7777-7777-7777-777777777777"
        self.assertFalse(pv.validate_verdict(contract, route, comment)[0])


if __name__ == "__main__":
    unittest.main()
