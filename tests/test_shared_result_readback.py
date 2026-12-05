"""Native readback preserves the committed seal and uses a new live fence."""
import copy
import io
import json
from pathlib import Path
import unittest
import urllib.error
import uuid

from mesh_runner import shared_result_wait as shared
from mesh_runner import shared_result_readback as readback
from mesh_runner.mesh import MeshClient, MeshError
from test_shared_result_wait import wire

WORKSPACE = wire()["envelope"]["workspace_id"]
CONSENT = "00000012-0000-4000-8000-000000000001"
RECEIPT = "00000013-0000-4000-8000-000000000001"
EVENT = "00000014-0000-4000-8000-000000000001"


def example():
    f = wire()
    m, d = f["manifest"], f["delivery"]
    policy = dict(version=1, purpose="native_resume", mode="same_receiver_session",
        wait_id=m["wait_id"], disclosure_id=m["disclosure_id"], export_id=m["export_id"],
        original_intent_id=m["intent_id"], original_delivery_event_id=d["delivery_event_id"],
        receiver_task_id=m["receiver_task_id"], receiver_id=m["receiver_id"], workspace_id=WORKSPACE,
        receiver_session_id=m["receiver_session_id"], original_checkout_generation=m["checkout_generation"],
        receiver_assignment_generation=(1 << 53) + 1, envelope_sha256=m["binding"]["envelope_sha256"])
    preview = dict(version=1, policy=policy, grant_authorization_epoch=m["authorization_epoch"],
                   authority_generation=m["authority_generation"])
    consent = dict(version=1, id=CONSENT, state="active", policy=policy,
        preview_sha256=shared.canonical_digest(preview), authorization_epoch=1,
        authority_generation=m["authority_generation"], owner_consent_receipt_id=RECEIPT)
    request = dict(version=1, readback_authorization_id=CONSENT, expected_readback_epoch=1,
        expected_grant_epoch=m["authorization_epoch"], original_intent_id=m["intent_id"],
        original_delivery_event_id=d["delivery_event_id"], receiver_session_id=m["receiver_session_id"],
        current_checkout_generation=m["checkout_generation"] + 1, request_id=str(uuid.uuid4()))
    response = dict(version=1, state="readback", readback_event_id=EVENT,
        readback_authorization_id=CONSENT, readback_epoch=1,
        original_delivery_event_id=d["delivery_event_id"], receiver_session_id=m["receiver_session_id"],
        current_checkout_generation=request["current_checkout_generation"], manifest=copy.deepcopy(m),
        envelope=copy.deepcopy(d["envelope"]), artifacts=copy.deepcopy(d["artifacts"]))
    return f, consent, request, response


class Protocol(unittest.TestCase):
    def validate(self, f, consent, request, response):
        return readback.response(response, consent, request, f["delivery"], f["receipt"],
            f["claim"], f["snapshot"], workspace_id=WORKSPACE,
            assignment_generation=(1 << 53) + 1)

    def test_exact_consent_and_new_generation_preserve_original_manifest(self):
        f, consent, request, response = example()
        actual = self.validate(f, consent, request, response)
        self.assertEqual(actual, response)
        self.assertEqual(actual["manifest"]["checkout_generation"], 7)
        self.assertEqual(actual["current_checkout_generation"], 8)
        actual["artifacts"].clear()
        self.assertTrue(response["artifacts"])

    def test_candidate_wire_keeps_base_goldens_and_exact_canonical_policy(self):
        value = json.loads((Path(__file__).parent / "fixtures" / "shared_result_readback_wire.json").read_text())
        self.assertEqual(shared.canonical(value["policy"]).decode(), value["policy_canonical"])
        self.assertEqual(shared.canonical_digest(value["policy"]), value["policy_sha256"])
        preview = dict(value["preview"])
        digest = preview.pop("preview_sha256")
        self.assertEqual(shared.canonical_digest(preview), digest)
        f = wire()
        self.assertEqual(value["response"]["manifest"], f["manifest"])
        self.assertEqual(value["response"]["envelope"], f["envelope"])
        self.assertEqual(value["response"]["artifacts"], f["delivery"]["artifacts"])
        self.assertEqual(self.validate(f, value["authorization"], value["request"], value["response"]),
                         value["response"])
        for terminal in value["terminal_responses"]:
            self.assertEqual(self.validate(f, value["authorization"], value["request"], terminal), terminal)

    def test_policy_preserves_unicode_and_int64_without_normalization(self):
        p = example()[1]["policy"]
        p["receiver_session_id"] = "session-\u00e9-e\u0301"
        self.assertEqual(readback.policy(p), p)
        self.assertIn("é-é".encode(), shared.canonical(p))
        for value in (True, 1.0, 0, 1 << 63):
            with self.subTest(value=value), self.assertRaises(ValueError):
                readback.policy(dict(p, receiver_assignment_generation=value))

    def test_every_policy_binding_is_exact_including_assignment_incarnation(self):
        for field in example()[1]["policy"]:
            f, consent, request, response = example()
            before = consent["policy"][field]
            consent["policy"][field] = before + 1 if type(before) is int else EVENT
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)

    def test_recovery_needs_original_commit_metadata_without_cached_bytes(self):
        f, consent, request, response = example()
        f["delivery"] = {key: f["delivery"][key] for key in ("manifest", "delivery_event_id")}
        self.assertEqual(self.validate(f, consent, request, response), response)

    def test_request_cannot_transfer_consent_to_a_new_session_or_grant_epoch(self):
        changes = (("expected_readback_epoch", 2), ("expected_grant_epoch", 2),
                   ("receiver_session_id", "replacement"), ("current_checkout_generation", 7),
                   ("original_delivery_event_id", EVENT), ("original_intent_id", EVENT),
                   ("readback_authorization_id", EVENT))
        for field, value in changes:
            f, consent, request, response = example()
            request[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)

    def test_consent_schema_receipt_authority_epoch_and_preview_are_required(self):
        mutations = [(key, None) for key in example()[1]] + [
            ("version", True), ("state", "revoked"), ("authorization_epoch", True),
            ("authority_generation", 5), ("preview_sha256", "00" * 32), ("extra", "hidden")]
        for field, value in mutations:
            f, consent, request, response = example()
            consent[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)

    def test_readback_wrapper_never_rebinds_original_delivery_or_current_fence(self):
        for field in example()[3]:
            f, consent, request, response = example()
            response[field] = None
            with self.subTest(missing=field), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)
        for field, value in (("readback_epoch", 2), ("current_checkout_generation", 7),
                             ("receiver_session_id", "replacement-session"),
                             ("original_delivery_event_id", EVENT), ("unknown", {})):
            f, consent, request, response = example()
            response[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)

    def test_all_original_content_checks_apply_before_returning_readback(self):
        for part in ("manifest", "envelope", "artifacts"):
            f, consent, request, response = example()
            if part == "manifest":
                response[part]["checkout_generation"] = 8
            elif part == "envelope":
                response[part]["provenance"]["extra"] = "hidden"
            else:
                response[part][0]["content_base64"] = "eA=="
            with self.subTest(part=part), self.assertRaises(ValueError):
                self.validate(f, consent, request, response)

    def test_terminal_responses_are_exact_and_never_approved_or_cancelled(self):
        for state in ("revoked", "superseded", "conflict", "error"):
            f, consent, request, _ = example()
            terminal = dict(version=1, state=state, wait_id=f["receipt"]["id"],
                            readback_authorization_id=CONSENT)
            self.assertEqual(self.validate(f, consent, request, terminal), terminal)
            for key, value in (("manifest", f["manifest"]), ("wait_id", EVENT),
                               ("readback_authorization_id", EVENT), ("version", True)):
                with self.subTest(state=state, key=key), self.assertRaises(ValueError):
                    self.validate(f, consent, request, dict(terminal, **{key: value}))
        for state in ("pending", "approved", "rejected", "cancelled", "released"):
            f, consent, request, _ = example()
            with self.subTest(state=state), self.assertRaises(ValueError):
                self.validate(f, consent, request, dict(version=1, state=state,
                    wait_id=f["receipt"]["id"], readback_authorization_id=CONSENT))

    def test_request_schema_and_positive_int64_do_not_coerce(self):
        for field in example()[2]:
            value = example()[2]
            value.pop(field)
            with self.subTest(field=field), self.assertRaises(ValueError):
                readback.request(value)
        for field in ("expected_readback_epoch", "expected_grant_epoch", "current_checkout_generation"):
            for bad in (True, 1.0, 0, -1, 1 << 63):
                with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                    readback.request(dict(example()[2], **{field: bad}))
            large = dict(example()[2], **{field: (1 << 53) + 1})
            self.assertEqual(readback.request(large), large)

    def test_capability_is_separate_and_strict(self):
        cap = dict(wire()["capabilities_disabled"], capability="shared_result_native_readback")
        self.assertFalse(readback.capable(cap))
        self.assertTrue(readback.capable(dict(cap, enabled=True)))
        for field, value in (("capability", "shared_result"), ("enabled", 1),
                             ("version", True), ("max_files", True), ("extra", True)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                readback.capable(dict(cap, **{field: value}))


class Transport(unittest.TestCase):
    def test_current_fence_is_mandatory_even_without_optional_fence_hook(self):
        calls = []
        def http(req, timeout=None):  # mock: external Mesh HTTP boundary
            calls.append(req)
            return io.BytesIO(b"{}")
        f, _, body, _ = example()
        original_body = copy.deepcopy(body)
        client = MeshClient("https://example.test", "fixture", opener=http)
        checkout = dict(token="synthetic-lease", session_id=body["receiver_session_id"], generation=8)
        for bad in (None, {}, dict(checkout, generation=True), dict(checkout, generation=7),
                    dict(checkout, session_id="other")):
            with self.subTest(checkout=bad), self.assertRaises(ValueError):
                client.readback_shared_result(f["receipt"]["task_id"], f["receipt"]["id"], body, checkout=bad)
        self.assertFalse(calls)
        for invalid in (dict(checkout, token=True),):
            with self.assertRaises(ValueError):
                client.readback_shared_result(f["receipt"]["task_id"], f["receipt"]["id"], body, checkout=invalid)
        self.assertFalse(calls)
        for co in (checkout, dict(checkout, token="")):
            client.readback_shared_result(f["receipt"]["task_id"], f["receipt"]["id"], body, checkout=co)
            req = calls[-1]
            headers = dict((k.lower(), v) for k, v in req.header_items())
            sent = json.loads(req.data)
            self.assertEqual(sent["request_id"], headers["idempotency-key"])
            self.assertNotIn("token", sent)
            if co["token"]:
                self.assertEqual(headers["x-mesh-checkout-token"], co["token"])
            else:
                self.assertEqual(headers["x-mesh-checkout-session-id"], body["receiver_session_id"])
                self.assertEqual(headers["x-mesh-checkout-generation"], "8")
        self.assertNotEqual(json.loads(calls[0].data)["request_id"], json.loads(calls[1].data)["request_id"])
        self.assertEqual(body, original_body)
        client.idempotency_keys = False
        with self.assertRaises(ValueError):
            client.readback_shared_result(f["receipt"]["task_id"], f["receipt"]["id"], body, checkout=checkout)
        self.assertEqual(len(calls), 2)

    def test_discovery_uses_receiver_only_routes_and_no_source_or_bytes_endpoint(self):
        requests = []
        def http(req, timeout=None):  # mock: external Mesh HTTP boundary
            requests.append(req)
            return io.BytesIO(b"{}")
        client = MeshClient("https://example.test", "fixture", opener=http)
        f, _, _, _ = example()
        client.shared_result_readback_capabilities()
        client.shared_result_readback_authorization(f["receipt"]["task_id"], f["receipt"]["id"])
        self.assertEqual([r.method for r in requests], ["GET", "GET"])
        self.assertEqual(requests[0].full_url, "https://example.test/api/v1/shared-result-readback-capabilities")
        self.assertTrue(requests[1].full_url.endswith(
            f"/tasks/{f['receipt']['task_id']}/waits/{f['receipt']['id']}/readback-authorization"))

    def test_lost_readback_answer_is_never_retried_or_replaced_with_delivery(self):
        requests = []
        def lost(req, timeout=None):  # mock: external transport loss after a possible commit
            requests.append(req)
            raise urllib.error.URLError("synthetic loss")
        client = MeshClient("https://example.test", "fixture", opener=lost)
        f, _, body, _ = example()
        with self.assertRaises(MeshError):
            client.readback_shared_result(f["receipt"]["task_id"], f["receipt"]["id"], body,
                checkout=dict(session_id=body["receiver_session_id"], generation=8))
        self.assertEqual(len(requests), 1)
        self.assertTrue(requests[0].full_url.endswith("/readback"))
