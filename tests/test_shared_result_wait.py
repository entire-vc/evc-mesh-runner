"""Strict receiver protocol, using synthetic grants and immutable exports."""
import base64
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import unittest

from mesh_runner import shared_result_wait as shared
from mesh_runner.outcome import from_typed

SOURCE = "0f1e2d3c-0000-4000-8000-000000000001"
EXPORT = "1f1e2d3c-0000-4000-8000-000000000001"
PUBLISHER = "2f1e2d3c-0000-4000-8000-000000000001"
RECEIVER = "3f1e2d3c-0000-4000-8000-000000000001"
GRANT = "4f1e2d3c-0000-4000-8000-000000000001"
INTENT = "5f1e2d3c-0000-4000-8000-000000000001"
TASK = "6f1e2d3c-0000-4000-8000-000000000001"
BINDING = dict(version=1, source_task_id=SOURCE, export_id=EXPORT,
               result_name="Exact result\n", result_revision=1, head_sha="ab" * 20,
               preview_ref="https://example.test/preview?q=exact", scope_sha256="cd" * 32,
               publisher_id=PUBLISHER, receiver_id=RECEIVER, envelope_sha256="ef" * 32)


def receipt():
    return dict(id="wait-1", task_id=TASK, agent_id=RECEIVER, kind="shared_result",
                disclosure_id=GRANT, shared_result_binding=copy.deepcopy(BINDING),
                receiver_session_id="session-1", checkout_generation=7)


class Binding(unittest.TestCase):
    def test_exact_binding_preserves_all_fields_and_strings(self):
        value = copy.deepcopy(BINDING)
        self.assertEqual(shared.binding(value), BINDING)
        self.assertIsNot(shared.binding(value), value)

    def test_missing_unknown_and_mistyped_fields_fail_closed(self):
        for key in BINDING:
            for value in (None, [], {}, True, 1.0):
                changed = dict(BINDING, **{key: value})
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    shared.binding(changed)
            changed = dict(BINDING)
            changed.pop(key)
            with self.subTest(missing=key), self.assertRaises(ValueError):
                shared.binding(changed)
        with self.assertRaises(ValueError):
            shared.binding(dict(BINDING, target_task_id=SOURCE))

    def test_bounded_utf8_and_full_digests(self):
        invalid = dict(version=2, source_task_id="x", result_name="", result_revision=0,
                       head_sha="AB" * 20, preview_ref="http://example.test",
                       scope_sha256="0" * 63, envelope_sha256="EF" * 32)
        for key, value in invalid.items():
            with self.subTest(key=key), self.assertRaises(ValueError):
                shared.binding(dict(BINDING, **{key: value}))
        for value in ("x" * 501, "bad\ud800"):
            with self.assertRaises(ValueError):
                shared.binding(dict(BINDING, result_name=value))
        self.assertEqual(shared.binding(dict(BINDING, preview_ref="artifact:" + EXPORT,
                                             head_sha="ab" * 32))["head_sha"], "ab" * 32)


class Snapshot(unittest.TestCase):
    def snapshot(self, state="approved"):
        return dict(version=1, revision=3, state=state,
                    envelope_sha256=BINDING["envelope_sha256"], authorization_epoch=2)

    def test_pending_and_every_terminal_state_are_distinct(self):
        for state in ("pending", "approved", "rejected", "conflict", "error",
                      "revoked", "cancelled", "superseded"):
            candidate = self.snapshot(state)
            self.assertEqual(shared.snapshot(candidate, BINDING), candidate)

    def test_snapshot_schema_revision_epoch_and_envelope_are_exact(self):
        for key, value in (("version", True), ("revision", True), ("revision", 0),
                           ("authorization_epoch", 0), ("authorization_epoch", 1.0),
                           ("state", "success"), ("envelope_sha256", "00" * 32),
                           ("extra", "secret")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                shared.snapshot(dict(self.snapshot(), **{key: value}), BINDING)

    def test_claim_copies_exact_snapshot_and_receiver_fences(self):
        wait = dict(disclosure_id=GRANT, shared_result_binding=copy.deepcopy(BINDING),
                    receiver_session_id="session-1", checkout_generation=7)
        claim = shared.claim(wait, self.snapshot(), intent_id=INTENT)
        self.assertEqual(claim, dict(version=1, intent_id=INTENT, disclosure_id=GRANT,
            expected_revision=3, expected_authorization_epoch=2, receiver_session_id="session-1",
            checkout_generation=7, binding=BINDING))
        wait["shared_result_binding"]["result_name"] = "mutated"
        self.assertEqual(claim["binding"]["result_name"], BINDING["result_name"])

    def test_pending_cannot_be_claimed(self):
        wait = dict(disclosure_id=GRANT, shared_result_binding=BINDING,
                    receiver_session_id="session-1", checkout_generation=7)
        with self.assertRaises(ValueError):
            shared.claim(wait, self.snapshot("pending"), intent_id=INTENT)
        for field, value in (("disclosure_id", "bad"), ("receiver_session_id", ""),
                             ("checkout_generation", True), ("checkout_generation", -1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                shared.claim(dict(wait, **{field: value}), self.snapshot(), intent_id=INTENT)


class Canonical(unittest.TestCase):
    def test_api_golden_vectors_agree_byte_for_byte(self):
        cases = json.loads((Path(__file__).parent / "fixtures/shared_result_canonical.json").read_text())
        for case in cases:
            value = json.loads(case["input"])
            with self.subTest(input=case["input"]):
                self.assertEqual(shared.canonical(value), case["canonical"].encode("utf-8"))
                self.assertEqual(shared.canonical_digest(value), case["sha256"])

    def test_exact_utf8_golden_preserves_large_ints_and_unicode(self):
        value = {"z": [True, None, "e\u0301", "é", "<>&"], "a": {"n": (1 << 63) - 1}}
        expected = '{"a":{"n":9223372036854775807},"z":[true,null,"e\u0301","é","<>&"]}'.encode()
        self.assertEqual(shared.canonical(value), expected)
        self.assertEqual(shared.canonical_digest(value), hashlib.sha256(expected).hexdigest())
        self.assertEqual(shared.canonical({"n": -(1 << 63)}), b'{"n":-9223372036854775808}')

    def test_noncanonical_values_cannot_be_hashed(self):
        for value in (1.0, float("nan"), float("inf"), 1 << 63, -(1 << 63) - 1,
                      "\ud800", {"é": 1}, {1: "x"}, (1, 2), b"raw", {"n": 1.0}):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                shared.canonical(value)

    def test_bounded_depth_and_encoded_size(self):
        value = 0
        for _ in range(65):
            value = [value]
        with self.assertRaises(ValueError):
            shared.canonical(value)
        with self.assertRaises(ValueError):
            shared.canonical("x" * (1 << 20))


def sealed():
    wait = receipt()
    candidate = Snapshot().snapshot()
    intent = shared.claim(wait, candidate, intent_id=INTENT)
    manifest = dict(version=1, wait_id=wait["id"], receiver_task_id=TASK,
        receiver_id=RECEIVER, receiver_session_id="session-1", checkout_generation=7,
        intent_id=INTENT, binding=copy.deepcopy(BINDING), disclosure_id=GRANT,
        export_id=EXPORT, authority_generation=4, owner_consent_receipt_id=SOURCE,
        authorization_epoch=2, revision=3, outcome="approved",
        artifacts=[dict(artifact_id=EXPORT, sha256="ab" * 32, size_bytes=10)],
        outbox_event_id=PUBLISHER)
    return wait, candidate, intent, manifest


class Seal(unittest.TestCase):
    def test_exact_manifest_is_bound_to_durable_intent_and_snapshot(self):
        wait, candidate, intent, value = sealed()
        checked = shared.manifest(value, wait, intent, candidate)
        self.assertEqual(checked, value)
        checked["binding"]["result_name"] = "mutated"
        self.assertEqual(value["binding"], BINDING)

    def test_every_field_is_required_and_unknown_fields_are_rejected(self):
        wait, candidate, intent, value = sealed()
        for key in value:
            bad = copy.deepcopy(value)
            del bad[key]
            with self.subTest(missing=key), self.assertRaises(ValueError):
                shared.manifest(bad, wait, intent, candidate)
        with self.assertRaises(ValueError):
            shared.manifest(dict(value, secret="not allowed"), wait, intent, candidate)

    def test_foreign_manifest_cannot_cross_any_receiver_or_intent_fence(self):
        wait, candidate, intent, value = sealed()
        changes = dict(version=True, wait_id="wait-2", receiver_task_id=SOURCE,
            receiver_id=PUBLISHER, receiver_session_id="session-2", checkout_generation=8,
            intent_id=SOURCE, disclosure_id=EXPORT, export_id=GRANT, authorization_epoch=3,
            revision=4, outcome="rejected", binding=dict(BINDING, result_revision=2),
            authority_generation=True, owner_consent_receipt_id="bad", outbox_event_id="bad")
        for key, changed in changes.items():
            with self.subTest(key=key), self.assertRaises(ValueError):
                shared.manifest(dict(value, **{key: changed}), wait, intent, candidate)
        for key in ("revision", "authorization_epoch", "checkout_generation"):
            for changed in (True, float(value[key])):
                with self.subTest(key=key, changed=changed), self.assertRaises(ValueError):
                    shared.manifest(dict(value, **{key: changed}), wait, intent, candidate)

    def test_corrupted_durable_claim_is_refused_before_recovery(self):
        wait, candidate, intent, value = sealed()
        for key in intent:
            changed = copy.deepcopy(intent)
            changed[key] = None
            with self.subTest(key=key), self.assertRaises(ValueError):
                shared.manifest(value, wait, changed, candidate)
        with self.assertRaises(ValueError):
            shared.manifest(value, wait, dict(intent, extra="unknown"), candidate)
        with self.assertRaises(ValueError):
            shared.manifest(value, wait, intent, dict(candidate, state="pending"))

    def test_attachment_manifest_is_bounded_unique_and_strict(self):
        wait, candidate, intent, value = sealed()
        artifact = value["artifacts"][0]
        bad_lists = [None, {}, [artifact] * 2, [artifact] * 9,
            [dict(artifact, size_bytes=True)], [dict(artifact, size_bytes=-1)],
            [dict(artifact, size_bytes=(1 << 20) + 1)], [dict(artifact, sha256="BAD")],
            [dict(artifact, artifact_id="bad")], [dict(artifact, url="https://example.test")],
            [dict(artifact_id=SOURCE, sha256="ab" * 32, size_bytes=1 << 20), artifact]]
        for artifacts in bad_lists:
            with self.subTest(artifacts=artifacts), self.assertRaises(ValueError):
                shared.manifest(dict(value, artifacts=artifacts), wait, intent, candidate)
        self.assertEqual(shared.manifest(dict(value, artifacts=[]), wait, intent, candidate)["artifacts"], [])

    def test_nonapproval_states_do_not_inherit_approved_bytes(self):
        wait, candidate, intent, value = sealed()
        for state in ("conflict", "error", "revoked", "cancelled", "superseded"):
            observed = dict(candidate, state=state)
            claim = shared.claim(wait, observed, intent_id=INTENT)
            with self.subTest(state=state), self.assertRaises(ValueError):
                shared.manifest(dict(value, outcome=state), wait, claim, observed)
            empty = dict(value, outcome=state, artifacts=[])
            self.assertEqual(shared.manifest(empty, wait, claim, observed), empty)

    def test_delivery_request_uses_verified_seal_and_durable_fences(self):
        wait, candidate, intent, value = sealed()
        request = shared.delivery_request(value, wait, intent, candidate)
        self.assertEqual(request, dict(version=1, intent_id=INTENT,
            receiver_session_id="session-1", checkout_generation=7,
            expected_authorization_epoch=2, outbox_event_id=PUBLISHER))
        with self.assertRaises(ValueError):
            shared.delivery_request(dict(value, authorization_epoch=3), wait, intent, candidate)


class Transport(unittest.TestCase):
    def test_shared_claim_key_is_stable_but_each_release_authorization_is_fresh(self):
        from test_mesh import Opener
        from mesh_runner.mesh import MeshClient
        from uuid import UUID
        op = Opener()  # external boundary: observe required Mesh POST headers
        client = MeshClient("https://example.test", "fixture", opener=op)
        wait, candidate, intent, value = sealed()
        keys = []
        for method, body in ((client.resolve_shared_result, intent),
                             (client.deliver_shared_result, shared.delivery_request(value, wait, intent, candidate))):
            method(TASK, wait["id"], body)
            key = dict((k.lower(), v) for k, v in op.req.header_items()).get("idempotency-key", "")
            self.assertEqual(str(UUID(key)), key)
            method(TASK, wait["id"], body)
            repeated = dict((k.lower(), v) for k, v in op.req.header_items())["idempotency-key"]
            self.assertEqual(str(UUID(repeated)), repeated)
            if method == client.resolve_shared_result:
                self.assertEqual(repeated, key)
            else:
                self.assertNotEqual(repeated, key)
            keys.append(key)
        self.assertNotEqual(*keys)
        client.idempotency_keys = False
        op.req = None
        for method in (client.resolve_shared_result, client.deliver_shared_result):
            with self.assertRaises(ValueError):
                method(TASK, wait["id"], intent)
            self.assertIsNone(op.req)

    def test_shared_release_never_replays_a_lost_transport_answer(self):
        from mesh_runner.mesh import MeshClient, MeshError
        calls = []
        def disconnected(request, timeout=None):
            # mock: external Mesh HTTP transport, after a possibly committed release
            calls.append(request)
            raise TimeoutError("reply lost")
        client = MeshClient("https://example.test", "fixture", opener=disconnected)
        wait, candidate, intent, value = sealed()
        request = shared.delivery_request(value, wait, intent, candidate)
        with self.assertRaises(MeshError):
            client.deliver_shared_result(TASK, wait["id"], request)
        self.assertEqual(len(calls), 1)

    def test_shared_release_reads_a_bounded_response_before_json_parsing(self):
        import io
        from mesh_runner.mesh import MeshClient, MeshError
        response = io.BytesIO(b" " * (3 * shared.MAX_BYTES + 2))
        class Capture:
            # mock: external Mesh HTTP response, count actual bytes consumed
            def __enter__(self):
                return self
            def __exit__(self, *exc):
                pass
            def read(self, size=-1):
                return response.read(size)
        client = MeshClient("https://example.test", "fixture", opener=lambda *a, **k: Capture())
        wait, candidate, intent, value = sealed()
        with self.assertRaises(MeshError):
            client.deliver_shared_result(TASK, wait["id"], shared.delivery_request(value, wait, intent, candidate))
        self.assertLessEqual(response.tell(), 3 * shared.MAX_BYTES + 1)

    def test_shared_claim_and_release_have_separate_receiver_only_endpoints(self):
        from test_mesh import Opener
        from mesh_runner.mesh import MeshClient
        op = Opener()  # external boundary: record the HTTP request, without a live disclosure
        client = MeshClient("https://example.test", "fixture", opener=op)
        wait, candidate, intent, value = sealed()
        client.resolve_shared_result(TASK, wait["id"], intent)
        self.assertEqual(op.req.method, "POST")
        self.assertEqual(op.req.full_url,
                         f"https://example.test/api/v1/tasks/{TASK}/waits/{wait['id']}/resolve")
        self.assertEqual(json.loads(op.req.data), dict(resolution="met", cause="shared result claimed",
                                                      shared_result_claim=intent))
        request = shared.delivery_request(value, wait, intent, candidate)
        client.deliver_shared_result(TASK, wait["id"], request)
        self.assertEqual(op.req.method, "POST")
        self.assertEqual(op.req.full_url,
                         f"https://example.test/api/v1/tasks/{TASK}/waits/{wait['id']}/delivery")
        self.assertEqual(json.loads(op.req.data), request)
        client.resolve_shared_result(TASK, wait["id"], intent, "invalid")
        self.assertEqual(json.loads(op.req.data)["resolution"], "invalid")

    def test_invalid_path_segments_fail_before_transport(self):
        from test_mesh import Opener
        from mesh_runner.mesh import MeshClient
        op = Opener()  # external boundary: no request may be sent for invalid identities
        client = MeshClient("https://example.test", "fixture", opener=op)
        for task, wid in (("../source", "w"), (TASK, "x/y"), (TASK, "x?admin=1"), (TASK, "")):
            for method in (client.resolve_shared_result, client.deliver_shared_result):
                with self.subTest(task=task, wid=wid, method=method.__name__), self.assertRaises(ValueError):
                    method(task, wid, {})
                self.assertIsNone(op.req)


class Mapping(unittest.TestCase):
    def mapped(self, wait=None, **options):
        return from_typed(dict(id="outcome-1", kind="wait", wait_id="wait-1"),
                          receipt() if wait is None else wait, dt.datetime.now(dt.timezone.utc),
                          self_task8=TASK[:8], **options)

    def test_disabled_by_default_even_with_an_accepted_receipt(self):
        out = self.mapped()
        self.assertEqual(out.kind, "unparsed")
        self.assertIn("shared_result", out.note)
        self.assertIn("disabled", out.note)

    def test_opt_in_preserves_receiver_binding_without_source_target(self):
        out = self.mapped(shared_result=True)
        self.assertEqual(out.kind, "shared_result", out.note)
        self.assertTrue(out.is_wait)
        self.assertEqual(out.target, GRANT)
        self.assertEqual(out.extra["shared_result_binding"], BINDING)
        self.assertEqual(out.extra["receiver_session_id"], "session-1")
        self.assertEqual(out.extra["checkout_generation"], 7)

    def test_outcome_note_is_not_part_of_the_receiver_disclosure(self):
        wait = receipt()
        wait["note"] = "outside exact export consent"
        out = from_typed(dict(id="outcome-1", kind="wait", wait_id=wait["id"],
                              note="outside exact export consent"), wait,
                         dt.datetime.now(dt.timezone.utc), self_task8=TASK[:8], shared_result=True)
        self.assertEqual(out.kind, "shared_result")
        self.assertEqual(out.note, "")

    def test_foreign_actor_route_session_and_wait_kinds_are_refused(self):
        changes = [dict(agent_id=PUBLISHER), dict(task_id=SOURCE), dict(task_id=EXPORT),
                   dict(id="wait-2"), dict(receiver_session_id=None), dict(checkout_generation=True),
                   dict(disclosure_id="bad"), dict(target_task_id=SOURCE), dict(target_condition="accepted"),
                   dict(shared_result_future="private"), dict(result_binding={"source": SOURCE})]
        for fields in changes:
            with self.subTest(fields=fields):
                self.assertEqual(self.mapped(dict(receipt(), **fields), shared_result=True).kind, "unparsed")

    def test_each_binding_field_is_required_and_no_legacy_upgrade_occurs(self):
        for key in BINDING:
            wait = receipt()
            wait["shared_result_binding"].pop(key)
            with self.subTest(field=key):
                self.assertEqual(self.mapped(wait, shared_result=True).kind, "unparsed")
        wait = receipt()
        wait["kind"] = "result"
        self.assertEqual(self.mapped(wait, shared_result=True).kind, "unparsed")


def wire():
    return json.loads((Path(__file__).parent / "fixtures/shared_result_wire.json").read_text())


class Released(unittest.TestCase):
    def verify(self, fixture):
        return shared.delivery(fixture["delivery"], fixture["manifest"], fixture["receipt"],
                               fixture["claim"], fixture["snapshot"])

    def rebind(self, fixture):
        bound = fixture["receipt"]["shared_result_binding"]
        envelope = fixture["delivery"]["envelope"]
        bound["envelope_sha256"] = shared.canonical_digest(envelope)
        bound["scope_sha256"] = shared.canonical_digest(envelope["scope"])
        fixture["claim"]["binding"] = copy.deepcopy(bound)
        fixture["manifest"]["binding"] = copy.deepcopy(bound)
        fixture["delivery"]["manifest"] = copy.deepcopy(fixture["manifest"])
        fixture["snapshot"]["envelope_sha256"] = bound["envelope_sha256"]

    def test_api_wire_goldens_validate_the_entire_release(self):
        fixture = wire()
        self.assertEqual(shared.canonical(fixture["envelope"]).decode(), fixture["envelope_canonical"])
        self.assertEqual(shared.canonical_digest(fixture["envelope"]), fixture["envelope_sha256"])
        self.assertEqual(shared.canonical_digest(fixture["envelope"]["scope"]), fixture["scope_sha256"])
        verified = self.verify(fixture)
        self.assertEqual(verified, fixture["delivery"])
        verified["envelope"]["outcome"] = "rejected"
        self.assertEqual(fixture["delivery"]["envelope"]["outcome"], "approved")

    def test_released_schema_and_exact_saved_seal_are_required(self):
        fixture = wire()
        for key in fixture["delivery"]:
            changed = wire()
            changed["delivery"].pop(key)
            with self.subTest(missing=key), self.assertRaises(ValueError):
                self.verify(changed)
        for key, value in (("version", True), ("state", "approved"), ("delivery_event_id", "bad"),
                           ("unknown", "extra")):
            changed = wire()
            changed["delivery"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(changed)
        for key in ("authority_generation", "outbox_event_id", "owner_consent_receipt_id"):
            changed = wire()
            changed["delivery"]["manifest"][key] = 9 if key == "authority_generation" else INTENT
            with self.subTest(seal=key), self.assertRaises(ValueError):
                self.verify(changed)

    def test_closed_nested_schema_even_when_the_new_digest_is_bound(self):
        envelope = wire()["envelope"]
        changes = [((), key, None) for key in envelope]
        changes += [((), "future", "extra"), (("scope",), "future", "extra"),
                    (("scope",), "version", True), (("scope",), "purpose", "source_read"),
                    (("provenance",), "future", "extra"), (("provenance",), "version", True),
                    (("provenance", "records", 0), "kind", "url"),
                    (("provenance", "records", 0), "record_id", "https://example.test/secret"),
                    (("provenance", "records", 0), "head_sha", "short"),
                    (("provenance", "records", 0), "outcome", "success"),
                    (("provenance", "records", 0), "url", "https://example.test/secret"),
                    (("manifest", 0), "size", True), (("manifest", 0), "safe_name", "../carrier"),
                    (("manifest", 0), "safe_name", "a\\b"), (("manifest", 0), "safe_name", "bad\nname"),
                    (("manifest", 0), "media_type", "text/plain\r\nheader: x"),
                    (("manifest", 0), "extra", "secret"), ((), "source_assignee_generation", True)]
        for path, key, value in changes:
            changed = wire()
            target = changed["delivery"]["envelope"]
            for part in path:
                target = target[part]
            target[key] = value
            with self.subTest(path=path, key=key), self.assertRaises(ValueError):
                self.rebind(changed)
                self.verify(changed)

    def test_scope_and_envelope_manifest_are_exact_bijections(self):
        for allowed in ([], ["other.txt"], ["canary.txt", "canary.txt"], ["canary.txt", "extra.txt"]):
            changed = wire()
            changed["delivery"]["envelope"]["scope"]["allowed_files"] = allowed
            self.rebind(changed)
            with self.subTest(allowed=allowed), self.assertRaises(ValueError):
                self.verify(changed)
        for field in ("export_id", "source_task_id", "publisher_id", "result_name", "result_revision",
                      "head_sha", "preview_ref", "outcome"):
            changed = wire()
            env = changed["delivery"]["envelope"]
            env[field] = 2 if field == "result_revision" else "different"
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.verify(changed)

    def test_bytes_are_bounded_and_verified_before_any_delivery_is_returned(self):
        for value in ("", "eA==", "!invalid!", "c3ludGhldGljIGNhbmFyeTog0YDQsNC30YDQtdGI0LXQvdC+Cg==\n",
                      "A" * ((shared.MAX_BYTES + 2) // 3 * 4 + 4), None):
            changed = wire()
            changed["delivery"]["artifacts"][0]["content_base64"] = value
            with self.subTest(length=len(value) if value is not None else None), self.assertRaises(ValueError):
                self.verify(changed)
        for artifacts in ([], wire()["delivery"]["artifacts"] * 2,
                          [dict(wire()["delivery"]["artifacts"][0], artifact_id=INTENT)],
                          [dict(wire()["delivery"]["artifacts"][0], extra="secret")]):
            changed = wire()
            changed["delivery"]["artifacts"] = artifacts
            with self.subTest(artifacts=artifacts), self.assertRaises(ValueError):
                self.verify(changed)

    def test_rejected_is_a_release_outcome_and_never_approved(self):
        fixture = wire()
        fixture["snapshot"]["state"] = "rejected"
        fixture["manifest"]["outcome"] = "rejected"
        fixture["delivery"]["envelope"]["outcome"] = "rejected"
        self.rebind(fixture)
        self.assertEqual(self.verify(fixture)["envelope"]["outcome"], "rejected")

    def test_revocation_tombstone_is_exact_and_has_no_release_material(self):
        fixture = wire()
        fixture["delivery"] = fixture["tombstone"]
        self.assertEqual(self.verify(fixture), fixture["tombstone"])
        for key, value in (("wait_id", "other"), ("disclosure_id", GRANT), ("state", "approved"),
                           ("envelope", fixture["envelope"]), ("artifacts", []), ("version", 1)):
            changed = copy.deepcopy(fixture)
            changed["delivery"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(changed)

    def test_nonapproval_tombstones_never_accept_bytes_or_pending(self):
        for terminal in wire()["nonapproval_tombstones"]:
            fixture = wire()
            fixture["delivery"] = terminal
            self.assertEqual(self.verify(fixture), terminal)
            for key, value in (("envelope", fixture["envelope"]), ("artifacts", []),
                               ("state", "pending"), ("state", "approved"), ("state", "unknown")):
                changed = copy.deepcopy(fixture)
                changed["delivery"][key] = value
                with self.subTest(state=terminal["state"], key=key, value=value), self.assertRaises(ValueError):
                    self.verify(changed)

    def test_file_names_and_mime_types_follow_exact_safe_wire_constraints(self):
        for name in ("报告.txt", "x" * 255):
            fixture = wire()
            envelope = fixture["delivery"]["envelope"]
            envelope["manifest"][0]["safe_name"] = name
            envelope["scope"]["allowed_files"] = [name]
            self.rebind(fixture)
            self.verify(fixture)
        for name in (".", "..", "a/b", "a\\b", "x" * 256, "bad\u0085.txt", "bad\u009f.txt"):
            fixture = wire()
            envelope = fixture["delivery"]["envelope"]
            envelope["manifest"][0]["safe_name"] = name
            envelope["scope"]["allowed_files"] = [name]
            self.rebind(fixture)
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.verify(fixture)
        for media in ("Text/plain", "text/plain; charset=utf-8", "plain", "text/", "a" * 250 + "/plain"):
            fixture = wire()
            fixture["delivery"]["envelope"]["manifest"][0]["media_type"] = media
            self.rebind(fixture)
            with self.subTest(media=media), self.assertRaises(ValueError):
                self.verify(fixture)

    def files(self, fixture, contents):
        files, compact, payload = [], [], []
        for i, data in enumerate(contents):
            identity = f"00000007-0000-4000-8000-{i + 1:012x}"
            name, digest = f"canary-{i}.txt", hashlib.sha256(data).hexdigest()
            files.append(dict(export_artifact_id=identity, safe_name=name, media_type="text/plain",
                              size=len(data), content_sha256=digest))
            compact.append(dict(artifact_id=identity, sha256=digest, size_bytes=len(data)))
            payload.append(dict(artifact_id=identity, content_base64=base64.b64encode(data).decode()))
        fixture["delivery"]["envelope"]["manifest"] = files
        fixture["delivery"]["envelope"]["scope"]["allowed_files"] = [f["safe_name"] for f in files]
        fixture["manifest"]["artifacts"] = compact
        fixture["delivery"]["artifacts"] = payload
        self.rebind(fixture)

    def test_exact_limits_have_positive_controls_and_no_partial_acceptance(self):
        for contents in ([], [b""], [b"x" * (shared.MAX_BYTES // 8)] * 8):
            fixture = wire()
            self.files(fixture, contents)
            self.assertEqual(self.verify(fixture), fixture["delivery"])
        for contents in ([b""] * 9, [b"x" * shared.MAX_BYTES, b"y"]):
            fixture = wire()
            self.files(fixture, contents)
            with self.assertRaises(ValueError):
                self.verify(fixture)
        fixture = wire()
        self.files(fixture, [b"first", b"last"])
        fixture["delivery"]["artifacts"][-1]["content_base64"] = base64.b64encode(b"lost").decode()
        with self.assertRaisesRegex(ValueError, "digest or size"):
            self.verify(fixture)

    def test_sorted_unique_export_manifest_and_bounded_provenance(self):
        for mutation in ("order", "ids", "names", "records"):
            fixture = wire()
            self.files(fixture, [b"a", b"b"])
            env = fixture["delivery"]["envelope"]
            if mutation == "order":
                env["manifest"].reverse()
            elif mutation == "ids":
                env["manifest"][1]["export_artifact_id"] = env["manifest"][0]["export_artifact_id"]
            elif mutation == "names":
                env["manifest"][1]["safe_name"] = env["manifest"][0]["safe_name"]
            else:
                env["provenance"]["records"] *= 33
            self.rebind(fixture)
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                self.verify(fixture)


if __name__ == "__main__":
    unittest.main()
