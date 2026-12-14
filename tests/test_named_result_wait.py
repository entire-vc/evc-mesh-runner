"""Named-result transport: real Runner lifecycle and persisted SQLite.

ResultMesh stands for the external HTTP boundary only.
"""
import copy
import datetime as dt
import hashlib
import io
import json
import re
import unittest
from urllib.parse import urlsplit

from fakes import AGENT_ID, FakeMesh, task
from mesh_runner.mesh import MeshError
from mesh_runner.outcome import from_typed
from mesh_runner.effects import runtime_state, wait_constraints
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store, iso
from test_typed_outcome import TypedTurn

TARGET = "0f1e2d3c-0000-4000-8000-000000000001"
EVENT = "1f1e2d3c-0000-4000-8000-000000000001"
OTHER = "2f1e2d3c-0000-4000-8000-000000000001"
PUBLISHER = "4f1e2d3c-0000-4000-8000-000000000001"
BINDING = dict(target_task_id=TARGET, result_name="Review  exact name\n", result_head_sha="ab" * 20,
               result_preview_ref="https://example.test/preview?q=exact", result_publisher_id=PUBLISHER)


def artifact(outcome="approved", event=EVENT):
    return dict(id=event, task_id=TARGET, name=BINDING["result_name"], uploaded_by=PUBLISHER,
                uploaded_by_type="agent", created_at="2026-01-01T00:00:00Z", artifact_type="data",
                metadata={"mesh_named_result": dict(version=1, outcome=outcome,
                    head_sha=BINDING["result_head_sha"], preview_ref=BINDING["result_preview_ref"],
                    source_url="https://example.test/decision")})


class ResultMesh(FakeMesh):
    """External API v4 fixture: authoritative snapshot and transactional claim.

    This models the server, not internal consumer helpers. Digest encoding is
    deliberately opaque to the consumer, as specified by the wire contract.
    """
    def __init__(self, tasks):
        super().__init__(tasks)
        self.items, self.revision = [], 0
        self.reads, self.resolves = [], []
        self.receipt = {}
        self.error = None
        self.cancel_on_resolve = False
        self.lose_cancel_reply = False
        self.before_cancel = None
        self.lose_resolve_reply = False
        self.fail_before_resolve = False
        self.observing = False
        self.on_resolve = None
        self.on_task = None
        self.on_receipt = None
        self.after_seal = None
        self.claims = []
        self.generation = 1
        self.snapshot_override = None
        self.snapshot_reads = 0

    def api_snapshot(self):
        self.snapshot_reads += 1
        if self.error:
            raise self.error
        if self.snapshot_override is not None:
            return copy.deepcopy(self.snapshot_override)
        proofs = []
        for item in self.items:
            envelope = item.get("metadata", {}).get("mesh_named_result", {})
            if (item.get("task_id") != TARGET or item.get("name") != BINDING["result_name"]
                    or item.get("uploaded_by") != PUBLISHER or item.get("uploaded_by_type") not in ("agent", "user")
                    or re.fullmatch(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", item.get("id", "")) is None
                    or set(envelope) != {"version", "outcome", "head_sha", "preview_ref", "source_url"}
                    or type(envelope.get("version")) is not int or envelope["version"] != 1
                    or envelope.get("outcome") not in ("approved", "rejected")
                    or envelope.get("head_sha") != BINDING["result_head_sha"]
                    or envelope.get("preview_ref") != BINDING["result_preview_ref"]
                    or urlsplit(envelope.get("source_url", "")).scheme != "https"):
                continue
            immutable = [item[k] for k in ("id", "task_id", "name", "uploaded_by", "uploaded_by_type", "created_at")]
            digest = hashlib.sha256(json.dumps([immutable, envelope], sort_keys=True).encode()).hexdigest()
            proofs.append(dict(artifact_id=item["id"], digest=digest, outcome=envelope["outcome"],
                               source_url=envelope["source_url"]))
        kinds = {p["outcome"] for p in proofs}
        revision = f"snapshot/{self.revision}/" + hashlib.sha256(json.dumps(proofs).encode()).hexdigest()
        return dict(version=1, revision=revision, artifacts=proofs,
                    outcome="conflict" if len(kinds) == 2 else next(iter(kinds), "pending"))

    def wait_receipt(self, tid, wid):
        self.reads.append(("receipt", wid))
        if self.on_receipt:
            self.on_receipt()
        value = copy.deepcopy(self.receipt)
        if not value.get("resolved_at"):
            value["result_snapshot"] = self.api_snapshot()
        return value

    def task(self, tid):
        if self.on_task:
            self.on_task(tid)
        value = super().task(tid)
        return {"task": value} if self.observing else value  # actual Mesh task response envelope

    def checkout(self, tid, session_id, request_id, ttl_minutes=120):
        co = super().checkout(tid, session_id, request_id, ttl_minutes)
        co.generation = self.generation
        return co

    def resolve_wait(self, tid, wid, resolution, cause):
        if resolution != "cancelled":
            raise AssertionError("legacy met/cause must not deliver named results")
        if tid != self.receipt["task_id"] or wid != self.receipt["id"]:
            raise MeshError(404, "unknown wait")
        self.resolves.append((wid, resolution, cause))
        if self.before_cancel:
            self.before_cancel()
        if self.receipt.get("resolved_at"):
            if self.receipt["resolution"] != resolution:
                raise MeshError(409, "wait already ended")
        else:
            self.receipt.update(resolved_at=iso(), resolution=resolution, resolve_cause=cause)
        if self.lose_cancel_reply:
            self.lose_cancel_reply = False
            raise MeshError(503, "lost cancellation reply")
        return {"wait": copy.deepcopy(self.receipt)}

    def cancel_wait(self):
        if self.receipt.get("result_manifest"):
            raise MeshError(409, "already sealed")
        self.receipt.update(resolved_at=iso(), resolution="cancelled", resolve_cause="operator cancel")

    def resolve_named_result(self, tid, wid, claim, resolution="met"):
        cause = "named result claimed"
        self.resolves.append((wid, resolution, cause))
        self.claims.append(copy.deepcopy(claim))
        if self.on_resolve:
            callback, self.on_resolve = self.on_resolve, None
            callback()
        if self.fail_before_resolve:
            self.fail_before_resolve = False
            raise MeshError(503, "resolve did not reach server")
        if self.cancel_on_resolve:
            self.cancel_wait()
        if self.receipt.get("resolved_at"):
            if (self.receipt["resolution"] != resolution
                    or self.receipt.get("result_manifest", {}).get("intent_id") != claim["intent_id"]):
                raise MeshError(409, "wait already ended")
        else:
            snapshot = self.api_snapshot()
            if set(claim) != {"version", "intent_id", "expected_revision", "receiver_session_id", "binding"}:
                raise MeshError(422, "unknown claim fields")
            if claim["binding"] != BINDING or claim["receiver_session_id"] != self.receipt.get("session_id"):
                raise MeshError(409, "binding/session mismatch")
            if claim["expected_revision"] != snapshot["revision"]:
                raise MeshError(409, "stale source revision")
            if resolution != ("invalid" if snapshot["outcome"] == "conflict" else "met"):
                raise MeshError(422, "wrong resolution")
            self.receipt.update(resolved_at=iso(), resolution=resolution, resolve_cause=cause)
            self.receipt["result_manifest"] = dict(version=1, wait_id=wid, receiver_task_id=tid,
                intent_id=claim["intent_id"], receiver_session_id=self.receipt.get("session_id"),
                binding=copy.deepcopy(BINDING), revision=snapshot["revision"], outcome=snapshot["outcome"],
                artifacts=copy.deepcopy(snapshot["artifacts"]))
        if self.after_seal:
            self.after_seal()
        if self.lose_resolve_reply:
            self.lose_resolve_reply = False
            raise MeshError(0, "lost response")
        return {"wait": copy.deepcopy(self.receipt)}

    def add_dependency(self, *args, **kwargs):
        raise AssertionError("a result wait must never create a dependency")

    def dependencies(self, *args, **kwargs):
        if self.observing:
            raise AssertionError("a result wait must never observe dependencies")
        return super().dependencies(*args, **kwargs)


class Mapping(unittest.TestCase):
    def mapped(self, **fields):
        receipt = dict(id="w-1", task_id=task(1)["id"], agent_id=AGENT_ID, kind="result", **BINDING)
        receipt.update(fields)
        return from_typed(dict(id="o-1", kind="wait", wait_id="w-1"), receipt,
                          dt.datetime.now(dt.timezone.utc), self_task8=task(1)["id"][:8])

    def test_exact_binding_is_a_typed_wait(self):
        out = self.mapped()
        self.assertEqual(out.kind, "result", out.note)
        self.assertTrue(out.is_wait)
        self.assertEqual(out.extra["result_binding"], BINDING)
        self.assertEqual(out.target, TARGET)

    def test_wait_identity_fallback_and_mismatch(self):
        receipt = dict(kind="result", **BINDING)
        row = dict(id="o-1", kind="wait", wait_id="w-1")
        now = dt.datetime.now(dt.timezone.utc)
        out = from_typed(row, receipt, now)
        self.assertEqual((out.kind, out.typed["wait_id"]), ("result", "w-1"))
        receipt["id"] = "w-2"
        self.assertEqual(from_typed(row, receipt, now).kind, "unparsed")
        row.pop("wait_id")
        out = from_typed(row, receipt, now)
        self.assertEqual((out.kind, out.typed["wait_id"]), ("result", "w-2"))

    def test_bounded_schema_and_foreign_fields_fail_closed(self):
        bad = [dict(result_name=""), dict(result_name="x" * 501), dict(result_head_sha="AB" * 20),
               dict(result_head_sha="ab"), dict(result_preview_ref="http://example.test"),
               dict(result_preview_ref="https://"), dict(result_preview_ref="https://x/" + "x" * 2048),
               dict(result_preview_ref="artifact:garbage"), dict(result_publisher_id="no"),
               dict(target_task_id=task(1)["id"]), dict(target_condition="task_done"),
               dict(project_path="group/project"), dict(until_at=iso()), dict(result_name=3)]
        bad.append(dict(result_outcome="approved"))
        for fields in bad:
            with self.subTest(fields=fields):
                self.assertEqual(self.mapped(**fields).kind, "unparsed")
        self.assertEqual(self.mapped(result_head_sha="ab" * 32).kind, "result")
        self.assertEqual(self.mapped(result_preview_ref="artifact:" + EVENT).kind, "result")

    def test_claim_transport_keeps_legacy_resolve_separate(self):
        from test_mesh import Opener
        from mesh_runner.mesh import MeshClient
        op = Opener()
        client = MeshClient("https://example.test", "fixture", opener=op)
        prepared = {"version": 1, "intent_id": OTHER, "expected_revision": "opaque:revision-1",
                    "receiver_session_id": None, "binding": BINDING}
        client.resolve_named_result(TARGET, EVENT, prepared)
        self.assertEqual(op.req.method, "POST")
        self.assertEqual(op.req.full_url, f"https://example.test/api/v1/tasks/{TARGET}/waits/{EVENT}/resolve")
        self.assertEqual(json.loads(op.req.data), dict(resolution="met", cause="named result claimed",
                                                       result_claim=prepared))
        client.resolve_wait(TARGET, EVENT, "cancelled", "operator")
        self.assertEqual(json.loads(op.req.data), dict(resolution="cancelled", cause="operator"))
        client.resolve_named_result(TARGET, EVENT, prepared, "invalid")
        self.assertEqual(json.loads(op.req.data), dict(resolution="invalid", cause="named result claimed",
                                                     result_claim=prepared))

    def test_snapshot_schema_is_bounded_and_fail_closed(self):
        from mesh_runner.named_result_wait import snapshot
        proof = dict(artifact_id=EVENT, digest="19" * 32, outcome="approved",
                     source_url="https://example.test/decision")
        value = dict(version=1, revision="opaque/日本:1", outcome="approved", artifacts=[proof])
        self.assertEqual(snapshot(value), value)
        for change in (dict(version=True), dict(version=2), dict(revision=1), dict(revision=""),
                       dict(revision="x" * 2049), dict(outcome="pending"), dict(extra=1),
                       dict(artifacts=[]), dict(artifacts=[proof] * 1001), dict(artifacts=[proof, proof]),
                       dict(artifacts=[dict(proof, digest="bad")]), dict(artifacts=[dict(proof, digest="AA" * 32)]),
                       dict(artifacts=[dict(proof, source_url="http://example.test")]),
                       dict(artifacts=[dict(proof, artifact_id="bad")])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                snapshot(dict(value, **change))

    def test_v4_snapshot_and_manifest_are_not_binding_fields(self):
        self.assertEqual(self.mapped(result_snapshot={}, result_manifest={}).kind, "result")


class ResultFlow(TypedTurn):
    def runner(self, mesh, gitlab=None):
        runs = self.__dict__.setdefault("_runners", [])
        r = AgentRunner(self.cfg, self.agent, Store(self.root / f"result-{len(runs)}.sqlite"),
                        mesh=mesh, adapter=self.adapter, gitlab=gitlab)
        runs.append(r)
        return r

    def flow(self, session=None):
        source = task(1)
        mesh = ResultMesh([source])
        r = self.run_turn(mesh, source)
        receipt = dict(kind="result", task_id=source["id"], agent_id=AGENT_ID, session_id=session, **BINDING)
        self.typed(mesh, source, "wait", receipt)
        mesh.receipt = copy.deepcopy(receipt)
        a = self.finish_turn(r)
        self.assertEqual(a.state, "waiting")
        self.assertEqual(a.wait["kind"], "result")
        return r, mesh, a, source

    def observe(self, r, a):
        r.mesh.observing = True
        r._wake_one(a)
        return r.store.get(a.id)

    def test_malformed_wait_identity_is_rejected_before_waiting(self):
        for value in (None, "", " ", "w\n1", 123, [], "w" * 201,
                      "a/b", "a?b", "a#b", "a%2fb", "a\\b", ".", "..", "é"):
            with self.subTest(value=value):
                source = task(1)
                mesh = ResultMesh([source])
                r = self.run_turn(mesh, source)
                receipt = dict(kind="result", task_id=source["id"], agent_id=AGENT_ID, **BINDING)
                self.typed(mesh, source, "wait", receipt)
                row = mesh.outcomes[source["id"]][0]
                if value is None:
                    receipt.pop("id")
                    row.pop("wait_id")
                else:
                    receipt["id"] = row["wait_id"] = value
                mesh.receipt = copy.deepcopy(receipt)
                a = self.finish_turn(r)
                self.assertEqual((a.state, a.no_outcome), ("ready", 1))
                self.assertIn("wait ID", a.wake_text)
                self.assertFalse(mesh.reads)
                self.assertFalse(mesh.resolves)

    def test_persisted_malformed_wait_identity_blocks_once_after_restart(self):
        from mesh_runner.mesh import MeshClient
        for value in (None, "", " ", "w\n1", 123, [], "w" * 201,
                      "a/b", "a?b", "a#b", "a%2fb", "a\\b", ".", "..", "é"):
            with self.subTest(value=value):
                r, mesh, a, _ = self.flow()
                wait = dict(a.wait)
                if value is None:
                    wait.pop("mesh_wait_id")
                else:
                    wait["mesh_wait_id"] = value
                r.store.update(a, wait=wait)
                r.store.close()
                r.store = Store(r.store.path)
                requests = []
                def opener(req, timeout=None):
                    requests.append(req)
                    return io.BytesIO(b"{}")
                client = MeshClient("https://example.test", "fixture", opener=opener)
                mesh.wait_receipt = client.wait_receipt
                mesh.resolve_named_result = client.resolve_named_result
                a = self.observe(r, r.store.get(a.id))
                self.assertEqual(a.state, "waiting")
                self.assertIn("wait ID", a.wait["result_blocked"])
                self.assertEqual(len(self.events(r, a, "named_result_blocked")), 1)
                a = self.observe(r, a)
                self.assertEqual(len(self.events(r, a, "named_result_blocked")), 1)
                self.assertFalse(mesh.reads)
                self.assertFalse(mesh.resolves)
                self.assertFalse(requests)

    def test_ordinary_typed_settlement_and_preexisting_result(self):
        r, mesh, a, source = self.flow()
        self.assertEqual(a.wait["result_binding"], BINDING)
        self.assertNotIn("card_dependency", a.wait)
        self.assertEqual(runtime_state(a, "builder")["ref"], "result:" + TARGET)
        constraint = wait_constraints(a)[0]
        self.assertEqual(constraint["wake"]["predicate"], "result")
        self.assertEqual(constraint["wake"]["target"], BINDING)
        mesh.items = [artifact()]  # publication predates arm; no time cursor
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertIn("approved", a.wake_text)
        self.assertIn(EVENT, a.wake_text)
        self.assertIn("https://example.test/decision", a.wake_text)
        self.assertEqual(a.wait["result_delivery"]["artifacts"][0]["artifact_id"], EVENT)
        self.assertEqual(mesh.resolves[0][1:], ("met", "named result claimed"))

    def test_noise_and_positive_control(self):
        mutations = [dict(task_id=OTHER), dict(name=BINDING["result_name"].strip()), dict(uploaded_by=OTHER),
                     dict(uploaded_by_type="service"), dict(metadata={}), dict(body="approved"),
                     dict(id="not-uuid")]
        for field in ("head_sha", "preview_ref", "outcome", "version", "source_url"):
            item = artifact()
            item["metadata"]["mesh_named_result"][field] = {"version": True, "source_url": "http://x"}.get(field, "wrong")
            mutations.append(item)
        r, mesh, a, _ = self.flow()
        for change in mutations:
            item = artifact()
            if set(change) == {"body"}:
                item["metadata"] = {}
            item.update(change)
            item.setdefault("metadata", {})["publisher_id"] = AGENT_ID
            mesh.items = [item]
            a = self.observe(r, a)
            self.assertEqual(a.state, "waiting", change)
        mesh.items = [artifact()]
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")

    def test_publication_after_seal_before_local_ready_keeps_manifest(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        def publish_on_final_receipt():
            if mesh.receipt.get("result_manifest"):
                mesh.items.append(artifact("rejected", OTHER))
                mesh.revision += 1
        mesh.on_receipt = publish_on_final_receipt
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(len(mesh.items), 2)
        self.assertEqual(a.wait["result_delivery"], mesh.receipt["result_manifest"])
        self.assertEqual(a.wait["result_delivery"]["outcome"], "approved")

    def test_rejected_is_explicit_and_never_approved(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact("rejected")]
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["result_delivery"]["outcome"], "rejected")
        self.assertEqual(mesh.resolves[0][1:], ("met", "named result claimed"))
        self.assertNotIn("outcome=approved", a.wake_text)

    def test_operator_inspect_closed_source_and_wrong_sha(self):
        from mesh_runner.named_result_control import inspect_wait

        r, mesh, a, _ = self.flow()
        mesh.tasks[TARGET] = task(2, cat="done", assignee_id=PUBLISHER)
        mesh.tasks[TARGET]["id"] = TARGET
        wrong_head = artifact()
        wrong_head["metadata"]["mesh_named_result"]["head_sha"] = "cd" * 20
        mesh.items = [wrong_head]
        view = inspect_wait(r.store, mesh, a.agent, a.task_id)
        self.assertEqual((view["task_id"], view["wait_id"], view["attempt_id"]),
                         (a.task_id, a.wait["mesh_wait_id"], a.id))
        self.assertEqual(view["source"], {"task_id": TARGET, "status_category": "done"})
        self.assertEqual(view["binding"], BINDING)
        self.assertEqual((view["exact_result"], view["exact_artifact_count"]), ("pending", 0))
        self.assertEqual(self.observe(r, a).state, "waiting")
        self.assertFalse(mesh.resolves)
        mesh.items.append(artifact(event=OTHER))
        view = inspect_wait(r.store, mesh, a.agent, a.task_id)
        self.assertEqual((view["exact_result"], view["exact_artifact_count"]), ("approved", 1))
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["result_delivery"]["artifacts"][0]["artifact_id"], OTHER)

    def test_operator_cancel_exact_wait_and_resume_after_restart(self):
        from mesh_runner.named_result_control import request_cancel

        r, mesh, a, _ = self.flow()
        wid = a.wait["mesh_wait_id"]
        session_id = a.session_id
        reason = "Source closed with a different revision"
        with self.assertRaises(ValueError):
            request_cancel(r.store, mesh, "other-lane", a.task_id, wid, a.id, reason)
        for task_id, wait_id, attempt_id in ((OTHER, wid, a.id), (a.task_id, "old-wait", a.id),
                                             (a.task_id, wid, OTHER)):
            with self.assertRaises(ValueError):
                request_cancel(r.store, mesh, a.agent, task_id, wait_id, attempt_id, reason)
        operator_store = Store(r.store.path, initialize=False)
        try:
            args = (operator_store, mesh, a.agent, a.task_id, wid, a.id, reason)
            self.assertEqual(request_cancel(*args)["status"], "requested")
            self.assertEqual(request_cancel(*args)["status"], "requested")
            with self.assertRaises(ValueError):
                request_cancel(*args[:-1], "A different reason")
            self.assertFalse(mesh.resolves)
            self.assertEqual(r.store.get(a.id).state, "waiting")
            mesh.lose_cancel_reply = True
            r.WAKE_READ_FAILURES = 1
            r.WAKE_READ_FAILURE_SPAN = dt.timedelta(0)
            r._wake_budgeted(r.store.get(a.id))
            self.assertEqual(mesh.receipt["resolution"], "cancelled")
            self.assertEqual(r.store.get(a.id).state, "waiting")
            self.assertEqual(request_cancel(*args)["status"], "requested")
            r.store.close()
            r.store = Store(operator_store.path)
            r._wake_budgeted(r.store.get(a.id))
            a = r.store.get(a.id)
            self.assertEqual((a.id, a.state, a.session_id), (args[5], "ready", session_id))
            self.assertEqual(runtime_state(a, a.agent), {"kind": "queued", "lane": a.agent})
            self.assertIn(reason, a.wake_text)
            self.assertIn("cancelled", a.wake_text)
            self.assertNotIn("result_delivery", a.wait)
            self.assertEqual(request_cancel(*args)["status"], "cancelled")
            self.assertEqual(mesh.resolves, [(wid, "cancelled", reason)])
            r.store.update(a, turns=a.turns + 1)
            with self.assertRaises(ValueError):
                request_cancel(*args)
        finally:
            operator_store.close()

    def test_operator_cancel_retry_after_lost_reply_and_temporary_forbidden(self):
        from mesh_runner.named_result_control import request_cancel

        r, mesh, a, _ = self.flow()
        wid = a.wait["mesh_wait_id"]
        reason = "Source closed with a different revision"
        args = (r.store, mesh, a.agent, a.task_id, wid, a.id, reason)
        self.assertEqual(request_cancel(*args)["status"], "requested")
        mesh.lose_cancel_reply = True
        with self.assertRaises(MeshError) as lost_reply:
            self.observe(r, r.store.get(a.id))
        self.assertEqual(lost_reply.exception.status, 503)
        self.assertEqual(mesh.receipt["resolution"], "cancelled")

        def forbidden():
            raise MeshError(403, "receipt temporarily forbidden")

        mesh.on_receipt = forbidden
        blocked = self.observe(r, r.store.get(a.id))
        self.assertEqual(blocked.state, "waiting")
        self.assertIn("HTTP 403", blocked.wait["result_blocked"])

        mesh.on_receipt = None
        self.assertEqual(request_cancel(*args)["status"], "requested")
        ready = self.observe(r, r.store.get(a.id))
        self.assertEqual((ready.state, ready.id, ready.session_id), ("ready", a.id, a.session_id))
        self.assertNotIn("result_blocked", ready.wait)
        self.assertIn(reason, ready.wake_text)
        self.assertEqual(request_cancel(*args)["status"], "cancelled")
        self.assertEqual(mesh.resolves, [(wid, "cancelled", reason)])

    def test_operator_cancel_refuses_cancellation_without_matching_local_request(self):
        from mesh_runner.named_result_control import request_cancel

        for staged_reason in (None, "A different operator reason"):
            with self.subTest(staged_reason=staged_reason):
                r, mesh, a, _ = self.flow()
                args = (r.store, mesh, a.agent, a.task_id, a.wait["mesh_wait_id"], a.id)
                if staged_reason is not None:
                    self.assertEqual(request_cancel(*args, staged_reason)["status"], "requested")
                mesh.cancel_wait()
                blocked = self.observe(r, r.store.get(a.id))
                self.assertIn("result_blocked", blocked.wait)
                with self.assertRaisesRegex(ValueError, "already resolved on Mesh"):
                    request_cancel(*args, staged_reason or "operator cancel")
                self.assertEqual(r.store.get(a.id).wait, blocked.wait)
                self.assertFalse(mesh.resolves)

    def test_operator_cancel_preserves_parallel_seal(self):
        from mesh_runner.named_result_control import request_cancel

        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        # Persist an ordinary seal intent, then simulate that request reaching Mesh
        # between the cancellation observer's receipt read and cancellation write.
        mesh.fail_before_resolve = True
        with self.assertRaises(MeshError):
            self.observe(r, a)
        a = r.store.get(a.id)
        wait_id = a.wait["mesh_wait_id"]
        args = (r.store, mesh, a.agent, a.task_id, wait_id, a.id, "Cancel this wait")
        self.assertEqual(request_cancel(*args)["status"], "requested")
        mesh.before_cancel = lambda: mesh.resolve_named_result(a.task_id, wait_id, a.wait["result_intent"])
        a = self.observe(r, r.store.get(a.id))
        self.assertEqual(a.state, "ready")
        self.assertEqual(mesh.receipt["resolution"], "met")
        self.assertEqual(a.wait["result_delivery"], mesh.receipt["result_manifest"])
        self.assertEqual(a.wait["result_delivery"]["artifacts"][0]["artifact_id"], EVENT)
        with self.assertRaises(ValueError):
            request_cancel(*args)

    def test_registration_race_and_source_closure_do_not_decide(self):
        r, mesh, a, _ = self.flow()
        # A closed source and matching comment/body are not an artifact event.
        source = task(2, cat="done")
        source["id"] = TARGET
        mesh.tasks[TARGET] = source
        mesh.comment_log[TARGET] = [dict(body="approved", author_id=PUBLISHER)]
        a = self.observe(r, a)
        self.assertEqual(a.state, "waiting")
        self.assertFalse(mesh.resolves)
        mesh.items = [artifact()]
        mesh.items[0]["uploaded_by_type"] = "user"
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")

    def test_unresolved_durable_candidate_is_rescanned_after_new_publication(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        mesh.fail_before_resolve = True
        with self.assertRaises(MeshError):
            self.observe(r, a)
        self.assertIn("result_intent", r.store.get(a.id).wait)
        mesh.items.append(artifact("rejected", OTHER))
        mesh.revision += 1
        a = self.observe(r, r.store.get(a.id))
        self.assertEqual(a.state, "waiting")
        self.assertNotIn("result_delivery", a.wait)
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["result_delivery"]["outcome"], "conflict")

    def test_complete_snapshot_conflict_has_no_approval(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact(), artifact("rejected", OTHER)]
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(mesh.receipt["resolution"], "invalid")
        self.assertEqual(a.wait["result_delivery"]["outcome"], "conflict")
        self.assertIn("invalid/conflict", a.wake_text)
        self.assertNotIn("outcome=approved", a.wake_text)

    def test_duplicate_and_restart_deliver_once(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact(), artifact(event=OTHER)]
        a = self.observe(r, a)
        before = (len(mesh.resolves), len(mesh.reads), a.wake_text)
        fresh_store = Store(r.store.path)
        self.addCleanup(fresh_store.db.close)
        lane = AgentRunner(self.cfg, self.agent, fresh_store, mesh=mesh)
        lane.me = mesh.me()
        lane._wake_one(a)
        after = fresh_store.get(a.id)
        self.assertEqual((len(mesh.resolves), len(mesh.reads), after.wake_text), before)

    def test_durable_intent_survives_resolve_response_loss(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        mesh.lose_resolve_reply = True
        with self.assertRaises(MeshError):
            self.observe(r, a)
        saved = r.store.get(a.id)
        self.assertEqual(saved.state, "waiting")
        self.assertIn("result_intent", saved.wait)
        fresh_store = Store(r.store.path)
        self.addCleanup(fresh_store.db.close)
        lane = AgentRunner(self.cfg, self.agent, fresh_store, mesh=mesh)
        lane.me = mesh.me()
        lane._wake_one(fresh_store.get(a.id))
        self.assertEqual(fresh_store.get(a.id).state, "ready")
        self.assertEqual(len(mesh.resolves), 1)

    def test_cancel_before_scan_and_during_resolve(self):
        for during in (False, True):
            r, mesh, a, _ = self.flow()
            mesh.items = [artifact()]
            if during:
                mesh.cancel_on_resolve = True
            else:
                mesh.receipt.update(resolved_at=iso(), resolution="cancelled", resolve_cause="operator")
            a = self.observe(r, a)
            self.assertEqual(a.state, "waiting")
            self.assertNotIn("outcome=approved", a.wake_text)

    def test_superseded_receipt_and_changed_generation_fail_closed(self):
        for change in ("receipt", "session", "generation", "wait"):
            r, mesh, a, _ = self.flow()
            mesh.items = [artifact()]
            stale = copy.deepcopy(a)
            if change == "receipt":
                mesh.receipt.update(resolved_at=iso(), resolution="superseded")
            elif change == "session":
                r.store.update(a, session_id="new-session")
            elif change == "generation":
                r.store.update(a, checkout={"generation": 999})
            else:
                r.store.update(a, wait=dict(a.wait, mesh_wait_id="new-wait"))
            self.observe(r, stale)
            self.assertEqual(r.store.get(a.id).state, "waiting")
            self.assertFalse(mesh.resolves)

    def test_conflict_before_seal_is_stale_then_rescanned(self):
        for lost in (False, True):
            r, mesh, a, _ = self.flow()
            mesh.items = [artifact()]
            def publish():
                self.assertEqual(r.store.get(a.id).wait["result_intent"], mesh.claims[-1])
                mesh.items.append(artifact("rejected", OTHER))
                mesh.revision += 1
            mesh.on_resolve = publish
            a = self.observe(r, a)
            self.assertEqual(a.state, "waiting")
            self.assertFalse(mesh.receipt.get("resolved_at"))
            self.assertNotIn("result_intent", a.wait)
            self.assertFalse(a.wake_text)
            mesh.lose_resolve_reply = lost
            if lost:
                with self.assertRaises(MeshError):
                    self.observe(r, a)
                fresh = Store(r.store.path)
                self.addCleanup(fresh.db.close)
                r = AgentRunner(self.cfg, self.agent, fresh, mesh=mesh)
                r.me = mesh.me()
            a = self.observe(r, r.store.get(a.id))
            self.assertEqual(a.state, "ready")
            self.assertEqual(a.wait["result_delivery"]["outcome"], "conflict")
            self.assertNotIn("outcome=approved", a.wake_text)

    def test_released_replacement_checkout_fences_observer_and_delivery_cas(self):
        for during in (False, True):
            r, mesh, a, _ = self.flow()
            mesh.generation = 999
            mesh.checkouts.pop(a.task_id, None)  # typed wait registration released the server lease
            mesh.items = [artifact()]
            def replace():
                self.assertTrue(r._acquire(a))
                r._release_checkout(a)
                self.assertFalse(r.store.get(a.id).checkout)
            if during:
                mesh.on_resolve = replace
            else:
                replace()
                fresh = Store(r.store.path)
                self.addCleanup(fresh.db.close)
                r = AgentRunner(self.cfg, self.agent, fresh, mesh=mesh)
                r.me = mesh.me()
            saved = self.observe(r, r.store.get(a.id))
            self.assertEqual(saved.state, "waiting")
            self.assertFalse(r.store.mark(r.agent.name, a.task_id, "named_result_delivery:" + a.wait["mesh_wait_id"]))

    def test_seal_recovery_after_restart_ignores_later_artifacts(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        mesh.lose_resolve_reply = True
        with self.assertRaises(MeshError):
            self.observe(r, a)
        proof = copy.deepcopy(mesh.receipt["result_manifest"])
        mesh.items.append(artifact("rejected", OTHER))
        mesh.revision += 1
        snapshot_reads = mesh.snapshot_reads
        fresh = Store(r.store.path)
        self.addCleanup(fresh.db.close)
        lane = AgentRunner(self.cfg, self.agent, fresh, mesh=mesh)
        lane.me = mesh.me()
        a = self.observe(lane, fresh.get(a.id))
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["result_delivery"], proof)
        self.assertEqual(a.wait["result_delivery"]["outcome"], "approved")
        self.assertEqual(mesh.snapshot_reads, snapshot_reads)
        self.assertEqual(len(mesh.resolves), 1)

    def test_server_checkout_generation_fences_a_released_foreign_lease(self):
        for generation in (1, 999):
            r, mesh, a, source = self.flow()
            mesh.items = [artifact()]
            source["checkout_generation"] = generation
            mesh.tasks[a.task_id] = source
            a = self.observe(r, a)
            self.assertEqual(a.state, "ready" if generation == 1 else "waiting")
            if generation != 1:
                self.assertFalse(mesh.resolves)

    def test_receiver_generation_change_after_resolve_prevents_delivery(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        def replaced(tid):
            if mesh.receipt.get("resolved_at"):
                mesh.tasks[tid]["checkout_generation"] = 999
        mesh.on_task = replaced
        a = self.observe(r, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("result_blocked", a.wait)
        self.assertFalse(a.wake_text)

    def test_lost_request_reuses_the_durable_intent_identity(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        mesh.fail_before_resolve = True
        with self.assertRaises(MeshError):
            self.observe(r, a)
        prepared = copy.deepcopy(r.store.get(a.id).wait["result_intent"])
        self.assertFalse(mesh.receipt.get("resolved_at"))
        a = self.observe(r, r.store.get(a.id))
        self.assertEqual(a.state, "ready")
        self.assertEqual(mesh.claims, [prepared, prepared])
        self.assertEqual(a.wait["result_delivery"]["intent_id"], prepared["intent_id"])

    def test_cancel_after_seal_is_terminal_not_confirmed_cancellation(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        refused = []
        def cancel():
            try:
                mesh.cancel_wait()
            except MeshError as exc:
                refused.append(exc.status)
        mesh.after_seal = cancel
        a = self.observe(r, a)
        self.assertEqual(refused, [409])
        self.assertEqual(a.state, "ready")
        self.assertEqual(mesh.receipt["resolution"], "met")
        self.assertEqual(a.wait["result_delivery"]["outcome"], "approved")

    def test_supersede_before_seal_prevents_delivery(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact()]
        mesh.on_resolve = lambda: mesh.receipt.update(resolved_at=iso(), resolution="superseded")
        a = self.observe(r, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("result_blocked", a.wait)
        self.assertFalse(a.wake_text)
        self.assertNotIn("result_manifest", mesh.receipt)

    def test_missing_malformed_or_mismatched_seal_cannot_deliver(self):
        mutations = [lambda p: None, lambda p: dict(p, version=True), lambda p: dict(p, version=2),
                     lambda p: dict(p, intent_id=OTHER), lambda p: dict(p, wait_id="other"),
                     lambda p: dict(p, binding=dict(p["binding"], result_head_sha="ff" * 20)),
                     lambda p: dict(p, revision=True), lambda p: dict(p, outcome="rejected"),
                     lambda p: dict(p, receiver_task_id=OTHER),
                     lambda p: dict(p, receiver_session_id="other-session"),
                     lambda p: dict(p, artifacts=[]), lambda p: dict(p, artifacts=p["artifacts"] * 3),
                     lambda p: dict(p, artifacts=[dict(p["artifacts"][0], digest="00" * 32)]),
                     lambda p: dict(p, artifacts=[dict(p["artifacts"][0], artifact_id=OTHER)]),
                     lambda p: dict(p, artifacts=[dict(p["artifacts"][0], source_url="https://other.test")]),
                     lambda p: dict(p, extra="unknown"), lambda p: dict(p, revision="other-revision"),
                     lambda p: dict(p, binding=dict(p["binding"], result_publisher_id=OTHER))]
        for mutate in mutations:
            with self.subTest(mutation=mutations.index(mutate)):
                r, mesh, a, _ = self.flow()
                mesh.items = [artifact()]
                mesh.after_seal = lambda: mesh.receipt.update(
                    result_manifest=mutate(mesh.receipt["result_manifest"]))
                a = self.observe(r, a)
                self.assertEqual(a.state, "waiting")
                self.assertIn("result_blocked", a.wait)
                self.assertNotIn("result_delivery", a.wait)
                reads = len(mesh.reads)
                self.observe(r, a)
                self.assertEqual(len(mesh.reads), reads)
                self.assertFalse(a.wake_text)

    def test_literal_v4_snapshot_manifest_and_session(self):
        r, mesh, a, _ = self.flow()
        mesh.snapshot_override = {
            "version": 1, "revision": "opaque/revision:日本",
            "outcome": "approved", "artifacts": [{"artifact_id": EVENT,
                "digest": "19" * 32, "outcome": "approved", "source_url": "https://example.test/decision"}]}
        # Literal owner-contract payload, not the consumer's event/digest codec.
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        intent = mesh.claims[0]
        self.assertEqual(intent, {"version": 1, "intent_id": intent["intent_id"],
            "expected_revision": "opaque/revision:日本", "receiver_session_id": None, "binding": BINDING})
        self.assertEqual(a.wait["result_delivery"], {
            "version": 1, "wait_id": a.wait["mesh_wait_id"], "receiver_task_id": a.task_id,
            "intent_id": intent["intent_id"], "receiver_session_id": None, "binding": BINDING,
            "revision": "opaque/revision:日本", "outcome": "approved",
            "artifacts": [{"artifact_id": EVENT, "digest": "19" * 32,
                "outcome": "approved", "source_url": "https://example.test/decision"}]})

    def test_v4_over_actual_client_transport_and_persisted_receiver(self):
        from mesh_runner.mesh import MeshClient
        for outcome in ("approved", "rejected", "conflict"):
            r, mesh, a, _ = self.flow(session="registered-receiver-session")
            # Use a production-shaped wait ID for the positive transport control.
            mesh.receipt["id"] = EVENT
            r.store.update(a, wait=dict(a.wait, mesh_wait_id=EVENT))
            a = r.store.get(a.id)
            mesh.items = [artifact("approved" if outcome == "conflict" else outcome)]
            if outcome == "conflict":
                mesh.items.append(artifact("rejected", OTHER))
            inspect, resolve = mesh.wait_receipt, mesh.resolve_named_result
            requests = []
            def opener(req, timeout=None):
                requests.append(req)
                if req.method == "GET":
                    self.assertTrue(req.full_url.endswith("/wait?wait_id=" + a.wait["mesh_wait_id"]))
                    response = inspect(a.task_id, a.wait["mesh_wait_id"])
                else:
                    self.assertEqual(req.full_url,
                        f"https://example.test/api/v1/tasks/{a.task_id}/waits/{EVENT}/resolve")
                    body = json.loads(req.data)
                    self.assertEqual(set(body), {"resolution", "cause", "result_claim"})
                    self.assertEqual(body["cause"], "named result claimed")
                    self.assertEqual(body["result_claim"]["receiver_session_id"], "registered-receiver-session")
                    response = resolve(a.task_id, a.wait["mesh_wait_id"], body["result_claim"], body["resolution"])
                return io.BytesIO(json.dumps(response).encode())
            client = MeshClient("https://example.test", "fixture", opener=opener)
            mesh.wait_receipt = client.wait_receipt
            mesh.resolve_named_result = client.resolve_named_result
            a = self.observe(r, a)
            self.assertEqual(a.state, "ready", outcome)
            self.assertEqual(a.wait["result_delivery"]["outcome"], outcome)
            self.assertEqual(len([req for req in requests if req.method == "POST"]), 1)

    def test_receiver_session_change_or_missing_snapshot_is_held(self):
        for mode in ("session", "missing", "malformed", "legacy"):
            r, mesh, a, _ = self.flow(session="registered-session")
            mesh.items = [artifact()]
            if mode == "session":
                mesh.receipt["session_id"] = None
            elif mode == "missing":
                mesh.wait_receipt = lambda *args: copy.deepcopy(mesh.receipt)
            elif mode == "malformed":
                mesh.snapshot_override = dict(version=1, revision="opaque", outcome="approved", artifacts=[])
            else:
                mesh.receipt.update(resolved_at=iso(), resolution="met", resolve_cause="approved")
            a = self.observe(r, a)
            self.assertEqual(a.state, "waiting")
            self.assertIn("result_blocked", a.wait)
            self.assertFalse(mesh.claims)
            self.assertFalse(a.wake_text)

    def test_manifest_order_is_not_a_wire_requirement(self):
        r, mesh, a, _ = self.flow()
        mesh.items = [artifact(), artifact(event=OTHER)]
        mesh.after_seal = lambda: mesh.receipt["result_manifest"]["artifacts"].reverse()
        a = self.observe(r, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(len(a.wait["result_delivery"]["artifacts"]), 2)

    def test_wrong_terminal_resolution_cannot_deliver_a_valid_manifest(self):
        for outcome, wrong in (("approved", "invalid"), ("conflict", "met")):
            r, mesh, a, _ = self.flow()
            mesh.items = [artifact()]
            if outcome == "conflict":
                mesh.items.append(artifact("rejected", OTHER))
            mesh.after_seal = lambda: mesh.receipt.update(resolution=wrong)
            a = self.observe(r, a)
            self.assertEqual(a.state, "waiting")
            self.assertIn("result_blocked", a.wait)
            self.assertFalse(a.wake_text)

    def test_source_denied_deleted_is_held_without_polling_storm(self):
        for status in (403, 404):
            r, mesh, a, _ = self.flow()
            mesh.error = MeshError(status, "source unavailable")
            a = self.observe(r, a)
            reads = len(mesh.reads)
            for _ in range(3):
                a = self.observe(r, a)
            self.assertEqual(a.state, "waiting")
            self.assertEqual(len(mesh.reads), reads)
            self.assertIn("result_blocked", a.wait)

    def test_unsupported_claim_endpoint_fails_closed_without_retries(self):
        for status in (400, 405, 422, 501):
            r, mesh, a, _ = self.flow()
            mesh.items = [artifact()]
            def unsupported(*args):
                raise MeshError(status, "seal not supported")
            mesh.resolve_named_result = unsupported
            a = self.observe(r, a)
            reads = len(mesh.reads)
            self.assertEqual(a.state, "waiting")
            self.assertIn("result_blocked", a.wait)
            self.observe(r, a)
            self.assertEqual(len(mesh.reads), reads)
            self.assertFalse(a.wake_text)
