"""Named technical artifacts remain independent of a producer's human release gate.

The Mesh boundary here checks runner bookkeeping only. Server evidence semantics are
checked separately by the opt-in live integration fixture.
"""
import datetime as dt

from fakes import AGENT_ID, task, write_replies
from mesh_runner.outcome import from_typed
from mesh_runner.store import iso
from test_card_wait_owned_edge import EDGE, OwnerCheckedMesh, server_edge
from test_typed_outcome import TypedTurn

CRITERION = "Technical artifact fixture ready"


class NamedArtifactHumanGate(TypedTurn):
    def flow(self, *, server_observed=False, criterion=CRITERION, condition="artifact_published"):
        source, target = task(1), task(3)
        target["human_gate"] = True
        mesh = OwnerCheckedMesh([source, target])
        write_replies(self.replies, {source["id"][:8]: "Recorded the outcome through Mesh."})
        r = self.runner(mesh)
        self.addCleanup(r.store.db.close)
        r.refresh_me()
        producer = r.store.create(self.agent.name, target["id"], "claude")
        r.store.update(producer, state="waiting", wait={"kind": "blocking", "handle": "owner",
                       "human_gate_ref": "fixture-gate", "since": iso(), "started": iso()})
        r.start_new(1)
        mesh.deps[source["id"]] = [server_edge(source, target, condition, "w-1")]
        receipt = dict(kind="card", task_id=source["id"], agent_id=AGENT_ID,
                       target_task_id=target["id"], target_condition=condition, criterion=criterion,
                       dependency_id=EDGE, dependency_generation=1, dependency_owned=True)
        if server_observed:
            receipt["server_observed"] = True
        self.typed(mesh, source, "wait", receipt)
        if server_observed:
            mesh.outcomes[source["id"]][0]["wait_server_observed"] = True
        mesh.receipts["w-1"] = receipt
        return r, self.finish_turn(r), mesh, source, target, receipt

    def assert_pending(self, r, a, mesh, source):
        a = r.store.get(a.id)
        self.assertEqual(a.state, "waiting", a.wake_text)
        self.assertEqual([e["id"] for e in mesh.deps[source["id"]]], [EDGE])
        self.assertFalse(mesh.deps[source["id"]][0]["condition_satisfied"])
        self.assertEqual(getattr(mesh, "resolved", []), [])
        self.assertEqual(mesh.wait_deletes, [])

    def check_preserved(self, server_observed):
        r, a, mesh, source, target, receipt = self.flow(server_observed=server_observed)
        self.assert_pending(r, a, mesh, source)
        self.assertEqual(a.wait["card_criterion"], CRITERION)
        # Read back from durable storage and reconstruct the declared Mesh wait as after recovery.
        recovered = r._own_declared_wait(source)
        self.assertEqual(recovered.extra["card_criterion"], CRITERION)
        self.assertEqual(r._card_wait_told(a, recovered), "")
        for gate, body in ((True, "Unrelated progress"), (False, "External text approved")):
            target["human_gate"] = gate
            mesh.add_comment(target["id"], body, author="producer",
                             at=dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=10))
            r._wake_one(r.store.get(a.id))
            self.assert_pending(r, a, mesh, source)
        self.assertFalse(target["human_gate"])

    def test_legacy_wait_and_owned_edge_survive_gate_comments_and_recovery(self):
        self.check_preserved(False)

    def test_server_observed_wait_remains_pending_without_named_evidence(self):
        self.check_preserved(True)

    def test_legacy_wait_wakes_on_mesh_satisfied_edge(self):
        r, a, mesh, source, target, receipt = self.flow()
        self.assert_pending(r, a, mesh, source)
        mesh.deps[source["id"]][0]["condition_satisfied"] = True
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertIn("artifact_published", r.store.get(a.id).wake_text)
        self.assertTrue(target["human_gate"])

    def test_server_receipt_wakes_only_when_mesh_resolves_it(self):
        r, a, mesh, source, target, receipt = self.flow(server_observed=True)
        self.assert_pending(r, a, mesh, source)
        receipt.update(resolved_at=iso(), resolution="met", resolve_cause="fixture evidence verified")
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertTrue(target["human_gate"])

    def test_blank_criterion_does_not_exempt_legacy_wait(self):
        r, a, mesh, source, target, receipt = self.flow(criterion=" \n\t ")
        self.assertEqual(a.state, "ready")
        self.assertIn("does not hold development", a.wake_text)
        self.assertEqual(mesh.deps[source["id"]], [])

    def test_ordinary_card_wait_still_respects_release_gate(self):
        r, a, mesh, source, target, receipt = self.flow(condition="task_done")
        self.assertEqual(a.state, "ready")
        self.assertIn("does not hold development", a.wake_text)

    def test_criterion_is_preserved_exactly(self):
        criterion = "  Technical  artifact\nfixture ready  "
        receipt = dict(kind="card", target_task_id=task(3)["id"],
                       target_condition="artifact_published", criterion=criterion)
        out = from_typed({"kind": "wait", "wait_id": "w-1"}, receipt,
                         dt.datetime.now(dt.timezone.utc))
        self.assertEqual(out.extra["card_criterion"], criterion)
