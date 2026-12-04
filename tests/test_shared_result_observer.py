"""Durable receiver observation with real SQLite and an HTTP wire boundary."""
import copy
import dataclasses
import hashlib
import io
import json
import urllib.error
import urllib.parse

from mesh_runner import shared_result_wait as shared
from mesh_runner import shared_result_resume as native
from mesh_runner.mesh import MeshClient, MeshError
from mesh_runner.store import Store
from mesh_runner.runner import AgentRunner
from mesh_runner.effects import Effects, runtime_state, wait_constraints
from test_runner import Bench
from test_shared_result_wait import wire
from test_shared_result_readback import example, CONSENT, EVENT
from test_typed_outcome import TypedTurn
from fakes import FakeMesh, task, calls


class WireHTTP:
    # mock: external boundary — Mesh HTTP, using the published protocol fixture.
    def __init__(self):
        self.fixture = wire()
        self.receipt = copy.deepcopy(self.fixture["receipt"])
        self.task = dict(id=self.receipt["task_id"], assignee_id=self.receipt["agent_id"],
                         status_category="in_progress", checked_out_by=None,
                         checkout_generation=7, checkout_session_id="synthetic-session-1")
        self.calls = []
        self.capable = True
        self.on_claim = self.on_delivery = None
        self.drop_seal = self.drop_delivery = self.revoked = self.reject_claim = False
        self.claims, self.deliveries = [], []
        self.readbacks = []
        self.consent = None
        self.on_readback = None
        self.drop_readback = False
        self.on_task = None

    def authorization(self):
        if self.consent is None:
            self.consent = example()[1]
            m = self.receipt["shared_result_manifest"]
            self.consent["policy"].update(wait_id=m["wait_id"],
                original_intent_id=m["intent_id"], receiver_task_id=m["receiver_task_id"],
                receiver_session_id=m["receiver_session_id"],
                original_checkout_generation=m["checkout_generation"])
            self.consent["preview_sha256"] = shared.canonical_digest(dict(version=1,
                policy=self.consent["policy"], grant_authorization_epoch=m["authorization_epoch"],
                authority_generation=m["authority_generation"]))
        return self.consent

    def __call__(self, request, timeout=None):
        path = urllib.parse.urlsplit(request.full_url).path.removeprefix("/api/v1")
        method, body = request.method, json.loads(request.data) if request.data else None
        self.calls.append((method, path, body))
        own = "/tasks/" + self.task["id"]
        wid = self.receipt["id"]
        if (method, path) == ("GET", "/shared-result-capabilities"):
            value = dict(self.fixture["capabilities_disabled"], enabled=self.capable)
        elif (method, path) == ("GET", "/shared-result-readback-capabilities"):
            value = dict(self.fixture["capabilities_disabled"],
                         capability="shared_result_native_readback", enabled=self.capable)
        elif (method, path) == ("GET", own + f"/waits/{wid}/readback-authorization"):
            value = self.authorization()
        elif (method, path) == ("GET", own):
            if self.on_task:
                self.on_task()
            value = self.task
        elif (method, path) == ("GET", own + "/wait"):
            value = self.fixture["tombstone"] if self.revoked else self.receipt
        elif (method, path) == ("POST", own + f"/waits/{wid}/resolve"):
            self.claims.append(body["shared_result_claim"])
            if self.on_claim:
                self.on_claim(body["shared_result_claim"])
            if self.reject_claim:
                raise urllib.error.HTTPError(request.full_url, 409, "claim refused", {}, None)
            sealed = copy.deepcopy(self.fixture["manifest"])
            sealed["intent_id"] = body["shared_result_claim"]["intent_id"]
            self.receipt["shared_result_manifest"] = sealed
            if self.drop_seal:
                raise urllib.error.HTTPError(request.full_url, 503, "lost seal response", {}, None)
            value = dict(wait=self.receipt, resolved=True)
        elif (method, path) == ("POST", own + f"/waits/{wid}/delivery"):
            if body["checkout_generation"] != self.task["checkout_generation"]:
                raise urllib.error.HTTPError(request.full_url, 409, "superseded", {}, None)
            self.deliveries.append(body)
            if self.on_delivery:
                self.on_delivery(body)
            if self.drop_delivery:
                raise urllib.error.HTTPError(request.full_url, 503, "lost delivery response", {}, None)
            value = copy.deepcopy(self.fixture["delivery"])
            value["manifest"] = self.receipt["shared_result_manifest"]
        elif (method, path) == ("POST", own + f"/waits/{wid}/readback"):
            self.readbacks.append(body)
            if self.on_readback:
                self.on_readback(body)
            if self.drop_readback:
                raise urllib.error.HTTPError(request.full_url, 503, "lost readback response", {}, None)
            value = dict(version=1, state="readback", readback_event_id=EVENT,
                readback_authorization_id=CONSENT, readback_epoch=1,
                original_delivery_event_id=self.fixture["delivery"]["delivery_event_id"],
                receiver_session_id=body["receiver_session_id"],
                current_checkout_generation=body["current_checkout_generation"],
                manifest=self.receipt["shared_result_manifest"], envelope=self.fixture["envelope"],
                artifacts=self.fixture["delivery"]["artifacts"])
            if self.revoked:
                value = dict(version=1, state="revoked", wait_id=wid, readback_authorization_id=CONSENT)
        else:
            raise AssertionError(f"unexpected protocol request: {method} {path}")
        return io.BytesIO(json.dumps(value).encode())


class NativeMesh(FakeMesh):
    # mock: external Mesh API, including monotonic checkouts and published wire.
    def __init__(self, own):
        super().__init__([own])
        self.actor, self.generation = own["assignee_id"], 0
        self.http = WireHTTP()
        self.http.task = self.tasks[own["id"]]
        self.protocol = MeshClient("https://example.test", "fixture", opener=self.http)

    def me(self):
        return dict(super().me(), id=self.actor)

    def my_tasks(self, cat):
        self._sync_turns()
        return [dict(t) for t in self.tasks.values()
                if t.get("assignee_id") == self.actor and self.category(t) in cat.split(",")]

    def task(self, tid):
        if self.http.on_task:
            self.http.on_task()
        return super().task(tid)

    def checkout(self, tid, session_id, request_id, ttl_minutes=120):
        co = super().checkout(tid, session_id, request_id, ttl_minutes)
        self.generation += 1
        co.generation = self.generation
        self.tasks[tid].update(checked_out_by=self.actor, checkout_session_id=session_id,
                               checkout_generation=co.generation)
        return co

    def release(self, co):
        super().release(co)
        self.tasks[co.task_id]["checked_out_by"] = None

    def shared_result_capabilities(self):
        return self.protocol.shared_result_capabilities()

    def shared_result_receipt(self, tid, wid):
        return self.protocol.shared_result_receipt(tid, wid)

    def resolve_shared_result(self, tid, wid, claim, resolution="met"):
        return self.protocol.resolve_shared_result(tid, wid, claim, resolution)

    def deliver_shared_result(self, tid, wid, request):
        return self.protocol.deliver_shared_result(tid, wid, request)

    def shared_result_readback_capabilities(self):
        return self.protocol.shared_result_readback_capabilities()

    def shared_result_readback_authorization(self, tid, wid):
        return self.protocol.shared_result_readback_authorization(tid, wid)

    def readback_shared_result(self, tid, wid, request, *, checkout):
        return self.protocol.readback_shared_result(tid, wid, request, checkout=checkout)


class Observer(Bench):
    def runner(self, mesh, gitlab=None):
        runs = self.__dict__.setdefault("_runners", [])
        r = AgentRunner(self.cfg, self.agent, Store(self.root / "state" / f"shared-{len(runs)}.sqlite"),
                        mesh=mesh, adapter=self.adapter, gitlab=gitlab)
        runs.append(r)
        return r

    def flow(self):
        http = WireHTTP()
        self.cfg.shared_result_waits = True
        r = self.runner(MeshClient("https://example.test", "fixture", opener=http))
        r.me = dict(id=http.receipt["agent_id"])
        a = r.store.create(self.agent.name, http.task["id"], self.agent.harness)
        r.life.to_running(a, session_id="native-session", turns=1)
        r.store.mark(a.agent, a.task_id, "checkout_incarnation", json.dumps(dict(
            attempt=a.id, session_id="synthetic-session-1", generation=7, request_id="request-1")))
        local = shared.park(r, a, http.receipt)
        r.life.to_waiting(a, wait=dict(kind="shared_result", mesh_wait_id=http.receipt["id"], **local))
        return r, http, a

    def observe(self, r, http, a):
        shared.observe(r, a, copy.deepcopy(http.task))
        return r.store.get(a.id)

    def restart(self, r, a):
        r.store.close()
        r.store = Store(r.store.path)
        return r.store.get(a.id)

    def ordinary_wait(self):
        self.cfg.shared_result_waits = True
        self.cfg.shared_result_native_readback = True
        actor = wire()["receipt"]["agent_id"]
        own = task(1, assignee_id=actor)
        mesh = NativeMesh(own)
        r = TypedTurn.run_turn(self, mesh, own)
        running, = r.store.by_state(self.agent.name, ("running",))
        accepted = copy.deepcopy(wire()["receipt"])
        accepted.update(task_id=own["id"], agent_id=actor,
                        checkout_generation=1, receiver_session_id=running.id)
        TypedTurn.typed(self, mesh, own, "wait", accepted)
        accepted["id"] = wire()["receipt"]["id"]
        mesh.outcomes[own["id"]][0]["wait_id"] = accepted["id"]
        mesh.outcomes[own["id"]][0]["agent_id"] = actor
        # An accepted Mesh turn command releases the checkout before the Runner reads it.
        mesh.checkouts.pop(own["id"])
        mesh.tasks[own["id"]]["checked_out_by"] = None
        mesh.http.receipt = accepted
        mesh.http.fixture["manifest"].update(wait_id=accepted["id"], receiver_task_id=own["id"],
            receiver_session_id=running.id, checkout_generation=1)
        mesh.http.fixture["tombstone"].update(wait_id=accepted["id"])
        a = self.finish_turn(r)
        return r, mesh, a

    def restart_native(self, r, mesh, a):
        path, identity = r.store.path, dict(r.me)
        r.store.close()
        fresh = AgentRunner(self.cfg, self.agent, Store(path), mesh=mesh, adapter=self.adapter)
        self._runners.append(fresh)
        fresh.me = identity
        return fresh, fresh.store.get(a.id)

    def test_acquire_then_crash_restarts_with_fresh_readback_and_original_delivery(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        self.assertIsNotNone(native.prepare(r, ready))
        self.assertTrue(r._acquire(ready))
        self.assertEqual(len(mesh.http.readbacks), 0)
        r, ready = self.restart_native(r, mesh, ready)
        r._resume_one(ready)
        running = r.store.get(a.id)
        self.assertEqual(running.state, "running", (running.note, r.store.events(a.id)))
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertEqual(len(mesh.http.readbacks), 1)
        self.assertEqual(running.wait[native.HANDOFF]["original"]["manifest"]["checkout_generation"], 1)
        self.assertEqual(mesh.http.readbacks[0]["current_checkout_generation"], 2)

    def test_admission_memory_hold_after_acquire_has_no_readback_and_recovers_after_restart(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        # mock: external OS memory readings; the admission state machine remains real.
        r.memgate.t.hold_free_pct, r.memgate.t.release_free_pct = 15, 20
        r.memgate.settle_seconds = 0
        r.memgate._read = lambda: (10.0, None)
        r._resume_one(r.store.get(a.id))
        held = r.store.get(a.id)
        self.assertEqual(mesh.generation, 2)
        self.assertEqual(held.state, "ready")
        self.assertFalse(held.checkout)
        self.assertEqual(len(mesh.http.readbacks), 0)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertNotIn("content_base64", held.wake_text)
        r, held = self.restart_native(r, mesh, held)
        r._resume_one(held)
        self.assertEqual(r.store.get(a.id).state, "running")
        self.assertEqual(mesh.generation, 3)
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertEqual(len(mesh.http.readbacks), 1)

    def test_lost_readback_response_recovery_uses_fresh_request_after_restart(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        mesh.http.drop_readback = True
        r._resume_one(r.store.get(a.id))
        self.assertEqual(len(mesh.http.readbacks), 1)
        first = mesh.http.readbacks[0]["request_id"]
        self.assertEqual(len(calls(self.calls)), 1)
        r, held = self.restart_native(r, mesh, a)
        mesh.http.drop_readback = False
        r._resume_one(held)
        self.assertEqual(r.store.get(a.id).state, "running")
        self.assertEqual(len(mesh.http.readbacks), 2)
        self.assertNotEqual(first, mesh.http.readbacks[1]["request_id"])
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertEqual(len([e for e in r.store.events(a.id) if e[1] == "shared_result_ready"]), 1)

    def test_native_permit_refuses_checkout_change_after_durable_prompt_before_spawn(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        changed = []
        def mutate_at_final_check():
            saved = r.store.get(a.id)
            if saved.state == "starting" and not changed:
                changed.append(True)
                co = dict(saved.checkout, generation=saved.checkout["generation"] + 1)
                r.store.update(saved, checkout=co)
        mesh.http.on_task = mutate_at_final_check
        r._resume_one(r.store.get(a.id))
        self.assertTrue(changed)
        self.assertEqual(len(mesh.http.readbacks), 1)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.store.get(a.id).state, "ready")

    def test_native_handoff_cannot_resume_in_a_replaced_native_session(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        self.assertIsNotNone(native.prepare(r, ready))
        r.store.update(ready, session_id="replacement-session")
        before = list(mesh.http.calls)
        self.assertIsNone(native.prepare(r, ready))
        # Discovery can recheck C, but cannot obtain bytes or transfer its binding.
        self.assertEqual(len(mesh.http.readbacks), 0)
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertGreaterEqual(len(mesh.http.calls), len(before))

    def test_native_final_permit_is_one_use_and_not_a_deserialized_value(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        ticket = native.prepare(r, ready)
        self.assertTrue(r._acquire(ready))
        prompt, ticket = native.prompt(r, ready, ticket, resume=True, complete=False,
                                      session=ready.session_id, workspaces=ready.workspaces)
        permit = native.seal(r, ready, ticket, prompt)
        intent = dict(session_id=ready.session_id, turn=ready.turns + 1, prompt=prompt,
                      sha256=hashlib.sha256(prompt.encode()).hexdigest())
        self.assertTrue(r.life.to_starting(ready, expect="ready",
            wait={**ready.wait, "interactive_prompt_intent": intent}))
        copied = dataclasses.replace(permit)
        self.assertFalse(native.consume(r, ready, copied, intent, prompt))
        # A failed attempt also burns the in-memory permit; it cannot be retried.
        self.assertFalse(native.consume(r, ready, permit, intent, prompt))
        self.assertEqual(len(mesh.http.readbacks), 1)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_missing_native_session_never_falls_back_to_first_prompt_with_readback(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        self.adapter.sessions_known = False
        r._resume_one(r.store.get(a.id))
        held = r.store.get(a.id)
        self.assertEqual(held.state, "ready")
        self.assertFalse(held.checkout)
        self.assertEqual(len(mesh.http.readbacks), 0)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_missing_server_assignment_provenance_never_substitutes_current_generation(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        mesh.http.authorization()["policy"].pop("receiver_assignment_generation")
        r._resume_one(r.store.get(a.id))
        self.assertEqual(mesh.generation, 1)
        self.assertEqual(len(mesh.http.readbacks), 0)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_ordinary_typed_turn_parks_the_actual_checkout_incarnation(self):
        r, mesh, a = self.ordinary_wait()
        self.assertEqual(a.state, "waiting", (a.note, a.wake_text, r.store.events(a.id)))
        self.assertEqual(a.wait["kind"], "shared_result")
        self.assertEqual(a.wait["receiver_session_id"], a.id)
        self.assertEqual(a.wait["checkout_generation"], 1)
        self.assertEqual(a.wait["shared_result_fence"]["session"], a.session_id)
        self.assertFalse(a.checkout)
        self.assertNotIn(a.task_id, mesh.checkouts)
        self.assertNotIn("card_dependency", a.wait)

    def test_ordinary_native_resume_reauthorizes_and_uses_the_same_session(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        self.assertEqual(ready.state, "ready")
        self.assertEqual(len(mesh.http.deliveries), 1)
        original_session = ready.session_id
        r.store.update(ready, wake_text="UNAUTHORIZED-CACHED-PROMPT")
        r._resume_one(ready)
        running = r.store.get(a.id)
        self.assertEqual(running.state, "running", (running.note, r.store.events(a.id)))
        self.assertEqual(running.session_id, original_session)
        self.assertEqual(running.checkout["generation"], 2)
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertEqual(len(mesh.http.readbacks), 1)
        self.finish_turn(r)
        sent = calls(self.calls)
        self.assertEqual(len(sent), 2)
        self.assertIn("Shared owner result", sent[-1]["prompt"])
        self.assertNotIn("UNAUTHORIZED-CACHED-PROMPT", sent[-1]["prompt"])

    def test_native_readback_default_off_never_acquires_or_uses_old_delivery(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        self.cfg.shared_result_native_readback = False
        before = list(mesh.http.calls)
        r._resume_one(r.store.get(a.id))
        self.assertEqual(mesh.generation, 1)
        self.assertEqual(mesh.http.calls, before)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_ready_keeps_original_commit_metadata_without_bytes(self):
        r, http, a = self.flow()
        ready = self.observe(r, http, a)
        original = ready.wait["shared_result_original"]
        self.assertEqual(set(original), {"delivery_event_id", "manifest", "workspace_id"})
        self.assertEqual(original["delivery_event_id"], http.fixture["delivery"]["delivery_event_id"])
        self.assertEqual(original["manifest"], ready.wait["shared_result_manifest"])
        self.assertNotIn("content_base64", json.dumps(original))

    def test_revoke_after_ready_before_native_resume_delivers_only_a_tombstone(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        path, identity = r.store.path, dict(r.me)
        r.store.close()
        r = AgentRunner(self.cfg, self.agent, Store(path), mesh=mesh, adapter=self.adapter)
        self._runners.append(r)
        r.me = identity
        ready = r.store.get(a.id)
        self.assertIn("content_base64", ready.wake_text)
        mesh.http.revoked = True
        r._resume_one(ready)
        self.finish_turn(r)
        sent = calls(self.calls)
        self.assertEqual(len(sent), 2)
        self.assertIn("revoked", sent[-1]["prompt"])
        self.assertNotIn("content_base64", sent[-1]["prompt"])
        self.assertEqual(len(mesh.http.deliveries), 1)

    def test_native_readback_failure_releases_new_checkout_without_launch(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        mesh.http.drop_readback = True
        r._resume_one(ready)
        self.assertEqual(mesh.generation, 2)
        self.assertFalse(r.store.get(a.id).checkout)
        self.assertNotIn("lost readback response", r.store.get(a.id).note)
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertEqual(len(calls(self.calls)), 1)

    def test_native_permit_is_not_recoverable_from_a_persisted_copy(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        ready = r.store.get(a.id)
        permit = native.prepare(r, ready)
        self.assertIsNotNone(permit)
        self.assertTrue(r._acquire(ready))
        self.assertTrue(native.allowed(r, ready, permit, resume=True, complete=False))
        copied = dataclasses.replace(permit)
        self.assertFalse(native.allowed(r, ready, copied, resume=True, complete=False))
        del r._shared_result_prepared
        self.assertFalse(native.allowed(r, ready, permit, resume=True, complete=False))
        self.assertIsNotNone(native.prepare(r, ready))
        self.assertNotIn("content_base64", r.store.get(a.id).wake_text)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_native_resume_refuses_a_saved_unsent_prompt_without_http(self):
        r, http, a = self.flow()
        self.cfg.shared_result_native_readback = True
        ready = self.observe(r, http, a)
        r.store.update(ready, wait={**ready.wait, "interactive_prompt_intent": {
            "prompt": ready.wake_text, "session_id": ready.session_id}})
        before = list(http.calls)
        self.assertIsNone(native.prepare(r, ready))
        self.assertEqual(http.calls, before)
        self.assertEqual(r.store.get(a.id).wake_text, "")

    def test_native_proven_unsent_intent_requires_fresh_readback_before_spawn(self):
        from mesh_runner import interactive
        for phase in ("reserved", "send-intent"):
            with self.subTest(phase=phase):
                r, mesh, a = self.ordinary_wait()
                r._wake_one(a)
                ready = r.store.get(a.id)
                poison = "old prompt must never authorize native resume"
                intent = dict(kind="interactive", token="synthetic-unsent-token",
                    sha256=hashlib.sha256(poison.encode()).hexdigest(), prompt=poison,
                    session_id=ready.session_id, harness=ready.harness,
                    turn=ready.turns + 1)
                r.store.update(ready, wait={**ready.wait, "interactive_prompt_intent": intent})
                interactive.write_delivery(interactive.agent_dir(r.cfg.state_dir, r.agent.name),
                    a.id, dict(version=1, token=intent["token"], sha256=intent["sha256"], phase=phase))
                before = len(calls(self.calls))
                r._resume_one(ready)
                saved = r.store.get(a.id)
                if phase == "reserved":
                    self.assertEqual(saved.state, "running")
                    self.assertEqual(len(mesh.http.readbacks), 1)
                    self.assertNotIn(poison, saved.wait["interactive_prompt_intent"]["prompt"])
                    self.finish_turn(r)
                    self.assertEqual(len(calls(self.calls)), before + 1)
                else:
                    self.assertEqual(saved.state, "ready")
                    self.assertEqual(len(mesh.http.readbacks), 0)
                    self.assertEqual(len(calls(self.calls)), before)
                self.assertEqual(len(mesh.http.deliveries), 1)
                r.store.close()

    def test_native_resume_disabled_does_not_use_a_cached_release(self):
        r, http, a = self.flow()
        ready = self.observe(r, http, a)
        self.cfg.shared_result_waits = False
        before = list(http.calls)
        self.assertIsNone(native.prepare(r, ready))
        self.assertEqual(http.calls, before)
        self.assertNotIn("shared_result_delivery", r.store.get(a.id).wait)

    def test_native_capability_disabled_does_not_deliver_or_acquire(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        mesh.http.capable = False
        r._resume_one(r.store.get(a.id))
        self.assertEqual(mesh.generation, 1)
        self.assertEqual(len(mesh.http.deliveries), 1)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_prompt_discovery_requires_independent_opt_ins_and_strict_capabilities(self):
        r, http, _ = self.flow()
        before = list(http.calls)
        self.assertEqual(native.prompt_capabilities(r), dict(shared_result=False, shared_readback=False))
        self.assertEqual(http.calls, before)
        self.cfg.shared_result_wait_prompts = True
        self.cfg.shared_result_native_readback = True
        self.cfg.shared_result_native_readback_prompts = True
        self.assertEqual(native.prompt_capabilities(r), dict(shared_result=True, shared_readback=True))
        http.capable = False
        self.assertEqual(native.prompt_capabilities(r), dict(shared_result=False, shared_readback=False))
        http.capable = True
        self.cfg.shared_result_native_readback_prompts = False
        self.assertEqual(native.prompt_capabilities(r), dict(shared_result=True, shared_readback=False))

    def test_native_receiver_change_during_authorization_does_not_launch(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        def reassign(_):
            mesh.tasks[a.task_id]["assignee_id"] = wire()["receipt"]["shared_result_binding"]["publisher_id"]
        mesh.http.on_readback = reassign
        r._resume_one(r.store.get(a.id))
        self.assertEqual(mesh.generation, 2)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertNotIn("shared_result_delivery", r.store.get(a.id).wait)

    def test_native_session_change_during_authorization_does_not_launch(self):
        r, mesh, a = self.ordinary_wait()
        r._wake_one(a)
        def replace_session(_):
            r.store.update(r.store.get(a.id), session_id="other-native-session")
        mesh.http.on_readback = replace_session
        r._resume_one(r.store.get(a.id))
        self.assertEqual(mesh.generation, 2)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.store.get(a.id).session_id, "other-native-session")

    def test_ordinary_wake_dispatches_only_the_shared_observer(self):
        r, http, a = self.flow()
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertEqual(len(http.claims), 1)
        self.assertEqual(len(http.deliveries), 1)

    def test_native_spawn_cannot_use_persisted_ready_bytes_without_fresh_authorization(self):
        r, http, a = self.flow()
        a = self.observe(r, http, a)
        before = list(http.calls)
        self.assertFalse(r._spawn(a, a.wake_text, resume=True, expect=("ready",)))
        self.assertEqual(http.calls, before)
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertFalse(r.procs)

    def test_disabled_ordinary_observer_never_falls_through_to_comments(self):
        r, http, a = self.flow()
        self.cfg.shared_result_waits = False
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertFalse(http.calls)

    def test_runtime_projection_exposes_binding_without_local_delivery_material(self):
        r, http, a = self.flow()
        wait = copy.deepcopy(a.wait)
        wait.update(shared_result_intent={"secret": "local intent"},
                    shared_result_seal={"secret": "local seal"},
                    shared_result_delivery={"secret": "export bytes"})
        r.store.update(a, wait=wait)
        shown = runtime_state(a, "receiver")
        self.assertEqual(shown["ref"], "shared_result:" + a.wait["disclosure_id"])
        constraint, = wait_constraints(a)
        self.assertEqual(constraint["wake"]["target"], dict(
            disclosure_id=a.wait["disclosure_id"],
            shared_result_binding=a.wait["shared_result_binding"]))
        self.assertNotIn("secret", json.dumps(shown))
        self.assertIn("shared_result", Effects.ORDER_DEAF_WAITS)

    def test_shared_wait_never_uses_legacy_unproved_resolve_on_ready(self):
        r, http, a = self.flow()
        a = self.observe(r, http, a)
        r._resolve_left_wait(a.id, a.wait["mesh_wait_id"], None)
        self.assertFalse(r.store.mark(a.agent, a.task_id, r.WAIT_RESOLVE))
        self.assertEqual(len(http.claims), 1)

    def test_content_free_terminal_states_wake_without_a_claim_or_bytes(self):
        for state in ("cancelled", "superseded", "conflict", "error"):
            with self.subTest(state=state):
                r, http, a = self.flow()
                http.revoked = True
                http.fixture["tombstone"]["state"] = state
                a = self.observe(r, http, a)
                self.assertEqual(a.state, "ready")
                self.assertIn(state, a.wake_text)
                self.assertNotIn("shared_result_delivery", a.wait)
                self.assertFalse(http.claims or http.deliveries)

    def test_intent_and_seal_are_durable_before_their_external_operations(self):
        r, http, a = self.flow()
        def claim_sent(intent):
            self.assertEqual(r.store.get(a.id).wait["shared_result_intent"], intent)
        def delivery_sent(request):
            saved = r.store.get(a.id).wait
            self.assertEqual(saved["shared_result_manifest"], http.receipt["shared_result_manifest"])
            self.assertEqual(saved["shared_result_intent"]["intent_id"], request["intent_id"])
        http.on_claim, http.on_delivery = claim_sent, delivery_sent
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "ready")
        self.assertIn("approved", a.wake_text)
        self.assertEqual(len(http.claims), 1)
        self.assertEqual(len(http.deliveries), 1)
        before = len(http.calls)
        self.observe(r, http, a)
        self.assertEqual(len(http.calls), before)
        self.assertEqual(sum(kind == "shared_result_ready" for _, kind, _ in r.store.events(a.id)), 1)

    def test_lost_seal_response_recovers_the_same_intent_after_sqlite_reopen(self):
        r, http, a = self.flow()
        http.drop_seal = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        saved = self.restart(r, a)
        intent = saved.wait["shared_result_intent"]
        self.assertEqual(saved.state, "waiting")
        http.drop_seal = False
        a = self.observe(r, http, saved)
        self.assertEqual(a.state, "ready")
        self.assertEqual(a.wait["shared_result_intent"], intent)
        self.assertEqual(len(http.claims), 1)

    def test_recovery_reauthorizes_instead_of_using_a_cached_seal(self):
        r, http, a = self.flow()
        http.drop_delivery = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        a = self.restart(r, a)
        self.assertIn("shared_result_manifest", a.wait)
        self.assertNotIn("shared_result_delivery", a.wait)
        http.drop_delivery = False
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(len(http.claims), 1)
        self.assertEqual(len(http.deliveries), 2)

    def test_revoke_after_lost_release_returns_only_a_nonapproval(self):
        r, http, a = self.flow()
        http.drop_delivery = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        http.revoked = True
        a = self.observe(r, http, self.restart(r, a))
        self.assertEqual(a.state, "ready")
        self.assertIn("revoked", a.wake_text)
        self.assertNotIn("content_base64", a.wake_text)
        self.assertNotIn("Synthetic owner decision", a.wake_text)
        self.assertEqual(len(http.deliveries), 1)
        self.assertNotIn("shared_result_delivery", a.wait)

    def test_pending_and_disabled_capability_have_no_claim_or_wake(self):
        r, http, a = self.flow()
        http.capable = False
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertEqual(len(http.calls), 1)
        http.capable = True
        http.receipt["shared_result_snapshot"]["state"] = "pending"
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertFalse(http.claims)
        self.assertNotIn("shared_result_intent", a.wait)

    def test_each_local_and_remote_receiver_fence_fails_closed(self):
        r, http, a = self.flow()
        original = copy.deepcopy(http.task)
        for key, value in (("checkout_generation", 8), ("checkout_generation", None),
                           ("checkout_generation", True), ("checkout_session_id", "other"),
                           ("checkout_session_id", None), ("checked_out_by", "other")):
            http.task = dict(original, **{key: value})
            a = self.observe(r, http, r.store.get(a.id))
            self.assertEqual(a.state, "waiting")
            self.assertFalse(http.claims)
            wait = copy.deepcopy(a.wait)
            wait.pop("shared_result_blocked", None)
            r.store.update(a, wait=wait)
        http.task = original
        # A concurrent durable writer changes the native turn while HTTP is in flight.
        http.on_delivery = lambda _: r.store.update(r.store.get(a.id), turns=2)
        a = self.observe(r, http, r.store.get(a.id))
        self.assertEqual(a.state, "waiting")
        self.assertFalse(r.store.mark(a.agent, a.task_id, "shared_result_delivery:" + http.receipt["id"]))

    def test_generation_changes_after_release_prevent_ready(self):
        r, http, a = self.flow()
        http.on_delivery = lambda _: http.task.update(checkout_generation=8)
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        self.assertNotIn("shared_result_delivery", a.wait)

    def test_corrupt_delivery_blocks_once_without_prompting_its_bytes(self):
        r, http, a = self.flow()
        http.fixture["delivery"]["artifacts"][0]["content_base64"] = "bad"
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        self.assertFalse(a.wake_text)
        count = len(http.calls)
        self.observe(r, http, a)
        self.assertEqual(len(http.calls), count)
        self.assertEqual(sum(kind == "shared_result_blocked" for _, kind, _ in r.store.events(a.id)), 1)

    def test_a_persisted_seal_cannot_be_replaced_during_recovery(self):
        r, http, a = self.flow()
        http.drop_delivery = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        http.drop_delivery = False
        http.receipt["shared_result_manifest"]["authority_generation"] += 1
        a = self.observe(r, http, self.restart(r, a))
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        self.assertEqual(len(http.deliveries), 1)

    def test_unknown_receipt_or_capability_fields_are_not_negotiation(self):
        r, http, a = self.flow()
        http.fixture["capabilities_disabled"]["future"] = True
        a = self.observe(r, http, a)
        self.assertIn("shared_result_blocked", a.wait)
        self.assertFalse(http.claims)
        self.assertEqual(len(http.calls), 1)
        http.fixture["capabilities_disabled"].pop("future")
        wait = copy.deepcopy(a.wait)
        wait.pop("shared_result_blocked")
        r.store.update(a, wait=wait)
        http.receipt["resolved_at"] = "legacy seal"
        a = self.observe(r, http, a)
        self.assertIn("shared_result_blocked", a.wait)
        self.assertFalse(http.claims)

    def test_runtime_opt_out_performs_no_shared_result_http(self):
        r, http, a = self.flow()
        r.cfg.shared_result_waits = False
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertFalse(http.calls)

    def test_pending_intent_cannot_be_silently_replaced_by_a_new_snapshot(self):
        r, http, a = self.flow()
        http.drop_seal = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        original = r.store.get(a.id).wait["shared_result_intent"]
        http.drop_seal = False
        http.receipt["shared_result_snapshot"]["revision"] += 1
        a = self.observe(r, http, self.restart(r, a))
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        self.assertEqual(a.wait["shared_result_intent"], original)
        self.assertEqual(len(http.claims), 1)

    def test_invalid_park_fences_are_rejected_before_observation(self):
        r, http, a = self.flow()
        for changes in (dict(agent_id="other"), dict(checkout_generation=True),
                        dict(receiver_session_id="other"), dict(checkout_generation=8)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                shared.park(r, a, dict(http.receipt, **changes))
        r.store.mark(a.agent, a.task_id, "checkout_incarnation", "malformed")
        with self.assertRaises(ValueError):
            shared.park(r, a, http.receipt)

    def test_refused_claim_keeps_one_durable_intent_and_never_approves(self):
        r, http, a = self.flow()
        http.reject_claim = True
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        intent = a.wait["shared_result_intent"]
        self.assertEqual(http.claims, [intent])
        self.assertFalse(http.deliveries)
        self.assertFalse(a.wake_text)
        self.observe(r, http, self.restart(r, a))
        self.assertEqual(http.claims, [intent])

    def test_upstream_error_text_is_not_forwarded_to_runtime_logs(self):
        r, http, a = self.flow()
        http.drop_delivery = True
        with self.assertRaises(MeshError) as raised:
            self.observe(r, http, a)
        self.assertEqual(raised.exception.status, 503)
        self.assertNotIn("lost delivery response", str(raised.exception))
        self.assertIsNone(raised.exception.body)
        self.assertEqual(r.store.get(a.id).state, "waiting")

    def test_corrupt_durable_claim_is_refused_before_a_second_post(self):
        r, http, a = self.flow()
        http.drop_seal = True
        with self.assertRaises(MeshError):
            self.observe(r, http, a)
        a = self.restart(r, a)
        wait = copy.deepcopy(a.wait)
        wait["shared_result_intent"]["expected_revision"] += 1
        r.store.update(a, wait=wait)
        # The next GET has no seal (the external server could have rolled back).
        http.receipt.pop("shared_result_manifest")
        http.drop_seal = False
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "waiting")
        self.assertIn("shared_result_blocked", a.wait)
        self.assertEqual(len(http.claims), 1)
        self.assertFalse(http.deliveries)

    def test_two_sqlite_observers_commit_only_one_ready_and_delivery_mark(self):
        r, http, a = self.flow()
        other = self.runner(MeshClient("https://example.test", "fixture", opener=http))
        other.store.close()
        other.store = Store(r.store.path)
        other.me = copy.deepcopy(r.me)
        def interleaved_delivery(_):
            # Interleave two actual Store connections at the external HTTP boundary.
            http.on_delivery = None
            shared.observe(other, other.store.get(a.id), copy.deepcopy(http.task))
        http.on_delivery = interleaved_delivery
        a = self.observe(r, http, a)
        self.assertEqual(a.state, "ready")
        self.assertEqual(len(http.deliveries), 2)
        self.assertEqual(sum(kind == "shared_result_ready" for _, kind, _ in r.store.events(a.id)), 1)
        self.assertEqual(r.store.mark(a.agent, a.task_id,
            "shared_result_delivery:" + http.receipt["id"])[0], "approved")
        self.assertEqual(sum(kind == "state" and value == "ready"
            for _, kind, value in r.store.events(a.id)), 1)
