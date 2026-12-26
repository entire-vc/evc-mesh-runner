"""Exercise the real start gate and checkout path with an isolated Mesh boundary."""

import json
import sys
import uuid

from fakes import calls, task
from mesh_runner.mesh import MeshClient, MeshError
from test_checkout_replay import ReplayMesh
from test_runner import Bench

TASK = "d5715f45-5996-4108-8c7a-0683c638f881"
ACTOR = "0fcc6674-de25-44f9-bb06-7617e4640dce"
OWNER = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
LANE = "common-reviewer-claude"
MARKER = "PRECHANGE_HANDOFF_SHA256=" + "a" * 64
CHECK = "prechange-handoff-check"


class Mesh(ReplayMesh):
    handoff = MeshClient.handoff

    def __init__(self):
        super().__init__([task(1, id=TASK, assignee_id=ACTOR, assignee_type="agent")])
        self.handoffs = []
        self.rows = []
        self.lost = False
        self.drift = {}
        self.reads = 0
        self.outcome_drift = {}
        self.assignee = OWNER
        self.actor = ACTOR

    def me(self):
        return dict(super().me(), id=self.actor, name=LANE)

    def my_tasks(self, cat):
        return [dict(t) for t in self.tasks.values()
                if t.get("assignee_id") == ACTOR and self.category(t) in cat.split(",")]

    def checkout(self, tid, session_id, request_id, ttl_minutes=120):
        co = super().checkout(tid, session_id, request_id, ttl_minutes)
        self.tasks[tid].update(checked_out_by=ACTOR, checkout_generation=co.generation,
                               checkout_session_id=session_id, checkout_request_id=request_id,
                               checkout_expires="2099-01-01T00:00:00Z")
        self.tasks[tid].update(self.drift)
        return co

    def release(self, co):
        super().release(co)
        self.tasks[co.task_id].update(checked_out_by=None)

    def turn_outcomes(self, tid, limit=5):
        self.reads += 1
        return self.rows[:limit]

    def request(self, method, path, body=None, query=None, **options):
        if path != f"/tasks/{TASK}/handoff":
            return super().request(method, path, body, query)
        self.handoffs.append((method, body, options))
        self.rows.insert(0, dict(id=str(uuid.uuid4()), task_id=TASK, agent_id=ACTOR,
                                 kind="handoff", note=body["why"], session_id=body["session_id"],
                                 turn_id=body["turn_id"]))
        self.rows[0].update(self.outcome_drift)
        self.tasks[TASK].update(assignee_id=self.assignee, checked_out_by=None)
        self.checkouts.pop(TASK)
        self.leases[TASK]["live"] = False
        if self.lost:
            raise MeshError(0, "answer lost")
        return {"outcome": self.rows[0]}


class PrechangeHandoff(Bench):
    def setUp(self):
        super().setUp()
        self.mesh = Mesh()
        self.agent.name = LANE
        self.log = self.root / "phases"
        self.responses = self.root / "responses"
        self.responses.write_text(json.dumps({"reserve": MARKER, CHECK: MARKER}))
        self.agent.start_gate_command = [sys.executable, "-c", f"""
import json, os, pathlib, sys
env = os.environ
phase = env["MESH_RUNNER_PHASE"]
fields = ["PRECHANGE_HANDOFF_V1", "GATE_PRECHANGE_HANDOFF_SHA256", "CHECKOUT_GENERATION",
          "CHECKOUT_REQUEST", "CHECKOUT_SESSION"]
with pathlib.Path({str(self.log)!r}).open("a") as out:
    print(json.dumps([phase] + [env.get("MESH_RUNNER_" + k) for k in fields]), file=out)
reply = json.loads(pathlib.Path({str(self.responses)!r}).read_text()).get(phase, "")
if isinstance(reply, int):
    sys.exit(reply)
print(reply)
"""]
        self.r = self.runner(self.mesh)
        self.r.refresh_me()

    def phases(self):
        return [json.loads(row) for row in self.log.read_text().splitlines()]

    def start(self):
        self.r._start_one(dict(self.mesh.tasks[TASK], _mode="work"))
        self.assertEqual(calls(self.calls), [])
        self.assertFalse(self.mesh.checkouts)
        self.assertFalse(self.r.procs)

    def test_only_checked_handoff(self):
        self.r.tick()
        self.assertFalse(self.mesh.checkouts)
        self.assertFalse(self.r.procs)
        self.assertEqual(calls(self.calls), [])
        reserve, check = self.phases()
        self.assertEqual(reserve, ["reserve", "1", None, None, None, None])
        self.assertEqual(check[:4], [CHECK, "1", "a" * 64, "1"])
        self.assertTrue(check[4])
        method, body, options = self.mesh.handoffs[0]
        self.assertEqual(method, "POST")
        self.assertEqual(body["to"], OWNER)
        self.assertEqual(body["session_id"], check[5])
        self.assertTrue(body["turn_id"])
        self.assertNotIn("Verify:", body["why"])
        self.assertEqual(options["headers"]["X-Mesh-Checkout-Token"], self.mesh.leases[TASK]["token"])
        self.assertIs(options["retry"], False)
        self.assertEqual(len(self.mesh.handoffs), 1)
        self.assertFalse(self.r.store.on_task(TASK)[0].workspaces)

    def test_lost_answer_is_read_back_once(self):
        self.mesh.lost = True
        self.start()
        self.assertGreater(self.mesh.reads, 0)
        self.assertEqual(self.r.store.on_task(TASK)[0].state, "completed")
        self.mesh.tasks[TASK].update(assignee_id=ACTOR)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.start()
        self.assertEqual(len(self.mesh.handoffs), 1)

    def test_rejected_check_releases_checkout(self):
        self.responses.write_text(json.dumps({"reserve": MARKER, CHECK: MARKER[:-1] + "b"}))
        self.start()
        self.assertEqual([row[0] for row in self.phases()], ["reserve", CHECK])
        self.assertFalse(self.mesh.handoffs)

    def test_wrong_actor_never_gets_capability(self):
        self.r.me["id"] = str(uuid.uuid4())
        self.mesh.tasks[TASK]["assignee_id"] = self.r.agent_id
        self.start()
        self.assertIsNone(self.phases()[0][1])
        self.assertFalse(self.mesh.handoffs)

    def test_gate_scope_and_resume(self):
        for tid, mode, phase in [(TASK, "review", "reserve"), (TASK, "work", "admit"),
                                 (TASK, "work", "end"), (str(uuid.uuid4()), "work", "reserve")]:
            env = self.r._hook_env(tid, mode, phase)
            self.assertNotIn("MESH_RUNNER_PRECHANGE_HANDOFF_V1", env)
        a = self.r.store.create(LANE, TASK, "claude")
        reason, gate = self.r._gate("reserve", TASK, "work", a)
        self.assertTrue(reason)
        self.assertFalse(gate)

    def test_malformed_reserve_never_grants_admission(self):
        for reply in ("", 76, MARKER[:-1], MARKER.upper(), MARKER + "\n" + MARKER,
                      MARKER + "\nACCOUNT_CAPACITY_READY=1", MARKER + " "):
            with self.subTest(reply=reply):
                self.responses.write_text(json.dumps({"reserve": reply}))
                reason, _ = self.r._gate("reserve", TASK, "work")
                self.assertTrue(reason)
        self.assertFalse(self.mesh.handoffs)

    def test_incomplete_check_never_inherits_reserve(self):
        a = self.r.store.create(LANE, TASK, "claude")
        self.assertTrue(self.r._acquire(a))
        for reply in ("", 76, 75, 1, MARKER[:-1], MARKER.upper(), MARKER + "\n" + MARKER,
                      MARKER + "\nRES_ID=1", MARKER + " "):
            with self.subTest(reply=reply):
                self.responses.write_text(json.dumps({"reserve": MARKER, CHECK: reply}))
                reason, _ = self.r._gate(CHECK, TASK, "work", a, {"PRECHANGE_HANDOFF_SHA256": "a" * 64})
                self.assertTrue(reason)
        self.r._release_checkout(a)

    def test_live_actor_revoked(self):
        self.mesh.actor = str(uuid.uuid4())
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_vcs_added_after_checkout(self):
        self.mesh.links = {TASK: [{"id": "link"}]}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_expired_checkout(self):
        self.mesh.drift = {"checkout_expires": "2020-01-01T00:00:00Z"}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_foreign_checkout(self):
        self.mesh.drift = {"checked_out_by": OWNER}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_different_lease_generation(self):
        self.mesh.drift = {"checkout_generation": 2}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_human_hold(self):
        self.mesh.drift = {"human_gate": True}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_missing_checkout_request(self):
        self.mesh.drift = {"checkout_request_id": None}
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_pause_during_check(self):
        gate = self.r._gate

        def pause(phase, *args, **kwargs):
            result = gate(phase, *args, **kwargs)
            if phase == CHECK:
                self.agent.paused = True
            return result

        self.r._gate = pause
        self.start()
        self.assertFalse(self.mesh.handoffs)

    def test_lost_answer_with_different_assignment(self):
        self.mesh.lost = True
        self.mesh.assignee = str(uuid.uuid4())
        self.start()
        self.assertEqual(self.r.store.on_task(TASK)[0].state, "aborted")
        self.assertEqual(len(self.mesh.handoffs), 1)

    def test_lost_answer_with_different_turn(self):
        self.mesh.lost = True
        self.mesh.outcome_drift = {"turn_id": "other"}
        self.start()
        self.assertEqual(self.r.store.on_task(TASK)[0].state, "aborted")
        self.mesh.tasks[TASK].update(assignee_id=ACTOR)
        self.start()
        self.assertEqual(len(self.mesh.handoffs), 1)

    def test_normal_reserve_after_new_pair(self):
        self.start()
        self.mesh.tasks[TASK].update(assignee_id=ACTOR)
        ordinary = ("RES_ID=reservation\nRES_PRECHANGE_PROFILE=profile\n"
                    "RES_PRECHANGE_HARNESS=claude\nRES_PRECHANGE_DIGEST=" + "d" * 64)
        self.responses.write_text(json.dumps({"reserve": ordinary}))
        reason, _ = self.r._gate("reserve", TASK, "work")
        self.assertTrue(reason)
        self.mesh.rows.insert(0, dict(id=str(uuid.uuid4()), task_id=TASK, agent_id=OWNER, kind="handoff",
                                      session_id=str(uuid.uuid4()), turn_id=str(uuid.uuid4())))
        reason, gate = self.r._gate("reserve", TASK, "work")
        self.assertFalse(reason)
        self.assertEqual(gate["RES_ID"], "reservation")
        self.assertNotIn("PRECHANGE_HANDOFF_SHA256", gate)
        self.assertEqual(len(self.mesh.handoffs), 1)

    def test_restart_after_checkout(self):
        # A stopped process cannot run its finally block.
        a = self.r.store.create(LANE, TASK, "claude")
        self.r.store.add_mark(LANE, TASK, "prechange_handoff_v1", a.id)
        self.assertTrue(self.r._acquire(a))
        self.r = self.runner(self.mesh)
        self.r.tick()
        self.assertFalse(self.mesh.checkouts)
        self.assertFalse(self.mesh.handoffs)
        self.assertFalse(self.r.procs)
        self.assertEqual(self.r.store.get(a.id).state, "aborted")

    def test_lost_checkout_answer_releases_own_lease(self):
        self.mesh.lose = 1
        self.start()
        self.assertEqual(len(self.mesh.posts), 2)
        self.assertEqual(self.mesh.posts[0], self.mesh.posts[1])
        self.assertFalse(self.mesh.leases[TASK]["live"])
        self.assertFalse(self.mesh.handoffs)

    def test_restart_after_committed_post(self):
        a = self.r.store.create(LANE, TASK, "claude")
        self.r.store.add_mark(LANE, TASK, "prechange_handoff_v1", a.id)
        self.assertTrue(self.r._acquire(a))
        self.mesh.rows.append(dict(id=str(uuid.uuid4()), task_id=TASK, agent_id=ACTOR, kind="handoff",
                                   note="PRE-CHANGE: intermediate typed handback. Return to the original reviewer for the final review.",
                                   session_id=a.id, turn_id=a.id))
        self.mesh.tasks[TASK].update(assignee_id=OWNER, checked_out_by=None)
        self.mesh.checkouts.clear()
        self.mesh.leases[TASK]["live"] = False
        self.r = self.runner(self.mesh)
        self.r.tick()
        self.assertEqual(self.r.store.get(a.id).state, "completed")
        self.assertFalse(self.mesh.handoffs)
        self.assertFalse(self.r.procs)
