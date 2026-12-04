"""One useful start cannot become a second reserve or exec after a restart."""
import json
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from uuid import uuid4

from fakes import FakeMesh, calls, task, wait_card, write_replies
from mesh_runner import single_start
from mesh_runner.store import Store
from test_runner import Bench

AUTH = "https://control.test/tasks/permission?comment=approved"
TASK = "00000000-0000-0000-0000-000000000001"
CONTROL_LINKS = tuple(
    "https://control.test/" + suffix + chr(code)
    for code in (*range(0x20), *range(0x7f, 0xa0), 0x200b, 0x200e, 0x202e, 0x2066, 0xfeff)
    for suffix in ("path", "path?q=", "path#")
)
MALFORMED_LINKS = (
    "https://control test/path", "https://control%ZZ.test/path",
    "https://control%20test/path", "https://control..test/path",
    "https://-control.test/path", "https://control-.test/path",
    "https://" + "a" * 64 + ".test/path",
    "https://control\ntest/path", "https://control\ttest/path",
    "https://control.test/path%ZZ", "https://control.test/path%2",
    "https://control.test:/path", "https://[::1]junk/path",
    "https://[v1.control]/path", "https://[fe80::1%25eth0]/path",
    *CONTROL_LINKS,
)


def arm(store, agent="builder", tid=TASK, **kw):
    return single_start.request(store, agent, tid, str(uuid4()), AUTH, reason="one new useful intent",
                                apply=True, **kw)


class DurableFence(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "runner.sqlite"
        self.s = Store(self.path)
        self.addCleanup(self.s.db.close)

    def test_preview_idempotency_and_explicit_replacement(self):
        rid = str(uuid4())
        args = (self.s, "builder", TASK, rid, AUTH)
        self.assertFalse(single_start.request(*args, reason="decision")["applied"])
        self.assertIsNone(single_start.read(self.s, TASK))
        single_start.request(*args, reason="decision", apply=True)
        ticket = single_start.claim(self.s, "builder", TASK)
        single_start.request(*args, reason="decision", apply=True)
        with self.assertRaises(single_start.Denied):
            single_start.claim(self.s, "builder", TASK)
        with self.assertRaises(single_start.Denied):
            arm(self.s)
        a = self.s.create("builder", TASK, "qwen")
        single_start.bind(self.s, a, ticket)
        with self.assertRaises(single_start.Denied):
            arm(self.s, previous=rid)
        self.s.update(a, state="completed")
        new = arm(self.s, previous=rid)
        self.assertNotEqual(new["record"]["id"], rid)
        self.assertEqual(json.loads(self.s.mark(single_start.OWNER, TASK, single_start.KEY + ":" + rid)[0])[
            "attempt"], a.id)

    def test_unknown_and_open_attempts_prevent_arming_without_modification(self):
        a = self.s.create("builder", TASK, "qwen")
        self.s.update(a, state="unknown", wait={"interactive_prompt_intent": {"token": "old-unknown"}})
        before = self.s.get(a.id)
        with self.assertRaises(single_start.Denied):
            arm(self.s)
        self.assertEqual(self.s.get(a.id), before)
        self.assertIsNone(single_start.read(self.s, TASK))

    def test_parallel_claims_across_connections_have_one_winner(self):
        arm(self.s)
        barrier = Barrier(2)

        def claim():
            s = Store(self.path)
            try:
                barrier.wait(timeout=5)
                try:
                    single_start.claim(s, "builder", TASK)
                    return True
                except single_start.Denied:
                    return False
            finally:
                s.db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(lambda _: claim(), range(2))), [False, True])
        restarted = Store(self.path)
        self.addCleanup(restarted.db.close)
        with self.assertRaises(single_start.Denied):
            single_start.claim(restarted, "builder", TASK)

    def test_exec_claim_is_once_and_bound_to_task_attempt_and_lane(self):
        arm(self.s)
        self.assertIsNone(single_start.claim(self.s, "another", TASK))
        ticket = single_start.claim(self.s, "builder", TASK)
        a = self.s.create("builder", TASK, "qwen")
        with self.assertRaises(single_start.Denied):
            single_start.bind(self.s, a, "wrong")
        single_start.bind(self.s, a, ticket)
        other = replace(a, id=str(uuid4()))
        with self.assertRaises(single_start.Denied):
            single_start.launch(self.s, other)
        single_start.launch(self.s, a)
        with self.assertRaises(single_start.Denied):
            single_start.launch(self.s, a)

    def test_malformed_fence_and_unbound_attempt_fail_closed(self):
        self.s.mark(single_start.OWNER, TASK, single_start.KEY, "")
        self.assertTrue(single_start.hold(self.s, "builder", TASK))
        a = self.s.create("builder", TASK, "qwen")
        with self.assertRaises(single_start.Denied):
            single_start.launch(self.s, a)

    def test_incoherent_records_cannot_release_a_claim(self):
        rec = arm(self.s)["record"]
        for change in ({"launched": True}, {"attempt": str(uuid4())}, {"agent": []},
                       {"version": True}, {"state": "claimed", "claim": "invalid"}):
            with self.subTest(change=change):
                self.s.mark(single_start.OWNER, TASK, single_start.KEY, json.dumps({**rec, **change}))
                self.assertTrue(single_start.hold(self.s, "builder", TASK))
                with self.assertRaises(single_start.Denied):
                    single_start.claim(self.s, "builder", TASK)

    def test_persisted_authorization_is_validated_before_claim_bind_and_launch(self):
        rec = arm(self.s)["record"]
        a = self.s.create("builder", TASK, "qwen")
        for authorization in ("", "http://control.test/tasks/permission", "https://control.test",
                              "https:///tasks/permission", "https://" + "user:password" + "@control.test/permission",
                              "https://[invalid/permission", "https://control.test:bad/path",
                              "https://:443/path", "https://control.test:65536/path", None,
                              *MALFORMED_LINKS):
            with self.subTest(authorization=authorization):
                self.s.mark(single_start.OWNER, TASK, single_start.KEY,
                            json.dumps({**rec, "authorization": authorization}))
                with self.assertRaises(single_start.Denied):
                    single_start.read(self.s, TASK)
                self.assertTrue(single_start.hold(self.s, "builder", TASK))
                with self.assertRaises(single_start.Denied):
                    single_start.claim(self.s, "builder", TASK)
                with self.assertRaises(single_start.Denied):
                    single_start.bind(self.s, a, str(uuid4()))
                with self.assertRaises(single_start.Denied):
                    single_start.launch(self.s, a)
        # A valid persisted link still permits the complete, single-use path.
        self.s.mark(single_start.OWNER, TASK, single_start.KEY, json.dumps(rec))
        self.assertEqual(single_start.hold(self.s, "builder", TASK), "")
        ticket = single_start.claim(self.s, "builder", TASK)
        single_start.bind(self.s, a, ticket)
        single_start.launch(self.s, a)
        self.assertTrue(single_start.read(self.s, TASK)["launched"])

    def test_request_rejects_missing_hostname_and_invalid_ports_without_arming(self):
        for authorization in ("https://control.test:bad/path", "https://:443/path",
                              "https://control.test:65536/path", "https://control.test:0/path",
                              *MALFORMED_LINKS):
            with self.subTest(authorization=authorization):
                task = str(uuid4())
                with self.assertRaises(single_start.Denied):
                    single_start.request(self.s, "builder", task, str(uuid4()), authorization,
                                         reason="decision", apply=True)
                self.assertIsNone(single_start.read(self.s, task))

    def test_valid_hostname_and_port_permit_the_single_use_path(self):
        for authorization in (AUTH, "https://control.test:443/path", "https://[::1]:8443/path",
                              "https://[2001:db8::1]/path", "https://127.0.0.1:8443/path",
                              "https://control.test./path", "https://bücher.test/path",
                              "https://control.test/проверка?q=готово#résumé",
                              "https://control.test/file%20name?key=%2F#approved"):
            with self.subTest(authorization=authorization):
                task = str(uuid4())
                single_start.request(self.s, "builder", task, str(uuid4()), authorization,
                                     reason="decision", apply=True)
                self.assertEqual(single_start.read(self.s, task)["authorization"], authorization)
                ticket = single_start.claim(self.s, "builder", task)
                a = self.s.create("builder", task, "qwen")
                single_start.bind(self.s, a, ticket)
                single_start.launch(self.s, a)
                self.assertTrue(single_start.read(self.s, task)["launched"])

    def test_cli_preview_apply_and_repeat_use_the_existing_database(self):
        root = Path(self.tmp.name)
        key = root / "fixture-key"
        key.write_text("test-only")
        key.chmod(0o600)
        cfg = root / "runner.toml"
        cfg.write_text('[runner]\nmesh_url="https://control.test"\nstate_dir=' + json.dumps(str(root)) +
                       '\n[[agents]]\nname="builder"\nprofile_dir=' + json.dumps(str(root / "profile")) +
                       '\nkey_file=' + json.dumps(str(key)) + '\n')
        base = [sys.executable, "-m", "mesh_runner.cli", "single-start", "--config", str(cfg),
                "--agent", "builder", "--task", TASK]

        def run(*extra, code=0):
            p = subprocess.run([*base, *extra], capture_output=True, text=True, timeout=15)
            self.assertEqual(p.returncode, code, p.stderr + p.stdout)
            return json.loads(p.stdout)

        rid = str(uuid4())
        args = ["--request-id", rid, "--authorization", AUTH, "--reason", "one new intent"]
        self.assertIsNone(run()["record"])
        self.assertFalse(run(*args)["applied"])
        self.assertIsNone(single_start.read(self.s, TASK))
        self.assertTrue(run(*args, "--apply")["applied"])
        single_start.claim(self.s, "builder", TASK)
        self.assertEqual(run(*args, "--apply")["record"]["state"], "claimed")
        self.assertFalse(run("--apply", code=2)["eligible"])
        self.assertFalse(run("--agent", "unconfigured", code=2)["eligible"])


class RunnerFence(Bench):
    def test_normal_admit_denial_is_not_bypassed_or_retried(self):
        t = task(1)
        mesh = FakeMesh([t])
        log = self.root / "phases"
        gate = ("import os,sys,pathlib\n"
                "phase=os.environ['MESH_RUNNER_PHASE']\n"
                f"pathlib.Path({str(log)!r}).open('a').write(phase+'\\n')\n"
                "if phase=='admit':\n print('writer unavailable'); sys.exit(75)\n"
                "print('RES=fixture')\n")
        self.agent.start_gate_command = [sys.executable, "-c", gate]
        r = self.runner(mesh)
        r.me = mesh.me()
        arm(r.store, tid=t["id"])
        self.assertFalse(r._start_one(dict(t)))
        a = r.store.by_state("builder", ("aborted",))[0]
        before = r.store.get(a.id)
        restarted = self.runner(mesh)
        restarted.me = mesh.me()
        self.assertFalse(restarted._start_one(dict(t)))
        self.assertEqual(restarted.store.get(a.id), before)
        self.assertEqual(log.read_text().splitlines(), ["reserve", "admit"])
        self.assertEqual(calls(self.calls), [])

    def test_first_reserve_refusal_ends_permission_before_new_admission(self):
        t = task(1)
        mesh = FakeMesh([t])
        log = self.root / "gate.log"
        self.agent.start_gate_command = [sys.executable, "-c",
            f"from pathlib import Path; Path({str(log)!r}).open('a').write('refusal\\n'); "
            "print('capacity unavailable'); raise SystemExit(75)"]
        r = self.runner(mesh)
        r.me = mesh.me()
        arm(r.store, tid=t["id"])
        self.assertFalse(r._start_one(dict(t)))
        # A real route repair and process restart cannot refund the consumed permission.
        self.agent.start_gate_command = [sys.executable, "-c",
            f"from pathlib import Path; Path({str(log)!r}).open('a').write('unexpected reserve\\n'); "
            "print('RES=next')"]
        restarted = self.runner(mesh)
        restarted.me = mesh.me()
        self.assertFalse(restarted._start_one(dict(t)))
        self.assertEqual(log.read_text().splitlines(), ["refusal"])
        self.assertEqual(calls(self.calls), [])

    def run_wait_and_wake(self, fenced):
        t, blocker = task(1), task(2, assignee_id="another")
        mesh = FakeMesh([t, blocker], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: wait_card(blocker["id"]),
                                    t["id"][:8] + ":resume": wait_card(blocker["id"])})
        r = self.runner(mesh)
        if fenced:
            arm(r.store, tid=t["id"])
        r.tick()
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)
        a = r.store.by_state("builder", ("waiting",))[0]
        r.store.update(a, state="ready", wake_text=f"[runner] Resumed on task #{a.task8}\na useful new event")
        before = r.store.get(a.id)
        restarted = self.runner(mesh)
        restarted.tick()
        self.settle_all(restarted)
        if fenced:
            self.assertEqual(len(calls(self.calls)), 1)
            self.assertEqual(restarted.store.get(a.id).wait, before.wait)
            self.assertEqual(restarted.store.get(a.id).wake_text, before.wake_text)
            self.assertEqual(restarted.store.get(a.id).checkout, before.checkout)
        else:
            self.assertEqual(len(calls(self.calls)), 2, calls(self.calls))

    def test_restart_cannot_resume_consumed_single_start(self):
        self.run_wait_and_wake(True)

    def test_unfenced_neighbor_keeps_ordinary_resume(self):
        self.run_wait_and_wake(False)

    def test_another_lane_can_review_the_same_task(self):
        t, blocker = task(1), task(2, assignee_id="another")
        mesh = FakeMesh([t, blocker], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: wait_card(blocker["id"])})
        r = self.runner(mesh)
        arm(r.store, agent="author", tid=t["id"])
        single_start.claim(r.store, "author", t["id"])
        self.assertFalse(single_start.hold(r.store, "builder", t["id"], resume=True))
        r.tick()
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)


if __name__ == "__main__":
    unittest.main()
