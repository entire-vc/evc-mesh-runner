"""One useful start cannot become a second reserve or exec after a restart."""
import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

from fakes import FakeGitLab, FakeMesh, calls, task, wait_card, write_replies
from mesh_runner import op_pause, single_start
from mesh_runner.store import Store
from mesh_runner.workspace import InventoryError, RepoSpec, git
from test_runner import Bench
from test_workspace import make_repo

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

    def test_scoped_codex_requires_live_admit_and_rechecks_before_exec(self):
        from mesh_runner import codex_single_start
        from mesh_runner.selection import parse_time

        scope = {"role": "tester", "profile": "codex/example/subscription",
                 "repository": "g/app", "token": "maintenance"}
        # Substitute the policy data for this fixture's task and lane.
        with mock.patch.object(codex_single_start, "AUTHORIZED_SCOPE",
                               codex_single_start.scope_digest(TASK, "builder", scope)):
            original = arm(self.s)["record"]
            rec = arm(self.s, previous=original["id"], codex=scope)["record"]
            ticket = single_start.claim(self.s, "builder", TASK, codex_id=rec["id"])
            a = self.s.create("builder", TASK, "codex")
            single_start.bind(self.s, a, ticket)
            co = dict(request_id=str(uuid4()), generation=8, session_id=a.id, token="fixture")
            self.s.update(a, checkout=co, workspaces=["/tmp/leased"])
            live = dict(id=TASK, assignee_id="owner", assignee_type="agent", status_category="in_progress",
                        checked_out_by="owner", checkout_generation=8,
                        checkout_request_id=co["request_id"], checkout_session_id=a.id,
                        checkout_expires="2100-01-01T00:00:00Z")

            def observation(**change):
                return dict(owner="owner", task=live, profile=scope["profile"],
                            repository="g/app", workspace="/tmp/leased",
                            at=parse_time("2099-12-31T23:59:00Z")) | change

            with self.assertRaises(single_start.Denied):
                codex_single_start.confirm(self.s, a, **observation())
            codex_single_start.admit(self.s, a, **observation())
            single_start.launch(self.s, a)
            codex_single_start.confirm(self.s, a, **observation())
            for change in (dict(task=dict(live, assignee_id="different")),
                           dict(profile="codex/alternate/subscription"),
                           dict(repository="another/app"),
                           dict(task=dict(live, checkout_generation=9)),
                           dict(task=dict(live, checkout_request_id=str(uuid4()))),
                           dict(task=dict(live, checkout_session_id=str(uuid4()))),
                           dict(task=dict(live, checkout_expires="2099-12-31T23:58:00Z"))):
                with self.subTest(change=change), self.assertRaises(single_start.Denied):
                    codex_single_start.confirm(self.s, a, **observation(**change))
            with self.assertRaises(single_start.Denied):
                single_start.claim(self.s, "builder", TASK, codex_id=rec["id"])
            with self.assertRaises(single_start.Denied):
                single_start.launch(self.s, a, resume=True)

    def test_operator_archive_replay_inherits_lane_write_policy(self):
        from mesh_runner.workspace import workspace_write_policy

        policy = object()
        boundary = mock.Mock()
        boundary.bind.return_value = policy
        root = self.path.parent
        agent = SimpleNamespace(name="builder", repos=[])
        cfg = SimpleNamespace(state_dir=root, pool_root=root / "pool", config_path=root / "runner.toml",
                              gitlab_url="https://git.example", host_repositories=[],
                              agents=[agent], lane_write_boundary=boundary)
        generation = str(uuid4())

        def replay(*args, **kwargs):
            self.assertIs(workspace_write_policy(), policy)
            self.assertTrue(kwargs["replay"])
            return {"replay": True}

        argv = ["--config", str(cfg.config_path), "--agent", agent.name, "--task", TASK,
                "--repository", "g/app", "--checkpoint-plan", "--checkpoint-generation", generation]
        with mock.patch("mesh_runner.config.load", return_value=cfg), mock.patch(
                "mesh_runner.checkpoint_archive.plan", side_effect=replay), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(single_start.command(argv), 0)
        boundary.bind.assert_called_once_with(mock.ANY, cfg.config_path, cfg.state_dir, cfg.pool_root,
                                              pool_owners=mock.ANY, lane=agent.name)
        self.assertIsNone(workspace_write_policy())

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
                              "https:///tasks/permission", "https://" + "fixture-user:fixture-pass" + "@control.test/permission",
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


class CodexFence(Bench):
    def setup_start(self):
        from mesh_runner import codex_single_start
        from mesh_runner.adapters.codex import CodexAdapter

        target = task(1, assignee_type="agent", status_category="todo")
        tid = target["id"]
        mesh = FakeMesh([target], max_concurrent=1)
        self.cfg.gitlab_url = "https://git.example"
        self.agent.harness = "codex"
        self.agent.codex_profile = "builder"
        self.agent.env_command = [sys.executable, "-c",
                                  "print('CODEX_HOME=' + __import__('os').path.expanduser("
                                  "'~/.codex-accounts/fixture'))"]
        project = ("gitlab", "git.example", "g/app")
        self.adapter = CodexAdapter(sys.executable, profile="builder")
        # mock: external boundary — the fixture uses a local clone in place of GitLab.
        clone = mock.patch("mesh_runner.checkpoint_admission.clone_identity", return_value=project)
        clone.start()
        self.addCleanup(clone.stop)
        r = self.runner(mesh, FakeGitLab())
        r.me = mesh.me()
        original = arm(r.store, tid=tid)["record"]
        scope = dict(role="tester", profile="codex/fixture/subscription", repository="g/app", token="maintenance")
        # Substitute the policy data for this fixture's task and lane.
        for field, value in (("AUTHORIZED_SCOPE", codex_single_start.scope_digest(tid, "builder", scope)),
                             ("PROTECTED_TASK", codex_single_start._digest(tid))):
            patcher = mock.patch.object(codex_single_start, field, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.assertTrue(single_start.hold(r.store, "builder", tid))
        self.assertFalse(r._start_one(dict(target)))
        self.assertEqual(single_start.read(r.store, tid), original)
        op_pause.take(self.cfg.state_dir, "builder", "maintenance")
        rec = arm(r.store, tid=tid, previous=original["id"], codex=scope)["record"]
        checkout = mesh.checkout

        def live_checkout(*args):
            co = checkout(*args)
            target.update(checked_out_by=r.agent_id, checkout_request_id=co.request_id,
                          checkout_session_id=co.session_id, checkout_generation=co.generation,
                          checkout_expires="2100-01-01T00:00:00Z")
            return co

        mesh.checkout = live_checkout
        return r, target, rec

    def test_scoped_codex_tick_reaches_native_adapter_with_fresh_checkout(self):
        from mesh_runner.adapters.base import LaunchProbeDenied

        r, target, rec = self.setup_start()
        # mock: external boundary — observe native process launch without starting Codex.
        with mock.patch.object(self.adapter, "spawn", side_effect=LaunchProbeDenied("fixture")) as spawn:
            r.tick()
        spawn.assert_called_once()
        launch = spawn.call_args.args[0]
        attempt, = r.store.on_task(target["id"])
        self.assertEqual(launch.env["MESH_RUNNER_CHECKOUT_SESSION"], attempt.id)
        self.assertEqual(len(attempt.workspaces), 1)
        self.assertEqual(single_start.read(r.store, target["id"])["id"], rec["id"])
        self.assertTrue(single_start.read(r.store, target["id"])["launched"])

    def test_scoped_codex_checkout_change_after_admit_blocks_native_adapter(self):
        r, target, _ = self.setup_start()
        observe = r.mesh.task

        def move_checkout(task_id):
            live = observe(task_id)
            if task_id == target["id"] and single_start.read(r.store, task_id)["launched"]:
                return dict(live, checkout_generation=live["checkout_generation"] + 1)
            return live

        # mock: external boundary — Mesh reports a newer generation before native launch.
        with (mock.patch.object(r.mesh, "task", side_effect=move_checkout),
              mock.patch.object(self.adapter, "spawn") as spawn):  # mock: external boundary — native process.
            r.tick()
        spawn.assert_not_called()
        attempt, = r.store.on_task(target["id"])
        self.assertEqual((attempt.state, attempt.turns), ("aborted", 0))
        record = single_start.read(r.store, target["id"])
        self.assertEqual(record["admitted"]["generation"], target["checkout_generation"])
        self.assertTrue(record["launched"])
        self.assertIn(("launch_probe_denied", "Codex checkout is stale or differs"),
                      [event[1:] for event in r.store.events(attempt.id)])

    def test_scoped_codex_reserve_refusal_spends_permission_without_checkout(self):
        r, target, _ = self.setup_start()
        phases = self.root / "codex-phases"
        gate = (
            "import json,os,pathlib,sqlite3,sys\n"
            "phase=os.environ['MESH_RUNNER_PHASE']\n"
            "tid=os.environ['MESH_RUNNER_TASK']\n"
            f"with sqlite3.connect({str(self.root / 'state' / 'r.sqlite')!r}) as db:\n"
            " record=db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?', "
            f"({single_start.OWNER!r}, tid, {single_start.KEY!r})).fetchone()\n"
            " assert json.loads(record[0])['state']=='claimed'\n"
            f"pathlib.Path({str(phases)!r}).open('a').write(phase+' '+tid+'\\n')\n"
            "print('capacity refused')\n"
            "sys.exit(75)\n"
        )
        self.agent.start_gate_command = [sys.executable, "-c", gate]
        # mock: external boundary — catch any checkout request after the gate refuses.
        with mock.patch.object(r.mesh, "checkout") as checkout:
            r.tick()
            r.tick()
        self.assertEqual(phases.read_text().splitlines(), ["reserve " + target["id"]])
        checkout.assert_not_called()
        self.assertEqual(r.store.on_task(target["id"]), [])
        self.assertFalse(single_start.read(r.store, target["id"])["launched"])


class RecoveryFence(Bench):
    def recovery(self, *, admit_denied=False, pause_at_admit=False):
        self.target = task(1)
        self.mesh = FakeMesh([self.target, *(task(n) for n in range(2, 6))], max_concurrent=1)
        self.gl = FakeGitLab()
        clone_identity = mock.patch("mesh_runner.checkpoint_admission.clone_identity",
                                    return_value=("gitlab", "git.example", "g/app"))
        self.clone_identity = clone_identity.start()
        self.addCleanup(clone_identity.stop)
        self.tid = self.target["id"]
        self.mesh.links = {self.tid: [{"link_type": "pr", "status": "open",
                                     "url": "https://git.example/g/app/-/merge_requests/7"}]}
        self.phases = self.root / "phases"
        r = self.runner(self.mesh, self.gl)
        self.recovery_pause = op_pause.take(self.cfg.state_dir, "builder", "recovery-fixture")
        extra_pause = self.recovery_pause.with_name("maintenance")
        gate = (
            "import json,os,pathlib,sqlite3,sys\n"
            "phase=os.environ['MESH_RUNNER_PHASE']\n"
            "tid=os.environ['MESH_RUNNER_TASK']\n"
            "if phase=='reserve':\n"
            f" with sqlite3.connect({str(self.root / 'state' / 'r.sqlite')!r}) as db:\n"
            "  record=db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?', "
            f"({single_start.OWNER!r}, tid, {single_start.KEY!r})).fetchone()\n"
            "  assert json.loads(record[0])['state']=='claimed'\n"
            "if phase in ('reserve','admit'):\n"
            f" pathlib.Path({str(self.phases)!r}).open('a').write(phase+' '+tid+'\\n')\n"
            f"if {admit_denied!r} and phase=='admit':\n print('writer unavailable'); sys.exit(75)\n"
            f"if {pause_at_admit!r} and phase=='admit':\n pathlib.Path({str(extra_pause)!r}).touch()\n"
            "print('RES=fixture')\n"
        )
        self.agent.start_gate_command = [sys.executable, "-c", gate]
        self.recovery_pause.write_text('{"reason":"unproven prompt delivery"}')
        archived = r.store.create("builder", self.tid, "claude")
        r.store.update(archived, state="completed", session_id="archived-session",
                       wait={"delivery_resolution_attempt": archived.id})
        self.archive = "operator_resolved_intent:" + archived.id
        r.store.mark("builder", self.tid, self.archive, '{"intent":{"status":"unknown"}}')
        self.archived = r.store.get(archived.id)
        self.archived_mark = r.store.mark("builder", self.tid, self.archive)
        self.archived_events = r.store.events(archived.id)
        arm(r.store, tid=self.tid, role="author", pause_token="recovery-fixture", repository="g/app")
        return r

    def assert_preserved(self, r):
        self.assertEqual(op_pause.tokens(self.cfg.state_dir, "builder"), ["builder/recovery-fixture"])
        self.assertEqual(self.recovery_pause.read_text(), '{"reason":"unproven prompt delivery"}')
        self.assertEqual(r.store.get(self.archived.id), self.archived)
        self.assertEqual(r.store.mark("builder", self.tid, self.archive), self.archived_mark)
        self.assertEqual(r.store.events(self.archived.id), self.archived_events)
        for n in range(2, 6):
            self.assertEqual(r.store.on_task(task(n)["id"]), [])

    def assert_one_attempt(self, r):
        attempts = [a for a in r.store.on_task(self.tid) if a.id != self.archived.id]
        self.assertEqual([(a.agent, a.mode) for a in attempts], [("builder", "work")])
        self.assertEqual(self.phases.read_text().splitlines(), [
            f"reserve {self.tid}", f"admit {self.tid}"])
        self.assert_preserved(r)
        self.assertEqual(single_start.read(r.store, self.tid)["attempt"], attempts[0].id)
        return attempts[0]

    def test_new_author_start_through_tick_and_restart(self):
        r = self.recovery()
        write_replies(self.replies, {self.tid[:8]: wait_card(task(2)["id"])})
        with mock.patch.object(self.mesh, "checkout", wraps=self.mesh.checkout) as checkout:
            r.tick()
            self.assert_one_attempt(r)
            self.settle_all(r)
            restarted = self.runner(self.mesh, self.gl)
            restarted.tick()
            attempt = self.assert_one_attempt(restarted)
            checkout.assert_called_once()
            self.assertEqual(checkout.call_args.args[:2], (self.tid, attempt.id))
            self.assertEqual([(c["task"], c["resume"]) for c in calls(self.calls)], [(self.tid[:8], False)])

    def test_scoped_start_seals_dirty_original_generation(self):
        from mesh_runner import checkpoint_archive
        from mesh_runner.checkpoint import manifest_digest

        r = self.recovery()
        self.clone_identity.side_effect = lambda spec, *_: (
            ("gitlab", "git.example", "g/app") if spec.name == "app" else None)
        directory = self.root / "old-project"
        directory.mkdir()
        old = RepoSpec("old", make_repo(directory))
        r.pool.repos[old.name] = old
        r.cfg.host_repositories = [old]
        previous = r.store.create(r.agent.name, self.tid, "claude")
        source = r.pool.lease(previous.id, old.name)
        git(source, "switch", "-c", "saved-local")
        (source / "README").write_text("staged change")
        git(source, "add", "README")
        (source / "README").write_text("working change")
        r.store.update(previous, state="completed", turns=1, workspaces=[str(source)])
        r.pool.suspend(previous.id, {"task": self.tid}, writer_stopped=True)
        r.store.mark(r.agent.name, self.tid, r.OWNERSHIP_LOSS, json.dumps({
            "attempt": previous.id, "task": self.tid, "lane": r.agent.name,
            "checkpointed": True, "workspaces": [str(source)],
        }))
        before, = r.pool._checkpoint_rows(previous.id)
        path = Path(before["checkpoint"])
        original_digest = manifest_digest(path)
        plan = checkpoint_archive.plan(r.store, r.pool.root, r.agent.name, self.tid, previous.id,
                                       (self.agent.repos[0], old), "https://git.example", "g/app", replay=True)
        self.assertEqual(plan["repositories"], ["g/app"])
        self.assertEqual(r.pool._checkpoint_rows(previous.id), [before])
        self.assertTrue(plan["snapshots"][0][4]["local"])
        ref = f"refs/runner-checkpoint-bases/{path.name}"
        base = git(old.base, "rev-parse", ref)
        git(old.base, "update-ref", "-d", ref)
        with self.assertRaisesRegex(InventoryError, "archive checkpoint base ref differs"):
            checkpoint_archive.plan(r.store, r.pool.root, r.agent.name, self.tid, previous.id,
                                    (self.agent.repos[0], old), "https://git.example", "g/app")
        git(old.base, "update-ref", ref, base)
        fence = single_start.read(r.store, self.tid)
        single_start.request(r.store, r.agent.name, self.tid, str(uuid4()), AUTH,
                             reason="seal complete generation", previous=fence["id"], apply=True,
                             role="author", pause_token="recovery-fixture", repository="g/app",
                             checkpoint_generation=previous.id, checkpoint_digest=plan["sha256"])
        write_replies(self.replies, {self.tid[:8]: wait_card(task(2)["id"])})
        r.tick()
        attempt = r.store.get(single_start.read(r.store, self.tid)["attempt"])
        self.assertEqual([Path(p).parent.name for p in attempt.workspaces], ["app"])
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.pool._checkpoint_rows(previous.id), [{**before, "phase": "detached"}])
        self.assertEqual(manifest_digest(path), original_digest)
        receipt, _ = r.store.mark(r.agent.name, self.tid, f"ownership_handover:{previous.id}")
        self.assertEqual(json.loads(receipt)["archive_sha256"], plan["sha256"])
        consumed, _ = r.store.mark(r.agent.name, self.tid, r.OWNERSHIP_LOSS)
        self.assertEqual(consumed, "")
        after = checkpoint_archive.plan(r.store, r.pool.root, r.agent.name, self.tid, previous.id,
                                        (self.agent.repos[0], old), "https://git.example", "g/app", replay=True)
        self.assertEqual(after, plan)

    def test_admit_denial_spends_permission_across_ticks_and_restart(self):
        r = self.recovery(admit_denied=True)
        with mock.patch.object(self.mesh, "checkout", wraps=self.mesh.checkout) as checkout:
            r.tick()
            r.tick()
            restarted = self.runner(self.mesh, self.gl)
            restarted.tick()
            self.assertEqual(self.assert_one_attempt(restarted).state, "aborted")
            checkout.assert_called_once()
            self.assertEqual(calls(self.calls), [])

    def assert_no_recovery(self, r):
        with mock.patch.object(self.mesh, "checkout", wraps=self.mesh.checkout) as checkout:
            r.tick()
            checkout.assert_not_called()
        self.assertFalse(self.phases.exists())
        self.assertEqual(single_start.read(r.store, self.tid)["state"], "armed")
        self.assertEqual(calls(self.calls), [])

    def test_review_and_different_assignee_stay_held(self):
        r = self.recovery()
        with mock.patch.dict(self.target, status_id="s-rev"):
            self.assert_no_recovery(r)
        with mock.patch.dict(self.target, assignee_id="another"):
            self.assert_no_recovery(r)
        self.assert_preserved(r)

    def test_wrong_token_and_extra_pause_stay_held(self):
        r = self.recovery()
        wrong = self.recovery_pause.with_name("another-recovery")
        self.recovery_pause.rename(wrong)
        self.assert_no_recovery(r)
        wrong.rename(self.recovery_pause)
        extra = op_pause.take(self.cfg.state_dir, op_pause.ALL, "maintenance")
        self.assert_no_recovery(r)
        self.assertTrue(extra.exists())
        extra.unlink()
        self.agent.paused = True
        self.assert_no_recovery(r)
        self.assert_preserved(r)

    def test_open_attempt_on_card_stays_held(self):
        r = self.recovery()
        other = r.store.create("another", self.tid, "claude", mode="review")
        self.assert_no_recovery(r)
        self.assertEqual(r.store.get(other.id), other)
        self.assert_preserved(r)

    def test_pause_arriving_at_admit_prevents_launch_and_spends_permission(self):
        r = self.recovery(pause_at_admit=True)
        r.tick()
        extra = self.recovery_pause.with_name("maintenance")
        self.assertTrue(extra.exists())
        self.assertEqual(calls(self.calls), [])
        extra.unlink()
        r.tick()
        self.assert_one_attempt(r)
        self.assertEqual(calls(self.calls), [])

    def test_missing_link_and_wrong_clone_stay_held(self):
        r = self.recovery()
        with mock.patch.dict(self.mesh.links, {self.tid: []}):
            self.assert_no_recovery(r)
        self.clone_identity.return_value = ("gitlab", "git.example", "g/other")
        self.assert_no_recovery(r)
        self.assert_preserved(r)

    def test_identity_refusal_stays_held(self):
        r = self.recovery()
        self.agent.inline_env["FIXTURE_IDENTITY"] = "wrong"

        def verify(_pin, env):
            if env.get("FIXTURE_IDENTITY") == "wrong":
                raise ValueError("identity mismatch")

        with mock.patch("mesh_runner.runtime_identity.check", side_effect=verify):
            self.assert_no_recovery(r)
        self.assert_preserved(r)


if __name__ == "__main__":
    unittest.main()
