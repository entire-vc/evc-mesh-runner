"""One useful start cannot become a second reserve or exec after a restart."""
import contextlib
import fcntl
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

from fakes import FakeGitLab, FakeMesh, calls, finish, task, wait_card, write_replies
from mesh_runner import config, config_receipt, lifecycle, op_pause, single_start
from mesh_runner.mesh import MeshError
from mesh_runner.store import ACTIVE, Store
from mesh_runner.workspace import InventoryError, RepoSpec, git
from test_agy_adapter import FRESH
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

    def test_operator_archive_replay_inherits_lane_write_policy(self):
        from mesh_runner.workspace import workspace_write_policy

        policy = object()
        boundary = mock.Mock()
        boundary.bind.return_value = policy
        root = self.path.parent
        agent = SimpleNamespace(name="builder", repos=[])
        cfg = SimpleNamespace(state_dir=root, pool_root=root / "pool", config_path=root / "runner.toml",
                              gitlab_url="https://git.example", host_repositories=[],
                              agents=[agent], pool_owners={agent.name: False}, lane_write_boundary=boundary)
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
                                              pool_owners={agent.name: False}, lane=agent.name)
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


class ConfigOpsFence(Bench):
    scoped_lane = "operator"
    agy_args = ("--settings", '{"permissions":{"allow":["read_url(*)"],"deny":["run_command(*)"]}}')
    agy_mcp_allow = ()

    def runner(self, mesh, gitlab=None):
        with mock.patch("test_runner.Store", side_effect=lambda _: Store(self.cfg.state_dir / "runner.sqlite")):
            return super().runner(mesh, gitlab)

    def setup_phase(self, *, start_gate_command=(), expected_harness=None):
        state = self.cfg.state_dir
        config_path = self.root / "runner.toml"
        key_file = self.root / "fixture-key"
        key_file.write_text("fixture")
        key_file.chmod(0o600)
        installed = self.root / "runner.toml.candidate"
        alt = ""
        lane = self.agent.name
        env_command = []
        labels = ["kind:ops"]
        self.ordinary = task(2, labels=["kind:ops", "runner-harness:agy"])
        if expected_harness:
            lane = self.scoped_lane
            env_command = [sys.executable, "-c", "print('MESH_RUNNER_HARNESS=claude')"]
            binary = self.root / "agy-fixture"
            self.agy_calls = self.root / "agy-calls.jsonl"
            binary.write_text(f"#!{sys.executable}\n"
                              "import json, sys\nfrom pathlib import Path\n"
                              f"with Path({str(self.agy_calls)!r}).open('a') as out:\n"
                              "    print(json.dumps(sys.argv[1:]), file=out)\n"
                              f"print({chr(10).join(map(json.dumps, FRESH))!r})\n")
            binary.chmod(0o700)
            (self.agent.profile_dir / ".mcp.json").write_text(json.dumps({
                "mcpServers": {"mesh": {"command": "mesh-mcp"}},
            }))
            settings_arg = self.agy_args.index("--settings") + 1
            self.original_settings = json.loads(self.agy_args[settings_arg])
            self.scoped_settings = json.loads(self.agy_args[settings_arg])
            allowed = self.scoped_settings["permissions"]["allow"]
            self.assertEqual(allowed.count("read_url(*)"), 1)
            index = allowed.index("read_url(*)")
            allowed[index:index + 1] = ["read_url(spark.entire.vc)", "read_url(login.entire.vc)"]
            alt = ("\n[agents.alt.agy]\n"
                   f"binary = {json.dumps(str(binary))}\n"
                   f"args = {json.dumps(self.agy_args)}\n"
                   f"mcp_allow = {json.dumps(self.agy_mcp_allow)}\n"
                   f"admission_commands = {json.dumps([['/usr/bin/true']])}\n")
            labels.append(f"runner-harness:{expected_harness}")
        installed.write_text(f"""[runner]
mesh_url = "http://mesh.invalid"
state_dir = {json.dumps(str(state))}
load_hold_per_cpu = 0

[[agents]]
name = {json.dumps(lane)}
key_file = {json.dumps(str(key_file))}
profile_dir = {json.dumps(str(self.agent.profile_dir))}
start_gate_command = {json.dumps(start_gate_command)}
env_command = {json.dumps(env_command)}
task_route_harnesses = []

[[agents.repos]]
name = "app"
base = {json.dumps(str(self.agent.repos[0].base))}
max_slots = 4

[agents.env]
""" + "".join(f"{key} = {json.dumps(value)}\n" for key, value in self.agent.env.items()) + alt + f"""
[[agents]]
name = "foreign"
key_file = {json.dumps(str(key_file))}
profile_dir = {json.dumps(str(self.agent.profile_dir))}
""")
        self.original_config = installed.read_bytes()
        if expected_harness:
            original = json.dumps(self.agy_args[settings_arg]).encode()
            scoped = json.dumps(json.dumps(self.scoped_settings)).encode()
            self.assertEqual(self.original_config.count(original), 1)
            installed.write_bytes(self.original_config.replace(original, scoped))
        installed.replace(config_path)
        self.cfg = config.load(config_path)
        self.agent = self.cfg.agents[0]
        t = task(1, labels=labels)
        mesh = FakeMesh([t, self.ordinary])
        self.foreign = self.cfg.agents[1]
        r = self.runner(mesh)
        r.me = mesh.me()
        marker = state / "activated-release.json"
        marker.write_bytes(b'{"fixture":"before"}\n')
        self.original_binding = marker.read_bytes()
        marker.write_bytes(b'{"fixture":true}')
        self.operation = self.root / "fixture-operation"
        self.operation.mkdir(mode=0o700)
        (self.operation / "ops-start.lock").touch(mode=0o600)
        token = state / "pause.d" / "_all" / "cfgop-fixture"
        token.parent.mkdir(parents=True)
        token_source = self.operation / ("token-" + token.name)
        token_source.touch(mode=0o600)
        token_source.write_text(json.dumps({"receipt_path": str(self.operation.resolve() / "receipt.json"),
                                           "operator_pid": os.getpid()}))
        token.hardlink_to(token_source)
        identity = token.stat()
        lock_path = self.root / "config-operation.lock"
        lock_path.touch(mode=0o600)
        self.owner_lock = lock_path.open("r+")
        self.addCleanup(self.owner_lock.close)
        fcntl.flock(self.owner_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        owner = {"pid": os.getpid(), "uid": os.getuid(), "op_dir": str(self.operation.resolve()),
                 "mode": "scoped-apply", "lock": str(lock_path.resolve())}
        json.dump(owner, self.owner_lock)
        self.owner_lock.flush()
        loaded = config_receipt.build(r.cfg, time.time())
        self.receipt = {
            "phase": "OPS_START_READY",
            "operation": "fixture",
            "operation_owner": owner,
            "token": {"ns": "_all", "name": token.name, "dev": identity.st_dev, "ino": identity.st_ino,
                      "ownership_journalled": True},
            "ops_start": {
                "schema": 1, "request_id": str(uuid4()), "task_id": t["id"],
                "lane": r.agent.name, "assignee_id": r.agent_id, "authorization": AUTH,
                "release": loaded["release"], "config_digest": loaded["cfg_sha256"],
                "raw_sha256": hashlib.sha256(config_path.read_bytes()).hexdigest(),
                "binding_sha256": hashlib.sha256(marker.read_bytes()).hexdigest(),
                "runner_pid": loaded["pid"], "runner_started_unix": loaded["started_unix"],
                "expires_at": time.time() + 120,
            },
        }
        if expected_harness:
            self.receipt["ops_start"].update(schema=2, expected_harness=expected_harness)
        self.write_phase()
        return mesh, r, t

    def write_phase(self):
        receipt = self.operation / "receipt.json"
        receipt.touch(mode=0o600)
        receipt.write_text(json.dumps(self.receipt))

    def arm_phase(self, r, t, *, code=0, authorization=AUTH, previous=None, apply=True):
        args = ["--config", str(self.cfg.config_path), "--agent", r.agent.name, "--task", t["id"],
                "--request-id", self.receipt["ops_start"]["request_id"], "--authorization", authorization,
                "--reason", "one approved fixture turn", "--ops-receipt", str(self.operation)]
        if apply:
            args.append("--apply")
        if previous:
            args.extend(["--previous", previous])
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(single_start.command(args), code, output.getvalue())

    def test_exact_ops_start_under_config_fence_without_mr(self):
        mesh, r, t = self.setup_phase()
        write_replies(self.replies, {t["id"]: ["task done"]})
        r.tick()
        self.assertEqual(calls(self.calls), [])
        self.arm_phase(r, t, apply=False)
        self.assertIsNone(single_start.read(r.store, t["id"]))
        self.arm_phase(r, t)
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)
        attempt = single_start.read(r.store, t["id"])["attempt"]
        launches = [json.loads(detail) for _, kind, detail in r.store.events(attempt) if kind == "launch"]
        self.assertEqual([(event["task"], event["lane"], event["attempt"], event["turn"]) for event in launches],
                         [(t["id"], r.agent.name, attempt, 1)])
        self.runner(mesh).tick()
        self.assertEqual(len(calls(self.calls)), 1)

    def test_scoped_harness_launch_receipt_without_card_routing(self):
        mesh, r, t = self.setup_phase(expected_harness="agy")
        self.assertEqual(r.agent.harness, "claude")
        self.assertFalse(r.agent.task_route_harnesses)
        self.assertEqual(r._task_route(t["id"]), "")
        self.arm_phase(r, t)
        self.settle_all(r)
        args, = [json.loads(line) for line in self.agy_calls.read_text().splitlines()]
        self.assertEqual(json.loads(args[args.index("--settings") + 1]), self.scoped_settings)
        self.assertEqual(calls(self.calls), [])
        attempt = single_start.read(r.store, t["id"])["attempt"]
        launch, = [json.loads(detail) for _, kind, detail in r.store.events(attempt) if kind == "launch"]
        self.assertEqual((launch["task"], launch["lane"], launch["attempt"], launch["harness"], launch["turn"]),
                         (t["id"], r.agent.name, attempt, "agy", 1))
        self.runner(mesh).tick()
        self.assertEqual(len(self.agy_calls.read_text().splitlines()), 1)

        scoped_ack = self.publish_config_ack()
        with (self.operation / "ops-start.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.receipt["phase"] = "OPS_START_CLOSED"
            self.write_phase()
        cfg_path = Path(self.cfg.config_path)
        binding = self.cfg.state_dir / "activated-release.json"
        rollback_started = time.time()
        cfg_path.write_bytes(self.original_config)
        binding.write_bytes(self.original_binding)
        self.cfg = config.load(cfg_path)
        self.agent = self.cfg.agents[0]
        ack = self.publish_config_ack()
        self.assertEqual((cfg_path.read_bytes(), binding.read_bytes()), (self.original_config, self.original_binding))
        self.assertGreater(ack["unix"], rollback_started)
        self.assertGreater(ack["receipt"]["started_unix"], rollback_started)
        self.assertNotEqual(ack["receipt"]["pid"], scoped_ack["receipt"]["pid"])
        self.assertEqual(ack["receipt"]["cfg_sha256"], config_receipt.digest(self.cfg))
        self.assertNotEqual(ack["receipt"]["cfg_sha256"], scoped_ack["receipt"]["cfg_sha256"])
        original_args = self.agent.alt["agy"]["args"]
        self.assertEqual(json.loads(original_args[original_args.index("--settings") + 1]), self.original_settings)
        token = self.receipt["token"]
        for status in (scoped_ack, ack):
            for lane in status["agents"]:
                self.assertTrue(lane["paused"])
                self.assertEqual(lane["pause_tokens"], [f"{token['ns']}/{token['name']}"])
                for row in lane["attempts"]:
                    self.assertNotIn(row["state"], ACTIVE)
                    self.assertNotIn("pid", row)
                    self.assertNotIn("prompt_delivery", row)
        self.assertTrue(op_pause.release(self.cfg.state_dir, token["ns"], token["name"]))
        ordinary = self.ordinary["id"]
        write_replies(self.replies, {ordinary[:8]: finish()})
        restored = self.runner(mesh)
        self.settle_all(restored)
        normal, = calls(self.calls)
        self.assertIn(self.ordinary["title"], normal["prompt"])
        self.assertEqual(mesh.category(mesh.tasks[ordinary]), "done")
        self.assertEqual(len(self.agy_calls.read_text().splitlines()), 1)

    def publish_config_ack(self):
        script = """
import sys
from pathlib import Path
from mesh_runner.config import load
from mesh_runner.runner import Runner

runner = Runner(load(Path(sys.argv[1])), lock=False)
runner.write_status([agent.status() for agent in runner.agents])
"""
        subprocess.run([sys.executable, "-c", script, str(self.cfg.config_path)], check=True, timeout=15)
        return json.loads((self.cfg.state_dir / "status.json").read_bytes())

    def test_scoped_harness_refuses_foreign_label(self):
        self._scoped_route_drift(["runner-harness:codex"])

    def test_scoped_harness_refuses_missing_label(self):
        self._scoped_route_drift([])

    def test_scoped_harness_refuses_conflicting_labels(self):
        self._scoped_route_drift(["runner-harness:agy", "runner-harness:codex"])

    def test_scoped_harness_refuses_duplicate_label(self):
        self._scoped_route_drift(["runner-harness:agy", "runner-harness:agy"])

    def test_scoped_harness_refuses_conflicting_kind(self):
        self._scoped_route_drift(["runner-harness:agy", {"name": "kind:change"}])

    def test_scoped_harness_refuses_malformed_label(self):
        self._scoped_route_drift(["runner-harness:agy", {"id": "unknown"}])

    def test_scoped_harness_refuses_unreadable_task(self):
        self._scoped_route_drift(None)

    def _scoped_route_drift(self, labels):
        mesh, r, t = self.setup_phase(expected_harness="agy")
        self.arm_phase(r, t)
        spawn = r._spawn

        def late_change(*args, **kwargs):
            if labels is None:
                with mock.patch.object(mesh, "task", side_effect=MeshError(503, "fixture unavailable")):
                    return spawn(*args, **kwargs)
            changed = {**mesh.tasks[t["id"]], "labels": ["kind:ops", *labels]}
            with mock.patch.object(mesh, "task", return_value=changed):
                return spawn(*args, **kwargs)

        with mock.patch.object(r, "_spawn", side_effect=late_change) as launch:
            r.tick()
        launch.assert_called_once()
        self.assert_scoped_no_exec(r, t)

    def test_scoped_harness_refuses_actual_fallback(self):
        _, r, t = self.setup_phase(expected_harness="agy")
        self.arm_phase(r, t)
        spawn = r._spawn

        def fall_back(*args, **kwargs):
            r._routed_harness = "claude"
            return spawn(*args, **kwargs)

        with mock.patch.object(r, "_spawn", side_effect=fall_back) as launch:
            r.tick()
        launch.assert_called_once()
        self.assert_scoped_no_exec(r, t)

    def test_scoped_harness_rejects_receipt_downgrade_and_unknown_alt(self):
        _, r, t = self.setup_phase(expected_harness="agy")
        start = self.receipt["ops_start"]
        for changes in ({"schema": 1}, {"expected_harness": "codex"}, {"expected_harness": ""}):
            with self.subTest(changes=changes):
                self.receipt["ops_start"] = {**start, **changes}
                self.write_phase()
                self.arm_phase(r, t, code=2)
                self.assertIsNone(single_start.read(r.store, t["id"]))
        self.receipt["ops_start"] = start
        self.write_phase()
        self.arm_phase(r, t)
        record = single_start.read(r.store, t["id"])
        self.assertEqual(record["version"], single_start.BOUND_OPS_VERSION)
        r.store.mark(single_start.OWNER, t["id"], single_start.KEY,
                     json.dumps({**record, "version": single_start.OPS_VERSION}))
        with self.assertRaises(single_start.Denied):
            single_start.read(r.store, t["id"])
        del record["ops"]["expected_harness"]
        r.store.mark(single_start.OWNER, t["id"], single_start.KEY, json.dumps(record))
        with self.assertRaises(single_start.Denied):
            single_start.read(r.store, t["id"])

    def test_scoped_harness_refuses_substituted_adapter(self):
        mesh, r, t = self.setup_phase(expected_harness="agy")
        self.arm_phase(r, t)
        with mock.patch.object(r, "task_adapter", return_value=r.adapter) as select:
            r.tick()
        select.assert_called()
        self.assert_scoped_no_exec(r, t)
        self.runner(mesh).tick()
        self.assert_scoped_no_exec(r, t)

    def assert_scoped_no_exec(self, r, t):
        record = single_start.read(r.store, t["id"])
        self.assertTrue(record["launched"])
        self.assertFalse(any(kind == "launch" for _, kind, _ in r.store.events(record["attempt"])))
        self.assertFalse(self.agy_calls.exists())
        self.assertEqual(calls(self.calls), [])

    def test_incomplete_or_wrong_binding_does_not_arm(self):
        mesh, r, t = self.setup_phase()
        self.arm_phase(r, mesh.tasks[task(2)["id"]], code=2)
        self.arm_phase(r, t, code=2, authorization="")
        self.arm_phase(r, t, code=2, authorization=AUTH + "-other")
        for field in ("raw_sha256", "binding_sha256", "config_digest", "release", "lane"):
            with self.subTest(field=field):
                original = self.receipt["ops_start"][field]
                self.receipt["ops_start"][field] = "0" * 64
                self.write_phase()
                self.arm_phase(r, t, code=2)
                self.receipt["ops_start"][field] = original
        self.write_phase()
        self.assertIsNone(single_start.read(r.store, t["id"]))
        r.tick()
        self.assertEqual(calls(self.calls), [])
        self.arm_phase(r, t)

    def test_other_lane_card_and_role_cannot_use_phase(self):
        mesh, r, t = self.setup_phase()
        self.arm_phase(r, t)
        permission = single_start.read(r.store, t["id"])
        self.assertFalse(r._start_one(dict(task(2, labels=["kind:ops"]), _mode="work"),
                                      recovery_permission=permission))
        original = self.agent
        self.agent = self.foreign
        try:
            foreign = self.runner(mesh)
            foreign.tick()
            self.assertEqual(foreign.agent.name, "foreign")
            self.assertEqual(calls(self.calls), [])
        finally:
            self.agent = original
        cases = ({"assignee_id": str(uuid4())}, {"labels": ["kind:change"]},
                 {"status_id": task(1, cat="review")["status_id"]})
        for change in cases:
            with self.subTest(change=change):
                mesh.tasks[t["id"]] = dict(t, **change)
                r.tick()
                self.assertEqual(calls(self.calls), [])
                self.assertEqual(single_start.read(r.store, t["id"])["state"], "armed")
        mesh.tasks[t["id"]] = t
        write_replies(self.replies, {t["id"]: ["task done"]})
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_missing_owner_extra_pause_expiry_and_closed_phase_hold(self):
        mesh, r, t = self.setup_phase()
        self.arm_phase(r, t)
        op_pause.take(r.cfg.state_dir, "builder", "extra-pause")
        r.tick()
        op_pause.release(r.cfg.state_dir, "builder", "extra-pause")
        with mock.patch("mesh_runner.config_ops_start.time.time",
                        return_value=self.receipt["ops_start"]["expires_at"]):
            r.tick()
        with (self.operation / "ops-start.lock").open("rb") as phase_lock:
            fcntl.flock(phase_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            r.tick()
            self.receipt["phase"] = "OPS_START_CLOSED"
            self.write_phase()
        r.tick()
        self.receipt["phase"] = "OPS_START_READY"
        self.write_phase()
        self.owner_lock.close()
        r.tick()
        self.assertEqual(calls(self.calls), [])
        self.assertEqual(single_start.read(r.store, t["id"])["state"], "armed")

    def test_admit_refusal_spends_phase_without_an_exec(self):
        gate = [
            sys.executable, "-c", "import os,sys; sys.exit(75 if os.environ['MESH_RUNNER_PHASE']=='admit' else 0)"
        ]
        mesh, r, t = self.setup_phase(start_gate_command=gate)
        self.arm_phase(r, t)
        r.tick()
        spent = single_start.read(r.store, t["id"])
        self.assertEqual(spent["state"], "claimed")
        self.assertFalse(spent["launched"])
        self.assertTrue(spent["attempt"])
        self.assertFalse(any(kind == "launch" for _, kind, _ in r.store.events(spent["attempt"])))
        self.receipt["ops_start"]["request_id"] = str(uuid4())
        self.write_phase()
        self.arm_phase(r, t, previous=spent["id"], code=2)
        self.runner(mesh).tick()
        self.assertEqual(calls(self.calls), [])

    def test_assignment_lost_at_admit_spends_phase_without_an_exec(self):
        mesh, r, t = self.setup_phase()
        self.arm_phase(r, t)
        gate = r._gate

        def reassign(phase, *args):
            decision = gate(phase, *args)
            if phase == "admit":
                mesh.tasks[t["id"]]["assignee_id"] = str(uuid4())
            return decision

        with mock.patch.object(r, "_gate", side_effect=reassign):
            r.tick()
        spent = single_start.read(r.store, t["id"])
        self.assertEqual(spent["state"], "claimed")
        self.assertFalse(any(kind == "launch" for _, kind, _ in r.store.events(spent["attempt"])))
        self.assertEqual(calls(self.calls), [])

    def test_stale_pid_and_replaced_token_stay_held(self):
        mesh, r, t = self.setup_phase()
        loaded = self.receipt["ops_start"]
        loaded["runner_pid"] += 1
        self.write_phase()
        self.arm_phase(r, t)
        r.tick()
        self.assertEqual(single_start.read(r.store, t["id"])["state"], "armed")
        self.assertEqual(calls(self.calls), [])

        # A plain pause token with the same basename has no journaled ownership.
        op_pause.release(r.cfg.state_dir, "_all", "cfgop-fixture")
        op_pause.take(r.cfg.state_dir, "_all", "cfgop-fixture")
        self.arm_phase(r, t, code=2)
        r.tick()
        self.assertEqual(calls(self.calls), [])

    def test_entire_admission_holds_phase_without_releasing_config_writer(self):
        mesh, r, t = self.setup_phase()
        self.arm_phase(r, t)
        gate = r._gate
        phases = []

        def verify_locks(phase, *args):
            if phase in ("reserve", "admit"):
                phases.append(phase)
                for path in (self.operation / "ops-start.lock", self.root / "config-operation.lock"):
                    with path.open("rb") as contestant, self.assertRaises(BlockingIOError):
                        fcntl.flock(contestant, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return gate(phase, *args)

        write_replies(self.replies, {t["id"]: ["task done"]})
        with mock.patch.object(r, "_gate", side_effect=verify_locks):
            self.settle_all(r)
        self.assertEqual(phases, ["reserve", "admit"])
        self.assertEqual(len(calls(self.calls)), 1)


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
