"""Reload through the runner's ordinary ticks and status receipt."""
import hashlib
import json
import select
import signal
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from mesh_runner import (config, config_receipt, config_reload, config_reload_admission,
                         guarded_config_reload, lane_snapshot, launch_guard)
from mesh_runner.runner import Runner
from mesh_runner.selection import StatusCategories
from mesh_runner.store import Store

from acp_config_fixture import write_acp_config
from fakes import FakeProfileAdapter, mesh_turn, slow
from test_repository_access import access
from test_runner import Bench, FakeMesh, task, write_replies
from test_workspace import make_repo


class ConfigReload(Bench):
    def setUp(self):
        super().setUp()
        self.path = self.root / "runner.toml"
        self.path.write_text(self.toml())

    def toml(self, *, changed=False, runner=""):
        env_command = f'env_command = [{json.dumps(sys.executable)}, "-c", "print(\\"RELOAD_TEST=loaded\\")"]' if changed else ""
        return f"""
[runner]
mesh_url = "http://mesh"
state_dir = {json.dumps(str(self.cfg.state_dir))}
poll_seconds = 1
load_hold_per_cpu = 0
{runner}

[[agents]]
name = "builder"
launch_mode = "headless"
profile_dir = {json.dumps(str(self.agent.profile_dir))}
key_file = {json.dumps(str(self.root / "mesh-key"))}
[agents.env]
FAKE_REPLIES = {json.dumps(str(self.replies))}
FAKE_CALLS = {json.dumps(str(self.calls))}
FAKE_OUTCOMES = {json.dumps(str(self.root / "outcomes.jsonl"))}
[[agents.repos]]
name = "app"
base = {json.dumps(str(self.agent.repos[0].base))}

[[agents]]
name = "other"
launch_mode = "headless"
profile_dir = {json.dumps(str(self.agent.profile_dir))}
key_file = {json.dumps(str(self.root / "mesh-key"))}
paused = {str(changed).lower()}
args = {json.dumps(["--disallowedTools", "Edit"] if changed else [])}
{env_command}
[[agents.repos]]
name = "app"
base = {json.dumps(str(self.agent.repos[0].base))}
max_slots = {7 if changed else 4}
""" + (f"""
[[agents.repos]]
name = "extra"
base = {json.dumps(str(self.root / "extra"))}
""" if changed else "")

    def start_runner(self):
        key = self.root / "mesh-key"
        key.write_text("fixture-key")
        key.chmod(0o600)
        runner = Runner(config.load(self.path), lock=False)
        previous_handler = runner.config_reload.install_signal_handler()
        self.addCleanup(signal.signal, signal.SIGHUP, previous_handler)
        self._runners = runner.agents.copy()
        return runner

    def status(self):
        return json.loads((self.cfg.state_dir / "status.json").read_text())

    def tick_ok(self, runner):
        self.assertEqual([row for row in runner.tick() if "error" in row], [])

    def until(self, read, timeout=9):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = read()
            if value:
                return value
            time.sleep(0.05)
        self.fail("runner did not converge")

    def idle_runner(self):
        runner = self.start_runner()
        for lane in runner.agents:
            lane.mesh = FakeMesh([])
            lane.effects.enabled = False
        return runner

    def harness_configs(self):
        source = self.toml().replace("http://mesh", "https://mesh.test")
        source = source.replace("args = []", f'''args = []
[agents.env]
FAKE_REPLIES = {json.dumps(str(self.replies))}
FAKE_CALLS = {json.dumps(str(self.calls))}
FAKE_OUTCOMES = {json.dumps(str(self.root / "outcomes.jsonl"))}''')
        codex = source.replace("args = []", 'harness = "codex"\nargs = ["--model", "native"]')
        fixture = self.root / "acp"
        fixture.mkdir()
        acp = write_acp_config(fixture).read_text().split('binary = ', 1)[1]
        acp = source.replace("args = []", 'harness = "acp"\nbinary = ' + acp)
        return codex, acp

    def reload_config(self, runner, source, applying=()):
        self.path.write_text(source)
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        status = self.status()
        self.assertEqual(status["pending_restart_fields"], [])
        details = status["config_reload"]
        self.assertEqual(details["applying_lanes"], list(applying))
        digest = hashlib.sha256(source.encode()).hexdigest()
        self.assertEqual(details["loaded_source_sha256"], digest)
        self.assertEqual(details["observed_source_sha256"], digest)
        self.assertEqual(status["receipt"]["cfg_sha256"], config_receipt.digest(config.load(self.path)))

    def test_switch_and_rollback_with_temporary_inventory(self):
        codex, acp = self.harness_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        builder, lane = runner.agents
        untouched = builder.agent, builder.adapter
        initial = config_receipt.digest(runner.cfg)
        acp += f"""
[[repositories]]
name = "temporary"
host = "git.example"
project_path = "g/app"
base = {json.dumps(str(self.agent.repos[0].base))}
"""
        mesh = lane.mesh
        mesh.me = lambda: {**FakeMesh.me(mesh), "repository_access": access(1, "g/app")}
        self.reload_config(runner, acp)
        self.assertEqual(lane.adapter.name, "acp")
        self.assertEqual(lane.adapter.config.model, "fixture")
        self.assertEqual(lane._routed_harness, "acp")
        self.assertIn("temporary", lane.pool.repos)
        self.assertNotIn(builder.agent.name, runner._wake_gen)
        self.assertNotEqual(self.status()["receipt"]["cfg_sha256"], initial)
        self.path.write_text(codex + "\n# Not the admitted preimage\n")
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(self.status()["pending_restart_fields"], ["host_repositories"])
        self.assertEqual(lane.adapter.name, "acp")
        self.reload_config(runner, codex)
        self.assertEqual(lane.adapter.name, "codex")
        self.assertEqual(lane.adapter.extra_args, ["--model", "native"])
        self.assertEqual(lane._routed_harness, "codex")
        self.assertNotIn("temporary", lane.pool.repos)
        self.assertEqual(self.status()["receipt"]["cfg_sha256"], initial)
        self.assertIs(builder.agent, untouched[0])
        self.assertIs(builder.adapter, untouched[1])

    def test_active_turn_keeps_its_adapter_until_settled(self):
        codex, acp = self.harness_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        lane = runner.agents[1]
        card = task(1)
        gate = self.root / "gate"
        write_replies(self.replies, {card["id"][:8]: slow(f"GATE:{gate}:", mesh_turn("finish", to="done"))})
        # The Mesh service and Codex executable are external boundaries.
        lane.mesh = FakeMesh([card])
        lane.cats = StatusCategories(lane.mesh)
        lane.adapter = FakeProfileAdapter(self.adapter.script, "native", native="codex")
        old = lane.agent, lane.adapter
        try:
            self.tick_ok(runner)
            self.until(gate.with_suffix(".started").exists)
            attempt, = lane.store.by_state("other", ("running",))
            changed = acp.replace('harness = "acp"', 'harness = "acp"\nidentity = ["Test", "a@example.test"]')
            self.path.write_text(changed)
            signal.raise_signal(signal.SIGHUP)
            self.tick_ok(runner)
            status = self.status()
            self.assertEqual(status["pending_restart_fields"], ["agents.other.identity"])
            details = status["config_reload"]
            self.assertEqual(details["loaded_source_sha256"], hashlib.sha256(codex.encode()).hexdigest())
            self.assertEqual(details["observed_source_sha256"], hashlib.sha256(changed.encode()).hexdigest())
            self.assertIs(lane.adapter, old[1])
            second = task(2)
            lane.mesh.tasks[second["id"]] = second
            self.reload_config(runner, acp, applying=["other"])
            self.assertIs(lane.agent, old[0])
            self.assertIs(lane.adapter, old[1])
            running, = lane.store.by_state("other", ("running",))
            self.assertEqual((running.id, running.pid), (attempt.id, attempt.pid))
            self.assertIsNone(lane.procs[attempt.id].poll())
            del lane.mesh.tasks[second["id"]]
        finally:
            gate.with_suffix(".released").touch()
        self.until(lambda: lane.procs[attempt.id].poll() is not None)
        self.tick_ok(runner)
        self.tick_ok(runner)
        self.assertEqual(lane.store.get(attempt.id).state, "completed")
        self.assertEqual(lane.adapter.name, "acp")
        self.assertEqual(self.status()["config_reload"]["applying_lanes"], [])
        self.reload_config(runner, acp.replace('model = "fixture"', 'model = "updated"'))
        self.assertEqual(lane.adapter.config.model, "updated")

    def test_guarded_delta_only_allows_the_supported_pair(self):
        codex, acp = (text.encode() for text in self.harness_configs())
        protected = config_reload_admission.protected_changes
        self.assertEqual(protected(codex, acp), set())
        self.assertEqual(protected(acp, codex, rollback=True), set())
        for field in (b'key_env = "OTHER"', b'identity = ["Test", "a@example.test"]',
                      b'env_command = ["test"]', b'unknown = true'):
            changed = acp.replace(b'harness = "acp"', b'harness = "acp"\n' + field)
            self.assertIn("agents.other." + field.decode().split()[0], protected(codex, changed))
        self.assertIn("agents.other.binary", protected(codex, codex.replace(
            b'harness = "codex"', b'harness = "codex"\nbinary = "/tmp/codex"')))
        self.assertIn("agents.other.harness", protected(codex, codex.replace(b'"codex"', b'"claude"')))

    def test_guarded_delta_keeps_the_signed_bridge_and_credential_inputs(self):
        codex, acp = (text.replace("[[agents]]", "[runner.lane_write_boundary]\n[[agents]]", 1).encode()
                      for text in self.harness_configs())
        protected = config_reload_admission.protected_changes
        self.assertIn("agents.other.harness", protected(codex, acp))
        self.assertEqual(protected(acp, acp.replace(b'model = "fixture"', b'model = "updated"')), set())
        for field in ("sidecar_image", "workspace_image", "secret_env", "endpoint", "gitlab_publish"):
            changed = acp.replace(f"{field} = ".encode(), f"{field} = true # ".encode(), 1)
            self.assertIn("agents.other.acp." + field, protected(acp, changed))

    def test_staged_file_waits_for_reload_signal_or_next_start(self):
        runner = self.idle_runner()
        before = runner.cfg
        replacement = self.path.with_suffix(".stage")
        replacement.write_text(self.toml(changed=True))
        replacement.replace(self.path)

        self.tick_ok(runner)
        self.assertIs(runner.cfg, before)
        self.assertEqual(self.status()["receipt"]["cfg_sha256"], config_receipt.digest(before))
        self.assertEqual(runner.agents[1].pool.repos["app"].max_slots, 4)
        reload = self.status()["config_reload"]
        self.assertEqual(reload["trigger"], "sighup")
        self.assertEqual(reload["observed_source_sha256"], before.native_config_preimage)
        self.assertEqual(config.load(self.path).agents[1].repos[0].max_slots, 7)

        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(runner.agents[1].pool.repos["app"].max_slots, 7)

    def test_guarded_config_requires_new_activation_for_changed_bytes(self):
        boundary = (
            "[runner.lane_write_boundary]\n"
            'protected_paths = ["/fixture/launch"]\n'
            'tmux_socket = "/fixture/state/tmux"\n'
            'provenance_socket = "/fixture/state/operator"\n'
        )
        original = '[runner]\nmesh_url = "http://mesh"\npoll_seconds = 1\n' + boundary
        self.path.write_text(original)
        active = config.load(self.path)
        reload = config_reload.Reload(active)
        for changed, pending in (
            (original + "\n# byte drift\n", ["lane_write_boundary"]),
            (
                original.replace("poll_seconds = 1", "poll_seconds = 2"),
                ["lane_write_boundary", "poll_seconds"],
            ),
        ):
            with self.subTest(changed=changed):
                self.path.write_text(changed)
                reload.requested = True
                self.assertTrue(reload.poll(active, None) is None, "guarded bytes were hot-reloaded")
                self.assertEqual(reload.loaded_sha256, active.native_config_preimage)
                self.assertEqual(reload.pending_restart_fields, pending)
        self.path.write_text(original)
        reload.requested = True
        restored = reload.poll(active, None)
        self.assertIsNotNone(restored)
        self.assertEqual(restored.native_config_preimage, active.native_config_preimage)
        self.assertEqual(reload.pending_restart_fields, [])

    def test_guarded_reload_refuses_environment_fields_even_with_an_admitted_sha_pair(self):
        boundary = (
            "[runner.lane_write_boundary]\n"
            'protected_paths = ["/fixture/launch"]\n'
            'tmux_socket = "/fixture/state/tmux"\n'
            'provenance_socket = "/fixture/state/operator"\n'
        )
        key = self.root / "mesh-key"
        key.write_text("fixture-key")
        key.chmod(0o600)
        original = self.toml(runner=boundary).encode()
        self.path.write_bytes(original)
        active = config.load(self.path)
        before = active.native_config_preimage
        plan = "a" * 64
        active.guarded_reload = guarded_config_reload.GuardedConfig.start({
            "release": "/fixture/launch", "config_sha256": before, launch_guard.DISPATCH_PLAN_SHA256: plan,
        }, original)
        reload = config_reload.Reload(active)
        for field, value in (("env_file", '"/fixture/env"'), ("env_command", '["/fixture/helper"]')):
            with self.subTest(field=field):
                changed = original.replace(b"paused = false\n", f"paused = false\n{field} = {value}\n".encode())
                admission = {"version": 1, "install_plan_sha256": plan, "from_config_sha256": before,
                             "to_config_sha256": launch_guard.digest(changed)}
                self.path.write_bytes(changed)
                with (patch.object(launch_guard, 'verify_dispatch_admission'),
                      patch.object(launch_guard, 'read_config_reload_admission', return_value=json.dumps(admission))):
                    reload.requested = True
                    self.assertIsNone(reload.poll(active, None))
                self.assertEqual(reload.loaded_sha256, before)
                self.assertEqual(reload.pending_restart_fields, [f"agents.other.{field}", "lane_write_boundary"])

    def test_reload_capacity_is_applied_when_mesh_restores_access(self):
        def inventory(max_slots, base=self.agent.repos[0].base):
            return self.toml() + f"""
[[repositories]]
name = "deploy"
host = "git.example"
project_path = "g/deploy"
base = {json.dumps(str(base))}
max_slots = {max_slots}
"""

        self.path.write_text(inventory(4))
        runner = self.idle_runner()
        lane = runner.agents[0]
        mesh = lane.mesh
        grant = access(1, "g/deploy")
        mesh.me = lambda: {**FakeMesh.me(mesh), "repository_access": grant}
        lane.refresh_me()
        slot = lane.pool.lease("fixture-attempt", "deploy")
        lane.pool.release("fixture-attempt")
        before = lane.pool.rows()
        self.assertEqual([row["path"] for row in before], [str(slot)])
        grant = access(2)
        lane.refresh_me()
        self.assertEqual(lane.lane_repos, [])

        self.path.write_text(inventory(1))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(runner.cfg.host_repositories[0].max_slots, 1)
        self.assertEqual(lane.lane_repos, [])
        grant = access(3, "g/deploy")
        lane.refresh_me()
        self.assertEqual(lane.lane_repos[0].max_slots, 1)
        self.assertEqual(lane.pool.repos["deploy"].max_slots, 1)
        self.assertEqual(lane.pool.rows(), before)

        self.path.write_text(inventory(1, self.root / "other-clone"))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(self.status()["pending_restart_fields"], ["host_repositories"])
        self.assertEqual(lane.pool.repos["deploy"].base, self.agent.repos[0].base)
        self.assertEqual(lane.pool.rows(), before)

    def test_lane_readds_a_rolled_back_repo_when_its_pool_is_empty(self):
        runner = self.idle_runner()
        lane = runner.agents[1]
        original = self.toml()
        old_clone = self.root / "old-clone"
        clone = self.agent.repos[0].base

        def reconfigure(text):
            self.path.write_text(text)
            runner.cfg = config.load(self.path)
            config_reload.sync_lane(runner, lane)

        def with_repo(base):
            return original + f'\n[[agents.repos]]\nname = "extra"\nbase = {json.dumps(str(base))}\n'

        reconfigure(with_repo(old_clone))
        self.assertEqual(lane.pool.repos["extra"].base, old_clone)
        reconfigure(original)
        self.assertEqual(lane.pool.rows(), [])
        reconfigure(with_repo(clone))
        self.assertTrue(lane.cfg is runner.cfg)
        self.assertEqual(lane.pool.repos["extra"].base, clone)

        slot = lane.pool.lease("fixture-attempt", "extra")
        before = lane.pool.rows()
        self.assertEqual([row["path"] for row in before], [str(slot)])
        reconfigure(original)
        self.assertEqual(lane.pool.repos["extra"].base, clone)
        rolled_back = lane.cfg
        reconfigure(with_repo(old_clone))
        self.assertTrue(lane.cfg is rolled_back)
        self.assertEqual(lane.pool.repos["extra"].base, clone)
        self.assertEqual(lane.pool.rows(), before)

    def guarded_toml(self):
        root = self.root.resolve()
        (root / "pool").mkdir()
        (root / "operator").mkdir()
        return self.toml(runner=f'''
workspace_pool_root = {json.dumps(str(root / "pool"))}
[runner.lane_write_boundary]
protected_paths = {json.dumps([str(root / "operator")])}
tmux_socket = {json.dumps(str(root / "state/tmux"))}
provenance_socket = {json.dumps(str(root / "operator/sock"))}
''')

    @unittest.skipUnless(sys.platform == "darwin", "guarded Git requires Seatbelt")
    def test_guarded_lease_preserves_rollback_registry_schema(self):
        baseline = self.idle_runner()

        def schema(store):
            return [tuple(row) for row in store.db.execute(
                "SELECT name, sql FROM main.sqlite_master ORDER BY name")]

        before = schema(baseline.store)
        for lane in baseline.agents:
            lane.store.close()
        baseline.store.close()

        self.path.write_text(self.guarded_toml())
        runner = self.idle_runner()
        self.addCleanup(runner.store.close)
        for lane in runner.agents:
            self.addCleanup(lane.store.close)
        pool = runner.agents[1].pool
        slot = pool.lease("fixture-attempt", "app")
        self.assertEqual(pool.release("fixture-attempt"), [])
        runner.agents[0].store.mark("builder", "fixture-task", "fixture", "after-lease")

        registry = Store(runner.store.path, initialize=False, readonly=True)
        self.addCleanup(registry.close)
        self.assertEqual(schema(registry), before)
        self.assertEqual(registry.db.execute("SELECT state FROM slots WHERE path=?", (str(slot),)).fetchone()[0],
                         "free")
        snapshot = lane_snapshot.collect(registry, "builder", "fixture-transfer", runner.cfg.pool_root, set())
        self.assertEqual([row["value"] for row in snapshot["tables"]["marks"]], ["after-lease"])

    @unittest.skipUnless(sys.platform == "darwin", "guarded Git requires Seatbelt")
    def test_guarded_rollback_can_return_leased_repo_after_restart(self):
        root = self.root.resolve()
        original = self.guarded_toml().encode()
        self.path.write_bytes(original)
        runner = self.idle_runner()
        lane = runner.agents[1]
        cfg = runner.cfg
        release = Path(launch_guard.__file__).resolve().parents[2]
        plan = "a" * 64
        binding = {
            "release": str(release), "config": str(self.path.resolve()), "state": str(cfg.state_dir),
            "config_sha256": launch_guard.digest(original), launch_guard.DISPATCH_PLAN_SHA256: plan,
            **cfg.lane_write_boundary.profile_digests(release, self.path.resolve(), cfg.state_dir, cfg.pool_root,
                                                       pool_owners=cfg.pool_owners),
        }
        cfg.guarded_reload = guarded_config_reload.GuardedConfig.start(binding, original)
        clone_root = root / "other-clone"
        clone_root.mkdir()
        clone = make_repo(clone_root)
        changed = original.replace(b'args = []', b'args = ["--disallowedTools", "Edit"]')
        changed += f'\n[[agents.repos]]\nname = "extra"\nbase = {json.dumps(str(clone))}\n'.encode()

        def reconfigure(raw):
            digest = launch_guard.digest(raw)
            projection = {"version": 1, "install_plan_sha256": plan, "to_config_sha256": digest,
                          "from_config_sha256": runner.config_reload.loaded_sha256}
            self.path.write_bytes(raw)
            with (patch.object(launch_guard, 'verify_dispatch_admission'),
                  patch.object(launch_guard, 'read_config_reload_admission', return_value=json.dumps(projection))):
                signal.raise_signal(signal.SIGHUP)
                config_reload.poll_runner(runner)
                config_reload.sync_lane(runner, lane)
            self.assertEqual(runner.config_reload.error, "")
            self.assertEqual(runner.config_reload.loaded_sha256, digest)

        reconfigure(changed)
        self.assertEqual(lane.adapter.extra_args, ["--disallowedTools", "Edit"])
        self.assertIn("extra", {repo.name for repo in lane.lane_repos})
        slot = lane.pool.lease("fixture-attempt", "extra")
        reconfigure(original)
        self.assertEqual(lane.adapter.extra_args, [])
        self.assertNotIn("extra", {repo.name for repo in lane.lane_repos})
        self.assertEqual(lane.pool.leased_to("fixture-attempt"), [str(slot)])
        for old_lane in runner.agents:
            old_lane.store.close()
        runner.store.close()
        resumed = self.idle_runner().agents[1]
        self.assertNotIn("extra", {repo.name for repo in resumed.lane_repos})
        self.assertNotIn("extra", resumed.pool.repos)
        worker_store = Store(resumed.store.path)
        self.addCleanup(worker_store.close)
        worker_pool = resumed.pool.on_store(worker_store)
        self.assertEqual(worker_pool.registered_repo("extra").base, clone)
        self.assertEqual(resumed.pool.release("fixture-attempt"), [])
        self.assertEqual([(row["path"], row["state"]) for row in resumed.pool.rows()], [(str(slot), "free")])

    def test_running_attempt_survives_reload_on_another_lane(self):
        card = task(1)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:60:done"})
        runner = self.start_runner()
        builder, other = runner.agents
        # The Mesh HTTP service and harness executable are external boundaries.
        builder.mesh, builder.adapter = FakeMesh([card]), self.adapter
        builder.cats = StatusCategories(builder.mesh)
        builder.effects.enabled = False
        other.mesh = FakeMesh([])
        other.effects.enabled = False
        stop = threading.Event()
        thread = threading.Thread(target=runner.run_forever, args=(stop,))
        thread.start()
        registry = Store(self.cfg.state_dir / "runner.sqlite")
        try:
            def active_attempt():
                rows = registry.by_state("builder", ("running",))
                return rows[0] if rows else None

            before = self.until(active_attempt)
            child = builder.procs[before.id]
            replacement = self.path.with_suffix(".new")
            replacement.write_text(self.toml(changed=True))
            replacement.replace(self.path)
            expected = config_receipt.digest(config.load(self.path))
            signal.raise_signal(signal.SIGHUP)

            def loaded_status():
                try:
                    status = self.status()
                except FileNotFoundError:
                    return None
                if status["receipt"]["cfg_sha256"] == expected and not status["config_reload"]["applying_lanes"]:
                    return status

            status = self.until(loaded_status)
            self.assertEqual(status["pending_restart_fields"], [])
            self.assertEqual(status["config_reload"]["loaded_source_sha256"],
                             hashlib.sha256(self.path.read_bytes()).hexdigest())
            self.assertEqual(other.pool.repos["app"].max_slots, 7)
            self.assertIn("extra", other.pool.repos)
            self.assertTrue(other.agent.paused)
            self.assertIn("Edit", other.adapter.start_argv("session", self.root, []))
            self.assertEqual(other._read_env()["RELOAD_TEST"], "loaded")
            self.assertEqual(active_attempt().id, before.id)
            self.assertEqual(active_attempt().pid, before.pid)
            self.assertIsNone(child.poll())
            self.assertFalse((self.cfg.state_dir / "pause.d" / "_all").exists())
        finally:
            stop.set()
            thread.join(timeout=15)
            registry.close()
            self.assertFalse(thread.is_alive())

    def test_rejects_bad_file_reports_restart_and_recovers(self):
        runner = self.idle_runner()
        old_cfg = runner.cfg
        self.path.write_text(self.toml(changed=True) + '\n[malformed\n')
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        status = self.status()
        self.assertEqual(status["config_reload"]["error"], "TOMLDecodeError")
        self.assertIs(runner.cfg, old_cfg)
        self.assertEqual(status["receipt"]["cfg_sha256"], config_receipt.digest(old_cfg))
        self.assertEqual(status["pending_restart_fields"], [])

        self.path.write_text(self.toml(changed=True).replace("max_slots = 7", "max_slots = -1"))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(self.status()["config_reload"]["error"], "ConfigError")
        self.assertIs(runner.cfg, old_cfg)

        self.path.write_text(self.toml(changed=True).replace("http://mesh", "http://different-mesh"))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        status = self.status()
        self.assertNotIn("error", status["config_reload"])
        self.assertEqual(status["pending_restart_fields"], ["mesh_url"])
        self.assertIs(runner.cfg, old_cfg)
        self.assertEqual(runner.agents[1].pool.repos["app"].max_slots, 4)

        self.path.write_text(self.toml(changed=True))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        status = self.status()
        self.assertEqual(status["pending_restart_fields"], [])
        self.assertNotIn("error", status["config_reload"])
        self.assertEqual(status["receipt"]["cfg_sha256"], config_receipt.digest(config.load(self.path)))
        self.assertEqual(runner.agents[1].pool.repos["app"].max_slots, 7)

    def test_late_stop_notification_does_not_wake_next_wait(self):
        runner = self.idle_runner()
        reload = runner.config_reload
        self.addCleanup(reload.close)
        previous_stop = threading.Event()
        self.addCleanup(previous_stop.set)
        reload.wait(previous_stop, 0)
        self.assertIsNone(reload.poll(runner.cfg, runner.store))

        previous_stop.set()
        readable, _, _ = select.select([reload._wake_rfd], [], [], 2)
        self.assertEqual(readable, [reload._wake_rfd], "previous stop did not notify the pipe")

        current_stop = threading.Event()
        self.addCleanup(current_stop.set)
        timeout = 0.1
        started = time.monotonic()
        config_reload.wait_runner(runner, current_stop, timeout)
        self.assertGreaterEqual(
            time.monotonic() - started, timeout, "stale stop woke the current wait"
        )

    def test_wait_preserves_sighup_from_the_pipe_for_poll(self):
        runner = self.idle_runner()
        reload = runner.config_reload
        self.addCleanup(reload.close)
        self.path.write_text(self.toml(changed=True))
        signal.raise_signal(signal.SIGHUP)
        # If SIGHUP arrives between poll's drain and flag reset, only its byte remains.
        reload.requested = False

        stop = threading.Event()
        self.addCleanup(stop.set)
        config_reload.wait_runner(runner, stop, 0.1)
        self.tick_ok(runner)
        self.assertEqual(runner.agents[1].pool.repos["app"].max_slots, 7)

    def test_sighup_wakes_wait_runner_immediately_and_hot_reloads_expanded_fields(self):
        self.path.write_text(self.toml().replace("poll_seconds = 1", "poll_seconds = 30"))
        runner = self.idle_runner()
        self.addCleanup(runner.config_reload.close)
        stop = threading.Event()
        woke = threading.Event()

        def waiter():
            config_reload.wait_runner(runner, stop, runner.cfg.poll_seconds)
            woke.set()

        t = threading.Thread(target=waiter, daemon=True)
        t.start()
        try:
            time.sleep(0.05)
            self.assertFalse(woke.is_set())
            signal.raise_signal(signal.SIGHUP)
            self.assertTrue(woke.wait(timeout=1.5), "wait_runner slept instead of waking on SIGHUP")
            self.assertTrue(runner.config_reload.requested)
        finally:
            stop.set()
            t.join(timeout=2)

        # Repeated SIGHUPs before poll must remain lock-free and never deadlock
        for _ in range(5):
            signal.raise_signal(signal.SIGHUP)

        updated = (
            self.toml()
            .replace("poll_seconds = 1", "poll_seconds = 30")
            .replace("paused = false\n", 'paused = false\nlead = "alice"\nfeed_review = false\n')
        )
        self.path.write_text(updated)
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(runner.agents[1].agent.lead, "alice")
        self.assertFalse(runner.agents[1].agent.feed_review)
        self.assertEqual(self.status()["pending_restart_fields"], [])

        # stop.set() must also wake wait_runner immediately without sleeping poll_seconds
        stop_woke = threading.Event()
        stop2 = threading.Event()

        def stop_waiter():
            config_reload.wait_runner(runner, stop2, runner.cfg.poll_seconds)
            stop_woke.set()

        t2 = threading.Thread(target=stop_waiter, daemon=True)
        t2.start()
        try:
            time.sleep(0.05)
            self.assertFalse(stop_woke.is_set())
            stop2.set()
            self.assertTrue(stop_woke.wait(timeout=1.5), "wait_runner slept instead of waking on stop")
        finally:
            stop2.set()
            t2.join(timeout=2)

        # Fields cached on AgentRunner/adapters or exec commands require restart
        preamble = self.root / "preamble.txt"
        preamble.write_text("cached preamble\n")
        unreloadable = updated.replace(
            'feed_review = false\n',
            f'feed_review = false\npreamble_file = {json.dumps(str(preamble))}\ndecision_wake = "any"\nstart_gate_command = ["true"]\n',
        )
        self.path.write_text(unreloadable)
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(
            self.status()["pending_restart_fields"],
            ["agents.other.decision_wake", "agents.other.preamble_file", "agents.other.start_gate_command"],
        )
        # Verify agy-only mcp_allow also triggers restart_fields
        from dataclasses import replace as dc_replace
        agy_a = dc_replace(runner.cfg.agents[1], harness="agy", mcp_allow=[])
        agy_b = dc_replace(agy_a, mcp_allow=["playwright"])
        self.assertEqual(
            config_reload.restart_fields(
                dc_replace(runner.cfg, agents=[runner.cfg.agents[0], agy_a]),
                dc_replace(runner.cfg, agents=[runner.cfg.agents[0], agy_b]),
            ),
            ["agents.other.mcp_allow"],
        )
