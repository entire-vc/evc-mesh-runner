"""Reload through the runner's ordinary ticks and status receipt."""
import hashlib
import json
import signal
import sys
import threading
import time

from mesh_runner import config, config_receipt, config_reload
from mesh_runner.runner import Runner
from mesh_runner.selection import StatusCategories
from mesh_runner.store import Store

from test_repository_access import access
from test_runner import Bench, FakeMesh, task, write_replies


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
