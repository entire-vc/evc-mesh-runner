"""Reload through the runner's ordinary ticks and status receipt."""
import hashlib
import json
import select
import signal
import sys
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from mesh_runner import (config, config_receipt, config_reload, config_reload_admission, interactive,
                         guarded_config_reload, lane_snapshot, launch_guard)
from mesh_runner.mesh import MeshError
from mesh_runner.runner import Runner
from mesh_runner.selection import StatusCategories
from mesh_runner.store import Store

from acp_config_fixture import write_acp_config
from fakes import AGENT_ID, FakeProfileAdapter, mesh_turn, slow
from test_repository_access import access
from test_runner import Bench, FakeMesh, task, write_replies
from test_workspace import make_repo


class ProfileMesh(FakeMesh):
    """Mesh API boundary for the builder's profile."""

    def __init__(self):
        super().__init__([], max_concurrent=6)
        self.profile_id = AGENT_ID
        self.updates = []
        self.read_error = None
        self.update_error = None

    def me(self):
        if self.read_error:
            raise self.read_error
        return {**super().me(), "id": self.profile_id}

    def request(self, method, path, body=None, query=None, **kwargs):
        if (method, path) != ("PUT", f"/agents/{AGENT_ID}/profile"):
            return super().request(method, path, body, query)
        self.updates.append(body)
        if self.update_error:
            raise self.update_error
        self.max_concurrent = body["max_concurrent_tasks"]
        return self.me()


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

    def profile_configs(self):
        codex, acp = self.harness_configs()
        for name in ("native", "docker"):
            (self.root / f"{name}.md").write_text(name)
        codex = codex.replace('name = "other"\nlaunch_mode = "headless"',
                              'name = "other"\nlaunch_mode = "interactive"')
        native = make_repo(self.root / "native")
        codex += f'\n[[agents.repos]]\nname = "native"\nbase = "{native}"\n'

        def hook(name):
            cmd = f"from pathlib import Path; Path({str(self.root / name)!r}).touch(); print('RESERVATION={name}')"
            return json.dumps([sys.executable, "-c", cmd])

        codex = codex.replace('harness = "codex"', f'''harness = "codex"
binary = "/opt/bin/codex"
codex_profile = "native"
on_limit_command = ["native-limit"]
start_gate_command = {hook("native-gate")}
turn_end_command = {hook("native-end")}
preamble_file = "{self.root / 'native.md'}"
[agents.alt.claude]
args = ["--model", "alternate"]
[agents.alt.agy]
mcp_allow = ["mesh"]''')
        profile = self.root / "docker"
        profile.mkdir()
        acp = acp.replace(
            'harness = "acp"', f'''harness = "acp"
on_limit_command = ["docker-limit"]
start_gate_command = {hook("docker-gate")}
turn_end_command = {hook("docker-end")}
preamble_file = "{self.root / 'docker.md'}"''')
        before, after = acp.split('name = "other"')
        acp = before + 'name = "other"' + after.replace(
            str(self.agent.profile_dir), str(profile), 1)
        acp += f"""
[[agents.repos]]
name = "pilot"
base = "{self.root / 'pilot'}"
[[repositories]]
name = "temporary"
host = "git.example"
project_path = "g/app"
base = "{self.agent.repos[0].base}"
"""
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

    def test_accepted_reload_reconciles_absent_lanes(self):
        key = self.root / "mesh-key"
        key.write_text("fixture-key")
        key.chmod(0o600)
        runner = Runner(config.load(self.path))
        self.addCleanup(runner._lock.close)
        self.addCleanup(runner.store.close)
        self._runners = runner.agents.copy()
        a = runner.store.create("moved", "old-task", "claude")
        runner.store.update(a, state="waiting")
        self.path.write_text(self.toml(changed=True))
        runner.config_reload.requested = True
        config_reload.poll_runner(runner)
        self.assertTrue(runner.cfg.agents[1].paused)
        self.assertEqual(runner.store.get(a.id).state, "archived-lane")

    def test_full_profile_round_trip(self):
        codex, acp = self.profile_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        old, approved = (config.load(self.path, source_raw=s.encode()) for s in (codex, acp))
        self.assertEqual(config_reload.restart_fields(old, approved), [])
        self.assertEqual(config_reload.restart_fields(approved, old, rollback=True), [])
        protected = config_reload_admission.protected_changes
        self.assertEqual(protected(codex.encode(), acp.encode()), set())
        self.assertEqual(protected(acp.encode(), codex.encode(), rollback=True), set())
        builder, lane = runner.agents
        untouched = builder.agent, builder.adapter
        initial = config_receipt.digest(runner.cfg)
        mesh = lane.mesh
        mesh.me = lambda: {**FakeMesh.me(mesh), "repository_access": access(1, "g/app")}
        self.assertIsInstance(lane.adapter, interactive.InteractiveAdapter)
        self.assertEqual(set(lane.alt_adapters), {"claude", "agy"})
        card = task(1)
        lane._gate_hold[card["id"]] = ("old gate", time.monotonic() + 600)
        lane._agent_gate_hold = ("old gate", time.monotonic() + 600, card["id"])
        self.reload_config(runner, acp)
        self.assertEqual(lane.launch_mode, "headless")
        self.assertEqual(lane.adapter.name, "acp")
        self.assertNotIsInstance(lane.adapter, interactive.InteractiveAdapter)
        self.assertEqual(lane.alt_adapters, {})
        self.assertEqual(lane.preamble, "docker")
        self.assertEqual(lane.agent, approved.agents[1])
        self.assertNotIn("native", lane.pool.repos)
        self.assertIn("pilot", lane.pool.repos)
        self.assertIn("temporary", lane.pool.repos)
        lane.mesh.tasks[card["id"]] = card
        reason, gate = lane._gate("reserve", card["id"], "work")
        self.assertEqual(reason, "")
        self.assertEqual(gate["RESERVATION"], "docker-gate")
        self.assertTrue(lane._turn_end(card["id"], "work", None, gate, "turn-end"))
        self.assertTrue((self.root / "docker-end").exists())
        del lane.mesh.tasks[card["id"]]
        self.reload_config(runner, codex)
        self.assertEqual(lane.launch_mode, "interactive")
        self.assertIsInstance(lane.adapter, interactive.InteractiveAdapter)
        self.assertEqual(lane.adapter.base.profile, "native")
        self.assertEqual(lane.preamble, "native")
        self.assertEqual(set(lane.alt_adapters), {"claude", "agy"})
        self.assertEqual(lane.alt_adapters["claude"].extra_args, ["--model", "alternate"])
        self.assertEqual(lane.agent, old.agents[1])
        self.assertIn("native", {spec.name for spec in lane.agent.repos})
        self.assertEqual(lane.lane_repos, [])  # Mesh still controls access.
        self.assertNotIn("pilot", lane.pool.repos)
        self.assertNotIn("temporary", lane.pool.repos)
        self.assertEqual(self.status()["receipt"]["cfg_sha256"], initial)
        self.assertIs(builder.agent, untouched[0])
        self.assertIs(builder.adapter, untouched[1])
        self.assertNotIn(builder.agent.name, runner._wake_gen)

    def pinned_profiles(self):
        codex, acp = self.profile_configs()

        def helper(name):
            return json.dumps([sys.executable, "-c", f"print('RELOAD_TEST={name}')"])

        codex = codex.replace('harness = "codex"', f'''harness = "codex"
default_effort = "medium"
escalate_effort = "high"
human_gate_flag_holds = false
env_command = {helper("native-env")}''')
        acp = acp.replace('harness = "acp"', f'''harness = "acp"
gitlab_username = "other"
env_command = {helper("docker-env")}''')
        self.path.write_text(codex)
        pin = self.path.with_suffix(".toml.profile-pair")
        pin.write_text("".join(hashlib.sha256(s.encode()).hexdigest() + "\n" for s in (codex, acp)))
        pin.chmod(0o600)
        return codex, acp

    def test_pinned_profile_round_trip(self):
        codex, acp = self.pinned_profiles()
        runner = self.idle_runner()
        old = runner.cfg
        approved = config.load(self.path, source_raw=acp.encode())
        pair = runner.config_reload.profile_pair
        self.assertEqual(config_reload.restart_fields(old, approved, profile_pair=pair), [])
        self.assertEqual(config_reload.restart_fields(approved, old, profile_pair=pair, rollback=True), [])
        self.assertIn("agents.other.env_command", config_reload.restart_fields(approved, old, profile_pair=pair))
        self.assertEqual(config_reload.restart_fields(old, approved),
                         ["agents.other.env_command", "agents.other.policy"])
        for field in ("inline_env", "declared_env"):
            with self.subTest(field=field):
                agent = replace(approved.agents[1], **{field: {"FIXTURE": "changed"}})
                changed = replace(approved, agents=[approved.agents[0], agent])
                self.assertIn("agents.other." + field, config_reload.restart_fields(old, changed, profile_pair=pair))
        neighbor, lane = runner.agents
        untouched = neighbor.agent
        initial = config_receipt.digest(runner.cfg)
        self.reload_config(runner, acp)
        self.assertIn("docker-env", lane.agent.env_command[-1])
        self.assertTrue(lane.agent.policy.human_gate)
        self.assertEqual((lane.agent.default_effort, lane.agent.escalate_effort), ("", ""))
        self.reload_config(runner, codex)
        self.assertIn("native-env", lane.agent.env_command[-1])
        self.assertFalse(lane.agent.policy.human_gate)
        self.assertEqual((lane.agent.default_effort, lane.agent.escalate_effort), ("medium", "high"))
        self.assertEqual(self.status()["receipt"]["cfg_sha256"], initial)
        self.assertIs(neighbor.agent, untouched)

    def test_profile_pair_is_fixed_at_start_and_requires_exact_bytes(self):
        codex, acp = self.pinned_profiles()
        runner = self.idle_runner()
        lane = runner.agents[1]
        pin = self.path.with_suffix(".toml.profile-pair")
        altered = acp.replace("docker-env", "different-env")
        pin.write_text("".join(hashlib.sha256(s.encode()).hexdigest() + "\n" for s in (codex, altered)))
        for source in (altered, acp + "\n"):
            self.path.write_text(source)
            signal.raise_signal(signal.SIGHUP)
            self.tick_ok(runner)
            self.assertIn("agents.other.env_command", self.status()["pending_restart_fields"])
            self.assertIn("native-env", lane.agent.env_command[-1])
        self.reload_config(runner, acp)
        self.path.write_text(codex + "\n")
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertIn("agents.other.policy", self.status()["pending_restart_fields"])
        self.assertIn("docker-env", lane.agent.env_command[-1])
        self.reload_config(runner, codex)

    def test_profile_pair_requires_private_startup_pin(self):
        codex, acp = self.pinned_profiles()
        pin = self.path.with_suffix(".toml.profile-pair")
        read = config_reload_admission.read_profile_pair
        digest = hashlib.sha256(codex.encode()).hexdigest()
        self.assertIsNotNone(read(self.path, digest))
        self.assertIsNone(read(self.path, hashlib.sha256(acp.encode()).hexdigest()))
        pin.chmod(0o644)
        self.assertIsNone(read(self.path, digest))
        pin.chmod(0o600)
        pin.write_text(pin.read_text() + "\n")
        self.assertIsNone(read(self.path, digest))
        pin.unlink()
        self.assertIsNone(read(self.path, digest))

    def test_profile_pair_keeps_protected_sources_and_policy(self):
        codex, acp = self.pinned_profiles()
        old = codex.encode()
        new = acp.replace('gitlab_username = "other"', 'gitlab_username = "different"').encode()
        pair = tuple(hashlib.sha256(s).hexdigest() for s in (old, new))
        self.assertIn("agents.other.gitlab_username",
                      config_reload_admission.protected_changes(old, new, profile_pair=pair))
        for field in ('env_file = "/fixture/env"', 'key_env = "OTHER"', 'skip_labels = ["changed"]',
                      'identity = ["Test", "a@example.test"]', 'unknown_option = true'):
            with self.subTest(field=field):
                new = acp.replace('harness = "acp"', 'harness = "acp"\n' + field).encode()
                pair = tuple(hashlib.sha256(s).hexdigest() for s in (old, new))
                protected = config_reload_admission.protected_changes(old, new, profile_pair=pair)
                self.assertIn("agents.other." + field.split()[0], protected)
        new = acp.replace("FAKE_CALLS", "OTHER_CALLS").encode()
        pair = tuple(hashlib.sha256(s).hexdigest() for s in (old, new))
        self.assertIn("agents.other.env.FAKE_CALLS",
                      config_reload_admission.protected_changes(old, new, profile_pair=pair))
        old, new = (s.replace(b"[[agents]]", b"[runner.lane_write_boundary]\n[[agents]]", 1)
                    for s in (old, acp.encode()))
        pair = tuple(hashlib.sha256(s).hexdigest() for s in (old, new))
        protected = config_reload_admission.protected_changes(old, new, profile_pair=pair)
        self.assertIn("agents.other.harness", protected)
        self.assertIn("agents.other.env_command", protected)

    def test_profile_switch_cannot_rebind_existing_clone(self):
        codex, acp = self.profile_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        before, after = acp.split('name = "other"')
        self.path.write_text(before + 'name = "other"' + after.replace(
            str(self.agent.repos[0].base), str(self.root / "different"), 1))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertIn("agents.other.repos", self.status()["pending_restart_fields"])
        self.assertEqual(runner.agents[1].adapter.name, "codex")

    def test_profile_switch_keeps_protected_inputs_and_requires_exact_rollback(self):
        codex, acp = self.profile_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        lane = runner.agents[1]
        old = lane.agent
        different_key = self.root / "other-key"
        different_key.write_bytes((self.root / "mesh-key").read_bytes())
        different_key.chmod(0o600)
        before, after = acp.split('name = "other"')
        self.path.write_text(before + 'name = "other"' + after.replace(
            str(self.root / "mesh-key"), str(different_key)))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertEqual(self.status()["pending_restart_fields"], ["agents.other.key_file"])
        self.assertIs(lane.agent, old)
        for field in ('identity = ["Test", "a@example.test"]', 'env_command = ["test"]',
                      'on_auth_command = ["test"]', 'unknown_option = true'):
            with self.subTest(field=field):
                changed = acp.replace('harness = "acp"', 'harness = "acp"\n' + field)
                self.path.write_text(changed)
                signal.raise_signal(signal.SIGHUP)
                self.tick_ok(runner)
                self.assertIn("agents.other." + field.split()[0], self.status()["pending_restart_fields"])
                self.assertIs(lane.agent, old)
        self.reload_config(runner, acp)
        self.path.write_text(codex + "\n# Different source\n")
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertIn("agents.other.alt", self.status()["pending_restart_fields"])
        self.assertEqual(lane.adapter.name, "acp")
        self.reload_config(runner, codex)

    def test_profile_missing_preamble_rejects_snapshot_before_publication(self):
        codex, acp = self.profile_configs()
        self.path.write_text(codex)
        runner = self.idle_runner()
        old = runner.cfg
        (self.root / "docker.md").unlink()
        self.path.write_text(acp)
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertIs(runner.cfg, old)
        self.assertEqual(self.status()["config_reload"]["error"], "FileNotFoundError")
        self.assertEqual(runner.agents[1].preamble, "native")
        (self.root / "docker.md").write_text("docker")
        self.reload_config(runner, acp)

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
        codex, acp = self.pinned_profiles()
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
            self.assertTrue((self.root / "native-gate").exists())
            changed = acp.replace('harness = "acp"', 'harness = "acp"\nidentity = ["Test", "a@example.test"]')
            self.path.write_text(changed)
            signal.raise_signal(signal.SIGHUP)
            self.tick_ok(runner)
            status = self.status()
            self.assertEqual(status["pending_restart_fields"],
                             ["agents.other.env_command", "agents.other.identity", "agents.other.policy"])
            details = status["config_reload"]
            self.assertEqual(details["loaded_source_sha256"], hashlib.sha256(codex.encode()).hexdigest())
            self.assertEqual(details["observed_source_sha256"], hashlib.sha256(changed.encode()).hexdigest())
            self.assertIs(lane.adapter, old[1])
            second = task(2)
            lane.mesh.tasks[second["id"]] = second
            self.reload_config(runner, acp, applying=["other"])
            self.assertIs(lane.agent, old[0])
            self.assertIs(lane.adapter, old[1])
            self.assertIn("native-env", lane.agent.env_command[-1])
            self.assertFalse(lane.agent.policy.human_gate)
            self.assertEqual(lane.launch_mode, "interactive")
            self.assertEqual(lane.preamble, "native")
            self.assertEqual(set(lane.alt_adapters), {"claude", "agy"})
            self.assertFalse((self.root / "docker-gate").exists())
            running, = lane.store.by_state("other", ("running",))
            self.assertEqual((running.id, running.pid), (attempt.id, attempt.pid))
            self.assertIsNone(lane.procs[attempt.id].poll())
            del lane.mesh.tasks[second["id"]]
        finally:
            gate.with_suffix(".released").touch()
        self.until(lambda: lane.procs[attempt.id].poll() is not None)
        self.tick_ok(runner)
        self.assertTrue((self.root / "native-end").exists())
        self.assertFalse((self.root / "docker-end").exists())
        self.assertEqual(self.status()["config_reload"]["applying_lanes"], ["other"])
        self.tick_ok(runner)
        self.assertEqual(lane.store.get(attempt.id).state, "completed")
        self.assertEqual(lane.adapter.name, "acp")
        self.assertIn("docker-env", lane.agent.env_command[-1])
        self.assertTrue(lane.agent.policy.human_gate)
        self.assertEqual(self.status()["config_reload"]["applying_lanes"], [])
        self.assertEqual(lane.launch_mode, "headless")
        self.assertEqual(lane.alt_adapters, {})
        self.assertEqual(lane.preamble, "docker")
        self.assertNotIn("native", {spec.name for spec in lane.lane_repos})
        self.assertIn("native", lane.pool.repos)  # Existing slots keep their clone.
        self.assertEqual(lane.agent.start_gate_command, config.load(self.path).agents[1].start_gate_command)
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

    def start_with_cap(self, cap):
        source = self.toml().replace('name = "builder"', f'name = "builder"\nmax_parallel = {cap}')
        self.path.write_text(source)
        runner = self.idle_runner()
        lane = runner.agents[0]
        lane.mesh = ProfileMesh()
        return runner, lane

    def test_start_publishes_local_cap_once(self):
        runner, lane = self.start_with_cap(20)
        self.tick_ok(runner)
        self.assertEqual(lane.mesh.updates, [{"max_concurrent_tasks": 20}])
        self.assertEqual(lane.me["max_concurrent_tasks"], 20)
        lane.mesh.max_concurrent = 5
        self.tick_ok(runner)
        self.assertEqual(len(lane.mesh.updates), 1)

    def test_reload_compares_fresh_profile_and_restores_mesh_cap_at_zero(self):
        runner, lane = self.start_with_cap(6)
        self.tick_ok(runner)
        self.assertEqual(lane.mesh.updates, [])
        source = self.path.read_text()
        lane.mesh.max_concurrent = 12
        self.reload_config(runner, source.replace("max_parallel = 6", "max_parallel = 12"))
        self.assertEqual(lane.mesh.updates, [])
        self.reload_config(runner, source.replace("max_parallel = 6", "max_parallel = 20"))
        self.assertEqual(lane.mesh.updates, [{"max_concurrent_tasks": 20}])
        self.assertEqual(lane.me["max_concurrent_tasks"], 20)
        lane.mesh.max_concurrent = 5
        self.reload_config(runner, source.replace("max_parallel = 6", "max_parallel = 0"))
        self.assertEqual(len(lane.mesh.updates), 1)
        self.assertEqual(lane.cap(), 5)

    def test_reload_waits_for_fresh_profile_after_failed_read(self):
        runner, lane = self.start_with_cap(6)
        self.tick_ok(runner)
        lane.mesh.read_error = MeshError(0, "offline")
        self.reload_config(runner, self.path.read_text().replace("max_parallel = 6", "max_parallel = 12"))
        self.assertEqual(lane.mesh.updates, [])
        self.assertEqual(lane.cap(), 12)
        lane.mesh.read_error = None
        self.tick_ok(runner)
        self.assertEqual(lane.mesh.updates, [{"max_concurrent_tasks": 12}])

    def test_missing_agent_id_skips_profile_update(self):
        runner, lane = self.start_with_cap(20)
        lane.mesh.profile_id = ""
        with self.assertLogs("mesh_runner", level="WARNING") as logs:
            self.tick_ok(runner)
        self.assertIn("agent id", "\n".join(logs.output))
        self.assertEqual(lane.mesh.updates, [])
        self.assertEqual(lane.me["max_concurrent_tasks"], 6)
        self.assertEqual(lane.cap(), 20)

    def test_profile_update_failure_keeps_polling_with_local_cap(self):
        runner, lane = self.start_with_cap(20)
        lane.mesh.update_error = MeshError(503, "unavailable")
        with self.assertLogs("mesh_runner", level="WARNING") as logs:
            self.tick_ok(runner)
        self.assertIn("max_concurrent_tasks", "\n".join(logs.output))
        self.assertEqual(lane.me["max_concurrent_tasks"], 6)
        self.assertEqual(lane.cap(), 20)
        self.assertTrue(lane.mesh.my_tasks_calls)
        lane.mesh.update_error = MeshError(0, "offline")
        with self.assertLogs("mesh_runner", level="WARNING"):
            self.reload_config(runner, self.path.read_text().replace("max_parallel = 20", "max_parallel = 12"))
        self.assertEqual(lane.cap(), 12)
        self.assertEqual(lane.me["max_concurrent_tasks"], 6)

    def test_plan_does_not_publish_cap(self):
        runner, lane = self.start_with_cap(20)
        lane.plan()
        self.assertEqual(lane.mesh.updates, [])
        self.tick_ok(runner)
        self.assertEqual(lane.mesh.updates, [{"max_concurrent_tasks": 20}])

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

    def test_restart_drains_running_turn_and_blocks_new_work_on_other_lanes(self):
        card, queued = task(1), task(2)
        gate = self.root / "gate"
        write_replies(self.replies, {card["id"][:8]: slow(f"GATE:{gate}:", mesh_turn("finish", to="done"))})
        runner = self.idle_runner()
        builder, other = runner.agents
        # Mesh and the harness are external boundaries.
        builder.mesh, builder.adapter = FakeMesh([card]), self.adapter
        builder.cats = StatusCategories(builder.mesh)
        other.adapter = self.adapter
        other.cats = StatusCategories(other.mesh)
        stop = threading.Event()
        thread = threading.Thread(target=runner.run_forever, args=(stop,))
        thread.start()
        try:
            self.until(gate.with_suffix(".started").exists)
            self.until((self.cfg.state_dir / "status.json").exists)
            self.path.write_text(self.toml(runner="interactive_max_sessions = 12\n"
                                           "interactive_fast_reserve_sessions = 2\nlong_max_slots = 1"))
            signal.raise_signal(signal.SIGHUP)
            self.until(lambda: self.status()["config_reload"].get("restart_drain") == "draining")
            other.mesh.tasks[queued["id"]] = queued
            before = runner._tick_done["other"]
            runner.wake(["other"])
            self.until(lambda: runner._tick_done["other"] > before)
            self.assertTrue(thread.is_alive())
            self.assertFalse(runner.store.on_task(queued["id"]))
            gate.with_suffix(".released").touch()
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(self.status()["config_reload"]["restart_drain"], "ready")
            self.assertFalse(runner.store.by_state("builder", ("running", "starting", "unknown")))
            self.assertFalse(runner.store.on_task(queued["id"]))
        finally:
            gate.with_suffix(".released").touch()
            stop.set()
            thread.join(timeout=15)

    def test_restart_timeout_defers_restart_and_reopens_admission(self):
        runner = self.idle_runner()
        lane = runner.agents[0]
        lane.store.create("builder", task(1)["id"], "claude")
        self.path.write_text(self.toml(runner="long_max_slots = 1"))
        signal.raise_signal(signal.SIGHUP)
        with patch("mesh_runner.config_reload.time.monotonic", return_value=100):
            self.assertFalse(config_reload.poll_runner(runner))
            for agent in runner.agents:
                config_reload.sync_lane(runner, agent)
            self.assertTrue(lane.paused())
        with patch("mesh_runner.config_reload.time.monotonic", return_value=699):
            self.assertFalse(config_reload.poll_runner(runner))
            self.assertTrue(lane.paused())
        with patch("mesh_runner.config_reload.time.monotonic", return_value=700):
            self.assertFalse(config_reload.poll_runner(runner))
            self.assertFalse(config_reload.poll_runner(runner))
        self.assertFalse(lane.paused())
        runner.write_status([])
        self.assertEqual(self.status()["config_reload"]["restart_drain"], "timed_out")
        self.assertEqual(self.status()["pending_restart_fields"], ["long_max_slots"])

    def test_restoring_config_cancels_drain_and_leaves_operator_pause_intact(self):
        runner = self.idle_runner()
        builder, other = runner.agents
        self.path.write_text(self.toml(runner="long_max_slots = 1"))
        signal.raise_signal(signal.SIGHUP)
        self.assertFalse(config_reload.poll_runner(runner))
        self.assertTrue(builder.paused())
        self.assertTrue(other.paused())
        self.path.write_text(self.toml(changed=True))
        signal.raise_signal(signal.SIGHUP)
        self.tick_ok(runner)
        self.assertFalse(builder.paused())
        self.assertTrue(other.paused())
        self.assertNotIn("restart_drain", self.status()["config_reload"])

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
