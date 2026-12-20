import errno
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mesh_runner import host_bridge_admission as bridges, lane_write_policy, launch_guard


class HostBridgeAdmissionTests(unittest.TestCase):
    def setUp(self):
        # A long CI TMPDIR can exceed sockaddr_un.sun_path on Linux and macOS.
        temporary = tempfile.TemporaryDirectory(prefix="host-bridge-", dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.state = self.root / "state"
        self.state.mkdir()
        self.protected = self.root / "protected"
        self.protected.mkdir()
        self.config = self.root / "runner.toml"
        self.config.touch()
        self.broker = self.protected / "broker.sock"
        self.boundary = lane_write_policy.BoundarySettings(
            (self.protected,), self.state / "tmux.sock", self.protected / "provenance.sock",
            lane_unix_sockets=(("review", (self.broker,)),), loopback_tcp=True)

    def test_acp_admission_pins_images_and_the_existing_journal(self):
        journal = self.state / "logs" / "builder"
        journal.mkdir(parents=True)
        binary = self.protected / "evc-cli"
        docker = self.protected / "docker"
        for path in (binary, docker):
            path.write_bytes(b"fixture")
            path.chmod(0o500)
        digest = hashlib.sha256(b"fixture").hexdigest()
        with socket.socket(socket.AF_UNIX) as colima:
            endpoint = self.protected / "colima.sock"
            colima.bind(str(endpoint))
            endpoint.chmod(0o600)
            pin = {
                "binary": {"path": str(binary), "sha256": digest},
                "docker": {"path": str(docker), "sha256": digest},
                "colima_socket": str(endpoint),
                "journal": str(journal),
            }
            images = {"sidecar_image": "sha256:" + "a" * 64, "workspace_image": "sha256:" + "b" * 64}
            agents = [{"name": "builder", "harness": "acp", "launch_mode": "headless",
                      "binary": str(binary), "acp": images}]

            def inspect(inputs):
                return bridges.verify_inputs(
                    {"acp": {"builder": inputs}}, agents, self.boundary, self.state,
                    binding={}, pool_root=self.root, read_projection=launch_guard.read_root_projection,
                    unique_pairs=launch_guard._unique_pairs)

            proof = inspect(pin)["acp"]["builder"]
            self.assertEqual(proof, {**pin, **images})
            argv = [str(binary), "headless", "--acp-state-dir", str(journal),
                    "--sidecar-image", images["sidecar_image"], "--agent-image", images["workspace_image"]]
            config = SimpleNamespace(lane_write_boundary=self.boundary)
            binding = {"state": str(self.state), "release": str(self.root)}
            with patch.object(bridges, "_verify_dispatch", return_value=binding):
                actual, env = bridges.prepare(config, "acp", proof, argv,
                                              {"DOCKER_CONTEXT": "untrusted", "DYLD_INSERT_LIBRARIES": "/tmp/input"},
                                              "attempt", SimpleNamespace(), lane="builder")
                self.assertEqual(actual, argv)
                self.assertEqual(env["DOCKER_HOST"], f"unix://{endpoint}")
                self.assertNotIn("DOCKER_CONTEXT", env)
                self.assertNotIn("DYLD_INSERT_LIBRARIES", env)
                with self.assertRaisesRegex(ValueError, bridges.UNVERIFIED):
                    bridges.prepare(config, "acp", proof, argv + ["--acp-state-dir", "/tmp/input"],
                                    {}, "attempt", SimpleNamespace(), lane="builder")
            with self.assertRaisesRegex(ValueError, bridges.UNVERIFIED):
                inspect({**pin, "journal": str(self.state)})
            with self.assertRaisesRegex(ValueError, bridges.UNVERIFIED):
                inspect({**pin, "binary": {**pin["binary"], "sha256": "0" * 64}})

    def test_pi_bridge_builds_both_exact_bootstraps_from_the_dispatch(self):
        binding = {"state": str(self.state), "release": str(self.root), "config": str(self.config)}
        pool = self.state / "workspaces"
        alias_target = self.root / "external"
        pool.mkdir()
        alias_target.mkdir()
        boundary = replace(self.boundary, workspace_pool_aliases=(("lane", alias_target),))
        config = SimpleNamespace(lane_write_boundary=boundary, pool_root=pool)
        bridge = self.protected / "neurohub-cli"
        python = Path(sys.executable).resolve()
        adapter = SimpleNamespace(binary="/configured/neurohub-cli")
        with (patch.object(bridges, "_verify_dispatch", return_value=binding),
              patch.object(bridges, "_pi_assets", return_value=(python, bridge, 1))):
            for flag in ("--session-id", "--resume"):
                with self.subTest(flag=flag):
                    argv, env = bridges.prepare(
                        config, "pi", {}, [adapter.binary, flag, "session"],
                        {"MESH_RUNNER_ATTEMPT": "attempt", bridges.HANDOFF: "stale",
                         "DYLD_INSERT_LIBRARIES": "/tmp/input"}, "attempt", adapter, lane="ordinary")
                    self.assertEqual(argv, [str(python), "-I", "-S", "-B", "-c", bridges.BOOTSTRAP,
                                            str(bridge), flag, "session", "--runner-pi-boundary-v1"])
                    proof = json.loads(env[bridges.HANDOFF])
                    self.assertEqual(proof, {**binding, "version": 1, "attempt_id": "attempt",
                                             "loopback_tcp": True, "protected_trees": [str(self.protected)],
                                             "protected_entries": sorted(map(str, (
                                                 pool, alias_target, self.broker, self.boundary.tmux_socket,
                                                 self.boundary.provenance_socket)))})
                    self.assertNotIn("DYLD_INSERT_LIBRARIES", env)
            with self.assertRaisesRegex(ValueError, bridges.UNVERIFIED):
                bridges.prepare(config, "pi", {}, [adapter.binary, "--resume", "session"],
                                {"MESH_RUNNER_ATTEMPT": "different"}, "attempt", adapter, lane="ordinary")

    def test_v2_bridge_admits_each_configured_pi_lane_with_its_own_sockets(self):
        lanes = os.environ.get(
            "STAGE1_PI_LANES", "builder,operator,owner,reviewer,search,support").split(",")
        routes = [(lane, (self.protected / f"{lane}.sock",)) for lane in lanes]
        routes[0] = (lanes[0], (*routes[0][1], self.protected / "postgres.sock"))
        for _, sockets in routes:
            for endpoint in sockets:
                with socket.socket(socket.AF_UNIX) as server:
                    server.bind(str(endpoint))
        boundary = replace(self.boundary, lane_unix_sockets=tuple(routes))
        binding = {"state": str(self.state), "release": str(self.root), "config": str(self.config)}
        pin = {"manifest": str(self.protected / "manifest.json"), "manifest_sha256": "a" * 64}
        v2 = {**pin, "contract": "neurohub-lane-boundary-v2"}
        config = SimpleNamespace(lane_write_boundary=boundary, pool_root=self.root,
                                 guarded_reload=SimpleNamespace(startup_binding=""))
        python, entry = Path(sys.executable), self.protected / "neurohub-cli"
        adapter = SimpleNamespace(binary="/configured/neurohub-cli")
        for admitted_pin in (None, pin, v2):
            binding[bridges.PROOF] = {} if admitted_pin is None else {"pi": admitted_pin}
            config.guarded_reload.startup_binding = json.dumps(binding)
            for lane, sockets in (*routes, ("ordinary", ())):
                for harness in ("pi", "deepseek", "qwen"):
                    with self.subTest(lane=lane, harness=harness, pin=admitted_pin):
                        expected = (v2 if admitted_pin == v2 and (harness == "pi" or not sockets)
                                    else pin if admitted_pin == pin and harness == "pi" and not sockets
                                    else None)
                        route = bridges.admitted(config, lane, harness)
                        self.assertEqual(route, expected)
                        if route != v2:
                            continue
                        with (patch.object(bridges, "_verify_dispatch", return_value=binding),
                              patch.object(bridges, "_pi_assets", return_value=(python, entry, 2))):
                            argv, env = bridges.prepare(
                                config, harness, route, [adapter.binary, "--resume", "session"],
                                {"MESH_RUNNER_ATTEMPT": "attempt"}, "attempt", adapter, lane=lane)
                        proof = json.loads(env[bridges.HANDOFF])
                        if harness == "pi" and not sockets:
                            self.assertEqual(argv[-1], "--runner-pi-boundary-v1")
                            self.assertEqual(proof["version"], 1)
                            self.assertNotIn("harness", proof)
                            self.assertNotIn("unix_sockets", proof)
                            continue
                        self.assertEqual(argv[-1], "--runner-lane-boundary-v2")
                        self.assertEqual(proof["version"], 2)
                        self.assertEqual(proof["harness"], harness)
                        self.assertEqual(proof["unix_sockets"], sorted(map(str, sockets)))
                        self.assertTrue(set(proof["unix_sockets"]) <= set(proof["protected_entries"]))

    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(), "Darwin Seatbelt")
    def test_acp_host_policy_connects_to_colima_and_denies_the_other_broker(self):
        journal = self.state / "logs" / "builder"
        journal.mkdir(parents=True)
        endpoint = self.protected / "colima.sock"
        program = """
import json, socket, sys
from pathlib import Path
def attach(path):
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(path)
def write(path):
    Path(path).touch()
def result(action, path):
    try:
        action(path)
    except OSError as error:
        return error.errno
    return 0
print(json.dumps([result(attach, p) for p in sys.argv[1:3]] + [result(write, p) for p in sys.argv[3:]]))
"""
        argv = [sys.executable, "-I", "-S", "-c", program,
                *map(str, (endpoint, self.broker, journal / "turn.json", self.state / "other.json"))]
        with socket.socket(socket.AF_UNIX) as colima, socket.socket(socket.AF_UNIX) as broker:
            for listener, path in ((colima, endpoint), (broker, self.broker)):
                listener.bind(str(path))
                listener.listen(4)
            self.assertEqual(json.loads(subprocess.check_output(argv, timeout=5)), [0, 0, 0, 0])
            (journal / "turn.json").unlink()
            (self.state / "other.json").unlink()
            policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([self.state, self.protected, self.config],
                                          control_sockets=[endpoint, self.broker]), self.config)
            confined = bridges.acp_policy(policy, {"colima_socket": str(endpoint), "journal": str(journal)})
            self.assertEqual(json.loads(subprocess.check_output(confined.command(argv), timeout=5)),
                             [0, errno.EPERM, 0, errno.EPERM])
