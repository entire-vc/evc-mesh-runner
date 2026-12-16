import errno
import hashlib
import json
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
                                              "attempt", SimpleNamespace())
                self.assertEqual(actual, argv)
                self.assertEqual(env["DOCKER_HOST"], f"unix://{endpoint}")
                self.assertNotIn("DOCKER_CONTEXT", env)
                self.assertNotIn("DYLD_INSERT_LIBRARIES", env)
                with self.assertRaisesRegex(ValueError, bridges.UNVERIFIED):
                    bridges.prepare(config, "acp", proof, argv + ["--acp-state-dir", "/tmp/input"],
                                    {}, "attempt", SimpleNamespace())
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
              patch.object(bridges, "_pi_assets", return_value=(python, bridge))):
            for flag in ("--session-id", "--resume"):
                with self.subTest(flag=flag):
                    argv, env = bridges.prepare(
                        config, "pi", {}, [adapter.binary, flag, "session"],
                        {"MESH_RUNNER_ATTEMPT": "attempt", bridges.HANDOFF: "stale",
                         "DYLD_INSERT_LIBRARIES": "/tmp/input"}, "attempt", adapter)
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
                                {"MESH_RUNNER_ATTEMPT": "different"}, "attempt", adapter)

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
