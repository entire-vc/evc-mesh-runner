import errno
import fcntl
import json
import os
import select
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import unittest
from dataclasses import asdict, replace
from pathlib import Path

from fakes import task
from test_artifact_peer import LeaseMesh
from test_interactive import FAKE_HARNESS
from test_runner import Bench
from tmux_support import PrivateTmux, check_tmux

from mesh_runner import artifact_peer, interactive, isolated_operation, lane_write_policy, launch_guard
from mesh_runner.adapters.base import precise_stamp
from mesh_runner.adapters.claude import ClaudeAdapter


AGENT = "00000000-0000-4000-8000-000000000001"


class SettingsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(
            dir="/private/tmp" if sys.platform == "darwin" else None
        )
        self.addCleanup(directory.cleanup)
        root = Path(directory.name).resolve()
        ipc = root / "ipc"
        ipc.mkdir(mode=0o755)
        ingress = ipc / "in"
        ingress.mkdir(mode=0o700)
        readback = ipc / "rb"
        readback.mkdir(mode=0o710)
        self.raw = {
            "lane": "fixture",
            "agent_id": AGENT,
            "operation": "keep-list",
            "grant_id": "test-grant",
            "ingress_socket": str(ingress / "runner"),
            "executor_socket": str(root / "executor"),
            "readback_socket": str(readback / "lock"),
            "expected_executor_uid": os.geteuid(),
            "expected_executor_gid": os.getegid(),
        }
        self.agents = [{"name": "fixture", "agent_id": AGENT}, {"name": "neighbor"}]
        self.boundary = lane_write_policy.parse_settings({
            "protected_paths": [str(ipc)],
            "tmux_socket": str(root / "tmux"),
            "provenance_socket": str(root / "operator" / "probe"),
            "lane_unix_sockets": {"fixture": [self.raw["ingress_socket"]]},
        })

    def test_exact_interactive_lane_with_runner_managed_ingress(self):
        settings = isolated_operation.parse_settings(self.raw, self.agents, self.boundary)
        self.assertEqual(settings.identity_path.name, "isolated-operation-owner.json")
        self.assertIsNone(isolated_operation.parse_settings(None, [], None))

    def test_rejects_bad_settings(self):
        invalid = (
            {"agent_id": "5e096cf4-a8f5-4e65-a301-079bfd70dbbb"},
            {"executor_socket": self.raw["ingress_socket"]},
            {"executor_socket": self.raw["executor_socket"] + "x" * 103},
            {"readback_socket": self.raw["executor_socket"]},
            {"readback_socket": str(Path(self.raw["ingress_socket"]).with_name("lock"))},
            {"readback_socket": str(Path(self.raw["readback_socket"]).parent / ("x" * 104))},
            {"expected_executor_uid": True},
            {"expected_executor_gid": -1},
            {"operation": ["keep-list"]},
            {"args": []},
        )
        for changes in invalid:
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    isolated_operation.parse_settings(self.raw | changes, self.agents, self.boundary)
        with self.assertRaises(ValueError):
            isolated_operation.parse_settings(self.raw, [{**self.agents[0], "launch_mode": "headless"}],
                                              self.boundary)
        with self.assertRaises(ValueError):
            isolated_operation.parse_settings(self.raw, self.agents, None)


class InteractiveMesh(LeaseMesh):
    def me(self):
        return super().me() | {"id": AGENT}

    def my_tasks(self, cat):
        self._sync_turns()
        return [dict(card) for card in self.tasks.values()
                if card["assignee_id"] == AGENT and self.category(card) in cat.split(",")]


PROBE = r'''
def isolated_probes():
    import socket
    from pathlib import Path

    commands = Path(root) / "commands"
    worktree, = [args[i + 1] for i, value in enumerate(args) if value == "--add-dir"]
    for index in range(8):
        command = commands / str(index)
        deadline = time.monotonic() + 15
        while not command.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        if not command.exists():
            return
        target, payload, outside = json.loads(command.read_text())
        os.chdir(root if outside else worktree)
        try:
            with socket.socket(socket.AF_UNIX) as peer:
                peer.settimeout(4)
                peer.connect(target)
                peer.sendall(payload.encode())
                peer.shutdown(socket.SHUT_WR)
                with peer.makefile("rb") as stream:
                    reply = json.load(stream)
        except OSError as error:
            reply = {"errno": error.errno}
        output = commands / f"{index}.tmp"
        output.write_text(json.dumps(reply))
        output.rename(commands / f"{index}.reply")
'''


@unittest.skipUnless(sys.platform == "darwin", "Darwin kernel credentials and Seatbelt")
class LiveOperation(Bench):
    def setUp(self):
        super().setUp()
        self.root = self.root.resolve()
        self.cfg.state_dir = self.cfg.state_dir.resolve()
        tmux_binary = check_tmux(self)
        ipc = tempfile.TemporaryDirectory(prefix="operation-", dir="/private/tmp")
        self.addCleanup(ipc.cleanup)
        base = Path(ipc.name)
        ingress_directory = base / "in"
        ingress_directory.mkdir(mode=0o700)
        readback_directory = base / "rb"
        readback_directory.mkdir(mode=0o710)
        os.chown(readback_directory, -1, os.getegid())
        readback_directory.chmod(0o710)
        self.settings = isolated_operation.Settings(
            self.agent.name, AGENT, "keep-list", "fixture-grant", ingress_directory / "runner",
            base / "executor", readback_directory / "lock", os.geteuid(), os.getegid(),
        )
        self.commands = self.root / "commands"
        self.commands.mkdir()
        self.command_index = 0
        self.cfg.tmux_binary = tmux_binary
        self.cfg.isolated_operation = self.settings
        self.cfg.workspace_pool_root = self.root / "worktrees"
        self.agent.launch_mode = "interactive"
        self.runner = self.runner(InteractiveMesh([task(1, assignee_id=AGENT)]))
        self.runner.pool.root = self.cfg.workspace_pool_root / self.agent.name
        state = self.cfg.state_dir.resolve()
        witness = state / "witness"
        witness.touch()
        self.lock = (state / "runner.lock").open("w")
        self.addCleanup(self.lock.close)
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        tmux_socket = base / "tmux"
        PrivateTmux(self, socket=tmux_socket)
        tmux = interactive.Tmux(tmux_binary, socket_path=tmux_socket)
        self.runner._lane_tmux_socket = tmux_socket
        self.runner._tmux = tmux
        protected = [state, base]
        controls = [tmux_socket, self.settings.ingress_socket, self.settings.executor_socket,
                    self.settings.readback_socket]
        self.runner._lane_write_policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile(
            protected, control_sockets=controls, unix_sockets=[self.settings.ingress_socket],
            runner_ingress=self.settings.ingress_socket), witness)
        self.neighbor_policy = lane_write_policy.LaneWritePolicy(
            lane_write_policy.profile(protected, control_sockets=controls), witness)
        native = self.root / "native.py"
        native.write_text(f"#!{sys.executable}\n" + PROBE + FAKE_HARNESS.replace(
            ' + f" [{prompt}]"', '').replace("def say(prompt):", "def say(prompt):\n    isolated_probes()"))
        native.chmod(0o700)
        self.agent.env.update(FAKE_ROOT=str(self.root), FAKE_KIND="claude", FAKE_REPLY="turn done",
                              HOME=str(self.root), CLAUDE_CONFIG_DIR=str(self.root / "claude-config"))
        self.agent.inline_env = dict(self.agent.env)
        self.agent.declared_env = dict(self.agent.env)
        self.runner.adapter = self.runner._launch(ClaudeAdapter(str(native)))
        self.requests = []
        self.connections = []
        self.stub_errors = []
        self._start_stub()

    def _start_stub(self):
        stopped = threading.Event()
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(str(self.settings.executor_socket))
        listener.listen()
        listener.settimeout(.1)

        def run():
            with listener:
                while not stopped.is_set():
                    try:
                        connection, _ = listener.accept()
                    except TimeoutError:
                        continue
                    with connection:
                        self.connections.append(connection)
                        try:
                            owner = isolated_operation.supervisor_peer(
                                connection, self.settings.readback_socket, os.geteuid())
                            request = isolated_operation._read_frame(connection, 4096, time.monotonic() + 2)
                            self.requests.append((request, owner))
                            connection.sendall(b'{"synthetic":true}\n')
                        except (OSError, ValueError, artifact_peer.Denied) as exc:
                            self.stub_errors.append(exc)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(stopped.set)

    def start_service(self, settings=None):
        stopped = threading.Event()
        self.service = isolated_operation.Service(
            settings or self.settings, self.runner.store.path, Path(self.lock.name), self.lock.fileno(),
            [self.agent.name, "neighbor"], stopped)
        thread = self.service.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(stopped.set)
        self.runner.isolated_operation = self.service
        return stopped, thread

    def start_pane(self, settings=None):
        stopped, thread = self.start_service(settings)
        self.runner.tick()
        running = self.runner.store.by_state(self.agent.name, ("running",))
        self.assertEqual(len(running), 1)
        self.attempt = running[0]
        self.assertEqual(len(self.service.bindings._snapshot()), 1)
        return stopped, thread

    def probe(self, payload='{"version":1,"operation":"keep-list"}\n', *, outside=False, target=None):
        index = self.command_index
        self.command_index += 1
        pending = self.commands / "pending"
        pending.write_text(json.dumps([str(target or self.settings.ingress_socket), payload, outside]))
        pending.rename(self.commands / str(index))
        output = self.commands / f"{index}.reply"
        deadline = time.monotonic() + 10
        while not output.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertTrue(output.exists(), "interactive pane did not return a probe result")
        return json.loads(output.read_text())

    def assert_refused(self, result, reason):
        self.assertEqual(result, {"version": 1, "ok": False, "error": reason})

    def test_live_pane_consumes_once_and_registry_survives_supervisor_restart(self):
        stopped, thread = self.start_pane()
        result = self.probe()
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result["executor_reply"], {"synthetic": True})
        self.assertEqual(uuid.UUID(result["run_id"]).version, 4)
        self.assertEqual(len(self.requests), 1)
        request, owner = self.requests[0]
        self.assertEqual(request, {
            "version": 1, "run_id": result["run_id"], "grant_id": self.settings.grant_id,
            "lane": self.agent.name, "agent_id": AGENT, "operation": "keep-list",
            "attempt": self.attempt.id, "turn": self.attempt.turns,
            "checkout_generation": self.attempt.checkout["generation"],
            "expires_at_unix": request["expires_at_unix"],
        })
        self.assertGreater(request["expires_at_unix"], time.time())
        self.assertEqual(owner, {"version": 1, "ok": True, "operation": "runner-lock-readback-v1",
                                 "service_uid": os.geteuid(), "pid": os.getpid(),
                                 "start": precise_stamp(os.getpid())})
        record = json.loads(self.settings.identity_path.read_text())
        self.assertEqual(record["lock_ino"], os.fstat(self.lock.fileno()).st_ino)
        self.assertEqual(record["lock_dev"], os.fstat(self.lock.fileno()).st_dev)
        endpoint = self.settings.readback_socket.stat()
        self.assertEqual((stat.S_IMODE(endpoint.st_mode), endpoint.st_uid, endpoint.st_gid),
                         (0o660, os.geteuid(), os.getegid()))
        with sqlite3.connect(self.runner.store.path) as db:
            row = db.execute("SELECT run_id, attempt, operation FROM isolated_operation_grants").fetchall()
        self.assertEqual(row, [(result["run_id"], self.attempt.id, "keep-list")])
        self.assert_refused(self.probe(), "grant_exhausted")
        stopped.set()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertFalse(self.settings.identity_path.exists())
        self.assertFalse(self.settings.readback_socket.exists())
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        script = """
import errno
import fcntl, json, os, sys, threading
from pathlib import Path
from mesh_runner.isolated_operation import Service, Settings

raw = json.loads(sys.argv[1])
for field in ('ingress_socket', 'executor_socket', 'readback_socket'):
    raw[field] = Path(raw[field])
settings = Settings(**raw)
database, lock = map(Path, sys.argv[2:])
with lock.open('r+') as handle:
    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    stop = threading.Event()
    thread = Service(settings, database, lock, handle.fileno(), [settings.lane], stop).start()
    print(os.getpid(), flush=True)
    sys.stdin.read()
    stop.set()
    thread.join(3)
    assert not thread.is_alive()
"""
        argv = [sys.executable, "-c", script, json.dumps(asdict(self.settings), default=str),
                str(self.runner.store.path), self.lock.name]
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as restarted:
            try:
                ready, _, _ = select.select([restarted.stdout], [], [], 4)
                self.assertTrue(ready, "restarted supervisor did not publish its listener")
                self.assertEqual(restarted.stdout.readline().strip(), str(restarted.pid))
                self.assert_refused(self.probe(), "grant_exhausted")
            finally:
                restarted.communicate(input="", timeout=5)
        self.assertEqual(restarted.returncode, 0)
        self.assertEqual(len(self.connections), 1)
        self.assertEqual(len(self.requests), 1)

    def test_client_fields_and_other_operations_are_refused_before_executor(self):
        self.start_pane()
        self.assert_refused(self.probe('{"version":1,"operation":"keep-list","lane":"neighbor"}\n'),
                            "invalid_request")
        self.assert_refused(self.probe('{"version":true,"operation":"keep-list"}\n'), "invalid_request")
        self.assert_refused(self.probe('{"version":1,"operation":"keep-list","version":1}\n'), "invalid_request")
        self.assert_refused(self.probe('{"version":1,"operation":"keep-list"}\n{}\n'), "invalid_request")
        self.assert_refused(self.probe('{"version":1,"operation":"' + 'x' * 513 + '"}\n'), "invalid_request")
        self.assert_refused(self.probe('{"version":1,"operation":"keep-write"}\n'), "operation_not_allowed")
        self.assertEqual(self.connections, [])
        self.assertTrue(self.probe().get("ok"))

    def test_cwd_then_inactive_attempt(self):
        self.start_pane()
        self.assert_refused(self.probe(outside=True), "cwd_outside_checkout")
        self.assertTrue(self.runner.life.to_completed(self.attempt))
        try:
            self.assert_refused(self.probe(), "binding_inactive")
            self.assertEqual(self.connections, [])
        finally:
            self.runner._kill(self.attempt)

    def test_expired_attempt(self):
        self.start_pane()
        self.runner.store.update(self.attempt, checkout=self.attempt.checkout | {"expires_at": "2000-01-01T00:00:00Z"})
        self.assert_refused(self.probe(), "binding_inactive")
        self.assertEqual(self.connections, [])

    def test_executor_wrong_uid(self):
        self.check_executor_credentials(expected_executor_uid=os.geteuid() + 1)

    def test_executor_wrong_gid(self):
        groups = set(os.getgroups()) - {os.getegid()}
        if not groups:
            self.skipTest("requires a supplementary group for the readback directory")
        group = min(groups)
        os.chown(self.settings.readback_socket.parent, -1, group)
        self.check_executor_credentials(expected_executor_gid=group)

    def check_executor_credentials(self, **changes):
        self.start_pane(replace(self.settings, **changes))
        self.assert_refused(self.probe(), "executor_uid_mismatch")
        self.assert_refused(self.probe(), "grant_exhausted")
        self.assertEqual(len(self.connections), 1)
        self.assertEqual(self.requests, [])
        self.assert_refused(self.readback(), "peer_denied")

    def test_wrong_live_mesh_identity(self):
        self.start_pane(replace(self.settings, agent_id="5e096cf4-a8f5-4e65-a301-079bfd70dbbb"))
        self.assert_refused(self.probe(), "lane_mismatch")
        self.assertEqual(self.connections, [])

    def test_seatbelt_blocks_neighbor_and_executor_socket(self):
        self.start_pane()
        for path in (self.settings.executor_socket, self.settings.readback_socket):
            result = self.probe(target=path)
            self.assertIn(result.get("errno"), (1, 13))
        script = ("import socket, sys; "
                  "s = socket.socket(socket.AF_UNIX); s.connect(sys.argv[1])")
        for path in (self.settings.ingress_socket, self.settings.executor_socket, self.settings.readback_socket):
            argv = [sys.executable, "-c", script, str(path)]
            neighbor = subprocess.run(self.neighbor_policy.command(argv), capture_output=True, timeout=4)
            self.assertNotEqual(neighbor.returncode, 0)
            self.assertIn(b"PermissionError", neighbor.stderr)
        self.assertEqual(self.connections, [])
        self.assertTrue(self.probe().get("ok"))

    def test_reverse_attestation_rejects_live_foreign_pid(self):
        self.start_service()
        script = ("import socket, sys; s = socket.socket(socket.AF_UNIX); s.settimeout(3); "
                  "s.connect(sys.argv[1]); s.sendall(b'{}\\n'); s.shutdown(socket.SHUT_WR); "
                  "assert s.recv(64) == b''")
        subprocess.run([sys.executable, "-c", script, str(self.settings.executor_socket)],
                       capture_output=True, check=True, timeout=4)
        self.assertEqual(self.requests, [])
        self.assertEqual([str(error) for error in self.stub_errors], ["peer_changed"])

    def test_reverse_attestation_rejects_transferred_lock(self):
        self.start_service()
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        with open(self.lock.name, "r+") as successor, socket.socket(socket.AF_UNIX) as egress:
            fcntl.flock(successor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            egress.settimeout(3)
            egress.connect(str(self.settings.executor_socket))
            egress.sendall(b'{}\n')
            egress.shutdown(socket.SHUT_WR)
            self.assertEqual(egress.recv(64), b"")
        self.assertEqual(self.requests, [])
        self.assertEqual([str(error) for error in self.stub_errors], ["peer_changed"])

    def test_reverse_attestation_requires_available_readback(self):
        self.start_pane()
        self.assert_refused(self.readback(b"{}\n"), "invalid_request")
        self.settings.readback_socket.unlink()
        self.assertTrue(self.settings.identity_path.exists())
        self.assert_refused(self.probe(), "unavailable")
        self.assertEqual(len(self.connections), 1)
        self.assertEqual(self.requests, [])
        self.assert_refused(self.probe(), "grant_exhausted")

    def test_readback_replaces_only_a_stale_socket_with_the_expected_permissions(self):
        path = self.settings.readback_socket
        with socket.socket(socket.AF_UNIX) as stale:
            stale.bind(str(path))
        path.chmod(0o600)
        with self.assertRaisesRegex(OSError, "socket path is occupied"):
            self.start_service()
        self.assertTrue(path.is_socket())
        self.assertFalse(self.settings.ingress_socket.exists())
        path.chmod(0o660)
        self.start_service()
        self.assertTrue(self.readback()["ok"])

    def readback(self, payload=b""):
        deadline = time.monotonic() + 2
        with socket.socket(socket.AF_UNIX) as peer:
            peer.settimeout(2)
            peer.connect(str(self.settings.readback_socket))
            if payload:
                peer.sendall(payload)
            try:
                peer.shutdown(socket.SHUT_WR)
            except OSError as exc:
                if exc.errno != errno.ENOTCONN:
                    raise
            return isolated_operation._read_frame(peer, 512, deadline)

    def test_service_refuses_to_publish_without_lock(self):
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        with self.assertRaisesRegex(launch_guard.GuardRefused, "singleton-not-held"):
            self.start_service()
        self.assertFalse(self.settings.identity_path.exists())
        self.assertFalse(self.settings.ingress_socket.exists())
        self.assertFalse(self.settings.readback_socket.exists())
