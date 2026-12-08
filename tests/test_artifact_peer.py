"""Use the real headless Runner, Unix peer credentials, and leased worktrees on Darwin."""
import array
import datetime as dt
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace

from fakes import FakeAdapter, FakeMesh, task
from test_runner import Bench

from mesh_runner import artifact_peer


NATIVE = """
import os, socket, sys
sys.stdin.buffer.read()
os.chdir(sys.argv[1])
with socket.socket(socket.AF_UNIX) as client:
    client.connect(sys.argv[2])
    client.sendall(b'fixture')
    client.recv(1)
"""


class FixtureAdapter(FakeAdapter):
    def start_argv(self, session_id, cwd, add_dirs):
        return [sys.executable, "-c", NATIVE, str(self.outside or add_dirs[0]), str(self.broker)]


class LeaseMesh(FakeMesh):
    def checkout(self, *args, **kwargs):
        co = super().checkout(*args, **kwargs)
        co.expires_at = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5)).isoformat()
        return co


class SettingsTest(unittest.TestCase):
    def test_opt_in_and_explicit_headless_route(self):
        self.assertIsNone(artifact_peer.parse_settings(None, []))
        raw = {"socket": "/p/runner.sock", "broker_sockets": {"builder": "/p/broker.sock"}}
        with self.assertRaises(ValueError):
            artifact_peer.parse_settings(raw, [SimpleNamespace(name="builder", launch_mode="interactive")])
        config = artifact_peer.parse_settings(raw, [SimpleNamespace(name="builder", launch_mode="headless")])
        self.assertEqual(config.broker_sockets, {"builder": Path("/p/broker.sock")})


@unittest.skipUnless(sys.platform == "darwin", "Darwin kernel credentials")
class PeerFixture(Bench):
    def setUp(self):
        super().setUp()
        self.sockets = tempfile.TemporaryDirectory(prefix="peer-", dir="/private/tmp")
        self.addCleanup(self.sockets.cleanup)
        root = Path(self.sockets.name)
        self.endpoint = root / "runner"
        self.broker_paths = {"builder": root / "builder", "other": root / "other"}
        self.brokers = {}
        for lane, path in self.broker_paths.items():
            listener = socket.socket(socket.AF_UNIX)
            self.addCleanup(listener.close)
            listener.bind(str(path))
            listener.listen()
            listener.settimeout(4)
            self.brokers[lane] = listener
        self.agent.launch_mode = "headless"
        self.cfg.launch_mode = "headless"
        self.adapter = FixtureAdapter(self.adapter.script)
        self.card = task(1)
        self.mesh = LeaseMesh([self.card])
        self.runner = self.runner(self.mesh)
        self.stop = threading.Event()
        settings = artifact_peer.Settings(self.endpoint, self.broker_paths)
        self.producer = artifact_peer.Producer(settings, self.runner.store.path, self.stop)
        self.runner.artifact_peer = self.producer
        thread = self.producer.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(self.stop.set)

    def accept(self, broker):
        conn, _ = self.brokers[broker].accept()
        self.addCleanup(conn.close)
        conn.settimeout(2)
        self.assertEqual(conn.recv(7), b"fixture")
        return conn

    def start(self, broker="builder", outside=None):
        self.adapter.broker = self.broker_paths[broker]
        self.adapter.outside = outside
        self.runner.tick()
        rows = self.runner.store.by_state("builder", ("running",))
        self.assertEqual(len(rows), 1)
        return rows[0], self.accept(broker)

    def query(self, conn):
        with socket.socket(socket.AF_UNIX) as channel:
            channel.settimeout(1)
            channel.connect(str(self.endpoint))
            channel.sendmsg([artifact_peer.REQUEST], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                                       array.array("i", [conn.fileno()]))])
            with channel.makefile("rb") as reader:
                return json.loads(reader.readline(artifact_peer.MAX_REPLY))

    def assert_denied(self, conn, reason):
        self.assertEqual(self.query(conn), {"version": 1, "ok": False, "error": reason})

    def assert_admitted(self, attempt, conn):
        root = Path(attempt.workspaces[0]).resolve(strict=True)
        dev, ino = artifact_peer.identity(root.stat())
        answer = self.query(conn)
        self.assertTrue(answer["ok"], answer)
        self.assertEqual(answer["lane"], "builder")
        self.assertEqual(answer["attempt"], attempt.id)
        self.assertEqual(answer["turn"], attempt.turns)
        self.assertEqual(answer["checkout_generation"], 1)
        self.assertEqual(answer["cwd"], str(root))
        self.assertEqual(answer["worktree"], {"path": str(root), "dev": str(dev), "ino": str(ino)})

    def test_own_lane_physical_checkout_then_ended(self):
        attempt, conn = self.start()
        self.assert_admitted(attempt, conn)
        self.runner.store.update(attempt, state="completed")
        self.assert_denied(conn, "binding_inactive")
        conn.shutdown(socket.SHUT_RDWR)
        self.runner.procs[attempt.id].wait(timeout=4)

    def test_review_lane_physical_checkout(self):
        self.agent.feed_review = True
        self.mesh.set_category(self.card["id"], "review")
        attempt, conn = self.start()
        self.assertEqual(attempt.mode, "review")
        self.assert_admitted(attempt, conn)
        self.runner.store.update(attempt, mode="work")
        self.assert_denied(conn, "binding_inactive")

    def test_cwd_outside_checkout(self):
        _, conn = self.start(outside=self.root)
        self.assert_denied(conn, "cwd_outside_checkout")

    def test_wrong_broker_lane(self):
        _, conn = self.start(broker="other")
        self.assert_denied(conn, "lane_mismatch")

    def test_owned_checkout_alone_does_not_bind_an_unregistered_peer(self):
        attempt, conn = self.start()
        self.assertTrue(self.query(conn)["ok"])
        proc = subprocess.Popen([sys.executable, "-c", NATIVE, attempt.workspaces[0],
                                 str(self.broker_paths["builder"])], stdin=subprocess.DEVNULL)
        try:
            unrelated = self.accept("builder")
            self.assert_denied(unrelated, "binding_missing")
            unrelated.shutdown(socket.SHUT_RDWR)
            proc.wait(timeout=4)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=4)

    def test_checkout_change_and_release_fail_closed(self):
        attempt, conn = self.start()
        checkout = attempt.checkout
        self.assertTrue(self.query(conn)["ok"])
        self.runner.store.update(attempt, checkout={**checkout, "generation": 2})
        self.assert_denied(conn, "binding_inactive")
        self.runner.store.update(attempt, checkout=checkout)
        self.assertTrue(self.query(conn)["ok"])
        self.runner._release_checkout(attempt)
        self.assert_denied(conn, "binding_missing")

    def test_expired_checkout_and_changed_slot_fail_closed(self):
        attempt, conn = self.start()
        checkout = attempt.checkout
        self.assertTrue(self.query(conn)["ok"])
        self.runner.store.update(attempt, checkout={**checkout, "expires_at": "2000-01-01T00:00:00Z"})
        self.assert_denied(conn, "binding_inactive")
        self.runner.store.update(attempt, checkout=checkout)
        self.runner.store.db.execute("UPDATE slots SET updated_at='reissued' WHERE attempt=?", (attempt.id,))
        self.assert_denied(conn, "binding_inactive")

    def test_ambiguous_leased_physical_roots(self):
        attempt, conn = self.start()
        self.assertTrue(self.query(conn)["ok"])
        recorded = attempt.workspaces[0]
        path = Path(recorded).resolve(strict=True)
        alias = path.with_name("fixture-alias")
        alias.symlink_to(path, target_is_directory=True)
        self.runner.store.update(attempt, workspaces=[recorded, str(alias)])
        self.runner.store.db.execute(
            "INSERT INTO slots(path, pool, attempt, state, updated_at) VALUES (?, ?, ?, ?, ?)",
            (str(alias), "builder/app", attempt.id, "leased", "fixture"),
        )
        self.producer.register(attempt, [str(path), str(path)])
        self.assert_denied(conn, "binding_ambiguous")

    def test_host_files_and_query_socket_can_be_protected_from_same_uid(self):
        sentinel = self.endpoint.parent / "sentinel"
        sentinel.touch()
        cmd = [sys.executable, "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).write_text('fixture')",
               str(sentinel)]
        subprocess.run(cmd, check=True, timeout=4)
        profile = f'(version 1)(allow default)(deny file-write* (subpath "{sentinel.parent}"))'
        denied = subprocess.run(["/usr/bin/sandbox-exec", "-p", profile, *cmd], capture_output=True, timeout=4)
        self.assertNotEqual(denied.returncode, 0)
        self.assertIn(b"PermissionError", denied.stderr)
        connect = [sys.executable, "-c",
                   "import socket,sys; s=socket.socket(socket.AF_UNIX); s.connect(sys.argv[1])",
                   str(self.endpoint)]
        subprocess.run(connect, check=True, timeout=4)
        profile = f'(version 1)(allow default)(deny network-outbound (remote unix-socket (literal "{self.endpoint}")))'
        denied = subprocess.run(["/usr/bin/sandbox-exec", "-p", profile, *connect], capture_output=True, timeout=4)
        self.assertNotEqual(denied.returncode, 0)
        self.assertIn(b"PermissionError", denied.stderr)
