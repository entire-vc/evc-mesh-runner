"""Exercise Runner admission against Darwin Unix peers and leased worktrees."""
import array
import datetime as dt
import hashlib
import json
import os
import shlex
import socket
import subprocess
import sys
import tempfile
import threading
import tomllib
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fakes import FakeAdapter, FakeMesh, task
from test_interactive import FAKE_HARNESS
from test_runner import Bench
from tmux_support import PrivateTmux, check_tmux

from mesh_runner import artifact_peer, headless_enrollment, interactive, lane_write_policy
from mesh_runner.adapters.claude import ClaudeAdapter
from mesh_runner.runner import make_alt_adapter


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
            artifact_peer.parse_settings(raw, [{"name": "builder", "launch_mode": "interactive"}])
        config = artifact_peer.parse_settings(raw, [{"name": "builder", "launch_mode": "headless"}])
        self.assertEqual(config.broker_sockets, {"builder": Path("/p/broker.sock")})

    def test_guarded_task_route_enrolls_only_codex(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            config = root / "runner.toml"
            wrapper = root / "headless-codex"
            wrapper.write_bytes(b"#!/bin/sh\nexit 0\n")
            wrapper.chmod(0o700)
            pin = {"path": str(wrapper), "sha256": hashlib.sha256(wrapper.read_bytes()).hexdigest(),
                   "confinement": "supervisor"}
            pins = config.with_name(config.name + headless_enrollment.PINS_SUFFIX)
            pins.write_text(json.dumps({"builder": {"routes": {"codex": pin}}}))
            raw = f"""
[runner.lane_write_boundary]
[runner.artifact_peer_admission.broker_sockets]
builder = "/private/var/run/builder.sock"
[runner.artifact_peer_admission.headless_task_routes.builder]
binary = {json.dumps(str(wrapper))}
task_ids = ["00000000-0000-4000-8000-000000000001"]
[[agents]]
name = "builder"
harness = "claude"
launch_mode = "interactive"
[agents.alt.codex]
binary = "/usr/bin/true"
[agents.alt.agy]
[agents.alt.kimi]
[agents.alt.pi]
""".encode()
            self.assertEqual(headless_enrollment.verify_enrollment(raw, config),
                             (hashlib.sha256(raw).hexdigest(), {"builder": {"codex": pin}}))
            with self.assertRaisesRegex(ValueError, "headless-task-route-invalid"):
                headless_enrollment.verify_enrollment(raw.replace(b"[runner.lane_write_boundary]", b""), config)
            wrapper.write_bytes(b"#!/bin/sh\nexit 1\n")
            with self.assertRaisesRegex(ValueError, "headless-wrapper-mismatch"):
                headless_enrollment.verify_enrollment(raw, config)

    def test_snapshot_executes_verified_bytes_after_source_replacement(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            source = root / "wrapper"
            source.write_bytes(b"#!/bin/sh\nprintf '%s\\n' approved\n")
            source.chmod(0o700)
            handoff = json.dumps([0, {"path": str(source),
                                     "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}])
            with headless_enrollment.snapshot_argv([str(source)], handoff, root) as argv:
                replaced = source.with_suffix(".replacement")
                replaced.write_bytes(b"#!/bin/sh\nprintf '%s\\n' unapproved\n")
                replaced.chmod(0o700)
                replaced.replace(source)
                actual = subprocess.check_output(argv, text=True, timeout=5)
                self.assertEqual(actual, "approved\n")
            self.assertFalse(Path(argv[0]).exists())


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

    def test_interactive_tick_registers_the_live_pane(self):
        tmux_binary = check_tmux(self)
        state = self.cfg.state_dir.resolve()
        tmux_socket = self.endpoint.parent / "tmux"
        PrivateTmux(self, socket=tmux_socket)
        tmux = interactive.Tmux(tmux_binary, socket_path=tmux_socket)
        broker = self.broker_paths["builder"]
        witness = state / "witness"
        witness.touch()
        self.cfg.tmux_binary = tmux_binary
        self.cfg.workspace_pool_root = self.root / "worktrees"
        self.runner.pool.root = self.cfg.workspace_pool_root / self.agent.name
        self.cfg.launch_mode = self.agent.launch_mode = self.runner.launch_mode = "interactive"
        self.cfg.artifact_peer_admission = self.producer.settings
        self.runner._lane_write_policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile(
            [state], control_sockets=[tmux_socket, broker], unix_sockets=[broker], loopback_tcp=True), witness)
        self.runner._lane_tmux_socket = tmux_socket
        self.runner._tmux = tmux
        listener = socket.create_server(('127.0.0.1', 0))
        self.addCleanup(listener.close)
        listener.settimeout(12)
        probe = '\n    '.join((
            'import socket',
            'worktree, = [args[i+1] for i, value in enumerate(args) if value == "--add-dir"]',
            'os.chdir(worktree)',
            f'with socket.create_connection({listener.getsockname()!r}, timeout=3) as local:',
            '    local.sendall(b"ready")',
            'with socket.socket(socket.AF_UNIX) as peer:',
            f'    peer.connect({str(broker)!r})',
            '    peer.sendall(b"fixture")',
            '    peer.recv(1)',
        ))
        native = self.root / "native.py"
        native.write_text(f"#!{sys.executable}\n" + FAKE_HARNESS.replace(
            ' + f" [{prompt}]"', '').replace("def say(prompt):", f"def say(prompt):\n    {probe}"))
        native.chmod(0o700)
        self.agent.env.update(FAKE_ROOT=str(self.root), FAKE_KIND="claude", FAKE_REPLY="turn done",
                              HOME=str(self.root), CLAUDE_CONFIG_DIR=str(self.root / "claude-config"))
        self.agent.inline_env = dict(self.agent.env)
        self.agent.declared_env = dict(self.agent.env)
        self.runner.adapter = self.runner._launch(ClaudeAdapter(str(native)))

        self.runner.tick()
        attempts = self.runner.store.by_state("builder", ("running",))
        self.assertEqual(len(attempts), 1)
        local, _ = listener.accept()
        with local, local.makefile('rb') as reader:
            local.settimeout(2)
            self.assertEqual(reader.read(5), b'ready')
        self.brokers["builder"].settimeout(12)
        conn = self.accept("builder")
        self.assert_admitted(attempts[0], conn)
        conn.sendall(b"1")

    def test_interactive_binds_only_current_pane_and_lease(self):
        tmux_binary = check_tmux(self)
        attempt, supervisor_child = self.start()
        root = self.endpoint.parent
        tmux_socket = root / "tmux"
        PrivateTmux(self, socket=tmux_socket)
        tmux = interactive.Tmux(tmux_binary, socket_path=tmux_socket)
        state = root / "state"
        state.mkdir(mode=0o700)
        witness = state / "witness"
        witness.touch()
        broker = self.broker_paths["builder"]
        policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile(
            [state], control_sockets=[tmux_socket, broker], unix_sockets=[broker]), witness)
        worktree = str(Path(attempt.workspaces[0]).resolve(strict=True))

        def start_pane(turn):
            delivery = artifact_peer.PaneDelivery(interactive.delivery_path(state, attempt.id),
                                                  str(turn), hashlib.sha256(str(turn).encode()).hexdigest(), policy)
            journal = {"token": delivery.token, "sha256": delivery.digest, "phase": "reserved"}
            interactive.write_delivery(state, attempt.id, journal)
            self.producer.register(attempt, [worktree], pane=delivery)
            peer = NATIVE.replace("sys.stdin.buffer.read()", "")
            command = policy.command(["/bin/sh", "-c", '"$@" & wait', "fixture", sys.executable,
                                      "-c", peer, worktree, str(broker)])
            name = f"turn-{turn}"
            if turn == 1:
                result = tmux.run("new-session", "-d", "-s", "fixture", "-n", name, *command)
            else:
                result = tmux.run("new-window", "-d", "-t", "fixture:", "-n", name, *command)
            self.assertEqual(result.returncode, 0, result.stderr)
            conn = self.accept("builder")
            pane = policy.pane_identity(tmux.run("list-panes", "-t", f"fixture:{name}", "-F",
                                                "#{pane_dead} #{pane_id} #{pane_pid}"))
            self.assertIsNotNone(pane)
            self.assert_denied(conn, "binding_missing")
            if turn == 1:
                self.assert_denied(supervisor_child, "binding_missing")
            interactive.write_delivery(state, attempt.id, {**journal, "phase": "send-intent",
                                       "pane_policy_identity": pane, "fresh_pane": True})
            return conn

        first = start_pane(1)
        self.assert_admitted(attempt, first)
        self.assertTrue(self.runner.store.update(attempt, turns=2))
        self.assert_denied(first, "binding_inactive")
        second = start_pane(2)
        self.assert_admitted(attempt, second)
        self.assert_denied(first, "binding_missing")
        self.assertTrue(self.runner.store.update(attempt, checkout={**attempt.checkout, "generation": 2}))
        self.assert_denied(second, "binding_inactive")

    def test_review_lane_physical_checkout(self):
        self.agent.feed_review = True
        self.mesh.set_category(self.card["id"], "review")
        attempt, conn = self.start()
        self.assertEqual(attempt.mode, "review")
        self.assert_admitted(attempt, conn)
        self.runner.store.update(attempt, mode="work")
        self.assert_denied(conn, "binding_inactive")

    def route_review(self, harness, *, outside=None, guarded=False, task_only=False):
        root = self.root.resolve()
        native = root / "review.py"
        native.write_text("""
import os, socket, sys

broker, outside, harness, witness, query, *args = sys.argv[1:]
if harness == "codex":
    assert "exec" in args
    sys.stdin.buffer.read()
    checkout = args[args.index("--add-dir") + 1]
else:
    prompt = next(arg.removeprefix("--prompt=") for arg in args if arg.startswith("--prompt="))
    checkout = next(line[4:] for line in prompt.splitlines() if line.startswith("  - /"))
os.chdir(outside or checkout)
if witness:
    try:
        with open(witness, "w"):
            pass
    except PermissionError:
        pass
    else:
        raise AssertionError("supervisor witness was writable")
    with socket.socket(socket.AF_UNIX) as probe:
        try:
            probe.connect(query)
        except PermissionError:
            pass
        else:
            raise AssertionError("private query socket was reachable")
with socket.socket(socket.AF_UNIX) as client:
    client.connect(broker)
    client.sendall(b"fixture")
    client.recv(1)
""")
        # This fixture protects the query socket and host files without using a live lane.
        sandbox = ('(version 1)(allow default)'
                   f'(deny network-outbound (remote unix-socket (literal "{self.endpoint}")))'
                   f'(deny file-write* (subpath "{self.endpoint.parent}"))'
                   f'(deny file-write* (subpath "{self.cfg.state_dir.resolve()}"))')
        wrapper = root / f"{harness}-wrapper"
        witness = ""
        if guarded:
            state = self.cfg.state_dir.resolve()
            pool = root / "worktrees"
            pool.mkdir(mode=0o700)
            self.cfg.workspace_pool_root = pool
            self.runner.pool.root = pool / self.agent.name
            witness = str(state / "witness")
            Path(witness).write_text("supervisor")
            broker = self.broker_paths["builder"]
            rules = lane_write_policy.profile([state, self.endpoint.parent],
                                              control_sockets=[broker, self.endpoint],
                                              directory_anchors=[pool], unix_sockets=[broker])
            self.runner._lane_write_policy = lane_write_policy.LaneWritePolicy(rules, Path(witness))
        argv = [sys.executable, str(native), str(self.broker_paths["builder"]), str(outside or ""),
                harness, witness, str(self.endpoint)]
        if not guarded:
            argv = ["/usr/bin/sandbox-exec", "-p", sandbox, *argv]
        wrapper.write_text("#!/bin/sh\nexec " + shlex.join(argv) + ' "$@"\n')
        wrapper.chmod(0o700)
        codex = wrapper if harness == "codex" else Path("/usr/bin/true")
        config = root / "runner.toml"
        raw = ('[runner.lane_write_boundary]\n' if guarded else '') + f"""
[runner.artifact_peer_admission.broker_sockets]
builder = {json.dumps(str(self.broker_paths["builder"]))}
[[agents]]
name = "builder"
harness = "codex"
launch_mode = "headless"
binary = {json.dumps(str(codex))}
"""
        routes = {"codex": codex}
        if task_only:
            raw = raw.replace('[[agents]]', f"""
[runner.artifact_peer_admission.headless_task_routes.builder]
binary = {json.dumps(str(wrapper))}
task_ids = [{json.dumps(self.card["id"])}]
[[agents]]""")
            raw = raw.replace('harness = "codex"', 'harness = "claude"')
            raw = raw.replace('launch_mode = "headless"', 'launch_mode = "interactive"')
            raw += '\n[agents.alt.codex]\nbinary = "/usr/bin/true"\n'
        if harness == "zcode":
            raw += f"""
[agents.alt.zcode]
binary = {json.dumps(str(wrapper))}
"""
            routes["zcode"] = wrapper
        pins = {h: {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                for h, path in routes.items()}
        if guarded:
            for pin in pins.values():
                pin["confinement"] = "supervisor"
        config.with_name(config.name + headless_enrollment.PINS_SUFFIX).write_text(
            json.dumps({"builder": {"routes": pins}}))
        _, self.cfg.headless_route_pins = headless_enrollment.verify_enrollment(raw.encode(), config)
        if task_only:
            parsed = tomllib.loads(raw)
            task_routes = headless_enrollment.parse_task_routes(
                parsed["runner"]["artifact_peer_admission"], parsed["agents"], guarded=True)
            self.cfg.artifact_peer_admission = replace(
                self.producer.settings, headless_lanes=frozenset({"builder"}), headless_task_routes=task_routes)
            self.agent.harness = "claude"
            self.agent.launch_mode = self.runner.launch_mode = "interactive"
            self.runner._lane_tmux_socket = self.cfg.state_dir / "tmux"
            self.runner.adapter = self.runner._launch(ClaudeAdapter("/usr/bin/true"))
            for name in ("agy", "codex", "kimi", "pi"):
                self.runner.alt_adapters[name] = self.runner._launch(
                    make_alt_adapter(name, {"binary": "/usr/bin/true", "profile": "fixture"}))
        else:
            self.agent.harness = "codex"
        if harness == "zcode":
            self.agent.env_command = [sys.executable, "-c", 'print("MESH_RUNNER_HARNESS=zcode")']
            self.agent.start_gate_command = [sys.executable, "-c", 'print("ORIGINAL_REVIEW_CROSS_FAMILY=glm")']
            self.runner.alt_adapters["zcode"] = make_alt_adapter("zcode", {"binary": str(wrapper)})
        elif not task_only:
            self.runner.adapter = make_alt_adapter("codex", {"binary": str(wrapper)})
        if not task_only:
            self.agent.feed_review = True
            self.mesh.set_category(self.card["id"], "review")
        return wrapper

    def test_pinned_cross_family_review_admits_own_checkout(self):
        self.route_review("zcode")
        self.runner.tick()
        [attempt] = self.runner.store.by_state("builder", ("running",))
        self.assertEqual((attempt.mode, attempt.harness), ("review", "zcode"))
        self.assert_admitted(attempt, self.accept("builder"))

    def assert_review_refuses_foreign_checkout(self, harness, *, guarded=False, task_only=False):
        foreign = self.root / "foreign-checkout"
        subprocess.run(["git", "-C", str(self.agent.repos[0].base), "worktree", "add",
                        "--detach", str(foreign)], check=True, capture_output=True, timeout=10)
        self.route_review(harness, outside=foreign, guarded=guarded, task_only=task_only)
        self.runner.tick()
        self.assert_denied(self.accept("builder"), "cwd_outside_checkout")

    def test_pinned_cross_family_review_refuses_foreign_checkout(self):
        self.assert_review_refuses_foreign_checkout("zcode")

    def test_guarded_pinned_zcode_admits_own_checkout(self):
        self.route_review("zcode", guarded=True)
        self.runner.tick()
        [attempt] = self.runner.store.by_state("builder", ("running",))
        self.assertEqual((attempt.mode, attempt.harness), ("review", "zcode"))
        self.assert_admitted(attempt, self.accept("builder"))
        self.assertEqual((self.cfg.state_dir / "witness").read_text(), "supervisor")

    def test_guarded_pinned_zcode_refuses_foreign_checkout(self):
        self.assert_review_refuses_foreign_checkout("zcode", guarded=True)

    def test_guarded_task_route_admits_only_current_checkout(self):
        wrapper = self.route_review("codex", guarded=True, task_only=True)
        for harness in ("claude", "agy", "codex", "kimi", "pi"):
            adapter = self.runner.task_adapter(harness, task(2)["id"])
            self.assertIs(adapter, self.runner.adapter_for(harness))
            if isinstance(adapter, interactive.InteractiveAdapter):
                self.assertFalse(adapter.fresh_pane)
        self.assertIsInstance(self.runner.adapter_for("codex"), interactive.InteractiveAdapter)
        self.runner.tick()
        [attempt] = self.runner.store.by_state("builder", ("running",))
        self.assertEqual((attempt.harness, attempt.wait["interactive_prompt_intent"]["kind"]), ("codex", "headless"))
        mode = next(json.loads(detail)["launch_mode"] for _, kind, detail in self.runner.store.events(attempt.id)
                    if kind == "launch")
        self.assertEqual(mode, "headless")
        events = [json.loads(row) for row in (self.cfg.state_dir / "events.jsonl").read_text().splitlines()]
        [receipt] = [row for row in events if row["kind"] == "headless_task_route"]
        self.assertEqual(receipt["profile"], "fixture")
        self.assertEqual(receipt["confinement"], "supervisor")
        self.assertEqual(receipt["wrapper_sha256"], hashlib.sha256(wrapper.read_bytes()).hexdigest())
        conn = self.accept("builder")
        self.assert_admitted(attempt, conn)
        self.runner.store.update(attempt, checkout={**attempt.checkout, "expires_at": "2000-01-01T00:00:00Z"})
        self.assert_denied(conn, "binding_inactive")
        self.runner.store.update(attempt, checkout={})
        self.assert_denied(conn, "binding_inactive")

    def test_guarded_task_route_refuses_foreign_checkout(self):
        self.assert_review_refuses_foreign_checkout("codex", guarded=True, task_only=True)

    def test_guarded_task_route_holds_without_pins(self):
        self.route_review("codex", guarded=True, task_only=True)
        self.cfg.headless_route_pins = {}
        self.runner.tick()
        self.assertFalse(self.runner.procs)
        self.assertFalse(self.producer._snapshot())

    def test_pinned_codex_review_admits_own_checkout(self):
        self.route_review("codex")
        self.runner.tick()
        [attempt] = self.runner.store.by_state("builder", ("running",))
        self.assertEqual((attempt.mode, attempt.harness), ("review", "codex"))
        self.assert_admitted(attempt, self.accept("builder"))

    def test_pinned_codex_review_refuses_foreign_checkout(self):
        self.assert_review_refuses_foreign_checkout("codex")

    def test_cross_family_review_refuses_drift_after_enrollment(self):
        wrapper = self.route_review("zcode")
        wrapper.write_text(wrapper.read_text() + "# drift\n")
        self.runner.tick()
        self.assertFalse(self.runner.procs)
        [attempt] = self.runner.store.by_state("builder", ("aborted",))
        self.assertIn("headless-wrapper-mismatch", attempt.note)

    def test_cross_family_review_refuses_wrapper_changed_during_registration(self):
        wrapper = self.route_review("zcode")
        marker = self.root / "unapproved-wrapper-ran"
        original_register = self.producer.register

        def register_and_replace(attempt, issued):
            original_register(attempt, issued)
            lines = wrapper.read_text().splitlines(keepends=True)
            replacement = wrapper.with_suffix(".replacement")
            replacement.write_text(lines[0] + f"/usr/bin/touch {shlex.quote(str(marker))}\n"
                                   + "".join(lines[1:]))
            replacement.chmod(0o700)
            replacement.replace(wrapper)

        self.producer.register = register_and_replace
        self.runner.tick()
        if self.runner.procs:
            self.accept("builder")
        self.assertFalse(marker.exists(), "unapproved wrapper bytes ran after peer registration")
        self.assertFalse(self.runner.procs)
        [attempt] = self.runner.store.by_state("builder", ("aborted",))
        self.assertIn("headless-wrapper-mismatch", attempt.note)

    def test_cwd_outside_checkout(self):
        _, conn = self.start(outside=self.root)
        self.assert_denied(conn, "cwd_outside_checkout")

    def test_wrong_broker_lane(self):
        _, conn = self.start(broker="other")
        self.assert_denied(conn, "lane_mismatch")

    def test_reused_launch_pid_does_not_bind(self):
        attempt, conn = self.start()
        self.assert_admitted(attempt, conn)
        [launch] = self.producer._snapshot()
        process_from_prior_pid_owner = replace(launch.process, unique=launch.process.unique + 1)
        stale = replace(launch, process=process_from_prior_pid_owner)
        with patch.object(self.producer, "_snapshot", return_value=(stale,)):
            self.assert_denied(conn, "binding_missing")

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
