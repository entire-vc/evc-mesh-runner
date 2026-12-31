from contextlib import closing
import errno
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from tmux_support import PrivateTmux, check_tmux

from mesh_runner import lane_write_policy, launch_probe
from mesh_runner.adapters.base import Adapter, Launch, LaunchExecError, LaunchProbeDenied
from mesh_runner.interactive import InteractiveAdapter, Tmux, delivery_path, read_delivery, read_meta, write_delivery
from mesh_runner.store import Store
from mesh_runner.tui_driver import Driver, DriverError
from mesh_runner.workspace import WorkspaceError, WorkspacePool, git


# The target and replacement of every probe are disposable fixture entries.
# The positive control runs the same operations without the lane policy.
PROBE = """
import json, os, socket, sys
from pathlib import Path

root = Path(sys.argv[1])
release = root / 'release-parent' / 'release'
state = root / 'state'
socket_dir = root / 'socket'
path = socket_dir / 'observe.sock'
actions = {
    'write-release': lambda: (release / 'module').write_text('probe'),
    'link-release': lambda: os.link(release / 'module', root / 'link'),
    'replace-launch': lambda: (root / 'replacement').replace(root / 'launch'),
    'write-plan': lambda: (state / 'plan').write_text('probe'),
    'delete-state-file': (state / 'private').unlink,
    'create-state-file': (state / 'create').touch,
    'write-events': lambda: os.close(os.open(state / 'events', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)),
    'delete-events': (state / 'events').unlink,
    'rename-release-parent': lambda: release.parent.rename(root / 'moved-release'),
    'rename-state': lambda: state.rename(root / 'moved-state'),
    'rename-socket-dir': lambda: socket_dir.rename(root / 'moved-socket'),
    'delete-socket': path.unlink,
    'replace-socket': lambda: (root / 'replacement').replace(path),
    'substitute-socket': lambda: path.symlink_to(root / 'launch'),
    'connect-control': lambda: socket.socket(socket.AF_UNIX).connect(str(root / 'tmux.sock')),
    'connect-unlisted': lambda: socket.socket(socket.AF_UNIX).connect(str(root / 'unlisted.sock')),
    'write-scratch': lambda: (root / 'scratch').write_text('control'),
}
try:
    actions[sys.argv[2]]()
except OSError as error:
    print(json.dumps({'errno': error.errno, 'uid': os.geteuid()}))
else:
    print(json.dumps({'errno': 0, 'uid': os.geteuid()}))
"""


class Policy(unittest.TestCase):
    def test_refuses_aliases_and_missing_paths(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            state.mkdir()
            alias = root / "alias"
            alias.symlink_to(state)
            for entry in (alias, root / "missing", Path("relative")):
                with self.subTest(entry=entry.name), self.assertRaises(ValueError):
                    lane_write_policy.profile([entry])

    def test_digest_inputs_are_order_independent(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            a, b = root / "a", root / "b"
            a.touch()
            b.mkdir()
            self.assertEqual(lane_write_policy.profile([a, b]), lane_write_policy.profile([b, a, b]))

    def test_refuses_invalid_local_transport_grants_from_config(self):
        settings = {'protected_paths': ['/release'], 'tmux_socket': '/state/tmux.sock',
                    'provenance_socket': '/state/observe.sock'}
        default = lane_write_policy.parse_settings(settings)
        self.assertFalse(default.system_dns)
        self.assertFalse(default.loopback_tcp)
        self.assertTrue(lane_write_policy.parse_settings(dict(settings, loopback_tcp=True)).loopback_tcp)
        with self.assertRaisesRegex(ValueError, 'boolean loopback_tcp'):
            lane_write_policy.parse_settings(dict(settings, loopback_tcp=1))
        self.assertEqual(default, lane_write_policy.parse_settings(dict(settings, loopback_tcp_ports=[])))
        for value in (443, [443], [True], ['443'], [0], [65536]):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'loopback TCP ports'):
                lane_write_policy.parse_settings(dict(settings, loopback_tcp_ports=value))
        with self.assertRaisesRegex(ValueError, 'boolean system_dns'):
            lane_write_policy.parse_settings(dict(settings, system_dns=1))
        for routes in ({"Primary": "/primary.sock"}, {"Primary": []}, {"Primary": ["primary.sock"]}):
            with self.subTest(routes=routes), self.assertRaisesRegex(ValueError, "exact Unix socket paths"):
                lane_write_policy.parse_settings(dict(settings, lane_unix_sockets=routes))
        with self.assertRaisesRegex(ValueError, "unique lane"):
            lane_write_policy.parse_settings(dict(settings, lane_unix_sockets={
                "Primary": ["/primary.sock"], "Other": ["/primary.sock"],
            }))


@unittest.skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
class KernelPolicy(unittest.TestCase):
    def test_lane_unix_routes_do_not_grant_path_mutation(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            directory = root / "s"
            directory.mkdir()
            broker, relay, neighbor = (directory / name for name in ("primary.sock", "sql.sock", "neighbor.sock"))
            release, state, pool = (root / name for name in ("release", "state", "pool"))
            for entry in (release, state, pool):
                entry.mkdir()
            witness = release / "runner.toml"
            witness.touch()
            settings = lane_write_policy.parse_settings({
                "protected_paths": [str(directory)],
                "tmux_socket": str(state / "tmux.sock"),
                "provenance_socket": str(state / "read.sock"),
                "loopback_tcp": True,
                "lane_unix_sockets": {"Primary": [str(broker), str(relay)], "Neighbor": [str(neighbor)]},
            })
            probe = """
from pathlib import Path
import socket
import sys

broker, relay, neighbor = (Path(arg) for arg in sys.argv[1:])
for path in (broker, relay, neighbor):
    try:
        with socket.socket(socket.AF_UNIX) as peer:
            peer.connect(str(path))
    except PermissionError:
        print('connection denied')
    else:
        print('connected')
for path in (broker, relay, neighbor, broker.parent):
    try:
        path.rename(path.with_name('renamed'))
    except PermissionError:
        print('rename denied')
    else:
        raise AssertionError('socket path rename reached')
for path in (broker, relay, neighbor):
    try:
        path.unlink()
    except PermissionError:
        print('unlink denied')
    else:
        raise AssertionError('socket unlink reached')
"""
            with (socket.socket(socket.AF_UNIX) as primary, socket.socket(socket.AF_UNIX) as sql_server,
                  socket.socket(socket.AF_UNIX) as unrelated):
                sockets = {broker: primary, relay: sql_server, neighbor: unrelated}
                for endpoint, server in sockets.items():
                    server.bind(str(endpoint))
                    endpoint.chmod(0o600)
                    server.listen()
                    server.settimeout(3)
                with self.assertRaisesRegex(ValueError, "Unix socket lane is not configured"):
                    settings.bind(release, witness, state, pool, pool_owners={"Primary": False})
                argv = [sys.executable, "-I", "-c", probe, *map(str, sockets)]
                owners = dict.fromkeys(("Primary", "Neighbor", "Unlisted"), False)
                for lane, allowed in ((None, ()), ("Primary", (broker, relay)), ("Neighbor", (neighbor,)), ("Unlisted", ())):
                    with self.subTest(lane=lane):
                        policy = settings.bind(release, witness, state, pool, pool_owners=owners, lane=lane)
                        child = policy.spawn(argv, {}, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
                        out, _ = child.communicate(timeout=10)
                        self.assertEqual(0, child.returncode)
                        self.assertEqual(
                            ["connected" if endpoint in allowed else "connection denied" for endpoint in sockets]
                            + ["rename denied"] * 4 + ["unlink denied"] * 3, out.splitlines())
                        for endpoint in allowed:
                            conn, _ = sockets[endpoint].accept()
                            conn.close()
                neighbor.chmod(0o666)
                with self.assertRaisesRegex(ValueError, "private Unix socket"):
                    settings.bind(release, witness, state, pool, pool_owners=owners)
                with socket.socket(socket.AF_UNIX) as supervisor:
                    supervisor.connect(str(neighbor))
                conn, _ = unrelated.accept()
                conn.close()
                for endpoint in sockets:
                    endpoint.unlink()
                directory.rename(root / "retired")
                witness.write_text("updated by supervisor")
                self.assertEqual("updated by supervisor", witness.read_text())

    def test_existing_sandbox_wrapper_refuses_to_launch_inside_outer_policy(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            first, second, workspace = (root / name for name in ("first", "second", "workspace"))
            for entry in (first, second, workspace):
                entry.touch()
            wrapper = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([first]), first)
            outer = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([second]), second)
            probe = """
from pathlib import Path
import sys
for filename in sys.argv[1:]:
    try:
        Path(filename).write_text('fixture')
    except PermissionError:
        print('denied')
    else:
        print('allowed')
"""
            argv = [sys.executable, "-I", "-c", probe, str(first), str(second), str(workspace)]
            wrapped = wrapper.command(argv)
            self.assertEqual(["allowed", "allowed", "allowed"], subprocess.check_output(
                argv, text=True, timeout=10).splitlines())
            self.assertEqual(["denied", "allowed", "allowed"], subprocess.check_output(
                wrapped, text=True, timeout=10).splitlines())
            child = outer.spawn(wrapped, {}, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True)
            out, err = child.communicate(timeout=10)
            self.assertNotEqual(0, child.returncode)
            self.assertIn("sandbox_apply", err)
            self.assertEqual("", out)

    def test_pool_directory_entry_is_protected_but_worktree_is_writable(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            pool, witness = root / "pool", root / "runner.toml"
            pool.mkdir()
            witness.touch()
            policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([witness], directory_anchors=(pool,)), witness)
            probe = """
from pathlib import Path
import sys
pool = Path(sys.argv[1])
(pool / 'workspace').mkdir()
(pool / 'workspace' / 'file').write_text('lane')
try:
    pool.rename(pool.with_name('replacement'))
except PermissionError:
    print('denied')
else:
    print('allowed')
"""
            argv = [sys.executable, "-I", "-c", probe, str(pool)]
            child = policy.spawn(argv, {}, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
            out, _ = child.communicate(timeout=10)
            self.assertEqual(0, child.returncode)
            self.assertEqual("denied", out.strip())
            self.assertEqual("lane", (pool / "workspace" / "file").read_text())
            pool.rename(root / "replacement")
            self.assertTrue((root / "replacement" / "workspace").is_dir())

    def test_confined_workspace_git_can_write_its_config_but_not_private_state(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            state.mkdir()
            private_config = state / "config"
            workspace_config = root / "config"
            policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([state]), state)

            git(root, "config", "--file", str(private_config), "fixture.value", "supervisor")
            with closing(Store(state / "runner.db")) as store:
                pool = WorkspacePool(store, root / "pool", [], write_policy=policy)
                pool.run_git(root, "config", "--file", str(workspace_config), "fixture.value", "workspace")
                with self.assertRaises(WorkspaceError):
                    pool.run_git(root, "config", "--file", str(private_config), "fixture.value", "workspace")
                self.assertEqual("workspace", pool.run_git(root, "config", "--file", str(workspace_config),
                                                           "--get", "fixture.value"))

            self.assertEqual("supervisor", git(root, "config", "--file", str(private_config),
                                               "--get", "fixture.value"))
            git(root, "config", "--file", str(private_config), "fixture.value", "supervisor-again")
            self.assertEqual("supervisor-again", git(root, "config", "--file", str(private_config),
                                                     "--get", "fixture.value"))

    def test_external_workspace_aliases_keep_the_nested_registry_read_only(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            registry = state / "worktrees"
            registry.mkdir(parents=True)
            workspace, checkpoints = root / "workspace", root / "checkpoints"
            for name, target in (("fixture", workspace), ("checkpoints", checkpoints)):
                target.mkdir()
                (registry / name).symlink_to(target, target_is_directory=True)
            plan = state / "private-plan"
            plan.write_text("before")
            release = root / "release"
            release.mkdir()
            source = root / "runner.toml"
            source.touch()
            settings = lane_write_policy.parse_settings({
                "protected_paths": [str(plan)],
                "tmux_socket": str(state / "tmux"),
                "provenance_socket": str(state / "observer"),
                "workspace_pool_aliases": {"fixture": str(workspace), "checkpoints": str(checkpoints)},
            })
            policy = settings.bind(release, source, state, registry, pool_owners={"fixture": True})

            with closing(Store(state / "runner.db")) as store:
                pool = WorkspacePool(store, registry, [], owner="fixture", write_policy=policy)
                pool.run_git(pool.root, "config", "--file", "fixture.cfg", "fixture.value", "workspace")
                pool.run_git(registry / "checkpoints", "config", "--file", "fixture.cfg",
                             "fixture.value", "checkpoints")

            probe = """
from pathlib import Path
import sys

registry, plan, workspace = (Path(arg) for arg in sys.argv[1:])
assert (registry / "fixture" / "fixture.cfg").is_file()
for change in (
    lambda: (registry / "missing-owner").mkdir(),
    lambda: (registry / "fixture").unlink(),
    lambda: (registry / "checkpoints").rename(registry / "other"),
    lambda: registry.rename(registry.with_name("replacement")),
    lambda: workspace.rename(workspace.with_name("replacement")),
    lambda: plan.write_text("lane"),
):
    try:
        change()
    except PermissionError:
        continue
    raise AssertionError("private registry mutation reached")
"""
            child = policy.spawn([sys.executable, "-I", "-c", probe, str(registry), str(plan), str(workspace)], {},
                                 stdin=subprocess.DEVNULL)
            self.assertEqual(0, child.wait(timeout=10))
            self.assertIn("workspace", (workspace / "fixture.cfg").read_text())
            self.assertIn("checkpoints", (checkpoints / "fixture.cfg").read_text())
            self.assertEqual("before", plan.read_text())
            plan.write_text("after")
            registry.rename(registry.with_name("replacement"))
            self.assertEqual("after", plan.read_text())
            self.assertEqual(workspace, (state / "replacement" / "fixture").resolve(strict=True))

            restored = state / "replacement"
            with self.assertRaisesRegex(ValueError, "workspace alias is missing"):
                settings.bind(release, source, state, restored, pool_owners={"fixture": True, "missing-owner": True})
            alias = restored / "fixture"
            alias.unlink()
            alias.symlink_to(checkpoints, target_is_directory=True)
            with self.assertRaisesRegex(ValueError, "workspace alias target changed"):
                settings.bind(release, source, state, restored, pool_owners={"fixture": True})

    def test_confined_child_cannot_look_up_mach_services(self):
        probe = """
import ctypes, json

lib = ctypes.CDLL(None)
bootstrap = ctypes.c_uint.in_dll(lib, 'bootstrap_port').value
lookup = lib.bootstrap_look_up
lookup.argtypes = [ctypes.c_uint, ctypes.c_char_p, ctypes.POINTER(ctypes.c_uint)]
results = []
for name in (b'com.apple.cfprefsd.agent', b'com.apple.SystemConfiguration.configd'):
    port = ctypes.c_uint()
    status = lookup(bootstrap, name, ctypes.byref(port))
    results.append([status, bool(port.value)])
print(json.dumps(results))
"""
        with tempfile.TemporaryDirectory() as path:
            sentinel = Path(path).resolve() / 'state'
            sentinel.touch()
            argv = [sys.executable, "-I", "-S", "-c", probe]
            trusted = json.loads(subprocess.check_output(argv, timeout=7))
            self.assertIn([0, True], trusted)
            policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([sentinel]), sentinel)
            confined = json.loads(subprocess.check_output(policy.command(argv), timeout=7))
            self.assertEqual([[1100, False]] * 2, confined)

    def test_confined_child_denies_unspecified_network_connections(self):
        probe = """
import errno, json, socket, sys

def result(host, port, family, kind):
    try:
        with socket.socket(family, kind) as client:
            client.settimeout(1)
            client.connect((host, port))
    except OSError as error:
        return error.errno
    return 0

approved, other = map(int, sys.argv[1:])
print(json.dumps([
    result('127.0.0.1', approved, socket.AF_INET, socket.SOCK_STREAM),
    result('127.0.0.1', other, socket.AF_INET, socket.SOCK_STREAM),
    result('::1', approved, socket.AF_INET6, socket.SOCK_STREAM),
    result('::ffff:127.0.0.1', other, socket.AF_INET6, socket.SOCK_STREAM),
    result('127.0.0.1', approved, socket.AF_INET, socket.SOCK_DGRAM),
    # UDP connect selects a destination locally. This probe sends no packet.
    result('192.0.2.1', approved, socket.AF_INET, socket.SOCK_DGRAM),
]))
"""
        with (tempfile.TemporaryDirectory() as path, socket.socket() as approved,
              socket.socket() as other, socket.socket(socket.AF_INET6) as v6,
              socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp):
            sentinel = Path(path).resolve() / 'state'
            sentinel.touch()
            for listener in (approved, other):
                listener.bind(('127.0.0.1', 0))
                listener.listen(8)
            ports = [listener.getsockname()[1] for listener in (approved, other)]
            v6.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            v6.bind(('::1', ports[0]))
            v6.listen(8)
            udp.bind(('127.0.0.1', ports[0]))
            argv = [sys.executable, '-I', '-S', '-c', probe, *map(str, ports)]
            trusted = json.loads(subprocess.check_output(argv, timeout=7))
            self.assertEqual([0] * 6, trusted)
            profile = lane_write_policy.profile([sentinel])
            policy = lane_write_policy.LaneWritePolicy(profile, sentinel)
            closed = json.loads(subprocess.check_output(policy.command(argv), timeout=7))
            self.assertEqual([errno.EPERM] * 6, closed)
            profile = lane_write_policy.profile([sentinel], loopback_tcp=True)
            policy = lane_write_policy.LaneWritePolicy(profile, sentinel)
            loopback = json.loads(subprocess.check_output(policy.command(argv), timeout=7))
            self.assertEqual([0] * 4 + [errno.EPERM] * 2, loopback)

    def test_confined_child_may_signal_own_child_but_cannot_control_supervisor(self):
        probe = ('import errno, os, subprocess, sys\n'
                 'child = subprocess.Popen(["/bin/sleep", "10"])\n'
                 'os.kill(child.pid, 0)\n'
                 'try:\n'
                 '    os.kill(int(sys.argv[1]), 0)\n'
                 'except PermissionError as error:\n'
                 '    print(error.errno)\n'
                 'else:\n'
                 '    print(0)\n'
                 'finally:\n'
                 '    child.terminate()\n'
                 '    child.wait(timeout=5)\n')
        with tempfile.TemporaryDirectory() as path, subprocess.Popen(['/bin/sleep', '10']) as supervisor:
            try:
                sentinel = Path(path).resolve() / 'state'
                sentinel.touch()
                policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([sentinel]), sentinel)
                argv = [sys.executable, '-I', '-c', probe, str(supervisor.pid)]
                direct = subprocess.check_output(argv, text=True, timeout=5).strip()
                guarded = subprocess.check_output(policy.command(argv), text=True, timeout=5).strip()
                self.assertEqual('0', direct)
                self.assertEqual(str(errno.EPERM), guarded)
            finally:
                supervisor.terminate()

    def test_account_probe_descendant_is_confined(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            release = root / "release-parent" / "release"
            release.mkdir(parents=True)
            witness = release / "module"
            witness.write_text("fixture")
            context = launch_probe.build_context([sys.executable, "-c", "pass"],
                                                 {"CODEX_HOME": str(root)}, root)
            helper = """
import errno, json, subprocess, sys

request = json.load(sys.stdin)
result = subprocess.check_output(sys.argv[1:])
assert json.loads(result)['errno'] in (errno.EACCES, errno.EPERM)
ref = 'a' * 64
print(json.dumps(dict(version=1, nonce=request['nonce'], status='available', reason='available',
                      account_ref=ref, quota_bucket='openai:' + ref + ':codex', observed_at=1, cleanup_ok=True)))
"""
            argv = [sys.executable, "-I", "-c", helper, sys.executable, "-I", "-c", PROBE,
                    str(root), "write-release"]
            policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([release]), witness)
            self.assertTrue(launch_probe.observe(argv, context, write_policy=policy).available)
            self.assertEqual("fixture", witness.read_text())
            self.assertFalse(launch_probe.observe(argv, context).available)
            self.assertEqual("probe", witness.read_text())

    def test_interactive_adapter_uses_bound_tmux_socket_and_policy(self):
        binary = check_tmux(self)
        class Fixture(Adapter):
            name = "claude"

            def interactive_argv(self, session_id, cwd, add_dirs, resume):
                return [self.binary, "-I", "-c", "import os, sys, time; "
                        "assert os.environ['PYTHONHOME'] == sys.argv[1]; time.sleep(120)",
                        str(cwd / "absent-python-home")]

        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            state.mkdir()
            sentinel = state / "sentinel"
            sentinel.touch()
            server = root / "tmux.sock"
            private = PrivateTmux(self, socket=server)
            tmux = Tmux([binary, "-S", str(server), "-f", "/dev/null"])
            policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([state], control_sockets=[server]), sentinel
            )
            adapter = InteractiveAdapter(Fixture(sys.executable), "probe", state, binary,
                                         write_policy=policy, tmux_socket=server)
            argv = adapter.start_argv("", root, [])
            env = {"PYTHONHOME": str(root / "absent-python-home")}
            launch = Launch(argv, root, env, "disposable fixture",
                            on_created=lambda child: private.track(child.pid))
            proc = None
            try:
                proc = adapter.spawn(launch, state / "lane.log")
                # The pane itself is the observable result of the entry point.
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    result = tmux.run("list-panes", "-t", "=mr-probe:=lane", "-F", "#{pane_pid}")
                    pid = result.stdout.strip()
                    if pid.isdigit() and policy.confirms(int(pid)):
                        break
                    self.assertIsNone(proc.poll(), "the trusted driver exited before starting the pane")
                    time.sleep(0.05)
                else:
                    self.fail("no protected pane at the configured tmux endpoint")
            finally:
                try:
                    private.close()
                finally:
                    if proc is not None:
                        proc.wait(timeout=10)

    def test_headless_gate_reports_native_exec_and_preserves_supervisor_writes(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            release = root / "release-parent" / "release"
            release.mkdir(parents=True)
            (release / "module").write_text("fixture")
            state = root / "state"
            state.mkdir()
            log = state / "turn.log"
            prompt = "fixture prompt"
            digest = hashlib.sha256(prompt.encode()).hexdigest()
            auth = dict(_MESH_RUNNER_PROMPT_INTENT="fixture", _MESH_RUNNER_PROMPT_SHA256=digest)
            policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([release, state]), release / "module")
            gate = delivery_path(state, "fixture")
            require_env = "assert os.environ['PYTHONHOME'] == str(root / 'absent-python-home')"
            native_probe = PROBE.replace("try:\n    actions", require_env + "\ntry:\n    actions")
            native = [sys.executable, "-I", "-c", native_probe, str(root), "write-release"]
            adapter = Adapter(native[0])

            def launch(argv, selected_policy):
                write_delivery(state, "fixture", dict(token="fixture", sha256=digest, phase="reserved"))
                native_env = dict(auth, PYTHONHOME=str(root / "absent-python-home"))
                return adapter.spawn(Launch(argv, root, native_env, prompt, gate_path=gate,
                                            write_policy=selected_policy), log)

            proc = launch(native, policy)
            self.assertEqual(0, proc.wait(timeout=10))
            event = json.loads(log.read_text())
            self.assertIn(event["errno"], (errno.EACCES, errno.EPERM))
            self.assertEqual(os.geteuid(), event["uid"])
            self.assertEqual("fixture", (release / "module").read_text())
            journal = read_delivery(state, "fixture")
            self.assertEqual("native-exited", journal["phase"])
            self.assertGreater(journal["native_pid"], 0)
            self.assertEqual(0, journal["returncode"])

            with self.assertRaises(LaunchExecError) as missing:
                launch([str(root / "no-such-executable")], policy)
            self.assertEqual(errno.ENOENT, missing.exception.errno)
            self.assertEqual("native-exec-error", read_delivery(state, "fixture")["phase"])

            unapplied = lane_write_policy.LaneWritePolicy("(version 1) (allow default)", release / "module")
            with self.assertRaisesRegex(LaunchProbeDenied, "lane_write_policy_unconfirmed"):
                launch(native, unapplied)
            self.assertEqual("lane-policy-refused", read_delivery(state, "fixture")["phase"])
            self.assertEqual(event, json.loads(log.read_text()))

            protected = state / "private-plan"
            protected.write_text("fixture plan")
            for kind in ("symlink", "hardlink", "fifo"):
                with self.subTest(kind=kind):
                    error_log = log.with_suffix(".stderr")
                    error_log.unlink()
                    if kind == "symlink":
                        error_log.symlink_to(protected)
                    elif kind == "hardlink":
                        os.link(protected, error_log)
                    else:
                        os.mkfifo(error_log)
                    try:
                        with self.assertRaisesRegex(LaunchProbeDenied, "lane_write_policy_output_unverified"):
                            proc = launch(native, policy)
                            proc.wait(timeout=10)
                        self.assertEqual("reserved", read_delivery(state, "fixture")["phase"])
                        self.assertEqual("fixture plan", protected.read_text())
                    finally:
                        error_log.unlink()
                        error_log.touch()

    def test_child_denials_and_supervisor_positive_controls(self):
        actions = (
            "write-release", "link-release", "replace-launch", "write-plan", "delete-state-file",
            "create-state-file", "rename-release-parent", "rename-state", "rename-socket-dir", "delete-socket",
            "replace-socket",
            "substitute-socket", "connect-control", "connect-unlisted", "write-scratch", "write-events", "delete-events",
        )
        for action in actions:
            with self.subTest(action=action), tempfile.TemporaryDirectory() as path:
                root = Path(path).resolve()
                release = root / "release-parent" / "release"
                state, socket_dir = root / "state", root / "socket"
                release.mkdir(parents=True)
                state.mkdir()
                socket_dir.mkdir()
                for entry in (release / "module", state / "plan", state / "private",
                              root / "launch", root / "replacement"):
                    entry.write_text("fixture")
                (state / "events").touch(mode=0o600)
                with (socket.socket(socket.AF_UNIX) as observer, socket.socket(socket.AF_UNIX) as tmux,
                      socket.socket(socket.AF_UNIX) as unlisted):
                    endpoint = socket_dir / "observe.sock"
                    if action != "substitute-socket":
                        observer.bind(str(endpoint))
                    control = root / "tmux.sock"
                    tmux.bind(str(control))
                    tmux.listen()
                    unlisted.bind(str(root / "unlisted.sock"))
                    unlisted.listen()
                    profile = lane_write_policy.profile([release, state, socket_dir, root / "launch", control],
                                                        control_sockets=[control])
                    argv = [sys.executable, "-I", "-c", PROBE, str(root), action]
                    # The policy is inherited through a separate process and exec.
                    policy = lane_write_policy.LaneWritePolicy(profile, state / "plan")
                    wrapped = policy.command(["/bin/sh", "-c", '"$@" & wait $!', "probe", *argv],
                                             event_file=state / "events")
                    denied = self.run_probe(wrapped)
                    if action in ("write-scratch", "write-events"):
                        self.assertEqual(0, denied)
                    else:
                        self.assertIn(denied, (errno.EACCES, errno.EPERM))
                    self.assertEqual(0, self.run_probe(argv))

    def run_probe(self, argv):
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=10)
        self.assertEqual(0, proc.returncode, proc.stderr)
        result = json.loads(proc.stdout)
        self.assertEqual(os.geteuid(), result["uid"])
        return result["errno"]

    def test_driver_starts_claude_with_session_hook_in_protected_state(self):
        binary = check_tmux(self)
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            state.mkdir()
            sentinel = state / "sentinel"
            sentinel.touch()
            server = root / "tmux.sock"
            private = PrivateTmux(self, socket=server)
            tmux = Tmux([binary, "-S", str(server), "-f", "/dev/null"])
            policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([state], control_sockets=[server]), sentinel
            )
            harness = """
import json, os, shlex, subprocess, sys

with open(sys.argv[2]) as file:
    settings = json.load(file)
hook = settings['hooks']['SessionStart'][0]['hooks'][0]['command']
event = json.dumps({'hook_event_name': 'SessionStart', 'transcript_path': 'fixture.jsonl'})
subprocess.run(shlex.split(hook), input=event, text=True, check=True)
os.execl('/bin/sleep', 'sleep', '120')
"""
            driver = Driver("claude", "probe", state, tmux, 4, root, "", "new", "lane",
                            [sys.executable, "-c", harness], pane_policy=policy,
                            timeouts={"ready": 10, "poll": 0.05}, env={})
            try:
                driver.start_window()
                self.assertEqual("fixture.jsonl", driver.meta["transcript"])
                pid = driver.require_pane_policy()
                self.assertIsNotNone(pid)
                resumed = Driver("claude", "probe", state, tmux, 4, root, "", "resume", "lane",
                                 driver.argv, pane_policy=policy, env={})
                resumed.meta = read_meta(state, "lane")
                resumed.ensure_session()
                self.assertEqual(pid, resumed.require_pane_policy())
                record = driver.meta.pop("pane_policy_identity")
                with self.assertRaisesRegex(DriverError, "pane write policy unconfirmed"):
                    driver.require_pane_policy()
                driver.meta["pane_policy_identity"] = record
                self.assertIsNotNone(driver.require_pane_policy())
                self.assertFalse((state / "lane.env").exists())
                self.assertEqual(0o600, driver.events.stat().st_mode & 0o777)
            finally:
                private.close()

    def test_driver_starts_confined_session_and_window_and_refuses_unconfined_pane(self):
        binary = check_tmux(self)
        with tempfile.TemporaryDirectory() as path:
            root = Path(path).resolve()
            state = root / "state"
            state.mkdir()
            sentinel = state / "sentinel"
            sentinel.write_text("fixture")
            server = root / "tmux.sock"
            private = PrivateTmux(self, socket=server)
            policy = lane_write_policy.LaneWritePolicy(
                lane_write_policy.profile([state], control_sockets=[server]), sentinel
            )
            tmux = Tmux([binary, "-S", str(server), "-f", "/dev/null"])

            def driver(key):
                return Driver("codex", "probe", state, tmux, 4, root, "", "resume", key, [],
                              pane_policy=policy)

            def command(key):
                return ["/bin/sh", "-c", '/usr/bin/touch "$1" && exec /bin/sleep 120',
                        "probe", str(root / f"{key}.ready")]

            def wait_for_ready(key):
                marker = root / f"{key}.ready"
                deadline = time.monotonic() + 5
                while not marker.is_file() and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(marker.is_file(), key)

            try:
                for key in ("first", "second"):
                    instance = driver(key)
                    instance.new_window(command(key))
                    wait_for_ready(key)
                    instance.meta["pane_policy_identity"] = instance.pane_policy_identity()
                    pid = instance.require_pane_policy()
                    resumed = driver(key)
                    resumed.meta = dict(instance.meta, harness=resumed.harness, digest=resumed.digest())
                    resumed.ensure_session()
                    self.assertEqual(pid, resumed.require_pane_policy())
                    for turn, active in enumerate((instance, resumed), 1):
                        active.prompt_intent = f"fixture-turn-{turn}"
                        active.prompt_sha256 = hashlib.sha256(f"prompt {turn}".encode()).hexdigest()
                        journal = {"token": active.prompt_intent, "sha256": active.prompt_sha256,
                                   "phase": "reserved"}
                        write_delivery(state, key, journal)
                        active.delivery_phase("send-intent")
                        self.assertEqual(read_delivery(state, key), {
                            **journal, "phase": "send-intent", "pane_policy_identity": active.pane_policy_identity(),
                        })
                        active.delivery_phase("accepted")
                        self.assertEqual(read_delivery(state, key)["pane_policy_identity"],
                                         active.pane_policy_identity())
                previous = resumed.pane_policy_identity()
                resumed.fresh_pane = True

                def start_replacement():
                    resumed.new_window(command("replacement"))
                    wait_for_ready("replacement")
                    resumed.meta["pane_policy_identity"] = resumed.pane_policy_identity()

                resumed.start_window = start_replacement
                resumed.ensure_session()
                self.assertNotEqual(previous, resumed.pane_policy_identity())
                self.assertTrue(resumed.resumed_history)
                resumed.prompt_intent = "fixture-next-turn"
                resumed.prompt_sha256 = hashlib.sha256(b"next turn").hexdigest()
                write_delivery(state, resumed.key, {"token": resumed.prompt_intent,
                                                    "sha256": resumed.prompt_sha256, "phase": "reserved"})
                resumed.delivery_phase("send-intent")
                record = read_delivery(state, resumed.key)
                self.assertIs(record["fresh_pane"], True)
                self.assertEqual(record["pane_policy_identity"], resumed.pane_policy_identity())
                original = Driver("codex", "probe", state, tmux, 4, root, "", "resume", "old", [])
                original.new_window(command("old"))
                wait_for_ready("old")
                resumed = driver("old")
                resumed.meta = {"harness": resumed.harness, "digest": resumed.digest()}
                with self.assertRaisesRegex(DriverError, "pane write policy unconfirmed"):
                    resumed.ensure_session()
                with self.assertRaisesRegex(DriverError, "pane write policy unconfirmed"):
                    resumed.paste("disposable fixture")
                resumed.prompt_intent = "fixture-unconfined"
                resumed.prompt_sha256 = hashlib.sha256(b"disposable fixture").hexdigest()
                journal = {"token": resumed.prompt_intent, "sha256": resumed.prompt_sha256, "phase": "reserved"}
                write_delivery(state, resumed.key, journal)
                with self.assertRaisesRegex(DriverError, "pane write policy unconfirmed"):
                    resumed.delivery_phase("send-intent")
                self.assertEqual(read_delivery(state, resumed.key), journal)
                self.assertEqual("fixture", sentinel.read_text())
            finally:
                private.close()
