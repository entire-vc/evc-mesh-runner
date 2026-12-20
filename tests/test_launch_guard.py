"""Guard checks using real SQLite, exec and inherited singletons."""
import fcntl
import hashlib
import importlib.util
import json
import os
import py_compile
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
import urllib.error
import urllib.request
import uuid
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fake_chat_mesh import FakeChatMesh
from mesh_runner import config_receipt, headless_enrollment, launch_guard as guard
from mesh_runner import supervisor_provenance as provenance
from mesh_runner.config import ConfigError, load
from mesh_runner.store import Store
from test_interactive import FAKE_HARNESS
from tmux_support import check_tmux

SOURCE = Path(guard.__file__).resolve().parents[2]


class LaunchGuard(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.release = self.root / 'release'
        shutil.copytree(SOURCE / 'src', self.release / 'src', ignore=shutil.ignore_patterns('__pycache__'))
        self.state = self.root / 'state'
        self.config = self.root / 'runner.toml'
        self.config.write_text('[runner]\nmesh_url="http://invalid.local"\nstate_dir=' + json.dumps(str(self.state)) + '\n')
        self.program = self.release / 'src/mesh_runner/launch_guard.py'
        self.children = []

    def tearDown(self):
        for p in self.children:
            if p.poll() is None:
                p.kill()
            p.wait(timeout=5)
            if p.stdout:
                p.stdout.close()
            if p.stderr:
                p.stderr.close()
        self.tmp.cleanup()

    def command(self, release=None, *extra):
        return [sys.executable, str(self.program), '--target-release', str(release or self.release),
                '--config', str(self.config), *extra]

    def invoke(self, release=None, *extra):
        return subprocess.run(self.command(release, *extra), text=True, capture_output=True, timeout=15)

    def make_pending(self, status='unknown', intent=True):
        store = Store(self.state / 'runner.sqlite')
        a = store.create('fixture', str(uuid.uuid4()), 'claude')
        store.update(a, state=status, wait={'interactive_prompt_intent': {'token': 'fixture'}} if intent else {})
        store.db.close()

    def test_lane_boundary_is_pinned_to_the_guarded_config(self):
        from mesh_runner import config, lane_write_policy

        state = self.state.resolve()
        state.mkdir(mode=0o700)
        release = self.release.resolve()
        endpoint = state / "p"
        endpoint.mkdir(mode=0o700)
        launch = self.root.resolve() / "launch"
        launch.mkdir()
        source = self.config.resolve()
        pool = state.parent / "pool"
        pool.mkdir()
        fixture = (
            '[runner]\nmesh_url="http://invalid.local"\nstate_dir=' + json.dumps(str(state))
            + '\nworkspace_pool_root=' + json.dumps(str(pool))
            + '\n[runner.lane_write_boundary]\nprotected_paths=' + json.dumps([str(launch)])
            + '\ntmux_socket=' + json.dumps(str(endpoint / "tmux"))
            + '\nprovenance_socket=' + json.dumps(str(endpoint / "operator"))
            + '\n'
        )
        source.write_text(fixture)
        boundary = config.load(source).lane_write_boundary
        policy = boundary.bind(release, source, state, pool)
        self.assertEqual(policy.witness, source)
        for path in (release, launch, endpoint / "tmux", endpoint / "operator"):
            self.assertIn(str(path), policy.profile)
        with self.assertRaisesRegex(guard.GuardRefused, "lane-write-boundary-unverified"):
            guard.inherited_lock(config.load(source), require_if_enrolled=True)
        binding = {"state": str(state), "config_sha256": guard.digest(source.read_bytes()),
                   "tree": guard.target_identity(release)}
        guard.verify_activation_inputs(release, source, binding)
        self.assertEqual(binding[lane_write_policy.VERIFIED_PROFILE], policy.digest)
        overlapping = state / "worktrees"
        overlapping.mkdir()
        source.write_text(fixture.replace(str(pool), str(overlapping)))
        binding["config_sha256"] = guard.digest(source.read_bytes())
        with self.assertRaisesRegex(guard.GuardRefused, "workspace pool overlaps protected paths"):
            guard.verify_activation_inputs(release, source, binding)
        checkpoints = state.parent / "checkpoints"
        checkpoints.mkdir()
        (overlapping / "fixture").symlink_to(pool, target_is_directory=True)
        (overlapping / "checkpoints").symlink_to(checkpoints, target_is_directory=True)
        nested_fixture = (
            fixture.replace(str(pool), str(overlapping))
            + "\n[runner.lane_write_boundary.workspace_pool_aliases]"
            + "\nfixture=" + json.dumps(str(pool))
            + "\ncheckpoints=" + json.dumps(str(checkpoints))
            + '\n[[agents]]\nname="fixture"\n'
        )
        source.write_text(nested_fixture)
        binding["config_sha256"] = guard.digest(source.read_bytes())
        guard.verify_activation_inputs(release, source, binding)
        checked = self.invoke(None, "--check")
        self.assertIn("lane-write-boundary-dispatch-unverified", checked.stderr)
        source.write_text(nested_fixture + '\n[[agents]]\nname="missing-owner"\n'
                          '[[agents.repos]]\nname="fixture-repo"\n')
        binding["config_sha256"] = guard.digest(source.read_bytes())
        with self.assertRaisesRegex(guard.GuardRefused, "workspace alias is missing"):
            guard.verify_activation_inputs(release, source, binding)
        source.write_text(fixture)
        binding["config_sha256"] = guard.digest(source.read_bytes())
        (endpoint / "tmux").touch()
        with self.assertRaisesRegex(guard.GuardRefused, "endpoint is not a Unix socket"):
            guard.verify_activation_inputs(release, source, binding)
        (endpoint / "tmux").unlink()
        checked = self.invoke(None, "--check")
        self.assertEqual(checked.returncode, 2, checked.stderr)
        self.assertIn("lane-write-boundary-dispatch-unverified", checked.stderr)
        refused = self.invoke(None, "--once")
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn("lane-write-boundary-dispatch-unverified", refused.stderr)
        self.assertFalse((state / guard.MARKER).exists())
        self.assertFalse((state / "runner.sqlite").exists())
        source.write_text(fixture.replace(str(endpoint / "operator"), str(endpoint / "tmux")))
        with self.assertRaisesRegex(config.ConfigError, "distinct"):
            config.load(source)

    def test_lane_boundary_records_effective_profiles_for_named_broker_routes(self):
        from mesh_runner import lane_write_policy

        unconfigured = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(unconfigured.returncode, 2, unconfigured.stderr)
        self.assertIn('lane-write-boundary-not-configured', unconfigured.stderr)
        self.assertFalse(self.state.exists())
        self.config.write_text('[[runner]]\n')
        invalid_config = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(invalid_config.returncode, 2, invalid_config.stderr)
        self.assertIn('runner-config-invalid', invalid_config.stderr)
        root = self.root.resolve()
        release, state, source = self.release.resolve(), root / 'state', self.config.resolve()
        pool, broker_dir = root / 'pool', root / 'b'
        for directory in (state, pool, broker_dir):
            directory.mkdir(mode=0o700)
        endpoint = broker_dir / 's'
        with socket.socket(socket.AF_UNIX) as broker:
            broker.bind(str(endpoint))
            endpoint.chmod(0o600)
            source.write_text(
                f'[runner]\nmesh_url="http://invalid.local"\nstate_dir={json.dumps(str(state))}\n'
                f'workspace_pool_root={json.dumps(str(pool))}\n'
                f'[runner.artifact_peer_admission]\nsocket={json.dumps(str(state / "peer"))}\n'
                f'[runner.artifact_peer_admission.broker_sockets]\nfixture={json.dumps(str(endpoint))}\n'
                f'[runner.lane_write_boundary]\nprotected_paths={json.dumps([str(broker_dir)])}\n'
                f'tmux_socket={json.dumps(str(state / "tmux"))}\n'
                f'provenance_socket={json.dumps(str(state / "read"))}\n'
                'loopback_tcp=true\n'
                f'[runner.lane_write_boundary.lane_unix_sockets]\n'
                f'fixture={json.dumps([str(endpoint)])}\n'
                '[[agents]]\nname="fixture"\n[[agents]]\nname="neighbor"\n'
            )
            binding = {"state": str(state), "config_sha256": guard.digest(source.read_bytes()),
                       "tree": guard.target_identity(release)}
            guard.verify_activation_inputs(release, source, binding)
            settings = lane_write_policy.parse_settings(
                tomllib.loads(source.read_text())['runner']['lane_write_boundary'])
            owners = {'fixture': False, 'neighbor': False}
            default = settings.bind(release, source, state, pool, pool_owners=owners)
            routed = settings.bind(release, source, state, pool, pool_owners=owners, lane='fixture')
            self.assertNotEqual(default.digest, routed.digest)
            self.assertEqual(binding[lane_write_policy.VERIFIED_PROFILE], default.digest)
            self.assertEqual(binding[lane_write_policy.VERIFIED_ROUTED_PROFILES], {'fixture': routed.digest})
            inspected = self.invoke(None, '--inspect-lane-boundary')
            self.assertEqual(inspected.returncode, 0, inspected.stderr)
            self.assertEqual(json.loads(inspected.stdout), {
                'version': 1,
                'release': str(release),
                'tree': guard.target_identity(release),
                'config': str(source),
                'config_sha256': guard.digest(source.read_bytes()),
                'state': str(state),
                lane_write_policy.VERIFIED_PROFILE: default.digest,
                lane_write_policy.VERIFIED_ROUTED_PROFILES: {'fixture': routed.digest},
            })
            self.assertEqual(list(state.iterdir()), [])
            candidate = source.read_text()
            invalid = (
                (candidate.replace(f'fixture={json.dumps([str(endpoint)])}',
                                   f'neighbor={json.dumps([str(endpoint)])}'), "matching lane Unix grant"),
                (candidate.replace(str(state / "peer"), str(root / "peer")), "private state"),
                (candidate.replace(str(state / "peer"), str(state / "read")), "private state"),
                (candidate.replace('[runner.lane_write_boundary]\n',
                                   '[runner.lane_write_boundary]\nloopback_tcp_ports=[443]\n'),
                 "does not support loopback TCP ports"),
            )
            for content, reason in invalid:
                with self.subTest(reason=reason):
                    source.write_text(content)
                    baseline = {"state": str(state), "config_sha256": guard.digest(source.read_bytes()),
                                "tree": guard.target_identity(release)}
                    with self.assertRaisesRegex(guard.GuardRefused, reason):
                        guard.verify_activation_inputs(release, source, baseline)
                    inspected = self.invoke(None, '--inspect-lane-boundary')
                    self.assertEqual(inspected.returncode, 2, inspected.stderr)
                    self.assertIn(reason, inspected.stderr)
                    self.assertEqual(inspected.stdout, '')

    def test_inspection_accepts_an_unprovisioned_lane_without_repos(self):
        from mesh_runner import config, lane_write_policy

        root = self.root.resolve()
        state = self.state.resolve()
        registry = state / 'worktrees'
        registry.mkdir(parents=True)
        names = [f'lane-{index}' for index in range(75)]
        aliases = {}
        for name in ['checkpoints', *names[:66]]:
            target = root / name
            target.mkdir()
            (registry / name).symlink_to(target, target_is_directory=True)
            aliases[name] = str(target)
        base = (
            f'[runner]\nmesh_url="http://invalid.local"\nstate_dir={json.dumps(str(state))}\n'
            f'workspace_pool_root={json.dumps(str(registry))}\n'
            f'[runner.lane_write_boundary]\nprotected_paths={json.dumps([str(state)])}\n'
            f'tmux_socket={json.dumps(str(state / "tmux"))}\n'
            f'provenance_socket={json.dumps(str(state / "read"))}\n'
        )
        inventory = '[runner.lane_write_boundary.workspace_pool_aliases]\n' + ''.join(
            f'{name}={json.dumps(path)}\n' for name, path in aliases.items()
        )
        key = root / 'key'
        key.write_text('fixture')
        key.chmod(0o600)
        agents = ''.join(f'[[agents]]\nname="{name}"\nkey_file={json.dumps(str(key))}\n'
                         f'profile_dir={json.dumps(str(root))}\n' for name in names)
        content = base + inventory + agents
        self.config.write_text(content)
        inspected = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertIn(lane_write_policy.VERIFIED_PROFILE, json.loads(inspected.stdout))
        cfg = config.load(self.config)
        inspected_source = guard.inspect_lane_boundary(SOURCE, self.config)
        self.assertEqual(config.bind_lane_write_policy(cfg, names[-1]).digest,
                         inspected_source[lane_write_policy.VERIFIED_PROFILE])

        unprovisioned = registry / names[-1]
        unprovisioned.symlink_to(state, target_is_directory=True)
        refused = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn('workspace alias is missing', refused.stderr)
        unprovisioned.unlink()

        self.config.write_text(content + '[[agents.repos]]\nname="now-required"\n')
        refused = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn('workspace alias is missing', refused.stderr)

        self.config.write_text(content)
        (registry / 'checkpoints').unlink()
        refused = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn('workspace alias is missing', refused.stderr)

    def test_isolated_operation_config_and_guard_pin_the_managed_ingress(self):
        from mesh_runner import config_reload, lane_write_policy

        root = self.root.resolve()
        state, pool, ipc, profile = (root / name for name in ("state", "pool", "ipc", "profile"))
        for path in (state, pool, ipc, profile):
            path.mkdir(mode=0o700)
        directory = ipc / "in"
        directory.mkdir(mode=0o700)
        ingress, executor = directory / "runner", ipc / "executor"
        readback = ipc / "rb" / "lock"
        readback.parent.mkdir(mode=0o710)
        agent_id = str(uuid.uuid4())
        key_file = root / "fixture.key"
        key_file.write_text("test")
        key_file.chmod(0o600)
        source = self.config.resolve()
        text = (
            '[runner]\nmesh_url="http://invalid.local"\n'
            f'state_dir={json.dumps(str(state))}\nworkspace_pool_root={json.dumps(str(pool))}\n'
            '[runner.lane_write_boundary]\n'
            f'protected_paths={json.dumps([str(ipc)])}\n'
            f'tmux_socket={json.dumps(str(state / "tmux"))}\n'
            f'provenance_socket={json.dumps(str(state / "provenance"))}\n'
            '[runner.lane_write_boundary.lane_unix_sockets]\n'
            f'fixture={json.dumps([str(ingress)])}\n'
            '[runner.isolated_operation]\nlane="fixture"\noperation="keep-list"\ngrant_id="test-grant"\n'
            f'agent_id="{agent_id}"\ningress_socket={json.dumps(str(ingress))}\n'
            f'executor_socket={json.dumps(str(executor))}\n'
            f'readback_socket={json.dumps(str(readback))}\n'
            f'expected_executor_uid={os.geteuid()}\nexpected_executor_gid={os.getegid()}\n'
            f'[[agents]]\nname="fixture"\nagent_id="{agent_id}"\nharness="claude"\n'
            f'key_file={json.dumps(str(key_file))}\nprofile_dir={json.dumps(str(profile))}\n'
        )
        source.write_text(text)
        admitted = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(admitted.returncode, 0, admitted.stderr)
        self.assertIn("fixture", json.loads(admitted.stdout)[lane_write_policy.VERIFIED_ROUTED_PROFILES])
        self.assertFalse(ingress.exists())
        self.assertFalse(executor.exists())
        self.assertFalse(readback.exists())
        cfg = load(source)

        source.write_text(text.replace('grant_id="test-grant"', 'grant_id="next-grant"'))
        self.assertIn("isolated_operation", config_reload.restart_fields(cfg, load(source)))
        source.write_text(text.replace(str(readback), str(readback.with_name("other"))))
        self.assertIn("isolated_operation", config_reload.restart_fields(cfg, load(source)))
        changed = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(changed.returncode, 0, changed.stderr)
        self.assertNotEqual(json.loads(admitted.stdout)[lane_write_policy.VERIFIED_ROUTED_PROFILES],
                            json.loads(changed.stdout)[lane_write_policy.VERIFIED_ROUTED_PROFILES])
        for invalid, reason in (
            (text.replace('agent_id="' + agent_id + '"', 'agent_id="' + str(uuid.uuid4()) + '"', 1),
             "configured interactive lane"),
            (text.replace(f'fixture={json.dumps([str(ingress)])}',
                          f'fixture={json.dumps([str(ingress), str(executor)])}'), "separate endpoints"),
            (text.replace(f'fixture={json.dumps([str(ingress)])}',
                          f'fixture={json.dumps([str(ingress), str(readback)])}'), "separate endpoints"),
            (text.replace(f'readback_socket={json.dumps(str(readback))}\n', ''), "exactly the v1 settings"),
            (text.replace('lane="fixture"', 'lane="unconfigured"'), "configured interactive lane"),
            (text.replace(f'expected_executor_gid={os.getegid()}', 'expected_executor_gid=false'),
             "explicit expected_executor_gid"),
        ):
            with self.subTest(reason=reason):
                source.write_text(invalid)
                inspected = self.invoke(None, '--inspect-lane-boundary')
                self.assertEqual(inspected.returncode, 2, inspected.stderr)
                self.assertIn(reason, inspected.stderr)
                with self.assertRaisesRegex(ConfigError, reason):
                    load(source)

    def test_lane_boundary_admission_binds_guard_and_cli_to_the_same_plan(self):
        from mesh_runner import config, limit_router_activation

        bundle = self.limit_router_activation()
        state = self.state.resolve()
        state.mkdir(mode=0o700)
        pool = state.parent / 'pool'
        pool.mkdir()
        source = self.config.resolve()
        source.write_text(
            source.read_text().replace('[runner]\n', f'[runner]\nworkspace_pool_root={json.dumps(str(pool))}\n')
            + '\n'
            f'[runner.lane_write_boundary]\nprotected_paths={json.dumps([str(state)])}\n'
            f'tmux_socket={json.dumps(str(state / "tmux"))}\n'
            f'provenance_socket={json.dumps(str(state / "read"))}\n'
        )
        release = self.release.resolve()
        with patch.object(guard, '__file__', str(self.program)):
            candidate = guard.inspect_lane_boundary(release, source)
        self.assertEqual(candidate[limit_router_activation.RECEIPT], {
            'lane': 'pilot', 'sha256': guard.digest(bundle.read_bytes()),
        })
        approval = {'version': 1, 'install_plan_sha256': 'a' * 64, 'binding': candidate}
        approved = json.dumps(approval).encode()
        untrusted = state.parent / 'untrusted'
        untrusted.mkdir(mode=0o700)
        untrusted.chmod(0o777)
        projection = untrusted / 'dispatch-admission.json'
        projection.write_bytes(approved)
        projection.chmod(0o444)
        with (patch.object(guard, '__file__', str(self.program)),
              patch.object(guard, 'DISPATCH_ADMISSION', projection)):
            with self.assertRaisesRegex(guard.GuardRefused, 'lane-write-boundary-dispatch-unverified'):
                guard.prepare(release, source)
        self.assertFalse((state / guard.MARKER).exists())

        with (patch.object(guard, '__file__', str(self.program)),
              patch.object(guard, 'read_dispatch_admission', return_value=approved) as read):
            lock, handoff = guard.prepare(release, source)
            with lock:
                checked = guard.check_locked(release, source, lock.fileno())
                marker = json.loads((state / guard.MARKER).read_text())
                self.assertEqual(checked, marker)
                self.assertEqual(marker[guard.DISPATCH_PLAN_SHA256], 'a' * 64)
                cfg = config.load(source)

                read.return_value = json.dumps({**approval, 'install_plan_sha256': 'b' * 64}).encode()
                with patch.dict(os.environ, {guard.HANDOFF: json.dumps(handoff)}):
                    with self.assertRaisesRegex(guard.GuardRefused, 'inherited-singleton-invalid'):
                        guard.inherited_lock(cfg, require_if_enrolled=True)

                read.return_value = approved
                inherited_fd = os.dup(lock.fileno())
                try:
                    with patch.dict(os.environ, {guard.HANDOFF: json.dumps({**handoff, 'fd': inherited_fd})}):
                        inherited = guard.inherited_lock(cfg, require_if_enrolled=True)
                except BaseException:
                    os.close(inherited_fd)
                    raise
                with inherited:
                    self.assertEqual(inherited.fileno(), inherited_fd)
                    self.assertEqual(cfg.guarded_limit_router.lane, 'pilot')

            source.write_bytes(source.read_bytes() + b'\n# different config bytes\n')
            with self.assertRaisesRegex(guard.GuardRefused, 'lane-write-boundary-dispatch-unverified'):
                guard.prepare(release, source)
            self.assertEqual(json.loads((state / guard.MARKER).read_text()), marker)

            source.write_text(source.read_text().split('[runner.lane_write_boundary]\n', 1)[0])
            with self.assertRaisesRegex(guard.GuardRefused, 'lane-write-boundary-dispatch-unverified'):
                guard.prepare(release, source)
            self.assertEqual(json.loads((state / guard.MARKER).read_text()), marker)

    def test_startup_provenance_plan_must_match_dispatch_admission(self):
        from mesh_runner import lane_write_policy

        state = self.state.resolve()
        state.mkdir(mode=0o700)
        release = self.release.resolve()
        source = release / 'src/mesh_runner'
        binding = {'release': str(release), 'tree': 'a' * 64, 'state': str(state)}
        operator_uid = 0 if os.geteuid() != 0 else 2300
        plan = {'version': 2, 'release': str(release), 'tree': binding['tree'],
                'install_plan_sha256': 'b' * 64, 'interpreter': {}, 'git': {},
                'runtime': {'service_uid': os.geteuid(), 'cwd': str(release),
                            'argv_sha256': 'c' * 64, 'process_executable_sha256': 'd' * 64,
                            'python_optimize': 0, 'launch_env_sha256': 'e' * 64},
                'operator': {'uid': operator_uid, 'gid': os.getegid(), 'directory': str(state)}}
        self.write_private(state / provenance.PLAN, plan)
        self.assertEqual(provenance._plan(state, source, binding), plan)
        binding.update({lane_write_policy.VERIFIED_PROFILE: 'f' * 64,
                        guard.DISPATCH_PLAN_SHA256: 'a' * 64})
        with self.assertRaises(provenance.Refused):
            provenance._plan(state, source, binding)
        binding[guard.DISPATCH_PLAN_SHA256] = plan['install_plan_sha256']
        self.assertEqual(provenance._plan(state, source, binding), plan)

    def test_operator_protocol_accepts_only_approved_peer_and_empty_input(self):
        def exchange(peer_uid, request):
            server, client = socket.socketpair()
            with server, client:
                client.sendall(request)
                client.shutdown(socket.SHUT_WR)
                return provenance.operator_reply(
                    server, 2300, lambda observer: {'observer_uid': observer},
                    identify_peer=lambda _: (1234, peer_uid))

        self.assertEqual(exchange(2300, b''), {'observer_uid': 2300})
        self.assertEqual(exchange(2301, b''),
                         {'version': 1, 'ok': False, 'error': 'peer_denied'})
        self.assertEqual(exchange(2300, b'unexpected'),
                         {'version': 1, 'ok': False, 'error': 'invalid_request'})

    def test_operator_socket_must_match_lane_policy_before_publication(self):
        state = self.state.resolve()
        (state / "other").mkdir(parents=True)
        recorder = SimpleNamespace(plan={"operator": {"directory": str(state / "other")}})
        settings = SimpleNamespace(provenance_socket=state / "p" / provenance.SOCKET)
        runner = SimpleNamespace(cfg=SimpleNamespace(lane_write_boundary=settings))
        with self.assertRaises(provenance.Refused):
            provenance.start_operator(recorder, runner, None)
        self.assertFalse((state / provenance.RECEIPT).exists())

    def test_real_exec_once_then_pending_same_target_restart(self):
        first = self.invoke(None, '--once')
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(json.loads(first.stdout), [])
        self.make_pending()
        binding = (self.state / guard.MARKER).read_bytes()
        second = self.invoke(None, '--once')
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(binding, (self.state / guard.MARKER).read_bytes())
        self.assertTrue(guard.pending(self.state))  # restart did not fake success

    def limit_router_activation(self, lane='pilot'):
        fixture = self.root / 'fixture-value'
        fixture.write_text('fixture')
        fixture.chmod(0o600)
        self.config.write_text(self.config.read_text().replace('http://invalid.local', 'http://[::1]:1'))
        with self.config.open('a') as out:
            for name in ('pilot', 'neighbor'):
                out.write(f'\n[[agents]]\nname="{name}"\nharness="claude"\npaused=true\n'
                          f'profile_dir={json.dumps(str(self.root / name))}\n'
                          f'key_file={json.dumps(str(fixture))}\n')
        bundle = self.release / 'activation/limit-router.zip'
        bundle.parent.mkdir()
        with zipfile.ZipFile(bundle, 'w') as archive:
            archive.writestr('__init__.py', 'from .adapter import build_limit_router\n')
            archive.writestr('adapter.py', """import fcntl

def build_limit_router(config_path, lane):
    with (config_path.parent / 'state/runner.lock').open() as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise RuntimeError('adapter started without singleton')
    config_path.with_suffix('.observed').write_text(lane)
    return lambda request: False
""")
        pin = self.release / 'src/mesh_runner/_limit_router_pin.py'
        pin.write_text('PIN = ' + repr({'lane': lane, 'sha256': guard.digest(bundle.read_bytes())}) + '\n')
        return bundle

    def test_limit_router_activation_uses_pinned_package_after_real_exec(self):
        bundle = self.limit_router_activation()

        class NoWork(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response_only(404)
                self.end_headers()

        with HTTPServer(('127.0.0.1', 0), NoWork) as server:
            self.config.write_text(self.config.read_text().replace(
                'http://[::1]:1', f'http://{server.server_address[0]}:{server.server_port}'))
            worker = threading.Thread(target=server.serve_forever)
            worker.start()
            try:
                result = self.invoke(None, '--once')
            finally:
                server.shutdown()
                worker.join()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.config.with_suffix('.observed').read_text(), 'pilot')
        marker = json.loads((self.state / guard.MARKER).read_text())
        self.assertEqual(marker['limit_router_adapter'], {
            'lane': 'pilot', 'sha256': guard.digest(bundle.read_bytes()),
        })

    def test_limit_router_child_uses_safe_path_and_checks_live_writer(self):
        from mesh_runner.limit_router_activation import verify
        from mesh_runner.limit_routing import LimitRequest, ReleasedAdmission

        bundle = self.limit_router_activation()
        with zipfile.ZipFile(bundle, 'w') as archive:
            archive.writestr('__init__.py', """
import os
import sys
from mesh_runner.limit_routing import LimitRequest, ReleasedAdmission

def build_limit_router(config_path, lane):
    config_path.with_suffix('.safe-path').write_text(str(sys.flags.safe_path))
    previous = []

    def route(request):
        assert isinstance(request, LimitRequest)
        assert request.admission == ReleasedAdmission('profile', True)
        assert request.evidence == (('kind', 'fixture'),)
        if previous:
            return not previous[0]()
        previous.append(request.writer_stopped)
        return (os.getpid() != int(request.attempt_id)
                and request.writer_stopped() and not request.writer_stopped())
    return route
""")
        pin = {'lane': 'pilot', 'sha256': guard.digest(bundle.read_bytes())}
        with patch.dict(os.environ):
            os.environ.pop('PYTHONSAFEPATH', None)
            router = verify(self.release, pin, ['pilot']).build(self.config)
        checks = iter((True, False))
        request = LimitRequest('pilot', 'task', str(os.getpid()), 1, 'claude', 'work',
                               (('kind', 'fixture'),), lambda: next(checks),
                               ReleasedAdmission('profile', True))
        try:
            self.assertEqual(self.config.with_suffix('.safe-path').read_text(), 'True')
            self.assertTrue(router(request))
            self.assertTrue(router(request))
        finally:
            router.close()

    def test_limit_router_recovers_after_timeout_and_worker_exit(self):
        from mesh_runner import limit_router_activation as activation
        from mesh_runner.limit_routing import LimitRequest

        bundle = self.limit_router_activation()
        with zipfile.ZipFile(bundle, 'w') as archive:
            archive.writestr('__init__.py', r"""
import sys
import time

def build_limit_router(config_path, lane):
    log = config_path.with_suffix('.calls')

    def route(request):
        with log.open('a') as stream:
            stream.write(request.attempt_id + '\n')
        if request.attempt_id == 'timeout':
            time.sleep(20)
        if request.attempt_id == 'exit':
            raise SystemExit(7)
        return sys.flags.safe_path and request.writer_stopped() and not request.writer_stopped()
    return route
""")
        pin = {'lane': 'pilot', 'sha256': guard.digest(bundle.read_bytes())}
        router = activation.verify(self.release, pin, ['pilot']).build(self.config)
        self.addCleanup(router.close)
        bundle.unlink()

        def request(attempt_id):
            checks = iter((True, False))
            return LimitRequest('pilot', 'task', attempt_id, 1, 'claude', 'work', (), lambda: next(checks))

        self.assertTrue(router(request('initial')))
        with patch.object(activation, '_TIMEOUT', 2):
            self.assertFalse(router(request('timeout')))
        self.assertTrue(router(request('after-timeout')))
        self.assertFalse(router(request('exit')))
        self.assertTrue(router(request('after-exit')))
        router.close()
        self.assertFalse(router(request('after-close')))
        self.assertEqual(self.config.with_suffix('.calls').read_text().splitlines(),
                         ['initial', 'timeout', 'after-timeout', 'exit', 'after-exit'])

    def test_limit_router_activation_refuses_mutated_package(self):
        bundle = self.limit_router_activation()
        with zipfile.ZipFile(bundle, 'a') as archive:
            archive.writestr('unsigned.py', 'raise RuntimeError("unapproved code")')
        result = self.invoke(None, '--once')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn('limit-router-adapter-digest-mismatch', result.stderr)
        self.assertFalse(self.config.with_suffix('.observed').exists())
        self.assertFalse((self.state / guard.MARKER).exists())

    def test_limit_router_activation_refuses_nonconfigured_lane(self):
        self.limit_router_activation(lane='missing')
        result = self.invoke(None, '--once')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn('limit-router-adapter-lane-mismatch', result.stderr)
        self.assertFalse(self.config.with_suffix('.observed').exists())

    def test_limit_router_activation_refuses_symlinked_package(self):
        bundle = self.limit_router_activation()
        other = self.root / 'elsewhere.zip'
        bundle.rename(other)
        bundle.symlink_to(other)
        result = self.invoke(None, '--once')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn('limit-router-adapter-path-invalid', result.stderr)
        self.assertFalse(self.config.with_suffix('.observed').exists())

    def test_limit_router_activation_refuses_drift_after_handoff(self):
        bundle = self.limit_router_activation()
        lock, value = guard.prepare(self.release, self.config)
        with lock:
            bundle.write_bytes(bundle.read_bytes() + b'modified during exec')
            self.rejected_handoff(value, lock.fileno())
        self.assertFalse(self.config.with_suffix('.observed').exists())

    def test_limit_router_activation_routes_requests_over_subprocess_json(self):
        from mesh_runner import limit_router_activation
        from mesh_runner.limit_routing import LimitRequest, ReleasedAdmission

        self.limit_router_activation()
        bundle = self.release / 'activation/limit-router.zip'
        with zipfile.ZipFile(bundle, 'w') as archive:
            archive.writestr('__init__.py', 'from .adapter import build_limit_router\n')
            archive.writestr('adapter.py', """import json

def build_limit_router(config_path, lane):
    def route(request):
        print('diagnostic line must not corrupt json output')
        config_path.with_suffix('.routed').write_text(json.dumps({
            'agent': request.agent,
            'task_id': request.task_id,
            'stopped': request.writer_stopped(),
            'profile': request.admission.profile_id if request.admission else '',
        }))
        return request.turn == 2 and request.writer_stopped()
    return route
""")
        pin = {'lane': 'pilot', 'sha256': guard.digest(bundle.read_bytes())}
        adapter = limit_router_activation.verify(self.release, pin, ['pilot', 'neighbor'])
        router = adapter.build(self.config)
        self.addCleanup(router.close)
        req = LimitRequest(
            agent='pilot', task_id='task-1', attempt_id='att-1', turn=2,
            harness='claude', mode='work', evidence=(('source', 'rate_limit_event'),),
            writer_stopped=lambda: True,
            admission=ReleasedAdmission(profile_id='prof-1', work_intake=True),
        )
        self.assertTrue(router(req))
        self.assertEqual(json.loads(self.config.with_suffix('.routed').read_text()), {
            'agent': 'pilot', 'task_id': 'task-1', 'stopped': True, 'profile': 'prof-1',
        })
        self.assertFalse(router(LimitRequest(
            agent='pilot', task_id='task-1', attempt_id='att-1', turn=1,
            harness='claude', mode='work', evidence=(), writer_stopped=lambda: True,
        )))
        self.assertFalse(router(LimitRequest(
            agent='pilot', task_id='task-1', attempt_id='att-1', turn=2,
            harness='claude', mode='work', evidence=(), writer_stopped=lambda: False,
        )))

    def start_operator_fixture(self, tweak=None, *, python_optimize=None, operator_uid=None,
                               dispatch_admission=None, reload_admission=None, inventory="", tls_cert=None):
        def artifact(path):
            path = path.resolve()
            return {'path': str(path), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}

        self.state.mkdir(mode=0o700)
        source = self.release.resolve() / 'src/mesh_runner'
        module = source / 'workspace_requests.py'
        original = module.read_bytes()
        endpoint_dir = self.root.resolve() / 'p'
        endpoint_dir.mkdir(mode=0o710)
        endpoint_dir.chmod(0o710)
        endpoint = endpoint_dir / 'observe.sock'
        approved = self.root.resolve() / 'synthetic-operator'
        approved.touch()
        if operator_uid is None:
            operator_uid = os.geteuid() + 1
        module.write_text("raise RuntimeError('fixture cached code ran')\n")
        py_compile.compile(str(module), importlib.util.cache_from_source(str(module)), doraise=True,
                           invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH)
        # Replace only the OS identity result for the synthetic positive. With
        # the marker removed, the server sees the actual same-UID kernel peer.
        module.write_bytes(original + f"""
from pathlib import Path as _FixturePath
from . import rendezvous as _fixture_rendezvous
_real_peer_identity = _fixture_rendezvous.peer_identity

def _synthetic_peer_identity(conn):
    pid, uid = _real_peer_identity(conn)
    if _FixturePath({str(approved)!r}).is_file():
        return pid, {operator_uid}
    return pid, uid

_fixture_rendezvous.peer_identity = _synthetic_peer_identity
""".encode())
        if dispatch_admission is not None:
            pool = self.root.resolve() / 'pool'
            pool.mkdir()
            with self.config.open('a') as stream:
                stream.write(f'workspace_pool_root={json.dumps(str(pool))}\n'
                             f'[runner.lane_write_boundary]\nprotected_paths={json.dumps([str(endpoint_dir)])}\n'
                             f'tmux_socket={json.dumps(str(self.state.resolve() / "tmux"))}\n'
                             f'provenance_socket={json.dumps(str(endpoint))}\n')
            # Only replace the filesystem read of the root installer's file.
            self.program.write_text(self.program.read_text().replace(
                'def _unique_pairs(pairs):',
                f'def read_dispatch_admission():\n    return Path({str(dispatch_admission)!r}).read_bytes()\n\n'
                'def _unique_pairs(pairs):', 1))
            if reload_admission is not None:
                self.program.write_text(self.program.read_text().replace(
                    'def _unique_pairs(pairs):',
                    f'def read_config_reload_admission():\n'
                    f'    return Path({str(reload_admission)!r}).read_bytes()\n\n'
                    'def _unique_pairs(pairs):', 1))
            if inventory:
                with self.config.open('a') as stream:
                    stream.write(inventory)
            inspect = self.invoke(None, '--inspect-lane-boundary')
            self.assertEqual(inspect.returncode, 0, inspect.stderr)
            self.write_private(dispatch_admission, {'version': 1, 'install_plan_sha256': 'a' * 64,
                                                    'binding': json.loads(inspect.stdout)})
            checked = self.invoke(None, '--check')
            self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertFalse((self.state / guard.MARKER).exists())
        pin = self.state / provenance.PLAN
        interpreter = artifact(Path(sys.executable))
        child_env = {'PATH': os.defpath, 'HOME': str(self.root)}
        if python_optimize is not None:
            child_env['PYTHONOPTIMIZE'] = python_optimize
        if tls_cert is not None:
            child_env['SSL_CERT_FILE'] = str(tls_cert)
        argv0 = subprocess.check_output(
            [interpreter['path'], '-B', '-c', 'import sys; print(sys.orig_argv[0])'],
            cwd=self.release, env=child_env, text=True, timeout=5).strip()
        startup_argv = [argv0, '-m', 'mesh_runner.cli', 'run',
                        '--config', str(self.config.resolve()), '--log-level', 'INFO']
        launch_parameters = {name: child_env.get(name) for name in provenance._LAUNCH_ENV}
        launch_parameters['PYTHONPATH'] = str(source.parent)
        plan = {'version': 2, 'release': str(self.release.resolve()),
                'tree': guard.target_identity(self.release), 'install_plan_sha256': 'a' * 64,
                'interpreter': interpreter, 'git': artifact(Path(shutil.which('git'))),
                'runtime': {'service_uid': os.geteuid(), 'cwd': str(self.release.resolve()),
                            'argv_sha256': guard.digest(provenance.encode(startup_argv)),
                            'process_executable_sha256': artifact(Path(argv0))['sha256'],
                            'python_optimize': 0,
                            'launch_env_sha256': guard.digest(provenance.encode(launch_parameters))},
                'operator': {'uid': operator_uid, 'gid': os.getegid(), 'directory': str(endpoint_dir)}}
        if tweak:
            tweak(plan)
        self.write_private(pin, plan)
        child = self.start_operator_process(endpoint, child_env)
        return child, endpoint, approved, plan, source

    def start_operator_process(self, endpoint, child_env=None):
        if child_env is None:
            child_env = {'PATH': os.defpath, 'HOME': str(self.root)}
        child = subprocess.Popen([str(Path(sys.executable).resolve()), *self.command()[1:]], cwd=self.release,
                                 env=child_env,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.children.append(child)
        deadline = time.monotonic() + 10
        while child.poll() is None and time.monotonic() < deadline:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                    probe.connect(str(endpoint))
                return child
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(.02)
        child.terminate()
        _, errors = child.communicate(timeout=10)
        receipt_exists = (self.state / provenance.RECEIPT).is_file()
        self.fail(f'operator socket missing (receipt={receipt_exists}, '
                  f'path_bytes={len(os.fsencode(endpoint))}, '
                  f'parent_mode={endpoint.parent.stat().st_mode & 0o777:o}): '
                  f'{errors.decode(errors="replace")}')

    @staticmethod
    def write_private(path, value):
        path.write_text(json.dumps(value))
        path.chmod(0o600)

    @staticmethod
    def read_operator(endpoint, data=b''):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(4)
            conn.connect(str(endpoint))
            if data:
                conn.sendall(data)
            conn.shutdown(socket.SHUT_WR)
            with conn.makefile('rb') as reply:
                return json.loads(reply.readline())

    @unittest.skipIf(0 in (os.getuid(), os.geteuid()), 'requires a non-root service UID')
    def test_admitted_supervisor_live_readback_and_rollback(self):
        dispatch = self.root.resolve() / 'dispatch-admission.json'
        legacy_config = self.config.read_bytes()
        legacy_release = self.root.resolve() / 'previous-release'
        shutil.copytree(self.release, legacy_release)
        child, endpoint, approved, plan, _ = self.start_operator_fixture(
            operator_uid=0, dispatch_admission=dispatch)
        admitted_config = self.config.read_bytes()
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['startup']['process']['pid'], child.pid)
        self.assertEqual(reply['startup']['install_plan_sha256'], plan['install_plan_sha256'])
        self.assertEqual(reply['observation']['observer_uid'], 0)
        approved.unlink()
        self.assertEqual(self.read_operator(endpoint)['error'], 'peer_denied')
        approved.touch()

        self.config.write_bytes(admitted_config + b'\n# Different live bytes\n')
        self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')
        self.config.write_bytes(admitted_config)
        self.assertTrue(self.read_operator(endpoint)['ok'])
        dispatch.unlink()
        self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')
        child.terminate()
        child.wait(timeout=10)
        self.assertFalse(endpoint.exists())

        missing = self.invoke(None, '--check')
        self.assertEqual(missing.returncode, 2, missing.stderr)
        self.assertIn(guard.DISPATCH_UNVERIFIED, missing.stderr)
        (self.state / provenance.PLAN).unlink()
        self.config.write_bytes(legacy_config)
        rollback = subprocess.run(
            [sys.executable, str(legacy_release / 'src/mesh_runner/launch_guard.py'),
             '--target-release', str(legacy_release), '--config', str(self.config.resolve()), '--once'],
            text=True, capture_output=True, timeout=15)
        self.assertEqual(rollback.returncode, 0, rollback.stderr)
        marker = json.loads((self.state / guard.MARKER).read_text())
        self.assertNotIn(guard.DISPATCH_PLAN_SHA256, marker)
        self.assertEqual(marker['release'], str(legacy_release))
        self.assertEqual(marker['tree'], guard.target_identity(legacy_release))
        self.assertEqual(marker['config_sha256'], guard.digest(legacy_config))
        self.assertFalse(endpoint.exists())

    def fixture_mesh_url(self, *, tls_cert=None, chat=None):
        class NoWork(BaseHTTPRequestHandler):
            def do_GET(self):
                status = 200
                if chat is not None and '/runner/chat/' in self.path:
                    body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                    headers = dict(self.headers)
                    if self.headers.get('X-Agent-Key') in chat.agents:
                        headers['X-Agent-Key'] = 'secret'
                    req = urllib.request.Request('https://fixture' + self.path, data=body or None,
                                                 headers=headers, method=self.command)
                    try:
                        with chat(req) as response:
                            raw = response.read()
                        if not raw:
                            status = 204
                    except urllib.error.HTTPError as error:
                        status, raw = error.code, error.read()
                elif self.path.endswith('/agents/me'):
                    name = self.headers.get('X-Agent-Key') if chat is not None else 'fixture'
                    raw = json.dumps({'id': name, 'name': name}).encode()
                else:
                    raw = b'{"items":[]}'
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(raw)

            do_POST = do_GET

            def log_message(self, *args):
                pass

        server = HTTPServer(('127.0.0.1', 0), NoWork)
        if tls_cert is not None:
            tls_key = self.root / 'https-key.pem'
            openssl = self.root / 'openssl.cnf'
            openssl.write_text('[req]\ndistinguished_name=subject\nx509_extensions=extensions\n'
                               '[subject]\n[extensions]\nsubjectAltName=IP:127.0.0.1\n')
            subprocess.run(['openssl', 'req', '-new', '-x509', '-nodes', '-days', '1',
                            '-newkey', 'rsa:2048', '-subj', '/CN=127.0.0.1', '-config', str(openssl),
                            '-out', str(tls_cert), '-keyout', str(tls_key)],
                           check=True, capture_output=True, timeout=10)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(tls_cert, tls_key)
            server.socket = context.wrap_socket(server.socket, server_side=True)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        scheme = 'http' if tls_cert is None else 'https'
        return f'{scheme}://{server.server_address[0]}:{server.server_port}'

    @unittest.skipIf(0 in (os.getuid(), os.geteuid()), 'requires a non-root service UID')
    def test_guarded_supervisor_serves_standalone_chat(self):
        tmux = check_tmux(self)
        names = tuple(os.environ.get("STAGE1_CHAT_LANES", "operator,owner,support").split(","))
        mesh = FakeChatMesh(agents=names)
        turns = {name: mesh.queue_turn(agent=name, thread=f'thread-{name}') for name in names}
        cert = self.root / 'https-cert.pem'
        mesh_url = self.fixture_mesh_url(tls_cert=cert, chat=mesh)
        dispatch = self.root / 'dispatch-admission.json'
        config = self.config.read_text().replace('http://invalid.local', mesh_url).replace(
            '[runner]\n', f'[runner]\ntmux_binary={json.dumps(tmux)}\n')
        self.config.write_text('service_processes = ["chat"]\n' + config)
        native = self.root.resolve() / 'claude'
        harness = FAKE_HARNESS.replace(' + f" [{prompt}]"', '').replace('for n in (1, 2):', 'for n in (1,):')
        native.write_text(f'#!{sys.executable}\n' + harness)
        native.chmod(0o700)
        inventory = (f'\n[chat]\nenabled=true\nagents={json.dumps(names)}\nchat_workspace="lane"\n'
                     f'credential_file="{self.root.resolve() / names[0] / "agent.key"}"\n')
        for name in names:
            profile = self.root.resolve() / name
            profile.mkdir()
            key = profile / 'agent.key'
            key.write_text(name)
            key.chmod(0o600)
            inventory += (f'\n[[agents]]\nname="{name}"\nharness="claude"\nlaunch_mode="interactive"\n'
                          f'binary="{native}"\nprofile_dir="{profile}"\nkey_file="{key}"\npaused=true\n'
                          f'[agents.env]\nCLAUDE_CONFIG_DIR="{profile}"\nFAKE_ROOT="{profile}"\n'
                          f'FAKE_KIND="claude"\nFAKE_REPLY="reply from {name}"\n')
        child, _, _, _, _ = self.start_operator_fixture(
            operator_uid=0, dispatch_admission=dispatch, tls_cert=cert, inventory=inventory)
        self.addCleanup(subprocess.run, [tmux, '-S', str(self.state / 'tmux'), 'kill-server'],
                        capture_output=True, timeout=5)
        log_path = self.state / 'services/chat.log'
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and child.poll() is None:
            if all(turn['state'] in {'done', 'failed'} for turn in turns.values()):
                break
            time.sleep(.05)
        log = log_path.read_text() if log_path.is_file() else ''
        self.assertIn('chat serving ' + ', '.join(sorted(names)), log)
        self.assertEqual({name: (t['state'], t['text'].strip()) for name, t in turns.items()},
                         {name: ('done', f'reply from {name}') for name in names}, log)
        child.terminate()
        child.wait(timeout=20)
        self.assertFalse((self.state / 'services/chat.pid').exists())
        denied = subprocess.run(
            [sys.executable, '-B', '-X', 'pycache_prefix=/dev/null',
             '-m', 'mesh_runner.cli', 'service', 'chat', '--config', str(self.config)],
            env={'PATH': os.defpath, 'PYTHONPATH': str(self.release / 'src')},
            text=True, capture_output=True, timeout=5,
        )
        self.assertEqual(denied.returncode, 2, denied.stderr)
        self.assertIn('lane-write-boundary-standalone-chat-unverified', denied.stderr)

    @unittest.skipIf(0 in (os.getuid(), os.geteuid()), 'requires a non-root service UID')
    def test_guarded_live_config_reload_and_reverse_cas(self):
        mesh_url = self.fixture_mesh_url()
        dispatch = self.root / 'dispatch-admission.json'
        admission = self.root / 'config-reload-admission.json'
        self.config.write_text(self.config.read_text().replace('http://invalid.local', mesh_url))
        with self.config.open('a') as stream:
            stream.write('poll_seconds=1\n')
        clone = self.root.resolve() / 'extra'
        subprocess.run(['git', 'init', '-q', str(clone)], check=True)
        profile = self.root.resolve() / 'profile'
        profile.mkdir()
        key = self.root.resolve() / 'fixture.key'
        key.write_text('fixture-key')
        key.chmod(0o600)
        child, endpoint, _, plan, _ = self.start_operator_fixture(
            operator_uid=0, dispatch_admission=dispatch, reload_admission=admission,
            inventory=f'\n[[repositories]]\nname="app"\nbase={json.dumps(str(clone))}\n'
                      'host="git.example.com"\nproject_path="proj/app"\nmax_slots=4\n'
                      '\n[[agents]]\nname="fixture"\nlaunch_mode="headless"\n'
                      f'profile_dir={json.dumps(str(profile))}\nkey_file={json.dumps(str(key))}\n'
                      'max_parallel=1\npaused=true\nargs=[]\n')
        original = self.config.read_bytes()
        another = self.root.resolve() / 'second'
        subprocess.run(['git', 'init', '-q', str(another)], check=True)
        changed = original.replace(b'max_slots=4', b'max_slots=7').replace(
            b'max_parallel=1\npaused=true\nargs=[]',
            b'max_parallel=2\npaused=false\nargs=["--disallowedTools", "Edit"]') + (
            f'\n[[repositories]]\nname="second"\nbase={json.dumps(str(another))}\n'
            'host="git.example.com"\nproject_path="proj/second"\n').encode()
        before, after = guard.digest(original), guard.digest(changed)
        startup = self.read_operator(endpoint)['startup']

        def publish(raw, from_sha, **overrides):
            value = {'version': 1, 'install_plan_sha256': plan['install_plan_sha256'],
                     'from_config_sha256': from_sha, 'to_config_sha256': guard.digest(raw)}
            self.write_private(admission, {**value, **overrides})
            temporary = self.config.with_suffix('.next')
            temporary.write_bytes(raw)
            temporary.replace(self.config)
            child.send_signal(signal.SIGHUP)

        def loaded(expected, pending=(), *, rejected=None, error=None, lane_settings=None):
            deadline = time.monotonic() + 8
            observed = expected if rejected is None else guard.digest(rejected)
            status = {}
            while time.monotonic() < deadline:
                path = self.state / 'status.json'
                if path.exists():
                    status = json.loads(path.read_text())
                    details = status['config_reload']
                    if details['observed_source_sha256'] == observed:
                        self.assertEqual(details.get('error'), error)
                        self.assertEqual(details['loaded_source_sha256'], expected)
                        self.assertEqual(status['pending_restart_fields'], list(pending))
                        lane = next((row for row in status['agents'] if row['agent'] == 'fixture'), {})
                        if lane_settings is None or (lane.get('cap'), lane.get('paused')) == lane_settings:
                            return
                time.sleep(.025)
            self.fail(f'No matching reload status for {observed}: '
                      f'{status.get("config_reload")}, {status.get("agents")}')

        publish(changed, before)
        loaded(after, lane_settings=(2, False))
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['startup'], startup)
        self.assertEqual(reply['observation']['loaded_config_sha256'], after)

        binding = (self.state / guard.MARKER).read_bytes()
        signed = dispatch.read_bytes()
        accepted = admission.read_bytes()
        child.kill()
        child.wait(timeout=5)
        self.assertTrue(endpoint.is_socket())
        record = self.state / 'accepted-config-reload.json'
        saved = record.read_bytes()
        self.assertEqual(stat.S_IMODE(record.stat().st_mode), 0o600)
        staged = changed.replace(b'max_slots=7', b'max_slots=8')
        self.config.write_bytes(staged)
        self.write_private(admission, {**json.loads(accepted), 'from_config_sha256': after,
                                       'to_config_sha256': guard.digest(staged)})
        self.assertEqual(self.invoke(None, '--check').returncode, 2)
        protected = changed.replace(mesh_url.encode(), b'http://[::1]:1')
        self.config.write_bytes(protected)
        protected_sha = guard.digest(protected)
        self.write_private(admission, {**json.loads(accepted), 'to_config_sha256': protected_sha})
        self.write_private(record, {**json.loads(saved), 'loaded_sha256': protected_sha})
        self.assertEqual(self.invoke(None, '--check').returncode, 2)
        record.write_bytes(saved)
        self.config.write_bytes(changed)
        admission.unlink()
        self.assertEqual(self.invoke(None, '--check').returncode, 2)
        admission.write_bytes(accepted)
        child = self.start_operator_process(endpoint)
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['observation']['loaded_config_sha256'], after)
        self.assertEqual(reply['startup']['process']['pid'], child.pid)
        self.assertEqual((self.state / guard.MARKER).read_bytes(), binding)
        self.assertEqual(dispatch.read_bytes(), signed)
        startup = reply['startup']

        malformed = changed + b'\n[broken\n'
        publish(malformed, after)
        loaded(after, rejected=malformed, error='TOMLDecodeError')

        for protected, field in (
            (protected, 'runner.mesh_url'),
            (changed.replace(str(another).encode(), str(self.state.resolve()).encode()),
             'host_repositories.second.base'),
            (changed + (f'\n[[repositories]]\nname="private"\nbase={json.dumps(str(self.state.resolve()))}\n'
                        'host="git.example.com"\nproject_path="proj/private"\n').encode(),
             'host_repositories.private.base'),
            (changed.replace(b'[runner.lane_write_boundary]\n',
                             b'[runner.lane_write_boundary]\nsystem_dns=true\n'), 'runner.lane_write_boundary.system_dns'),
        ):
            with self.subTest(field=field):
                publish(protected, after)
                loaded(after, sorted(['lane_write_boundary', field]), rejected=protected)
                self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')

        for raw, field, wrong in (
            (changed + b'\n# wrong plan\n', 'install_plan_sha256', 'b' * 64),
            (changed + b'\n# wrong from\n', 'from_config_sha256', before),
            (changed + b'\n# wrong to\n', 'to_config_sha256', before),
        ):
            with self.subTest(field=field):
                if field == 'from_config_sha256':
                    publish(raw, wrong)
                else:
                    publish(raw, after, **{field: wrong})
                loaded(after, ['lane_write_boundary'], rejected=raw)
                self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')

        publish(original, after)
        loaded(before, lane_settings=(1, True))
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['startup'], startup)
        self.assertEqual(reply['observation']['loaded_config_sha256'], before)
        self.assertEqual(startup['process']['pid'], child.pid)
        self.assertFalse((self.state / 'pause.d/_all').exists())
        admission.unlink()
        self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')

    def test_supervisor_startup_provenance_matches_imports_and_rejects_drift(self):
        child, endpoint, approved, plan, source = self.start_operator_fixture()
        receipt = self.state / provenance.RECEIPT
        self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['operation'], provenance.OPERATION)
        self.assertEqual(reply['observation']['observer_uid'], plan['operator']['uid'])
        good = reply['startup']
        self.assertEqual(good['process']['pid'], child.pid)
        self.assertEqual(good['python_optimize'], 0)
        self.assertIs(good['source_preparation_enabled'], False)
        self.assertEqual(good['modules'], {
            name: {'path': str(source / (name + '.py')),
                   'sha256': hashlib.sha256((source / (name + '.py')).read_bytes()).hexdigest()}
            for name in provenance.MODULES})
        self.assertNotIn(str(self.config.resolve()), json.dumps(reply))
        self.assertEqual(self.read_operator(endpoint, b'unexpected')['error'], 'invalid_request')
        approved.unlink()
        self.assertEqual(self.read_operator(endpoint)['error'], 'peer_denied')
        approved.touch()

        for field, value in {'process': {'pid': child.pid, 'start': 'v2:1.000000'},
                             'source_preparation_enabled': True, 'argv_sha256': None,
                             'tree': 'b' * 64,
                             'modules': {**good['modules'], 'runner': good['modules']['config']}}.items():
            with self.subTest(field=field):
                self.write_private(receipt, {**good, field: value})
                self.assertEqual(self.read_operator(endpoint)['error'], 'receipt_mismatch')
        self.write_private(receipt, good)
        pin = self.state / provenance.PLAN
        self.write_private(pin, {**plan, 'git': {**plan['git'], 'sha256': 'b' * 64}})
        self.assertEqual(self.read_operator(endpoint)['error'], 'activation_mismatch')
        self.write_private(pin, plan)
        with (source / 'workspace_requests.py').open('a') as stream:
            stream.write('\n# changed after import\n')
        self.assertEqual(self.read_operator(endpoint)['error'], 'release_mismatch')
        child.terminate()
        child.wait(timeout=10)
        self.assertFalse(endpoint.exists())

    @unittest.skipIf(0 in (os.getuid(), os.geteuid()), 'requires a non-root service UID')
    def test_operator_admits_enrolled_root_and_refuses_service_uid(self):
        _, endpoint, approved, plan, _ = self.start_operator_fixture(operator_uid=0)
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['observation']['observer_uid'], 0)
        self.assertEqual(reply['observation']['service_uid'], plan['runtime']['service_uid'])
        approved.unlink()
        self.assertEqual(self.read_operator(endpoint),
                         {'version': 1, 'ok': False, 'error': 'peer_denied'})

    def test_provenance_route_off_by_default(self):
        child = subprocess.Popen(self.command(), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.children.append(child)
        status = self.state / 'status.json'
        deadline = time.monotonic() + 8
        while not status.exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertTrue(status.is_file())
        self.assertEqual(list(self.root.rglob('observe.sock')), [])
        self.assertFalse((self.state / provenance.RECEIPT).exists())

    def check_operator_binding(self, field, value, code):
        def tweak(plan):
            plan['runtime'][field] = value

        _, endpoint, _, _, _ = self.start_operator_fixture(tweak)
        self.assertEqual(self.read_operator(endpoint), {'version': 1, 'ok': False, 'error': code})

    def test_operator_refuses_wrong_service_uid(self):
        self.check_operator_binding('service_uid', os.geteuid() + 2, 'uid_mismatch')

    def test_operator_refuses_wrong_process_executable(self):
        self.check_operator_binding('process_executable_sha256', 'b' * 64, 'interpreter_mismatch')

    def test_operator_refuses_wrong_argv(self):
        self.check_operator_binding('argv_sha256', 'b' * 64, 'argv_mismatch')

    def test_operator_refuses_wrong_cwd(self):
        self.check_operator_binding('cwd', str(self.root.resolve()), 'cwd_mismatch')

    def test_operator_refuses_wrong_launch_environment(self):
        self.check_operator_binding('launch_env_sha256', 'b' * 64, 'env_mismatch')

    def test_operator_refuses_wrong_effective_python_optimization(self):
        _, endpoint, _, _, _ = self.start_operator_fixture(python_optimize='1')
        self.assertEqual(self.read_operator(endpoint),
                         {'version': 1, 'ok': False, 'error': 'python_optimization_mismatch'})

    def test_operator_reports_matching_effective_python_optimization(self):
        def tweak(plan):
            plan['runtime']['python_optimize'] = 3

        _, endpoint, _, _, _ = self.start_operator_fixture(tweak, python_optimize='3')
        reply = self.read_operator(endpoint)
        self.assertTrue(reply['ok'], reply)
        self.assertEqual(reply['startup']['python_optimize'], 3)

    def test_operator_refuses_enabled_source_preparation(self):
        with self.config.open('a') as stream:
            stream.write('source_preparation_enabled=true\n')
        _, endpoint, _, _, _ = self.start_operator_fixture()
        self.assertEqual(self.read_operator(endpoint),
                         {'version': 1, 'ok': False, 'error': 'startup_flag_mismatch'})

    def test_existing_cli_launch_actually_uses_guard(self):
        env = dict(os.environ, PYTHONPATH=str(self.release / 'src'))
        command = [sys.executable, '-m', 'mesh_runner.cli', 'once',
                   '--config', str(self.config), '--log-level', 'WARNING']
        first = subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertTrue((self.state / guard.MARKER).is_file())
        self.make_pending()
        second = subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(second.returncode, 0, second.stderr)
        changed = self.config.read_text() + '\n# changed configured target binding\n'
        self.config.write_text(changed)
        # the same release reads its own journal: a config change enters with the row still pending
        third = subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(third.returncode, 0, third.stderr)
        self.assertEqual(json.loads((self.state / guard.MARKER).read_text())['config_sha256'],
                         guard.digest(changed.encode()))
        self.assertTrue(guard.pending(self.state))

    def test_actual_controller_sigkill_then_same_target_exec(self):
        p = subprocess.Popen(self.command(), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.children.append(p)
        deadline = time.monotonic() + 10
        while not (self.state / 'runner.sqlite').exists() and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertIsNone(p.poll())
        # Existing singleton really fences a second launch, independently of PID.
        refused = self.invoke(None, '--check')
        self.assertEqual(refused.returncode, 2)
        self.assertIn('runner-already-owns-state', refused.stderr)
        os.kill(p.pid, signal.SIGKILL)
        p.wait(timeout=5)
        self.make_pending()
        restarted = self.invoke(None, '--once')
        self.assertEqual(restarted.returncode, 0, restarted.stderr)
        self.assertTrue(guard.pending(self.state))

    def test_different_target_pending_denied_but_clear_target_allowed(self):
        self.assertEqual(self.invoke(None, '--once').returncode, 0)
        other = self.root / 'other'
        shutil.copytree(self.release, other)
        self.make_pending()
        before = (self.state / guard.MARKER).read_bytes()
        result = self.invoke(other, '--once')
        self.assertEqual(result.returncode, 2)
        self.assertIn('pending-delivery-target-change', result.stderr)
        self.assertEqual((self.state / guard.MARKER).read_bytes(), before)
        store = Store(self.state / 'runner.sqlite')
        for a in store.by_state('fixture', ('unknown',)):
            store.update(a, state='completed', wait={})
        store.db.close()
        self.assertEqual(self.invoke(other, '--once').returncode, 0)

    def own_guard(self, release, *extra):
        program = release / 'src/mesh_runner/launch_guard.py'
        return subprocess.run([sys.executable, str(program), '--target-release', str(release),
                               '--config', str(self.config), *extra], text=True, capture_output=True, timeout=15)

    def test_new_target_takes_pending_rows_over_through_its_own_guard(self):
        self.assertEqual(self.invoke(None, '--once').returncode, 0)
        other = self.root / 'other'
        shutil.copytree(self.release, other)
        # a different tree: the next release
        module = other / 'src/mesh_runner/__init__.py'
        module.write_text(module.read_text() + '\n# next release\n')
        self.make_pending()
        self.make_pending(intent=False)
        result = self.own_guard(other, '--once')
        self.assertEqual(result.returncode, 0, result.stderr)
        marker = json.loads((self.state / guard.MARKER).read_text())
        self.assertEqual(marker['release'], str(other.resolve()))
        self.assertEqual(marker['tree'], guard.target_identity(other))
        self.assertTrue(guard.pending(self.state))          # nothing was declared safe: the rows stay pending
        # and the way back is the same move
        back = self.own_guard(self.release, '--once')
        self.assertEqual(back.returncode, 0, back.stderr)
        self.assertEqual(json.loads((self.state / guard.MARKER).read_text())['release'], str(self.release.resolve()))

    def test_pending_rows_do_not_cross_a_journal_contract_change(self):
        self.assertEqual(self.invoke(None, '--once').returncode, 0)
        other = self.root / 'other'
        shutil.copytree(self.release, other)
        self.make_pending()
        marker = self.state / guard.MARKER
        activated = json.loads(marker.read_text())
        # the previously activated release declared another journal contract
        foreign = self.root / 'foreign'
        (foreign / 'src/mesh_runner').mkdir(parents=True)
        (foreign / 'src/mesh_runner/launch_guard.py').write_text('CAPABILITY = 2\n')
        marker.write_text(json.dumps({**activated, 'release': str(foreign)}))
        result = self.own_guard(other, '--once')
        self.assertEqual(result.returncode, 2)
        self.assertIn('pending-delivery-target-change', result.stderr)
        # ... or is gone, so nobody can say what it wrote
        marker.write_text(json.dumps({**activated, 'release': str(self.root / 'removed')}))
        self.assertEqual(self.own_guard(other, '--once').returncode, 2)
        # ... or belonged to another state
        marker.write_text(json.dumps({**activated, 'state': str(self.root / 'elsewhere')}))
        self.assertEqual(self.own_guard(other, '--once').returncode, 2)
        self.assertTrue(guard.pending(self.state))

    def test_unknown_row_without_intent_also_fences_target_change(self):
        self.assertEqual(self.invoke(None, '--once').returncode, 0)
        self.make_pending(intent=False)
        other = self.root / 'other'
        shutil.copytree(self.release, other)
        self.assertEqual(self.invoke(other, '--once').returncode, 2)

    def test_old_and_unknown_capability_target_denied(self):
        other = self.root / 'old'
        (other / 'src/mesh_runner').mkdir(parents=True)
        self.assertEqual(self.invoke(other, '--once').returncode, 2)
        (other / 'src/mesh_runner/launch_guard.py').write_text('CAPABILITY = 987\n')
        result = self.invoke(other, '--once')
        self.assertEqual(result.returncode, 2)
        self.assertIn('target-capability-unsupported', result.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())

    def test_check_does_not_activate_or_replace_binding(self):
        result = self.invoke(None, '--check')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())
        self.assertEqual(self.invoke(None, '--once').returncode, 0)
        old = (self.state / guard.MARKER).read_bytes()
        other = self.root / 'other'
        shutil.copytree(self.release, other)
        self.assertEqual(self.invoke(other, '--check').returncode, 0)
        self.assertEqual((self.state / guard.MARKER).read_bytes(), old)

    def headless_config(self, runner_settings=""):
        # Darwin's Unix sockets need short physical paths.
        sockets = tempfile.TemporaryDirectory(prefix='guard-peer-', dir='/tmp')
        self.addCleanup(sockets.cleanup)
        endpoint = Path(sockets.name).resolve() / 'query'
        wrapper = self.root.resolve() / 'review-wrapper'
        wrapper.write_bytes(b'#!/bin/sh\nexec /usr/bin/sandbox-exec -p "(version 1)(deny default)" /usr/bin/true "$@"\n')
        wrapper.chmod(0o700)
        base = self.config.read_text().replace('http://invalid.local', 'http://[::1]:1')
        self.config.write_text(base + runner_settings + f'''
[runner.artifact_peer_admission]
socket = {json.dumps(str(endpoint))}
[runner.artifact_peer_admission.broker_sockets]
review = {json.dumps(str(endpoint.with_name('broker')))}
[[agents]]
name = "review"
harness = "codex"
launch_mode = "headless"
profile_dir = {json.dumps(str(self.root / 'profile'))}
binary = {json.dumps(str(wrapper))}
key_env = "FIXTURE_MESH_KEY"
paused = true
''')
        # Observe the real parser and constructor in the exec child. Atomic swaps on
        # the parser's call and return place the race without timing or production hooks.
        (self.release / 'src/sitecustomize.py').write_text('''
import json
import os
from pathlib import Path
import sys

if "_MESH_RUNNER_GUARDED_LOCK" in os.environ:
    config = Path(sys.argv[sys.argv.index("--config") + 1])
    trace = Path(os.environ["FIXTURE_TRACE"])
    if os.environ.get("FIXTURE_DROP_RECEIPT"):
        handoff = json.loads(os.environ["_MESH_RUNNER_GUARDED_LOCK"])
        handoff.pop("verified_config_sha256", None)
        os.environ["_MESH_RUNNER_GUARDED_LOCK"] = json.dumps(handoff)

    def observe(frame, event, result):
        module = frame.f_globals.get("__name__")
        name = frame.f_code.co_name
        if module == "mesh_runner.config" and name == "load":
            if event == "call" and config.with_suffix(".changed").is_file():
                os.replace(config.with_suffix(".changed"), config)
            if event == "return" and result is not None:
                trace.write_text(result.native_config_preimage + "\\n")
                if config.with_suffix(".original").is_file():
                    os.replace(config.with_suffix(".original"), config)
        if module == "mesh_runner.runner" and name == "__init__" and event == "call":
            if type(frame.f_locals["self"]).__name__ == "Runner":
                with trace.open("a") as out:
                    out.write("Runner\\n")

    sys.setprofile(observe)
''')
        trace = self.root / 'trace'
        env = dict(os.environ, FIXTURE_MESH_KEY='fixture', FIXTURE_TRACE=str(trace))
        pins = self.config.with_suffix('.toml.headless-wrapper-pins.json')
        pins.write_text(json.dumps({'review': {'path': str(wrapper), 'sha256': guard.digest(wrapper.read_bytes())}}))
        return env, endpoint, trace, wrapper, pins

    @unittest.skipUnless(sys.platform == 'darwin', 'real Darwin peer query listener')
    def test_headless_guard_runs_with_verified_config_and_opens_query(self):
        env, endpoint, trace, _, pins = self.headless_config()
        self.assert_verified_peer_query(env, endpoint, trace, {'codex': json.loads(pins.read_text())['review']})

    def assert_verified_peer_query(self, env, endpoint, trace, routes, *, command=None):
        command = command or self.command()
        checked = subprocess.run([*command, '--check'], env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(checked.returncode, 0, checked.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())
        p = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.children.append(p)
        until = time.monotonic() + 8
        while p.poll() is None and not endpoint.is_socket() and time.monotonic() < until:
            time.sleep(0.02)
        if p.poll() is not None:
            self.fail(p.stderr.read().decode())
        self.assertTrue(endpoint.is_socket())
        binding = json.loads((self.state / guard.MARKER).read_text())
        parsed, constructed = trace.read_text().splitlines()
        self.assertEqual(constructed, 'Runner')
        self.assertEqual(parsed, guard.digest(self.config.read_bytes()))
        self.assertEqual(parsed, binding['config_sha256'])
        self.assertEqual(parsed, binding['verified_config_sha256'])
        self.assertEqual(binding['verified_headless_routes'], {'review': routes})

    @unittest.skipUnless(sys.platform == 'darwin', 'real Darwin peer query listener')
    def test_routed_headless_guard_hands_off_verified_routes_and_opens_query(self):
        env, endpoint, trace, _, pins = self.routed_headless_config(alternate=True)
        self.assert_verified_peer_query(env, endpoint, trace, json.loads(pins.read_text())['review']['routes'])

    def routed_headless_config(self, *, alternate):
        env, endpoint, trace, wrapper, pins = self.headless_config()
        data = self.config.read_text()
        old_pin = json.loads(pins.read_text())['review']
        zcode = wrapper.with_name('zcode-wrapper')
        shutil.copy2(wrapper, zcode)
        zcode_pin = {'path': str(zcode), 'sha256': guard.digest(zcode.read_bytes())}
        routes = {'zcode': zcode_pin}
        if alternate:
            routes['codex'] = old_pin
            data += f'\n[agents.alt.zcode]\nbinary = {json.dumps(str(zcode))}\n'
        else:
            data = data.replace('harness = "codex"', 'harness = "zcode"')
            data = data.replace(str(wrapper), str(zcode))
        self.config.write_text(data)
        pins.write_text(json.dumps({'review': {'routes': routes}}))
        return env, endpoint, trace, zcode, pins

    def assert_routed_headless_check(self, *, alternate):
        env, _, _, _, _ = self.routed_headless_config(alternate=alternate)
        checked = subprocess.run(self.command(None, '--check'), env=env, capture_output=True,
                                 text=True, timeout=15)
        self.assertEqual(checked.returncode, 0, checked.stderr)

    def test_headless_guard_accepts_pinned_zcode_primary(self):
        self.assert_routed_headless_check(alternate=False)

    def test_headless_guard_accepts_pinned_zcode_alternate(self):
        self.assert_routed_headless_check(alternate=True)

    def test_headless_guard_refuses_unpinned_alternate(self):
        env, endpoint, _, _, _ = self.routed_headless_config(alternate=True)
        with self.config.open('a') as out:
            out.write('\n[agents.alt.claude]\nbinary = "/usr/bin/true"\n')
        self.assert_headless_refused(env, endpoint, 'headless-route-mismatch')

    def test_headless_guard_refuses_changed_alternate_wrapper(self):
        env, endpoint, _, zcode, _ = self.routed_headless_config(alternate=True)
        zcode.write_bytes(zcode.read_bytes() + b'\n# changed\n')
        self.assert_headless_refused(env, endpoint, 'headless-wrapper-mismatch')

    def test_headless_config_swap_is_refused_before_runner(self):
        env, endpoint, trace, _, _ = self.headless_config()
        original = self.config.read_bytes()
        changed = original + b'\n# substituted before parse\n'
        for restore in (False, True):
            with self.subTest(restore=restore):
                self.config.write_bytes(original)
                self.config.with_suffix('.changed').write_bytes(changed)
                if restore:
                    self.config.with_suffix('.original').write_bytes(original)
                self.assert_headless_refused(env, endpoint, 'verified-config-mismatch')
                self.assertEqual(trace.read_text().splitlines(), [guard.digest(changed)])
                self.assertEqual(self.config.read_bytes(), original if restore else changed)

    def assert_headless_refused(self, env, endpoint, reason):
        p = subprocess.Popen(self.command(), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.children.append(p)
        until = time.monotonic() + 8
        while p.poll() is None and not endpoint.exists() and time.monotonic() < until:
            time.sleep(0.02)
        if endpoint.exists():
            self.fail(f'peer query opened for {reason}')
        self.assertEqual(p.poll(), 2)
        self.assertIn(reason, p.stderr.read().decode())
        self.assertFalse((self.state / 'runner.sqlite').exists())

    def test_headless_guard_requires_pins_and_refuses_changed_wrapper(self):
        env, endpoint, trace, wrapper, pins = self.headless_config()
        pinned = pins.read_bytes()
        pins.unlink()
        self.assert_headless_refused(env, endpoint, 'headless-enrollment-unverified')
        pins.write_bytes(pinned)
        wrapper.write_bytes(wrapper.read_bytes() + b'\n# changed\n')
        self.assert_headless_refused(env, endpoint, 'headless-wrapper-mismatch')
        self.assertFalse(trace.exists())
        self.assertFalse((self.state / guard.MARKER).exists())
        self.assertFalse((self.state / 'runner.sqlite').exists())
        self.assertFalse(endpoint.exists())

    def guarded_headless_config(self):
        env, endpoint, trace, wrapper, pins = self.routed_headless_config(alternate=False)
        state = endpoint.parent / 'state'
        self.state = state
        state.mkdir(mode=0o700, exist_ok=True)
        pool = self.root.resolve() / 'pool'
        pool.mkdir()
        broker_dir = endpoint.parent / 'b'
        broker_dir.mkdir(mode=0o700)
        broker_path = broker_dir / 's'
        broker = socket.socket(socket.AF_UNIX)
        self.addCleanup(broker.close)
        broker.bind(str(broker_path))
        broker_path.chmod(0o600)
        raw = self.config.read_text().replace('state_dir=', f'workspace_pool_root={json.dumps(str(pool))}\nstate_dir=')
        raw = raw.replace(json.dumps(str(self.root / 'state')), json.dumps(str(state)))
        raw = raw.replace(str(endpoint.with_name('broker')), str(broker_path))
        raw = raw.replace(str(endpoint), str(state / 'query'))
        self.config.write_text(raw + f'''
[runner.lane_write_boundary]
protected_paths = {json.dumps([str(broker_dir), str(wrapper), str(pins.resolve())])}
tmux_socket = {json.dumps(str(state / 'tmux'))}
provenance_socket = {json.dumps(str(state / 'operator' / 'read'))}
[runner.lane_write_boundary.lane_unix_sockets]
review = {json.dumps([str(broker_path)])}
''')
        (state / 'operator').mkdir(mode=0o700)
        wrapper.write_bytes(b'#!/bin/sh\nexec /usr/bin/true "$@"\n')
        route = {'path': str(wrapper), 'sha256': guard.digest(wrapper.read_bytes()), 'confinement': 'supervisor'}
        pins.write_text(json.dumps({'review': {'routes': {'zcode': route}}}))
        return env, state / 'query', trace, wrapper, pins

    def guarded_headless_dispatch(self, env):
        projection = self.root / 'dispatch.json'
        delta = self.root / 'reload.json'
        env.update(PYTHONPATH=str(self.release / 'src'), FIXTURE_DISPATCH=str(projection),
                   FIXTURE_RELOAD=str(delta))
        with (self.release / 'src/sitecustomize.py').open('a') as out:
            out.write('''
if "FIXTURE_DISPATCH" in os.environ:
    from mesh_runner import launch_guard
    launch_guard.read_dispatch_admission = Path(os.environ["FIXTURE_DISPATCH"]).read_bytes
    launch_guard.read_config_reload_admission = Path(os.environ["FIXTURE_RELOAD"]).read_bytes
''')
        inspected = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        binding = json.loads(inspected.stdout)
        projection.write_text(json.dumps({'version': 1, 'install_plan_sha256': 'a' * 64, 'binding': binding}))
        command = [sys.executable, '-c', 'from mesh_runner.launch_guard import main; raise SystemExit(main())',
                   *self.command()[2:]]
        return command, binding, delta

    @unittest.skipUnless(sys.platform == 'darwin', 'real Darwin peer query listener')
    def test_guarded_headless_uses_reviewed_pin_and_opens_query(self):
        env, endpoint, trace, wrapper, pins = self.guarded_headless_config()
        routes = json.loads(pins.read_text())['review']['routes']
        command, binding, _ = self.guarded_headless_dispatch(env)
        self.assertEqual(binding['verified_headless_routes'], {'review': routes})
        original_wrapper = wrapper.read_bytes()
        original_pins = pins.read_bytes()
        wrapper.write_bytes(original_wrapper + b'\n# another enrollment\n')
        repinned = {'zcode': {**routes['zcode'], 'sha256': guard.digest(wrapper.read_bytes())}}
        pins.write_text(json.dumps({'review': {'routes': repinned}}))
        refused = subprocess.run([*command, '--check'], env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn(guard.DISPATCH_UNVERIFIED, refused.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())
        wrapper.write_bytes(original_wrapper)
        pins.write_bytes(original_pins)
        self.assert_verified_peer_query(env, endpoint, trace, routes, command=command)
        self.assertEqual(json.loads((self.state / guard.MARKER).read_text())[guard.DISPATCH_PLAN_SHA256], 'a' * 64)

    @unittest.skipUnless(sys.platform == 'darwin', 'real Darwin peer query listener')
    def test_guarded_interactive_lane_with_headless_task_route_requires_reviewed_pins(self):
        env, endpoint, trace, wrapper, pins = self.guarded_headless_config()
        raw = self.config.read_text()
        raw = raw.replace('harness = "zcode"', 'harness = "claude"')
        raw = raw.replace('launch_mode = "headless"', 'launch_mode = "interactive"')
        raw = raw.replace(f'binary = {json.dumps(str(wrapper))}', 'binary = "/usr/bin/true"')
        raw = raw.replace('[[agents]]', f"""
[runner.artifact_peer_admission.headless_task_routes.review]
binary = {json.dumps(str(wrapper))}
task_ids = ["00000000-0000-4000-8000-000000000001"]
[[agents]]""")
        raw += '\n[agents.alt.codex]\nbinary = "/usr/bin/true"\n'
        self.config.write_text(raw)
        routes = {'codex': json.loads(pins.read_text())['review']['routes']['zcode']}
        original_pins = json.dumps({'review': {'routes': routes}})
        pins.write_text(original_pins)
        command, binding, _ = self.guarded_headless_dispatch(env)
        self.assertEqual(binding['verified_headless_routes'], {'review': routes})
        pins.write_text('{}')
        refused = subprocess.run([*command, '--check'], env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(refused.returncode, 2, refused.stderr)
        self.assertIn('headless-enrollment-unverified', refused.stderr)
        self.assertFalse(endpoint.exists())
        pins.write_text(original_pins)
        self.assert_verified_peer_query(env, endpoint, trace, routes, command=command)

    def assert_headless_selector_inputs(self, config, status, signed_binding, expected_sha):
        with patch.dict(os.environ, {'FIXTURE_MESH_KEY': 'fixture'}):
            cfg = load(config)
        marker = json.loads((self.state / guard.MARKER).read_text())
        self.assertEqual(status['receipt']['cfg_sha256'], config_receipt.digest(cfg))
        self.assertEqual(marker['config'], str(config.resolve()))
        self.assertEqual(marker['release'], str(self.release.resolve()))
        self.assertEqual(marker['config_sha256'], signed_binding['config_sha256'])
        self.assertEqual(marker[headless_enrollment.VERIFIED_CONFIG], expected_sha)
        self.assertEqual(marker[headless_enrollment.VERIFIED_ROUTES],
                         signed_binding[headless_enrollment.VERIFIED_ROUTES])
        self.assertEqual(headless_enrollment.verify_enrollment(config.read_bytes(), config),
                         (expected_sha, marker[headless_enrollment.VERIFIED_ROUTES]))

    @unittest.skipUnless(sys.platform == 'darwin', 'real Darwin peer query listener')
    def test_guarded_headless_selector_binding_survives_reload_and_restart(self):
        env, endpoint, _, _, _ = self.guarded_headless_config()
        original = self.config.read_bytes().replace(b'paused = true', b'max_parallel = 1\npaused = true')
        original = original.replace(b'[runner]\n', b'[runner]\npoll_seconds=1\n')
        original = original.replace(b'http://[::1]:1', self.fixture_mesh_url().encode())
        self.config.write_bytes(original)
        command, binding, admission = self.guarded_headless_dispatch(env)
        before = guard.digest(original)
        candidate = original.replace(b'max_parallel = 1', b'max_parallel = 2')
        after = guard.digest(candidate)

        def start():
            check = subprocess.run([*command, '--check'], env=env, capture_output=True, text=True, timeout=15)
            self.assertEqual(check.returncode, 0, check.stderr)
            child = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            self.children.append(child)
            return child

        def loaded(child, digest, cap):
            deadline = time.monotonic() + 20
            status = {}
            while child.poll() is None and time.monotonic() < deadline:
                status_path = self.state / 'status.json'
                if endpoint.is_socket() and status_path.exists():
                    status = json.loads(status_path.read_text())
                    if (status['receipt']['pid'] == child.pid
                            and status['config_reload']['loaded_source_sha256'] == digest
                            and any(row.get('cap') == cap for row in status['agents'])):
                        return status
                time.sleep(.025)
            if child.poll() is None:
                child.kill()
            _, errors = child.communicate(timeout=5)
            self.fail(f'Runner did not report the expected loaded configuration: {status!r}\n{errors.decode()}')

        child = start()
        self.assert_headless_selector_inputs(self.config, loaded(child, before, 1), binding, before)
        self.write_private(admission, {'version': 1, 'install_plan_sha256': 'a' * 64,
                                       'from_config_sha256': before, 'to_config_sha256': after})
        replacement = self.config.with_suffix('.next')
        replacement.write_bytes(candidate)
        replacement.replace(self.config)
        child.send_signal(signal.SIGHUP)
        self.assert_headless_selector_inputs(self.config, loaded(child, after, 2), binding, after)
        child.kill()
        child.wait(timeout=5)
        child = start()
        self.assert_headless_selector_inputs(self.config, loaded(child, after, 2), binding, after)

    def test_guarded_headless_refuses_wrapper_and_route_drift(self):
        _, _, _, wrapper, pins = self.guarded_headless_config()
        original = wrapper.read_bytes()
        wrapper.write_bytes(original + b'\n# drift\n')
        checked = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(checked.returncode, 2, checked.stderr)
        self.assertIn('headless-wrapper-mismatch', checked.stderr)
        wrapper.write_bytes(original)
        raw = self.config.read_text()
        for changed in (raw.replace('harness = "zcode"', 'harness = "claude"'),
                        raw.replace(str(wrapper), str(Path('/usr/bin/true')), 1)):
            self.config.write_text(changed)
            checked = self.invoke(None, '--inspect-lane-boundary')
            self.assertEqual(checked.returncode, 2, checked.stderr)
            self.assertIn('headless-route-mismatch', checked.stderr)
        self.config.write_text(raw)
        legacy = json.loads(pins.read_text())
        del legacy['review']['routes']['zcode']['confinement']
        pins.write_text(json.dumps(legacy))
        checked = self.invoke(None, '--inspect-lane-boundary')
        self.assertEqual(checked.returncode, 2, checked.stderr)
        self.assertIn('headless-enrollment-unverified', checked.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())

    def test_headless_guard_refuses_alternative_route(self):
        env, endpoint, trace, _, _ = self.headless_config()
        with self.config.open('a') as out:
            out.write('task_route_harnesses = ["claude"]\n')
        self.assert_headless_refused(env, endpoint, 'headless-route-mismatch')
        self.assertFalse(trace.exists())

    def test_headless_cli_requires_guard_receipt(self):
        env, endpoint, trace, _, _ = self.headless_config()
        self.assert_headless_refused(dict(env, FIXTURE_DROP_RECEIPT='1'), endpoint,
                                     'headless-enrollment-unverified')
        self.assertEqual(trace.read_text().splitlines(), [guard.digest(self.config.read_bytes())])

    def rejected_handoff(self, value, fd, config=None):
        env = dict(os.environ, PYTHONPATH=str(self.release / 'src'))
        env[guard.HANDOFF] = json.dumps(value)
        code = 'from mesh_runner.config import ConfigError, load; from mesh_runner.runner import Runner; Runner(load(__import__("sys").argv[1]))'
        result = subprocess.run([sys.executable, '-c', code, str(config or self.config)], env=env,
                                pass_fds=(fd,), capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('inherited-singleton-invalid', result.stderr)
        self.assertFalse((self.state / 'runner.sqlite').exists())

    def test_config_cas_race_after_prepare_before_runner_rejected(self):
        lock, value = guard.prepare(self.release, self.config)
        try:
            self.config.write_text(self.config.read_text() + '\n# changed after handoff\n')
            self.rejected_handoff(value, lock.fileno())
        finally:
            lock.close()

    def test_tree_cas_race_after_prepare_before_runner_rejected(self):
        lock, value = guard.prepare(self.release, self.config)
        try:
            p = self.release / 'src/mesh_runner/__init__.py'
            p.write_text(p.read_text() + '\n# changed after handoff\n')
            self.rejected_handoff(value, lock.fileno())
        finally:
            lock.close()

    def test_same_inode_unheld_fd_rejected(self):
        lock, value = guard.prepare(self.release, self.config)
        lock.close()
        fd = os.open(self.state / 'runner.lock', os.O_RDWR)
        try:
            self.rejected_handoff({**value, 'fd': fd}, fd)
        finally:
            os.close(fd)

    def test_wrong_inode_or_fabricated_fd_rejected(self):
        lock, value = guard.prepare(self.release, self.config)
        try:
            fd = os.open(self.root / 'wrong', os.O_CREAT | os.O_RDWR, 0o600)
            try:
                self.rejected_handoff({**value, 'fd': fd}, fd)
                self.rejected_handoff({**value, 'fd': 99999}, fd)
            finally:
                os.close(fd)
        finally:
            lock.close()

    def test_implicit_state_or_unbound_pending_denied(self):
        self.config.write_text('[runner]\nmesh_url="http://invalid.local"\n')
        self.assertEqual(self.invoke(None, '--check').returncode, 2)
        self.config.write_text('[runner]\nmesh_url="http://invalid.local"\nstate_dir=' + json.dumps(str(self.state)) + '\n')
        self.state.mkdir()
        self.make_pending()
        result = self.invoke(None, '--once')
        self.assertEqual(result.returncode, 2)
        self.assertIn('pending-delivery-target-change', result.stderr)
