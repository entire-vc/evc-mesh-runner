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
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
import uuid
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mesh_runner import launch_guard as guard
from mesh_runner import supervisor_provenance as provenance
from mesh_runner.store import Store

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
        source.write_text(nested_fixture + '\n[[agents]]\nname="missing-owner"\n')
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
                f'[runner.lane_write_boundary.lane_unix_sockets]\n'
                f'fixture={json.dumps([str(endpoint)])}\n'
                '[[agents]]\nname="fixture"\n[[agents]]\nname="neighbor"\n'
            )
            binding = {"state": str(state), "config_sha256": guard.digest(source.read_bytes()),
                       "tree": guard.target_identity(release)}
            guard.verify_activation_inputs(release, source, binding)
            settings = lane_write_policy.parse_settings(
                tomllib.loads(source.read_text())['runner']['lane_write_boundary'])
            owners = ('fixture', 'neighbor')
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

    def start_operator_fixture(self, tweak=None, *, python_optimize=None, operator_uid=None,
                               dispatch_admission=None):
        def artifact(path):
            path = path.resolve()
            return {'path': str(path), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}

        self.state.mkdir(mode=0o700)
        source = self.release.resolve() / 'src/mesh_runner'
        module = source / 'source_authority.py'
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
        child = subprocess.Popen([interpreter['path'], *self.command()[1:]], cwd=self.release,
                                 env=child_env,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.children.append(child)
        deadline = time.monotonic() + 10
        while not endpoint.exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(.02)
        if not endpoint.exists():
            child.terminate()
            _, errors = child.communicate(timeout=10)
            receipt_exists = (self.state / provenance.RECEIPT).is_file()
            self.fail(f'operator socket missing (receipt={receipt_exists}, '
                      f'path_bytes={len(os.fsencode(endpoint))}, '
                      f'parent_mode={endpoint_dir.stat().st_mode & 0o777:o}): '
                      f'{errors.decode(errors="replace")}')
        return child, endpoint, approved, plan, source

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
        with (source / 'source_git.py').open('a') as stream:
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

    def assert_verified_peer_query(self, env, endpoint, trace, routes):
        checked = subprocess.run(self.command(None, '--check'), env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(checked.returncode, 0, checked.stderr)
        self.assertFalse((self.state / guard.MARKER).exists())
        p = subprocess.Popen(self.command(), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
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

    def test_headless_enrollment_conflicts_with_supervisor_write_boundary(self):
        state = self.state.resolve()
        state.mkdir(mode=0o700, exist_ok=True)
        pool = state.parent / 'pool'
        pool.mkdir()
        env, endpoint, trace, wrapper, _ = self.headless_config(
            '\nworkspace_pool_root=' + json.dumps(str(pool)) + '\n')
        with self.config.open('a') as out:
            out.write('\n[runner.lane_write_boundary]\n'
                      + 'protected_paths=' + json.dumps([str(wrapper)]) + '\n'
                      + 'tmux_socket=' + json.dumps(str(state / 'tmux')) + '\n'
                      + 'provenance_socket=' + json.dumps(str(state / 'operator')) + '\n')
        self.assert_headless_refused(env, endpoint, 'lane-write-boundary-pinned-wrapper-unsupported')
        self.assertFalse(trace.exists())
        self.assertFalse((state / guard.MARKER).exists())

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
        code = 'from mesh_runner.config import load; from mesh_runner.runner import Runner; Runner(load(__import__("sys").argv[1]))'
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
