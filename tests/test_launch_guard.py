"""Real SQLite, exec and inherited singleton tests; no internal mocks."""
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace

from mesh_runner import launch_guard as guard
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

    def headless_config(self):
        # Darwin's Unix sockets need short physical paths.
        sockets = tempfile.TemporaryDirectory(prefix='guard-peer-', dir='/tmp')
        self.addCleanup(sockets.cleanup)
        endpoint = Path(sockets.name).resolve() / 'query'
        wrapper = self.root.resolve() / 'review-wrapper'
        wrapper.write_bytes(b'#!/bin/sh\nexec /usr/bin/sandbox-exec -p "(version 1)(deny default)" /usr/bin/true "$@"\n')
        wrapper.chmod(0o700)
        base = self.config.read_text().replace('http://invalid.local', 'http://[::1]:1')
        self.config.write_text(base + f'''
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
        env, endpoint, trace, _, _ = self.headless_config()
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
