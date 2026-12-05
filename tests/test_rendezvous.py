"""Held native process tests. No consumer, credentials or Mesh writes are exercised."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from mesh_runner import rendezvous
from mesh_runner.adapters.base import proc_stamp
from mesh_runner.adapters.base import Adapter, Launch
from mesh_runner.interactive import write_delivery, read_delivery


class RendezvousTests(unittest.TestCase):
    def setUp(self):
        # Short paths also fit Darwin's sockaddr_un limit.
        self.tmp = tempfile.TemporaryDirectory(prefix='rv-', dir='/tmp')
        self.root = Path(self.tmp.name)
        self.root.chmod(0o700)
        self.endpoint = self.root / 'control.sock'
        self.binding = dict(version=1, rendezvous_id=str(uuid.uuid4()), agent='worker',
                            task=str(uuid.uuid4()), attempt=str(uuid.uuid4()),
                            session=str(uuid.uuid4()), checkout_generation='7',
                            context_sha256='a' * 64, owner_url='https://example.test/decision',
                            created=int(time.time()), expires=int(time.time()) + 15)
        self.procs = []
        self.windows = []

    def tearDown(self):
        for w, thread in self.windows:
            w.cancel()
            thread.join(3)
            self.assertFalse(thread.is_alive(), 'supervisor did not close')
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
            if proc.stdin is not None and proc.stdin.closed:
                proc.stdin = None
            proc.communicate(timeout=3)
        self.tmp.cleanup()

    def native(self, code):
        p = subprocess.Popen([sys.executable, '-c', code], stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True)
        self.procs.append(p)
        return p

    def start(self, *, binding=None, parent_fd=None, after_ack=''):
        binding = binding or self.binding
        w = rendezvous.Window(self.endpoint, binding, parent_fd=parent_fd)
        p = self.native('from mesh_runner.rendezvous import exchange; import json, os; '
                        f'r = exchange({str(self.endpoint)!r}, '
                        f'{dict(version=1, op="join", rendezvous_id=binding["rendezvous_id"])!r}, '
                        'timeout=20); print(json.dumps(r), flush=True); ' + after_ack)
        held = threading.Event()
        result = []
        thread = threading.Thread(target=lambda: result.append(w.run(p, on_held=lambda _: held.set())))
        thread.start()
        self.windows.append((w, thread))
        self.assertTrue(held.wait(3), 'ordinary child never joined')
        return w, p, thread, result

    def request(self, op, **extra):
        return rendezvous.exchange(self.endpoint, dict(version=1, op=op,
                                   rendezvous_id=self.binding['rendezvous_id'], **extra), timeout=3)

    def ack(self, identity, **extra):
        return self.request('admit', identity_sha256=rendezvous.digest(identity),
                            decision_url='https://example.test/live-decision',
                            registration_sha256='b' * 64, **extra)

    def test_child_really_waits_and_snapshot_is_only_metadata(self):
        w, p, thread, result = self.start()
        snap = self.request('snapshot')
        self.assertEqual(snap['state'], 'held')
        ident = snap['identity']
        self.assertEqual(ident['native_pid'], p.pid)
        self.assertEqual(ident['native_stamp'], proc_stamp(p.pid))
        self.assertEqual(ident['join_pid'], p.pid)
        self.assertEqual(ident['supervisor_pid'], os.getpid())
        self.assertEqual(ident['binding'], self.binding)
        self.assertIsNone(p.poll())
        self.assertTrue(thread.is_alive())
        self.assertNotIn('argv', json.dumps(snap))
        self.assertNotIn('env', json.dumps(snap))
        self.assertEqual(self.request('snapshot')['identity'], ident)

    def test_nonroot_cannot_admit_or_cancel(self):
        if os.geteuid() == 0:
            self.skipTest('requires unprivileged peer')
        w, p, thread, result = self.start()
        self.assertEqual(self.ack(w.identity)['error'], 'observer_required')
        self.assertEqual(self.request('cancel')['error'], 'observer_required')
        self.assertIsNone(p.poll())
        self.assertTrue(thread.is_alive())

    def test_root_decision_releases_only_exact_live_window(self):
        w, p, thread, result = self.start()
        real_peer = rendezvous.peer_identity
        # Mock: external kernel credential boundary; all process/socket/barrier code is real.
        with patch.object(rendezvous, 'peer_identity', side_effect=lambda s: (real_peer(s)[0], 0)):
            self.assertEqual(self.ack(w.identity)['state'], 'admitted')
        thread.join(3)
        out, err = p.communicate(timeout=3)
        self.assertEqual(err, '')
        self.assertEqual(json.loads(out)['state'], 'admitted')
        self.assertEqual(result, ['admitted'])

    def test_stale_ack_closes_window_and_cannot_be_reused(self):
        w, p, thread, result = self.start()
        real_peer = rendezvous.peer_identity
        stale = dict(w.identity, challenge='0' * 32)
        # Mock: external kernel credential boundary, not the decision or state machine.
        with patch.object(rendezvous, 'peer_identity', side_effect=lambda s: (real_peer(s)[0], 0)):
            self.assertEqual(self.ack(stale)['error'], 'identity_changed')
        thread.join(3)
        self.assertEqual(result, ['identity_changed'])
        p.wait(timeout=3)
        self.assertFalse(self.endpoint.exists())

    def test_admitted_child_remains_bound_to_runner_control(self):
        read_fd, write_fd = os.pipe()
        try:
            w, p, thread, result = self.start(parent_fd=read_fd,
                after_ack='import threading; threading.Event().wait(20)')
            real_peer = rendezvous.peer_identity
            # Mock: only the external kernel credential boundary.
            with patch.object(rendezvous, 'peer_identity', side_effect=lambda s: (real_peer(s)[0], 0)):
                self.assertEqual(self.ack(w.identity)['state'], 'admitted')
            self.assertEqual(json.loads(p.stdout.readline())['state'], 'admitted')
            os.close(write_fd)
            write_fd = None
            thread.join(3)
            self.assertEqual(result, ['supervisor_lost'])
            p.wait(timeout=3)
            self.assertFalse(self.endpoint.exists())
        finally:
            os.close(read_fd)
            if write_fd is not None:
                os.close(write_fd)

    def test_admitted_child_cannot_outlive_finite_lease(self):
        self.binding['expires'] = int(time.time()) + 3
        w, p, thread, result = self.start(
            after_ack='import threading; threading.Event().wait(20)')
        real_peer = rendezvous.peer_identity
        # Mock: only the external kernel credential boundary.
        with patch.object(rendezvous, 'peer_identity', side_effect=lambda s: (real_peer(s)[0], 0)):
            self.assertEqual(self.ack(w.identity)['state'], 'admitted')
        self.assertEqual(json.loads(p.stdout.readline())['state'], 'admitted')
        thread.join(4)
        self.assertEqual(result, ['expired'])
        p.wait(timeout=3)

    def test_child_exit_invalidates_without_observer_action(self):
        w, p, thread, result = self.start()
        p.kill()
        p.wait(timeout=3)
        thread.join(3)
        # Kernel process-exit and socket-EOF notifications may arrive in either order.
        self.assertIn(result, [['native_exited'], ['join_lost']])
        self.assertFalse(self.endpoint.exists())

    def test_runner_control_eof_invalidates_window(self):
        read_fd, write_fd = os.pipe()
        try:
            w, p, thread, result = self.start(parent_fd=read_fd)
            os.close(write_fd)
            write_fd = None
            thread.join(3)
            self.assertEqual(result, ['supervisor_lost'])
            p.wait(timeout=3)
        finally:
            os.close(read_fd)
            if write_fd is not None:
                os.close(write_fd)

    def test_pid_reuse_or_kernel_stamp_drift_refuses_ack(self):
        w, p, thread, result = self.start()
        real_stamp, real_peer = rendezvous.proc_stamp, rendezvous.peer_identity
        # Mock: external kernel PID generation/credentials. No internal state is patched.
        with patch.object(rendezvous, 'proc_stamp', side_effect=lambda pid: 'reused' if pid == p.pid
                          else real_stamp(pid)), patch.object(rendezvous, 'peer_identity',
                          side_effect=lambda s: (real_peer(s)[0], 0)):
            self.assertEqual(self.ack(w.identity)['error'], 'identity_changed')
        thread.join(3)
        self.assertEqual(result, ['identity_changed'])

    def test_expiry_only_closes_and_never_admits(self):
        b = dict(self.binding, created=int(time.time()) - 14, expires=int(time.time()) + 1)
        w, p, thread, result = self.start(binding=b)
        thread.join(3)
        self.assertEqual(result, ['expired'])
        p.wait(timeout=3)

    def test_foreign_process_cannot_join_owned_runtime(self):
        w = rendezvous.Window(self.endpoint, self.binding)
        # The real owned child blocks on stdin, while an unrelated client attempts join.
        p = subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.procs.append(p)
        result = []
        thread = threading.Thread(target=lambda: result.append(w.run(p)))
        thread.start()
        self.windows.append((w, thread))
        self.assertEqual(self.request('join')['error'], 'foreign_runtime')
        self.assertEqual(self.request('snapshot')['state'], 'pending')

    def test_schema_refuses_extra_inputs_and_unbounded_lease(self):
        for changed in ({'shell': 'anything'}, {'expires': self.binding['created'] + 901},
                        {'session': ''}, {'context_sha256': ''}, {'owner_url': 'file:///local'}):
            with self.subTest(changed=changed), self.assertRaises(rendezvous.Refused):
                rendezvous.validate(dict(self.binding, **changed))

    def test_ordinary_spawn_gate_holds_native_and_closes_on_runner_loss(self):
        token, prompt = uuid.uuid4().hex, 'bounded metadata fixture'
        sha = rendezvous.hashlib.sha256(prompt.encode()).hexdigest()
        write_delivery(self.root, 'gate', dict(token=token, sha256=sha, phase='reserved'))
        native = ('from mesh_runner.rendezvous import exchange; import json, os; '
                  'assert "_MESH_RUNNER_RENDEZVOUS" not in os.environ; '
                  f'r = exchange({str(self.endpoint)!r}, '
                  f'{dict(version=1, op="join", rendezvous_id=self.binding["rendezvous_id"])!r}); '
                  'print(json.dumps(r), flush=True)')
        launch = Launch(argv=[sys.executable, '-c', native], cwd=self.root, prompt=prompt,
                        env=dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'),
                                 _MESH_RUNNER_PROMPT_INTENT=token,
                                 _MESH_RUNNER_PROMPT_SHA256=sha),
                        gate_path=self.root / 'gate.delivery.json',
                        rendezvous=dict(binding=self.binding, endpoint=str(self.endpoint)))
        p = Adapter(sys.executable).spawn(launch, self.root / 'native.log')
        self.procs.append(p)
        snap = self.request('observe')  # event-driven; never polls a journal or process
        self.assertEqual(snap['state'], 'held')
        ident = snap['identity']
        self.assertEqual(ident['supervisor_pid'], p.pid)
        self.assertNotEqual(ident['native_pid'], p.pid)
        self.assertEqual(ident['native_stamp'], proc_stamp(ident['native_pid']))
        journal = read_delivery(self.root, 'gate')
        self.assertEqual(journal['rendezvous_identity'], ident)
        self.assertEqual((self.root / 'native.log').read_text(), '')
        p.rendezvous_cancel()  # same pipe EOF as a terminated Runner, without killing this test
        p.wait(timeout=5)
        self.assertEqual(read_delivery(self.root, 'gate')['rendezvous_outcome'], 'supervisor_lost')
        self.assertFalse(self.endpoint.exists())
        p.rendezvous_cancel()  # idempotent; cannot close a reused descriptor

    def test_environment_alone_cannot_enable_rendezvous(self):
        token, prompt = uuid.uuid4().hex, 'ordinary fixture'
        sha = rendezvous.hashlib.sha256(prompt.encode()).hexdigest()
        write_delivery(self.root, 'gate', dict(token=token, sha256=sha, phase='reserved'))
        launch = Launch(argv=[sys.executable, '-c',
                              'import os; assert "_MESH_RUNNER_RENDEZVOUS" not in os.environ'],
                        cwd=self.root, prompt=prompt,
                        env=dict(os.environ, _MESH_RUNNER_PROMPT_INTENT=token,
                                 _MESH_RUNNER_PROMPT_SHA256=sha,
                                 _MESH_RUNNER_RENDEZVOUS='invalid injected transport'),
                        gate_path=self.root / 'gate.delivery.json')
        p = Adapter(sys.executable).spawn(launch, self.root / 'native.log')
        self.procs.append(p)
        p.wait(timeout=5)
        self.assertEqual(read_delivery(self.root, 'gate')['returncode'], 0)
        self.assertFalse(self.endpoint.exists())


if __name__ == '__main__':
    unittest.main()
