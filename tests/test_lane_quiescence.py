"""Private real tmux and process groups; no native accounts or session bytes."""
import copy
import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
import uuid

from mesh_runner import lane_transfer
from mesh_runner.adapters.base import proc_stamp
from mesh_runner.store import Store
from tmux_support import TMUX, check_tmux


@unittest.skipUnless(os.geteuid() > 0, 'owner observations require an unprivileged process')
class SourceContexts(unittest.TestCase):
    def setUp(self):
        check_tmux(self)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.state = self.root / 'state'
        self.socket = self.root / 'tmux.sock'
        self.binary = Path(TMUX).resolve()
        self.binary_sha = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        self.store = Store(self.state / 'runner.sqlite')
        self.addCleanup(self.store.close)
        self.tasks = []
        for _ in range(2):
            a = self.store.create('builder', str(uuid.uuid4()), 'codex')
            self.store.update(a, state='running')
            self.store.update(a, state='waiting', session_id=str(uuid.uuid4()), turns=14)
            self.tasks.append(a)
        self.transfer = str(uuid.uuid4())
        endpoint = dict(uid=os.getuid(), gid=os.getgid(),
                        groups=sorted(set(os.getgroups()) | {os.getgid()}),
                        home=os.environ['HOME'], state_dir=str(self.state),
                        native_home=str(Path(os.environ['HOME']) / '.codex'), config_sha256='a' * 64)
        self.binding = dict(version=1, lane='builder', transfer=self.transfer,
                            code_sha='c' * 40, launcher_sha256='d' * 64,
                            harness='codex', launch_mode='interactive', account_ref='codex/fixture',
                            codex_profile='', cwd=str(self.root), pool_root=str(self.root),
                            task_ids=sorted(a.task_id for a in self.tasks), source=endpoint,
                            target=dict(endpoint, state_dir=str(self.root / 'target')))
        with lane_transfer.Offline(self.state) as offline:
            offline.fence_source('builder', self.transfer)
        # A foreign lane keeps this private server alive while our lane is absent.
        self.tmux('new-session', '-d', '-s', 'mr-other', '/bin/sleep', '120')
        self.addCleanup(self.tmux, 'kill-server', check=False)

    def tmux(self, *args, check=True):
        return subprocess.run([str(self.binary), '-f', '/dev/null', '-S', str(self.socket), *args],
                              stdin=subprocess.DEVNULL, capture_output=True, text=True,
                              timeout=10, check=check)

    def observe(self, binding=None, **changes):
        args = dict(tmux_binary=self.binary, tmux_sha256=self.binary_sha,
                    tmux_socket=self.socket, native_groups=[])
        args.update(changes)
        with lane_transfer.Offline(self.state) as offline:
            return offline.check_source_quiescence(binding or self.binding, **args)

    def test_warm_lane_refused_then_both_sessions_observed_without_touching_foreign_lane(self):
        self.tmux('new-session', '-d', '-s', 'mr-builder', '-n', self.tasks[0].id, '/bin/sleep', '120')
        self.tmux('new-window', '-d', '-t', 'mr-builder:', '-n', self.tasks[1].id, '/bin/sleep', '120')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_tmux_lane_present'):
            self.observe()
        self.tmux('kill-session', '-t', '=mr-builder')
        observation = self.observe()
        self.assertTrue(observation['observation_only'])
        self.assertEqual(observation['task_sessions'], sorted(
            [dict(attempt=a.id, task_id=a.task_id, session_id=a.session_id) for a in self.tasks],
            key=lambda row: row['attempt']))
        self.assertEqual(observation['tmux_sha256'], self.binary_sha)
        self.assertEqual(observation['tmux_socket'], str(self.socket))
        self.assertEqual(self.tmux('has-session', '-t', '=mr-other').returncode, 0)
        self.assertEqual(lane_transfer.fence_record(self.store, 'builder')['phase'], 'exporting')
        for a in self.tasks:
            self.assertEqual(self.store.get(a.id).session_id, a.session_id)

    def test_live_native_group_outside_tmux_refused_then_exit_positive(self):
        child = subprocess.Popen([sys.executable, '-u', '-c',
                                  'import sys; print("ready",flush=True); sys.stdin.read()'],
                                 start_new_session=True, stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.assertEqual(child.stdout.readline().strip(), 'ready')
            groups = [dict(pgid=child.pid, stamp=proc_stamp(child.pid))]
            with self.assertRaisesRegex(lane_transfer.Refused, 'native_group_alive'):
                self.observe(native_groups=groups)
            child.communicate('', timeout=10)
            self.assertEqual(self.observe(native_groups=groups)['native_groups'], groups)
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGKILL)
                child.communicate(timeout=10)

    def test_wrong_owner_binary_socket_and_fence_refuse(self):
        changed = copy.deepcopy(self.binding)
        changed['source']['uid'] += 1
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_owner_identity_mismatch'):
            self.observe(changed)
        with self.assertRaisesRegex(lane_transfer.Refused, 'tmux_binary_digest_mismatch'):
            self.observe(tmux_sha256='0' * 64)
        regular = self.root / 'regular'
        regular.write_text('fixture')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_tmux_socket'):
            self.observe(tmux_socket=regular)
        alias = self.root / 'alias'
        alias.symlink_to(self.socket)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_tmux_socket'):
            self.observe(tmux_socket=alias)
        self.store.db.execute("UPDATE lane_transfers SET phase='staged'")
        with self.assertRaisesRegex(lane_transfer.Refused, 'source_fence_required'):
            self.observe()

    def test_no_server_is_observation_only_and_unknown_socket_directory_refuses(self):
        self.tmux('kill-server')
        result = self.observe()
        self.assertTrue(result['observation_only'])
        self.assertEqual(result['native_groups'], [])
        public = self.root / 'public'
        public.mkdir(mode=0o755)
        public.chmod(0o755)
        with self.assertRaisesRegex(lane_transfer.Refused, 'private_capsule_directory_required'):
            self.observe(tmux_socket=public / 'tmux.sock')

    def test_invalid_group_inventory_and_unapproved_binary_refuse(self):
        for groups in (None, [{}], [dict(pgid=True, stamp='fixture')],
                       [dict(pgid=os.getpid(), stamp='')]):
            with self.subTest(groups=groups):
                with self.assertRaisesRegex(lane_transfer.Refused, 'invalid_native_group_inventory'):
                    self.observe(native_groups=groups)
        alias = self.root / 'tmux-alias'
        alias.symlink_to(self.binary)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_tmux_binary'):
            self.observe(tmux_binary=alias)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_tmux_binary'):
            self.observe(tmux_binary=self.root / 'missing')

    def test_missing_offline_lock_and_task_drift_refuse(self):
        with lane_transfer.Offline(self.state) as offline:
            pass
        with self.assertRaisesRegex(lane_transfer.Refused, 'offline_lock_required'):
            offline.check_source_quiescence(self.binding, tmux_binary=self.binary,
                                           tmux_sha256=self.binary_sha, tmux_socket=self.socket,
                                           native_groups=[])
        changed = copy.deepcopy(self.binding)
        changed['task_ids'] = changed['task_ids'][:1]
        with self.assertRaisesRegex(lane_transfer.Refused, 'pending_task_scope_mismatch'):
            self.observe(changed)

    def test_external_query_does_not_inherit_environment_or_descriptors_and_rejects_bad_output(self):
        # The executable is the real external boundary. This fixture never
        # touches native account files or the server behind the socket.
        reader, writer = os.pipe()
        os.set_inheritable(reader, True)
        self.addCleanup(os.close, reader)
        self.addCleanup(os.close, writer)
        name = '_MESH_QUIESCENCE_CANARY'
        self.assertNotIn(name, os.environ)
        executable = self.root / 'query-fixture'
        executable.write_text(
            f'#!{sys.executable}\nimport os\n'
            f'assert {name!r} not in os.environ\n'
            'try:\n'
            f'    os.fstat({reader})\n'
            'except OSError:\n'
            '    pass\n'
            'else:\n'
            '    raise RuntimeError("descriptor inherited")\n'
            'print("mr-other:%99:0:1")\n')
        executable.chmod(0o700)
        os.environ[name] = 'nonsecret-fixture'
        try:
            self.assertTrue(self.observe(
                tmux_binary=executable,
                tmux_sha256=hashlib.sha256(executable.read_bytes()).hexdigest()
            )['observation_only'])
        finally:
            del os.environ[name]
        executable.write_text('#!/bin/sh\nprintf "unrecognized format\\n"\n')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_tmux_unreadable'):
            self.observe(tmux_binary=executable,
                         tmux_sha256=hashlib.sha256(executable.read_bytes()).hexdigest())
