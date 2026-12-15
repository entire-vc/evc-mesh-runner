"""Kernel exclusion and strict anchor policy, without a live lane or credentials."""
import fcntl
import dataclasses
import json
import os
import pwd
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mesh_runner import config, lane_writer_lock, platform_boundary
from mesh_runner.lane_writer_lock import Refused
from fakes import FakeMesh
from test_runner import Bench


class KernelLease(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.path = self.root / 'anchor'
        self.path.touch(mode=0o444)

    def test_readonly_independent_open_exclusion_and_release(self):
        lease = lane_writer_lock._Lease.claim(self.path)
        self.addCleanup(lease.close)
        lease.check()
        self.assertFalse(os.get_inheritable(lease.fd))
        self.assertEqual(fcntl.fcntl(lease.fd, fcntl.F_GETFL) & os.O_ACCMODE, os.O_RDONLY)
        code = ('import fcntl,os,sys\n'
                'fd=os.open(sys.argv[1], os.O_RDONLY)\n'
                'try: fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n'
                'except BlockingIOError: sys.exit(7)\n')
        def contender():
            return subprocess.run([sys.executable, '-c', code, str(self.path)],
                                  stdin=subprocess.DEVNULL, capture_output=True, timeout=10).returncode
        self.assertEqual(contender(), 7)
        with self.assertRaisesRegex(Refused, 'lane_writer_busy'):
            lane_writer_lock._Lease.claim(self.path)
        lease.close()
        self.assertEqual(contender(), 0)
        with self.assertRaisesRegex(Refused, 'lane_writer_lost'):
            lease.check()

    def test_replaced_anchor_and_exec_descriptor_inheritance_refused(self):
        lease = lane_writer_lock._Lease.claim(self.path)
        self.addCleanup(lease.close)
        probe = ('import os,sys\n'
                 'try: s=os.fstat(int(sys.argv[1]))\n'
                 'except OSError: sys.exit(0)\n'
                 'sys.exit(9 if (s.st_dev,s.st_ino)==(int(sys.argv[2]),int(sys.argv[3])) else 0)\n')
        stamp = self.path.stat()
        child = subprocess.run([sys.executable, '-c', probe, str(lease.fd),
                                str(stamp.st_dev), str(stamp.st_ino)], close_fds=False,
                               stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
        self.assertEqual(child.returncode, 0, child.stderr)
        self.path.rename(self.root / 'old')
        self.path.touch(mode=0o444)
        with self.assertRaisesRegex(Refused, 'lane_writer_lost'):
            lease.check()

    def test_owned_directory_acl_positive_control(self):
        lane_writer_lock._no_acl(self.root)
        if sys.platform == 'darwin':
            user = pwd.getpwuid(os.getuid()).pw_name
            subprocess.run(['chmod', '+a', f'user:{user} allow write', str(self.path)],
                           check=True, capture_output=True, timeout=10)
            with self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
                lane_writer_lock._no_acl(self.path)

    def test_missing_owned_symlink_and_noncanonical_anchors_refused_without_creation(self):
        alias = self.root / 'alias'
        alias.symlink_to(self.path)
        missing = self.root / 'missing'
        for path in (self.path, alias, missing, Path('relative'), str(self.root) + '/./anchor'):
            with self.subTest(path=path), self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
                lane_writer_lock.WriterLock.claim(path)
        self.assertFalse(missing.exists())
        self.assertEqual(self.path.read_bytes(), b'')


class WriterConfig(unittest.TestCase):
    def test_explicit_anchor_path_and_legacy_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            path = root / 'runner.toml'
            prefix = ('[runner]\nmesh_url="http://invalid.test"\n'
                      '[[agents]]\nname="builder"\nharness="codex"\n'
                      'profile_dir=' + json.dumps(str(root)) + '\n')
            # A nonsecret fixture key, supplied through the ordinary configuration path.
            key = root / 'fixture-key'
            key.write_text('fixture')
            key.chmod(0o600)
            prefix += 'key_file=' + json.dumps(str(key)) + '\n'
            path.write_text(prefix)
            self.assertIsNone(config.load(path).agents[0].writer_lock)
            anchor = root / 'not-provisioned'
            path.write_text(prefix + 'writer_lock=' + json.dumps(str(anchor)) + '\n')
            self.assertEqual(config.load(path).agents[0].writer_lock, anchor)
            self.assertFalse(anchor.exists())
            for value in ('relative', '~/anchor', '//anchor', str(root) + '/./anchor', False):
                path.write_text(prefix + 'writer_lock=' + json.dumps(value) + '\n')
                with self.subTest(value=value), self.assertRaisesRegex(config.ConfigError, 'writer_lock'):
                    config.load(path)


class RunnerAdmission(Bench):
    def test_anchor_failure_precedes_environment_helper_and_pool(self):
        marker = self.root / 'helper-ran'
        self.agent.env_command = [sys.executable, '-c',
                                  'from pathlib import Path; Path(' + repr(str(marker)) + ').touch()']
        self.agent.writer_lock = self.root / 'unprovisioned'
        with self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
            self.runner(FakeMesh([]))
        self.assertFalse(marker.exists())
        self.assertFalse(self.cfg.pool_root.exists())


class PoolAdmission(Bench):
    def test_lost_kernel_lease_blocks_cached_pool_and_other_store_before_mutation(self):
        from mesh_runner.store import Store
        from mesh_runner.workspace import WorkspacePool
        anchor = self.root / 'anchor'
        anchor.touch(mode=0o444)
        guard = lane_writer_lock._Lease.claim(anchor)
        self.addCleanup(guard.close)
        store = Store(self.cfg.state_dir / 'r.sqlite')
        self.addCleanup(store.db.close)
        pool = WorkspacePool(store, self.cfg.pool_root, self.agent.repos,
                             owner=self.agent.name, writer_lock=guard)
        attempt = store.create(self.agent.name, '00000001-0000-0000-0000-000000000000', 'claude')
        path = pool.lease(attempt.id, 'app')
        other = Store(self.cfg.state_dir / 'r.sqlite')
        self.addCleanup(other.db.close)
        view = pool.on_store(other)
        before = view.rows()
        guard.close()
        operations = (lambda: view.lease(attempt.id, 'app'),
                      lambda: view.issue(attempt.id, str(path)),
                      lambda: view.release(attempt.id),
                      lambda: view.suspend(attempt.id, {}, writer_stopped=True),
                      lambda: view.restore(attempt.id),
                      lambda: view.audit_admin(), lambda: view.lock_slots(),
                      lambda: view.recover_orphans(set()), lambda: view.recheck_held(set()),
                      lambda: view.quarantine_restore(path, 'fixture'))
        for operation in operations:
            with self.assertRaisesRegex(Refused, 'lane_writer_lost'):
                operation()
        self.assertEqual(view.rows(), before)
        self.assertTrue(path.is_dir())


@unittest.skipUnless(sys.platform == 'linux' and os.getuid() == 0,
                     'strict cross-UID positive control requires root in an isolated Linux CI container')
class ProtectedAnchor(unittest.TestCase):
    def setUp(self):
        # No host accounts are created. All files and synthetic UIDs stay inside the CI fixture.
        self.tmp = tempfile.TemporaryDirectory(dir='/run', prefix='runner-lock-test-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.root.chmod(0o755)
        self.anchor = self.root / 'anchor'
        self.anchor.touch(mode=0o444)
        self.anchor.chmod(0o444)
        # Supply the real stdlib-only module as a package, so unprivileged children
        # need no access to the CI checkout's parents.
        package = self.root / 'mesh_runner'
        package.mkdir(mode=0o755)
        package.chmod(0o755)
        (package / '__init__.py').touch(mode=0o444)
        (package / '__init__.py').chmod(0o444)
        for name, mod in (('lane_writer_lock.py', lane_writer_lock),
                          ('platform_boundary.py', platform_boundary)):
            module = package / name
            module.write_bytes(Path(mod.__file__).read_bytes())
            module.chmod(0o444)

    def child(self, uid, hold=False):
        code = ('from mesh_runner.lane_writer_lock import WriterLock\n'
                'import sys\n'
                'try: lock=WriterLock.claim(sys.argv[1])\n'
                'except RuntimeError as e: print(str(e),flush=True); sys.exit(7)\n'
                'print("acquired",flush=True)\n'
                + ('sys.stdin.readline()\n' if hold else '') + 'lock.close()\n')
        return subprocess.Popen([sys.executable, '-c', code, str(self.anchor)],
                                cwd=self.root, env={'PATH': os.defpath, 'PYTHONPATH': str(self.root),
                                                    'PYTHONDONTWRITEBYTECODE': '1'},
                                user=uid, group=uid, extra_groups=[uid],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True)

    def test_two_unprivileged_uids_share_only_readonly_kernel_anchor(self):
        first = self.child(12001, hold=True)
        try:
            # communicate() below bounds teardown even if a contender fails.
            import select
            self.assertTrue(select.select([first.stdout], [], [], 10)[0])
            self.assertEqual(first.stdout.readline().strip(), 'acquired')
            second = self.child(12002)
            out, err = second.communicate(timeout=10)
            self.assertEqual((second.returncode, out.strip(), err), (7, 'lane_writer_busy', ''))
        finally:
            first.communicate(input='stop\n', timeout=10)
        self.assertEqual(first.returncode, 0)
        third = self.child(12002)
        out, err = third.communicate(timeout=10)
        self.assertEqual((third.returncode, out.strip(), err), (0, 'acquired', ''))
        self.assertEqual(self.anchor.read_bytes(), b'')

    def test_traverse_only_parent_keeps_anchor_admitted(self):
        parent = self.root / 'traverse-only'
        parent.mkdir()
        parent.chmod(0o711)
        self.anchor = self.anchor.rename(parent / self.anchor.name)

        child = self.child(12001)
        out, err = child.communicate(timeout=10)
        self.assertEqual((child.returncode, out.strip(), err), (0, 'acquired', ''))

    def test_mutable_or_linked_anchor_and_writable_parent_refused(self):
        lane_writer_lock.WriterLock.claim(self.anchor).close()
        self.anchor.chmod(0o644)
        with self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
            lane_writer_lock.WriterLock.claim(self.anchor)
        self.anchor.chmod(0o444)
        os.link(self.anchor, self.root / 'hardlink')
        with self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
            lane_writer_lock.WriterLock.claim(self.anchor)
        (self.root / 'hardlink').unlink()
        self.root.chmod(0o777)
        with self.assertRaisesRegex(Refused, 'unsafe_lane_writer_anchor'):
            lane_writer_lock.WriterLock.claim(self.anchor)

    def test_separate_runner_states_conflict_before_helpers_and_release_after_init_failure(self):
        from mesh_runner.runner import AgentRunner
        from mesh_runner.store import Store
        profile = self.root / 'profile'
        profile.mkdir()
        agent = config.AgentConfig('builder', 'fixture', 'claude', profile, [], writer_lock=self.anchor)
        cfg = config.RunnerConfig('http://invalid.test', self.root / 'state-one', [agent])
        first_store = Store(cfg.state_dir / 'r.sqlite')
        self.addCleanup(first_store.db.close)
        first = AgentRunner(cfg, agent, first_store, mesh=FakeMesh([]))
        self.addCleanup(first._writer_lock.close)
        marker = self.root / 'helper-ran'
        agent.env_command = [sys.executable, '-c',
                             'from pathlib import Path; Path(' + repr(str(marker)) + ').touch()']
        second_cfg = dataclasses.replace(cfg, state_dir=self.root / 'state-two')
        second_store = Store(second_cfg.state_dir / 'r.sqlite')
        self.addCleanup(second_store.db.close)
        with self.assertRaisesRegex(Refused, 'lane_writer_busy'):
            AgentRunner(second_cfg, agent, second_store, mesh=FakeMesh([]))
        self.assertFalse(marker.exists())
        first._writer_lock.close()
        with self.assertRaisesRegex(Refused, 'lane_writer_lost'):
            first.tick()
        with self.assertRaisesRegex(Refused, 'lane_writer_lost'):
            first._spawn(None, '', False, ())
        self.assertFalse(marker.exists())
        second_cfg.workspace_pool_root = Path('relative')
        with self.assertRaisesRegex(config.ConfigError, 'workspace_pool_root'):
            AgentRunner(second_cfg, agent, second_store, mesh=FakeMesh([]))
        lane_writer_lock.WriterLock.claim(self.anchor).close()
