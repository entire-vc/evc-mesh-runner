"""Effective hold consumers over scoped metadata, without launching a harness.

Generated files and same-UID SQLite fixtures establish hold continuity only.
They do not establish native compatibility, cross-UID access or interactive resume.
"""
import datetime as dt
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from mesh_runner import harness_hold, interactive, start_hold
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.store import Store
import test_lane_transfer as snapshot_fixture


@unittest.skipUnless(os.geteuid() > 0, 'hold fixtures require a non-root owner')
class EffectiveHolds(unittest.TestCase):
    def setUp(self):
        self.f = snapshot_fixture.ScopedSnapshot(methodName='runTest')
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.binary = self.f.root / 'generated-native'
        self.binary.write_text('nonsecret fixture; never executed\n')
        self.now = dt.datetime.now(dt.timezone.utc)
        self.since = self.now - dt.timedelta(minutes=45)
        self.binding = self.f.capsule_binding()
        self.argv = self.argv_for(self.f.state)
        self.fp = start_hold.fingerprint('codex', self.argv)
        for attempt in self.f.attempts:
            start_hold.observe(self.f.store, 'codex', 'builder', attempt.task_id,
                               self.fp, 'generated start refusal', self.since)
        self.start = start_hold.covers(self.f.store, 'codex', self.fp, self.now)
        self.assertTrue(self.start)
        self.assertTrue(start_hold.probe(self.f.store, 'codex', self.start, self.now))
        self.upgrade, _ = harness_hold.hold(self.f.store, 'codex', str(self.binary),
                                          'generated upgrade refusal')
        self.route = dict(state=start_hold.REFUSED, since=self.start['since'])
        self.assertTrue(start_hold.set_route(self.f.store, 'builder', 'codex', None, self.route))
        path, digest = self.f.export_capsule(self.binding)
        self.f.stage_capsule(path, digest, self.binding)
        self.target = Store(Path(self.binding['target']['state_dir']) / 'runner.sqlite')
        self.addCleanup(self.target.close)

    def argv_for(self, state, *, binary=None, profile='fixture-profile'):
        adapter = interactive.InteractiveAdapter(
            CodexAdapter(str(binary or self.binary), profile=profile), 'builder', state)
        return interactive.native_tail(adapter.start_argv('', Path('/'), []))

    def test_consumers_keep_hold_generation_spent_probe_and_route(self):
        target_argv = self.argv_for(Path(self.binding['target']['state_dir']))
        self.assertEqual(self.argv, target_argv)
        self.assertEqual(start_hold.covers(self.target, 'codex',
            start_hold.fingerprint('codex', target_argv), self.now), self.start)
        self.assertFalse(start_hold.probe(self.target, 'codex', self.start, self.now))
        self.assertEqual(harness_hold.active(self.target, 'codex', str(self.binary)), self.upgrade)
        self.assertEqual(start_hold.routes(self.target, 'builder')['codex'][1], self.route)

    def test_identical_bytes_at_another_binary_path_do_not_keep_effective_holds(self):
        copied = self.f.root / 'another-native'
        copied.write_bytes(self.binary.read_bytes())
        self.assertEqual(copied.read_bytes(), self.binary.read_bytes())
        self.assertTrue(harness_hold.active(self.target, 'codex', str(self.binary)))
        self.assertFalse(harness_hold.active(self.target, 'codex', str(copied)))
        changed = start_hold.fingerprint('codex', self.argv_for(self.f.state, binary=copied))
        self.assertNotEqual(changed, self.fp)
        self.assertFalse(start_hold.covers(self.target, 'codex', changed, self.now))

    def test_changed_native_profile_has_a_different_start_hold_scope(self):
        changed = start_hold.fingerprint('codex', self.argv_for(self.f.state, profile='another-profile'))
        self.assertTrue(start_hold.covers(self.target, 'codex', self.fp, self.now))
        self.assertFalse(start_hold.covers(self.target, 'codex', changed, self.now))


@unittest.skipUnless(sys.platform == 'linux' and os.geteuid() == 0,
                     'unprivileged subprocess controls run in isolated Linux CI')
class UnprivilegedOutboxesAndHolds(unittest.TestCase):
    def test_owner_cases_run_unprivileged_on_root_ci(self):
        # Root is intentionally refused by Offline. Execute the actual owner
        # cases as an unprivileged child, using repository code/fixtures only.
        from mesh_runner import lane_transfer
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-owner-cases-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            for name in ('fakes', 'tmux_support', 'test_workspace', 'test_runner', 'test_lane_transfer',
                         'test_lane_native', 'test_lane_retire', 'test_lane_return',
                         'test_lane_decisions', 'test_lane_holds'):
                shutil.copyfile(Path(__file__).with_name(name + '.py'), root / (name + '.py'))
            for path in root.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            child = subprocess.run([sys.executable, '-m', 'unittest', '-q',
                'test_lane_decisions.DecisionOutbox', 'test_lane_holds.EffectiveHolds',
                'test_lane_return.MetadataReturn'], cwd=root,
                env={'HOME': str(root), 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1'},
                user=12001, group=12001, extra_groups=[12001],
                capture_output=True, text=True, timeout=40)
            self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
            self.assertNotIn('skipped=', child.stderr)
