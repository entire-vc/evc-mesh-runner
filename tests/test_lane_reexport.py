"""A new offline export round, using synthetic admission and real SQLite locks.

No ordinary native writer or actual provider account is started by this fixture.
"""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import unittest
import uuid

from mesh_runner import auth, lane_transfer
from mesh_runner.lane_capsule import _publish_private
from mesh_runner.lane_native import _encode
import test_lane_admission as admission_fixture


@unittest.skipUnless(os.geteuid() > 0, 'reexport fixtures require a non-root owner')
class Reexport(unittest.TestCase):
    def setUp(self):
        self.admission = admission_fixture.TargetAdmission(methodName='runTest')
        self.addCleanup(self.admission.doCleanups)
        self.admission.setUp()
        self.admission.activate()
        f = self.fixture = self.admission.f
        self.binding = copy.deepcopy(f.binding)
        self.binding.update(transfer=str(uuid.uuid4()), source=copy.deepcopy(f.binding['target']),
                            target=copy.deepcopy(f.binding['source']))
        self.binding['target']['config_sha256'] = 'f' * 64
        for index, row in enumerate(f.files):
            slot = str(f.root / 'worktrees' / 'builder' / 'fixture' / f'slot-{index}')
            f.target_store.db.execute('INSERT INTO slots VALUES (?,?,?,?,?,?)',
                (slot, 'builder/fixture', row['attempt'], 'leased', '', 'fixture'))
            f.target_store.db.execute('UPDATE attempts SET turns=turns+2,workspaces=? WHERE id=?',
                                     (json.dumps([slot]), row['attempt']))

    def fence(self, *, binding=None):
        from mesh_runner.lane_return import _fence_active
        with lane_transfer.Offline(self.fixture.target) as offline:
            return _fence_active(offline, binding or self.binding,
                                 self.fixture.binding, self.admission.guard)

    def state(self):
        return list(self.fixture.target_store.db.iterdump())

    def test_exact_fence_and_retry_preserve_current_progress_and_leases(self):
        f = self.fixture
        attempts = list(map(dict, f.target_store.db.execute('SELECT * FROM attempts ORDER BY id')))
        slots = list(map(dict, f.target_store.db.execute('SELECT * FROM slots ORDER BY path')))
        grant = list(map(dict, f.target_store.db.execute('SELECT * FROM lane_transfer_admissions')))
        result = self.fence()
        self.assertEqual(result['phase'], 'exporting')
        self.assertTrue(result['fenced_only'])
        self.assertEqual(self.admission.phase(), 'exporting')
        self.assertEqual(attempts, list(map(dict, f.target_store.db.execute('SELECT * FROM attempts ORDER BY id'))))
        self.assertEqual(slots, list(map(dict, f.target_store.db.execute('SELECT * FROM slots ORDER BY path'))))
        self.assertEqual(grant, list(map(dict, f.target_store.db.execute('SELECT * FROM lane_transfer_admissions'))))
        before = self.state()
        self.assertEqual(self.fence(), result)
        self.assertEqual(before, self.state())
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.target_store, 'builder')
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_staging_required'):
            self.admission.activate()

    def test_real_metadata_export_can_follow_fence_without_resetting_sessions(self):
        f = self.fixture
        self.fence()
        path = f.root / 'reverse-metadata'
        profile = auth.codex_profile_id({'CODEX_HOME': str(f.destination)})
        with lane_transfer.Offline(f.target) as offline:
            digest = offline.export_metadata(self.binding, path, auth_profiles={profile})
        document = json.loads(path.read_bytes())
        self.assertEqual({r['session_id'] for r in document['snapshot']['tables']['attempts']},
                         {r['session_id'] for r in f.files})
        self.assertEqual({r['turns'] for r in document['snapshot']['tables']['attempts']}, {16})
        self.assertEqual(len(document['snapshot']['tables']['slots']), 2)
        self.assertEqual(len(digest), 64)

    def test_wrong_previous_or_reciprocal_binding_never_changes_active_state(self):
        binding = copy.deepcopy(self.binding)
        binding['source']['config_sha256'] = 'e' * 64
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_binding_mismatch'):
            self.fence(binding=binding)
        self.assertEqual(before, self.state())

    def test_next_native_export_and_retirement_retain_previous_receipts(self):
        from mesh_runner.lane_retire import _retire
        f = self.fixture
        manifest = copy.deepcopy(f.manifest)
        for row in manifest['files']:
            path = f.destination / row['path']
            raw = path.read_bytes() + b'{"type":"fixture_progress","turn":16}\n'
            path.write_bytes(raw)
            row.update(size=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        previous = list(map(dict, f.target_store.db.execute('SELECT * FROM lane_transfer_files')))
        self.fence()
        profile = auth.codex_profile_id({'CODEX_HOME': str(f.destination)})
        with lane_transfer.Offline(f.target) as offline:
            manifest['metadata_sha256'] = offline.export_metadata(self.binding,
                f.root / 'next-metadata', auth_profiles={profile})
            digest = offline.export_native(self.binding, manifest, f.root / 'next-native')
            seal = _retire(offline, self.binding, manifest, digest, self.admission.guard)
        self.assertTrue(seal['retired_only'])
        self.assertEqual(seal['binding'], self.binding)
        rows = list(map(dict, f.target_store.db.execute('SELECT * FROM lane_transfer_files')))
        self.assertEqual(len(rows), len(previous) + 1)
        self.assertTrue(all(row in rows for row in previous))
        self.assertEqual(self.admission.phase(), 'retired')
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.target_store, 'builder')

    def test_public_entry_requires_protected_anchor(self):
        from mesh_runner.lane_writer_lock import Refused as LockRefused
        f = self.fixture
        before = self.state()
        with lane_transfer.Offline(f.target) as offline:
            with self.assertRaisesRegex(LockRefused, 'unsafe_lane_writer_anchor'):
                offline.fence_active(self.binding, previous_binding=f.binding)
        self.assertEqual(before, self.state())

    def test_cli_reads_explicit_controls_and_keeps_private_values_out_of_refusal(self):
        f = self.fixture
        controls = []
        for name, value in (('binding', self.binding), ('previous-binding', f.binding)):
            path = f.root / ('control-' + name)
            digest = _publish_private(_encode(value), path)
            controls.extend(('--' + name, str(path), '--' + name + '-sha256', digest))
        before = self.state()
        run = subprocess.run([sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer',
            'fence-active', *controls], env={'HOME': self.binding['source']['home'],
                'PATH': os.defpath, 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src')},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(run.returncode, 3, run.stdout + run.stderr)
        self.assertEqual(json.loads(run.stdout),
                         dict(refused=True, reason='unsafe_lane_writer_anchor'))
        self.assertNotIn(str(f.root), run.stdout + run.stderr)
        self.assertNotIn('Traceback', run.stderr)
        self.assertEqual(before, self.state())

    def test_unreconciled_attempt_or_checkout_does_not_create_fence_receipt(self):
        f = self.fixture
        for field, value, reason in (('state', 'running', 'attempt_not_waiting'),
                                      ('checkout', '{"fixture":true}', 'checkout_not_released')):
            with self.subTest(field=field):
                row = f.target_store.db.execute(f'SELECT id,"{field}" FROM attempts LIMIT 1').fetchone()
                f.target_store.db.execute(f'UPDATE attempts SET "{field}"=? WHERE id=?', (value, row['id']))
                before = self.state()
                with self.assertRaisesRegex(lane_transfer.Refused, reason):
                    self.fence()
                self.assertEqual(before, self.state())
                f.target_store.db.execute(f'UPDATE attempts SET "{field}"=? WHERE id=?', (row[field], row['id']))

    def test_retry_cannot_change_binding_with_same_transfer_id(self):
        self.fence()
        binding = copy.deepcopy(self.binding)
        binding['target']['config_sha256'] = 'e' * 64
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'export_receipt_mismatch'):
            self.fence(binding=binding)
        self.assertEqual(before, self.state())

    def test_fence_update_failure_rolls_back_receipt_without_losing_grant(self):
        from mesh_runner.lane_return import _fence_active
        f = self.fixture
        before = self.state()
        with lane_transfer.Offline(f.target) as offline:
            offline.store.db.set_authorizer(lambda op, table, column, *_:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_UPDATE and table == 'lane_transfers'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _fence_active(offline, self.binding, f.binding, self.admission.guard)
        self.assertEqual(before, self.state())

    def test_missing_or_changed_grant_is_not_a_legacy_export(self):
        f = self.fixture
        f.target_store.db.execute('DELETE FROM lane_transfer_admissions WHERE lane=?', ('builder',))
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'admission_record_required'):
            self.fence()
        self.assertEqual(before, self.state())


if __name__ == '__main__':
    unittest.main()
