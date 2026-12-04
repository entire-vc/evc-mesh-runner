"""Durable source retirement with generated files and real SQLite/kernel locks.

The private transaction tests use a user-owned kernel anchor. They do not prove
the public root-protected anchor policy or isolation between operating-system users.
"""
import copy
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mesh_runner import auth, lane_capsule, lane_transfer, lane_writer_lock
import test_lane_native as native_fixture


@unittest.skipUnless(os.geteuid() > 0, 'retirement fixtures require a non-root owner')
class SourceRetirement(unittest.TestCase):
    def setUp(self):
        self.fixture = native_fixture.NativeTransport(methodName='runTest')
        self.addCleanup(self.fixture.doCleanups)
        self.fixture.setUp()
        f = self.fixture
        self.anchor = f.root / 'anchor'
        self.anchor.touch(mode=0o444)
        stamp = self.anchor.stat()
        f.binding.update(version=2, writer_lock=dict(path=str(self.anchor),
                         device=stamp.st_dev, inode=stamp.st_ino))
        f.metadata = f.root / 'metadata-v2.capsule'
        with lane_transfer.Offline(f.source) as offline:
            f.metadata_sha = offline.export_metadata(f.binding, f.metadata,
                auth_profiles={auth.codex_profile_id({'CODEX_HOME': str(f.native)})})
        f.manifest['metadata_sha256'] = f.metadata_sha
        self.digest = f.export()
        self.guard = lane_writer_lock._Lease.claim(self.anchor)
        self.addCleanup(self.guard.close)

    def retire(self, binding=None, digest=None):
        from mesh_runner.lane_retire import _retire
        f = self.fixture
        with lane_transfer.Offline(f.source) as offline:
            return _retire(offline, binding or f.binding, f.manifest,
                           digest or self.digest, self.guard)

    def phase(self):
        return lane_transfer.fence_record(self.fixture.store, 'builder')['phase']

    def test_exact_commit_idempotence_and_admission_remains_closed(self):
        f = self.fixture
        before = list(map(dict, f.store.db.execute('SELECT * FROM attempts ORDER BY id')))
        seal = self.retire()
        self.assertEqual(self.phase(), 'retired')
        self.assertEqual(seal['format'], 'mesh-runner-source-retirement-v1')
        self.assertEqual(seal['receipt']['native_sha256'], self.digest)
        self.assertEqual(self.retire(), seal)
        self.assertEqual(before, list(map(dict, f.store.db.execute('SELECT * FROM attempts ORDER BY id'))))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.store, 'builder')
        with lane_transfer.Offline(f.target) as offline:
            # Source retirement does not stage or activate the destination.
            self.assertIsNone(lane_transfer.fence_record(offline.store, 'builder'))
        with self.assertRaisesRegex(lane_transfer.Refused, 'different_transfer'):
            with lane_transfer.Offline(f.source) as offline:
                offline.fence_source('builder', f.binding['transfer'])

    def test_native_or_metadata_drift_leaves_source_exporting_without_receipt(self):
        f = self.fixture
        path = f.native / f.files[0]['path']
        original = path.read_bytes()
        path.write_bytes(original + b'{}\n')
        with self.assertRaises(lane_transfer.Refused):
            self.retire()
        self.assertEqual(self.phase(), 'exporting')
        self.assertFalse(f.store.db.execute("SELECT 1 FROM sqlite_master WHERE name='lane_transfer_files'").fetchone())
        path.write_bytes(original)
        f.store.db.execute('UPDATE attempts SET turns=turns+1')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_metadata_binding_mismatch'):
            self.retire()
        self.assertEqual(self.phase(), 'exporting')

    def test_wrong_digest_binding_and_lost_lock_refuse(self):
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_capsule_digest_mismatch'):
            self.retire(digest='f' * 64)
        changed = copy.deepcopy(self.fixture.binding)
        changed['writer_lock']['inode'] += 1
        with self.assertRaisesRegex(lane_transfer.Refused, 'writer_lock_binding_mismatch'):
            self.retire(binding=changed)
        self.guard.close()
        with self.assertRaises(lane_writer_lock.Refused):
            self.retire()
        self.assertEqual(self.phase(), 'exporting')

    def test_public_operation_refuses_user_owned_anchor_and_legacy_binding(self):
        f = self.fixture
        self.guard.close()
        with lane_transfer.Offline(f.source) as offline:
            with self.assertRaises(lane_writer_lock.Refused):
                offline.retire_source(f.binding, manifest=f.manifest,
                    expected_native_sha256=self.digest, destination=f.root / 'seal')
            legacy = copy.deepcopy(f.binding)
            legacy['version'] = 1
            del legacy['writer_lock']
            with self.assertRaisesRegex(lane_transfer.Refused, 'writer_lock_binding_required'):
                offline.retire_source(legacy, manifest=f.manifest,
                    expected_native_sha256=self.digest, destination=f.root / 'seal')
        self.assertEqual(self.phase(), 'exporting')
        self.assertFalse((f.root / 'seal').exists())

    def test_commit_failure_rolls_back_phase_and_receipt(self):
        import sqlite3
        f = self.fixture
        # A real SQLite authorization failure on the final durable fence update.
        f.store.close()
        from mesh_runner.lane_retire import _retire
        with lane_transfer.Offline(f.source) as offline:
            offline.store.db.set_authorizer(lambda op, table, column, db, cause:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_UPDATE and table == 'lane_transfers'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _retire(offline, f.binding, f.manifest, self.digest, self.guard)
            offline.store.db.set_authorizer(None)
            self.assertEqual(lane_transfer.fence_record(offline.store, 'builder')['phase'], 'exporting')
            self.assertFalse(offline.store.db.execute("SELECT 1 FROM sqlite_master WHERE name='lane_transfer_files'").fetchone())

    def test_seal_publication_failure_is_closed_and_retry_is_exact(self):
        from mesh_runner.lane_retire import _publish_seal
        f = self.fixture
        seal = self.retire()
        path = f.root / 'seal'
        path.write_bytes(b'conflicting fixture')
        path.chmod(0o600)
        with self.assertRaises(lane_transfer.Refused):
            _publish_seal(seal, path)
        self.assertEqual(path.read_bytes(), b'conflicting fixture')
        self.assertEqual(self.phase(), 'retired')
        output = f.root / 'seal-retry'
        digest = _publish_seal(self.retire(), output)
        self.assertEqual(hashlib.sha256(output.read_bytes()).hexdigest(), digest)
        self.assertEqual(_publish_seal(self.retire(), output), digest)
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)

    def test_retired_retry_rejects_receipt_and_source_drift(self):
        f = self.fixture
        self.retire()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_stage_receipt_mismatch'):
            self.retire(digest='f' * 64)
        f.store.db.execute('UPDATE attempts SET turns=turns+1')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_metadata_binding_mismatch'):
            self.retire()
        self.assertEqual(self.phase(), 'retired')
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.store, 'builder')

    def test_binding_v2_rejects_ambiguous_anchor_types_and_paths(self):
        for key, value in (('device', True), ('device', -1), ('inode', 0),
                           ('inode', '1'), ('path', 'relative'),
                           ('path', str(self.anchor.parent) + '/./anchor')):
            changed = copy.deepcopy(self.fixture.binding)
            changed['writer_lock'][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(lane_transfer.Refused):
                lane_capsule.validate_binding(changed)
        self.assertEqual(self.phase(), 'exporting')

    def test_cli_refusal_has_no_private_exception_details_or_mutation(self):
        import json
        f = self.fixture
        controls = []
        for name, value in (('binding.json', f.binding), ('manifest.json', f.manifest)):
            path = f.root / name
            raw = json.dumps(value).encode()
            path.write_bytes(raw)
            path.chmod(0o600)
            controls.extend((str(path), hashlib.sha256(raw).hexdigest()))
        result = subprocess.run([sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer',
            'retire-source', '--binding', controls[0], '--binding-sha256', controls[1],
            '--manifest', controls[2], '--manifest-sha256', controls[3],
            '--native-sha256', self.digest, '--output', str(f.root / 'seal')],
            env={'HOME': str(f.root), 'PATH': os.defpath,
                 'PYTHONPATH': str(Path(lane_transfer.__file__).resolve().parents[1])},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertEqual(json.loads(result.stdout),
                         dict(refused=True, reason='unsafe_lane_writer_anchor'))
        self.assertEqual(result.stderr, '')
        self.assertNotIn(str(f.root), result.stdout)
        self.assertFalse((f.root / 'seal').exists())
        self.assertEqual(self.phase(), 'exporting')


@unittest.skipUnless(sys.platform == 'linux' and os.getuid() == 0,
    'public retirement positive control needs a protected anchor in isolated Linux CI')
class ProtectedRetirement(unittest.TestCase):
    def test_unprivileged_public_retirement_and_fresh_cli_retry(self):
        import shutil
        import json
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-retire-test-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            anchor = root / 'anchor'
            anchor.touch(mode=0o444)
            anchor.chmod(0o444)
            # Only repository implementation and generated test data are copied.
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            shutil.copyfile(native_fixture.__file__, root / 'test_lane_native.py')
            for path in (root / 'mesh_runner').rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            (root / 'mesh_runner').chmod(0o755)
            (root / 'test_lane_native.py').chmod(0o444)
            code = '''
import hashlib,json,os,subprocess,sys
from pathlib import Path
from mesh_runner import auth,lane_transfer
from test_lane_native import NativeTransport
f=NativeTransport(methodName='runTest')
try:
    f.setUp()
    anchor=Path(sys.argv[1]); stamp=anchor.stat()
    f.binding.update(version=2,writer_lock=dict(path=str(anchor),device=stamp.st_dev,inode=stamp.st_ino))
    metadata=f.root/'metadata-v2'
    with lane_transfer.Offline(f.source) as offline:
        f.manifest['metadata_sha256']=offline.export_metadata(f.binding,metadata,
            auth_profiles={auth.codex_profile_id({'CODEX_HOME':str(f.native)})})
        digest=offline.export_native(f.binding,f.manifest,f.capsule)
        result=offline.retire_source(f.binding,manifest=f.manifest,
            expected_native_sha256=digest,destination=f.root/'seal')
        assert lane_transfer.fence_record(offline.store,'builder')['phase']=='retired'
        try: lane_transfer.assert_admitted(offline.store,'builder')
        except lane_transfer.Refused: pass
        else: raise AssertionError('source admitted')
    args=[]
    for flag,value in (('binding',f.binding),('manifest',f.manifest)):
        path=f.root/(flag+'.json'); raw=json.dumps(value).encode()
        path.write_bytes(raw); path.chmod(0o600)
        args += ['--'+flag,str(path),'--'+flag+'-sha256',hashlib.sha256(raw).hexdigest()]
    run=subprocess.run([sys.executable,'-m','mesh_runner.cli','lane-transfer','retire-source',
        *args,'--native-sha256',digest,'--output',str(f.root/'seal')],
        capture_output=True,text=True,timeout=20)
    assert run.returncode==0,(run.stdout,run.stderr)
    retry=json.loads(run.stdout)
    assert retry['sha256']==result['sha256'] and retry['retired_only'] is True
    print(json.dumps(dict(owner_retired=True,fresh_cli_retry=True,source_closed=True)))
finally: f.doCleanups()
'''
            child = subprocess.run([sys.executable, '-c', code, str(anchor)], cwd=root,
                env={'HOME': str(root), 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1'},
                user=12001, group=12001, extra_groups=[12001],
                capture_output=True, text=True, timeout=40)
            self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
            self.assertEqual(json.loads(child.stdout),
                             dict(owner_retired=True, fresh_cli_retry=True, source_closed=True))


if __name__ == '__main__':
    unittest.main()
