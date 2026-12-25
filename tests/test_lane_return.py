"""Fenced metadata return using generated, same-UID fixtures and real SQLite.

These tests establish neither cross-UID isolation nor native/interactive resume.
The outgoing reverse capsule is generated from staged fixture state, without
pretending that an ordinary writer was activated at the destination.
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

from mesh_runner import auth, lane_capsule, lane_transfer
from mesh_runner.lane_native import _encode
from mesh_runner.lane_snapshot import collect
import test_lane_retire as retirement_fixture


@unittest.skipUnless(os.geteuid() > 0, 'return fixtures require a non-root owner')
class MetadataReturn(unittest.TestCase):
    def setUp(self):
        self.previous = retirement_fixture.SourceRetirement(methodName='runTest')
        self.addCleanup(self.previous.doCleanups)
        self.previous.setUp()
        f = self.fixture = self.previous.fixture
        if hasattr(self, 'protected_anchor'):
            from mesh_runner.lane_writer_lock import _Lease
            self.previous.guard.close()
            stamp = self.protected_anchor.stat()
            f.binding['writer_lock'] = dict(path=str(self.protected_anchor),
                                           device=stamp.st_dev, inode=stamp.st_ino)
            self.previous.guard = _Lease.claim(self.protected_anchor)
            self.addCleanup(self.previous.guard.close)
        from mesh_runner.lane_import import _schema
        _schema(f.store.db)
        for index, row in enumerate(f.files):
            slot = str(f.root / 'worktrees' / 'builder' / 'fixture' / f'slot-{index}')
            f.store.db.execute('INSERT INTO slots VALUES (?,?,?,?,?,?)',
                               (slot, 'builder/fixture', row['attempt'], 'leased', '', 'fixture'))
            f.store.db.execute('UPDATE attempts SET workspaces=? WHERE id=?',
                               (json.dumps([slot]), row['attempt']))
            f.store.db.execute('INSERT INTO workspace_checkpoints VALUES (?,?,?,?,?,?,?)',
                ('builder', row['attempt'], 'fixture',
                 str(f.root / 'worktrees' / 'checkpoints' / 'builder' / str(index)),
                 slot, 'retained', slot))
        # A shared restriction must survive the round trip, never be replaced.
        f.store.mark('_runtime', '_harness_start_codex', 'hold', 'fixture-hold')
        # Decision sources may outlive their attempt and still belong only to
        # this lane. Their outboxes can progress while the old source is retired.
        self.decision_source, self.request, self.recipient = [str(uuid.uuid4()) for _ in range(3)]
        self.decision = dict(lane='builder', state='waiting', request={'id': self.request})
        f.store.mark('_decision', self.decision_source, 'decision_request', json.dumps(self.decision))
        f.store.mark('_decision', self.decision_source, 'decision_recent', json.dumps({
            self.recipient: dict(lane='builder', request={'id': self.request}, answered=[])}))
        f.store.mark('_decision', self.request, 'close_blocked_human', 'old-close-generation')
        self.foreign_source = str(uuid.uuid4())
        f.store.mark('_decision', self.foreign_source, 'decision_request', json.dumps(
            dict(lane='other', state='waiting', request={'id': str(uuid.uuid4())})))
        f.metadata = f.root / 'metadata-with-guard'
        with lane_transfer.Offline(f.source) as offline:
            f.metadata_sha = offline.export_metadata(f.binding, f.metadata,
                auth_profiles={auth.codex_profile_id({'CODEX_HOME': str(f.native)})})
        f.manifest['metadata_sha256'] = f.metadata_sha
        f.capsule = f.root / 'native-with-guard'
        self.previous.digest = f.export()
        self.seal = self.previous.retire()
        self.seal_path = f.root / 'retired-seal'
        self.seal_sha = lane_capsule._publish_private(_encode(self.seal), self.seal_path)
        f.import_metadata()
        self.binding = copy.deepcopy(f.binding)
        self.binding.update(transfer=str(uuid.uuid4()), source=copy.deepcopy(f.binding['target']),
                            target=copy.deepcopy(f.binding['source']))
        self.binding['target']['config_sha256'] = 'f' * 64
        profile = auth.codex_profile_id({'CODEX_HOME': str(f.destination)})
        # Explicit fixture progress, not an ordinary or native resume claim.
        f.target_store.db.execute('UPDATE attempts SET turns=turns+2 WHERE agent=?', ('builder',))
        self.snapshot = collect(f.target_store, 'builder', self.binding['transfer'],
                                f.root / 'worktrees', {profile})
        self.path = f.root / 'return-metadata'
        self.digest = lane_capsule._publish_private(_encode(dict(
            format='mesh-runner-metadata-capsule-v1', binding=self.binding,
            snapshot=self.snapshot)), self.path)

    def restage(self, *, binding=None, path=None, digest=None):
        from mesh_runner.lane_return import _restage
        f = self.fixture
        binding = binding or self.binding
        document = lane_capsule.read_metadata(path or self.path,
            expected_sha256=digest or self.digest, binding=binding)
        with lane_transfer.Offline(f.source) as offline:
            return _restage(offline, document, digest or self.digest,
                previous_binding=f.binding, previous_manifest=f.manifest,
                previous_native_sha256=self.previous.digest,
                previous_seal_path=self.seal_path, previous_seal_sha256=self.seal_sha,
                guard=self.previous.guard)

    def state(self):
        return list(self.fixture.store.db.iterdump())

    def publish(self, binding, snapshot):
        path = self.fixture.root / str(uuid.uuid4())
        digest = lane_capsule._publish_private(_encode(dict(
            format='mesh-runner-metadata-capsule-v1', binding=binding, snapshot=snapshot)), path)
        return path, digest

    def test_return_preserves_sessions_progress_guards_and_denies_writer(self):
        f = self.fixture
        before = {r['id']: (r['task_id'], r['session_id']) for r in
                  f.store.db.execute('SELECT * FROM attempts WHERE agent=?', ('builder',))}
        native_before = {r['path']: (f.native / r['path']).read_bytes() for r in f.files}
        leases = [dict(r) for r in f.store.db.execute('SELECT * FROM slots ORDER BY path')]
        checkpoints = [dict(r) for r in f.store.db.execute(
            'SELECT * FROM workspace_checkpoints ORDER BY attempt')]
        paths = {r['id']: r['workspaces'] for r in f.store.db.execute('SELECT * FROM attempts')}
        result = self.restage()
        after = {r['id']: (r['task_id'], r['session_id']) for r in
                 f.store.db.execute('SELECT * FROM attempts WHERE agent=?', ('builder',))}
        self.assertEqual(before, after)
        self.assertEqual({r[0] for r in f.store.db.execute('SELECT turns FROM attempts')}, {16})
        self.assertEqual(f.store.mark('_runtime', '_harness_start_codex', 'hold')[0], 'fixture-hold')
        self.assertEqual(result['phase'], 'staged')
        self.assertTrue(result['metadata_only'])
        self.assertEqual(lane_transfer.fence_record(f.store, 'builder')['transfer'], self.binding['transfer'])
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.store, 'builder')
        self.assertEqual(native_before, {r['path']: (f.native / r['path']).read_bytes() for r in f.files})
        self.assertEqual(leases, [dict(r) for r in f.store.db.execute('SELECT * FROM slots ORDER BY path')])
        self.assertEqual(checkpoints, [dict(r) for r in f.store.db.execute(
            'SELECT * FROM workspace_checkpoints ORDER BY attempt')])
        self.assertEqual(paths, {r['id']: r['workspaces'] for r in f.store.db.execute('SELECT * FROM attempts')})
        unchanged = self.state()
        self.assertEqual(self.restage(), result)
        self.assertEqual(self.state(), unchanged)

    def test_shared_guard_conflict_rolls_back_every_owned_row(self):
        snapshot = copy.deepcopy(self.snapshot)
        mark = next(m for m in snapshot['tables']['marks'] if m['agent'] == '_runtime')
        mark['value'] = 'different-restriction'
        path, digest = self.publish(self.binding, snapshot)
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_row_conflict'):
            self.restage(path=path, digest=digest)
        self.assertEqual(before, self.state())

    def test_return_keeps_decision_progress_without_replacing_foreign_outbox(self):
        snapshot = copy.deepcopy(self.snapshot)
        for mark in snapshot['tables']['marks']:
            if mark['agent'] != '_decision':
                continue
            if mark['key'] == 'decision_request':
                mark['value'] = json.dumps(dict(self.decision, state='closing', answered=['answer']))
            elif mark['key'] == 'decision_recent':
                mark['value'] = json.dumps({self.recipient: dict(
                    lane='builder', request={'id': self.request}, answered=['answer'])})
            elif mark['key'] == 'close_blocked_human':
                mark['value'] = 'new-close-generation'
        path, digest = self.publish(self.binding, snapshot)
        foreign = self.fixture.store.mark('_decision', self.foreign_source, 'decision_request')
        self.assertEqual(self.restage(path=path, digest=digest)['phase'], 'staged')
        for mark in snapshot['tables']['marks']:
            if mark['agent'] == '_decision':
                self.assertEqual(self.fixture.store.mark('_decision', mark['task_id'], mark['key'])[0],
                                 mark['value'])
        self.assertEqual(self.fixture.store.mark('_decision', self.foreign_source, 'decision_request'),
                         foreign)
        before = self.state()
        self.restage(path=path, digest=digest)
        self.assertEqual(before, self.state())

    def test_return_does_not_resurrect_a_completed_orphan_decision(self):
        snapshot = copy.deepcopy(self.snapshot)
        snapshot['tables']['marks'] = [m for m in snapshot['tables']['marks']
                                      if m['agent'] != '_decision']
        path, digest = self.publish(self.binding, snapshot)
        self.assertEqual(self.restage(path=path, digest=digest)['phase'], 'staged')
        for task_id, key in ((self.decision_source, 'decision_request'),
                             (self.decision_source, 'decision_recent'),
                             (self.request, 'close_blocked_human')):
            self.assertIsNone(self.fixture.store.mark('_decision', task_id, key))
        self.assertIsNotNone(self.fixture.store.mark('_decision', self.foreign_source, 'decision_request'))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(self.fixture.store, 'builder')

    def test_changed_old_decision_baseline_cannot_be_replaced(self):
        self.fixture.store.mark('_decision', self.request, 'close_blocked_human', 'old-source-drift')
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_metadata_binding_mismatch'):
            self.restage()
        self.assertEqual(before, self.state())

    def test_old_baseline_drift_refuses_without_return(self):
        self.fixture.store.db.execute('UPDATE attempts SET turns=turns+1')
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_metadata_binding_mismatch'):
            self.restage()
        self.assertEqual(before, self.state())

    def test_old_native_drift_cannot_be_covered_by_a_stale_receipt(self):
        path = self.fixture.native / self.fixture.files[0]['path']
        path.write_bytes(path.read_bytes() + b'{}\n')
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_file_digest_mismatch'):
            self.restage()
        self.assertEqual(before, self.state())

    def test_same_attempt_cannot_change_session_or_task(self):
        snapshot = copy.deepcopy(self.snapshot)
        snapshot['tables']['attempts'][0]['session_id'] = str(uuid.uuid4())
        path, digest = self.publish(self.binding, snapshot)
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_session_changed'):
            self.restage(path=path, digest=digest)
        self.assertEqual(before, self.state())

    def test_return_cannot_change_work_class(self):
        snapshot = copy.deepcopy(self.snapshot)
        snapshot['tables']['attempts'][0]['work_class'] = 'fast'
        path, digest = self.publish(self.binding, snapshot)
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_session_changed'):
            self.restage(path=path, digest=digest)
        self.assertEqual(before, self.state())

    def test_path_or_lease_change_is_not_a_supported_return(self):
        for change in ('workspaces', 'lease'):
            with self.subTest(change=change):
                snapshot = copy.deepcopy(self.snapshot)
                if change == 'workspaces':
                    snapshot['tables']['attempts'][0]['workspaces'] = '[]'
                else:
                    snapshot['tables']['slots'][0]['attempt'] = ''
                path, digest = self.publish(self.binding, snapshot)
                before = self.state()
                with self.assertRaisesRegex(lane_transfer.Refused, 'return_lease_changed'):
                    self.restage(path=path, digest=digest)
                self.assertEqual(before, self.state())

    def test_retry_never_resets_progress_or_accepts_different_capsule(self):
        self.restage()
        snapshot = copy.deepcopy(self.snapshot)
        snapshot['tables']['attempts'][0]['turns'] += 1
        path, digest = self.publish(self.binding, snapshot)
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_receipt_mismatch'):
            self.restage(path=path, digest=digest)
        self.assertEqual(before, self.state())
        self.fixture.store.db.execute('UPDATE attempts SET turns=turns+1')
        before = self.state()
        with self.assertRaisesRegex(lane_transfer.Refused, 'staged_state_changed'):
            self.restage()
        self.assertEqual(before, self.state())

    def test_reverse_contract_or_seal_drift_is_refused_before_changes(self):
        before = self.state()
        binding = copy.deepcopy(self.binding)
        binding['source']['config_sha256'] = 'e' * 64
        path, digest = self.publish(binding, self.snapshot)
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_binding_mismatch'):
            self.restage(binding=binding, path=path, digest=digest)
        self.assertEqual(before, self.state())
        self.seal_path.write_bytes(b'{}')
        with self.assertRaises(lane_transfer.Refused):
            self.restage()
        self.assertEqual(before, self.state())

    def test_foreign_lane_is_retained_and_injected_failure_is_atomic(self):
        f = self.fixture
        foreign = f.store.create('other', str(uuid.uuid4()), 'codex')
        f.store.update(foreign, state='waiting', turns=77)
        before = self.state()
        # SQLite authorization is a real transaction failure at the final fence
        # update, after owned-row deletes/inserts; no DB operation is mocked.
        from mesh_runner.lane_return import _restage
        document = lane_capsule.read_metadata(self.path, expected_sha256=self.digest, binding=self.binding)
        with lane_transfer.Offline(f.source) as offline:
            offline.store.db.set_authorizer(lambda op, table, column, *_:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_UPDATE and table == 'lane_transfers'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _restage(offline, document, self.digest, previous_binding=f.binding,
                    previous_manifest=f.manifest, previous_native_sha256=self.previous.digest,
                    previous_seal_path=self.seal_path, previous_seal_sha256=self.seal_sha,
                    guard=self.previous.guard)
        self.assertEqual(before, self.state())
        self.restage()
        self.assertEqual(f.store.get(foreign.id).turns, 77)

    def test_public_entry_requires_protected_anchor_without_mutating_state(self):
        from mesh_runner.lane_writer_lock import Refused as LockRefused
        f = self.fixture
        before = self.state()
        with lane_transfer.Offline(f.source) as offline:
            with self.assertRaisesRegex(LockRefused, 'unsafe_lane_writer_anchor'):
                offline.restage_metadata(self.path, expected_sha256=self.digest, binding=self.binding,
                    previous_binding=f.binding, previous_manifest=f.manifest,
                    previous_native_sha256=self.previous.digest, previous_seal_path=self.seal_path,
                    previous_seal_sha256=self.seal_sha)
        self.assertEqual(before, self.state())

    def test_cli_reads_explicit_controls_and_reports_only_refusal(self):
        f = self.fixture
        controls = []
        for name, value in (('binding', self.binding), ('previous-binding', f.binding),
                            ('previous-manifest', f.manifest)):
            path = f.root / ('control-' + name)
            digest = lane_capsule._publish_private(_encode(value), path)
            controls.extend(('--' + name, str(path), '--' + name + '-sha256', digest))
        before = self.state()
        result = subprocess.run([sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer',
            'restage-metadata', *controls, '--capsule', str(self.path),
            '--capsule-sha256', self.digest, '--previous-native-sha256', self.previous.digest,
            '--previous-seal', str(self.seal_path), '--previous-seal-sha256', self.seal_sha],
            env={'HOME': str(f.root), 'PATH': os.defpath,
                 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src')},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 3, result.stderr + result.stdout)
        self.assertEqual(json.loads(result.stdout),
                         dict(refused=True, reason='unsafe_lane_writer_anchor'))
        self.assertNotIn(str(f.root), result.stdout + result.stderr)
        self.assertNotIn('Traceback', result.stderr)
        self.assertEqual(before, self.state())


@unittest.skipUnless(sys.platform == 'linux' and os.getuid() == 0,
    'public return positive control needs a protected anchor in isolated Linux CI')
class ProtectedReturn(unittest.TestCase):
    def test_unprivileged_public_return_and_fresh_cli_retry(self):
        import shutil
        import tempfile
        import test_lane_native
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-return-test-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            anchor = root / 'anchor'
            anchor.touch(mode=0o444)
            anchor.chmod(0o444)
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            for module in (test_lane_native, retirement_fixture, sys.modules[__name__]):
                shutil.copyfile(module.__file__, root / Path(module.__file__).name)
            for path in root.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            code = '''
import json,os,subprocess,sys
from pathlib import Path
from mesh_runner import lane_capsule,lane_transfer
from mesh_runner.lane_native import _encode
from test_lane_return import MetadataReturn
t=MetadataReturn(methodName='runTest'); t.protected_anchor=Path(sys.argv[1])
try:
    t.setUp(); f=t.fixture; t.previous.guard.close()
    with lane_transfer.Offline(f.source) as offline:
        result=offline.restage_metadata(t.path,expected_sha256=t.digest,binding=t.binding,
            previous_binding=f.binding,previous_manifest=f.manifest,
            previous_native_sha256=t.previous.digest,previous_seal_path=t.seal_path,
            previous_seal_sha256=t.seal_sha)
    assert result['phase']=='staged' and result['metadata_only'] is True
    assert {r[0] for r in f.store.db.execute('SELECT turns FROM attempts')}=={16}
    assert f.store.db.execute("SELECT count(*) FROM slots WHERE state='leased'").fetchone()[0]==2
    try: lane_transfer.assert_admitted(f.store,'builder')
    except lane_transfer.Refused: pass
    else: raise AssertionError('returned writer admitted')
    args=[]
    for flag,value in (('binding',t.binding),('previous-binding',f.binding),
                       ('previous-manifest',f.manifest)):
        path=f.root/('public-control-'+flag)
        digest=lane_capsule._publish_private(_encode(value),path)
        args += ['--'+flag,str(path),'--'+flag+'-sha256',digest]
    run=subprocess.run([sys.executable,'-m','mesh_runner.cli','lane-transfer','restage-metadata',
        *args,'--capsule',str(t.path),'--capsule-sha256',t.digest,
        '--previous-native-sha256',t.previous.digest,'--previous-seal',str(t.seal_path),
        '--previous-seal-sha256',t.seal_sha],capture_output=True,text=True,timeout=20)
    assert run.returncode==0,(run.stdout,run.stderr)
    assert json.loads(run.stdout)['metadata_only'] is True
    print(json.dumps(dict(metadata_returned=True,writer_closed=True,fresh_cli_retry=True,
                          same_uid_generated_fixture=True)))
finally: t.doCleanups()
'''
            child = subprocess.run([sys.executable, '-c', code, str(anchor)], cwd=root,
                env={'HOME': str(root), 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1'},
                user=12001, group=12001, extra_groups=[12001],
                capture_output=True, text=True, timeout=40)
            self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
            self.assertEqual(json.loads(child.stdout), dict(metadata_returned=True,
                writer_closed=True, fresh_cli_retry=True, same_uid_generated_fixture=True))


if __name__ == '__main__':
    unittest.main()
