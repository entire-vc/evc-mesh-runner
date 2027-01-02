"""Native return against generated retired files; no provider/native writer.

Same-UID fixtures exercise real SQLite and file publication. They establish
neither cross-UID isolation, account continuity nor interactive resume.
"""
import base64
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

from mesh_runner import lane_capsule, lane_transfer
from mesh_runner.lane_native import _encode
import test_lane_return as metadata_fixture


@unittest.skipUnless(os.geteuid() > 0, 'return fixtures require a non-root owner')
class FreshRoundTrip(unittest.TestCase):
    def test_two_waits_ten_checkpoints_and_shared_registry(self):
        from mesh_runner import auth, gmail_watch, queue_wait
        from mesh_runner.lane_import import _schema
        from mesh_runner.lane_snapshot import collect
        from test_lane_retire import SourceRetirement
        from test_lane_cross_host import WAITS, ACTOR

        source = SourceRetirement(methodName='runTest')
        self.addCleanup(source.doCleanups)
        source.setUp()
        f = source.fixture
        db = f.store.db
        _schema(db)
        anchor = f.binding.pop('writer_lock')
        f.binding.update(version=3, shared_endpoint='source', actor_id=ACTOR,
                         codex_profile='builder', writer_locks=dict(source=anchor, target=dict(
                             anchor, path=str(f.root / 'other-anchor'), inode=anchor['inode'] + 1)),
                         fresh_sessions={r['attempt']: r['session_id'] for r in f.files})
        for i, row in enumerate(f.files):
            db.execute("UPDATE attempts SET harness='agy', wait=? WHERE id=?",
                       (json.dumps(WAITS[i]), row['attempt']))
            f.store.mark('builder', row['task_id'], 'auth_launch', json.dumps(dict(
                attempt=row['attempt'], turn=14, profile=auth.agy_profile_id({'HOME': str(f.root)}),
                account='agy/fixture')))
            for j in range(5):
                repo = f'app-{j}'
                slot = str(f.root / 'worktrees' / 'builder' / repo / str(i))
                checkpoint = str(f.root / 'worktrees' / 'checkpoints' / 'builder' / repo / str(i))
                db.execute('INSERT INTO workspace_checkpoints VALUES (?,?,?,?,?,?,?)',
                           ('builder', row['attempt'], repo, checkpoint, slot, 'retained', slot))
        for i in range(58):
            f.store.create(f'neighbor-{i}', str(uuid.uuid4()), 'codex')
        gmail_watch.register(f.store, lambda request: gmail_watch.Read([], 1000),
            mailbox='fixture@example.org', observer_task=str(uuid.uuid4()), resume_agent='other',
            predicate=gmail_watch.build_predicate(from_addr='sender@example.org', thread='abcd1234'))
        queue_wait.publish(f.store, f.root / 'requests', f.root / 'receipts')
        def shared():
            return (list(map(tuple, db.execute("SELECT * FROM attempts WHERE agent!='builder'"))),
                    list(map(tuple, db.execute('SELECT * FROM gmail_registration'))),
                    f.store.mark('__runner__', '__queue__', 'manifest'))
        before = shared()
        f.metadata = f.root / 'fresh-metadata'
        with lane_transfer.Offline(f.source) as offline:
            f.metadata_sha = offline.export_metadata(f.binding, f.metadata,
                auth_profiles={lane_capsule.bound_profile(f.binding, 'source')})
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_session_scope_mismatch'):
            f.export()
        f.manifest.update(files=[], metadata_sha256=f.metadata_sha)
        f.capsule = f.root / 'fresh-native'
        source.digest = f.export()
        self.assertEqual(json.loads(f.capsule.read_bytes())['contents'], [])
        f.import_metadata()
        f.stage(source.digest)
        f.verify_stage(source.digest)
        seal_path = f.root / 'seal'
        seal_sha = lane_capsule._publish_private(_encode(source.retire()), seal_path)
        reverse = dict(f.binding, transfer=str(uuid.uuid4()), shared_endpoint='target',
                       source=f.binding['target'], target=f.binding['source'],
                       writer_locks=dict(source=f.binding['writer_locks']['target'], target=anchor))
        # A successful idle poll records zero consecutive errors on the card wait.
        card = f.target_store.get(f.files[1]['attempt'])
        f.target_store.update(card, wait=dict(card.wait, errors=0))
        snapshot = collect(f.target_store, 'builder', reverse['transfer'], f.root / 'worktrees',
                           {lane_capsule.bound_profile(reverse, 'source')}, binding=reverse)
        self.assertEqual(len(snapshot['tables']['workspace_checkpoints']), 10)
        self.assertEqual(len(snapshot['tables']['attempts']), 2)
        self.assertIsNone(f.target_store.mark('__runner__', '__queue__', 'manifest'))
        self.assertFalse(f.target_store.db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='gmail_registration'").fetchone())
        for row in snapshot['tables']['attempts']:
            self.assertEqual((row['state'], row['harness'], row['session_id'], row['turns']),
                             ('waiting', 'codex', '', 14))
        m = metadata_fixture.MetadataReturn(methodName='runTest')
        m.fixture, m.previous, m.binding = f, source, reverse
        m.seal_path, m.seal_sha = seal_path, seal_sha
        m.path, m.digest = m.publish(reverse, snapshot)
        changed = copy.deepcopy(snapshot)
        changed['tables']['attempts'][0]['wait'] = '{}'
        path, digest = m.publish(reverse, changed)
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_session_changed'):
            m.restage(path=path, digest=digest)
        changed = copy.deepcopy(snapshot)
        row = next(r for r in changed['tables']['attempts'] if r['id'] == card.id)
        row['wait'] = json.dumps(dict(card.wait, edge='replacement'))
        path, digest = m.publish(reverse, changed)
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_session_changed'):
            m.restage(path=path, digest=digest)
        m.restage()
        native = NativeReturn(methodName='runTest')
        native.fixture, native.metadata, native.contents = f, m, []
        native.manifest = dict(f.manifest, metadata_sha256=m.digest)
        native.path, native.digest = native.publish()
        self.assertTrue(native.restage()['staged_only'])
        self.assertEqual(shared(), before)
        for store in (f.store, f.target_store):
            with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
                lane_transfer.assert_admitted(store, 'builder')
            self.assertEqual(store.db.execute('SELECT count(*) FROM workspace_checkpoints').fetchone()[0], 10)
            for i, row in enumerate(f.files):
                a = store.get(row['attempt'])
                self.assertEqual((a.harness, a.session_id, a.wait), ('codex', '', card.wait if i else WAITS[i]))


@unittest.skipUnless(os.geteuid() > 0, 'native return fixtures require a non-root owner')
class NativeReturn(unittest.TestCase):
    def setUp(self):
        self.metadata = metadata_fixture.MetadataReturn(methodName='runTest')
        if hasattr(self, 'protected_anchor'):
            self.metadata.protected_anchor = self.protected_anchor
        self.addCleanup(self.metadata.doCleanups)
        self.metadata.setUp()
        self.metadata.restage()
        f = self.fixture = self.metadata.fixture
        self.old = {r['path']: (f.native / r['path']).read_bytes() for r in f.files}
        self.manifest = copy.deepcopy(f.manifest)
        self.manifest['metadata_sha256'] = self.metadata.digest
        self.contents = []
        for row in self.manifest['files']:
            raw = self.old[row['path']] + b'{"type":"fixture_progress","turn":16}\n'
            row.update(size=len(raw), sha256=hashlib.sha256(raw).hexdigest())
            self.contents.append(raw)
        self.path, self.digest = self.publish()

    def publish(self, *, manifest=None, contents=None):
        path = self.fixture.root / str(uuid.uuid4())
        digest = lane_capsule._publish_private(_encode(dict(
            format='mesh-runner-native-capsule-v1', binding=self.metadata.binding,
            manifest=manifest or self.manifest, contents=[base64.b64encode(raw).decode('ascii')
                for raw in (contents or self.contents)])), path)
        return path, digest

    def args(self):
        m = self.metadata
        f = self.fixture
        return dict(expected_sha256=self.digest, binding=m.binding, manifest=self.manifest,
                    metadata_path=m.path, previous_binding=f.binding,
                    previous_manifest=f.manifest, previous_native_sha256=m.previous.digest,
                    previous_seal_path=m.seal_path, previous_seal_sha256=m.seal_sha)

    def restage(self, **kw):
        from mesh_runner.lane_native_return import _restage_native
        args = dict(self.args(), **kw)
        with lane_transfer.Offline(self.fixture.source) as offline:
            return _restage_native(offline, self.path, **args, guard=self.metadata.previous.guard)

    def state(self):
        return list(self.fixture.store.db.iterdump())

    def files(self):
        return {r['path']: (self.fixture.native / r['path']).read_bytes()
                for r in self.fixture.files}

    def test_return_updates_only_selected_files_and_keeps_writer_closed(self):
        f = self.fixture
        before = {name: list(map(dict, f.store.db.execute('SELECT * FROM ' + name)))
                  for name in ('attempts', 'marks', 'slots', 'workspace_checkpoints')}
        unrelated = f.native / 'unrelated-fixture'
        unrelated.write_bytes(b'untouched')
        result = self.restage()
        self.assertTrue(result['staged_only'])
        self.assertEqual(self.files(), {r['path']: raw for r, raw in
                                       zip(self.manifest['files'], self.contents)})
        self.assertEqual(unrelated.read_bytes(), b'untouched')
        for name, rows in before.items():
            self.assertEqual(list(map(dict, f.store.db.execute('SELECT * FROM ' + name))), rows)
        for row in f.files:
            self.assertEqual((f.native / row['path']).stat().st_mode & 0o777, 0o600)
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            lane_transfer.assert_admitted(f.store, 'builder')
        with lane_transfer.Offline(f.source) as offline:
            self.assertEqual(offline.verify_native_stage(self.metadata.binding,
                manifest=self.manifest, metadata_path=self.metadata.path,
                expected_native_sha256=self.digest), result)
        before = self.state()
        self.assertEqual(self.restage(), result)
        self.assertEqual(before, self.state())

    def test_late_file_drift_refuses_before_any_file_or_intent_change(self):
        row = self.fixture.files[-1]
        path = self.fixture.native / row['path']
        path.write_bytes(path.read_bytes() + b'foreign progress\n')
        before, files = self.state(), self.files()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_return_conflict'):
            self.restage()
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_changed_metadata_or_binding_refuses_before_publication(self):
        f = self.fixture
        f.store.db.execute('UPDATE attempts SET turns=turns+1')
        before = self.files()
        with self.assertRaises(lane_transfer.Refused):
            self.restage()
        self.assertEqual(before, self.files())
        f.store.db.execute('UPDATE attempts SET turns=turns-1')
        binding = copy.deepcopy(self.metadata.binding)
        binding['target']['config_sha256'] = '0' * 64
        with self.assertRaises(lane_transfer.Refused):
            self.restage(binding=binding)
        self.assertEqual(before, self.files())

    def test_no_return_proof_no_write_even_if_metadata_is_staged(self):
        self.fixture.store.db.execute('DELETE FROM lane_transfer_returns')
        before, files = self.state(), self.files()
        with self.assertRaisesRegex(lane_transfer.Refused, 'return_receipt_mismatch'):
            self.restage()
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_old_manifest_or_seal_drift_is_not_replacement_authority(self):
        old = copy.deepcopy(self.fixture.manifest)
        old['files'][0]['sha256'] = '0' * 64
        before, files = self.state(), self.files()
        with self.assertRaises(lane_transfer.Refused):
            self.restage(previous_manifest=old)
        with self.assertRaises(lane_transfer.Refused):
            self.restage(previous_seal_sha256='0' * 64)
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_changed_native_path_or_binary_refuses(self):
        manifest = copy.deepcopy(self.manifest)
        manifest['files'][0]['path'] = manifest['files'][0]['path'].replace('/01/', '/02/')
        before, files = self.state(), self.files()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_return_scope_mismatch'):
            self.restage(manifest=manifest)
        manifest = copy.deepcopy(self.manifest)
        manifest['codex_sha256'] = '0' * 64
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_return_binary_changed'):
            self.restage(manifest=manifest)
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_links_and_nonprivate_files_refuse(self):
        f = self.fixture
        path = f.native / f.files[-1]['path']
        alias = f.root / 'alias'
        os.link(path, alias)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.restage()
        alias.unlink()
        path.chmod(0o644)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.restage()
        path.chmod(0o600)
        path.unlink()
        path.symlink_to(f.native / f.files[0]['path'])
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.restage()

    def test_failed_completion_keeps_intent_and_allows_exact_partial_retry(self):
        from mesh_runner.lane_native_return import _restage_native
        f = self.fixture
        with lane_transfer.Offline(f.source) as offline:
            offline.store.db.set_authorizer(lambda op, table, *_:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_INSERT and table == 'lane_transfer_files'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _restage_native(offline, self.path, **self.args(), guard=self.metadata.previous.guard)
        self.assertEqual(f.store.db.execute('SELECT count(*) FROM lane_transfer_native_returns').fetchone()[0], 1)
        self.assertEqual(f.store.db.execute('SELECT count(*) FROM lane_transfer_files WHERE transfer=?',
                                           (self.metadata.binding['transfer'],)).fetchone()[0], 0)
        # An interrupted publication may leave an exact mixture of old/new files.
        last = self.fixture.files[-1]
        (f.native / last['path']).write_bytes(self.old[last['path']])
        before_inode = (f.native / self.fixture.files[0]['path']).stat().st_ino
        self.assertTrue(self.restage()['staged_only'])
        self.assertEqual((f.native / self.fixture.files[0]['path']).stat().st_ino, before_inode)

    def test_completed_retry_never_resets_a_changed_native_file(self):
        self.restage()
        path = self.fixture.native / self.fixture.files[-1]['path']
        path.write_bytes(self.old[self.fixture.files[-1]['path']])
        before = self.files()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_file_digest_mismatch'):
            self.restage()
        self.assertEqual(before, self.files())

    def test_untracked_new_bytes_are_not_a_partial_return(self):
        row = self.fixture.files[0]
        (self.fixture.native / row['path']).write_bytes(self.contents[0])
        before, files = self.state(), self.files()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_return_conflict'):
            self.restage()
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_os_publication_failure_retains_fence_and_exact_retry_intent(self):
        parent = (self.fixture.native / self.fixture.files[0]['path']).parent
        before = self.files()
        parent.chmod(0o500)
        try:
            with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
                self.restage()
        finally:
            parent.chmod(0o700)
        self.assertEqual(before, self.files())
        self.assertEqual(lane_transfer.fence_record(self.fixture.store, 'builder')['phase'], 'staged')
        self.assertEqual(self.fixture.store.db.execute(
            'SELECT count(*) FROM lane_transfer_native_returns').fetchone()[0], 1)
        self.assertTrue(self.restage()['staged_only'])

    def test_recorded_intent_pins_the_next_native_capsule(self):
        parent = (self.fixture.native / self.fixture.files[0]['path']).parent
        parent.chmod(0o500)
        try:
            with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
                self.restage()
        finally:
            parent.chmod(0o700)
        manifest = copy.deepcopy(self.manifest)
        contents = [raw + b'{"type":"another_fixture"}\n' for raw in self.contents]
        for row, raw in zip(manifest['files'], contents):
            row.update(size=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        path, digest = self.publish(manifest=manifest, contents=contents)
        original = self.path
        self.path = path
        before, files = self.state(), self.files()
        try:
            with self.assertRaisesRegex(lane_transfer.Refused, 'native_return_intent_mismatch'):
                self.restage(expected_sha256=digest, manifest=manifest)
        finally:
            self.path = original
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_intent_insert_failure_rolls_back_before_any_native_write(self):
        from mesh_runner.lane_native_return import _restage_native
        before, files = self.state(), self.files()
        with lane_transfer.Offline(self.fixture.source) as offline:
            offline.store.db.set_authorizer(lambda op, table, *_:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_INSERT and table == 'lane_transfer_native_returns'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _restage_native(offline, self.path, **self.args(), guard=self.metadata.previous.guard)
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def test_changed_phase_cannot_repair_or_replace_files(self):
        for phase in ('retired', 'active'):
            with self.subTest(phase=phase):
                self.fixture.store.db.execute('UPDATE lane_transfers SET phase=?', (phase,))
                before, files = self.state(), self.files()
                with self.assertRaisesRegex(lane_transfer.Refused, 'target_staging_required'):
                    self.restage()
                self.assertEqual(before, self.state())
                self.assertEqual(files, self.files())

    def test_public_entry_requires_protected_anchor(self):
        from mesh_runner.lane_writer_lock import Refused as LockRefused
        before, files = self.state(), self.files()
        with lane_transfer.Offline(self.fixture.source) as offline:
            with self.assertRaisesRegex(LockRefused, 'unsafe_lane_writer_anchor'):
                offline.restage_native(self.path, **self.args())
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())

    def cli_args(self):
        f, m = self.fixture, self.metadata
        args = []
        for flag, value in (('binding', m.binding), ('manifest', self.manifest),
                            ('previous-binding', f.binding), ('previous-manifest', f.manifest)):
            path = f.root / ('control-' + flag)
            digest = lane_capsule._publish_private(_encode(value), path)
            args.extend(('--' + flag, str(path), '--' + flag + '-sha256', digest))
        return [*args, '--capsule', str(self.path), '--capsule-sha256', self.digest,
                '--metadata', str(m.path), '--previous-native-sha256', m.previous.digest,
                '--previous-seal', str(m.seal_path), '--previous-seal-sha256', m.seal_sha]

    def test_cli_reports_only_refusal_and_keeps_state_and_files(self):
        args = self.cli_args()
        before, files = self.state(), self.files()
        run = subprocess.run([sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer',
            'restage-native', *args], env={'HOME': str(self.fixture.root), 'PATH': os.defpath,
                'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src')},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(run.returncode, 3, run.stdout + run.stderr)
        self.assertEqual(json.loads(run.stdout),
                         dict(refused=True, reason='unsafe_lane_writer_anchor'))
        self.assertNotIn(str(self.fixture.root), run.stdout + run.stderr)
        self.assertNotIn('Traceback', run.stderr)
        self.assertEqual(before, self.state())
        self.assertEqual(files, self.files())


@unittest.skipUnless(os.geteuid() == 0 and sys.platform == 'linux',
    'public native return needs a protected anchor in isolated Linux CI')
class ProtectedNativeReturn(unittest.TestCase):
    def test_unprivileged_public_native_return_and_fresh_cli_retry(self):
        import shutil
        import tempfile
        import test_lane_native
        import test_lane_retire
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-native-return-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            anchor = root / 'anchor'
            anchor.touch(mode=0o444)
            anchor.chmod(0o444)
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            for module in (test_lane_native, test_lane_retire, metadata_fixture, sys.modules[__name__]):
                shutil.copyfile(module.__file__, root / Path(module.__file__).name)
            for path in root.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            code = '''
import json,subprocess,sys
from pathlib import Path
from mesh_runner import lane_transfer,lane_writer_lock
from test_lane_native_return import NativeReturn
t=NativeReturn(methodName='runTest');t.protected_anchor=Path(sys.argv[1])
try:
    t.setUp(); f=t.fixture; t.metadata.previous.guard.close()
    guard=lane_writer_lock.WriterLock.claim(t.protected_anchor)
    try:
        with lane_transfer.Offline(f.source) as offline:
            try: offline.restage_native(t.path,**t.args())
            except lane_writer_lock.Refused: pass
            else: raise AssertionError('native return ignored supervisor lock')
    finally: guard.close()
    with lane_transfer.Offline(f.source) as offline:
        assert offline.restage_native(t.path,**t.args())['staged_only']
    run=subprocess.run([sys.executable,'-m','mesh_runner.cli','lane-transfer','restage-native',
        *t.cli_args()],capture_output=True,text=True,timeout=20)
    assert run.returncode==0,(run.stdout,run.stderr)
    assert json.loads(run.stdout)['staged_only']
    assert {r[0] for r in f.store.db.execute('SELECT turns FROM attempts')}=={16}
    assert f.store.db.execute("SELECT count(*) FROM slots WHERE state='leased'").fetchone()[0]==2
    assert all(t.files()[row['path']]==raw for row,raw in zip(t.manifest['files'],t.contents))
    try: lane_transfer.assert_admitted(f.store,'builder')
    except lane_transfer.Refused: pass
    else: raise AssertionError('native return admitted a writer')
    print(json.dumps(dict(native_returned=True,writer_closed=True,fresh_cli_retry=True,
                          same_uid_generated_fixture=True)))
finally: t.doCleanups()
'''
            child = subprocess.run([sys.executable, '-c', code, str(anchor)], cwd=root,
                env={'HOME': str(root), 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1'},
                user=12001, group=12001, extra_groups=[12001],
                capture_output=True, text=True, timeout=40)
            self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
            self.assertEqual(json.loads(child.stdout), dict(native_returned=True,
                writer_closed=True, fresh_cli_retry=True, same_uid_generated_fixture=True))


if __name__ == '__main__':
    unittest.main()
