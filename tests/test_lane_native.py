"""Scoped native transport uses only explicitly generated nonsecret rollouts."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
import uuid

from mesh_runner import auth, lane_transfer
from mesh_runner.store import Store


def private_parents(root, relative):
    """Create each fixture directory privately, independent of the caller's umask."""
    parent = root
    for component in Path(relative).parent.parts:
        parent /= component
        parent.mkdir(mode=0o700, exist_ok=True)


@unittest.skipUnless(os.geteuid() > 0, 'native owner fixtures require a non-root process')
class NativeTransport(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        old_home = os.environ['HOME']
        self.addCleanup(os.environ.__setitem__, 'HOME', old_home)
        os.environ['HOME'] = str(self.root)
        self.source, self.target = self.root / 'source', self.root / 'target'
        self.native = self.root / 'native-source'
        self.destination = self.root / 'native-target'
        self.native.mkdir(mode=0o700)
        self.destination.mkdir(mode=0o700)
        (self.root / 'worktrees').mkdir(mode=0o700)
        self.store = Store(self.source / 'runner.sqlite')
        self.addCleanup(self.store.close)
        self.target_store = Store(self.target / 'runner.sqlite')
        self.addCleanup(self.target_store.close)
        transfer = str(uuid.uuid4())
        source = dict(uid=os.getuid(), gid=os.getgid(),
                      groups=sorted(set(os.getgroups()) | {os.getgid()}), home=str(self.root),
                      state_dir=str(self.source), native_home=str(self.native), config_sha256='a'*64)
        self.binding = dict(version=1, lane='builder', transfer=transfer,
                            code_sha='c'*40, launcher_sha256='d'*64, harness='codex',
                            launch_mode='interactive', account_ref='codex/fixture', codex_profile='',
                            cwd=str(self.root), pool_root=str(self.root / 'worktrees'),
                            task_ids=[], source=source,
                            target=dict(source, state_dir=str(self.target),
                                        native_home=str(self.destination), config_sha256='b'*64))
        self.files = []
        for _ in range(2):
            a = self.store.create('builder', str(uuid.uuid4()), 'codex')
            self.store.update(a, state='running')
            self.store.update(a, state='waiting', session_id=str(uuid.uuid4()), turns=14)
            relative = f'sessions/2026/01/02/rollout-2026-01-02T03-04-05-{a.session_id}.jsonl'
            raw = (json.dumps(dict(type='session_meta', payload=dict(
                id=a.session_id, cwd=str(self.root), cli_version='0.0.0-fixture'))) + '\n' +
                json.dumps(dict(type='response_item', payload=dict(text='nonsecret fixture'))) + '\n'
            ).encode()
            path = self.native / relative
            private_parents(self.native, relative)
            path.write_bytes(raw)
            path.chmod(0o600)
            self.files.append(dict(attempt=a.id, task_id=a.task_id, session_id=a.session_id,
                                   path=relative, size=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
        self.files.sort(key=lambda row: row['attempt'])
        self.binding['task_ids'] = sorted(row['task_id'] for row in self.files)
        self.prepare_source()
        self.metadata = self.root / 'metadata.capsule'
        with lane_transfer.Offline(self.source) as offline:
            offline.fence_source('builder', transfer)
            self.metadata_sha = offline.export_metadata(
                self.binding, self.metadata,
                auth_profiles={auth.codex_profile_id({'CODEX_HOME': str(self.native)})})
        self.manifest = dict(version=1, cli_version='0.0.0-fixture', codex_sha256='e'*64,
                             metadata_sha256=self.metadata_sha, files=self.files)
        self.capsule = self.root / 'native.capsule'

    def prepare_source(self):
        """Optional real source inventory, before its first authenticated export."""

    def export(self, manifest=None):
        with lane_transfer.Offline(self.source) as offline:
            return offline.export_native(self.binding, manifest or self.manifest, self.capsule)

    def stage(self, digest, manifest=None):
        with lane_transfer.Offline(self.target) as offline:
            return offline.stage_native(self.capsule, expected_sha256=digest, binding=self.binding,
                                        manifest=self.manifest if manifest is None else manifest,
                                        metadata_path=self.metadata)

    def import_metadata(self):
        with lane_transfer.Offline(self.target) as offline:
            offline.import_metadata(self.metadata, expected_sha256=self.metadata_sha,
                                    binding=self.binding)

    def verify_stage(self, digest, manifest=None):
        with lane_transfer.Offline(self.target) as offline:
            return offline.verify_native_stage(self.binding,
                manifest=self.manifest if manifest is None else manifest,
                metadata_path=self.metadata, expected_native_sha256=digest)

    def test_persisted_stage_receipt_is_not_a_substitute_for_current_files(self):
        digest = self.export()
        self.import_metadata()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_stage_receipt_required'):
            self.verify_stage(digest)
        staged = self.stage(digest)
        self.assertEqual(self.verify_stage(digest), staged)
        row = dict(self.target_store.db.execute('SELECT * FROM lane_transfer_files').fetchone())
        self.assertEqual(row['native_sha256'], digest)
        self.assertEqual(row['metadata_sha256'], self.metadata_sha)
        # A later owner process must recheck the actual selected native files.
        path = self.destination / self.files[0]['path']
        original = path.read_bytes()
        path.write_bytes(original + b'changed\n')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_file_digest_mismatch'):
            self.verify_stage(digest)
        path.write_bytes(original)
        self.assertEqual(self.verify_stage(digest), staged)
        path.chmod(0o644)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.verify_stage(digest)
        path.chmod(0o600)
        path.unlink()
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.verify_stage(digest)
        self.assertEqual(lane_transfer.fence_record(self.target_store, 'builder')['phase'], 'staged')

    def test_stage_receipt_binding_and_schema_cannot_be_replaced_on_retry(self):
        digest = self.export()
        self.import_metadata()
        self.stage(digest)
        before = dict(self.target_store.db.execute('SELECT * FROM lane_transfer_files').fetchone())
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_stage_receipt_mismatch'):
            self.verify_stage('0'*64)
        self.target_store.db.execute("UPDATE lane_transfer_files SET manifest_sha256=?", ('0'*64,))
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_stage_receipt_mismatch'):
            self.stage(digest)
        self.assertEqual(self.target_store.db.execute(
            'SELECT manifest_sha256 FROM lane_transfer_files').fetchone()[0], '0'*64)
        self.target_store.db.execute('UPDATE lane_transfer_files SET manifest_sha256=?',
                                     (before['manifest_sha256'],))
        self.assertEqual(self.verify_stage(digest)['native_sha256'], digest)
        self.target_store.db.execute('ALTER TABLE lane_transfer_files ADD COLUMN unknown TEXT')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsupported_native_receipt_schema'):
            self.verify_stage(digest)

    def test_partial_publication_has_no_completion_receipt(self):
        digest = self.export()
        self.import_metadata()
        second = self.destination / self.files[1]['path']
        private_parents(self.destination, self.files[1]['path'])
        second.write_text('conflict')
        second.chmod(0o600)
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_native_conflict'):
            self.stage(digest)
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_stage_receipt_required'):
            self.verify_stage(digest)
        second.unlink()
        staged = self.stage(digest)
        self.assertEqual(self.verify_stage(digest), staged)

    def test_completion_receipt_does_not_hide_changed_metadata_guards_or_links(self):
        digest = self.export()
        self.import_metadata()
        self.stage(digest)
        self.verify_stage(digest)  # Positive control before each independent refusal.
        task = self.binding['task_ids'][0]
        self.target_store.mark('builder', task, 'permission_hold:fixture', 'held')
        with self.assertRaisesRegex(lane_transfer.Refused, 'staged_state_changed'):
            self.verify_stage(digest)
        self.assertEqual(self.target_store.mark('builder', task, 'permission_hold:fixture')[0], 'held')
        self.target_store.db.execute("DELETE FROM marks WHERE agent='builder' AND task_id=? "
                                     "AND key='permission_hold:fixture'", (task,))
        self.verify_stage(digest)
        row = self.files[0]
        path = self.destination / row['path']
        alias = self.root / 'linked-native'
        os.link(path, alias)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.verify_stage(digest)
        alias.unlink()
        self.verify_stage(digest)
        parent = path.parent
        parent.chmod(0o755)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.verify_stage(digest)
        parent.chmod(0o700)
        self.verify_stage(digest)
        parent.rename(parent.with_name('saved'))
        parent.symlink_to(parent.with_name('saved'), target_is_directory=True)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.verify_stage(digest)
        self.assertEqual(lane_transfer.fence_record(self.target_store, 'builder')['phase'], 'staged')

    def test_local_completion_rows_are_not_read_or_exported_as_runtime_state(self):
        from mesh_runner.lane_native import _RECEIPT_SCHEMA
        self.store.db.execute(_RECEIPT_SCHEMA)
        self.store.db.execute('INSERT INTO lane_transfer_files VALUES (?,?,?,?,?,?)',
                              ('other-lane', str(uuid.uuid4()), 'private-receipt-value',
                               'not-runtime-state', 'not-runtime-state', 'not-runtime-state'))
        # SQLite itself denies any receipt payload read during scoped export.
        def restrict(action, name, column, database, source):
            if action == sqlite3.SQLITE_READ and name == 'lane_transfer_files':
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        self.store.db.set_authorizer(restrict)
        self.addCleanup(self.store.db.set_authorizer, None)
        from mesh_runner.lane_snapshot import collect
        profile = auth.codex_profile_id({'CODEX_HOME': str(self.native)})
        snapshot = collect(self.store, 'builder', self.binding['transfer'],
                           self.root / 'worktrees', {profile})
        self.assertNotIn('lane_transfer_files', snapshot['tables'])
        self.assertNotIn('private-receipt-value', json.dumps(snapshot))

    def test_exact_two_sessions_stage_and_retry_without_admission_or_credential_copy(self):
        (self.native / 'auth.json').write_text('must never enter transport')
        digest = self.export()
        self.import_metadata()
        receipt = self.stage(digest)
        self.assertTrue(receipt['staged_only'])
        self.assertEqual(receipt['native_sha256'], digest)
        before = []
        for row in self.files:
            path = self.destination / row['path']
            self.assertEqual(path.read_bytes(), (self.native / row['path']).read_bytes())
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            before.append(path.stat().st_ino)
            attempt = self.target_store.get(row['attempt'])
            self.assertEqual(attempt.session_id, row['session_id'])
        self.assertEqual(self.stage(digest), receipt)
        self.assertEqual(before, [(self.destination / r['path']).stat().st_ino for r in self.files])
        self.assertFalse((self.destination / 'auth.json').exists())
        self.assertEqual(lane_transfer.fence_record(self.store, 'builder')['phase'], 'exporting')
        self.assertEqual(lane_transfer.fence_record(self.target_store, 'builder')['phase'], 'staged')

    def test_manifest_cannot_select_credentials_foreign_sessions_or_unbound_metadata(self):
        for kind in ('credential', 'foreign', 'metadata', 'unknown'):
            manifest = copy.deepcopy(self.manifest)
            if kind == 'credential': manifest['files'][0]['path'] = 'auth.json'
            if kind == 'foreign': manifest['files'][0]['session_id'] = str(uuid.uuid4())
            if kind == 'metadata': manifest['metadata_sha256'] = '0'*64
            if kind == 'unknown': manifest['extra'] = 'not allowed'
            with self.subTest(kind=kind), self.assertRaises(lane_transfer.Refused):
                self.export(manifest)
            self.assertFalse(self.capsule.exists())

    def test_native_digest_header_and_link_boundaries_refuse_without_publication(self):
        row = self.files[0]
        path = self.native / row['path']
        original = path.read_bytes()
        path.write_bytes(original + b'changed\n')
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_file_digest_mismatch'):
            self.export()
        path.write_bytes(original.replace(b'0.0.0-fixture', b'9.9.9-fixture'))
        changed = copy.deepcopy(self.manifest)
        changed['files'][0]['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        with self.assertRaisesRegex(lane_transfer.Refused, 'native_session_header_mismatch'):
            self.export(changed)
        path.unlink()
        outside = self.root / 'outside'
        outside.write_bytes(original)
        path.symlink_to(outside)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.export()
        self.assertFalse(self.capsule.exists())

    def test_stage_requires_staged_metadata_and_refuses_conflict_or_corruption(self):
        digest = self.export()
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_staging_required'):
            self.stage(digest)
        self.import_metadata()
        path = self.destination / self.files[0]['path']
        private_parents(self.destination, self.files[0]['path'])
        path.write_text('existing target must survive')
        path.chmod(0o600)
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_native_conflict'):
            self.stage(digest)
        self.assertEqual(path.read_text(), 'existing target must survive')
        path.unlink()
        raw = self.capsule.read_bytes()
        self.capsule.write_bytes(raw + b' ')
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_digest_mismatch'):
            self.stage(digest)
        self.assertFalse(path.exists())

    def test_invalid_manifest_is_refused_before_native_publication(self):
        digest = self.export()
        self.import_metadata()
        for manifest in ([], {}, 'not a manifest'):
            with self.subTest(manifest=manifest), self.assertRaises(lane_transfer.Refused):
                self.stage(digest, manifest)
        self.assertEqual(list(self.destination.iterdir()), [])

    def test_source_hardlink_and_target_parent_symlink_are_refused(self):
        path = self.native / self.files[0]['path']
        alias = self.root / 'alias'
        os.link(path, alias)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.export()
        alias.unlink()
        digest = self.export()
        self.import_metadata()
        outside = self.root / 'outside-target'
        outside.mkdir(mode=0o700)
        (self.destination / 'sessions').symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_native_file'):
            self.stage(digest)
        self.assertEqual(list(outside.iterdir()), [])
        self.assertEqual(lane_transfer.fence_record(self.target_store, 'builder')['phase'], 'staged')

    def test_partial_publication_keeps_fence_and_retries_without_replacing_files(self):
        digest = self.export()
        self.import_metadata()
        second = self.destination / self.files[1]['path']
        private_parents(self.destination, self.files[1]['path'])
        second.write_text('conflict')
        second.chmod(0o600)
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_native_conflict'):
            self.stage(digest)
        first = self.destination / self.files[0]['path']
        inode = first.stat().st_ino
        self.assertEqual(first.read_bytes(), (self.native / self.files[0]['path']).read_bytes())
        self.assertEqual(second.read_text(), 'conflict')
        self.assertEqual(lane_transfer.fence_record(self.target_store, 'builder')['phase'], 'staged')
        second.unlink()  # Fixture owner explicitly reconciles the conflicting file.
        self.stage(digest)
        self.assertEqual(first.stat().st_ino, inode)
        self.assertEqual(second.read_bytes(), (self.native / self.files[1]['path']).read_bytes())


if __name__ == '__main__':
    unittest.main()
