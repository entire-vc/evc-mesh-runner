"""Preparatory commands use real subprocesses, private files and SQLite."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

from mesh_runner import lane_transfer
import test_lane_native as fixtures
from tmux_support import TMUX, check_tmux


@unittest.skipUnless(os.geteuid() > 0, 'owner commands require a non-root process')
class TransferCommands(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.NativeTransport(
            'test_exact_two_sessions_stage_and_retry_without_admission_or_credential_copy')
        self.addCleanup(self.fixture.doCleanups)
        self.fixture.setUp()
        self.root = self.fixture.root
        self.binding, self.binding_sha = self.control('binding.json', self.fixture.binding)
        self.manifest, self.manifest_sha = self.control('manifest.json', self.fixture.manifest)

    def control(self, name, value):
        path = self.root / name
        raw = json.dumps(value, sort_keys=True).encode()
        path.write_bytes(raw)
        path.chmod(0o600)
        return path, hashlib.sha256(raw).hexdigest()

    def run_cli(self, operation, *args, expected=0, binding=None, binding_sha=None):
        result = subprocess.run(
            [sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer', operation,
             '--binding', str(binding or self.binding),
             '--binding-sha256', binding_sha or self.binding_sha, *map(str, args)],
            env={'HOME': str(self.root), 'PATH': os.defpath,
                 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src')},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        self.assertNotIn('Traceback', result.stderr)
        return json.loads(result.stdout) if result.stdout else None

    def test_version_three_checks_the_source_before_installing_a_fence(self):
        import uuid
        f = self.fixture
        f.store.db.execute('DELETE FROM lane_transfers')
        anchor = dict(path=str(f.root / 'anchor'), device=1, inode=1)
        binding = dict(f.binding, version=3, shared_endpoint='source', codex_profile='builder',
                       writer_locks=dict(source=anchor, target=dict(anchor, inode=2)),
                       actor_id=str(uuid.uuid4()),
                       fresh_sessions={row['attempt']: row['session_id'] for row in f.files})
        path, digest = self.control('fresh.json', binding)
        result = self.run_cli('fence-source', binding=path, binding_sha=digest, expected=3)
        self.assertEqual(result['reason'], 'pending_task_scope_mismatch')
        self.assertIsNone(lane_transfer.fence_record(f.store, 'builder'))
        f.store.db.execute("UPDATE attempts SET harness='agy'")
        self.assertEqual(self.run_cli('fence-source', binding=path, binding_sha=digest)['phase'], 'exporting')

    def test_supported_preparation_commands_preserve_both_fences_and_sessions(self):
        source = self.run_cli('fence-source')
        self.assertEqual(source['phase'], 'exporting')
        metadata = self.root / 'exported.metadata'
        exported = self.run_cli('export-metadata', '--output', metadata)
        self.assertEqual(exported['sha256'], self.fixture.metadata_sha)
        native = self.root / 'exported.native'
        exported_native = self.run_cli('export-native', '--manifest', self.manifest,
                                       '--manifest-sha256', self.manifest_sha, '--output', native)
        staged = self.run_cli('stage-metadata', '--capsule', metadata,
                             '--capsule-sha256', exported['sha256'])
        self.assertEqual(staged['phase'], 'staged')
        args = ('--capsule', native, '--capsule-sha256', exported_native['sha256'],
                '--manifest', self.manifest, '--manifest-sha256', self.manifest_sha,
                '--metadata', metadata)
        result = self.run_cli('stage-native', *args)
        self.assertTrue(result['staged_only'])
        self.assertEqual(self.run_cli('stage-native', *args), result)
        for row in self.fixture.files:
            self.assertEqual((self.fixture.destination / row['path']).read_bytes(),
                             (self.fixture.native / row['path']).read_bytes())
            self.assertEqual(self.fixture.target_store.get(row['attempt']).session_id, row['session_id'])
        self.assertEqual(lane_transfer.fence_record(self.fixture.store, 'builder')['phase'], 'exporting')
        self.assertEqual(lane_transfer.fence_record(self.fixture.target_store, 'builder')['phase'], 'staged')

    def test_binding_and_control_boundaries_do_not_print_payload_or_open_target(self):
        output = self.root / 'not-published'
        result = self.run_cli('export-metadata', '--output', output,
                              binding_sha='0'*64, expected=3)
        self.assertEqual(result['reason'], 'capsule_digest_mismatch')
        self.assertFalse(output.exists())
        bad = copy.deepcopy(self.fixture.binding)
        bad['target']['uid'] += 10000
        binding, digest = self.control('wrong-owner.json', bad)
        result = self.run_cli('stage-metadata', '--capsule', self.fixture.metadata,
                              '--capsule-sha256', self.fixture.metadata_sha,
                              binding=binding, binding_sha=digest, expected=3)
        self.assertEqual(result['reason'], 'capsule_owner_identity_mismatch')
        self.assertIsNone(lane_transfer.fence_record(self.fixture.target_store, 'builder'))
        raw = b'{"private_fixture_marker": "never-print",'
        self.binding.write_bytes(raw)
        result = self.run_cli('fence-source', binding_sha=hashlib.sha256(raw).hexdigest(), expected=3)
        self.assertEqual(result['reason'], 'invalid_control_json')
        self.assertNotIn('private_fixture_marker', json.dumps(result))

    def test_private_control_file_and_existing_output_are_required(self):
        output = self.root / 'existing'
        output.write_text('must survive')
        output.chmod(0o600)
        result = self.run_cli('export-metadata', '--output', output, expected=3)
        self.assertEqual(result['reason'], 'capsule_exists')
        self.assertEqual(output.read_text(), 'must survive')
        self.binding.chmod(0o644)
        result = self.run_cli('fence-source', expected=3)
        self.assertEqual(result['reason'], 'unsafe_capsule')
        self.binding.chmod(0o600)
        alias = self.root / 'alias'
        os.link(self.binding, alias)
        result = self.run_cli('fence-source', expected=3)
        self.assertEqual(result['reason'], 'unsafe_capsule')

    def test_verification_reopens_files_in_a_new_owner_process_without_payload_output(self):
        digest = self.fixture.export()
        self.fixture.import_metadata()
        args = ('--manifest', self.manifest, '--manifest-sha256', self.manifest_sha,
                '--metadata', self.fixture.metadata, '--native-sha256', digest)
        result = self.run_cli('verify-native-stage', *args, expected=3)
        self.assertEqual(result['reason'], 'native_stage_receipt_required')
        staged = self.fixture.stage(digest)
        verified = self.run_cli('verify-native-stage', *args)
        self.assertTrue(verified['staged_only'])
        self.assertEqual(verified['native_sha256'], staged['native_sha256'])
        self.assertNotIn('nonsecret fixture', json.dumps(verified))
        (self.fixture.destination / self.fixture.files[0]['path']).unlink()
        result = self.run_cli('verify-native-stage', *args, expected=3)
        self.assertEqual(result['reason'], 'unsafe_native_file')
        self.assertEqual(lane_transfer.fence_record(self.fixture.target_store, 'builder')['phase'], 'staged')
    def test_preparation_does_not_expose_activation_or_unfence(self):
        for operation in ('activate', 'rollback', 'unfence'):
            with self.subTest(operation=operation):
                self.run_cli(operation, expected=2)
        self.assertEqual(lane_transfer.fence_record(self.fixture.store, 'builder')['phase'], 'exporting')
        self.assertIsNone(lane_transfer.fence_record(self.fixture.target_store, 'builder'))

    def test_held_supervisor_lock_refuses_command_then_positive_retry(self):
        with lane_transfer.Offline(self.fixture.source):
            result = self.run_cli('fence-source', expected=3)
            self.assertEqual(result['reason'], 'runner_still_running')
        self.assertEqual(self.run_cli('fence-source')['phase'], 'exporting')

    def test_observation_publishes_private_result_without_admission(self):
        check_tmux(self)
        binary = Path(TMUX).resolve()
        contexts, digest = self.control('contexts.json', dict(
            version=1, tmux_binary=str(binary),
            tmux_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
            tmux_socket=str(self.root / 'absent.sock'), native_groups=[]))
        output = self.root / 'observation.json'
        result = self.run_cli('observe-source', '--contexts', contexts,
                              '--contexts-sha256', digest, '--output', output)
        self.assertTrue(result['observation_only'])
        self.assertEqual(hashlib.sha256(output.read_bytes()).hexdigest(), result['sha256'])
        self.assertTrue(json.loads(output.read_bytes())['observation_only'])
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        self.assertEqual(lane_transfer.fence_record(self.fixture.store, 'builder')['phase'], 'exporting')


if __name__ == '__main__':
    unittest.main()
