"""Target admission bookkeeping with synthetic, explicitly nonsecret contracts.

Source identity and seal in this fixture are generated test data, not evidence
that another OS user stopped or that a native account/session can resume.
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
import tempfile
import unittest

from mesh_runner import auth, config, config_receipt, lane_transfer, lane_writer_lock
from mesh_runner.lane_native import _encode, _receipt
from mesh_runner.lane_capsule import _publish_private
import test_lane_native as native_fixture


@unittest.skipUnless(os.geteuid() > 0, 'admission fixtures require a non-root owner')
class TargetAdmission(unittest.TestCase):
    def setUp(self):
        self.f = getattr(self, 'native_fixture_class', native_fixture.NativeTransport)(methodName='runTest')
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        f = self.f
        f.target.chmod(0o700)
        source_home, target_home = f.root / 'source-home', f.root / 'target-home'
        source_home.mkdir(mode=0o700)
        target_home.mkdir(mode=0o700)
        f.native.rename(source_home / 'native')
        f.native = source_home / 'native'
        f.destination.rename(target_home / 'native')
        f.destination = target_home / 'native'
        os.environ['HOME'] = str(target_home)
        prior = os.environ.get('CODEX_HOME')
        self.addCleanup(lambda: os.environ.pop('CODEX_HOME', None) if prior is None
                        else os.environ.__setitem__('CODEX_HOME', prior))
        os.environ['CODEX_HOME'] = str(f.destination)
        self.anchor = getattr(self, 'protected_anchor', f.root / 'anchor')
        if not hasattr(self, 'protected_anchor'):
            self.anchor.touch(mode=0o444)
        self.agent = config.AgentConfig('builder', 'fixture', 'codex', f.root, [],
            env={'HOME': str(target_home), 'CODEX_HOME': str(f.destination)}, writer_lock=self.anchor)
        source_uid = 12001 if os.getuid() != 12001 else 12002
        pin = config.runtime_identity.RuntimeIdentity(os.getuid(), os.getgid(),
            tuple(sorted(set(os.getgroups()) | {os.getgid()})), str(target_home), source_uid)
        self.cfg = config.RunnerConfig('http://invalid.test', f.target, [self.agent],
            workspace_pool_root=f.root / 'worktrees', runtime_identity=pin)
        self.configure_target()
        stamp = self.anchor.stat()
        f.binding.update(version=2, writer_lock=dict(path=str(self.anchor),
                         device=stamp.st_dev, inode=stamp.st_ino))
        # This source endpoint is a synthetic contract, not an actual identity observation.
        f.binding['source'].update(uid=source_uid, gid=source_uid, groups=[source_uid],
            home=str(source_home), native_home=str(f.native))
        f.binding['target'].update(home=str(target_home), native_home=str(f.destination),
                                  config_sha256=config_receipt.digest(self.cfg))
        profile = auth.codex_profile_id({'CODEX_HOME': str(f.native)})
        with lane_transfer.Offline(f.source) as offline:
            snapshot = offline.snapshot('builder', f.binding['transfer'],
                pool_root=f.root / 'worktrees', auth_profiles={profile})
        metadata = dict(format='mesh-runner-metadata-capsule-v1', binding=f.binding, snapshot=snapshot)
        f.metadata = f.root / 'metadata-v2'
        f.metadata_sha = _publish_private(_encode(metadata), f.metadata)
        f.manifest['metadata_sha256'] = f.metadata_sha
        contents = [base64.b64encode((f.native / row['path']).read_bytes()).decode('ascii')
                    for row in f.files]
        f.capsule = f.root / 'native-v2'
        self.digest = _publish_private(_encode(dict(format='mesh-runner-native-capsule-v1',
            binding=f.binding, manifest=f.manifest, contents=contents)), f.capsule)
        self.seal = dict(format='mesh-runner-source-retirement-v1', binding=f.binding,
                         receipt=_receipt(f.binding, f.manifest, self.digest), retired_only=True)
        self.seal_path = f.root / 'source-seal'
        self.seal_sha = _publish_private(_encode(self.seal), self.seal_path)
        with lane_transfer.Offline(f.target) as offline:
            offline.import_metadata(f.metadata, expected_sha256=f.metadata_sha, binding=f.binding)
            offline.stage_native(f.capsule, expected_sha256=self.digest, binding=f.binding,
                                 manifest=f.manifest, metadata_path=f.metadata)
        self.guard = lane_writer_lock._Lease.claim(self.anchor)
        self.addCleanup(self.guard.close)

    def configure_target(self):
        """Optional target fixture configuration, before its receipt is pinned."""

    def activate(self, **kw):
        from mesh_runner.lane_admission import _activate
        f = self.f
        with lane_transfer.Offline(f.target) as offline:
            return _activate(offline, binding=f.binding, manifest=f.manifest,
                metadata_path=f.metadata, native_sha256=self.digest,
                source_seal_path=kw.get('path', self.seal_path),
                source_seal_sha256=kw.get('digest', self.seal_sha), guard=self.guard)

    def phase(self):
        return lane_transfer.fence_record(self.f.target_store, 'builder')['phase']

    def test_exact_activation_retry_and_preflight_preserve_attempts(self):
        from mesh_runner import lane_admission
        before = list(map(dict, self.f.target_store.db.execute('SELECT * FROM attempts ORDER BY id')))
        result = self.activate()
        self.assertEqual(self.phase(), 'active')
        self.assertEqual(self.activate(), result)
        self.assertEqual(before, list(map(dict, self.f.target_store.db.execute('SELECT * FROM attempts ORDER BY id'))))
        lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
        # A preflight is not a writer grant, and a user-owned kernel anchor is insufficient.
        for guard in (None, self.guard):
            with self.assertRaises(lane_transfer.Refused):
                lane_transfer.assert_admitted(self.f.target_store, 'builder',
                    writer_lock=guard, pool_root=self.cfg.pool_root)

    def test_host_local_anchors_reverse_with_their_endpoints(self):
        from mesh_runner.lane_capsule import validate_binding, writer_anchor
        from mesh_runner.lane_return import _reverse

        forward = copy.deepcopy(self.f.binding)
        target = forward.pop('writer_lock')
        source = dict(target, path=str(self.f.root / 'source-anchor'), inode=target['inode'] + 1)
        forward.update(version=3, shared_endpoint='source',
                       writer_locks={'source': source, 'target': target})
        validate_binding(forward)
        self.assertEqual(writer_anchor(forward, 'source'), source)
        self.assertEqual(writer_anchor(forward, 'target'), target)
        reverse = dict(forward, transfer='00000000-0000-4000-8000-000000000001',
                       source=forward['target'], target=forward['source'], shared_endpoint='target',
                       writer_locks={'source': target, 'target': source})
        _reverse(reverse, forward)
        for changed in (dict(reverse, writer_locks=forward['writer_locks']),
                        dict(reverse, shared_endpoint='source')):
            with self.assertRaisesRegex(lane_transfer.Refused, 'return_binding_mismatch'):
                _reverse(changed, forward)

    def test_seal_mismatch_is_atomic_and_does_not_read_native_payload(self):
        changed = copy.deepcopy(self.seal)
        changed['receipt']['native_sha256'] = 'f' * 64
        path = self.f.root / 'wrong-seal'
        digest = _publish_private(_encode(changed), path)
        # Remove a selected file: seal mismatch must be reported before native traversal.
        (self.f.destination / self.f.files[0]['path']).unlink()
        with self.assertRaisesRegex(lane_transfer.Refused, 'source_retirement_seal_mismatch'):
            self.activate(path=path, digest=digest)
        self.assertEqual(self.phase(), 'staged')
        self.assertFalse(self.f.target_store.db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='lane_transfer_admissions'").fetchone())

    def test_changed_native_or_staged_guard_does_not_activate(self):
        path = self.f.destination / self.f.files[0]['path']
        original = path.read_bytes()
        path.write_bytes(original + b'{}\n')
        with self.assertRaises(lane_transfer.Refused):
            self.activate()
        path.write_bytes(original)
        self.f.target_store.mark('builder', self.f.binding['task_ids'][0], 'hold', 'fixture')
        with self.assertRaisesRegex(lane_transfer.Refused, 'staged_state_changed'):
            self.activate()
        self.assertEqual(self.phase(), 'staged')

    def test_commit_failure_rolls_back_admission_and_fence(self):
        from mesh_runner.lane_admission import _activate
        with lane_transfer.Offline(self.f.target) as offline:
            offline.store.db.set_authorizer(lambda op, table, column, db, cause:
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_UPDATE and table == 'lane_transfers'
                else sqlite3.SQLITE_OK)
            with self.assertRaises(sqlite3.DatabaseError):
                _activate(offline, binding=self.f.binding, manifest=self.f.manifest,
                    metadata_path=self.f.metadata, native_sha256=self.digest,
                    source_seal_path=self.seal_path, source_seal_sha256=self.seal_sha, guard=self.guard)
            offline.store.db.set_authorizer(None)
            self.assertEqual(lane_transfer.fence_record(offline.store, 'builder')['phase'], 'staged')
            self.assertFalse(offline.store.db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='lane_transfer_admissions'").fetchone())

    def test_config_and_environment_drift_refuse_before_helpers(self):
        from mesh_runner import lane_admission
        self.activate()
        lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
        lane_admission.check_env(self.f.target_store, 'builder', self.agent.env)
        for key, value in (('writer_lock', None), ('harness', 'claude'),
                           ('profile_dir', self.f.root / 'elsewhere')):
            original = getattr(self.agent, key)
            setattr(self.agent, key, value)
            try:
                with self.subTest(key=key), self.assertRaises(lane_transfer.Refused):
                    lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
            finally:
                setattr(self.agent, key, original)
        with self.assertRaises(lane_transfer.Refused):
            lane_admission.check_env(self.f.target_store, 'builder',
                                     dict(self.agent.env, CODEX_HOME=str(self.f.native)))
        # A different native directory inside the correct HOME also refuses
        # before any account helper is allowed to inspect it.
        original_native = os.environ['CODEX_HOME']
        os.environ['CODEX_HOME'] = str(Path(self.agent.env['HOME']) / 'other-native')
        try:
            with self.assertRaises(lane_transfer.Refused):
                lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
        finally:
            os.environ['CODEX_HOME'] = original_native
        original_digest = config_receipt.digest(self.cfg)
        self.agent.env['CODEX_HOME'] = str(self.f.native)
        try:
            self.assertEqual(config_receipt.digest(self.cfg), original_digest)
            with self.assertRaises(lane_transfer.Refused):
                lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
        finally:
            self.agent.env['CODEX_HOME'] = original_native
        self.cfg.runtime_identity = None
        with self.assertRaises(lane_transfer.Refused):
            lane_admission.preflight(self.f.target_store, self.cfg, self.agent)

    def test_ordinary_constructor_refuses_removed_lock_before_initialization(self):
        from mesh_runner.runner import AgentRunner
        self.activate()
        self.guard.close()
        self.agent.writer_lock = None
        # No Mesh client, adapter, environment reader or workspace pool may be
        # constructed under this changed contract. Real constructor, no mocks.
        with self.assertRaisesRegex(lane_transfer.Refused, 'admission_config_mismatch'):
            AgentRunner(self.cfg, self.agent, self.f.target_store)

    def test_detached_grant_cannot_fall_back_to_legacy_admission(self):
        self.activate()
        self.f.target_store.db.execute('DELETE FROM lane_transfers')
        with self.assertRaisesRegex(lane_transfer.Refused, 'admission_fence_required'):
            lane_transfer.assert_admitted(self.f.target_store, 'builder')

    def test_retired_flag_must_be_boolean(self):
        changed = dict(self.seal, retired_only=1)
        path = self.f.root / 'numeric-seal'
        digest = _publish_private(_encode(changed), path)
        with self.assertRaisesRegex(lane_transfer.Refused, 'source_retirement_seal_mismatch'):
            self.activate(path=path, digest=digest)
        self.assertEqual(self.phase(), 'staged')

    def test_unknown_phase_missing_or_changed_grant_stays_closed(self):
        from mesh_runner import lane_admission
        self.activate()
        db = self.f.target_store.db
        db.execute("UPDATE lane_transfers SET phase='future'")
        with self.assertRaises(lane_transfer.Refused):
            lane_admission.preflight(self.f.target_store, self.cfg, self.agent)
        db.execute("UPDATE lane_transfers SET phase='active'")
        db.execute("UPDATE lane_transfer_admissions SET grant_json='{}'")
        with self.assertRaises(lane_transfer.Refused):
            lane_admission.preflight(self.f.target_store, self.cfg, self.agent)

    def test_public_activation_refuses_mutable_anchor(self):
        self.guard.close()
        with lane_transfer.Offline(self.f.target) as offline:
            with self.assertRaises(lane_writer_lock.Refused):
                offline.activate_target(self.f.binding, manifest=self.f.manifest,
                    metadata_path=self.f.metadata, expected_native_sha256=self.digest,
                    source_seal_path=self.seal_path, source_seal_sha256=self.seal_sha)
        self.assertEqual(self.phase(), 'staged')

    def test_public_cli_refusal_keeps_private_values_out_of_output(self):
        self.guard.close()
        args = []
        for flag, value in (('binding', self.f.binding), ('manifest', self.f.manifest)):
            path = self.f.root / (flag + '.json')
            raw = _encode(value)
            path.write_bytes(raw)
            path.chmod(0o600)
            args += ['--' + flag, str(path), '--' + flag + '-sha256', hashlib.sha256(raw).hexdigest()]
        run = subprocess.run([sys.executable, '-m', 'mesh_runner.cli', 'lane-transfer',
            'activate-target', *args, '--metadata', str(self.f.metadata),
            '--native-sha256', self.digest, '--source-seal', str(self.seal_path),
            '--source-seal-sha256', self.seal_sha],
            env={'HOME': self.agent.env['HOME'], 'CODEX_HOME': str(self.f.destination),
                 'PATH': os.defpath, 'PYTHONPATH': str(Path(__file__).resolve().parents[1] / 'src')},
            capture_output=True, text=True, timeout=20)
        self.assertEqual(run.returncode, 3, run.stdout + run.stderr)
        self.assertTrue(json.loads(run.stdout)['refused'])
        self.assertNotIn(str(self.f.root), run.stdout + run.stderr)
        self.assertNotIn(self.f.binding['account_ref'], run.stdout + run.stderr)
        self.assertNotIn('Traceback', run.stderr)
        self.assertEqual(self.phase(), 'staged')


@unittest.skipUnless(sys.platform == 'linux' and os.getuid() == 0,
    'public target admission positive control needs a protected anchor in isolated Linux CI')
class ProtectedAdmission(unittest.TestCase):
    def test_unprivileged_public_activation_and_ordinary_pool_admission(self):
        import shutil
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-admit-test-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            anchor = root / 'anchor'
            anchor.touch(mode=0o444)
            anchor.chmod(0o444)
            # Only repository implementation and generated fixtures are copied.
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            shutil.copyfile(native_fixture.__file__, root / 'test_lane_native.py')
            shutil.copyfile(__file__, root / 'test_lane_admission.py')
            for path in (root / 'mesh_runner').rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            (root / 'mesh_runner').chmod(0o755)
            for name in ('test_lane_native.py', 'test_lane_admission.py'):
                (root / name).chmod(0o444)
            code = '''
import copy,hashlib,json,os,subprocess,sys,uuid
from pathlib import Path
from mesh_runner import lane_admission,lane_transfer,lane_writer_lock
from mesh_runner.workspace import WorkspacePool
from test_lane_admission import TargetAdmission
t=TargetAdmission(methodName='runTest'); t.protected_anchor=Path(sys.argv[1])
try:
    t.setUp(); f=t.f; t.guard.close()
    with lane_transfer.Offline(f.target) as offline:
        result=offline.activate_target(f.binding,manifest=f.manifest,metadata_path=f.metadata,
            expected_native_sha256=t.digest,source_seal_path=t.seal_path,source_seal_sha256=t.seal_sha)
        assert result['phase']=='active'
    lane_admission.preflight(f.target_store,t.cfg,t.agent)
    try: WorkspacePool(f.target_store,t.cfg.pool_root,[],owner='builder')
    except lane_transfer.Refused: pass
    else: raise AssertionError('unguarded pool admitted')
    guard=lane_writer_lock.WriterLock.claim(t.protected_anchor)
    try:
        WorkspacePool(f.target_store,t.cfg.pool_root,[],owner='builder',writer_lock=guard)
        try: lane_writer_lock.WriterLock.claim(t.protected_anchor)
        except lane_writer_lock.Refused: pass
        else: raise AssertionError('second supervisor admitted')
    finally: guard.close()
    args=[]
    for flag,value in (('binding',f.binding),('manifest',f.manifest)):
        path=f.root/(flag+'.json'); raw=json.dumps(value).encode()
        path.write_bytes(raw); path.chmod(0o600)
        args += ['--'+flag,str(path),'--'+flag+'-sha256',hashlib.sha256(raw).hexdigest()]
    run=subprocess.run([sys.executable,'-m','mesh_runner.cli','lane-transfer','activate-target',
        *args,'--metadata',str(f.metadata),'--native-sha256',t.digest,
        '--source-seal',str(t.seal_path),'--source-seal-sha256',t.seal_sha],
        capture_output=True,text=True,timeout=20)
    assert run.returncode==0,(run.stdout,run.stderr)
    assert json.loads(run.stdout)['phase']=='active'
    reverse=copy.deepcopy(f.binding)
    reverse.update(transfer=str(uuid.uuid4()),source=copy.deepcopy(f.binding['target']),
                   target=copy.deepcopy(f.binding['source']))
    reverse['target']['config_sha256']='f'*64
    before=list(map(dict,f.target_store.db.execute('SELECT * FROM attempts ORDER BY id')))
    guard=lane_writer_lock.WriterLock.claim(t.protected_anchor)
    try:
        with lane_transfer.Offline(f.target) as offline:
            try: offline.fence_active(reverse,previous_binding=f.binding)
            except lane_writer_lock.Refused: pass
            else: raise AssertionError('export admitted while supervisor holds anchor')
    finally: guard.close()
    with lane_transfer.Offline(f.target) as offline:
        assert offline.fence_active(reverse,previous_binding=f.binding)['fenced_only']
    args=[]
    for flag,value in (('binding',reverse),('previous-binding',f.binding)):
        path=f.root/('reverse-'+flag+'.json');raw=json.dumps(value).encode()
        path.write_bytes(raw);path.chmod(0o600)
        args+=['--'+flag,str(path),'--'+flag+'-sha256',hashlib.sha256(raw).hexdigest()]
    run=subprocess.run([sys.executable,'-m','mesh_runner.cli','lane-transfer','fence-active',
        *args],capture_output=True,text=True,timeout=20)
    assert run.returncode==0,(run.stdout,run.stderr)
    assert json.loads(run.stdout)['fenced_only']
    assert before==list(map(dict,f.target_store.db.execute('SELECT * FROM attempts ORDER BY id')))
    try: lane_admission.preflight(f.target_store,t.cfg,t.agent)
    except lane_transfer.Refused as exc: assert str(exc)=='lane_fenced'
    else: raise AssertionError('exporting lane admitted')
    print(json.dumps(dict(owner_admitted=True,unguarded_refused=True,second_writer_refused=True,
                          fresh_cli_retry=True,synthetic_source_seal=True,
                          active_refenced=True,export_cli_retry=True)))
finally: t.doCleanups()
'''
            child = subprocess.run([sys.executable, '-c', code, str(anchor)], cwd=root,
                env={'HOME': str(root), 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1'},
                user=12001, group=12001, extra_groups=[12001],
                capture_output=True, text=True, timeout=40)
            self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
            self.assertEqual(json.loads(child.stdout), dict(owner_admitted=True,
                unguarded_refused=True, second_writer_refused=True,
                fresh_cli_retry=True, synthetic_source_seal=True,
                active_refenced=True, export_cli_retry=True))
