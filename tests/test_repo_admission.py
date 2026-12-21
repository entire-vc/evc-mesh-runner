"""Scoped additive repo admission: new repo attached, existing state preserved, fail closed."""
import copy
import datetime as dt
import io
import json
import os
import uuid
from dataclasses import replace
from pathlib import Path
from unittest.mock import PropertyMock, patch

from mesh_runner import checkout_scope, config as config_mod
from mesh_runner import repo_admission as admission
from mesh_runner import repo_access
from mesh_runner import workspace_requests as requests
from mesh_runner.checkpoint import manifest_digest
from mesh_runner.store import iso, now
from mesh_runner.workspace import RepoSpec, WorkspaceError
from fakes import AGENT_ID, FakeGitLab, FakeMesh, calls, task, wait_card, wait_time, write_replies
from test_runner import Bench, make_repo
from test_workspace_requests import WorkspaceRequests as _Fixture


class AdmissionFixture(Bench):
    parked = _Fixture.parked

    def setUp(self):
        super().setUp()
        self.extra = RepoSpec("extra", make_repo(self.root / "extra-src"), max_slots=2)
        self.cfg.source = self.root / "runner.toml"

    def fresh(self, **agent_changes):
        cfg = copy.deepcopy(self.cfg)
        cfg.agents[0].repos.append(self.extra)
        for k, v in agent_changes.items():
            setattr(cfg.agents[0], k, v)
        return cfg

    def ask(self, r, a, fresh=None, spec=None, **changes):
        values = dict(state=self.cfg.state_dir, agent=a.agent, task=a.task_id, attempt=a.id,
                      token=requests.generation(a), request_id=str(uuid.uuid4()),
                      repo=spec or self.extra, ttl=300)
        values.update(changes)
        sub = admission.submit(**values)
        with patch('mesh_runner.config.load', return_value=fresh or self.fresh()):
            r.tick()
        path = requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL) / (
            sub['request']['request_id'] + '.receipt.json')
        return sub, json.loads(path.read_text())['status'] if path.exists() else None


class AdmissionSpec(AdmissionFixture):
    def cache(self, repositories):
        from mesh_runner.repo_access import AccessKeeper
        from mesh_runner.store import Store
        store = Store(self.cfg.state_dir / 'runner.sqlite')
        self.addCleanup(store.close)
        AccessKeeper(store, self.agent.name).observe({'repository_access': {
            'revision': 3, 'repositories': [s.project._asdict() for s in repositories]}})
        return store

    def inventory(self):
        from mesh_runner.repo_access import identity
        spec = replace(self.extra, max_slots=18,
                       project=identity('gitlab', 'git.example', 'group/extra'))
        self.cfg.host_repositories = [spec]
        return spec

    def test_never_migrated_uses_legacy_without_creating_registry(self):
        self.agent.repos.append(self.extra)
        self.inventory()
        self.assertEqual(admission.configured_spec(self.cfg, self.agent, 'extra'), self.extra)
        self.assertFalse((self.cfg.state_dir / 'runner.sqlite').exists())

    def test_explicit_permission_uses_inventory_even_without_legacy_entry(self):
        spec = self.inventory()
        self.cache([spec])
        self.assertEqual(admission.configured_spec(self.cfg, self.agent, 'extra'), spec)

    def test_explicit_deny_does_not_fall_back_to_legacy(self):
        self.agent.repos.append(self.extra)
        self.inventory()
        self.cache([])
        self.assertIsNone(admission.configured_spec(self.cfg, self.agent, 'extra'))

    def test_corrupt_permission_does_not_fall_back_to_legacy(self):
        from mesh_runner import repo_access
        store = self.cache([])
        store.mark(self.agent.name, repo_access.STORE_TASK, repo_access.STORE_KEY, 'broken')
        with self.assertRaises(ValueError):
            admission.configured_spec(self.cfg, self.agent, 'app')


class RepoAdmission(AdmissionFixture):
    def test_failure_diagnostics_mask_known_credentials(self):
        r, (a,) = self.parked()
        secret = 'fixture-value'
        r.env['TEST_TOKEN'] = secret
        self.extra = replace(self.extra, remote='missing-' + secret)
        with self.assertLogs('mesh_runner', level='WARNING') as logs:
            sub, status = self.ask(r, a)
        self.assertEqual(status, 'failed_preserved')
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL)
                                 / (sub['request']['request_id'] + '.receipt.json'))
        for out in (json.dumps(receipt), '\n'.join(logs.output)):
            self.assertNotIn(secret, out)
            self.assertIn('[redacted]', out)
        self.assertLessEqual(len(receipt['error']['message']), 300)

    def test_failed_preconfigured_fetch_keeps_pool_and_existing_work(self):
        r, (a,) = self.parked()
        r.tick()  # settle ordinary wait metadata before the preservation snapshot
        self.extra = replace(self.extra, remote='missing-remote')
        r.agent.repos.append(self.extra)
        r.pool.repos['extra'] = self.extra
        old = r.store.get(a.id)
        path = Path(old.workspaces[0]) / 'README'
        path.write_text('uncommitted work\n')
        rows = r.pool.rows()
        with self.assertLogs('mesh_runner', level='WARNING') as logs:
            sub, status = self.ask(r, a, fresh=copy.deepcopy(self.cfg))
        self.assertEqual(status, 'failed_preserved')
        self.assertEqual(r.pool.repos['extra'], self.extra)
        self.assertIsInstance(r._pool_full(), bool)
        self.assertEqual(r.pool.rows(), rows)
        got = r.store.get(a.id)
        self.assertEqual((got.workspaces, got.session_id, got.wait),
                         (old.workspaces, old.session_id, old.wait))
        self.assertEqual(path.read_text(), 'uncommitted work\n')
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL)
                                 / (sub['request']['request_id'] + '.receipt.json'))
        self.assertEqual(receipt['error']['stage'], 'lease')
        self.assertEqual(receipt['error']['type'], 'WorkspaceError')
        self.assertIn('missing-remote', receipt['error']['message'])
        self.assertIn(sub['request']['request_id'], '\n'.join(logs.output))
        # The operator repairs the remote; the ordinary request can retry without losing the pool.
        self.extra = replace(self.extra, remote='origin')
        r.agent.repos[-1] = self.extra
        r.pool.repos['extra'] = self.extra
        self.assertEqual(self.ask(r, got, fresh=copy.deepcopy(self.cfg))[1], 'admitted')

    def test_failed_new_registration_rolls_back_only_the_new_entry(self):
        r, (a,) = self.parked()
        self.extra = replace(self.extra, remote='missing-remote')
        before = dict(r.pool.repos)
        _, status = self.ask(r, a)
        self.assertEqual(status, 'failed_preserved')
        self.assertEqual(r.pool.repos, before)
        self.assertFalse(r.store.mark(a.agent, a.task_id, f'repo_admission:{a.id}:extra')[0])

    def test_mesh_admission_uses_inventory_spec_instead_of_legacy(self):
        from mesh_runner.repo_access import identity
        r, (a,) = self.parked()
        legacy = replace(self.extra, max_slots=12)
        inventory = replace(self.extra, max_slots=18,
                            project=identity('gitlab', 'git.example', 'group/extra'))
        r.agent.repos.append(legacy)
        self.cfg.host_repositories = [inventory]
        r.access.observe({'repository_access': {'revision': 3, 'repositories': [
            inventory.project._asdict()]}})
        r._apply_access()
        _, status = self.ask(r, a, fresh=copy.deepcopy(self.cfg), spec=inventory)
        self.assertEqual(status, 'admitted')
        self.assertEqual(r.pool.repos['extra'], inventory)

    def test_new_repo_attached_existing_preserved(self):
        r, (a,) = self.parked()
        before = list(r.store.get(a.id).workspaces)
        sid = r.store.get(a.id).session_id
        _, status = self.ask(r, a)
        self.assertEqual(status, 'admitted')
        got = r.store.get(a.id)
        self.assertEqual(got.workspaces[:1], before)
        self.assertEqual(len(got.workspaces), 2)
        self.assertEqual((got.state, got.session_id), ('waiting', sid))
        self.assertEqual(sorted(r.pool.leased_to(a.id)), sorted(got.workspaces))
        self.assertIn('extra', r.pool.repos)
        self.assertIn('extra', self.agent_names(r))
        self.assertIn(got.workspaces[1], r._admission_notice(got))

    def agent_names(self, r):
        return [x.name for x in r.agent.repos]

    def test_retry_same_request_and_duplicate_request_are_idempotent(self):
        r, (a,) = self.parked()
        sub, status = self.ask(r, a)
        self.assertEqual(status, 'admitted')
        paths = list(r.store.get(a.id).workspaces)
        _, again = self.ask(r, a)       # new request id, repo already attached
        self.assertEqual(again, 'admitted')       # done journal is per attempt+repo
        self.assertEqual(r.store.get(a.id).workspaces, paths)
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)

    def test_duplicate_request_still_validates_leases(self):
        r, (a,) = self.parked()
        self.assertEqual(self.ask(r, a)[1], 'admitted')
        r.pool._set(Path(self.root / 'stray'), 'app', 'leased', a.id)
        self.assertEqual(self.ask(r, a)[1], 'rejected_foreign_lease')
        self.assertEqual(len(r.store.get(a.id).workspaces), 2)

    def test_crash_between_lease_and_commit_is_adopted_on_retry(self):
        r, (a,) = self.parked()
        with patch.object(r.store, 'update_with_marks', side_effect=RuntimeError('crash')):
            _, status = self.ask(r, a)
        self.assertEqual(status, 'failed_preserved')
        self.assertEqual(len(r.store.get(a.id).workspaces), 1)
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)          # lease exists, attempt not yet updated
        # A receipt is terminal for that request; a fresh request adopts the lease via the attempt+repo intent.
        _, status = self.ask(r, a)
        self.assertEqual(status, 'admitted')
        self.assertEqual(len(r.store.get(a.id).workspaces), 2)
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)

    def reject(self, want, session_env=None, **kw):
        r, (a,) = self.parked()
        if session_env:
            r._apply_env({**os.environ, **session_env})
        snapshot = (r.store.get(a.id).workspaces, sorted(r.pool.leased_to(a.id)))
        _, status = self.ask(r, a, **kw)
        self.assertEqual(status, want)
        self.assertEqual((r.store.get(a.id).workspaces, sorted(r.pool.leased_to(a.id))), snapshot)
        self.assertNotIn('extra', r.pool.repos)
        self.assertNotIn('extra', self.agent_names(r))

    def test_unrelated_config_drift_rejected(self):
        self.reject('rejected_config', fresh=self.fresh(profile_dir=Path('/elsewhere')))

    def test_credential_rotation_is_not_drift(self):
        r, (a,) = self.parked()
        fresh = self.fresh()
        fresh.mesh_basic_auth = 'rotated:pw'
        _, status = self.ask(r, a, fresh=fresh)
        self.assertEqual(status, 'admitted')

    def test_agent_env_credential_rotation_ok_but_runtime_env_change_is_drift(self):
        r, (a,) = self.parked()
        self.agent.env['API_TOKEN'] = self.agent.declared_env['API_TOKEN'] = 'old'
        rotated = self.fresh()
        rotated.agents[0].env = rotated.agents[0].declared_env = {**self.agent.env, 'API_TOKEN': 'new'}
        self.assertEqual(self.ask(r, a, fresh=rotated)[1], 'admitted')

    def test_inline_credential_rotation_is_not_drift(self):
        r, (a,) = self.parked()
        self.agent.inline_env = {'API_TOKEN': 'old'}
        rotated = self.fresh()
        rotated.agents[0].inline_env = {'API_TOKEN': 'new'}
        self.assertEqual(self.ask(r, a, fresh=rotated)[1], 'admitted')

    def test_inline_path_change_rejected(self):
        changed = self.fresh()
        changed.agents[0].inline_env = {'PATH': '/other'}
        self.reject('rejected_config', fresh=changed)

    def test_runtime_env_change_rejected(self):
        changed = self.fresh()
        changed.agents[0].env = changed.agents[0].declared_env = {**self.agent.env, 'PATH': '/other'}
        self.reject('rejected_config', fresh=changed)

    def test_session_env_applied_by_a_turn_is_not_drift(self):
        # the real parser path: env command output -> _read_env -> _apply_env mutates agent.env
        r, (a,) = self.parked()
        out = f'PATH={os.environ["PATH"]}:/routed/bin\nCLAUDE_CONFIG_DIR=/acct\nHTTPS_PROXY=http://p\nMESH_RUNNER_LANE=x\n'
        done = type('P', (), {'returncode': 0, 'stdout': out, 'stderr': ''})()
        declared = dict(r.agent.env)             # what a reload of the config file declares
        r.agent.env_command = ['env-cmd']
        with patch('mesh_runner.runner.subprocess.run', return_value=done):
            r._fresh_env()
        self.assertTrue(r.agent.env['PATH'].endswith('/routed/bin'))
        before = list(r.store.get(a.id).workspaces)
        fresh = self.fresh(env_command=['env-cmd'])
        fresh.agents[0].env = declared
        _, status = self.ask(r, a, fresh=fresh)
        self.assertEqual(status, 'admitted')
        self.assertEqual(r.store.get(a.id).workspaces[:1], before)

    def test_session_env_still_leaves_declared_drift_rejected(self):
        changed = self.fresh()
        changed.agents[0].env = changed.agents[0].declared_env = {**self.agent.declared_env, 'PATH': '/other'}
        self.reject('rejected_config', fresh=changed, session_env={'PATH': '/routed/bin'})

    def test_unreviewed_spec_rejected(self):
        self.reject('rejected_spec_mismatch', spec=replace(self.extra, max_slots=3))

    def test_stale_generation_rejected(self):
        self.reject('rejected_wait_generation', token='0' * 64)

    def test_active_writer_foreign_lease_and_stale_state_rejected(self):
        r, (a,) = self.parked()
        row = r.store.get(a.id)
        r.store.update(row, state='running')
        _, status = self.ask(r, a)
        self.assertEqual(status, 'rejected_identity_or_state')
        r.store.update(r.store.get(a.id), state='waiting', pid=1)
        with patch('mesh_runner.adapters.base.group_alive', return_value=True):
            _, status = self.ask(r, a)
        self.assertEqual(status, 'rejected_active_writer')
        r.store.update(r.store.get(a.id), pid=0)
        r.pool._set(Path(self.root / 'stray'), 'app', 'leased', a.id)    # lease not in attempt.workspaces
        _, status = self.ask(r, a)
        self.assertEqual(status, 'rejected_foreign_lease')
        self.assertEqual(len(r.store.get(a.id).workspaces), 1)

    def test_full_pool_rejected_without_registering(self):
        r, (a,) = self.parked()
        self.extra = replace(self.extra, max_slots=0)
        _, status = self.ask(r, a)
        self.assertEqual(status, 'rejected_pool_full')
        self.assertNotIn('extra', r.pool.repos)


class RealConfigFixture(AdmissionFixture):
    """Runner config comes from a real TOML read by the shipped loader: the first runner, the
    restarted runner and the admission's fresh read all use it. Nothing replaces the loader: every read
    goes through it, and only the two bench timings below are laid on top of its result."""

    def setUp(self):
        super().setUp()
        # wake_poll_seconds and heartbeat_seconds are no longer [runner] options; the bench polls and
        # beats on every tick, so each read of the file (the fixture's and the admission's fresh read
        # alike) gets the same two values on top of what the shipped loader returned
        shipped = config_mod.load
        loader = patch.object(config_mod, 'load', side_effect=lambda path: replace(
            shipped(path), wake_poll_seconds=0, heartbeat_seconds=0))
        loader.start()
        self.addCleanup(loader.stop)
        key = self.root / 'agent.key'
        key.write_text('k')
        key.chmod(0o600)
        self.key = key
        self.toml = self.root / 'runner.toml'
        self.write_toml()
        self.reload()

    def write_toml(self, extra=False, profile_dir=None):
        a = self.agent
        repos = [(r.name, r.base, r.max_slots) for r in a.repos if r.name != self.extra.name]
        if extra:
            repos.append((self.extra.name, self.extra.base, self.extra.max_slots))
        text = (f'[runner]\nmesh_url = "http://mesh"\nstate_dir = "{self.cfg.state_dir}"\n'
                'load_hold_per_cpu = 0\n\n'
                f'[[agents]]\nname = "{a.name}"\nkey_file = "{self.key}"\nharness = "claude"\n'
                f'profile_dir = "{profile_dir or a.profile_dir}"\n'
                f'\n[agents.env]\nFAKE_REPLIES = "{self.replies}"\nFAKE_CALLS = "{self.calls}"\n')
        for name, base, slots in repos:
            text += f'\n[[agents.repos]]\nname = "{name}"\nbase = "{base}"\nmax_slots = {slots}\n'
        self.toml.write_text(text)

    def reload(self):
        """What a (re)started runner does: load the file with the shipped loader."""
        self.cfg = config_mod.load(self.toml)
        self.agent = self.cfg.agents[0]
        self.assertEqual(self.cfg.source, self.toml)

    def fresh(self, **agent_changes):
        self.write_toml(extra=True, **agent_changes)

    def ask(self, r, a, fresh=True, spec=None, **changes):
        if fresh is True:
            self.write_toml(extra=True)             # the additive repo, as an operator would add it
        values = dict(state=self.cfg.state_dir, agent=a.agent, task=a.task_id, attempt=a.id,
                      token=requests.generation(a), request_id=str(uuid.uuid4()),
                      repo=spec or self.extra, ttl=300)
        values.update(changes)
        sub = admission.submit(**values)
        r.tick()
        path = requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL) / (
            sub['request']['request_id'] + '.receipt.json')
        return sub, json.loads(path.read_text())['status'] if path.exists() else None


class LocalCanonAdmission(RealConfigFixture):
    """Real config, Git repositories, Store, spool, lease and resumed child process."""

    def setUp(self):
        super().setUp()
        from mesh_runner.workspace import git
        self.canonical = self.extra.base.parent / 'origin.git'
        self.local_identity = str(uuid.uuid4())
        git(self.canonical, 'config', 'mesh-runner.localCanonIdentity', self.local_identity)
        self.write_local_config()
        self.reload()

    def write_local_config(self, *, legacy_lane=False, **changes):
        self.write_toml(extra=legacy_lane)
        text = self.toml.read_text().replace(
            f'FAKE_CALLS = "{self.calls}"\n',
            f'FAKE_CALLS = "{self.calls}"\nFAKE_OUTCOMES = "{self.root / "outcomes.jsonl"}"\n')
        self.toml.write_text(text)
        values = dict(name='extra', base=str(self.extra.base), canonical=str(self.canonical),
                      identity=self.local_identity, max_slots=4)
        values.update(changes)
        text = '\n[[local_canon_repositories]]\n' + ''.join(
            f'{k} = {json.dumps(v)}\n' for k, v in values.items())
        # Positive forge control: the existing ordinary path remains Mesh-authorized.
        text += (f'\n[[repositories]]\nname = "app"\nbase = "{self.agent.repos[0].base}"\n'
                 f'max_slots = {self.agent.repos[0].max_slots}\n'
                 f'provider = "gitlab"\nhost = "{getattr(self, "forge_host", "git.example")}"\n'
                 'project_path = "g/app"\n')
        with self.toml.open('a') as out:
            out.write(text)

    def local_parked(self, count=1):
        self.agent.repos[0] = replace(self.agent.repos[0], max_slots=count)
        self.write_local_config()
        self.reload()
        r, attempts = self.parked(count)
        self.write_local_config()
        r.access.observe({'repository_access': {'revision': 2, 'repositories': [
            {'provider': 'gitlab', 'host': getattr(self, 'forge_host', 'git.example'), 'project_path': 'g/app'}]}})
        r._apply_access()
        r.tick()
        return r, [r.store.get(a.id) for a in attempts]

    def local_cli(self, a, *, operation='admit', request_id=None, binding_id=None, **changes):
        import logging
        from contextlib import redirect_stdout, redirect_stderr
        from io import StringIO
        from mesh_runner import cli
        root_log = logging.getLogger()
        self.addCleanup(root_log.setLevel, root_log.level)
        self.addCleanup(setattr, root_log, 'handlers', root_log.handlers[:])
        fields = dict(agent=a.agent, task=a.task_id, attempt=a.id,
                      wait_generation=requests.generation(a), request_id=request_id or str(uuid.uuid4()),
                      repo='extra')
        fields.update(changes)
        commands = {'admit': 'admit-workspace-repo', 'revoke': 'revoke-workspace-repo',
                    'handback': 'admit-workspace-handback'}
        if operation == 'handback':
            fields.pop('wait_generation')
        args = [commands[operation],
                '--config', str(self.toml), '--local-canon']
        for key, value in fields.items():
            args.extend(['--' + key.replace('_', '-'), value])
        if binding_id:
            args.extend(['--binding-id', binding_id])
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            try:
                code = cli.main(args)
            except SystemExit as exc:
                code = exc.code
        return code, json.loads(out.getvalue()) if out.getvalue().strip() else {}, err.getvalue()

    def local_request(self, r, a, **kw):
        from mesh_runner import local_canon
        code, result, err = self.local_cli(a, **kw)
        self.assertEqual(code, 0, err)
        r.tick()
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL)
                                 / (result['request']['request_id'] + '.receipt.json'))
        return result['request'], receipt

    def return_legacy_owner(self, mode, *, create_destination=True):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git

        card = task(51, cat='review' if mode == 'review' else 'in_progress')
        mesh = FakeMesh([card])
        self.write_toml(extra=True)
        self.reload()
        r = self.runner(mesh)
        old = r.store.create(self.agent.name, card['id'], self.agent.harness, mode=mode)
        path = r.pool.lease(old.id, 'extra')
        (path / 'README').write_text('legacy local work\n')
        if mode == 'review':
            git(path, 'commit', '-qam', 'review fixture')
        head = git(path, 'rev-parse', 'HEAD')
        r.store.update(old, turns=1, workspaces=[str(path)])
        old = r.store.get(old.id)
        r._note_ownership_loss(old, {**card, 'assignee_id': 'agent-lead'})
        r.store.update(old, state='completed')
        self.assertEqual(local_canon.bindings(r, old), [])
        self.write_local_config(legacy_lane=True)
        self.reload()
        r = self.runner(mesh)
        r.refresh_me()
        new = (r.store.create(self.agent.name, card['id'], self.agent.harness, mode=mode)
               if create_destination else None)
        return r, card, old, new, head

    def assert_legacy_owner_restores(self, mode):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git

        r, card, old, new, head = self.return_legacy_owner(mode)
        row, = r._ownership_checkpoints(new, card)
        self.assertEqual(row['repo'], 'extra')
        self.assertEqual(r.pool._checkpoint_rows(old.id)[0]['phase'], 'transferred')
        self.assertEqual(local_canon.bindings(r, new), [])
        paths, _ = r.pool.restore(new.id, expected_repos={'extra'})
        path = Path(paths[0])
        self.assertEqual(git(path, 'rev-parse', 'HEAD'), head)
        self.assertEqual((path / 'README').read_text(), 'legacy local work\n')

    def test_legacy_local_canon_work_uses_current_lane_admission(self):
        self.assert_legacy_owner_restores('work')

    def test_legacy_local_canon_review_uses_current_lane_admission(self):
        self.assert_legacy_owner_restores('review')

    def test_legacy_local_handback_starts_on_first_tick_after_config_drift_restart(self):
        from mesh_runner.workspace import git

        r, card, old, _, head = self.return_legacy_owner('work', create_destination=False)
        write_replies(self.replies, {old.task8: wait_time()})
        with self.toml.open('a') as out:
            out.write(f'\n[[agents]]\nname = "neighbor"\nkey_file = "{self.key}"\n'
                      f'harness = "claude"\nprofile_dir = "{self.root / "neighbor"}"\n')
        self.assertEqual(r._admission_drift('extra', local=True), ('agent config drift', None))

        r.tick()
        refused, = [a for a in r.store.on_task(card['id']) if a.state == 'aborted']
        self.assertEqual((refused.turns, refused.pid), (0, 0))
        self.assertEqual(r.pool._checkpoint_rows(old.id)[0]['phase'], 'released')
        saved = r.store.mark(old.agent, old.task_id, 'prestart:work')

        self.reload()
        restarted = self.runner(r.mesh)
        self.assertEqual(restarted._admission_drift('extra', local=True)[0], '')
        restarted.tick()
        active = restarted.store.open_for_task(old.agent, old.task_id)
        self.assertIsNotNone(active, restarted.prestart.reason(card, 'work', reconcile=False))
        self.assertEqual(active.turns, 1)
        self.assertEqual(restarted.pool._checkpoint_rows(old.id)[0]['phase'], 'transferred')
        restored, = [Path(p) for p in active.workspaces if Path(p).parent.name == 'extra']
        self.assertEqual(git(restored, 'rev-parse', 'HEAD'), head)
        self.assertEqual((restored / 'README').read_text(), 'legacy local work\n')
        self.assertIn('config drift (restart required): agent config drift', refused.note)
        self.assertFalse(saved and saved[0])

    def test_loaded_config_change_rechecks_cached_local_handback(self):
        from mesh_runner.workspace import OwnershipAdmissionRefused

        r, card, old, _, _ = self.return_legacy_owner('work', create_destination=False)
        refusal = OwnershipAdmissionRefused(
            'ownership checkpoint: extra: local canonical handback requires a fresh exact admission',
        )
        r.prestart.save_ownership(card, 'work', refusal)
        with self.toml.open('a') as out:
            out.write('\n# Configuration installed on disk\n')
        self.assertEqual(r.prestart.reason(card, 'work', reconcile=True), str(refusal))

        self.reload()
        restarted = self.runner(r.mesh)
        self.assertEqual(restarted.prestart.reason(card, 'work', reconcile=True), '')
        self.assertFalse(restarted.store.mark(old.agent, old.task_id, 'prestart:work')[0])

    def test_runner_upgrade_rechecks_cached_legacy_local_handback(self):
        from mesh_runner import prestart_hold
        from mesh_runner.workspace import OwnershipAdmissionRefused, git

        r, card, old, new, head = self.return_legacy_owner('work')
        refusal = OwnershipAdmissionRefused(
            'ownership checkpoint: extra: local canonical handback requires a fresh exact admission',
            required=set(),
        )
        r.prestart.save_ownership(card, 'work', refusal)
        key = 'prestart:work'
        mark = r.store.mark(old.agent, old.task_id, key)[0]
        self.assertEqual(r.prestart.reason(card, 'work', reconcile=True), str(refusal))

        with patch.object(prestart_hold, '__version__', '0.0.0', create=True):
            self.assertEqual(r.prestart.reason(card, 'work', reconcile=False), '')
        self.assertEqual(r.store.mark(old.agent, old.task_id, key)[0], mark)

        legacy = json.loads(mark)
        legacy.pop('runner_release', None)
        r.store.mark(old.agent, old.task_id, key, json.dumps(legacy))
        self.assertEqual(r.prestart.reason(card, 'work', reconcile=True), '')
        self.assertFalse(r.store.mark(old.agent, old.task_id, key)[0])

        row, = r._ownership_checkpoints(new, card)
        self.assertEqual(row['repo'], 'extra')
        self.assertEqual(r.pool._checkpoint_rows(old.id)[0]['phase'], 'transferred')
        paths, _ = r.pool.restore(new.id, expected_repos={'extra'})
        path = Path(paths[0])
        self.assertEqual(git(path, 'rev-parse', 'HEAD'), head)
        self.assertEqual((path / 'README').read_text(), 'legacy local work\n')

    def test_legacy_local_canon_checks_fresh_acl_before_adoption(self):
        from mesh_runner.workspace import InventoryError

        r, card, old, new, _ = self.return_legacy_owner('work')
        me = r.mesh.me()
        r.mesh.me = lambda: {**me, 'repository_access': {'revision': 1, 'repositories': []}}
        with self.assertRaisesRegex(InventoryError, 'admission changed'):
            r._ownership_checkpoints(new, card)
        self.assertEqual(r.pool._checkpoint_rows(old.id)[0]['phase'], 'released')
        self.assertEqual(r.pool._checkpoint_rows(new.id), [])
        self.assertEqual(r.pool.leased_to(new.id), [])

    def test_scoped_local_canon_keeps_exact_handback_with_lane_admission(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import OwnershipAdmissionRefused

        r, card, old, new, _ = self.return_legacy_owner('review')
        row, = r.pool._checkpoint_rows(old.id)
        source = local_canon.configured_source(self.cfg, 'extra')
        r.store.mark(old.agent, old.task_id, local_canon.key(old, 'extra'), json.dumps(dict(
            phase='active', agent=old.agent, task=old.task_id, attempt=old.id, repo='extra',
            binding_id=str(uuid.uuid4()), source=local_canon.fingerprint(source),
            generation='original-generation', path=row['source'])))
        with self.assertRaisesRegex(OwnershipAdmissionRefused, 'requires a fresh exact admission'):
            r._ownership_checkpoints(new, card)
        self.assertEqual(r.pool._checkpoint_rows(old.id)[0]['phase'], 'released')
        self.assertEqual(r.pool._checkpoint_rows(new.id), [])

    def completed_local_owner(self):
        from functools import partial
        from http.server import ThreadingHTTPServer
        from threading import Thread
        from mesh_runner.checkpoint import manifest_digest
        from mesh_runner.workspace import git
        from test_ownership_pool_alias import QuietFiles

        self.forge_host = '127.0.0.1'
        base = self.agent.repos[0].base
        origin = Path(git(base, 'remote', 'get-url', 'origin'))
        web_root = self.root / 'forge'
        (web_root / 'g').mkdir(parents=True)
        (web_root / 'g' / 'app.git').symlink_to(origin, target_is_directory=True)
        git(origin, 'update-server-info')
        server = ThreadingHTTPServer((self.forge_host, 0), partial(QuietFiles, directory=str(web_root)))
        thread = Thread(target=server.serve_forever, daemon=True)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        thread.start()
        git(base, 'remote', 'set-url', 'origin', f'http://{self.forge_host}:{server.server_port}/g/app.git')
        r, (a,) = self.local_parked()
        _, admitted = self.local_request(r, a)
        self.assertEqual(admitted['status'], 'admitted')
        a = r.store.get(a.id)
        r.store.update(a, turns=1)
        path = Path(admitted['path'])
        (path / 'README').write_text('local-only commit\n')
        git(path, 'commit', '-qam', 'local work')
        head = git(path, 'rev-parse', 'HEAD')
        self.assertNotEqual(head, git(path, 'rev-parse', 'origin/main'))
        self.assertEqual(git(path, 'status', '--porcelain'), '')
        r.mesh.tasks[a.task_id]['assignee_id'] = 'agent-lead'
        r.tick()
        a = r.store.get(a.id)
        self.assertEqual(a.state, 'completed')
        row = next(row for row in r.pool._checkpoint_rows(a.id) if row['repo'] == 'extra')
        self.assertEqual(row['phase'], 'released')
        return r, a, head, dict(operation='handback', binding_id=admitted['binding_id'],
                                checkpoint_sha256=manifest_digest(Path(row['checkpoint'])))

    def test_local_canon_handback_restores_exact_head_with_new_scoped_binding(self):
        from mesh_runner import local_canon
        from mesh_runner.checkpoint import manifest_digest
        from mesh_runner.workspace import git
        r, old, head, scope = self.completed_local_owner()
        original = next(row for row in r.pool._checkpoint_rows(old.id) if row['repo'] == 'extra')
        r.mesh.tasks[old.task_id]['assignee_id'] = AGENT_ID
        r.tick()
        self.assertEqual([(a.turns, a.pid) for a in r.store.on_task(old.task_id) if a.state == 'aborted'],
                         [(0, 0)])
        self.assertEqual(r.pool.leased_to(old.id), [])
        write_replies(self.replies, {old.task8: wait_time()})
        request, queued = self.local_request(r, old, **scope)
        self.assertEqual(queued['status'], 'handback_authorized')
        self.settle_all(r)
        active = r.store.open_for_task(old.agent, old.task_id)
        self.assertIsNotNone(active, [(a.state, a.note) for a in r.store.on_task(old.task_id)])
        self.assertNotEqual(active.id, old.id)
        self.assertEqual(active.turns, 1)
        local_canon.validate_paths(r, active)
        binding, = local_canon.bindings(r, active)
        self.assertEqual(binding['binding_id'], request['request_id'])
        path = Path(binding['path'])
        self.assertEqual(git(path, 'rev-parse', 'HEAD'), head)
        self.assertIn(str(path), calls(self.calls)[-1]['prompt'])
        self.assertEqual([repo.name for repo in r.lane_repos], ['app'])
        self.assertEqual(manifest_digest(Path(original['checkpoint'])), scope['checkpoint_sha256'])
        self.assertEqual(self.local_cli(old, request_id=request['request_id'], **scope)[1]['receipt'], queued)
        self.assertEqual(sum(a.turns > 0 for a in r.store.on_task(old.task_id)), 2)

    def test_local_canon_handback_refuses_inexact_or_stale_proof_without_leasing(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git
        r, old, _, scope = self.completed_local_owner()
        baseline = r.pool._checkpoint_rows(old.id), r.pool.rows()
        _, foreign_owner = self.local_request(r, old, **scope)
        self.assertEqual(foreign_owner['status'], 'failed_preserved')
        r.mesh.tasks[old.task_id]['assignee_id'] = AGENT_ID
        for change in ({'task': str(uuid.uuid4())}, {'checkpoint_sha256': '0' * 64},
                       {'binding_id': str(uuid.uuid4())}):
            with self.subTest(change=change):
                _, receipt = self.local_request(r, old, **{**scope, **change})
                self.assertEqual(receipt['status'], 'failed_preserved')
                self.assertNotIn('path', receipt)
        code, submitted, err = self.local_cli(old, **scope)
        self.assertEqual(code, 0, err)
        request = submitted['request']
        foreign_lane = local_canon.handle(r, {**request, 'agent': 'another-lane'})
        self.assertEqual(foreign_lane['status'], 'failed_preserved')
        expired = local_canon.handle(r, {**request, 'created': 1, 'expires': 2})
        self.assertEqual(expired['status'], 'expired')
        binding, = local_canon.bindings(r, old)
        key = local_canon.key(old, binding['repo'])
        r.store.mark(old.agent, old.task_id, key, json.dumps({**binding, 'phase': 'revoked'}))
        self.assertEqual(local_canon.handle(r, request)['status'], 'failed_preserved')
        r.store.mark(old.agent, old.task_id, key, json.dumps(binding))
        git(self.canonical, 'config', 'mesh-runner.localCanonIdentity', str(uuid.uuid4()))
        self.assertEqual(local_canon.handle(r, request)['status'], 'failed_preserved')
        self.assertEqual((r.pool._checkpoint_rows(old.id), r.pool.rows()), baseline)
        self.assertFalse(local_canon.pending_handbacks(r, old.task_id))
        git(self.canonical, 'config', 'mesh-runner.localCanonIdentity', self.local_identity)
        local_canon.consume(r)
        self.assertTrue(local_canon.pending_handbacks(r, old.task_id))
        git(self.canonical, 'config', 'mesh-runner.localCanonIdentity', str(uuid.uuid4()))
        r.tick()
        self.assertEqual((r.pool._checkpoint_rows(old.id), r.pool.rows()), baseline)
        self.assertFalse(any(a.turns or a.pid for a in r.store.on_task(old.task_id) if a.id != old.id))

    def authorize_local_handback(self):
        from mesh_runner import local_canon
        r, old, head, scope = self.completed_local_owner()
        r.mesh.tasks[old.task_id]['assignee_id'] = AGENT_ID
        write_replies(self.replies, {old.task8: wait_time()})
        code, _, err = self.local_cli(old, **scope)
        self.assertEqual(code, 0, err)
        local_canon.consume(r)
        self.assertTrue(local_canon.pending_handbacks(r, old.task_id))
        return r, old, head

    def test_scoped_local_canon_returns_twice_from_separate_review_lane(self):
        from mesh_runner import local_canon
        from mesh_runner.runner import AgentRunner
        from mesh_runner.workspace import git
        from fakes import AgentView

        r, old, _ = self.authorize_local_handback()
        self.settle_all(r)
        owner = r.store.open_for_task(old.agent, old.task_id)
        reviewer_id = 'agent-reviewer'
        profile = self.root / 'review-profile'
        profile.mkdir()
        reviewer_agent = replace(self.agent, name='reviewer', profile_dir=profile)
        reviewer = AgentRunner(self.cfg, reviewer_agent, r.store,
                               mesh=AgentView(r.mesh, reviewer_id, 'reviewer'), adapter=self.adapter)
        self._runners.append(reviewer)
        reviewer.refresh_me()

        used_grant, = local_canon.pending_handbacks(r, old.task_id).values()
        digests = {json.loads(used_grant)['request']['generation']}
        for round_number in (1, 2):
            binding, = local_canon.bindings(r, owner)
            path = Path(binding['path'])
            (path / 'README').write_text(f'author review round {round_number}\n')
            git(path, 'commit', '-qam', f'author revision {round_number}')
            head = git(path, 'rev-parse', 'HEAD')
            card = r.mesh.tasks[owner.task_id]
            r.mesh.set_category(owner.task_id, 'review')
            r.tick()
            self.assertEqual(r.store.get(owner.id).state, 'completed')
            self.assertEqual(r.pool.leased_to(owner.id), [])
            row = next(row for row in r.pool._checkpoint_rows(owner.id) if row['repo'] == 'extra')
            digest = manifest_digest(Path(row['checkpoint']))
            self.assertNotIn(digest, digests)
            digests.add(digest)

            card['assignee_id'] = reviewer_id
            self.assertTrue(reviewer._start_one(dict(card, _mode='review')))
            review = r.store.open_for_task('reviewer', owner.task_id)
            self.assertEqual(review.mode, 'review')
            self.assertEqual(local_canon.bindings(reviewer, review), [])
            self.assertEqual({Path(p).parent.name for p in review.workspaces}, {'app'})
            self.assertTrue(set(review.workspaces).isdisjoint(owner.workspaces))
            self.assertEqual(reviewer.procs[review.id].wait(timeout=10), 0)
            self.assertEqual(review.turns, 1)
            card['assignee_id'] = AGENT_ID
            r.mesh.set_category(owner.task_id, 'in_progress')
            reviewer.tick()
            self.assertEqual(r.store.get(review.id).state, 'completed')

            self.settle_all(r)
            returned = r.store.open_for_task(owner.agent, owner.task_id)
            self.assertIsNotNone(returned, [(a.state, a.note) for a in r.store.on_task(owner.task_id)])
            self.assertEqual((returned.mode, returned.turns), ('work', 1))
            local_canon.validate_paths(r, returned)
            new_binding, = local_canon.bindings(r, returned)
            self.assertNotEqual(new_binding['binding_id'], binding['binding_id'])
            self.assertEqual(new_binding['handback_from'], binding['binding_id'])
            self.assertEqual(git(Path(new_binding['path']), 'rev-parse', 'HEAD'), head)
            self.assertEqual([repo.name for repo in r.lane_repos], ['app'])
            receipt_key = f'{local_canon.REVIEW_HANDBACK}{owner.id}:extra'
            receipt = json.loads(r.store.mark(owner.agent, owner.task_id, receipt_key)[0])
            self.assertEqual((receipt['request']['generation'], receipt['target']), (digest, returned.id))
            self.assertEqual(list(local_canon.pending_handbacks(r, old.task_id).values()), [used_grant])
            owner = returned

    def test_scoped_review_handback_requires_the_sealed_source_and_one_destination(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import InventoryError, OwnershipAdmissionRefused

        r, old, _ = self.authorize_local_handback()
        r.tick()
        running = r.store.open_for_task(old.agent, old.task_id)
        app_path, = (Path(path) for path in running.workspaces if Path(path).parent.name == 'app')
        (app_path / 'README').write_text('app work before wait\n')
        self.settle_all(r)
        owner = r.store.open_for_task(old.agent, old.task_id)
        card = r.mesh.tasks[owner.task_id]
        card['assignee_id'] = 'agent-reviewer'
        r.mesh.set_category(owner.task_id, 'review')
        r.tick()
        owner = r.store.get(owner.id)
        self.assertEqual(owner.state, 'completed')
        card['assignee_id'] = AGENT_ID
        r.mesh.set_category(owner.task_id, 'in_progress')
        work = r.store.create(owner.agent, owner.task_id, owner.harness)
        rows = r.pool._checkpoint_rows(owner.id)
        row = next(row for row in rows if row['repo'] == 'extra')
        manifest = Path(row['checkpoint']) / 'manifest.json'
        original = manifest.read_bytes()
        binding_key = local_canon.key(owner, 'extra')
        binding = r.store.mark(owner.agent, owner.task_id, binding_key)[0]
        receipt_key = f'{local_canon.REVIEW_HANDBACK}{owner.id}:extra'
        slots = r.pool.rows()

        def assert_preserved():
            self.assertEqual(r.pool._checkpoint_rows(owner.id), rows)
            self.assertEqual(r.pool._checkpoint_rows(work.id), [])
            self.assertEqual(r.pool.rows(), slots)
            self.assertEqual(local_canon.bindings(r, work), [])
            self.assertIsNone(r.store.mark(owner.agent, owner.task_id, receipt_key))

        for change in ({'agent': 'foreign-lane'}, {'task_id': str(uuid.uuid4())}, {'mode': 'review'}):
            with self.subTest(change=change), self.assertRaises(OwnershipAdmissionRefused):
                local_canon.prepare_handback(r, replace(work, **change), card, owner, rows)
            assert_preserved()

        # A fresh Mesh read inside adoption must still report a work return to this author.
        with patch.object(r, '_task', return_value={**card, 'assignee_id': 'foreign-owner'}):
            with self.assertRaisesRegex(InventoryError, 'task owner/status changed'):
                r._ownership_checkpoints(work, card)
        assert_preserved()

        manifest.write_bytes(original + b'\n')
        with self.assertRaises(OwnershipAdmissionRefused):
            r._ownership_checkpoints(work, card)
        assert_preserved()
        manifest.write_bytes(original)

        r.store.mark(owner.agent, owner.task_id, binding_key, json.dumps({**json.loads(binding), 'phase': 'revoked'}))
        with self.assertRaises(OwnershipAdmissionRefused):
            r._ownership_checkpoints(work, card)
        assert_preserved()
        r.store.mark(owner.agent, owner.task_id, binding_key, binding)

        r.store.update(owner, pid=12345, stamp='writer')
        with patch('mesh_runner.local_canon.group_alive', return_value=True) as alive:
            with self.assertRaises(OwnershipAdmissionRefused):
                r._ownership_checkpoints(work, card)
            alive.assert_called_once_with(12345, 'writer')
        assert_preserved()
        r.store.update(owner, pid=0, stamp='')

        journal = r._ownership_checkpoints(work, card)
        self.assertEqual({row['repo'] for row in journal}, {'app', 'extra'})
        consumed = r.store.mark(owner.agent, owner.task_id, receipt_key)
        pins = local_canon.handback_pins(r, work)
        self.assertEqual(pins, {'extra': (row['checkpoint'], manifest_digest(manifest.parent))})
        manifest.write_bytes(original + b'\n')
        with self.assertRaisesRegex(WorkspaceError, 'manifest digest differs'):
            r.pool.restore(work.id, pins=pins)
        self.assertEqual(r.pool.rows(), slots)
        manifest.write_bytes(original)
        self.assertEqual(r._ownership_checkpoints(work, card), journal)
        self.assertEqual(r.store.mark(owner.agent, owner.task_id, receipt_key), consumed)
        r.store.update(r.store.get(work.id), state='aborted')
        duplicate = r.store.create(owner.agent, owner.task_id, owner.harness)
        with self.assertRaises(OwnershipAdmissionRefused):
            r._ownership_checkpoints(duplicate, card)
        self.assertEqual(r.pool._checkpoint_rows(duplicate.id), [])
        self.assertEqual(r.pool.rows(), slots)
        self.assertEqual(r.store.mark(owner.agent, owner.task_id, receipt_key), consumed)

    def park_local_handback(self):
        from mesh_runner import local_canon
        r, old, head = self.authorize_local_handback()

        def pressure_after_adoption():
            attempt = r.store.open_for_task(old.agent, old.task_id)
            return bool(attempt and r.pool._checkpoint_rows(attempt.id))

        with patch.object(r.pool, 'disk_hold', side_effect=pressure_after_adoption):
            r.start_new(1)
        parked = r.store.open_for_task(old.agent, old.task_id)
        self.assertIsNotNone(parked)
        self.assertEqual((parked.state, parked.turns, parked.pid), ('ready', 0, 0))
        self.assertEqual(r.pool.leased_to(parked.id), [])
        row = next(row for row in r.pool._checkpoint_rows(parked.id) if row['repo'] == 'extra')
        self.assertEqual(row['phase'], 'released')
        self.assertEqual(local_canon.handback_pins(r, parked)['extra'][0], row['checkpoint'])
        r._resume_hold.clear()
        return r, parked, head, Path(row['checkpoint']) / 'manifest.json'

    def test_local_canon_handback_ready_verifies_the_original_checkpoint(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git
        r, parked, head, _ = self.park_local_handback()
        r.resume_ready(1)
        active = r.store.get(parked.id)
        self.assertEqual(active.turns, 1)
        local_canon.validate_paths(r, active)
        self.assertEqual(local_canon.handback_pins(r, active), {})
        binding, = local_canon.bindings(r, active)
        self.assertEqual(git(Path(binding['path']), 'rev-parse', 'HEAD'), head)

    def test_local_canon_handback_ready_refuses_changed_manifest_before_leasing(self):
        r, parked, _, manifest = self.park_local_handback()
        before = list(calls(self.calls))
        manifest.write_bytes(manifest.read_bytes() + b'\n')
        r.resume_ready(1)
        resumed = r.store.get(parked.id)
        self.assertEqual((resumed.turns, resumed.pid), (0, 0))
        self.assertEqual(r.pool.leased_to(parked.id), [])
        self.assertEqual(list(calls(self.calls)), before)

    def test_local_canon_handback_start_refuses_changed_manifest_before_leasing(self):
        r, old, _ = self.authorize_local_handback()
        before = list(calls(self.calls))
        changed = []

        def inspect_after_adoption():
            attempt = r.store.open_for_task(old.agent, old.task_id)
            if attempt and not changed:
                for row in r.pool._checkpoint_rows(attempt.id):
                    if row['repo'] == 'extra':
                        manifest = Path(row['checkpoint']) / 'manifest.json'
                        manifest.write_bytes(manifest.read_bytes() + b'\n')
                        changed.append(attempt.id)
            return False

        with patch.object(r.pool, 'disk_hold', side_effect=inspect_after_adoption):
            r.start_new(1)
        attempt_id, = changed
        attempt = r.store.get(attempt_id)
        self.assertEqual((attempt.state, attempt.turns, attempt.pid), ('aborted', 0, 0))
        self.assertEqual(r.pool.leased_to(attempt_id), [])
        self.assertEqual(list(calls(self.calls)), before)

    def test_scoped_mesh_admission_receipt_and_ordinary_resume(self):
        r, (a, foreign) = self.local_parked(2)
        before = list(a.workspaces)
        request, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        self.assertEqual(receipt['binding_id'], request['request_id'])
        for key in ('agent', 'task', 'attempt', 'generation', 'repo', 'source'):
            self.assertEqual(receipt[key], request[key])
        got = r.store.get(a.id)
        self.assertEqual(got.workspaces[:-1], before)
        self.assertEqual(r.pool.issue(a.id, got.workspaces[-1]), got.workspaces[-1])
        self.assertEqual(r.access.current.revision, 2)
        self.assertEqual([s.name for s in r.lane_repos], ['app'])
        self.assertEqual([s.name for s in r._attempt_repos(foreign)], ['app'])
        self.assertEqual(r.store.get(foreign.id).workspaces, foreign.workspaces)
        # The real resumed child gets the additional path through the ordinary prompt.
        write_replies(self.replies, {got.task8: wait_time()})
        r.store.update(got, state='ready', wake_text=f'task #{got.task8}: scoped source installed')
        self.settle_all(r)
        self.assertIn(got.workspaces[-1], calls(self.calls)[-1]['prompt'])
        self.assertEqual(r.store.get(a.id).state, 'waiting')

    def test_ordinary_gitlab_control_is_still_admitted(self):
        r, (a,) = self.local_parked()
        inventory = config_mod.load(self.toml).host_repositories[0]
        from mesh_runner.repo_access import AccessKeeper
        from mesh_runner.store import Store
        cache = Store(self.cfg.state_dir / 'runner.sqlite')
        self.addCleanup(cache.close)
        AccessKeeper(cache, a.agent).observe({'repository_access': {
            'revision': 2, 'repositories': [inventory.project._asdict()]}})
        self.assertEqual(admission.configured_spec(config_mod.load(self.toml), self.agent, 'app'),
                         inventory)
        sub = admission.submit(self.cfg.state_dir, a.agent, a.task_id, a.id,
                               requests.generation(a), str(uuid.uuid4()), inventory, 300)
        r.tick()
        path = requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL) / (
            sub['request']['request_id'] + '.receipt.json')
        self.assertEqual(requests._read(path)['status'], 'already_admitted')

    def test_released_wait_admits_and_revokes_without_losing_wip_or_foreign_lease(self):
        from mesh_runner.workspace import git
        r, (a, foreign) = self.local_parked(2)
        original = Path(a.workspaces[0])
        (original / 'README').write_text('staged before WAIT\n')
        git(original, 'add', 'README')
        (original / 'README').write_text('unstaged before WAIT\n')
        (original / 'untracked').write_text('untracked before WAIT\n')
        index = git(original, 'diff', '--cached')
        r._suspend_waiting(r.store.get(a.id), requested=True)
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.assertEqual([x['phase'] for x in r.pool._checkpoint_rows(a.id)], ['released'])
        foreign_rows = [x for x in r.pool.rows() if x['attempt'] == foreign.id]
        request, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        got = r.store.get(a.id)
        self.assertEqual(got.session_id, a.session_id)
        self.assertEqual(got.workspaces[:-1], a.workspaces)
        self.assertEqual((original / 'README').read_text(), 'unstaged before WAIT\n')
        self.assertEqual((original / 'untracked').read_text(), 'untracked before WAIT\n')
        self.assertEqual(git(original, 'diff', '--cached'), index)
        extra = Path(receipt['path'])
        (extra / 'local-wip').write_text('keep on revoke\n')
        # Revocation must also work after the ordinary WAIT returns every lease.
        r._suspend_waiting(got, requested=True)
        self.assertEqual(r.pool.leased_to(a.id), [])
        _, revoked = self.local_request(r, got, operation='revoke', binding_id=request['binding_id'])
        self.assertEqual(revoked['status'], 'revoked')
        self.assertEqual((extra / 'local-wip').read_text(), 'keep on revoke\n')
        got = r.store.get(a.id)
        self.assertNotIn(str(extra), got.workspaces)
        self.assertEqual([x for x in r.pool.rows() if x['attempt'] == foreign.id], foreign_rows)
        self.assertEqual(r.access.current.revision, 2)
        self.assertEqual([s.name for s in r._attempt_repos(got)], ['app'])
        write_replies(self.replies, {got.task8: wait_time()})
        r.store.update(got, state='ready', wake_text=f'task #{got.task8}: resume released WAIT')
        self.settle_all(r)
        self.assertTrue(calls(self.calls)[-1]['resume'])
        self.assertEqual(r.store.get(a.id).state, 'waiting')

    def test_released_wait_admission_reaches_the_ordinary_resumed_child(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)
        request, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        got = r.store.get(a.id)
        r._suspend_waiting(got, requested=True)
        # An immutable successful receipt is idempotent even after leases were returned again.
        before = r.pool.rows()
        self.assertEqual(self.local_cli(got, request_id=request['request_id'])[1]['receipt'], receipt)
        self.assertEqual(r.pool.rows(), before)
        write_replies(self.replies, {got.task8: wait_time()})
        r.store.update(got, state='ready', wake_text=f'task #{got.task8}: resume scoped checkout')
        self.settle_all(r)
        got = r.store.get(a.id)
        local_canon.validate_paths(r, got)
        self.assertTrue(calls(self.calls)[-1]['resume'])
        self.assertIn(got.workspaces[-1], calls(self.calls)[-1]['prompt'])
        self.assertEqual([s.name for s in r.lane_repos], ['app'])

    def test_clean_card_wait_admits_and_resumes_with_the_scoped_checkout(self):
        from mesh_runner import local_canon, waiting_worktrees
        from mesh_runner.workspace import git

        card, blocker = task(1), task(2, cat='in_progress', assignee_id='someone-else')
        mesh = FakeMesh([card, blocker], max_concurrent=1)
        short = card['id'][:8]
        write_replies(self.replies, {short: wait_card(blocker['id']), short + ':resume': wait_time()})
        r = self.runner(mesh)
        r.access.observe({'repository_access': {'revision': 2, 'repositories': [
            {'provider': 'gitlab', 'host': 'git.example', 'project_path': 'g/app'}]}})
        r._apply_access()
        self.settle_all(r)
        a, = r.store.by_state(self.agent.name, ('waiting',))
        self.assertEqual(a.wait['kind'], 'card')
        self.assertEqual(a.workspaces, [])
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.assertEqual(r.pool._checkpoint_rows(a.id), [])
        original = waiting_worktrees.released(r, a)
        self.assertEqual(set(original), {'app'})
        self.assertEqual([row['state'] for row in r.pool.rows()], ['free'])

        r.pool.repos['extra'] = self.cfg.local_canon_repositories[0].spec
        foreign = str(r.pool.lease('other-attempt', 'extra'))
        foreign_rows = [row for row in r.pool.rows() if row['attempt'] == 'other-attempt']
        request, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        for field in ('agent', 'task', 'attempt', 'generation', 'repo', 'source', 'binding_id'):
            self.assertEqual(receipt[field], request[field])
        path = receipt['path']
        self.assertNotEqual(path, foreign)
        self.assertEqual(git(Path(path), 'remote', 'get-url', 'origin'), str(self.canonical))
        waiting = r.store.get(a.id)
        self.assertEqual((waiting.state, waiting.workspaces), ('waiting', [path]))
        self.assertEqual(requests.generation(waiting), request['generation'])
        self.assertEqual(waiting_worktrees.released(r, waiting), original)
        local_canon.validate_paths(r, waiting)

        mesh.set_category(blocker['id'], 'done')
        r.tick()
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.session_id), ('running', a.session_id))
        self.assertCountEqual(resumed.workspaces, [original['app'], path])
        self.assertCountEqual(r.pool.leased_paths(a.id), resumed.workspaces)
        local_canon.validate_paths(r, resumed)
        self.settle_all(r)
        continued = calls(self.calls)[-1]
        self.assertTrue(continued['resume'])
        self.assertIn(path, continued['prompt'])
        self.assertEqual([row for row in r.pool.rows() if row['attempt'] == 'other-attempt'], foreign_rows)
        self.assertEqual([s.name for s in r.lane_repos], ['app'])

    def test_empty_wait_requires_a_release_record_and_no_unlisted_lease(self):
        from mesh_runner import local_canon, waiting_worktrees

        r, (a,) = self.local_parked()
        waiting_worktrees.release(r, a)
        a = r.store.get(a.id)
        self.assertEqual(a.workspaces, [])
        key = waiting_worktrees.key(a)
        saved = r.store.mark(a.agent, a.task_id, key)[0]
        rows = r.pool.rows()
        for release in ('', json.dumps({'app': '/wrong/pool/slot-1'})):
            with self.subTest(release=release):
                r.store.mark(a.agent, a.task_id, key, release)
                _, receipt = self.local_request(r, a)
                self.assertEqual(receipt['status'], 'rejected_inventory')
                self.assertEqual(r.pool.rows(), rows)

        r.store.mark(a.agent, a.task_id, key, saved)
        r.pool.lease(a.id, 'app')
        rows = r.pool.rows()
        _, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'rejected_inventory')
        self.assertEqual(r.pool.rows(), rows)
        self.assertFalse(local_canon.bindings(r, a))

    def test_released_wait_denials_do_not_restore_or_lease(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)
        rows, journal = r.pool.rows(), r.pool._checkpoint_rows(a.id)
        for changes, expected in (({'wait_generation': '0' * 64}, 'rejected_wait_generation'),
                                  ({'task': str(uuid.uuid4())}, 'rejected_identity_or_state'),
                                  ({'binding_id': str(uuid.uuid4())}, 'rejected_binding')):
            _, denied = self.local_request(r, a, **changes)
            self.assertEqual(denied['status'], expected)
            self.assertEqual(r.pool.rows(), rows)
            self.assertEqual(r.pool._checkpoint_rows(a.id), journal)
        code, submitted, err = self.local_cli(a)
        self.assertEqual(code, 0, err)
        git(self.canonical, 'config', 'mesh-runner.localCanonIdentity', str(uuid.uuid4()))
        r.tick()
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL)
                                 / (submitted['request']['request_id'] + '.receipt.json'))
        self.assertEqual(receipt['status'], 'rejected_source')
        self.assertEqual(r.pool.rows(), rows)
        self.assertEqual(r.pool._checkpoint_rows(a.id), journal)

    def test_released_restore_crash_restarts_without_replaying_completed_wip(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)
        code, submitted, err = self.local_cli(a)
        self.assertEqual(code, 0, err)

        class Crash(BaseException):
            pass

        def crash():
            raise Crash()

        r.pool.between = crash
        with self.assertRaises(Crash):
            local_canon.handle(r, submitted['request'])
        target = Path(r.pool._checkpoint_rows(a.id)[0]['target'])
        (target / 'after-restore').write_text('must not replay\n')
        r.store.close()
        self.reload()
        restarted = self.runner(r.mesh)
        restarted.tick()          # the same durable spool request, no receipt before the crash
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL)
                                 / (submitted['request']['request_id'] + '.receipt.json'))
        self.assertEqual(receipt['status'], 'admitted')
        self.assertEqual((target / 'after-restore').read_text(), 'must not replay\n')
        self.assertEqual(restarted.store.get(a.id).workspaces.count(str(target)), 1)

    def test_released_restore_generation_race_cannot_publish_paths_or_binding(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)

        def change_wait():
            r.store.update(r.store.get(a.id), wait={**a.wait, 'why': 'new generation'})

        r.pool.between = change_wait
        _, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'failed_preserved')
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)
        self.assertEqual(local_canon.bindings(r, r.store.get(a.id)), [])
        self.assertEqual([x['phase'] for x in r.pool._checkpoint_rows(a.id)], ['restored'])
        self.assertFalse(any(x['pool'].endswith('/extra') for x in r.pool.rows()))

    def test_partial_restore_without_scoped_intent_stays_refused(self):
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)
        for phase in ('restoring', 'restored'):
            r.store.db.execute('UPDATE workspace_checkpoints SET phase=?, target=source WHERE attempt=?',
                               (phase, a.id))
            before = r.pool.rows()
            _, denied = self.local_request(r, a)
            self.assertEqual(denied['status'], 'rejected_inventory')
            self.assertEqual(r.pool.rows(), before)

    def test_failed_restore_receipt_recovers_only_the_original_binding_scope(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        r._suspend_waiting(a, requested=True)
        code, submitted, err = self.local_cli(a)
        self.assertEqual(code, 0, err)

        class Crash(BaseException):
            pass

        def crash():
            raise Crash()

        r.pool.between = crash
        with self.assertRaises(Crash):
            local_canon.handle(r, submitted['request'])
        r.pool.between = None
        root = requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL)
        failed = root / (submitted['request']['request_id'] + '.receipt.json')
        requests._publish(failed, {'status': 'failed_preserved'})
        rows = r.pool.rows()
        _, foreign = self.local_request(r, a)
        self.assertEqual(foreign['status'], 'rejected_inventory')
        self.assertEqual(r.pool.rows(), rows)
        _, recovered = self.local_request(r, a, binding_id=submitted['request']['binding_id'])
        self.assertEqual(recovered['status'], 'admitted')
        self.assertEqual(requests._read(failed)['status'], 'failed_preserved')

    def test_idempotent_retry_does_not_duplicate_binding(self):
        r, (a,) = self.local_parked()
        req, receipt = self.local_request(r, a)
        rows = r.pool.rows()
        code, result, err = self.local_cli(a, request_id=req['request_id'])
        self.assertEqual(code, 0, err)
        self.assertEqual(result['receipt'], receipt)
        r.tick()
        self.assertEqual(r.pool.rows(), rows)

    def test_request_id_cannot_be_reused_for_another_scope(self):
        r, (a, other) = self.local_parked(2)
        req, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        self.assertEqual(self.local_cli(other, request_id=req['request_id'])[0], 2)

    def test_stale_generation_foreign_task_and_lane_refuse_before_lease(self):
        r, (a,) = self.local_parked()
        rows = r.pool.rows()
        for changed, expected in (({'wait_generation': '0' * 64}, 'rejected_wait_generation'),
                                  ({'task': str(uuid.uuid4())}, 'rejected_identity_or_state')):
            req, receipt = self.local_request(r, a, **changed)
            self.assertEqual(receipt['status'], expected)
            self.assertEqual(r.pool.rows(), rows)
        self.assertEqual(self.local_cli(a, agent='another-lane')[0], 2)

    def test_wrong_origin_and_identity_refuse_before_lease(self):
        from mesh_runner.workspace import git
        r, (a,) = self.local_parked()
        rows = r.pool.rows()
        for cwd, args in ((self.extra.base, ('remote', 'set-url', 'origin', str(self.root / 'foreign.git'))),
                          (self.canonical, ('config', 'mesh-runner.localCanonIdentity', str(uuid.uuid4())))):
            git(cwd, *args)
            self.assertEqual(self.local_cli(a)[0], 2)
            self.assertEqual(r.pool.rows(), rows)
            git(self.extra.base, 'remote', 'set-url', 'origin', str(self.canonical))

    def test_origin_drift_after_submit_refuses_before_lease(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git
        r, (a,) = self.local_parked()
        code, result, err = self.local_cli(a)
        self.assertEqual(code, 0, err)
        rows = r.pool.rows()
        git(self.extra.base, 'remote', 'set-url', 'origin', str(self.root / 'foreign.git'))
        r.tick()
        path = requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL) / (
            result['request']['request_id'] + '.receipt.json')
        self.assertEqual(requests._read(path)['status'], 'rejected_source')
        self.assertEqual(r.pool.rows(), rows)

    def test_unregistered_source_and_unreviewed_config_refused(self):
        r, (a,) = self.local_parked()
        self.assertEqual(self.local_cli(a, repo=str(self.canonical))[0], 2)
        code, result, err = self.local_cli(a)
        self.assertEqual(code, 0, err)
        self.write_local_config(max_slots=8)
        r.tick()
        from mesh_runner import local_canon
        path = requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL) / (
            result['request']['request_id'] + '.receipt.json')
        self.assertEqual(requests._read(path)['status'], 'rejected_config')
        self.assertEqual(len(r.store.get(a.id).workspaces), 1)

    def test_actual_pool_spec_drift_refused(self):
        r, (a,) = self.local_parked()
        r.pool.repos['extra'] = replace(self.extra, base=self.root / 'foreign')
        _, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'rejected_pool')
        self.assertEqual(len(r.store.get(a.id).workspaces), 1)

    def test_revoke_preserves_wip_and_foreign_lease(self):
        r, (a, other) = self.local_parked(2)
        req, receipt = self.local_request(r, a)
        self.assertEqual(receipt['status'], 'admitted')
        got = r.store.get(a.id)
        path = Path(got.workspaces[-1])
        (path / 'README').write_text('staged local work\n')
        from mesh_runner.workspace import git
        git(path, 'add', 'README')
        (path / 'untracked').write_text('keep me\n')
        _, foreign = self.local_request(r, other)
        self.assertEqual(foreign['status'], 'admitted')
        other_rows = [row for row in r.pool.rows() if row['attempt'] == other.id]
        _, revoked = self.local_request(r, got, operation='revoke', binding_id=req['request_id'])
        self.assertEqual(revoked['status'], 'revoked')
        self.assertEqual(r.store.get(got.id).workspaces, a.workspaces)
        self.assertEqual([row for row in r.pool.rows() if row['attempt'] == other.id], other_rows)
        self.assertEqual((path / 'untracked').read_text(), 'keep me\n')
        self.assertEqual(git(path, 'diff', '--cached', '--name-only'), 'README')
        self.assertEqual(next(row for row in r.pool.rows() if row['path'] == str(path))['state'], 'held')
        self.assertEqual([s.name for s in r._attempt_repos(r.store.get(got.id))], ['app'])
        self.assertEqual(r.access.current.revision, 2)

    def test_foreign_revoke_cannot_detach_another_binding(self):
        r, (a, other) = self.local_parked(2)
        req, receipt = self.local_request(r, a)
        before = r.pool.rows()
        _, denied = self.local_request(r, other, operation='revoke', binding_id=req['request_id'])
        self.assertEqual(denied['status'], 'rejected_binding')
        self.assertEqual(r.pool.rows(), before)

    def test_foreign_lane_is_rejected_by_consumer(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        _, result, _ = self.local_cli(a)
        rows = r.pool.rows()
        request = {**result['request'], 'agent': 'foreign-lane'}
        self.assertEqual(local_canon.handle(r, request)['status'], 'rejected_identity_or_state')
        self.assertEqual(r.pool.rows(), rows)

    def test_source_cannot_alias_forge_inventory_clone(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        cfg = config_mod.load(self.toml)
        cfg.host_repositories[0] = replace(cfg.host_repositories[0], base=self.extra.base)
        with self.assertRaises(ValueError):
            local_canon.configured_source(cfg, 'extra')

    def test_invalid_registry_and_damaged_binding_fail_closed(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import WorkspaceError
        r, (a,) = self.local_parked()
        values = dict(name='extra', base=str(self.extra.base), canonical=str(self.canonical),
                      identity=self.local_identity)
        for change in ({'identity': 'unregistered'}, {'canonical': 'relative'},
                       {'provider': 'gitlab'}, {'max_slots': 0}):
            with self.assertRaises(ValueError):
                local_canon.registry([{**values, **change}])
        with self.assertRaises(ValueError):
            local_canon.registry([values, values])
        r.store.mark(a.agent, a.task_id, local_canon.key(a, 'extra'), '{}')
        with self.assertRaises(WorkspaceError):
            r._attempt_repos(a)

    def test_push_origin_drift_refused_and_launch_revalidates_source(self):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git, WorkspaceError
        r, (a,) = self.local_parked()
        self.local_request(r, a)
        got = r.store.get(a.id)
        git(self.extra.base, 'remote', 'set-url', '--push', 'origin', str(self.root / 'foreign.git'))
        with self.assertRaises(WorkspaceError):
            local_canon.validate_paths(r, got)
        self.assertEqual(self.local_cli(got)[0], 2)

    def test_final_generation_cas_never_publishes_to_changed_wait(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        _, result, _ = self.local_cli(a)
        # A concurrent durable session change leaves the same wait object but changes generation.
        current = r.store.get(a.id)
        r.store.update(current, session_id=str(uuid.uuid4()))
        self.assertFalse(local_canon._commit(r, a, result['request'], {'proof': 'bad'}, ['bad']))
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)
        self.assertIsNone(r.store.mark(a.agent, a.task_id, 'proof'))

    def test_final_transaction_rolls_back_binding_and_lease_on_error(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        _, result, _ = self.local_cli(a)
        rows = r.pool.rows()

        def interrupted():
            r.store.db.execute("UPDATE slots SET state='held' WHERE attempt=?", (a.id,))
            raise RuntimeError('interrupted final publication')

        with self.assertRaises(RuntimeError):
            local_canon._commit(r, a, result['request'], {'proof': 'bad'}, ['bad'], interrupted)
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)
        self.assertEqual(r.pool.rows(), rows)
        self.assertIsNone(r.store.mark(a.agent, a.task_id, 'proof'))

    def test_crashed_intent_recovery_adopts_only_its_original_binding(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        _, result, _ = self.local_cli(a)
        request = result['request']
        # Durable crash boundary: intent and lease exist, but no attempt publication or receipt.
        binding = {**request, 'phase': 'intent'}
        r.store.mark(a.agent, a.task_id, local_canon.key(a, 'extra'), json.dumps(binding))
        r.pool.repos['extra'] = self.cfg.local_canon_repositories[0].spec
        path = str(r.pool.lease(a.id, 'extra'))
        root = requests.directory(self.cfg.state_dir, a.agent, local_canon.SPOOL)
        requests._publish(root / (request['request_id'] + '.receipt.json'),
                          {'status': 'failed_preserved'})
        _, denied = self.local_request(r, a)
        self.assertEqual(denied['status'], 'rejected_binding')
        _, recovered = self.local_request(r, a, binding_id=request['binding_id'])
        self.assertEqual(recovered['status'], 'admitted')
        self.assertEqual(r.store.get(a.id).workspaces.count(path), 1)

    def test_restart_rehydrates_binding_without_widening_lane_permissions(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        request, receipt = self.local_request(r, a)
        rows = r.pool.rows()
        r.store.close()
        self.reload()
        restarted = self.runner(r.mesh)
        self.assertEqual([s.name for s in restarted.lane_repos], ['app'])
        local_canon.validate_paths(restarted, restarted.store.get(a.id))
        self.assertEqual(restarted.pool.rows(), rows)
        code, result, err = self.local_cli(a, request_id=request['request_id'])
        self.assertEqual(code, 0, err)
        self.assertEqual(result['receipt'], receipt)

    def test_checkpoint_restore_then_revoke_preserves_restored_wip(self):
        from mesh_runner import local_canon
        r, (a,) = self.local_parked()
        request, _ = self.local_request(r, a)
        got = r.store.get(a.id)
        old = Path(got.workspaces[-1])
        (old / 'untracked').write_text('checkpoint work\n')
        r._suspend_workspaces(got, 'test')
        write_replies(self.replies, {got.task8: wait_time()})
        r.store.update(got, state='ready', wake_text=f'task #{got.task8}: resume checkpoint')
        self.settle_all(r)
        got = r.store.get(a.id)
        local_canon.validate_paths(r, got)
        binding = local_canon.bindings(r, got)[0]
        path = Path(binding['path'])
        self.assertEqual((path / 'untracked').read_text(), 'checkpoint work\n')
        _, receipt = self.local_request(r, got, operation='revoke', binding_id=request['binding_id'])
        self.assertEqual(receipt['status'], 'revoked')
        self.assertTrue(path.exists())
        self.assertNotIn(str(path), r.store.get(a.id).workspaces)


class AdmissionCLI(RealConfigFixture):
    def test_cli_pins_inventory_spec_and_tick_admits_it(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import logging
        from mesh_runner import cli, repo_access
        from mesh_runner.store import Store
        root_log = logging.getLogger()
        self.addCleanup(root_log.setLevel, root_log.level)
        self.addCleanup(setattr, root_log, 'handlers', root_log.handlers[:])
        self.write_toml(extra=True)
        inventory_text = (f'\n[[repositories]]\nname = "extra"\nbase = "{self.extra.base}"\n'
                          'max_slots = 18\nprovider = "gitlab"\nhost = "git.example"\n'
                          'project_path = "group/extra"\n')
        with self.toml.open('a') as out:
            out.write(inventory_text)
        self.reload()
        r, (a,) = self.parked()
        # parked() adjusts the first repo's capacity; keep the canonical TOML in sync.
        self.write_toml(extra=True)
        with self.toml.open('a') as out:
            out.write(inventory_text)
        spec = self.cfg.host_repositories[0]
        grant = {'repository_access': {'revision': 3, 'repositories': [spec.project._asdict()]}}
        r.access.observe(grant)
        r._apply_access()
        store = Store(self.cfg.state_dir / 'runner.sqlite')
        try:
            repo_access.AccessKeeper(store, a.agent).observe(grant)
        finally:
            store.close()
        output = StringIO()
        with redirect_stdout(output):
            result = cli.main(['admit-workspace-repo', '--config', str(self.toml), '--agent', a.agent,
                               '--task', a.task_id, '--attempt', a.id,
                               '--wait-generation', requests.generation(a),
                               '--request-id', str(uuid.uuid4()), '--repo', 'extra'])
        self.assertEqual(result, 0)
        submitted = json.loads(output.getvalue())
        self.assertEqual(submitted['request']['spec'], admission.spec_digest(spec))
        r.tick()
        receipt = requests._read(requests.directory(self.cfg.state_dir, a.agent, admission.SPOOL)
                                 / (submitted['request']['request_id'] + '.receipt.json'))
        self.assertEqual(receipt['status'], 'admitted')
        self.assertEqual(len(r.store.get(a.id).workspaces), 2)
        self.assertEqual(r.store.get(a.id).session_id, a.session_id)


class ActiveJournalAdmission(RealConfigFixture):
    """Waiting attempt after a real suspend -> restore -> resume: the journal rows stay `active`."""

    def restored(self):
        r, (a,) = self.parked()
        (Path(r.store.get(a.id).workspaces[0]) / 'README').write_text('edit')
        meta = {'session_id': 's', 'harness': 'claude', 'cwd': '', 'workspaces': [], 'wait': {}}
        r.pool.suspend(a.id, meta, writer_stopped=True)
        paths, _ = r.pool.restore(a.id, expected_repos={'app'})
        r.store.update(r.store.get(a.id), workspaces=paths)
        r.store.db.execute("UPDATE workspace_checkpoints SET phase='active' WHERE owner=? AND attempt=?",
                           (r.pool.owner, a.id))
        return r, a, meta

    def rows(self, r, a):
        return {x['repo']: (x['phase'], x['target']) for x in r.pool._checkpoint_rows(a.id)}

    def test_active_journal_admits_and_preserves_journal_edits_and_session(self):
        r, a, meta = self.restored()
        before = self.rows(r, a)
        got = r.store.get(a.id)
        sid, old = got.session_id, list(got.workspaces)
        self.assertEqual(self.ask(r, a)[1], 'admitted')
        got = r.store.get(a.id)
        self.assertEqual((got.session_id, got.workspaces[:1], len(got.workspaces)), (sid, old, 2))
        self.assertEqual(self.rows(r, a), before)                       # journal untouched
        self.assertEqual((Path(old[0]) / 'README').read_text(), 'edit')
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)
        # idempotent: a new request adds no lease and no row
        self.assertEqual(self.ask(r, a)[1], 'admitted')
        self.assertEqual((len(r.pool.leased_to(a.id)), self.rows(r, a)), (2, before))
        # expanded inventory survives resuspend/restore
        r.pool.suspend(a.id, meta, writer_stopped=True)
        self.assertEqual(sorted(self.rows(r, a)), ['app', 'extra'])
        self.assertEqual(r.pool.leased_to(a.id), [])
        paths, _ = r.pool.restore(a.id, expected_repos={'app', 'extra'})
        self.assertEqual(len(paths), 2)
        self.assertEqual(Path(paths[0] if 'extra' not in paths[0] else paths[1]).joinpath('README').read_text(), 'edit')

    def test_crash_after_lease_is_adopted_with_active_journal(self):
        r, a, _ = self.restored()
        before = self.rows(r, a)
        with patch.object(r.store, 'update_with_marks', side_effect=RuntimeError('crash')):
            self.assertEqual(self.ask(r, a)[1], 'failed_preserved')
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)
        self.assertEqual(self.ask(r, a)[1], 'admitted')
        self.assertEqual((len(r.pool.leased_to(a.id)), self.rows(r, a)), (2, before))

    def test_runner_restart_after_crash_adopts_lease_and_keeps_journal(self):
        # The crash is injected at the commit point (the only seam between lease and inventory
        # update); the recovery path is a real new runner over the same sqlite state.
        r, a, meta = self.restored()
        before = self.rows(r, a)
        old = list(r.store.get(a.id).workspaces)
        with patch.object(r.store, 'update_with_marks', side_effect=RuntimeError('crash')):
            self.assertEqual(self.ask(r, a)[1], 'failed_preserved')
        self.reload()                                   # process restart: the loader reads the file again
        restarted = self.runner(r.mesh)
        restarted.refresh_me()
        self.assertEqual(self.ask(restarted, a)[1], 'admitted')
        got = restarted.store.get(a.id)
        self.assertEqual((got.workspaces[:1], len(got.workspaces)), (old, 2))
        self.assertEqual((len(restarted.pool.leased_to(a.id)), self.rows(restarted, a)), (2, before))
        self.assertEqual((Path(old[0]) / 'README').read_text(), 'edit')
        # restart again, then resuspend/restore the expanded inventory
        self.reload()                                   # now the expanded file is the boot config
        again = self.runner(r.mesh)
        again.refresh_me()
        again.pool.suspend(a.id, meta, writer_stopped=True)
        paths, _ = again.pool.restore(a.id, expected_repos={'app', 'extra'})
        self.assertEqual(len(paths), 2)

    def refused_with(self, sql, *args):
        r, a, _ = self.restored()
        r.store.db.execute(sql, (*args, r.pool.owner, a.id))
        self.assertEqual(self.ask(r, a)[1], 'rejected_checkpointed')
        self.assertEqual(len(r.pool.leased_to(a.id)), 1)
        self.assertNotIn('extra', r.pool.repos)

    def test_non_active_phases_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET phase='released' WHERE owner=? AND attempt=?")

    def test_restoring_phase_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET phase='restoring' WHERE owner=? AND attempt=?")

    def test_verified_phase_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET phase='verified' WHERE owner=? AND attempt=?")

    def test_restored_phase_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET phase='restored' WHERE owner=? AND attempt=?")

    def test_journal_target_not_live_lease_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET target='/elsewhere' WHERE owner=? AND attempt=?")

    def test_journal_naming_requested_repo_refused(self):
        self.refused_with("UPDATE workspace_checkpoints SET repo='extra' WHERE owner=? AND attempt=?")

    def test_foreign_lease_with_active_journal_refused(self):
        r, a, _ = self.restored()
        r.pool._set(Path(self.root / 'stray'), 'app', 'leased', a.id)
        self.assertEqual(self.ask(r, a)[1], 'rejected_foreign_lease')    # fail closed by the lease check

    def test_active_writer_with_active_journal_refused(self):
        r, a, _ = self.restored()
        r.store.update(r.store.get(a.id), pid=1)
        try:
            with patch('mesh_runner.adapters.base.group_alive', return_value=True):
                self.assertEqual(self.ask(r, a)[1], 'rejected_active_writer')
        finally:
            # The planted pid is fictitious: teardown's _kill would killpg(1) in CI.
            r.store.update(r.store.get(a.id), pid=0)

    def test_config_drift_and_stale_generation_with_active_journal_refused(self):
        r, a, _ = self.restored()
        self.fresh(profile_dir=Path('/elsewhere'))
        self.assertEqual(self.ask(r, a, fresh=False)[1], 'rejected_config')
        self.assertEqual(self.ask(r, a, token='0' * 64)[1], 'rejected_wait_generation')


class TaskRepositoryScope(AdmissionFixture):
    def setUp(self):
        super().setUp()
        from test_runner import Hardening

        _, self.gate_log = Hardening._gate_scripts(self, {})
        self.app = replace(self.agent.repos[0], max_slots=1,
                           project=repo_access.identity("gitlab", "git.example", "g/app"))
        self.extra = replace(self.extra, max_slots=1,
                             project=repo_access.identity("gitlab", "git.example", "g/extra"))
        self.cfg.host_repositories = [self.app, self.extra]
        self.grants = [self.app, self.extra]
        self.revision = 1

    def link(self, name):
        return {"link_type": "pr", "status": "open", "url": f"https://git.example/g/{name}/-/merge_requests/7"}

    def setup_runner(self, *cards):
        mesh = FakeMesh(list(cards), max_concurrent=2)
        me = mesh.me

        def me_with_access():
            response = me()
            if self.revision is not None:
                response["repository_access"] = {
                    "revision": self.revision, "repositories": [spec.project._asdict() for spec in self.grants]}
            return response

        mesh.me = me_with_access
        mesh.links = {}
        r = self.runner(mesh, FakeGitLab())
        r.refresh_me()
        return r, mesh

    def occupy_app(self, r):
        other = r.store.create(r.agent.name, task(90)["id"], r.agent.harness)
        path = r.pool.lease(other.id, self.app.name)
        (path / "README").write_text("another task's edit\n")
        return other.id, path

    def test_full_app_only_holds_tasks_that_need_app(self):
        app, extra, both, unknown, mixed = [task(i) for i in range(1, 6)]
        r, mesh = self.setup_runner(app, extra, both, unknown, mixed)
        mesh.links = {app["id"]: [self.link("app")], extra["id"]: [self.link("extra")],
                      both["id"]: [self.link("app"), self.link("extra")],
                      mixed["id"]: [self.link("extra"), {**self.link("extra"), "url": "https://git.example/"}]}
        other, app_path = self.occupy_app(r)
        self.assertTrue(r.pool.full("app"))
        self.assertFalse(r.pool.full("extra"))
        write_replies(self.replies, {extra["id"][:8]: "SLEEP:30:done"})

        r.start_new(2)

        for held in (app, both, unknown, mixed):
            self.assertEqual(r.store.on_task(held["id"]), [])
            self.assertNotIn(held["id"], mesh.checkouts)
        attempts = r.store.on_task(extra["id"])
        self.assertEqual(len(attempts), 1, "the B-only card should reach the ordinary start")
        started, = attempts
        self.assertEqual(started.state, "running")
        self.assertEqual([Path(p).parent.name for p in started.workspaces], ["extra"])
        self.assertEqual(r.pool.leased_to(started.id), started.workspaces)
        self.assertEqual((Path(started.workspaces[0]) / "README").read_text(), "x\n")
        self.assertEqual([line.split()[0] for line in self.gate_log.read_text().splitlines()], ["reserve", "admit"])
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def bob_scope_runner(self, *cards):
        from mesh_runner import local_canon
        from mesh_runner.workspace import git

        owner = "00000000-0000-4000-8000-000000000003"
        fake_identity = patch("fakes.AGENT_ID", owner)
        fake_identity.start()
        self.addCleanup(fake_identity.stop)
        for card in cards:
            card["assignee_id"] = owner
        self.extra = replace(self.extra, name="riker-workspace", project=())
        self.agent.repos = [self.app, self.extra]
        self.cfg.host_repositories = [self.app]
        self.grants, self.revision = [self.app], None
        canonical = self.extra.base.parent / "origin.git"
        identity = str(uuid.uuid4())
        git(canonical, "config", "mesh-runner.localCanonIdentity", identity)
        source = local_canon.Source(self.extra, canonical, identity)
        self.cfg.local_canon_repositories = [source]
        self.cfg.bob_checkout_scope = self.root / "checkout-scope.json"
        self.cfg.bob_checkout_scope_pool = "riker-workspace"
        rows = [dict(workspace=card["workspace_id"], project=card["project_id"], task=card["id"],
                     owner=card["assignee_id"], stage="author", repo=self.extra.name,
                     source=local_canon.fingerprint(source), revision=1, active=True) for card in cards]
        protected_read = patch("mesh_runner.bob_checkout_scope._read_policy",
                               side_effect=lambda path: json.dumps({"version": 1, "bindings": rows}).encode())
        protected_read.start()
        self.addCleanup(protected_read.stop)
        r, mesh = self.setup_runner(*cards)
        me = mesh.me
        mesh.me = lambda: {**me(), "workspace_id": cards[0]["workspace_id"]}
        mesh.vcs_links_for_checkout = lambda task_id: (mesh.vcs_links(task_id), True)
        r.refresh_me()
        return r, mesh, rows

    def bob_card(self, index=1, **fields):
        return task(index, **fields, project_id="00000000-0000-4000-8000-000000000001",
                    workspace_id="00000000-0000-4000-8000-000000000002")

    def test_verified_bob_starts_with_a_single_lease_despite_an_unrelated_full_pool(self):
        from mesh_runner import local_canon

        card = self.bob_card()
        r, mesh, _ = self.bob_scope_runner(card)
        self.assertEqual(local_canon.configured_source(r.cfg, "riker-workspace"),
                         r.cfg.local_canon_repositories[0])
        other, app_path = self.occupy_app(r)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.start_new(1)

        self.assertEqual(len(r.store.on_task(card["id"])), 1, "verified Bob card should start")
        attempt, = r.store.on_task(card["id"])
        self.assertEqual(attempt.state, "running")
        self.assertEqual([Path(p).parent.name for p in attempt.workspaces], ["riker-workspace"])
        self.assertEqual(r.pool.leased_to(attempt.id), attempt.workspaces)
        self.assertEqual([line.split()[0] for line in self.gate_log.read_text().splitlines()], ["reserve", "admit"])
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def test_partial_vcs_response_still_routes_visible_mrs_to_preflight(self):
        from mesh_runner.mesh import MeshClient

        card = task(1)
        r, mesh = self.setup_runner(card)
        r.cfg.bob_checkout_scope = self.root / "checkout-scope.json"
        response = dict(items=[self.link("unauthorized")], has_more=True)
        client = MeshClient("https://mesh.example", "k",
                            opener=lambda req, timeout: io.BytesIO(json.dumps(response).encode()))
        mesh.vcs_links_for_checkout = client.vcs_links_for_checkout

        r.start_new(1)

        attempt, = r.store.on_task(card["id"])
        self.assertEqual((attempt.state, attempt.note), ("aborted", "repository preflight: no_membership"))
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertNotIn(card["id"], mesh.checkouts)

    def test_bob_forge_inventory_collision_keeps_the_ordinary_plan(self):
        card = self.bob_card()
        r, mesh, _ = self.bob_scope_runner(card)
        twin = replace(self.extra, project=repo_access.identity("gitlab", "git.example", "g/bob"))
        r.cfg.host_repositories.append(twin)
        self.grants, self.revision = [self.app, twin], 2
        r.refresh_me()
        self.assertIn(twin, r.lane_repos)
        other, app_path = self.occupy_app(r)

        r.start_new(1)

        self.assertEqual(r.store.on_task(card["id"]), [])
        self.assertNotIn(card["id"], mesh.checkouts)
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])

    def test_unconfirmed_closed_and_multirepo_bob_scope_keeps_the_ordinary_plan(self):
        missing, foreign, inactive, closed, multi, unreadable, incomplete = [self.bob_card(i) for i in range(1, 8)]
        r, mesh, rows = self.bob_scope_runner(missing, foreign, inactive, closed, multi, unreadable, incomplete)
        rows[1]["workspace"] = rows[1]["project"]
        rows[2]["active"] = False
        rows.pop(0)
        mesh.links[closed["id"]] = [{**self.link("extra"), "status": "closed"}]
        mesh.links[multi["id"]] = [self.link("extra"), self.link("app")]
        links = mesh.vcs_links_for_checkout

        def read_links(task_id):
            from mesh_runner.mesh import MeshError
            if task_id == unreadable["id"]:
                raise MeshError(0, "VCS links unavailable")
            if task_id == incomplete["id"]:
                return [], False
            return links(task_id)

        mesh.vcs_links_for_checkout = read_links
        other, app_path = self.occupy_app(r)

        r.start_new(2)

        for card in (missing, foreign, inactive, closed, multi, unreadable, incomplete):
            with self.subTest(card=card["id"]):
                self.assertEqual(r.store.on_task(card["id"]), [])
                self.assertNotIn(card["id"], mesh.checkouts)
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])

    def test_prechange_scope_needs_independent_reviewer_and_preserves_route_gate(self):
        from mesh_runner import checkout_scope

        card = self.bob_card(cat="review", pre_review_assignee_id="00000000-0000-4000-8000-000000000004")
        r, mesh, rows = self.bob_scope_runner(card)
        rows[0]["stage"] = "pre-change"
        other, app_path = self.occupy_app(r)
        self.assertFalse(r._workspace_candidate_fits(card, "review"))
        r._remember_prechange_task(card["id"], "review-profile", "f" * 64, r.agent.harness, "review")
        self.assertFalse(r._workspace_candidate_fits({**card, "pre_review_assignee_id": r.agent_id}, "review"))
        self.assertTrue(r._workspace_candidate_fits(card, "review"))
        first = checkout_scope.read(r, card, "review").pin
        changed = checkout_scope.read(r, {**card, "pre_review_assignee_id":
                                      "00000000-0000-4000-8000-000000000005"}, "review").pin
        self.assertTrue(first and changed)
        self.assertNotEqual(first, changed)

        r.start_new(1)

        self.assertFalse(any(r.pool.leased_to(a.id) for a in r.store.on_task(card["id"])))
        self.assertNotIn(card["id"], mesh.checkouts)
        self.assertNotIn("admit", self.gate_log.read_text())
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])

    def test_bob_prechange_admits_independent_review_with_only_its_checkout(self):
        import sys

        from mesh_runner import bob_checkout_scope, prechange_verdict
        from mesh_runner.workspace import git

        author = "00000000-0000-4000-8000-000000000004"
        card = self.bob_card(cat="review", pre_review_assignee_id=author)
        r, mesh, rows = self.bob_scope_runner(card)
        rows[0]["stage"] = "pre-change"
        base = git(self.extra.base, "rev-parse", "HEAD")
        git(self.extra.base, "commit", "-q", "--allow-empty", "-m", "Review candidate")
        head = git(self.extra.base, "rev-parse", "HEAD")
        git(self.extra.base, "push", "-q", "origin", "HEAD:main")
        profile = f"{r.agent.harness}/reviewer/subscription"
        route = dict(kind="prechange_task_profile", source_task_id=card["id"],
                     project_id=card["project_id"], workspace_id=card["workspace_id"],
                     artifact_id=str(uuid.uuid4()), artifact_sha256="a" * 64, repo=self.extra.name,
                     head_sha=head, base_sha=base, provenance_revision="b" * 64,
                     agent_id=r.agent_id, author_id=author, profile_id=profile,
                     harness=r.agent.harness, binding_fingerprint="c" * 64)
        route["review_policy"] = dict(version=1, family_preference="other-family-first",
                                      reviewer_id=r.agent_id, author_id=author,
                                      excluded_actor_ids=[author], author_families=["codex"])
        digest = prechange_verdict.compute_prechange_digest(
            route, profile, route["binding_fingerprint"], review_policy=route["review_policy"])
        route["prechange_digest"] = digest
        (self.root / prechange_verdict.PRECHANGE_FILE).write_text(json.dumps({
            "schema_version": 1, "routes": {card["id"]: route},
        }))

        # Stubs for the operator's two commands. The Runner still checks the
        # reservation, launch environment, Mesh writer, and typed admit reply.
        self.agent.env_command = [sys.executable, "-c", "import os\n"
            f"if os.environ.get('MESH_RUNNER_TASK') == {card['id']!r}:\n"
            f" print('MESH_RUNNER_TASK_PROFILE={profile}\\nMESH_RUNNER_PRECHANGE_DIGEST={digest}')"]
        gate = f"""\
import json, os
phase, reviewer, mode, generation, pin = [os.environ.get('MESH_RUNNER_' + name) for name in (
    'PHASE', 'AGENT_ID', 'MODE', 'CHECKOUT_GENERATION', 'GATE_RES_PRECHANGE_DIGEST')]
with open({str(self.gate_log)!r}, 'a') as log:
    print(json.dumps([phase, reviewer, mode, generation, pin]), file=log)
print('RES_PRECHANGE_PROFILE={profile}')
print('RES_PRECHANGE_HARNESS={r.agent.harness}')
print('RES_PRECHANGE_DIGEST={digest}')
if phase == 'admit':
    print('RES_PRECHANGE_ADMITTED=1')
"""
        self.agent.start_gate_command = [sys.executable, "-c", gate]
        other, app_path = self.occupy_app(r)
        self.assertTrue(r.pool.full(self.app.name))
        self.assertEqual(mesh.vcs_links(card["id"]), [])
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        with patch.dict(os.environ, {"RUNTIME_ROUTE_HOME": str(self.root)}):
            self.assertEqual(r.start_new(1), 0)
            attempt, = r.store.on_task(card["id"])
            pin = bob_checkout_scope.pin(r, card, "review", [])

        self.assertEqual((attempt.state, attempt.mode), ("running", "review"))
        self.assertEqual([json.loads(line) for line in self.gate_log.read_text().splitlines()], [
            ["reserve", r.agent_id, "review", None, None],
            ["admit", r.agent_id, "review", str(attempt.checkout["generation"]), digest],
        ])
        self.assertEqual(r.pool.leased_to(attempt.id), attempt.workspaces)
        path, = map(Path, attempt.workspaces)
        self.assertEqual(path.parent.name, self.extra.name)
        self.assertEqual((git(path, "rev-parse", "HEAD"), git(path, "rev-parse", "HEAD^")), (head, base))
        self.assertTrue(pin)
        self.assertEqual(bob_checkout_scope.saved_pin(r, attempt), pin)
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def test_policy_reader_refuses_a_lane_writable_ancestor(self):
        from mesh_runner import bob_checkout_scope, lane_writer_lock

        policy = self.root / "scope.json"
        policy.write_text('{"version": 1, "bindings": []}')
        policy.chmod(0o444)
        self.root.chmod(0o777)
        with self.assertRaises((ValueError, OSError, lane_writer_lock.Refused)):
            bob_checkout_scope._read_policy(policy.resolve())

    def bob_scope_changes_at_checkout(self, change):
        card = self.bob_card()
        r, mesh, rows = self.bob_scope_runner(card)
        other, app_path = self.occupy_app(r)
        checkout = mesh.checkout

        def checkout_then_change(*args, **kwargs):
            receipt = checkout(*args, **kwargs)
            change(rows)
            return receipt

        mesh.checkout = checkout_then_change
        r.start_new(1)

        attempt, = r.store.on_task(card["id"])
        self.assertEqual(attempt.state, "aborted")
        self.assertEqual(attempt.note, "Bob checkout scope changed after checkout")
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertNotIn(card["id"], mesh.checkouts)
        self.assertNotIn("admit", self.gate_log.read_text())
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def test_bob_revision_drift_after_checkout_releases_only_the_mesh_checkout(self):
        self.bob_scope_changes_at_checkout(lambda rows: rows[0].update(revision=2))

    def test_bob_access_revoke_after_checkout_refuses_the_lease(self):
        def revoke(_):
            self.grants, self.revision = [self.app], 2

        self.bob_scope_changes_at_checkout(revoke)

    def bob_checkpoint(self):
        card = self.bob_card()
        r, mesh, rows = self.bob_scope_runner(card)
        write_replies(self.replies, {card["id"][:8]: wait_time(why="external work")})
        r.start_new(1)
        running, = r.store.on_task(card["id"])
        source, = running.workspaces
        (Path(source) / "README").write_text("edit before wait\n")
        self.settle_all(r)
        other, app_path = self.occupy_app(r)
        attempt = r.store.get(running.id)
        r._suspend_waiting(attempt, requested=True)
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertEqual(len(r.pool._checkpoint_rows(attempt.id)), 1)
        r.store.update(r.store.get(attempt.id), state="ready", wake_text="continue")
        return r, attempt, Path(source), rows, other, app_path, mesh

    def test_bob_resume_preserves_scope_and_restores_its_checkpoint(self):
        r, attempt, source, _, other, app_path, _ = self.bob_checkpoint()
        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual((resumed.state, resumed.session_id), ("running", attempt.session_id))
        self.assertEqual(resumed.workspaces, [str(source)])
        self.assertEqual((source / "README").read_text(), "edit before wait\n")
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])

    def test_bob_resume_after_scope_is_closed_keeps_the_checkpoint(self):
        r, attempt, _, rows, other, app_path, mesh = self.bob_checkpoint()
        checkpoint = r.pool._checkpoint_rows(attempt.id)
        rows[0]["active"] = False
        r.resume_ready(1)

        self.assertEqual(r.store.get(attempt.id).state, "ready")
        self.assertEqual(r.pool._checkpoint_rows(attempt.id), checkpoint)
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertNotIn(attempt.task_id, mesh.checkouts)
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def test_multi_repo_start_returns_its_first_lease_when_second_fails(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        mesh.links[card["id"]] = [self.link("app"), self.link("extra")]
        lease = r.pool.lease
        allocated = []

        def lose_second_slot(attempt_id, repo_name, **kwargs):
            if repo_name == "extra":
                self.assertEqual(r.pool.leased_to(attempt_id), allocated)
                raise WorkspaceError("no free worktree for extra")
            path = lease(attempt_id, repo_name, **kwargs)
            allocated.append(str(path))
            return path

        r.pool.lease = lose_second_slot
        r.start_new(1)

        attempt, = r.store.on_task(card["id"])
        self.assertEqual(len(allocated), 1)
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertFalse(r.pool.full("app"))
        self.assertNotIn(card["id"], mesh.checkouts)

    def test_checkout_refresh_holds_when_scope_expands(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        mesh.links[card["id"]] = [self.link("extra")]
        self.occupy_app(r)
        checkout = mesh.checkout

        def expanded_checkout(*args, **kwargs):
            co = checkout(*args, **kwargs)
            mesh.links[card["id"]].append(self.link("app"))
            return co

        mesh.checkout = expanded_checkout
        r.start_new(1)
        attempts = r.store.on_task(card["id"])
        self.assertEqual(len(attempts), 1, "the B-only card should be checked out before the scope changes")
        attempt, = attempts
        self.assertEqual(attempt.state, "aborted")
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertNotIn(card["id"], mesh.checkouts)
        self.assertNotIn("admit", self.gate_log.read_text())

    def test_disk_hold_blocks_a_scoped_start(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        mesh.links[card["id"]] = [self.link("extra")]
        r.pool.min_free_gb = 10**9

        r.start_new(1)

        self.assertEqual(r.store.on_task(card["id"]), [])
        self.assertEqual(r.pool.rows(), [])
        self.assertFalse(self.gate_log.exists())

    def suspend_extra(self):
        card = task(1)
        self.grants = [self.extra]
        r, mesh = self.setup_runner(card)
        mesh.links[card["id"]] = [self.link("extra")]
        write_replies(self.replies, {card["id"][:8]: wait_time(why="external work")})
        r.start_new(1)
        running, = r.store.on_task(card["id"])
        source, = running.workspaces
        (Path(source) / "README").write_text("edit before wait\n")
        self.settle_all(r)
        attempt = r.store.get(running.id)
        r._suspend_waiting(attempt, requested=True)
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertEqual({row["repo"]: row["phase"] for row in r.pool._checkpoint_rows(attempt.id)},
                         {"extra": "released"})

        self.grants, self.revision = [self.app, self.extra], 2
        r.refresh_me()
        r.store.update(r.store.get(attempt.id), state="ready", wake_text="continue")
        return r, mesh, card, attempt, source

    def test_resume_restores_its_partial_snapshot_without_adding_unrelated_repo(self):
        r, _, _, attempt, source = self.suspend_extra()
        self.assertFalse(r.pool.full("app"))
        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running")
        self.assertEqual(resumed.workspaces, [source])
        self.assertEqual(resumed.session_id, attempt.session_id)
        self.assertEqual((Path(source) / "README").read_text(), "edit before wait\n")
        self.assertEqual({row["repo"] for row in r.pool._checkpoint_rows(attempt.id)}, {"extra"})
        self.assertFalse(any(row["pool"].endswith("/app") for row in r.pool.rows()))

    def merge_waiting(self, r, mesh, card, attempt=None):
        target = "g/extra!7"
        head, merged = "a" * 40, "b" * 40
        if attempt is None:
            attempt = r.store.create(r.agent.name, card["id"], r.agent.harness)
        if attempt.wait.get("kind") == "time":
            # The earlier timer has expired by the time the attempt declares this new wait.
            mesh.tasks[card["id"]]["start_after"] = None
        self.assertTrue(r._acquire(attempt))
        native = mesh.wait_for(card["id"], {"on": "merge", "after_sha": head, "project_path": "g/extra",
                                           "mr_iid": 7, "session_id": attempt.id})["wait"]
        r.store.update(attempt, checkout={}, state="waiting", wait={
            "kind": "merge", "target": target, "merge": {"sha": head},
            "since": native["created_at"], "mesh_wait_id": native["id"],
        })
        mesh.links[card["id"]] = [{**self.link("extra"), "status": "merged", "provider": "gitlab",
                                   "external_id": "7", "task_id": card["id"], "id": str(uuid.uuid4()),
                                   "metadata": {"head_sha": head, "implementation_sha": head,
                                                "merged_sha": merged}}]
        r.gitlab.mr_rows[target] = {
            "state": "merged", "sha": head, "merge_commit_sha": merged,
            "merged_at": iso(now() + dt.timedelta(seconds=1)),
        }
        return attempt

    def merge_ready(self, r, mesh, card, attempt=None):
        attempt = self.merge_waiting(r, mesh, card, attempt)
        wait_id = attempt.wait["mesh_wait_id"]
        r._wake_budgeted(attempt)
        ready = r.store.get(attempt.id)
        self.assertEqual(ready.state, "ready")
        self.assertEqual(mesh.resolved[-1][1:3], (wait_id, "met"))
        return ready

    def test_native_merge_syncs_and_resumes_with_a_reference_to_the_same_url(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_waiting(r, mesh, card)
        wait_id = attempt.wait["mesh_wait_id"]
        link, = mesh.links[card["id"]]
        del link["metadata"]["merged_sha"]
        reference = {"id": str(uuid.uuid4()), "link_type": "reference", "url": link["url"]}
        mesh.links[card["id"]].insert(0, reference)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        def patch_delivery(task_id, link_id, changes):
            self.assertEqual((task_id, link_id), (card["id"], link["id"]))
            link["metadata"].update(changes)
            return copy.deepcopy(link)

        # mock: external boundary — Mesh stores and returns delivery metadata for the canonical link.
        with patch.object(mesh, "patch_vcs_delivery", side_effect=patch_delivery, create=True) as delivery:
            r._wake_budgeted(attempt)
            ready = r.store.get(attempt.id)
            self.assertEqual(ready.state, "ready", ready.wait["merge"].get("link_sync_error"))
            self.assertEqual(ready.wait["merge"][checkout_scope.MERGE_SHA], "b" * 40)
            self.assertEqual(mesh.resolved[-1][1:3], (wait_id, "met"))
            r.resume_ready(1)
            delivery.assert_called_once_with(card["id"], link["id"], {
                "implementation_sha": "a" * 40, "merged_sha": "b" * 40,
            })

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual([Path(path).parent.name for path in resumed.workspaces], ["extra"])

    def test_native_merge_with_reference_preserves_binding_guards(self):
        cases = [
            ("duplicate MR", "exact Mesh MR binding missing or ambiguous"),
            ("mismatched merge SHA", "Mesh MR binding differs from the confirmed merge"),
            ("incomplete Mesh response", "exact Mesh MR binding missing or ambiguous"),
        ]
        cards = [task(i) for i in range(1, len(cases) + 1)]
        r, mesh = self.setup_runner(*cards)
        for card, (case, reason) in zip(cards, cases):
            with self.subTest(case=case):
                attempt = self.merge_waiting(r, mesh, card)
                links = mesh.links[card["id"]]
                link, = links
                links.append({"link_type": "reference", "url": link["url"]})
                if case == "duplicate MR":
                    links.append({**link, "id": str(uuid.uuid4()), "link_type": "merge_request"})
                elif case == "mismatched merge SHA":
                    link["metadata"]["merged_sha"] = "c" * 40

                # mock: external boundary — simulate an incomplete VCS list and observe delivery writes.
                with (patch.object(mesh, "vcs_links_for_checkout",
                                   return_value=(links, case != "incomplete Mesh response")),
                      patch.object(mesh, "patch_vcs_delivery", create=True) as delivery):
                    r._wake_budgeted(attempt)
                    delivery.assert_not_called()
                held = r.store.get(attempt.id)
                self.assertEqual(held.state, "waiting")
                self.assertNotIn(checkout_scope.MERGE_SHA, held.wait["merge"])
                self.assertIn(reason, held.wait["merge"]["link_sync_error"])
                self.assertEqual(getattr(mesh, "resolved", []), [])

    def test_native_merge_resumes_without_unrelated_pool(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        mesh.links[card["id"]].append({**self.link("app"), "status": "closed"})
        other, app_path = self.occupy_app(r)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual(resumed.workspaces, r.pool.leased_to(attempt.id))
        self.assertEqual(len(resumed.workspaces), 1)
        self.assertIn("/extra/", resumed.workspaces[0])
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")

    def test_native_merge_reuses_a_legacy_slot_after_mesh_access_migration(self):
        import shlex

        from mesh_runner.workspace import git

        legacy = replace(self.extra, project=(), max_slots=2)
        self.agent.repos.append(legacy)
        self.revision = None
        card = task(1)
        r, mesh = self.setup_runner(card)
        origin = legacy.base.parent / "origin.git"
        git(legacy.base, "remote", "set-url", legacy.remote, "ssh://git@git.example/g/extra.git")
        # Route external SSH transport to the real local fixture repository.
        upload_pack = f"exec git-upload-pack {shlex.quote(str(origin))}"
        r.pool.env = {**(r.pool.env or os.environ), "GIT_SSH_VARIANT": "ssh",
                      "GIT_SSH_COMMAND": f"sh -c {shlex.quote(upload_pack)}"}
        earlier = r.store.create(r.agent.name, task(90)["id"], r.agent.harness)
        slot = r.pool.lease(earlier.id, legacy.name)
        self.assertEqual(r.pool.release(earlier.id), [])
        self.assertEqual([(row["path"], row["state"]) for row in r.pool.rows()], [(str(slot), "free")])
        self.assertEqual(r.pool.repos[legacy.name], legacy)
        waiting = self.merge_waiting(r, mesh, card)

        self.revision = 1
        r.refresh_me()
        r._wake_budgeted(r.store.get(waiting.id))
        self.assertEqual(r.store.get(waiting.id).state, "ready")
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})
        r.resume_ready(1)

        resumed = r.store.get(waiting.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(waiting.id))
        self.assertEqual(resumed.workspaces, [str(slot)])
        self.assertEqual(r.pool.leased_to(resumed.id), [str(slot)])
        self.assertEqual(r.pool.repos[legacy.name], self.extra)

    def test_mesh_access_keeps_slots_pinned_to_a_different_project(self):
        from mesh_runner.workspace import git

        legacy = replace(self.extra, project=())
        self.agent.repos.append(legacy)
        self.revision = None
        r, _ = self.setup_runner()
        earlier = r.store.create(r.agent.name, task(90)["id"], r.agent.harness)
        slot = r.pool.lease(earlier.id, legacy.name)
        git(legacy.base, "remote", "set-url", legacy.remote, "ssh://git@git.example/g/other.git")

        self.revision = 1
        with self.assertLogs("mesh_runner.repo_access", "WARNING") as messages:
            r.refresh_me()

        self.assertIn("the registered clone stays", messages.output[0])
        self.assertIn(self.extra, r.lane_repos)
        self.assertEqual(r.pool.repos[legacy.name], legacy)
        self.assertEqual(r.pool.leased_to(earlier.id), [str(slot)])

    def add_extra_alias(self):
        alias = replace(self.extra, name="extra-alias", base=make_repo(self.root / "alias-src"),
                        pool_alias_of=self.extra.name)
        self.cfg.host_repositories.insert(0, alias)
        return alias

    def test_native_merge_leases_primary_when_alias_is_occupied(self):
        alias = self.add_extra_alias()
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        other = r.store.create(r.agent.name, task(90)["id"], r.agent.harness)
        alias_path = r.pool.lease(other.id, alias.name)
        (alias_path / "README").write_text("another task's alias edit\n")
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual([Path(path).parent.name for path in resumed.workspaces], [self.extra.name])
        self.assertEqual(r.pool.leased_to(attempt.id), resumed.workspaces)
        self.assertEqual(r.pool.leased_to(other.id), [str(alias_path)])
        self.assertEqual((alias_path / "README").read_text(), "another task's alias edit\n")

    def test_native_merge_restores_primary_and_alias_as_separate_checkpoints(self):
        alias = self.add_extra_alias()
        self.grants = [self.extra]
        card = task(1)
        r, mesh = self.setup_runner(card)
        mesh.links[card["id"]] = [self.link("extra")]
        write_replies(self.replies, {card["id"][:8]: wait_time(why="external work")})
        r.start_new(1)
        running, = r.store.on_task(card["id"])
        expected = {self.extra.name, alias.name}
        self.assertEqual({Path(path).parent.name for path in running.workspaces}, expected)
        for path in map(Path, running.workspaces):
            (path / "README").write_text(f"{path.parent.name} edit before wait\n")
        self.settle_all(r)
        waiting = r.store.get(running.id)
        r._suspend_waiting(waiting, requested=True)
        self.assertEqual({row["repo"]: row["phase"] for row in r.pool._checkpoint_rows(waiting.id)},
                         {name: "released" for name in expected})
        attempt = self.merge_ready(r, mesh, card, r.store.get(waiting.id))
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual({Path(path).parent.name for path in resumed.workspaces}, expected)
        self.assertEqual({row["repo"]: row["phase"] for row in r.pool._checkpoint_rows(attempt.id)},
                         {name: "active" for name in expected})
        for path in map(Path, resumed.workspaces):
            self.assertEqual((path / "README").read_text(), f"{path.parent.name} edit before wait\n")

    def test_native_merge_scope_rejects_ambiguous_or_mismatched_pool_bindings(self):
        alias = self.add_extra_alias()
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        scope = checkout_scope.read_merge(r, attempt, "b" * 40)
        self.assertEqual(scope.targets(r, [alias, self.extra]), {self.extra.name})
        self.assertIsNone(scope.targets(r, [alias]))

        for invalid_alias in (replace(alias, pool_alias_of=""), replace(alias, pool_alias_of=self.app.name)):
            with self.subTest(pool_alias_of=invalid_alias.pool_alias_of):
                r.pool.repos[alias.name] = invalid_alias
                self.assertIsNone(scope.targets(r, [invalid_alias, self.extra]))
        r.pool.repos[alias.name] = alias
        r.pool.repos[self.extra.name] = replace(self.extra, project=())
        self.assertIsNone(scope.targets(r, [alias, self.extra]))

    def assert_native_merge_repairs_delivery(self, *, missing_merge_sha=False, stale_implementation_sha=False):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        link, = mesh.links[card["id"]]
        metadata = link["metadata"]
        if missing_merge_sha:
            del metadata["merged_sha"]
            wait = copy.deepcopy(attempt.wait)
            del wait["merge"][checkout_scope.MERGE_SHA]
            r.store.update(attempt, wait=wait)
        if stale_implementation_sha:
            metadata["implementation_sha"] = "c" * 40
        metadata["unrelated"] = "preserved"
        self.occupy_app(r)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        def patch_delivery(task_id, link_id, changes):
            self.assertEqual((task_id, link_id), (card["id"], link["id"]))
            link["metadata"] = {**link["metadata"], **changes}
            return copy.deepcopy(link)

        with patch.object(mesh, "patch_vcs_delivery", side_effect=patch_delivery, create=True) as delivery:
            r.resume_ready(1)
            resumed = r.store.get(attempt.id)
            self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
            self.assertEqual([Path(path).parent.name for path in resumed.workspaces], ["extra"])
            scope = checkout_scope.read_merge(r, attempt, "b" * 40)
            delivery.assert_called_once_with(card["id"], link["id"], {
                "implementation_sha": "a" * 40, "merged_sha": "b" * 40,
            })
        self.assertEqual(scope.links[0]["metadata"], {"head_sha": "a" * 40, "implementation_sha": "a" * 40,
                                                     "merged_sha": "b" * 40, "unrelated": "preserved"})

    def test_native_merge_repairs_missing_merge_sha_after_upgrade(self):
        self.assert_native_merge_repairs_delivery(missing_merge_sha=True)

    def test_native_merge_repairs_stale_implementation_sha(self):
        self.assert_native_merge_repairs_delivery(stale_implementation_sha=True)

    def test_native_merge_repairs_both_delivery_shas(self):
        self.assert_native_merge_repairs_delivery(missing_merge_sha=True, stale_implementation_sha=True)

    def test_native_merge_resumes_ready_attempt_from_before_upgrade(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        wait = copy.deepcopy(attempt.wait)
        del wait["merge"][checkout_scope.MERGE_SHA]
        del mesh.links[card["id"]][0]["metadata"]["head_sha"]
        r.store.update(attempt, wait=wait)
        self.occupy_app(r)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual([Path(path).parent.name for path in resumed.workspaces], ["extra"])

    def test_native_merge_revalidates_current_binding_forge_and_access(self):
        cases = [
            ("foreign project", {"url": self.link("app")["url"], "metadata": {"head_sha": "a" * 40}},
             {}, "binding missing"),
            ("foreign iid", {"external_id": "8", "metadata": {"head_sha": "a" * 40}}, {}, "binding differs"),
            ("closed link", {"status": "closed", "metadata": {"head_sha": "a" * 40}}, {}, "binding differs"),
            ("Mesh SHA", {"metadata": {"head_sha": "a" * 40, "merged_sha": "c" * 40}}, {},
             "binding differs"),
            ("stale Mesh head", {"metadata": {"head_sha": "c" * 40, "implementation_sha": "a" * 40}},
             {}, "binding differs"),
            ("unavailable Mesh head", {"metadata": {"head_sha": "", "implementation_sha": "a" * 40,
                                                     "merged_sha": "b" * 40}}, {}, "binding differs"),
            ("GitLab head", {"metadata": {"head_sha": "a" * 40}},
             {"sha": "c" * 40}, "GitLab head, merge commit or time differs"),
            ("changed merge", {"metadata": {"head_sha": "a" * 40}},
             {"merge_commit_sha": "c" * 40}, "GitLab head, merge commit or time differs"),
            ("historical merge", {}, {"merged_at": "2020-01-01T00:00:00Z"}, "GitLab head, merge commit or time differs"),
        ]
        cards = [task(i) for i in range(1, len(cases) + 1)]
        r, mesh = self.setup_runner(*cards)
        for card, (case, link_update, mr_update, reason) in zip(cards, cases):
            with self.subTest(case=case):
                attempt = self.merge_ready(r, mesh, card)
                mesh.links[card["id"]][0].update(link_update)
                r.gitlab.mr_rows["g/extra!7"].update(mr_update)
                with (patch.object(mesh, "patch_vcs_delivery", create=True) as delivery,
                      patch.object(mesh, "sync_vcs_link", create=True) as sync):
                    r.resume_ready(1)
                delivery.assert_not_called()
                sync.assert_not_called()
                self.assertEqual(r.store.get(attempt.id).state, "ready")
                self.assertIn(reason, r._resume_hold_reason.get(attempt.id, ""))
                self.assertEqual(r.pool.leased_to(attempt.id), [])
                self.assertNotIn(card["id"], mesh.checkouts)
        self.assertEqual(r.pool.rows(), [])

    def test_native_merge_rechecks_permissions_after_checkout(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        checkout = mesh.checkout

        def checkout_then_revoke(*args, **kwargs):
            receipt = checkout(*args, **kwargs)
            self.grants, self.revision = [self.app], 2
            return receipt

        mesh.checkout = checkout_then_revoke

        r.resume_ready(1)

        self.assertEqual(r.store.get(attempt.id).state, "ready")
        self.assertIn("repository preflight:", r._resume_hold_reason.get(attempt.id, ""))
        self.assertEqual(r.pool.rows(), [])
        self.assertNotIn(card["id"], mesh.checkouts)

    def test_native_merge_leaves_another_checkout_in_place(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = self.merge_ready(r, mesh, card)
        mesh.checkout(card["id"], "competing-session", "competing-request")

        r.resume_ready(1)

        self.assertEqual(r.store.get(attempt.id).state, "ready")
        self.assertEqual(r._resume_hold_reason.get(attempt.id), "checkout refused")
        self.assertEqual(r.pool.rows(), [])
        self.assertEqual(mesh.checkouts[card["id"]]["session"], "competing-session")

    def test_native_merge_keeps_existing_lease_in_addition_to_exact_repo(self):
        card = task(1)
        r, mesh = self.setup_runner(card)
        attempt = r.store.create(r.agent.name, card["id"], r.agent.harness)
        app_path = r.pool.lease(attempt.id, self.app.name)
        note = app_path / "README"
        note.write_text("edit held through merge\n")
        r.store.update(attempt, workspaces=[str(app_path)])
        self.merge_ready(r, mesh, card, attempt)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id))
        self.assertEqual({Path(path).parent.name for path in resumed.workspaces}, {"app", "extra"})
        self.assertIn(str(app_path), resumed.workspaces)
        self.assertEqual(note.read_text(), "edit held through merge\n")

    def test_native_merge_restores_own_checkpoint_without_unrelated_pool(self):
        r, mesh, card, attempt, source = self.suspend_extra()
        row, = r.pool._checkpoint_rows(attempt.id)
        saved = Path(row["checkpoint"])
        digest = manifest_digest(saved)
        self.merge_ready(r, mesh, card, attempt)
        self.occupy_app(r)
        write_replies(self.replies, {card["id"][:8]: "SLEEP:30:done"})

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running", r._resume_hold_reason.get(attempt.id) or resumed.note)
        self.assertEqual(resumed.workspaces, [source])
        self.assertEqual(resumed.session_id, attempt.session_id)
        self.assertEqual((Path(source) / "README").read_text(), "edit before wait\n")
        self.assertEqual(manifest_digest(saved), digest)
        self.assertEqual({row["phase"] for row in r.pool._checkpoint_rows(attempt.id)}, {"active"})

    def test_native_merge_refuses_a_foreign_checkpoint_for_the_same_worktree(self):
        r, mesh, card, attempt, source = self.suspend_extra()
        row, = r.pool._checkpoint_rows(attempt.id)
        saved = Path(row["checkpoint"])
        digest = manifest_digest(saved)
        checkpoints = r.pool._checkpoints()
        metadata = {**checkpoints.read(saved)["metadata"], "attempt": str(uuid.uuid4())}
        foreign = checkpoints.create(uuid.uuid4().hex, Path(source), metadata)
        r.store.db.execute("UPDATE workspace_checkpoints SET checkpoint=? WHERE attempt=?",
                           (str(foreign), attempt.id))
        self.merge_ready(r, mesh, card, attempt)

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "ready", resumed.note)
        self.assertIn("checkpoint identity differs", r._resume_hold_reason.get(attempt.id, ""))
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertEqual((Path(source) / "README").read_text(), "x\n")
        self.assertEqual(manifest_digest(saved), digest)
        self.assertNotIn(card["id"], mesh.checkouts)

    def test_resume_holds_expanded_scope_then_keeps_its_snapshot(self):
        r, mesh, card, attempt, source = self.suspend_extra()
        mesh.links[card["id"]].append(self.link("app"))
        other, app_path = self.occupy_app(r)

        r.resume_ready(1)

        self.assertEqual(r.store.get(attempt.id).state, "ready")
        self.assertEqual(r.pool.leased_to(attempt.id), [])
        self.assertEqual(r.pool.leased_to(other), [str(app_path)])
        self.assertEqual((app_path / "README").read_text(), "another task's edit\n")
        self.assertNotIn(card["id"], mesh.checkouts)
        (app_path / "README").write_text("x\n")
        self.assertEqual(r.pool.release(other), [])
        r._resume_hold.clear()

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running")
        self.assertEqual(set(resumed.workspaces), {source, str(app_path)})
        self.assertEqual((Path(source) / "README").read_text(), "edit before wait\n")

    def test_resume_adds_repositories_on_successive_scope_expansions(self):
        third = replace(self.extra, name="third", base=make_repo(self.root / "third-src"),
                        project=repo_access.identity("gitlab", "git.example", "g/third"))
        self.cfg.host_repositories.append(third)
        r, mesh, card, attempt, source = self.suspend_extra()
        mesh.links[card["id"]].append(self.link("app"))
        r.resume_ready(1)
        running = r.store.get(attempt.id)
        app_path, = set(running.workspaces) - {source}
        (Path(app_path) / "README").write_text("edit after first expansion\n")
        self.settle_all(r)
        expanded = r.store.get(attempt.id)
        self.assertEqual(expanded.state, "waiting")
        self.assertEqual(len(expanded.workspaces), 2)

        self.grants, self.revision = [self.app, self.extra, third], 3
        r.refresh_me()
        mesh.links[card["id"]].append(self.link("third"))
        r.store.update(expanded, state="ready", wake_text="continue after scope expansion")
        key = f"repo_admission:{attempt.id}:app"
        receipt = r.store.mark(attempt.agent, attempt.task_id, key)[0]
        self.assertTrue(receipt)
        r.store.mark(attempt.agent, attempt.task_id, key, "")
        r.resume_ready(1)
        self.assertEqual(r.store.get(attempt.id).state, "ready")
        self.assertCountEqual(r.pool.leased_to(attempt.id), expanded.workspaces)
        r.store.mark(attempt.agent, attempt.task_id, key, receipt)
        r._resume_hold.clear()

        r.resume_ready(1)

        resumed = r.store.get(attempt.id)
        self.assertEqual(resumed.state, "running")
        self.assertEqual(resumed.session_id, attempt.session_id)
        self.assertEqual(resumed.workspaces[:2], expanded.workspaces)
        self.assertEqual({Path(p).parent.name for p in resumed.workspaces}, {"app", "extra", "third"})
        self.assertCountEqual(r.pool.leased_to(attempt.id), resumed.workspaces)
        self.assertEqual((Path(source) / "README").read_text(), "edit before wait\n")
        self.assertEqual((Path(app_path) / "README").read_text(), "edit after first expansion\n")

    def test_scoped_return_retries_a_required_lease_without_losing_its_snapshot(self):
        from functools import partial
        from http.server import ThreadingHTTPServer
        from threading import Thread

        from mesh_runner.workspace import git
        from test_ownership_pool_alias import QuietFiles

        card = task(1)
        published = self.root / "served" / "g"
        published.mkdir(parents=True)
        origin = self.extra.base.parent / "origin.git"
        (published / "extra.git").symlink_to(origin, target_is_directory=True)
        git(origin, "update-server-info")
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=str(published.parent)))
        thread = Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(thread.join, 5)
        self.addCleanup(httpd.shutdown)
        git(self.extra.base, "remote", "set-url", "origin", f"http://127.0.0.1:{httpd.server_port}/g/extra.git")
        self.extra = replace(self.extra, project=repo_access.identity("gitlab", "127.0.0.1", "g/extra"))
        self.cfg.host_repositories = [self.app, self.extra]
        self.grants = [self.extra]
        r, mesh = self.setup_runner(card)
        link = self.link("extra")
        link["url"] = link["url"].replace("git.example", "127.0.0.1")
        mesh.links[card["id"]] = [link]
        write_replies(self.replies, {card["id"][:8]: wait_time(why="external work")})
        r.start_new(1)
        running, = r.store.on_task(card["id"])
        source, = running.workspaces
        (Path(source) / "README").write_text("edit before ownership change\n")
        self.settle_all(r)
        original = r.store.get(running.id)
        mesh.tasks[card["id"]]["assignee_id"] = "agent-lead"
        r.tick()
        self.assertEqual(r.store.get(original.id).state, "completed")

        self.grants, self.revision = [self.app, self.extra], 2
        r.refresh_me()
        mesh.tasks[card["id"]]["assignee_id"] = AGENT_ID
        mesh.links[card["id"]].append(self.link("app"))
        lease = r.pool.lease

        def lose_app_slot(attempt_id, repo_name, **kwargs):
            if repo_name == "app":
                raise WorkspaceError("no free worktree for app")
            return lease(attempt_id, repo_name, **kwargs)

        with patch.object(r.pool, "lease", side_effect=lose_app_slot):
            r.start_new(1)

        pending, = r.store.by_state("builder", ("ready",))
        self.assertEqual(pending.workspaces, [source])
        self.assertEqual(r.pool.leased_to(pending.id), [source])
        self.assertNotIn(card["id"], mesh.checkouts)
        self.assertEqual((Path(source) / "README").read_text(), "edit before ownership change\n")
        r._resume_hold.clear()
        r.resume_ready(1)

        resumed = r.store.get(pending.id)
        self.assertEqual(resumed.state, "running")
        self.assertEqual(resumed.session_id, original.session_id)
        self.assertEqual(resumed.workspaces[:1], [source])
        self.assertEqual({Path(p).parent.name for p in resumed.workspaces}, {"app", "extra"})
        self.assertEqual((Path(source) / "README").read_text(), "edit before ownership change\n")


class ResumeAdmitsLaneRepos(AdmissionFixture):
    """A repository added to the lane while an attempt waited reaches that attempt on its
    resume (live leases or a checkpoint restore), by admit-workspace-repo's own journal, without an
    operator request. The journal still fixes what a restore brings back."""

    def setUp(self):
        super().setUp()
        self.agent.repos.append(self.extra)            # the lane's config grew after the attempt was admitted

    def wake(self, r, a):
        """The ordinary path: the awaited card closes, the tick wakes and resumes the attempt."""
        dependency = task(51, assignee_id='agent-lead')
        r.mesh.tasks[dependency['id']] = dependency
        r.store.update(r.store.get(a.id), turns=1,
                       wait={'kind': 'card', 'target': dependency['id'][:8], 'started': iso()})
        write_replies(self.replies, {a.task8: wait_time(why='external work')})
        r.mesh.set_category(dependency['id'], 'done')
        r.tick()
        running = r.store.get(a.id)
        self.assertEqual(running.state, 'running')
        for path in running.workspaces:
            (Path(path) / 'new-work.txt').write_text('edits during resumed turn\n')
        self.settle_all(r)
        return r.store.get(a.id)

    def extra_slot(self, path):
        return Path(path).parent.name == 'extra'

    def test_waiting_attempt_gets_the_added_repo_on_resume(self):
        r, (a,) = self.parked()
        before = list(a.workspaces)
        self.assertEqual(r.pool.leased_to(a.id), before)          # admitted with app only
        got = self.wake(r, a)
        self.assertEqual(got.workspaces[:1], before)               # existing workspace kept, first
        self.assertEqual(len(got.workspaces), 2)
        self.assertTrue(self.extra_slot(got.workspaces[1]))
        self.assertEqual(got.session_id, a.session_id)             # same session resumed
        self.assertEqual(sorted(r.pool.leased_to(a.id)), sorted(got.workspaces))
        last = calls(self.calls)[-1]
        self.assertTrue(last['resume'])
        self.assertIn('Repository extra was added to this task', last['prompt'])
        self.assertIn(got.workspaces[1], last['prompt'])
        mark = json.loads(r.store.mark(a.agent, a.task_id, f'repo_admission:{a.id}:extra')[0])
        self.assertEqual((mark['phase'], mark['path']), ('done', got.workspaces[1]))
        self.assertFalse(r.store.mark(a.agent, a.task_id, r.ADMISSION_NOTICE)[0])   # told once
        self.assertEqual([json.loads(d)['repo'] for _, k, d in r.store.events(a.id)
                          if k == 'repo_admitted_on_resume'], ['extra'])

    def test_checkpointed_attempt_gets_the_added_repo_after_restore(self):
        r, (a,) = self.parked()
        source = list(a.workspaces)
        (Path(source[0]) / 'README').write_text('edit before the wait\n')
        r._suspend_waiting(r.store.get(a.id), requested=True)   # the WAIT released its worktree
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.assertEqual({x['repo']: x['phase'] for x in r.pool._checkpoint_rows(a.id)}, {'app': 'released'})
        # the operator's request is refused for exactly this state: the reason the lane asked again and again
        self.assertTrue(admission.journal_unsafe(r.pool, r.store, r.store.get(a.id), 'extra'))
        got = self.wake(r, a)
        ev = [json.loads(d) for _, k, d in r.store.events(a.id) if k == 'restore_session']
        self.assertEqual([(e['intent'], e['reason'], e['workspaces']) for e in ev],
                         [('resume', 'workspace_restore_same_path', 1)])   # verdict on the journaled set
        self.assertEqual(got.workspaces[:1], source)
        self.assertEqual(len(got.workspaces), 2)
        self.assertTrue(self.extra_slot(got.workspaces[1]))
        self.assertEqual(got.session_id, a.session_id)
        self.assertEqual((Path(source[0]) / 'README').read_text(), 'edit before the wait\n')
        self.assertEqual({x['repo']: x['phase'] for x in r.pool._checkpoint_rows(a.id)}, {'app': 'active'})
        last = calls(self.calls)[-1]
        self.assertTrue(last['resume'])
        self.assertIn('Repository extra was added to this task', last['prompt'])
        # the grown inventory survives the next WAIT: both repositories are journaled and restored
        r._suspend_waiting(r.store.get(a.id), requested=True)
        self.assertEqual(sorted(x['repo'] for x in r.pool._checkpoint_rows(a.id)), ['app', 'extra'])

    def test_repo_outside_lane_repos_is_not_added(self):
        r, (a,) = self.parked()
        app = [s for s in self.agent.repos if s.name == 'app']
        self.assertIn('extra', r.pool.repos)                       # registered in the pool, not granted
        with patch.object(type(r), 'lane_repos', new_callable=PropertyMock, return_value=app):
            got = self.wake(r, a)
        self.assertEqual(got.workspaces, a.workspaces)
        self.assertEqual(r.pool.leased_to(a.id), a.workspaces)
        self.assertNotIn('was added to this task', calls(self.calls)[-1]['prompt'])

    def test_lease_outside_inventory_without_intent_adds_nothing(self):
        r, (a,) = self.parked()
        stray = self.root / 'stray'
        r.pool._set(stray, 'extra', 'leased', a.id)                # not ours to adopt: no admission intent
        self.assertEqual(admission.resume_repositories(r, r.store.get(a.id)), [])
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)
        self.assertEqual(sorted(r.pool.leased_to(a.id)), sorted(a.workspaces + [str(stray)]))

    def test_crash_between_lease_and_commit_is_adopted_on_next_resume(self):
        r, (a,) = self.parked()
        with patch.object(r.store, 'update_with_marks', side_effect=RuntimeError('crash')):
            with self.assertRaises(RuntimeError):
                admission.resume_repositories(r, r.store.get(a.id))
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)            # leased, not yet in the inventory
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)
        added = admission.resume_repositories(r, r.store.get(a.id))
        self.assertEqual(len(added), 1)
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces + added)
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)            # adopted, no second lease

    def test_full_pool_skips_the_repo_and_resumes(self):
        self.agent.repos[-1] = replace(self.extra, max_slots=0)
        r, (a,) = self.parked()
        got = self.wake(r, a)
        self.assertEqual(got.workspaces, a.workspaces)
        self.assertTrue(calls(self.calls)[-1]['resume'])
        self.assertNotIn('extra', [Path(p).parent.name for p in r.pool.leased_to(a.id)])

    def test_operator_request_after_auto_admission_is_idempotent(self):
        r, (a,) = self.parked()
        added = admission.resume_repositories(r, r.store.get(a.id))
        self.assertEqual(len(added), 1)
        r.store.mark(a.agent, a.task_id, r.ADMISSION_NOTICE, '')
        _, status = self.ask(r, r.store.get(a.id))
        self.assertEqual(status, 'admitted')                       # same journal key: nothing leased twice
        self.assertEqual(len(r.pool.leased_to(a.id)), 2)
