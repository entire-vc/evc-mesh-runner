"""A revoked repository never enters the legacy pool through a checkpoint return."""
import json
from dataclasses import replace
from pathlib import Path
from unittest import TestCase

from mesh_runner import repo_access
from mesh_runner.checkpoint import fingerprint
from mesh_runner.workspace import CheckpointSuspendError, InventoryError, RepoSpec, git
import test_ownership_pool_alias as aliases
from test_runner import Bench
from test_workspace import make_repo
import test_workspace as workspace_fixture


class LegacyRevocation(Bench):
    departed = aliases.OwnershipPoolAlias.departed
    give_back = aliases.OwnershipPoolAlias.give_back
    snapshots = aliases.OwnershipPoolAlias.snapshots

    def write_config(self, remote='https://git.example/group/side.git'):
        q = json.dumps
        app = self.agent.repos[0]
        key = self.root / 'fixture-key'
        key.write_text('fixture-only')
        key.chmod(0o600)
        self.cfg.source = self.root / 'runner.toml'
        self.cfg.source.write_text(f'''[runner]
mesh_url = "http://mesh"
[[agents]]
name = "builder"
profile_dir = {q(str(self.agent.profile_dir))}
key_file = {q(str(key))}
[[agents.repos]]
name = "app"
base = {q(str(app.base))}
max_slots = {app.max_slots}
[[repositories]]
name = "side"
base = {q(str(self.side.base))}
max_slots = {self.side.max_slots}
provider = "gitlab"
host = "git.example"
project_path = "group/side"
fetch_url_overrides.origin = {q(remote)}
''')

    def revoke(self, *, dirty=False):
        side = self.root / 'side'
        side.mkdir()
        self.agent.repos.append(RepoSpec('side', make_repo(side)))
        r, task, previous, *_ = self.departed(dirty=True)
        if dirty:
            previous = self.give_back(r, task)
            path = next(Path(p) for p in previous.workspaces if Path(p).parent.name == 'side')
            (path / 'README').write_text('local edit\n')
            r.mesh.tasks[task['id']]['assignee_id'] = 'agent-lead'
            r.tick()
        side_spec = next(spec for spec in self.agent.repos if spec.name == 'side')
        remote = 'https://git.example/group/side.git'
        git(side_spec.base, 'remote', 'set-url', 'origin', remote)
        self.side = replace(side_spec, project=repo_access.identity('gitlab', 'git.example', 'group/side'),
                            fetch_url_overrides=(('origin', remote),))
        self.cfg.host_repositories = [self.side]
        self.agent.repos = [spec for spec in self.agent.repos if spec.name == 'app']
        self.write_config()
        r = self.runner(r.mesh)
        r.refresh_me()
        r.mesh.tasks[task['id']]['assignee_id'] = r.agent_id
        return r, task, r.store.get(previous.id)

    def test_return_preserves_local_origin_and_detaches_clean_snapshot(self):
        r, task, previous = self.revoke()
        before = self.snapshots(r, previous)
        self.assertIsNone(r.access.current)
        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        path, = [Path(p) for p in returned.workspaces]
        self.assertEqual(path.parent.name, 'app')
        self.assertEqual((path / 'README').read_text(), self.expected_tree)
        self.assertEqual(self.snapshots(r, previous), before)
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})
        self.assertNotIn('side', r.pool.repos)

    def assert_hold(self, r, task, previous, why):
        before = r.pool._checkpoint_rows(previous.id)
        later = r.store.create(self.agent.name, task['id'], self.agent.harness)
        with self.assertRaisesRegex(InventoryError, why):
            r._ownership_checkpoints(later, task)
        self.assertEqual(r.pool._checkpoint_rows(previous.id), before)
        self.assertEqual(r.pool._checkpoint_rows(later.id), [])
        self.assertEqual(r.pool.leased_to(later.id), [])

    def test_live_vcs_link_is_required(self):
        r, task, previous = self.revoke()
        r.mesh.links = {task['id']: [{'link_type': 'mr', 'status': 'open',
                                     'url': 'https://git.example/group/side/-/merge_requests/1'}]}
        self.assert_hold(r, task, previous, 'required by a live VCS link')

    def test_dirty_snapshot_keeps_ownership(self):
        r, task, previous = self.revoke(dirty=True)
        self.assert_hold(r, task, previous, 'snapshot cleanliness unproven')

    def test_missing_journal_keeps_ownership(self):
        r, task, previous = self.revoke()
        r.store.db.execute('DELETE FROM workspace_checkpoints WHERE attempt=? AND repo=?',
                           (previous.id, 'side'))
        self.assert_hold(r, task, previous, 'side: snapshot inventory incomplete')

    def test_missing_manifest_keeps_ownership(self):
        r, task, previous = self.revoke()
        row = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'side')
        (Path(row['checkpoint']) / 'manifest.json').unlink()
        self.assert_hold(r, task, previous, 'side:.*snapshot')

    def test_ambiguous_retained_identity_keeps_ownership(self):
        r, task, previous = self.revoke()
        git(self.agent.repos[0].base, 'remote', 'set-url', 'origin',
            'https://git.example/group/side.git')
        self.assert_hold(r, task, previous, 'side:.*unambiguous canonical')

    def test_config_drift_keeps_ownership(self):
        r, task, previous = self.revoke()
        self.write_config('https://git.example/group/different.git')
        self.assert_hold(r, task, previous, 'legacy repository config changed')

    def test_explicit_access_appearing_does_not_use_legacy(self):
        r, task, previous = self.revoke()
        original = r.mesh.me
        r.mesh.me = lambda: {**original(), 'repository_access': {'revision': 1, 'repositories': []}}
        self.assert_hold(r, task, previous, 'admission changed')


class RevokedLease(TestCase):
    def test_missing_lease_binding_leaves_work_and_journal_unchanged(self):
        fixture = workspace_fixture.Pool()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        pool = fixture.pool
        path = pool.lease('attempt', 'app')
        (path / 'README').write_text('local edit\n')
        before = fingerprint(path)
        leases = pool.rows()
        del pool.repos['app']
        with self.assertRaisesRegex(CheckpointSuspendError, 'app: repository no longer admitted; leases retained'):
            pool.suspend('attempt', {'workspaces': [str(path)]}, writer_stopped=True)
        self.assertEqual(pool.rows(), leases)
        self.assertEqual(pool._checkpoint_rows('attempt'), [])
        self.assertEqual(fingerprint(path), before)
