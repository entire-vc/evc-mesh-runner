"""A revoked repository never enters the legacy pool through a checkpoint return."""
import json
from dataclasses import replace
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from mesh_runner import __version__, prestart_hold, repo_access, runner as rmod
from mesh_runner.checkpoint import fingerprint, manifest_digest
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

    def revoke(self, *, dirty=False, advance_base=False):
        side = self.root / 'side'
        side.mkdir()
        base = make_repo(side)
        self.agent.repos.append(RepoSpec('side', base))
        r, task, previous, *_ = self.departed(dirty=True)
        if dirty or advance_base:
            previous = self.give_back(r, task, live=True)
            if dirty:
                path = next(Path(p) for p in previous.workspaces if Path(p).parent.name == 'side')
                (path / 'README').write_text('local edit\n')
            if advance_base:
                (base / 'README').write_text('new upstream revision\n')
                git(base, 'commit', '-qam', 'advance main')
                git(base, 'push', '-q', 'origin', 'HEAD:main')
            r.mesh.tasks[task['id']]['assignee_id'] = 'agent-lead'
            self.finish_turn(r)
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
        app = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'app')
        manifest = r.pool._checkpoints().read(Path(app['checkpoint']))
        self.assertEqual(git(path, 'rev-parse', 'HEAD'), manifest['fingerprint']['head'])
        self.assertEqual((path / 'README').read_text(), self.expected_tree)
        self.assertEqual(self.snapshots(r, previous), before)
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})
        self.assertNotIn('side', r.pool.repos)

    def test_return_detaches_clean_slim_snapshot_behind_base(self):
        r, task, previous = self.revoke(advance_base=True)
        rows = r.pool._checkpoint_rows(previous.id)
        side = next(row for row in rows if row['repo'] == 'side')
        manifest = r.pool._checkpoints().read(Path(side['checkpoint']))
        base = manifest['base_sha']
        self.assertNotEqual(manifest['fingerprint']['head'], base)
        git(self.side.base, 'merge-base', '--is-ancestor', manifest['fingerprint']['head'], base)
        self.assertEqual(manifest['bundle'], {'mode': 'none', 'base': base, 'has_head': False})
        self.assertEqual(manifest['stored_bytes'], 0)
        self.assertEqual(manifest['delta'], {'files': [], 'deleted': [], 'dirs': []})
        before = self.snapshots(r, previous)

        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        self.assertEqual([Path(p).parent.name for p in returned.workspaces], ['app'])
        self.assertEqual(self.snapshots(r, previous), before)
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})
        self.assertNotIn('side', r.pool.repos)

    def test_slim_bundle_claim_cannot_detach_an_unrelated_head(self):
        r, task, previous = self.revoke(advance_base=True)
        side = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'side')
        path = Path(side['checkpoint']) / 'manifest.json'
        manifest = json.loads(path.read_text())
        original_head = manifest['fingerprint']['head']
        tree = git(self.side.base, 'rev-parse', f'{original_head}^{{tree}}')
        # A separate root with the same tree passes byte preflight but fails the graph proof.
        manifest['fingerprint']['head'] = git(self.side.base, 'commit-tree', tree, '-m', 'unrelated root')
        path.write_text(json.dumps(manifest))
        r.pool._checkpoints().preflight(path.parent)

        before = self.snapshots(r, previous)
        self.assert_hold(r, task, previous, 'side: snapshot cleanliness unproven')
        self.assertEqual(self.snapshots(r, previous), before)

    def test_return_detaches_released_empty_slim_snapshot_without_source(self):
        r, task, previous = self.revoke(advance_base=True)
        side = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'side')
        source = Path(side['source'])
        manifest = r.pool._checkpoints().read(Path(side['checkpoint']))
        self.assertEqual(side['phase'], 'released')
        self.assertIs(manifest['bundle']['has_head'], False)
        self.assertEqual(manifest['delta'], {'files': [], 'deleted': [], 'dirs': []})
        git(self.side.base, 'worktree', 'unlock', str(source))
        git(self.side.base, 'worktree', 'remove', str(source))
        self.assertFalse(source.exists())
        self.assertNotIn('side', {spec.name for spec in r.lane_repos})
        before = self.snapshots(r, previous)

        later = r.store.create(self.agent.name, task['id'], self.agent.harness)
        rows = r._ownership_checkpoints(later, task)
        self.assertEqual([row['repo'] for row in rows], ['app'])
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})
        # A restart after the handover commit must be able to replay the stored transition.
        r = self.runner(r.mesh)
        r.refresh_me()
        self.assertEqual(r._ownership_checkpoints(later, task), rows)
        paths, _ = r.pool.restore(later.id, expected_repos={'app'})
        path, = map(Path, paths)
        self.assertEqual(path.parent.name, 'app')
        self.assertEqual((path / 'README').read_text(), self.expected_tree)
        self.assertEqual(self.snapshots(r, previous), before)
        self.assertFalse(source.exists())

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

    def test_incomplete_vcs_links_keep_ownership(self):
        r, task, previous = self.revoke()
        r.mesh.vcs_links_for_checkout = lambda _task_id: ([], False)
        self.assert_hold(r, task, previous, 'side:.*VCS.*incomplete')

    def test_return_wakes_when_withdrawn_snapshot_stops_being_required(self):
        r, task, previous = self.revoke()
        task_id = task['id']
        link = {'link_type': 'mr', 'status': 'open',
                'url': 'https://git.example/group/side/-/merge_requests/1'}
        r.mesh.links = {task_id: [link]}
        before = self.snapshots(r, previous)
        clock = [1000.0]
        with patch.object(rmod.time, 'monotonic', side_effect=lambda: clock[0]):
            r.tick()
            self.assertEqual([(a.state, a.turns) for a in r.store.on_task(task_id) if a.id != previous.id],
                             [('aborted', 0)])
            self.assertEqual(self.snapshots(r, previous), before)
            r.mesh.links[task_id] = [{**link, 'status': 'closed'}]
            clock[0] += rmod.GATE_HOLD_SECONDS + 1
            r.tick()
        self.settle_all(r)
        self.assertCountEqual([(a.state, a.turns) for a in r.store.on_task(task_id) if a.id != previous.id],
                              [('aborted', 0), ('waiting', 1)])
        self.assertEqual(self.snapshots(r, previous), before)

    def test_return_wakes_when_legacy_remote_binding_is_repaired(self):
        r, task, previous = self.revoke()
        task_id = task['id']
        app = self.agent.repos[0].base
        remote = git(app, 'remote', 'get-url', 'origin')
        git(app, 'remote', 'set-url', 'origin', git(self.side.base, 'remote', 'get-url', 'origin'))
        rows = r.pool._checkpoint_rows(previous.id)
        app_row = next(row for row in rows if row['repo'] == 'app')
        expected = r.pool._checkpoints().read(Path(app_row['checkpoint']))['fingerprint']
        before = self.snapshots(r, previous)

        clock = [1000.0]
        with patch.object(rmod.time, 'monotonic', side_effect=lambda: clock[0]):
            r.tick()
            self.assertEqual([(a.state, a.turns) for a in r.store.on_task(task_id) if a.id != previous.id],
                             [('aborted', 0)])
            self.assertEqual(r.pool._checkpoint_rows(previous.id), rows)
            git(app, 'remote', 'set-url', 'origin', remote)
            clock[0] += rmod.GATE_HOLD_SECONDS + 1
            r.tick()

        self.settle_all(r)
        attempts = [a for a in r.store.on_task(task_id) if a.id != previous.id]
        self.assertCountEqual([(a.state, a.turns) for a in attempts], [('aborted', 0), ('waiting', 1)])
        returned = next(a for a in attempts if a.state == 'waiting')
        path, = map(Path, returned.workspaces)
        self.assertEqual(path.parent.name, 'app')
        self.assertEqual(fingerprint(path), expected)
        self.assertEqual(self.snapshots(r, previous), before)
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})
        self.assertNotIn('side', r.pool.repos)

    def test_return_wakes_a_persisted_legacy_admission_refusal(self):
        r, task, previous = self.revoke()
        _, note = r._ownership_checkpoint_note(task['id'], task)
        snapshots = [
            [row[k] for k in ('repo', 'source', 'checkpoint', 'phase', 'target')]
            + [manifest_digest(Path(row['checkpoint']))]
            for row in r.pool._checkpoint_rows(previous.id)
        ]
        binding = [note[k] for k in ('attempt', 'task', 'lane')] + [sorted(note['workspaces'])]
        # Installed releases without legacy separation used this version for the refusal.
        old_version = prestart_hold.digest([binding, sorted(previous.workspaces), snapshots, ['app']])
        r.prestart._save(task['id'], 'work', {
            'reason': 'ownership checkpoint: repository no longer admitted',
            'kind': 'ownership', 'check_links': False, 'runner_release': __version__, 'version': old_version,
        })
        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})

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

    def test_missing_source_worktree_keeps_dirty_slim_snapshot(self):
        r, task, previous = self.revoke(dirty=True, advance_base=True)
        row = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'side')
        manifest = r.pool._checkpoints().read(Path(row['checkpoint']))
        self.assertIs(manifest['bundle']['has_head'], False)
        self.assertTrue(manifest['delta']['files'])
        before = self.snapshots(r, previous)
        Path(row['source']).rename(self.root / 'removed-side-worktree')
        self.assert_hold(r, task, previous, 'side: source clone binding unavailable; recover the original')
        self.assertEqual(self.snapshots(r, previous), before)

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
