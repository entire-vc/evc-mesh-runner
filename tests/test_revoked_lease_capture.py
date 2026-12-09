"""A stopped writer may preserve a clean withdrawn lease without regaining its grant."""
import json
from dataclasses import replace
from pathlib import Path

from fakes import FakeMesh, task, wait_time, write_replies
from mesh_runner import repo_access
from mesh_runner.checkpoint import fingerprint
from mesh_runner.workspace import WorkspaceError, RepoSpec, git
import test_ownership_legacy_revocation as legacy
import test_ownership_workspace_return as ownership
from test_runner import Bench
from test_workspace import make_repo


class LiveRevocation(Bench):
    write_config = legacy.LegacyRevocation.write_config
    give_back = ownership.OwnershipWorkspaceReturn.give_back

    def live(self):
        side_root = self.root / 'side'
        side_root.mkdir()
        self.agent.repos.append(RepoSpec('side', make_repo(side_root)))
        original = task(61)
        write_replies(self.replies, {original['id'][:8]: wait_time(why='external fixture event')})
        r = self.runner(FakeMesh([original]))
        r.refresh_me()
        a = r.store.create(self.agent.name, original['id'], self.agent.harness)
        paths = [r.pool.lease(a.id, name) for name in ('app', 'side')]
        r.store.update(a, state='ready', turns=1, workspaces=[str(p) for p in paths])
        app, side = paths
        git(app, 'checkout', '-qb', 'builder/preserved')
        (app / 'README').write_text('local commit\n')
        git(app, 'commit', '-qam', 'local work')
        (app / 'README').write_text('staged\n')
        git(app, 'add', 'README')
        (app / 'README').write_text('unstaged\n')
        (app / 'untracked').write_text('untracked\n')
        old = self.agent.repos[1]
        remote = 'https://git.example/group/side.git'
        git(old.base, 'remote', 'set-url', 'origin', remote)
        self.side = replace(old, project=repo_access.identity('gitlab', 'git.example', 'group/side'),
                            fetch_url_overrides=(('origin', remote),))
        self.cfg.host_repositories = [self.side]
        self.agent.repos = self.agent.repos[:1]
        self.write_config()
        r = self.runner(r.mesh)
        r.refresh_me()
        return r, original, r.store.get(a.id), app, side

    def test_clean_live_lease_is_snapshotted_then_author_returns_with_original_work(self):
        r, original, a, app, side = self.live()
        app_before, side_before = fingerprint(app), fingerprint(side)
        r._suspend_workspaces(a, 'ownership')
        rows = r.pool._checkpoint_rows(a.id)
        self.assertEqual({row['repo']: row['phase'] for row in rows},
                         {'app': 'released', 'side': 'released'})
        cp = Path(next(row['checkpoint'] for row in rows if row['repo'] == 'side'))
        before_bytes = (cp / 'manifest.json').read_bytes()
        self.assertEqual(fingerprint(side), side_before)
        self.assertEqual(r.pool.leased_to(a.id), [])
        held = next(row for row in r.pool.rows() if row['path'] == str(side))
        self.assertEqual(held['state'], 'held')
        self.assertNotIn('side', r.pool.repos)
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        r.tick()
        self.assertEqual(r.store.get(a.id).state, 'completed')
        returned = self.give_back(r, original)
        self.assertEqual(returned.state, 'waiting')
        self.assertEqual(len(returned.workspaces), 1)
        self.assertEqual(fingerprint(Path(returned.workspaces[0])), app_before)
        self.assertEqual((cp / 'manifest.json').read_bytes(), before_bytes)
        self.assertEqual(next(row['phase'] for row in r.pool._checkpoint_rows(a.id)
                              if row['repo'] == 'side'), 'detached')

    def assert_retained(self, r, a, why):
        before = {p: fingerprint(Path(p)) for p in a.workspaces}
        leases = r.pool.rows()
        rows = r.pool._checkpoint_rows(a.id)
        with self.assertRaisesRegex(WorkspaceError, why):
            r._suspend_workspaces(a, 'ownership')
        self.assertEqual(r.pool.rows(), leases)
        self.assertEqual(r.pool._checkpoint_rows(a.id), rows)
        self.assertEqual({p: fingerprint(Path(p)) for p in a.workspaces}, before)

    def test_dirty_live_lease_keeps_every_lease(self):
        r, _, a, _, side = self.live()
        (side / 'README').write_text('work\n')
        self.assert_retained(r, a, 'side:.*clean|side:.*work')

    def test_local_commit_keeps_every_lease(self):
        r, _, a, _, side = self.live()
        (side / 'README').write_text('local commit\n')
        git(side, 'commit', '-qam', 'unpublished')
        self.assert_retained(r, a, 'side:.*clean|side:.*work')

    def test_required_live_lease_keeps_every_lease(self):
        r, original, a, *_ = self.live()
        r.mesh.links = {original['id']: [{'link_type': 'mr', 'status': 'open',
                                        'url': 'https://git.example/group/side/-/merge_requests/1'}]}
        self.assert_retained(r, a, 'side:.*required')

    def test_configuration_change_keeps_every_lease(self):
        r, _, a, *_ = self.live()
        self.write_config(remote='https://git.example/group/different.git')
        self.assert_retained(r, a, 'side:.*config changed')

    def test_concurrent_explicit_admission_keeps_every_lease(self):
        r, _, a, *_ = self.live()
        original_me = r.mesh.me
        count = 0
        # mock: external Mesh HTTP boundary changes the grant during capture validation.
        def me():
            nonlocal count
            count += 1
            result = original_me()
            return result if count == 1 else {**result, 'repository_access':
                                               {'revision': 1, 'repositories': []}}
        r.mesh.me = me
        self.assert_retained(r, a, 'side:.*admission changed')

    def test_missing_canonical_inventory_keeps_every_lease(self):
        r, _, a, *_ = self.live()
        self.cfg.host_repositories = []
        self.assert_retained(r, a, 'side:.*binding')

    def test_retry_uses_the_same_snapshot_after_commit_refusal(self):
        r, _, a, _, side = self.live()
        original_me = r.mesh.me
        count = 0
        # mock: external Mesh HTTP boundary refuses the last proof after bytes were captured.
        def me():
            nonlocal count
            count += 1
            return original_me() if count == 1 else {**original_me(), 'repository_access':
                                                     {'revision': 1, 'repositories': []}}
        r.mesh.me = me
        self.assert_retained(r, a, 'side:.*admission changed')
        root = r.pool._checkpoints().root
        snapshots = {p.name: (p / 'manifest.json').read_bytes() for p in root.iterdir()
                     if (p / 'manifest.json').exists()}
        self.assertEqual(len(snapshots), 1)
        r.mesh.me = original_me
        r._suspend_workspaces(a, 'ownership')
        row = next(row for row in r.pool._checkpoint_rows(a.id) if row['repo'] == 'side')
        cp = Path(row['checkpoint'])
        self.assertEqual((cp / 'manifest.json').read_bytes(), snapshots[cp.name])
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.assertNotIn('side', r.pool.repos)
