"""A stopped writer may preserve a clean withdrawn lease without regaining its grant."""
import json
import os
import shutil
import subprocess
import sys
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from fakes import FUTURE_AT, FakeMesh, task, wait_time, write_replies
from mesh_runner import repo_access
from mesh_runner.checkpoint import fingerprint
from mesh_runner.lane_write_policy import BoundarySettings
from mesh_runner.revoked_lease_capture import separate_for_resume
from mesh_runner.workspace import WorkspaceError, RepoSpec, git
import test_ownership_legacy_revocation as legacy
import test_ownership_workspace_return as ownership
from test_runner import Bench
from test_workspace import make_repo


class LiveRevocation(Bench):
    write_config = legacy.LegacyRevocation.write_config
    give_back = ownership.OwnershipWorkspaceReturn.give_back

    def live(self, *, write_boundary=False):
        if write_boundary:
            root = self.root.resolve()
            state = self.cfg.state_dir = root / 'state'
            state.mkdir()
            self.cfg.workspace_pool_root = root / 'pool'
            self.cfg.workspace_pool_root.mkdir()
            launch = root / 'launch-input'
            launch.write_text('fixture')
            self.cfg.config_path = str(launch)
            self.cfg.lane_write_boundary = BoundarySettings((), state / 'tmux', state / 'operator')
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

    @unittest.skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_withdrawn_lease_capture_git_is_confined_without_a_lane_tick(self):
        r, _, attempt, _, side = self.live(write_boundary=True)
        side_before = fingerprint(side)
        root = self.root.resolve()
        witness = self.cfg.state_dir / 'private-plan'
        witness.write_text('supervisor')
        log = root / 'git-log'
        fixture_bin = root / 'bin'
        fixture_bin.mkdir()
        fixture_git = fixture_bin / 'git'
        fixture_git.write_text(
            '#!/bin/sh\n'
            'if echo fixture > "$FIXTURE_PRIVATE"; then result=allowed; else result=denied; fi\n'
            'printf "%s %s %s\\n" "$2" "$3" "$result" >> "$FIXTURE_LOG"\n'
            'exec "$FIXTURE_GIT" "$@"\n'
        )
        fixture_git.chmod(0o755)
        real_git = (subprocess.check_output(["xcrun", "--find", "git"], text=True).strip()
                    if sys.platform == "darwin" else (shutil.which("git") or "git"))
        env = dict(os.environ, PATH=f"{fixture_bin}:{os.defpath}", FIXTURE_PRIVATE=str(witness),
                   FIXTURE_LOG=str(log), FIXTURE_GIT=real_git)
        subprocess.run(["git", "-C", str(side), "rev-parse", "HEAD"], env=env, check=True,
                       stdout=subprocess.DEVNULL)
        self.assertIn("rev-parse allowed", log.read_text())
        witness.write_text("supervisor")
        log.write_text("")
        r.pool.env = env

        with patch.dict(os.environ, env):
            r._suspend_workspaces(attempt, 'ownership')

        observations = log.read_text()
        self.assertIn(f"{side} ls-files denied", observations)
        self.assertNotIn(" allowed", observations)
        self.assertEqual(witness.read_text(), "supervisor")
        witness.write_text("supervisor still writes")
        row = next(row for row in r.pool._checkpoint_rows(attempt.id) if row['repo'] == 'side')
        self.assertEqual(row['phase'], 'released')
        self.assertEqual(r.pool._checkpoints().read(Path(row['checkpoint']))['fingerprint'], side_before)
        self.assertEqual(fingerprint(side), side_before)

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

    def test_ready_attempt_resumes_with_original_work_after_capture(self):
        r, original, a, app, side = self.live()
        app_before, side_before = fingerprint(app), fingerprint(side)
        r._suspend_workspaces(a, 'ready')
        checkpoint = next(row for row in r.pool._checkpoint_rows(a.id) if row['repo'] == 'side')
        manifest = Path(checkpoint['checkpoint']) / 'manifest.json'
        saved = manifest.read_bytes()
        r = self.runner(r.mesh)
        r.refresh_me()
        r._resume_one_ordinary(r.store.get(a.id))
        self.settle_all(r)
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.turns), ('waiting', 2))
        self.assertEqual(len(resumed.workspaces), 1)
        self.assertEqual(fingerprint(Path(resumed.workspaces[0])), app_before)
        self.assertEqual(fingerprint(side), side_before)
        self.assertEqual(manifest.read_bytes(), saved)
        self.assertEqual({row['repo']: row['phase'] for row in r.pool._checkpoint_rows(a.id, include_archived=True)},
                         {'app': 'active', 'side': 'detached'})
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        r.tick()
        returned = self.give_back(r, original)
        self.assertEqual(fingerprint(Path(returned.workspaces[0])), app_before)
        self.assertEqual(manifest.read_bytes(), saved)

    def published_side(self, side):
        (side / 'README').write_text('published branch\n')
        git(side, 'commit', '-qam', 'published side branch')
        head = git(side, 'rev-parse', 'HEAD')
        published = git(side, 'commit-tree', 'HEAD^{tree}', '-p', head, '-m', 'published successor')
        git(side, 'update-ref', 'refs/remotes/origin/other', published)
        self.assertNotEqual(head, git(side, 'rev-parse', 'origin/main'))
        return head, published

    def test_ready_resume_preserves_published_withdrawn_checkout(self):
        r, _, a, app, side = self.live()
        head, published = self.published_side(side)
        before = fingerprint(app), fingerprint(side)
        neighbor_task = task(62, cat='in_progress')
        r.mesh.tasks[neighbor_task['id']] = neighbor_task
        neighbor = r.store.create(self.agent.name, neighbor_task['id'], self.agent.harness)
        neighboring_path = r.pool.lease(neighbor.id, 'app')
        (neighboring_path / 'README').write_text('other attempt\n')
        r.store.update(neighbor, state='waiting', workspaces=[str(neighboring_path)],
                       wait={'kind': 'time', 'until': FUTURE_AT})
        neighboring_inventory = fingerprint(neighboring_path)
        neighboring_lease = next(row for row in r.pool.rows() if row['path'] == str(neighboring_path))

        r.tick()
        self.settle_all(r)

        current = r.store.get(a.id)
        self.assertEqual((current.state, current.turns), ('waiting', 2))
        restored, = current.workspaces
        self.assertEqual((fingerprint(Path(restored)), fingerprint(side)), before)
        rows = r.pool._checkpoint_rows(a.id, include_archived=True)
        row = next(row for row in rows if row['repo'] == 'side')
        self.assertEqual((row['phase'], row['target']), ('detached', a.id))
        checkpoint = Path(row['checkpoint'])
        self.assertEqual(r.pool._checkpoints().read(checkpoint)['fingerprint']['head'], head)
        r.pool._checkpoints().preflight(checkpoint)
        self.assertEqual(git(side, 'rev-parse', 'refs/remotes/origin/other'), published)
        self.assertEqual(git(side, 'rev-parse', f'refs/runner-checkpoint-bases/{checkpoint.name}'), head)
        self.assertEqual(next(row['state'] for row in r.pool.rows() if row['path'] == str(side)), 'held')
        self.assertNotIn('side', r.pool.repos)
        self.assertEqual(fingerprint(neighboring_path), neighboring_inventory)
        self.assertIn(neighboring_lease, r.pool.rows())

    def test_ready_resume_retains_checkout_without_published_ref(self):
        r, _, a, app, side = self.live()
        head, published = self.published_side(side)
        git(side, 'update-ref', '-d', 'refs/remotes/origin/other')
        git(side, 'update-ref', 'refs/heads/only-local', published)
        git(side, 'symbolic-ref', 'refs/remotes/origin/local-alias', 'refs/heads/only-local')
        self.assertEqual(git(side, 'rev-parse', 'HEAD'), head)
        before = fingerprint(app), fingerprint(side), r.pool.rows()
        with self.assertRaisesRegex(WorkspaceError, 'snapshot cleanliness unproven'):
            r._resume_one_ordinary(a)
        self.assertEqual((fingerprint(app), fingerprint(side), r.pool.rows()), before)
        self.assertEqual(r.pool._checkpoint_rows(a.id), [])

    def test_ready_attempt_refuses_a_requirement_added_after_capture(self):
        r, original, a, _, _ = self.live()
        r._suspend_workspaces(a, 'ready')
        before = r.pool._checkpoint_rows(a.id)
        r.mesh.links = {original['id']: [{'link_type': 'mr', 'status': 'open',
                                         'url': 'https://git.example/group/side/-/merge_requests/1'}]}
        with self.assertRaisesRegex(WorkspaceError, 'side: required by a live VCS link'):
            r._resume_one_ordinary(r.store.get(a.id))
        self.assertEqual(r.pool._checkpoint_rows(a.id), before)
        self.assertEqual(r.store.get(a.id).workspaces, a.workspaces)

    def restart_after_separation(self):
        r, original, a, app, side = self.live()
        app_before, side_before = fingerprint(app), fingerprint(side)
        r._suspend_workspaces(a, 'ready')
        separate_for_resume(r, a)
        rows = r.pool._checkpoint_rows(a.id, include_archived=True)
        self.assertEqual({row['repo']: row['phase'] for row in rows},
                         {'app': 'released', 'side': 'detached'})
        manifest = Path(next(row['checkpoint'] for row in rows if row['repo'] == 'side')) / 'manifest.json'
        r = self.runner(r.mesh)
        r.refresh_me()
        return r, original, r.store.get(a.id), manifest, app_before, side, side_before

    def assert_resume_refused_after_separation(self, r, a, reason):
        before = r.pool._checkpoint_rows(a.id, include_archived=True)
        workspaces = list(a.workspaces)
        with self.assertRaisesRegex(WorkspaceError, reason):
            r._resume_one_ordinary(a)
        held = r.store.get(a.id)
        self.assertEqual((held.state, held.turns, held.pid), ('ready', 1, 0))
        self.assertEqual(held.workspaces, workspaces)
        self.assertEqual(r.pool._checkpoint_rows(a.id, include_archived=True), before)
        self.assertEqual(r.pool.leased_to(a.id), [])

    def test_resume_after_separation_refuses_new_required_link(self):
        r, original, a, *_ = self.restart_after_separation()
        r.mesh.links = {original['id']: [{'link_type': 'mr', 'status': 'open',
                                         'url': 'https://git.example/group/side/-/merge_requests/1'}]}
        self.assert_resume_refused_after_separation(r, a, 'side: required by a live VCS link')

    def test_resume_after_separation_refuses_incomplete_vcs_links(self):
        r, _, a, *_ = self.restart_after_separation()
        r.mesh.vcs_links_for_checkout = lambda _task_id: ([], False)
        self.assert_resume_refused_after_separation(r, a, 'side:.*VCS.*incomplete')

    def test_resume_after_separation_refuses_missing_manifest(self):
        r, _, a, manifest, *_ = self.restart_after_separation()
        manifest.rename(manifest.with_name('manifest.saved'))
        self.assert_resume_refused_after_separation(r, a, 'side:.*snapshot')

    def test_resume_after_separation_refuses_changed_manifest_digest(self):
        r, _, a, manifest, *_ = self.restart_after_separation()
        manifest.write_bytes(manifest.read_bytes() + b'\n')
        self.assert_resume_refused_after_separation(r, a, 'side:.*snapshot.*digest')

    def test_resume_after_separation_refuses_missing_archive_journal(self):
        r, _, a, *_ = self.restart_after_separation()
        r.store.db.execute('DELETE FROM workspace_checkpoints WHERE owner=? AND attempt=? AND repo=?',
                           (r.pool.owner, a.id, 'side'))
        self.assert_resume_refused_after_separation(r, a, 'side: archive receipt differs')

    def test_resume_after_separation_refuses_changed_admission(self):
        r, _, a, *_ = self.restart_after_separation()
        previous = r.mesh.me()
        # mock: Mesh publishes a different grant before the resume validates the archive.
        r.mesh.me = lambda: {**previous, 'repository_access': {'revision': 1, 'repositories': []}}
        self.assert_resume_refused_after_separation(r, a, 'side:.*admission changed')

    def test_resume_after_separation_restores_original_work_once(self):
        r, _, a, manifest, app_before, side, side_before = self.restart_after_separation()
        saved = manifest.read_bytes()
        r._resume_one_ordinary(a)
        self.settle_all(r)
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.turns), ('waiting', 2))
        self.assertEqual([fingerprint(Path(path)) for path in resumed.workspaces], [app_before])
        self.assertEqual(fingerprint(side), side_before)
        self.assertEqual(manifest.read_bytes(), saved)
        self.assertEqual([kind for _, kind, _ in r.store.events(a.id)].count('withdrawn_lease_detached'), 1)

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
