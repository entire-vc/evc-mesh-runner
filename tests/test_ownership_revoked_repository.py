"""A returned author retains admitted work after an ancillary grant is revoked."""
import json
import sqlite3
import threading
from pathlib import Path
from unittest.mock import patch

from mesh_runner import repo_access, runner as rmod
from mesh_runner.checkpoint import fingerprint
from mesh_runner.workspace import InventoryError, RepoSpec, git
import test_ownership_pool_alias as aliases
from test_runner import Bench
from test_workspace import make_repo


class RevokedRepositoryReturn(Bench):
    departed = aliases.OwnershipPoolAlias.departed
    migrate = aliases.OwnershipPoolAlias.migrate
    give_back = aliases.OwnershipPoolAlias.give_back
    snapshots = aliases.OwnershipPoolAlias.snapshots

    def revoked(self, side_work=None, full_wip=False):
        side = self.root / 'side'
        side.mkdir()
        self.agent.repos.append(RepoSpec('side', make_repo(side)))
        r, task, previous, holder, branch, head = self.departed(dirty=True)
        if side_work or full_wip:
            previous = self.give_back(r, task, live=True)
            for name in ('app', 'side'):
                path = next(Path(p) for p in previous.workspaces if Path(p).parent.name == name)
                if name == 'side' and side_work:
                    side_work(path)
                if name == 'app' and full_wip:
                    (path / 'README').write_text('staged work\n')
                    git(path, 'add', 'README')
                    (path / 'README').write_text('unstaged work\n')
                    (path / 'untracked').write_text('untracked work\n')
                    self.expected_fingerprint = fingerprint(path)
            r.mesh.tasks[task['id']]['assignee_id'] = 'agent-lead'
            self.finish_turn(r)
            self.assertEqual(r.store.get(previous.id).state, 'completed')
        spec = self.migrate(r, name='app')
        access = repo_access.Access(2, frozenset([spec.project]))
        # mock: external Mesh HTTP boundary, serving the actual revoked grant.
        original_me = r.mesh.me
        r.mesh.me = lambda: {**original_me(), 'repository_access': json.loads(access.to_json())}
        r.refresh_me()
        r.mesh.tasks[task['id']]['assignee_id'] = r.agent_id
        return r, task, previous, holder, branch, head

    def test_return_after_review_detaches_only_clean_ancillary_snapshot(self):
        r, task, previous, holder, branch, head = self.revoked()
        before = self.snapshots(r, previous)
        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        self.assertEqual(len(returned.workspaces), 1)
        path = Path(returned.workspaces[0])
        self.assertEqual(git(path, 'rev-parse', 'HEAD'), head)
        self.assertEqual(git(path, 'symbolic-ref', '--short', 'HEAD'), branch)
        self.assertEqual((path / 'README').read_text(), self.expected_tree)
        self.assertEqual(self.snapshots(r, previous), before)
        source = r.pool._checkpoint_rows(previous.id)
        self.assertEqual({row['repo']: row['phase'] for row in source},
                         {'app': 'transferred', 'side': 'detached'})
        self.assertEqual({row['repo'] for row in r.pool._checkpoint_rows(returned.id)}, {'app'})
        self.assertEqual({spec.name for spec in r.lane_repos}, {'app'})
        self.assertFalse(any('/side/' in p for p in r.pool.leased_paths(returned.id)))
        self.assertEqual(r.access.current.revision, 2)

    def test_incomplete_source_journal_is_a_refusal_under_explicit_admission(self):
        r, task, previous, *_ = self.revoked()
        r.store.db.execute('DELETE FROM workspace_checkpoints WHERE attempt=? AND repo=?',
                           (previous.id, 'side'))
        later = r.store.create('builder', task['id'], self.agent.harness)
        with self.assertRaisesRegex(InventoryError, 'side.*snapshot|snapshot.*side'):
            r._ownership_checkpoints(later, task)
        self.assertEqual(r.pool._checkpoint_rows(later.id), [])
        self.assertEqual(r.pool.leased_to(later.id), [])

    def assert_refused(self, r, task, previous, message):
        later = r.store.create('builder', task['id'], self.agent.harness)
        before = r.pool._checkpoint_rows(previous.id)
        snapshots = self.snapshots(r, previous)
        with self.assertRaisesRegex(InventoryError, message):
            r._ownership_checkpoints(later, task)
        self.assertEqual(r.pool._checkpoint_rows(previous.id), before)
        self.assertEqual(self.snapshots(r, previous), snapshots)
        self.assertEqual(r.pool._checkpoint_rows(later.id), [])
        self.assertEqual(r.pool.leased_to(later.id), [])
        self.assertIsNone(r.store.mark('builder', task['id'], f'ownership_handover:{previous.id}'))
        r.store.update(later, state='aborted')
        return later

    def test_all_retained_wip_survives_the_ordinary_return(self):
        r, task, previous, *_ = self.revoked(full_wip=True)
        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        self.assertEqual(fingerprint(Path(returned.workspaces[0])), self.expected_fingerprint)

    def test_live_vcs_link_makes_the_revoked_repository_required(self):
        r, task, previous, *_ = self.revoked()
        r.mesh.links = {task['id']: [{'link_type': 'pr', 'status': 'open',
                                     'url': 'http://' + '127.0.0.1/g/side/-/merge_requests/1'}]}
        self.assert_refused(r, task, previous, 'side.*required by a live VCS link')

    def test_only_snapshot_grants_and_vcs_requirements_wake_the_start(self):
        r, task, previous, *_ = self.revoked()
        task_id = task['id']
        side_link = {'link_type': 'pr', 'status': 'open',
                     'url': 'http://127.0.0.1/g/side/-/merge_requests/1'}
        unrelated_link = {**side_link, 'url': 'http://127.0.0.1/g/unrelated/-/merge_requests/2'}
        r.mesh.links = {task_id: [side_link]}
        before = self.snapshots(r, previous)

        def attempts(runner):
            return [(a.state, a.pid, a.turns) for a in runner.store.on_task(task_id) if a.id != previous.id]

        clock = [1000.0]
        with patch.object(rmod.time, 'monotonic', side_effect=lambda: clock[0]):
            r.tick()
            self.assertEqual(attempts(r), [('aborted', 0, 0)])
            original_me = r.mesh.me
            unrelated = repo_access.identity('gitlab', '127.0.0.1', 'g/unrelated')
            grant = repo_access.Access(3, r.access.current.repositories | {unrelated})
            r.mesh.me = lambda: {**original_me(), 'repository_access': json.loads(grant.to_json())}
            r.mesh.links[task_id].append(unrelated_link)
            restarted = self.runner(r.mesh)
            restarted.tick()
            self.assertEqual(restarted.access.current, grant)
            self.assertEqual(attempts(restarted), [('aborted', 0, 0)])
            self.assertEqual(self.snapshots(restarted, previous), before)
            r.mesh.links[task_id] = [unrelated_link]
            clock[0] += rmod.GATE_HOLD_SECONDS + 1
            restarted.tick()
        self.settle_all(restarted)
        self.assertCountEqual([(state, turns) for state, _, turns in attempts(restarted)],
                              [('aborted', 0), ('waiting', 1)])
        self.assertEqual({row['repo']: row['phase'] for row in restarted.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'detached'})

    def test_readmitting_every_snapshot_wakes_even_with_a_malformed_unrelated_link(self):
        r, task, previous, *_ = self.revoked()
        task_id = task['id']
        r.mesh.links = {task_id: [{'link_type': 'pr', 'status': 'open',
                                   'url': 'http://127.0.0.1/g/side/-/merge_requests/1'}]}
        before = self.snapshots(r, previous)

        def attempts(runner):
            return [(a.state, a.pid, a.turns) for a in runner.store.on_task(task_id) if a.id != previous.id]

        r.tick()
        self.assertEqual(attempts(r), [('aborted', 0, 0)])
        r.mesh.links[task_id].append({'link_type': 'pr', 'status': 'open', 'url': 'unparseable'})
        restarted = self.runner(r.mesh)
        restarted.tick()
        self.assertEqual(attempts(restarted), [('aborted', 0, 0)])
        self.assertEqual(self.snapshots(restarted, previous), before)

        original_me = r.mesh.me
        grant = repo_access.Access(3, frozenset(spec.project for spec in self.cfg.host_repositories))
        r.mesh.me = lambda: {**original_me(), 'repository_access': json.loads(grant.to_json())}
        restored = self.runner(r.mesh)
        self.settle_all(restored)
        self.assertEqual(restored.access.current, grant)
        self.assertCountEqual([(state, turns) for state, _, turns in attempts(restored)],
                              [('aborted', 0), ('waiting', 1)])
        self.assertEqual(self.snapshots(restored, previous), before)
        self.assertEqual({row['repo']: row['phase'] for row in restored.pool._checkpoint_rows(previous.id)},
                         {'app': 'transferred', 'side': 'transferred'})

    def test_unstaged_snapshot_is_not_detached(self):
        r, task, previous, *_ = self.revoked(lambda path: (path / 'README').write_text('work\n'))
        self.assert_refused(r, task, previous, 'side.*cleanliness unproven')

    def test_staged_snapshot_is_not_detached(self):
        def staged(path):
            (path / 'README').write_text('work\n')
            git(path, 'add', 'README')
        r, task, previous, *_ = self.revoked(staged)
        self.assert_refused(r, task, previous, 'side.*cleanliness unproven')

    def test_untracked_snapshot_is_not_detached(self):
        r, task, previous, *_ = self.revoked(lambda path: (path / 'untracked').write_text('work\n'))
        self.assert_refused(r, task, previous, 'side.*cleanliness unproven')

    def test_local_commit_is_not_detached(self):
        def committed(path):
            (path / 'README').write_text('local commit\n')
            git(path, 'commit', '-qam', 'local work')
        r, task, previous, *_ = self.revoked(committed)
        self.assert_refused(r, task, previous, 'side.*cleanliness unproven')

    def test_missing_and_misbound_manifest_refuse_before_a_lease(self):
        r, task, previous, *_ = self.revoked()
        row = next(row for row in r.pool._checkpoint_rows(previous.id) if row['repo'] == 'side')
        path = Path(row['checkpoint']) / 'manifest.json'
        original = path.read_bytes()
        for field in ('task', 'attempt', 'repo', 'source', 'missing', 'status', 'head'):
            with self.subTest(field=field):
                manifest = json.loads(original)
                if field in ('task', 'attempt', 'repo'):
                    manifest['metadata'][field] = 'another'
                elif field == 'source':
                    manifest['source'] = 'another'
                elif field in ('status', 'head'):
                    manifest['fingerprint'].pop(field)
                if field == 'missing':
                    path.unlink()
                    later = r.store.create('builder', task['id'], self.agent.harness)
                    with self.assertRaisesRegex(InventoryError, 'side.*snapshot unreadable'):
                        r._ownership_checkpoints(later, task)
                    self.assertEqual(r.pool._checkpoint_rows(later.id), [])
                    r.store.update(later, state='aborted')
                else:
                    path.write_text(json.dumps(manifest))
                    self.assert_refused(r, task, previous, 'side|another')
                path.write_bytes(original)

    def test_ambiguous_snapshot_and_inventory_are_refused(self):
        from dataclasses import replace
        r, task, previous, *_ = self.revoked()
        spec = self.cfg.host_repositories[0]
        self.cfg.host_repositories.append(replace(spec, name='another'))
        r._apply_access()
        self.assert_refused(r, task, previous, 'ambiguous')
        self.cfg.host_repositories.pop()
        rows = r.pool._checkpoint_rows(previous.id)
        app = next(row for row in rows if row['repo'] == 'app')
        r.store.db.execute('UPDATE workspace_checkpoints SET checkpoint=? WHERE attempt=? AND repo=?',
                           (app['checkpoint'], previous.id, 'side'))
        self.assert_refused(r, task, previous, 'side.*snapshot repository binding differs')

    def test_changed_admission_inside_handover_rolls_back_the_whole_transition(self):
        r, task, previous, *_ = self.revoked()
        read = r.mesh.me
        changed = threading.Event()
        request = threading.Event()
        def revoke():
            request.wait(10)
            changed.set()
        worker = threading.Thread(target=revoke)
        worker.start()
        count = 0
        # mock: external Mesh HTTP boundary, a concurrent revoke before the final observation.
        def me():
            nonlocal count
            count += 1
            if count == 2:
                self.assertTrue(r.store.db.in_transaction)
                # Another Runner connection cannot alter the journal while proof is revalidated.
                contender = sqlite3.connect(r.store.path, timeout=0)
                try:
                    with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                        contender.execute('BEGIN IMMEDIATE')
                finally:
                    contender.close()
                request.set()
                self.assertTrue(changed.wait(10))
            answer = read()
            if changed.is_set():
                answer['repository_access'] = {'revision': 3, 'repositories': []}
            return answer
        r.mesh.me = me
        try:
            self.assert_refused(r, task, previous, 'side.*admission changed.*retry')
        finally:
            request.set()
            worker.join(10)
        self.assertEqual(count, 2)

    def test_interruption_rolls_back_and_restart_continues_the_same_transition(self):
        r, task, previous, *_ = self.revoked()
        later = r.store.create('builder', task['id'], self.agent.harness)
        original = r.pool._checkpoint_rows(previous.id)
        read = r.mesh.me
        count = 0
        # mock: external Mesh HTTP boundary, the process is interrupted on the last read.
        def interrupted():
            nonlocal count
            count += 1
            if count == 2:
                self.assertTrue(r.store.db.in_transaction)
                raise KeyboardInterrupt()
            return read()
        r.mesh.me = interrupted
        with self.assertRaises(KeyboardInterrupt):
            r._ownership_checkpoints(later, task)
        self.assertFalse(r.store.db.in_transaction)
        self.assertEqual(r.pool._checkpoint_rows(previous.id), original)
        self.assertEqual(r.pool._checkpoint_rows(later.id), [])
        r.mesh.me = read
        rows = r._ownership_checkpoints(later, task)
        receipt = r.store.mark('builder', task['id'], f'ownership_handover:{previous.id}')
        self.assertEqual({row['repo'] for row in rows}, {'app'})
        # Crash after commit and before restore: the persisted inventory and receipt drive replay.
        r = self.runner(r.mesh)
        r.refresh_me()
        self.assertEqual(r._ownership_checkpoints(later, task), rows)
        self.assertEqual(r.store.mark('builder', task['id'], f'ownership_handover:{previous.id}')[0], receipt[0])
        paths, _ = r.pool.restore(later.id, expected_repos={'app'})
        self.assertEqual((Path(paths[0]) / 'README').read_text(), self.expected_tree)
        self.assertFalse(any('/side/' in p for p in paths))

    def test_detached_generation_requires_its_bound_receipt_on_retry(self):
        r, task, previous, *_ = self.revoked()
        later = r.store.create('builder', task['id'], self.agent.harness)
        rows = r._ownership_checkpoints(later, task)
        key = f'ownership_handover:{previous.id}'
        saved = r.store.mark('builder', task['id'], key)[0]
        for value in ('', json.dumps({**json.loads(saved), 'previous': 'another'})):
            with self.subTest(value=value):
                r.store.mark('builder', task['id'], key, value)
                with self.assertRaisesRegex(InventoryError, 'receipt|transition differs'):
                    r._ownership_checkpoints(later, task)
                self.assertEqual(r.pool._checkpoint_rows(later.id), rows)
        r.store.mark('builder', task['id'], key, saved)
        self.assertEqual(r._ownership_checkpoints(later, task), rows)

    def test_concurrent_target_cannot_take_over_an_inflight_handover(self):
        r, task, previous, *_ = self.revoked()
        later = r.store.create('builder', task['id'], self.agent.harness)
        rows = r._ownership_checkpoints(later, task)
        with self.assertRaises(sqlite3.IntegrityError):
            r.store.create('builder', task['id'], self.agent.harness)
        self.assertEqual(r.pool._checkpoint_rows(later.id), rows)
        r.store.update(later, state='aborted')
        other = r.store.create('builder', task['id'], self.agent.harness)
        self.assertEqual({row['repo'] for row in r._ownership_checkpoints(other, task)}, {'app'})

    def test_gc_preserves_the_original_generation_after_ownership_note_is_spent(self):
        from mesh_runner.pool_ops import prune_checkpoints
        r, task, previous, *_ = self.revoked()
        returned = self.give_back(r, task)
        self.assertEqual(returned.state, 'waiting')
        before = self.snapshots(r, previous)
        r.store.mark('builder', task['id'], r.OWNERSHIP_LOSS, '')
        prune_checkpoints(r.pool, grace_hours=0, apply=True)
        self.assertEqual(self.snapshots(r, previous), before)
