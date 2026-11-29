"""Ownership-loss notes stop pinning snapshots nothing will adopt.

Live 28.11: 1321 unspent notes kept 7.9k snapshots of ended attempts for 14 days (10.1 GiB against a
4 GiB budget): most held no work at all (reviewers, untouched repositories of multi-repo lanes), and
the cards of the biggest ones were closed since they left the lane."""
import json
from dataclasses import replace
from pathlib import Path

from fakes import CAT_TO_STATUS, FakeMesh, task, wait_time, write_replies
from mesh_runner.pool_ops import prune_checkpoints
from mesh_runner.workspace import git
import test_ownership_workspace_return as fixtures
from test_runner import Bench

OLD = '2026-01-01T00:00:00.000+00:00'


class OwnershipSnapshotRetire(Bench):
    # the departure fixtures only: inheriting the class would run its tests here again
    departed = fixtures.OwnershipWorkspaceReturn.departed
    give_back = fixtures.OwnershipWorkspaceReturn.give_back
    assert_binding = fixtures.OwnershipWorkspaceReturn.assert_binding

    def departed_clean(self):
        """The card leaves the lane with its working copy exactly as leased: no edit, no commit."""
        original, other = task(51), task(52)
        self.agent.repos[0] = replace(self.agent.repos[0], max_slots=1)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture event')
                                     for t in (original, other)})
        r = self.runner(FakeMesh([original]))
        r.tick()
        self.settle_all(r)
        first = r.store.by_state('builder', ('waiting',))[0]
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        r.tick()
        self.assertEqual(r.store.get(first.id).state, 'completed')
        self.agent.repos[0] = replace(self.agent.repos[0], max_slots=2)
        r.pool.repos['app'] = self.agent.repos[0]
        return r, original, first

    def note(self, r, original):
        value, at = r.store.mark('builder', original['id'], 'ownership_loss')
        return json.loads(value), at

    def age_and_prune(self, r, first):
        r.store.db.execute("UPDATE attempts SET updated_at=? WHERE id=?", (OLD, first.id))
        prune_checkpoints(r.pool, grace_hours=0, apply=True)
        return r.pool._checkpoint_rows(first.id)

    def test_snapshots_without_work_are_released_and_pruned_and_the_return_is_quiet(self):
        r, original, first = self.departed_clean()
        rows = r.pool._checkpoint_rows(first.id)
        self.assertTrue(rows)
        self.assertFalse(r.pool.checkpoints_hold_work(first.id))
        _, at_before = self.note(r, original)
        self.assertEqual(r.retire_ownership_snapshots(), [original['id']])
        note, at_after = self.note(r, original)
        self.assertFalse(note['checkpointed'])
        self.assertEqual(note['checkpoint_released'], 'snapshots hold no work')
        self.assertEqual(at_after, at_before)            # the slot order still reads the departure time
        self.assertEqual(note['workspaces'], first.workspaces)    # the return still prefers its paths
        self.assertEqual(self.age_and_prune(r, first), [])
        self.assertFalse(any(Path(row['checkpoint']).exists() for row in rows))
        later = self.give_back(r, original)
        self.assertNotIn(later.state, ('aborted', 'aborted-notified'))
        self.assertEqual(r._starts_paused_until, 0.0)
        self.assertEqual(len(later.workspaces), 1)
        self.assertFalse([c for c in r.mesh.comments_all(original['id']) if 'snapshots' in str(c)])

    def test_committed_work_of_a_live_card_is_kept_and_adopted(self):
        r, original, first, holder, branch, head = self.departed()
        self.assertTrue(r.pool.checkpoints_hold_work(first.id))
        before = r.pool._checkpoint_rows(first.id)
        self.assertEqual(r.retire_ownership_snapshots(), [])
        note, _ = self.note(r, original)
        self.assertTrue(note['checkpointed'])
        self.assertTrue(note['snapshot_work'])           # decided once, not re-read from disk each pass
        self.assertEqual(self.age_and_prune(r, first), before)
        later = self.give_back(r, original)
        self.assert_binding(r, later, branch, head)

    def test_uncommitted_work_of_a_live_card_is_kept(self):
        r, original, first, holder, branch, head = self.departed(dirty=True)
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])
        later = self.give_back(r, original)
        self.assert_binding(r, later, branch, head)

    def test_an_untracked_file_is_work(self):
        r, original, first = self.departed_clean()
        rows = r.pool._checkpoint_rows(first.id)
        manifest = Path(rows[0]['checkpoint']) / 'manifest.json'
        data = json.loads(manifest.read_text())
        data['delta']['files'] = ['notes.txt']
        manifest.write_text(json.dumps(data))
        self.assertTrue(r.pool.checkpoints_hold_work(first.id))

    def test_an_odd_manifest_is_work_and_never_stops_the_pass(self):
        r, original, first = self.departed_clean()
        manifest = Path(r.pool._checkpoint_rows(first.id)[0]['checkpoint']) / 'manifest.json'
        data = json.loads(manifest.read_text())
        for odd in ('a string', ['a', 'list'], {'head': 7}, {'head': data['fingerprint']['head']},
                    dict(data['fingerprint'], tree=['a', 'list'])):
            manifest.write_text(json.dumps(dict(data, fingerprint=odd)))
            self.assertTrue(r.pool.checkpoints_hold_work(first.id))
        for odd in ('odd', '', [{'populated': None}], ['entry']):
            manifest.write_text(json.dumps(dict(data, submodules=odd)))
            self.assertTrue(r.pool.checkpoints_hold_work(first.id))
        for field in ('files', 'deleted', 'dirs'):
            for odd in ({}, '', None, 0):
                manifest.write_text(json.dumps(dict(data, delta=dict(data['delta'], **{field: odd}))))
                self.assertTrue(r.pool.checkpoints_hold_work(first.id), (field, odd))
            missing = {k: v for k, v in data['delta'].items() if k != field}
            manifest.write_text(json.dumps(dict(data, delta=missing)))
            self.assertTrue(r.pool.checkpoints_hold_work(first.id), field)
        for key, odd in (('version', 9), ('version', None), ('excludes', 'x'), ('objects', 5)):
            manifest.write_text(json.dumps(dict(data, **{key: odd})))
            self.assertTrue(r.pool.checkpoints_hold_work(first.id), key)
        manifest.write_text(json.dumps(data))
        self.assertFalse(r.pool.checkpoints_hold_work(first.id))        # the positive control
        # a judgement that fails outright keeps that note and goes on to the next one
        r.pool.checkpoints_hold_work = lambda _id: (_ for _ in ()).throw(AttributeError('odd'))
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])

    def test_work_of_a_card_closed_since_is_released(self):
        r, original, first, holder, branch, head = self.departed()
        r.mesh.tasks[original['id']]['status_id'] = CAT_TO_STATUS['done']
        self.assertEqual(r.retire_ownership_snapshots(), [original['id']])
        note, _ = self.note(r, original)
        self.assertEqual(note['checkpoint_released'], 'task is done')
        self.assertEqual(self.age_and_prune(r, first), [])

    def test_a_closed_decision_request_keeps_its_work(self):
        r, original, first, holder, branch, head = self.departed()
        r.mesh.tasks[original['id']]['status_id'] = CAT_TO_STATUS['done']
        r.mesh.tasks[original['id']]['labels'] = ['decision-request']
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])

    def test_a_decision_request_keeps_its_work_when_its_label_is_gone(self):
        r, original, first, holder, branch, head = self.departed()
        value = r.store.mark('builder', original['id'], 'ownership_loss')[0]
        r.store.mark('builder', original['id'], 'ownership_loss',
                     json.dumps(dict(json.loads(value), decision_request=True)))
        r.mesh.tasks[original['id']]['status_id'] = CAT_TO_STATUS['done']
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])

    def test_a_saved_decision_request_keeps_even_empty_snapshots(self):
        r, original, first = self.departed_clean()
        value = r.store.mark('builder', original['id'], 'ownership_loss')[0]
        r.store.mark('builder', original['id'], 'ownership_loss',
                     json.dumps(dict(json.loads(value), decision_request=True)))
        self.assertFalse(r.pool.checkpoints_hold_work(first.id))
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])
        r.mesh.tasks[original['id']]['status_id'] = CAT_TO_STATUS['done']
        r._ownership_seen.clear()
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])

    def test_an_unreadable_card_keeps_its_work_for_a_later_pass(self):
        r, original, first, holder, branch, head = self.departed()
        r.mesh.broken_tasks.add(original['id'])
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])
        r.mesh.broken_tasks.discard(original['id'])
        r.mesh.tasks[original['id']]['status_id'] = CAT_TO_STATUS['done']
        self.assertEqual(r.retire_ownership_snapshots(), [])          # looked at once an hour
        r._ownership_seen.clear()
        self.assertEqual(r.retire_ownership_snapshots(), [original['id']])

    def test_a_newer_departure_is_never_overwritten(self):
        r, original, first = self.departed_clean()
        stale_value = r.store.mark('builder', original['id'], 'ownership_loss')[0]
        newer = dict(json.loads(stale_value), attempt='newer-attempt')
        real_hold = r.pool.checkpoints_hold_work

        def depart_meanwhile(attempt_id):
            r.store.mark('builder', original['id'], 'ownership_loss', json.dumps(newer))
            return real_hold(attempt_id)
        r.pool.checkpoints_hold_work = depart_meanwhile
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertEqual(self.note(r, original)[0], newer)

    def test_a_card_with_an_open_attempt_is_left_alone(self):
        r, original, first = self.departed_clean()
        r.store.create('builder', original['id'], self.agent.harness)
        self.assertEqual(r.retire_ownership_snapshots(), [])
        self.assertTrue(self.note(r, original)[0]['checkpointed'])

    def test_an_adopter_that_has_not_launched_keeps_the_directories(self):
        """The source's note no longer protects (spent or released), but a starting attempt has copied
        its rows: the pass must not trash a directory the adopter restores from."""
        r, original, first, holder, branch, head = self.departed()
        later = r.store.create('builder', original['id'], self.agent.harness)
        r.pool.adopt_checkpoints(first.id, later.id)
        r.store.mark('builder', original['id'], 'ownership_loss', '')
        rows = r.pool._checkpoint_rows(later.id)
        self.age_and_prune(r, first)
        self.assertTrue(all(Path(row['checkpoint']).is_dir() for row in rows))
        paths, _ = r.pool.restore(later.id)
        self.assertEqual(git(Path(paths[0]), 'rev-parse', 'HEAD'), head)
