"""Offline handoff fences use real SQLite, kernel locks and ordinary launch paths."""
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
import uuid

from mesh_runner import auth, lane_transfer
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store
from mesh_runner import workspace
from mesh_runner.workspace import WorkspacePool
from mesh_runner.maintenance import lease_token
from fakes import FakeMesh, calls, task, wait_time, write_replies
from test_runner import Bench


def live_process_group(test):
    """Use a real fixture group visible from this test's PID namespace."""
    child = subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'],
                             stdin=subprocess.PIPE, start_new_session=True)
    test.addCleanup(child.communicate, timeout=10)
    test.assertEqual(os.getpgid(child.pid), child.pid)
    return child.pid


@unittest.skipUnless(os.geteuid() == 0, 'root refusal control runs on root test hosts')
class PrivilegedRefusal(unittest.TestCase):
    def test_root_cannot_prepare_state_or_take_an_owner_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp).resolve() / 'absent'
            with self.assertRaisesRegex(lane_transfer.Refused, 'unprivileged_owner_required'):
                with lane_transfer.Offline(state):
                    self.fail('root must not become the handoff owner')
            self.assertFalse(state.exists())


@unittest.skipUnless(os.geteuid() > 0, 'offline owner control requires a non-root process')
class OfflineOwner(unittest.TestCase):
    def test_taking_offline_lock_does_not_initialize_or_migrate_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp).resolve()
            path = state / 'runner.sqlite'
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE legacy_guard (value TEXT)')
                db.execute('INSERT INTO legacy_guard VALUES (?)', ('retained-fixture',))
                before = db.execute('SELECT type,name,sql FROM sqlite_master ORDER BY name').fetchall()
            with lane_transfer.Offline(state) as offline:
                after = [tuple(row) for row in offline.store.db.execute(
                    'SELECT type,name,sql FROM sqlite_master ORDER BY name')]
                self.assertEqual(after, before)
                self.assertEqual(offline.store.db.execute('SELECT value FROM legacy_guard').fetchone()[0],
                                 'retained-fixture')

    def test_live_runner_lock_refused_then_offline_positive(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp).resolve()
            Store(state / 'runner.sqlite').db.close()
            (state / 'runner.lock').write_text('existing lock file')
            child = subprocess.Popen([sys.executable, '-u', '-c',
                'import fcntl,sys; f=open(sys.argv[1],"a"); '
                'fcntl.flock(f,fcntl.LOCK_EX); print("locked",flush=True); sys.stdin.read()',
                str(state / 'runner.lock')], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True)
            try:
                self.assertEqual(child.stdout.readline().strip(), 'locked')
                with self.assertRaisesRegex(lane_transfer.Refused, 'runner_still_running'):
                    with lane_transfer.Offline(state):
                        self.fail('live state must not be handed off')
            finally:
                child.communicate('', timeout=10)
            with lane_transfer.Offline(state) as offline:
                offline.fence_source('builder', str(uuid.uuid4()))
            self.assertEqual((state / 'runner.lock').read_text(), 'existing lock file')
            store = Store(state / 'runner.sqlite')
            try:
                self.assertEqual(store.db.execute('SELECT phase FROM lane_transfers').fetchone()[0], 'exporting')
            finally:
                store.close()

    def test_state_or_lock_alias_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state = root / 'state'
            Store(state / 'runner.sqlite').db.close()
            alias = root / 'alias'
            alias.symlink_to(state, target_is_directory=True)
            with self.assertRaises(lane_transfer.Refused):
                with lane_transfer.Offline(alias):
                    self.fail('aliased state')
            target = root / 'foreign-lock'
            target.write_text('fixture')
            (state / 'runner.lock').symlink_to(target)
            with self.assertRaises(lane_transfer.Refused):
                with lane_transfer.Offline(state):
                    self.fail('aliased lock')
            self.assertEqual(target.read_text(), 'fixture')


@unittest.skipUnless(os.geteuid() > 0, 'offline owner control requires a non-root process')
class SourceFence(Bench):
    def test_clean_codex_start_delivers_the_wake_without_a_checkpoint(self):
        from fakes import FakeProfileAdapter, CAT_TO_STATUS
        from test_lane_cross_host import TASKS, WAITS, DEPENDENCY

        self.agent.harness = 'codex'
        self.agent.codex_profile = 'builder'
        self.adapter = FakeProfileAdapter(self.adapter.script, 'builder', native='codex')
        mesh = FakeMesh([task(2, cat='in_progress'), task(3, cat='in_progress')])
        mesh.add_dependency(TASKS[1], DEPENDENCY, 'task_done')
        runner = self.runner(mesh)
        runner.me = mesh.me()
        a = runner.store.create('builder', TASKS[1], 'codex')
        runner.store.update(a, state='running')
        runner.store.update(a, state='waiting', turns=11, wait=WAITS[1])
        runner.check_wakes()
        self.assertEqual(runner.store.get(a.id).state, 'waiting')
        mesh.tasks[DEPENDENCY]['status_id'] = CAT_TO_STATUS['done']
        runner.check_wakes()
        ready = runner.store.get(a.id)
        self.assertEqual(ready.state, 'ready')
        self.assertTrue(ready.wake_text)
        runner._resume_one(ready)
        self.finish_turn(runner)
        call, = calls(self.calls)
        self.assertFalse(call['resume'])
        self.assertEqual(call['prompt'].count(ready.wake_text), 1)

    def runner(self, mesh, gitlab=None):
        # Use the ordinary registry name; Bench's other tests use r.sqlite.
        store = Store(self.cfg.state_dir / 'runner.sqlite')
        try:
            r = AgentRunner(self.cfg, self.agent, store, mesh=mesh,
                            adapter=self.adapter, gitlab=gitlab)
        except Exception:
            store.close()
            raise
        self.addCleanup(store.close)
        self.__dict__.setdefault('_runners', []).append(r)
        return r

    def waiting(self):
        t = task(1)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        running = r.store.by_state('builder', ('running',))[0]
        (Path(running.workspaces[0]) / 'README').write_text('uncommitted source work')
        a = self.finish_turn(r)
        self.assertEqual(a.state, 'waiting')
        return r, a

    def test_fence_blocks_cached_and_reconstructed_ordinary_paths(self):
        r, a = self.waiting()
        slots = r.pool.leased_to(a.id)
        tokens = [lease_token(row) for row in r.pool.rows() if row['attempt'] == a.id]
        transfer = str(uuid.uuid4())
        with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
            offline.fence_source('builder', transfer)
            offline.fence_source('builder', transfer)  # restart/retry is idempotent
            with self.assertRaisesRegex(lane_transfer.Refused, 'different_transfer'):
                offline.fence_source('builder', str(uuid.uuid4()))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            self.runner(FakeMesh([]))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.tick()
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r._spawn(a, 'fixture resume', True, ('waiting',))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.pool.lease(a.id, 'app')
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.pool.restore(a.id)
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.pool.issue(a.id, str(slots[0]))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            WorkspacePool(r.store, self.cfg.pool_root, self.agent.repos, owner='builder')
        self.assertEqual(r.store.get(a.id).session_id, a.session_id)
        self.assertEqual(r.pool.leased_to(a.id), slots)
        self.assertEqual([lease_token(row) for row in r.pool.rows() if row['attempt'] == a.id], tokens)
        self.assertEqual(len(calls(self.calls)), 1)
        # A future phase must remain closed on an older reader, too.
        r.store.db.execute("UPDATE lane_transfers SET phase='unrecognized'")
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.tick()
        other = copy.copy(self.agent)
        other.name = 'other'
        AgentRunner(self.cfg, other, r.store, mesh=FakeMesh([]), adapter=self.adapter)

    def test_live_or_unreleased_attempt_refused_without_installing_fence(self):
        r, a = self.waiting()
        for changes in (dict(state='ready'), dict(checkout={'token': 'fixture-only'}),
                        dict(pid=live_process_group(self), stamp='')):
            before = {k: getattr(a, k) for k in changes}
            r.store.update(a, **changes)
            with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
                with self.assertRaises(lane_transfer.Refused):
                    offline.fence_source('builder', str(uuid.uuid4()))
            self.assertIsNone(lane_transfer.fence_record(r.store, 'builder'))
            r.store.update(a, **before)

    def test_pending_release_blocks_fence_until_reconciled(self):
        r, _ = self.waiting()
        for key in ('release_pending', 'gate_release_pending'):
            r.store.mark('builder', 'fixture-task', key, '{"token":"fixture-only"}')
            with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
                with self.assertRaisesRegex(lane_transfer.Refused, 'release_not_reconciled'):
                    offline.fence_source('builder', str(uuid.uuid4()))
            self.assertIsNone(lane_transfer.fence_record(r.store, 'builder'))
            r.store.mark('builder', 'fixture-task', key, '{}')
        # A failed prerequisite left no tombstone or transaction behind.
        r.tick()
        with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
            offline.fence_source('builder', str(uuid.uuid4()))
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            r.tick()

    def test_terminal_bookkeeping_is_not_a_writer_stop_proof(self):
        r, _ = self.waiting()
        ended = r.store.create('builder', task(2)['id'], 'claude')
        r.store.update(ended, state='failed', pid=live_process_group(self), stamp='')
        with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
            with self.assertRaisesRegex(lane_transfer.Refused, 'attempt_group_alive'):
                offline.fence_source('builder', str(uuid.uuid4()))
        self.assertIsNone(lane_transfer.fence_record(r.store, 'builder'))
        r.store.update(ended, pid=0)
        with lane_transfer.Offline(self.cfg.state_dir.resolve()) as offline:
            offline.fence_source('builder', str(uuid.uuid4()))


@unittest.skipUnless(os.geteuid() > 0, 'offline owner control requires a non-root process')
class ScopedSnapshot(unittest.TestCase):
    """A handoff snapshot must keep restrictions and exclude another lane's state."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.state = self.root / 'state'
        self.pool = self.root / 'pool'
        self.pool.mkdir()
        self.store = Store(self.state / 'runner.sqlite')
        self.addCleanup(self.store.close)
        legacy_git_index_schema = (
            'CREATE TABLE IF NOT EXISTS git_index_requests ('
            'request_id TEXT PRIMARY KEY, '
            'task TEXT NOT NULL, attempt TEXT NOT NULL, issued INTEGER NOT NULL);'
        )
        self.store.db.executescript(workspace.SCHEMA + legacy_git_index_schema)
        WorkspacePool(self.store, self.pool, [], owner='builder')._checkpoints()
        self.transfer = str(uuid.uuid4())
        self.profile = auth.codex_profile_id({'HOME': os.environ['HOME']})
        self.attempts = []
        for n in (1, 2):
            a = self.store.create('builder', task(n)['id'], 'codex')
            slot = self.pool / 'builder' / 'app' / f'slot-{n}'
            slot.mkdir(parents=True)
            self.store.update(a, state='waiting', session_id=str(uuid.uuid4()), turns=11 + n,
                              workspaces=[str(slot)], wait={'on': 'card', 'target': task(8)['id']})
            self.store.db.execute('INSERT INTO slots VALUES (?,?,?,?,?,?)',
                                 (str(slot), 'builder/app', a.id, 'leased', '', 'retained-timestamp'))
            self.store.mark('builder', a.task_id, 'auth_launch', json.dumps({'profile': self.profile}))
            self.store.mark('builder', a.task_id, 'spend_turn', json.dumps({'turn': n}))
            self.store.mark('builder', a.task_id, 'prechange_task', 'scoped proof required')
            self.store.mark('*', a.task_id, 'prechange_v2_known', '1')
            self.store.mark('_task_start_fence', a.task_id, 'single_start',
                            json.dumps({'agent': 'builder', 'state': 'claimed', 'attempt': a.id}))
            self.store.db.execute('INSERT INTO events VALUES (?,?,?,?)', ('event-at', a.id, 'wait', 'kept'))
            self.store.db.execute('INSERT INTO git_index_requests VALUES (?,?,?,?)',
                                 (str(uuid.uuid4()), a.task_id, a.id, 12))
            checkpoint = self.pool / 'checkpoints' / 'builder' / a.id / 'app'
            checkpoint.mkdir(parents=True)
            self.store.db.execute('INSERT INTO workspace_checkpoints VALUES (?,?,?,?,?,?,?)',
                                 ('builder', a.id, 'app', str(checkpoint), str(slot), 'captured', ''))
            self.attempts.append(self.store.get(a.id))
        # A foreign live attempt must neither be exported nor stop this lane's snapshot.
        other = self.store.create('other', task(3)['id'], 'claude')
        self.store.update(other, state='running', pid=live_process_group(self))
        self.store.mark('other', other.task_id, 'spend', 'foreign')
        self.store.mark('_runtime', '_auth_profile_' + self.profile, 'auth_hold', 'held-since')
        self.store.mark('_runtime', '_auth_profile_' + self.profile, 'auth_hold_scope', 'same-generation')
        self.store.mark('_runtime', '_auth_profile_' + '2' * 32, 'auth_hold', 'foreign-hold')
        self.store.mark('_runtime', '_harness_start_codex', 'hold', 'retained-start-hold')
        self.store.mark('_runtime', '_harness_upgrade_codex', 'hold', 'retained-binary-hold')
        self.store.mark('_runtime', '_provider_outage', 'pause_until', 'retained-outage')

    def snapshot(self, **options):
        with lane_transfer.Offline(self.state) as offline:
            offline.fence_source('builder', self.transfer)
            return offline.snapshot('builder', self.transfer, pool_root=self.pool,
                                    auth_profiles={self.profile}, **options)

    def test_shared_local_state_stays_on_its_runner(self):
        from mesh_runner import gmail_watch, queue_wait
        actor = str(uuid.uuid4())
        db = self.store.db
        gmail_watch.register(self.store, lambda request: gmail_watch.Read([], 1000),
            mailbox='fixture@example.org', observer_task=task(3)['id'], resume_agent='other',
            predicate=gmail_watch.build_predicate(from_addr='sender@example.org', thread='abcd1234'))
        queue_wait.publish(self.store, self.root / 'requests', self.root / 'receipts')
        with self.assertRaisesRegex(lane_transfer.Refused, 'gmail_actor_required'):
            self.snapshot()
        before = list(map(tuple, db.execute('SELECT * FROM gmail_registration')))
        manifest = self.store.mark('__runner__', '__queue__', 'manifest')
        result = self.snapshot(binding={'actor_id': actor})
        self.assertNotIn('gmail_registration', result['tables'])
        self.assertNotIn('__runner__', {row['agent'] for row in result['tables']['marks']})
        self.assertEqual(before, list(map(tuple, db.execute('SELECT * FROM gmail_registration'))))
        self.assertEqual(manifest, self.store.mark('__runner__', '__queue__', 'manifest'))
        for key, value in [('resume_agent', actor), ('resume_agent', 'builder'),
                           ('observer_task', task(1)['id']), ('source_task', task(2)['id'])]:
            with self.subTest(key=key):
                db.execute(f'UPDATE gmail_registration SET {key}=?', (value,))
                with self.assertRaisesRegex(lane_transfer.Refused, 'gmail_lane_dependency'):
                    self.snapshot(binding={'actor_id': actor})
                db.execute(f'UPDATE gmail_registration SET {key}=?', (before[0][
                    {'resume_agent': 5, 'observer_task': 4, 'source_task': 6}[key]],))
        request = queue_wait.new_request(task(1)['id'], dict(
            version=1, observed_at=1, targets=[dict(
                agent_id=actor, project_id=str(uuid.uuid4()), lane='fixture')]))
        value = dict(json.loads(manifest[0]), requests=[request])
        self.store.mark('__runner__', '__queue__', 'manifest', json.dumps(value))
        with self.assertRaisesRegex(lane_transfer.Refused, 'queue_lane_dependency'):
            self.snapshot(binding={'actor_id': actor})
        request['task_id'] = task(3)['id']
        self.store.mark('__runner__', '__queue__', 'manifest', json.dumps(value))
        self.assertEqual(self.snapshot(binding={'actor_id': actor}), result)
        self.store.mark('__runner__', '__queue__', 'manifest', '{}')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_shared_guard'):
            self.snapshot(binding={'actor_id': actor})
        self.store.mark('__runner__', '__queue__', 'manifest', manifest[0])
        self.store.mark('__runner__', '__queue__', 'other', '1')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_shared_guard'):
            self.snapshot(binding={'actor_id': actor})

    def test_clean_codex_route_requires_exact_legacy_sessions(self):
        from mesh_runner import lane_capsule
        binding = self.capsule_binding()
        for attempt in self.attempts:
            self.store.update(attempt, harness='agy')
        snapshot = self.snapshot()
        with self.assertRaisesRegex(lane_transfer.Refused, 'pending_task_scope_mismatch'):
            lane_capsule._scope(snapshot, binding)
        binding.update(version=3, shared_endpoint='source', actor_id=str(uuid.uuid4()),
                       fresh_sessions={a.id: a.session_id for a in self.attempts})
        lane_capsule._scope(snapshot, binding)
        binding['fresh_sessions'][self.attempts[0].id] = str(uuid.uuid4())
        with self.assertRaisesRegex(lane_transfer.Refused, 'pending_task_scope_mismatch'):
            lane_capsule._scope(snapshot, binding)
        binding['shared_endpoint'] = 'target'
        for row in snapshot['tables']['attempts']:
            row.update(harness='codex', session_id='')
        lane_capsule._scope(snapshot, binding)
        snapshot['tables']['attempts'][0]['session_id'] = str(uuid.uuid4())
        with self.assertRaisesRegex(lane_transfer.Refused, 'pending_task_scope_mismatch'):
            lane_capsule._scope(snapshot, binding)

    def test_inventory_removal_preserves_fenced_waits_and_export(self):
        before = self.snapshot()
        neighbors = {f'neighbor-{n}' for n in range(57)}
        for lane in neighbors:
            a = self.store.create(lane, str(uuid.uuid4()), 'codex')
            self.store.update(a, state='waiting')
        missing = self.store.create('unfenced-absent', str(uuid.uuid4()), 'codex')
        self.store.update(missing, state='waiting')

        restarted = Store(self.state / 'runner.sqlite')
        try:
            self.assertEqual(restarted.archive_absent_lanes(neighbors), 1)
            self.assertEqual(restarted.get(missing.id).state, 'archived-lane')
            self.assertTrue(all(restarted.by_state(lane, ('waiting',)) for lane in neighbors))
        finally:
            restarted.close()
        self.assertEqual(self.snapshot(), before)

    def test_scoped_snapshot_preserves_both_sessions_guards_and_lease_identity(self):
        self.store.update(self.attempts[0], work_class="fast")
        before = [dict(r) for r in self.store.db.execute('SELECT * FROM slots ORDER BY path')]
        snapshot = self.snapshot()
        tables = snapshot['tables']
        self.assertEqual({a['id'] for a in tables['attempts']}, {a.id for a in self.attempts})
        self.assertEqual({a['session_id'] for a in tables['attempts']},
                         {a.session_id for a in self.attempts})
        self.assertEqual([a['turns'] for a in tables['attempts']], [12, 13])
        self.assertEqual([a['work_class'] for a in tables['attempts']], ['fast', 'standard'])
        self.assertEqual(tables['slots'], before)
        self.assertEqual([lease_token(r) for r in tables['slots']], [lease_token(r) for r in before])
        self.assertEqual({e['attempt'] for e in tables['events']}, {a.id for a in self.attempts})
        self.assertEqual(sum(e['kind'] == 'wait' for e in tables['events']), 2)
        self.assertEqual(len(tables['git_index_requests']), 2)
        self.assertEqual({c['attempt'] for c in tables['workspace_checkpoints']},
                         {a.id for a in self.attempts})
        marks = {(m['agent'], m['task_id'], m['key']): m['value'] for m in tables['marks']}
        for a in self.attempts:
            self.assertIn(('builder', a.task_id, 'spend_turn'), marks)
            self.assertEqual(marks[('*', a.task_id, 'prechange_v2_known')], '1')
            self.assertEqual(json.loads(marks[('_task_start_fence', a.task_id, 'single_start')])['state'],
                             'claimed')
        self.assertEqual(marks[('_runtime', '_auth_profile_' + self.profile, 'auth_hold_scope')],
                         'same-generation')
        self.assertEqual(marks[('_runtime', '_harness_start_codex', 'hold')], 'retained-start-hold')
        self.assertNotIn('foreign', json.dumps(snapshot))
        self.assertEqual(snapshot, self.snapshot(), 'a retry retains the same snapshot bytes')
        self.assertEqual(self.store.get(self.attempts[0].id).state, 'waiting')

    def test_snapshot_rechecks_writer_even_after_same_fence_was_recorded(self):
        self.snapshot()
        a = self.attempts[0]
        self.store.update(a, pid=live_process_group(self))
        with self.assertRaisesRegex(lane_transfer.Refused, 'attempt_group_alive'):
            self.snapshot()

    def test_unknown_guard_or_state_table_is_not_silently_discarded(self):
        self.store.mark('_runtime', '_future_admission_guard', 'hold', 'unknown')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_runtime_guard'):
            self.snapshot()
        self.store.db.execute('DELETE FROM marks WHERE task_id=?', ('_future_admission_guard',))
        self.store.db.execute('CREATE TABLE future_state (value TEXT)')
        self.store.db.execute('INSERT INTO future_state VALUES (?)', ('not safely classifiable',))
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_state_table'):
            self.snapshot()

    def test_unreconciled_checkout_gate_or_maintenance_is_not_copied(self):
        a = self.attempts[0]
        for key in ('checkout_pending', 'gate', 'release_pending', 'gate_release_pending'):
            with self.subTest(key=key):
                self.store.mark('builder', a.task_id, key, '{"pending":"fixture"}')
                with self.assertRaisesRegex(lane_transfer.Refused, 'not_reconciled'):
                    self.snapshot()
                self.store.mark('builder', a.task_id, key, '')
        self.store.db.execute('INSERT INTO maintenance_windows VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                             ('window', 'builder', a.task_id, a.id, 'generation', 'builder/app',
                              a.workspaces[0], 'lease', 'held', 1, 0))
        with self.assertRaisesRegex(lane_transfer.Refused, 'maintenance_not_reconciled'):
            self.snapshot()

    def test_unknown_profile_and_foreign_task_guard_are_not_dropped(self):
        self.store.mark('builder', self.attempts[0].task_id, 'auth_launch',
                        json.dumps({'profile': '3' * 32}))
        with self.assertRaisesRegex(lane_transfer.Refused, 'auth_profile_not_selected'):
            self.snapshot()
        self.store.mark('builder', self.attempts[0].task_id, 'auth_launch', '')
        self.store.mark('other', self.attempts[0].task_id, 'prechange_task', 'foreign lane restriction')
        with self.assertRaisesRegex(lane_transfer.Refused, 'foreign_task_guard'):
            self.snapshot()

    def test_scoped_shared_outboxes_and_cross_lane_one_start_claim_are_retained(self):
        a = self.attempts[0]
        execution = str(uuid.uuid4())
        report = json.dumps({'version': 1, 'agent': 'builder', 'task_id': a.task_id,
                             'report': {'report_id': execution}})
        self.store.mark('_neurohub_native_usage', execution, 'tokens', report)
        self.store.mark('_neurohub_native_usage', execution, 'tokens_sent', '1')
        self.store.mark('_task_start_fence', a.task_id, 'single_start',
                        json.dumps({'agent': 'other', 'state': 'claimed'}))
        self.store.mark('@merge-on-job', a.task_id, 'merge-on-job:fixture', 'already-triggered')
        self.store.mark('_decision', a.task_id, 'decision', 'already-created')
        foreign = str(uuid.uuid4())
        self.store.mark('_neurohub_native_usage', foreign, 'tokens',
                        json.dumps({'version': 1, 'agent': 'other', 'task_id': task(3)['id']}))
        marks = {(m['agent'], m['task_id'], m['key']): m['value']
                 for m in self.snapshot()['tables']['marks']}
        self.assertEqual(marks[('_neurohub_native_usage', execution, 'tokens')], report)
        self.assertEqual(marks[('_neurohub_native_usage', execution, 'tokens_sent')], '1')
        self.assertEqual(json.loads(marks[('_task_start_fence', a.task_id, 'single_start')])['agent'],
                         'other')
        self.assertEqual(marks[('@merge-on-job', a.task_id, 'merge-on-job:fixture')], 'already-triggered')
        self.assertEqual(marks[('_decision', a.task_id, 'decision')], 'already-created')
        self.assertNotIn(('_neurohub_native_usage', foreign, 'tokens'), marks)
        self.store.mark('_neurohub_native_usage', str(uuid.uuid4()), 'tokens_sent', '1')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_native_usage_dependency'):
            self.snapshot()

    def test_unsettled_prompt_or_foreign_slot_dependency_refuses_preparation(self):
        a = self.attempts[0]
        self.store.update(a, wait={'interactive_prompt_intent': {'pending': True}})
        with self.assertRaisesRegex(lane_transfer.Refused, 'delivery_not_reconciled'):
            self.snapshot()
        self.store.update(a, wait={})
        self.store.db.execute("UPDATE slots SET pool='other/app' WHERE attempt=?", (a.id,))
        with self.assertRaisesRegex(lane_transfer.Refused, 'foreign_slot_dependency'):
            self.snapshot()

    def test_new_column_or_shared_guard_is_an_explicit_schema_gate(self):
        self.store.mark('_new_shared_guard', self.attempts[0].task_id, 'hold', 'retained elsewhere')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unknown_shared_guard'):
            self.snapshot()
        self.store.db.execute("DELETE FROM marks WHERE agent='_new_shared_guard'")
        self.store.db.execute('ALTER TABLE attempts ADD COLUMN new_guard TEXT')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsupported_state_schema'):
            self.snapshot()

    def test_usage_receipt_with_unclassifiable_owner_is_not_dropped(self):
        execution = str(uuid.uuid4())
        for value in ('null', '[]', '{}', '{"agent":"builder"}',
                      '{"agent":"","task_id":"fixture"}'):
            with self.subTest(value=value):
                self.store.mark('_neurohub_native_usage', execution, 'tokens', value)
                with self.assertRaisesRegex(lane_transfer.Refused, 'invalid_native_usage_owner'):
                    self.snapshot()

    def test_snapshot_requires_current_fence_and_held_owner_lock(self):
        with lane_transfer.Offline(self.state) as offline:
            with self.assertRaisesRegex(lane_transfer.Refused, 'source_fence_required'):
                offline.snapshot('builder', self.transfer, pool_root=self.pool,
                                 auth_profiles={self.profile})
            offline.fence_source('builder', self.transfer)
            with self.assertRaisesRegex(lane_transfer.Refused, 'source_fence_required'):
                offline.snapshot('builder', str(uuid.uuid4()), pool_root=self.pool,
                                 auth_profiles={self.profile})
        with self.assertRaisesRegex(lane_transfer.Refused, 'offline_lock_required'):
            offline.snapshot('builder', self.transfer, pool_root=self.pool,
                             auth_profiles={self.profile})

    def capsule_binding(self):
        endpoint = dict(uid=os.getuid(), gid=os.getgid(),
                        groups=sorted(set(os.getgroups()) | {os.getgid()}),
                        home=os.environ['HOME'], state_dir=str(self.state),
                        native_home=str(Path(os.environ['HOME']) / '.codex'),
                        config_sha256='a' * 64)
        target = dict(endpoint, state_dir=str(self.root / 'target'), config_sha256='b' * 64,
                      native_home=str(Path(os.environ['HOME']) / ('.codex-fixture-' + self.transfer)))
        return dict(version=1, lane='builder', transfer=self.transfer,
                    code_sha='c' * 40, launcher_sha256='d' * 64,
                    harness='codex', launch_mode='interactive', account_ref='codex/fixture',
                    codex_profile='',
                    cwd=str(self.root / 'profile'), pool_root=str(self.pool),
                    task_ids=sorted(a.task_id for a in self.attempts),
                    source=endpoint, target=target)

    def export_capsule(self, binding=None):
        path = self.root / 'metadata.capsule'
        with lane_transfer.Offline(self.state) as offline:
            offline.fence_source('builder', self.transfer)
            digest = offline.export_metadata(binding or self.capsule_binding(), path,
                                             auth_profiles={self.profile})
        return path, digest

    def test_metadata_capsule_roundtrip_keeps_source_fenced_and_destination_absent(self):
        from mesh_runner import lane_capsule
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        capsule = lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding)
        self.assertEqual(capsule['binding'], binding)
        self.assertEqual(capsule['snapshot'], self.snapshot())
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertFalse(Path(binding['target']['state_dir']).exists())
        self.assertEqual(lane_transfer.fence_record(self.store, 'builder')['phase'], 'exporting')
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_exists'):
            self.export_capsule(binding)
        self.assertEqual(lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding),
                         capsule)

    def test_metadata_capsule_refuses_route_scope_and_target_identity_drift(self):
        from mesh_runner import lane_capsule
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        for key, value in (('account_ref', 'codex/other'), ('launch_mode', 'headless'),
                           ('cwd', str(self.root / 'other')), ('code_sha', 'e' * 40),
                           ('task_ids', [self.attempts[0].task_id])):
            changed = copy.deepcopy(binding)
            changed[key] = value
            with self.subTest(key=key), self.assertRaises(lane_transfer.Refused):
                lane_capsule.read_metadata(path, expected_sha256=digest, binding=changed)
        for key, value in (('uid', os.getuid() + 1), ('home', str(self.root / 'other-home')),
                           ('state_dir', str(self.root / 'another-state')),
                           ('config_sha256', 'e' * 64)):
            changed = copy.deepcopy(binding)
            changed['target'][key] = value
            with self.subTest(key=key), self.assertRaises(lane_transfer.Refused):
                lane_capsule.read_metadata(path, expected_sha256=digest, binding=changed)
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_digest_mismatch'):
            lane_capsule.read_metadata(path, expected_sha256='0' * 64, binding=binding)

    def test_metadata_capsule_checks_integrity_file_ownership_and_link_boundary(self):
        from mesh_runner import lane_capsule
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        raw = path.read_bytes()
        path.write_bytes(raw.replace(b'retained-timestamp', b'changed--timestamp'))
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_digest_mismatch'):
            lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding)
        path.write_bytes(raw)
        for mode in (0o644, 0o620):
            path.chmod(mode)
            with self.subTest(mode=mode), self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_capsule'):
                lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding)
        path.chmod(0o600)
        linked = self.root / 'linked'
        os.link(path, linked)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_capsule'):
            lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding)
        linked.unlink()
        linked.symlink_to(path)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_capsule'):
            lane_capsule.read_metadata(linked, expected_sha256=digest, binding=binding)
        self.assertEqual(lane_capsule.read_metadata(path, expected_sha256=digest, binding=binding)
                         ['binding'], binding)

    def test_metadata_export_rejects_mismatched_source_or_pending_task_scope(self):
        for endpoint_key, value in (('state_dir', str(self.root / 'another-state')),
                                    ('uid', os.getuid() + 1)):
            binding = self.capsule_binding()
            binding['source'][endpoint_key] = value
            with self.subTest(key=endpoint_key), self.assertRaises(lane_transfer.Refused):
                self.export_capsule(binding)
            self.assertFalse((self.root / 'metadata.capsule').exists())
        binding = self.capsule_binding()
        binding['task_ids'] = [self.attempts[0].task_id]
        with self.assertRaisesRegex(lane_transfer.Refused, 'pending_task_scope_mismatch'):
            self.export_capsule(binding)
        self.assertFalse((self.root / 'metadata.capsule').exists())

    def test_metadata_reader_rejects_duplicate_json_and_fifo_without_blocking(self):
        from mesh_runner import lane_capsule
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        raw = path.read_bytes()
        duplicate = raw.replace(b'"version":1', b'"version":1,"version":1', 1)
        self.assertNotEqual(duplicate, raw)
        path.write_bytes(duplicate)
        with self.assertRaisesRegex(lane_transfer.Refused, 'duplicate_capsule_key'):
            lane_capsule.read_metadata(path, expected_sha256=hashlib.sha256(duplicate).hexdigest(),
                                       binding=binding)
        non_json = raw.replace(b'"turns":12', b'"turns":NaN', 1)
        self.assertNotEqual(non_json, raw)
        path.write_bytes(non_json)
        with self.assertRaisesRegex(lane_transfer.Refused, 'invalid_capsule_json'):
            lane_capsule.read_metadata(path, expected_sha256=hashlib.sha256(non_json).hexdigest(),
                                       binding=binding)
        fifo = self.root / 'fifo'
        os.mkfifo(fifo, 0o600)
        with self.assertRaisesRegex(lane_transfer.Refused, 'unsafe_capsule'):
            lane_capsule.read_metadata(fifo, expected_sha256=digest, binding=binding)

    def test_metadata_capsule_does_not_accept_ambient_home_drift_in_another_process(self):
        path, digest = self.export_capsule()
        script = """
import json, sys
from mesh_runner.lane_capsule import read_metadata
from mesh_runner.lane_transfer import Refused
try:
    read_metadata(sys.argv[1], expected_sha256=sys.argv[2], binding=json.loads(sys.argv[3]))
except Refused as exc:
    print(str(exc))
    sys.exit(3)
sys.exit(0)
"""
        env = dict(PATH=os.defpath, PYTHONPATH=str(Path('src').resolve()), HOME=os.environ['HOME'])
        args = [sys.executable, '-c', script, str(path), digest, json.dumps(self.capsule_binding())]
        positive = subprocess.run(args, env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(positive.returncode, 0, positive.stderr)
        env['HOME'] = str(self.root / 'wrong-home')
        negative = subprocess.run(args, env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual((negative.returncode, negative.stdout.strip()),
                         (3, 'capsule_owner_identity_mismatch'))

    def test_metadata_export_rejects_unknown_fields_unsafe_native_path_and_public_directory(self):
        for field in ('credential', 'future_contract'):
            binding = self.capsule_binding()
            binding[field] = 'not a supported field'
            with self.subTest(field=field), self.assertRaisesRegex(lane_transfer.Refused,
                                                                  'invalid_capsule_binding'):
                self.export_capsule(binding)
        binding = self.capsule_binding()
        binding['target']['native_home'] = str(self.root / 'foreign-native')
        with self.assertRaisesRegex(lane_transfer.Refused, 'invalid_capsule_endpoint'):
            self.export_capsule(binding)
        self.root.chmod(0o755)
        try:
            with self.assertRaisesRegex(lane_transfer.Refused, 'private_capsule_directory_required'):
                self.export_capsule()
        finally:
            self.root.chmod(0o700)
        self.assertFalse((self.root / 'metadata.capsule').exists())

    def stage_capsule(self, path, digest, binding):
        state = Path(binding['target']['state_dir'])
        if not state.exists():
            Store(state / 'runner.sqlite').close()
        with lane_transfer.Offline(state) as offline:
            return offline.import_metadata(path, expected_sha256=digest, binding=binding)

    def test_staged_import_keeps_both_sessions_leases_and_rebound_auth_holds_closed(self):
        binding = self.capsule_binding()
        a = self.attempts[0]
        self.store.mark('builder', auth.PREFIX + self.profile, 'auth_route_attempt',
                        '{"tries":3,"permanent":true}')
        self.store.mark('_runtime', auth.PREFIX + self.profile, 'auth_wake_v1',
                        '{"generation":"same-generation","lane":"builder"}')
        self.store.update(a, log_path=str(self.state / 'source-log.jsonl'), stamp='old-process', work_class='fast')
        path, digest = self.export_capsule(binding)
        receipt = self.stage_capsule(path, digest, binding)
        target_profile = auth.codex_profile_id({'CODEX_HOME': binding['target']['native_home']})
        self.assertNotEqual(target_profile, self.profile)
        target = Store(Path(binding['target']['state_dir']) / 'runner.sqlite')
        self.addCleanup(target.close)
        for original in self.attempts:
            imported = target.get(original.id)
            self.assertEqual(imported.work_class, 'fast' if original.id == a.id else 'standard')
            self.assertEqual((imported.id, imported.task_id, imported.harness, imported.state,
                              imported.session_id, imported.workspaces, imported.turns),
                             (original.id, original.task_id, original.harness, original.state,
                              original.session_id, original.workspaces, original.turns))
            self.assertEqual((imported.pid, imported.stamp, imported.log_path), (0, '', ''))
            self.assertEqual(json.loads(target.mark('builder', imported.task_id, 'auth_launch')[0])
                             ['profile'], target_profile)
        slots = [dict(r) for r in target.db.execute('SELECT * FROM slots ORDER BY path')]
        source_slots = [dict(r) for r in self.store.db.execute('SELECT * FROM slots ORDER BY path')]
        self.assertEqual(slots, source_slots)
        self.assertEqual([lease_token(r) for r in slots], [lease_token(r) for r in source_slots])
        self.assertTrue(auth.held(target, target_profile))
        self.assertFalse(auth.held(target, self.profile))
        self.assertEqual(target.mark('_runtime', auth.PREFIX + target_profile, 'auth_hold_scope')[0],
                         'same-generation')
        self.assertEqual(target.mark('builder', auth.PREFIX + target_profile, 'auth_route_attempt')[0],
                         '{"tries":3,"permanent":true}')
        self.assertEqual(target.mark('_runtime', auth.PREFIX + target_profile, 'auth_wake_v1')[0],
                         '{"generation":"same-generation","lane":"builder"}')
        self.assertEqual(lane_transfer.fence_record(target, 'builder')['phase'], 'staged')
        with self.assertRaisesRegex(lane_transfer.Refused, 'lane_fenced'):
            WorkspacePool(target, self.pool, [], owner='builder')
        self.assertEqual(self.stage_capsule(path, digest, binding), receipt)
        target.mark('builder', a.task_id, 'spend_turn', '{"turn":99}')
        with self.assertRaisesRegex(lane_transfer.Refused, 'staged_state_changed'):
            self.stage_capsule(path, digest, binding)
        self.assertEqual(target.mark('builder', a.task_id, 'spend_turn')[0], '{"turn":99}')

    def test_import_conflict_rolls_back_without_resetting_foreign_or_shared_state(self):
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        target_state = Path(binding['target']['state_dir'])
        target = Store(target_state / 'runner.sqlite')
        self.addCleanup(target.close)
        foreign = target.create('other', task(9)['id'], 'codex')
        target.mark('other', foreign.task_id, 'spend', 'retained-foreign-budget')
        selected = self.attempts[0].task_id
        target.mark('_task_start_fence', selected, 'single_start', 'conflicting-new-claim')
        with self.assertRaisesRegex(lane_transfer.Refused, 'target_row_conflict'):
            self.stage_capsule(path, digest, binding)
        self.assertEqual(target.db.execute("SELECT count(*) FROM attempts WHERE agent='builder'")
                         .fetchone()[0], 0)
        self.assertIsNone(lane_transfer.fence_record(target, 'builder'))
        self.assertEqual(target.mark('_task_start_fence', selected, 'single_start')[0],
                         'conflicting-new-claim')
        self.assertEqual(target.mark('other', foreign.task_id, 'spend')[0], 'retained-foreign-budget')
        # An independently matching shared claim may be retained, never rewritten.
        row = dict(self.store.db.execute('SELECT * FROM marks WHERE agent=? AND task_id=? AND key=?',
                                        ('_task_start_fence', selected, 'single_start')).fetchone())
        target.db.execute('UPDATE marks SET value=?,at=? WHERE agent=? AND task_id=? AND key=?',
                          (row['value'], row['at'], row['agent'], row['task_id'], row['key']))
        self.stage_capsule(path, digest, binding)
        self.assertEqual(target.get(foreign.id).agent, 'other')
        self.assertEqual(target.mark('other', foreign.task_id, 'spend')[0], 'retained-foreign-budget')

    def test_import_rejects_injected_foreign_rows_and_unknown_schema_atomically(self):
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        raw = path.read_bytes()
        for mutation in ('foreign_event', 'duplicate_attempt', 'unknown_column', 'unknown_table'):
            document = json.loads(raw)
            tables = document['snapshot']['tables']
            if mutation == 'foreign_event':
                tables['events'].append(dict(at='now', attempt='foreign-attempt', kind='wait', detail='x'))
            elif mutation == 'duplicate_attempt':
                tables['attempts'].append(dict(tables['attempts'][0]))
            elif mutation == 'unknown_column':
                tables['attempts'][0]['future_guard'] = 'must not be discarded'
            else:
                tables['future_guard'] = []
            changed = json.dumps(document).encode()
            path.write_bytes(changed)
            with self.subTest(mutation=mutation), self.assertRaises(lane_transfer.Refused):
                self.stage_capsule(path, hashlib.sha256(changed).hexdigest(), binding)
            target = Store(Path(binding['target']['state_dir']) / 'runner.sqlite')
            try:
                self.assertEqual(target.db.execute('SELECT count(*) FROM attempts').fetchone()[0], 0)
                self.assertIsNone(lane_transfer.fence_record(target, 'builder'))
            finally:
                target.close()
        path.write_bytes(raw)
        self.stage_capsule(path, digest, binding)

    def test_conflicting_foreign_attempt_is_not_read_before_refusal(self):
        binding = self.capsule_binding()
        path, digest = self.export_capsule(binding)
        state = Path(binding['target']['state_dir'])
        target = Store(state / 'runner.sqlite')
        foreign = target.create('other', task(9)['id'], 'codex')
        target.db.execute('UPDATE attempts SET id=? WHERE id=?', (self.attempts[0].id, foreign.id))
        target.close()
        with lane_transfer.Offline(state) as offline:
            denied = []
            def authorize(operation, table, column, database, origin):
                if operation == sqlite3.SQLITE_READ and (table, column) == ('attempts', 'checkout'):
                    denied.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            offline.store.db.set_authorizer(authorize)
            try:
                with self.assertRaisesRegex(lane_transfer.Refused, 'target_row_conflict'):
                    offline.import_metadata(path, expected_sha256=digest, binding=binding)
                self.assertEqual(denied, [])
            finally:
                offline.store.db.set_authorizer(None)
            self.assertIsNone(lane_transfer.fence_record(offline.store, 'builder'))
            self.assertEqual(offline.store.get(self.attempts[0].id).agent, 'other')

    def test_snapshot_refuses_unattributed_authentication_hold(self):
        self.store.mark('builder', self.attempts[0].task_id, 'auth_unknown',
                        '{"attempt":"unrecorded","profile":"' + '3' * 32 + '"}')
        with self.assertRaisesRegex(lane_transfer.Refused, 'unresolved_auth_unknown'):
            self.snapshot()
