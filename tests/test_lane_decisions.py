"""Decision outboxes retain their source/request identities after an attempt is gone."""
import copy
import json
import os
from pathlib import Path
import sqlite3
import unittest
import uuid

from mesh_runner import lane_transfer
from mesh_runner.effects import Effects
from mesh_runner.store import Store, iso
import test_lane_transfer as snapshot_fixture


@unittest.skipUnless(os.geteuid() > 0, 'decision fixtures require a non-root owner')
class DecisionOutbox(unittest.TestCase):
    def setUp(self):
        self.f = snapshot_fixture.ScopedSnapshot(methodName='runTest')
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.source = str(uuid.uuid4())
        self.request = str(uuid.uuid4())
        self.recipient = str(uuid.uuid4())
        self.record = dict(lane='builder', state='closing', request={'id': self.request},
                           close_reason='answered', key='generated-question-key')
        self.recent = {self.recipient: dict(lane='builder', request={'id': self.request},
                                           question='generated nonsecret question', answered=['first'])}
        self.blocked = dict(gate='human_gate', since='retained-generation', updated_at='same-card', at=iso())
        self.put(self.source, 'decision_request', self.record)
        self.put(self.source, 'decision_recent', self.recent)
        self.put(self.request, 'close_blocked_human', self.blocked)

    def put(self, task, key, value):
        self.f.store.mark('_decision', task, key, json.dumps(value, sort_keys=True))

    def rows(self, snapshot):
        return {tuple(row[k] for k in ('agent', 'task_id', 'key')): row
                for row in snapshot['tables']['marks'] if row['agent'] == '_decision'}

    def test_orphan_source_and_request_close_gate_survive_exact_staging_and_retry(self):
        expected = {tuple(row[k] for k in ('agent', 'task_id', 'key')): dict(row)
                    for row in self.f.store.db.execute("SELECT * FROM marks WHERE agent='_decision'")}
        self.assertEqual(self.rows(self.f.snapshot()), expected)
        binding = self.f.capsule_binding()
        path, digest = self.f.export_capsule(binding)
        receipt = self.f.stage_capsule(path, digest, binding)
        self.assertEqual(self.f.stage_capsule(path, digest, binding), receipt)
        target = Store(Path(binding['target']['state_dir']) / 'runner.sqlite')
        self.addCleanup(target.close)
        actual = {tuple(row[k] for k in ('agent', 'task_id', 'key')): dict(row)
                  for row in target.db.execute("SELECT * FROM marks WHERE agent='_decision'")}
        self.assertEqual(actual, expected)
        blocked = json.loads(target.mark('_decision', self.request, 'close_blocked_human')[0])
        self.assertFalse(Effects._close_retry_due(blocked, {'updated_at': 'same-card'}))
        self.assertTrue(Effects._close_retry_due(blocked, {'updated_at': 'changed-card'}))
        self.assertEqual(lane_transfer.fence_record(target, 'builder')['phase'], 'staged')
        self.assertEqual([target.get(a.id).session_id for a in self.f.attempts],
                         [a.session_id for a in self.f.attempts])
        # A retry cannot refund a consumed close gate or restore an older outbox.
        target.mark('_decision', self.request, 'close_blocked_human', 'changed-generation')
        with self.assertRaisesRegex(lane_transfer.Refused, 'staged_state_changed'):
            self.f.stage_capsule(path, digest, binding)
        self.assertEqual(target.mark('_decision', self.request, 'close_blocked_human')[0],
                         'changed-generation')

    def test_recent_only_source_and_tombstone_keep_answered_history(self):
        self.f.store.mark('_decision', self.source, 'decision_request', '')
        rows = self.rows(self.f.snapshot())
        self.assertEqual(json.loads(rows[('_decision', self.source, 'decision_recent')]['value']),
                         self.recent)
        self.assertEqual(rows[('_decision', self.source, 'decision_request')]['value'], '')
        self.assertIn(('_decision', self.request, 'close_blocked_human'), rows)

    def test_creating_request_without_request_id_remains_reconcilable(self):
        self.f.store.db.execute("DELETE FROM marks WHERE agent='_decision'")
        record = dict(lane='builder', state='creating', create_id=str(uuid.uuid4()),
                      key='generated-create-key', started_at='retained-time')
        self.put(self.source, 'decision_request', record)
        rows = self.rows(self.f.snapshot())
        self.assertEqual(json.loads(rows[('_decision', self.source, 'decision_request')]['value']), record)

    def test_foreign_outbox_recent_history_and_unreferenced_block_are_excluded(self):
        foreign_source, foreign_request = str(uuid.uuid4()), str(uuid.uuid4())
        foreign_record = dict(self.record, lane='other', request={'id': foreign_request})
        self.put(foreign_source, 'decision_request', foreign_record)
        self.put(foreign_source, 'decision_recent',
                 {self.recipient: dict(lane='other', request={'id': foreign_request})})
        self.put(foreign_request, 'close_blocked_human', {'foreign': 'not-selected'})
        unreferenced = str(uuid.uuid4())
        self.put(unreferenced, 'close_blocked_human', {'orphan': 'no-owner-reference'})
        rows = self.rows(self.f.snapshot())
        self.assertTrue(rows)  # positive ownership control
        self.assertFalse(any(key[1] in (foreign_source, foreign_request, unreferenced) for key in rows))
        with lane_transfer.Offline(self.f.state) as offline:
            def no_foreign_payload(cursor, cells):
                row = sqlite3.Row(cursor, cells)
                if 'value' in row.keys() and 'task_id' in row.keys():
                    self.assertNotIn(row['task_id'], (foreign_source, foreign_request, unreferenced))
                return row
            offline.store.db.row_factory = no_foreign_payload
            snapshot = offline.snapshot('builder', self.f.transfer, pool_root=self.f.pool,
                                        auth_profiles={self.f.profile})
            self.assertEqual(self.rows(snapshot), rows)

    def test_mixed_recent_owners_refuse_instead_of_copying_or_truncating_history(self):
        recent = copy.deepcopy(self.recent)
        recent[str(uuid.uuid4())] = dict(lane='other', request={'id': str(uuid.uuid4())})
        self.put(self.source, 'decision_recent', recent)
        with self.assertRaisesRegex(lane_transfer.Refused, 'mixed_decision_owners'):
            self.f.snapshot()

    def test_foreign_owner_for_selected_source_is_an_explicit_contract_gate(self):
        self.put(self.f.attempts[0].task_id, 'decision_request', dict(self.record, lane='other'))
        with self.assertRaisesRegex(lane_transfer.Refused, 'foreign_decision_owner'):
            self.f.snapshot()

    def test_unknown_ownership_refuses_without_returning_payload(self):
        for key, value in (('decision_request', {'state': 'creating'}),
                           ('decision_recent', {self.recipient: {'request': {'id': self.request}}})):
            with self.subTest(key=key):
                self.put(str(uuid.uuid4()), key, value)
                with self.assertRaisesRegex(lane_transfer.Refused, 'invalid_decision_owner'):
                    self.f.snapshot()
                self.f.store.db.execute("DELETE FROM marks WHERE agent='_decision' AND key=? "
                                        "AND task_id NOT IN (?,?)", (key, self.source, self.request))

    def test_malformed_or_scalar_record_and_invalid_reference_fail_closed(self):
        for key, raw in (('decision_request', '{broken'), ('decision_recent', '[1]'),
                         ('decision_recent', '{"recipient":"untyped"}'),
                         ('decision_request', json.dumps(dict(self.record, request={'id': ''})))):
            identity = str(uuid.uuid4())
            with self.subTest(key=key, raw=raw):
                self.f.store.mark('_decision', identity, key, raw)
                with self.assertRaisesRegex(lane_transfer.Refused,
                                            'invalid_decision_(owner|reference)'):
                    self.f.snapshot()
                self.f.store.db.execute("DELETE FROM marks WHERE agent='_decision' AND task_id=?",
                                        (identity,))

    def test_import_rejects_forged_foreign_owner_and_unreferenced_request_gate(self):
        from mesh_runner.lane_import import _prepare
        document = dict(binding=self.f.capsule_binding(), snapshot=self.f.snapshot())
        _prepare(document)  # positive capsule ownership control
        forged = copy.deepcopy(document)
        marks = forged['snapshot']['tables']['marks']
        active = next(m for m in marks if m['key'] == 'decision_request')
        active['value'] = json.dumps(dict(self.record, lane='other'))
        with self.assertRaisesRegex(lane_transfer.Refused, 'foreign_decision_owner'):
            _prepare(forged)
        forged = copy.deepcopy(document)
        marks = forged['snapshot']['tables']['marks']
        blocked = copy.deepcopy(next(m for m in marks if m['key'] == 'close_blocked_human'))
        blocked['task_id'] = str(uuid.uuid4())
        marks.append(blocked)
        with self.assertRaisesRegex(lane_transfer.Refused, 'capsule_mark_scope_mismatch'):
            _prepare(forged)


if __name__ == '__main__':
    unittest.main()
