"""One-shot metadata requests use real SQLite and the private request spool."""
import copy
import contextlib
import io
import json
import socket
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

from mesh_runner import rendezvous_requests as requests
from mesh_runner import workspace_requests as spool
from mesh_runner.rendezvous import digest
from mesh_runner.store import Store
from mesh_runner.lifecycle import AttemptStateMachine


class RequestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='rvq-')
        self.root = Path(self.tmp.name)
        self.store = Store(self.root / 'runner.sqlite')
        self.a = self.store.create('worker', str(uuid.uuid4()), 'codex')
        self.store.update(self.a, state='running')
        self.store.update(self.a, state='waiting', session_id=str(uuid.uuid4()),
                          checkout={'generation': 7}, turns=4,
                          wait={'kind': 'shared_result', 'started': '2026-12-04T00:00:00Z',
                                'target': str(uuid.uuid4()), 'criterion': 'business-result'})
        now = int(time.time())
        self.request = dict(version=1, request_id=str(uuid.uuid4()), agent='worker',
                            task=self.a.task_id, attempt=self.a.id, session=self.a.session_id,
                            generation=spool.generation(self.a), checkout_generation=7,
                            wait_sha256=digest(self.a.wait),
                            owner_url='https://example.test/decision', created=now, expires=now + 30)

    def tearDown(self):
        self.store.db.close()
        self.tmp.cleanup()

    def arm(self, request=None):
        return requests.arm(self.store, 'worker', request or self.request)

    def test_submit_does_not_wake_write_sqlite_or_renew_deadline(self):
        before = copy.deepcopy(self.store.get(self.a.id))
        first = requests.submit(self.root, self.request)
        retry = dict(self.request, created=self.request['created'] + 10,
                     expires=self.request['expires'] + 10)
        second = requests.submit(self.root, retry)
        self.assertEqual(second['request'], first['request'])
        self.assertEqual(self.store.get(self.a.id), before)
        self.assertIsNone(self.store.mark('worker', self.a.task_id, requests.key(self.a)))
        with self.assertRaises(ValueError):
            requests.submit(self.root, dict(self.request, session=str(uuid.uuid4())))

    def test_arm_preserves_business_wait_state_and_checkout(self):
        before = copy.deepcopy(self.store.get(self.a.id))
        self.assertEqual(self.arm(), 'armed')
        self.assertEqual(self.store.get(self.a.id), before)
        self.assertEqual(self.arm(), 'armed')
        # A request is correlation metadata, never a wake or a business permit.
        self.assertIsNone(requests.claim(self.store, self.a, 'a' * 64))
        self.assertEqual(self.store.get(self.a.id), before)

    def test_claim_requires_existing_ordinary_ready_and_is_consumed_once(self):
        self.assertEqual(self.arm(), 'armed')
        self.store.update(self.a, state='ready', wake_text='ordinary owner continuation')
        before_wait = copy.deepcopy(self.a.wait)
        permit = requests.claim(self.store, self.a, 'a' * 64)
        self.assertEqual(permit['binding']['session'], self.a.session_id)
        self.assertEqual(permit['binding']['checkout_generation'], '7')
        self.assertEqual(permit['binding']['expires'], self.request['expires'])
        self.assertEqual(permit['wait'], before_wait)
        self.assertEqual(self.store.get(self.a.id).wait, before_wait)
        # Reopening SQLite simulates a controller restart after the durable claim.
        other = Store(self.root / 'runner.sqlite', initialize=False)
        try:
            self.assertIsNone(requests.claim(other, other.get(self.a.id), 'a' * 64))
            self.assertEqual(requests.arm(other, 'worker', self.request), 'rejected_used')
        finally:
            other.db.close()

    def test_each_identity_or_lease_change_refuses_without_arming(self):
        for field, value in (('task', str(uuid.uuid4())), ('attempt', str(uuid.uuid4())),
                             ('session', str(uuid.uuid4())), ('generation', 'f' * 64),
                             ('checkout_generation', 8), ('agent', 'another')):
            with self.subTest(field=field):
                self.assertTrue(self.arm(dict(self.request, **{field: value})).startswith('rejected_'))
        self.assertEqual(self.arm(dict(self.request, created=1, expires=31)), 'rejected_expired')
        self.assertIsNone(self.store.mark('worker', self.a.task_id, requests.key(self.a)))

    def test_freshness_is_checked_again_after_arming(self):
        for change in ({'session_id': str(uuid.uuid4())}, {'checkout': {'generation': 8}},
                       {'turns': 5}, {'harness': 'claude'}, {'mode': 'review'},
                       {'state': 'running'}):
            with self.subTest(change=change):
                a = self.store.get(self.a.id)
                self.assertEqual(self.arm(), 'armed')
                baseline = {k: copy.deepcopy(getattr(a, k)) for k in change}
                self.store.update(a, state='ready', **{k: v for k, v in change.items() if k != 'state'})
                if 'state' in change:
                    self.store.update(a, **change)
                self.assertIsNone(requests.claim(self.store, a, 'a' * 64))
                self.store.update(a, **baseline)
                self.store.update(a, state='waiting')

    def test_foreign_request_cannot_replace_armed_identity(self):
        self.assertEqual(self.arm(), 'armed')
        self.assertEqual(self.arm(dict(self.request, request_id=str(uuid.uuid4()))), 'rejected_busy')
        self.store.update(self.a, state='ready')
        permit = requests.claim(self.store, self.a, 'a' * 64)
        self.assertEqual(permit['request']['request_id'], self.request['request_id'])

    def test_schema_refuses_extra_execution_fields_and_unbounded_lease(self):
        for change in ({'shell': 'anything'}, {'carrier': '/private/anything'},
                       {'headers': {}}, {'checkout_generation': True},
                       {'version': True}, {'owner_url': 'https://x.test/?signature=secret'},
                       {'expires': self.request['created'] + 901}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                requests.validate(dict(self.request, **change), 'worker')

    def test_spool_consumes_request_once_without_touching_business_wait(self):
        requests.submit(self.root, self.request)
        for _ in range(2):
            spool.consume(self.root, 'worker', lambda r: self.arm(r),
                          spool=requests.SPOOL, check=requests.validate)
        root = spool.directory(self.root, 'worker', requests.SPOOL)
        receipt = json.loads((root / (self.request['request_id'] + '.receipt.json')).read_text())
        self.assertEqual(receipt['status'], 'armed')
        self.assertEqual(self.store.get(self.a.id).state, 'waiting')
        self.assertEqual(self.store.get(self.a.id).wait, self.a.wait)

    def test_metadata_continuation_keeps_unsatisfied_wait_and_returns_to_it(self):
        life = AttemptStateMachine(self.store)
        original = copy.deepcopy(self.a.wait)
        self.assertEqual(requests.activate(self.store, 'worker', self.request, life), 'armed')
        a = self.store.get(self.a.id)
        self.assertEqual(a.state, 'ready')
        self.assertEqual(a.wait, original)
        record = requests.claim(self.store, a, 'a' * 64)
        self.assertTrue(requests.fresh(self.store, a, record, 'a' * 64))
        # The ordinary launch owns the lifecycle and durable prompt intent.
        life.to_starting(a, wait={**original, 'interactive_prompt_intent': {'turn': 5}})
        self.assertTrue(requests.fresh(self.store, a, record, 'a' * 64))
        life.to_running(a, turns=5)
        self.assertTrue(requests.fresh(self.store, a, record, 'a' * 64))
        self.assertTrue(requests.complete(self.store, a, 'window_closed', life))
        a = self.store.get(a.id)
        self.assertEqual(a.state, 'waiting')
        self.assertEqual(a.wait, original)
        self.assertEqual(a.turns, 5)
        self.assertIsNone(requests.claim(self.store, a, 'a' * 64))
        self.assertEqual(requests.activate(self.store, 'worker', self.request, life), 'rejected_used')

    def test_active_context_drift_refuses_and_does_not_restore_over_new_wait(self):
        life = AttemptStateMachine(self.store)
        requests.activate(self.store, 'worker', self.request, life)
        a = self.store.get(self.a.id)
        record = requests.claim(self.store, a, 'a' * 64)
        self.assertFalse(requests.fresh(self.store, a, record, 'b' * 64))
        life.to_starting(a)
        life.to_running(a, turns=5, checkout={'generation': 8}, wait={'kind': 'new-condition'})
        self.assertFalse(requests.fresh(self.store, a, record, 'a' * 64))
        self.assertTrue(requests.complete(self.store, a, 'identity_changed', life))
        a = self.store.get(a.id)
        self.assertEqual(a.state, 'unknown')
        self.assertEqual(a.wait, {'kind': 'new-condition'})
        self.assertEqual(a.checkout['generation'], 8)

    def test_new_request_after_closed_window_cannot_replay_old_request(self):
        life = AttemptStateMachine(self.store)
        requests.activate(self.store, 'worker', self.request, life)
        a = self.store.get(self.a.id)
        requests.claim(self.store, a, 'a' * 64)
        requests.complete(self.store, a, 'not_started', life)
        new = dict(self.request, request_id=str(uuid.uuid4()))
        self.assertEqual(requests.activate(self.store, 'worker', new, life), 'armed')
        self.assertEqual(requests.activate(self.store, 'worker', self.request, life), 'rejected_used')
        self.assertEqual(requests.active(self.store, self.store.get(a.id))['request'], new)

    def test_expired_or_changed_wait_cannot_activate_metadata_continuation(self):
        life = AttemptStateMachine(self.store)
        self.assertEqual(requests.activate(self.store, 'worker', dict(self.request, created=1, expires=31), life),
                         'rejected_expired')
        self.store.update(self.a, wait={**self.a.wait, 'pending_cleanup': True})
        changed = dict(self.request, wait_sha256=digest(self.a.wait))
        self.assertEqual(requests.activate(self.store, 'worker', changed, life), 'rejected_identity')
        self.assertEqual(self.store.get(self.a.id).state, 'waiting')


class CommandReplyTests(unittest.TestCase):
    def reply(self, body, operation='snapshot'):
        # A real Unix peer supplies adversarial transport input; no internal calls are mocked.
        with tempfile.TemporaryDirectory(prefix='rvc-', dir='/tmp') as root:
            endpoint = str(Path(root) / 'control.sock')
            with socket.socket(socket.AF_UNIX) as server:
                server.bind(endpoint)
                server.listen(1)

                def serve():
                    with server.accept()[0] as peer:
                        peer.recv(8192)
                        peer.sendall(json.dumps(body).encode() + b'\n')

                thread = threading.Thread(target=serve)
                thread.start()
                output = io.StringIO()
                try:
                    with contextlib.redirect_stdout(output):
                        rc = requests.command([operation, '--endpoint', endpoint,
                                               '--rendezvous-id', str(uuid.uuid4())])
                finally:
                    thread.join(3)
                self.assertFalse(thread.is_alive())
                return rc, json.loads(output.getvalue())

    def test_errors_unknown_states_and_extra_fields_fail_without_reflection(self):
        for reply in ({'error': 'sensitive-server-detail'},
                      {'state': 'identity_changed'}, {'state': 'future-state'},
                      {'state': 'held', 'identity': None},
                      {'state': 'pending', 'identity': None, 'headers': 'sensitive-server-detail'},
                      {'state': 'admitted', 'identity_sha256': 'a' * 64}):
            with self.subTest(reply=reply):
                rc, result = self.reply(reply)
                self.assertEqual(rc, 2)
                self.assertEqual(result, {'error': 'runtime_rendezvous_refused'})

    def test_pending_snapshot_is_success_but_not_admission(self):
        rc, result = self.reply({'state': 'pending', 'identity': None})
        self.assertEqual(rc, 0)
        self.assertEqual(result, {'state': 'pending', 'identity': None})

    def test_explicit_cancellation_is_nonzero(self):
        rc, result = self.reply({'state': 'cancelled'}, 'cancel')
        self.assertEqual(rc, 2)
        self.assertEqual(result, {'state': 'cancelled'})
