"""An in-process limit router receives a short-lived, release-confirmed writer guard."""
import dataclasses
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

from fakes import FakeMesh, task, wait_time, write_replies
from mesh_runner.adapters.base import proc_stamp
from mesh_runner.runner import AgentRunner, GATE_RELEASE_PENDING
from mesh_runner.store import Store
from test_runner import Bench


class LimitRouter(Bench):
    def setUp(self):
        super().setUp()
        self.t = task(1)
        self.calls = []
        self.route = lambda request: request.writer_stopped()
        self.agent.turn_end_command = [sys.executable, '-c', 'print("RELEASE_CONFIRMED=1")']
        self.r = AgentRunner(self.cfg, self.agent, Store(self.root / 'state' / 'r.sqlite'),
                             mesh=FakeMesh([self.t]), adapter=self.adapter,
                             limit_router=self.router)
        self._runners = [self.r]
        self.r.lanes = [self.r]
        self.a = self.r.store.create('builder', self.t['id'], 'claude')
        self.r.store.update(self.a, state='running', turns=3)

    def router(self, request):
        self.calls.append(request)
        return self.route(request)

    def release(self, *, admitted=True):
        gate = {'RES_ID': 'res-original', 'RES_ADMITTED': '1' if admitted else '0'}
        self.r.store.mark('builder', self.t['id'], 'gate', json.dumps(gate))
        self.r._release_gate(self.a, 'turn-end')

    def live_child(self):
        child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                                 start_new_session=True)
        def stop():
            child.terminate()
            child.wait(timeout=10)
        self.addCleanup(stop)
        return child

    def test_confirmed_release_gives_immutable_original_scope_and_guard_expires(self):
        self.release()
        with patch.dict(os.environ, {'MESH_RUNNER_TASK': 'foreign',
                                     'MESH_RUNNER_LIMIT_ACCOUNT': 'foreign'}):
            self.assertTrue(self.r._switch_on_limit(self.a, {'rate_limit_type': 'seven_day',
                                                           'resets_at': 1795269600}))
        request, = self.calls
        self.assertEqual((request.agent, request.task_id, request.attempt_id, request.turn,
                          request.harness, request.mode),
                         ('builder', self.t['id'], self.a.id, 3, 'claude', 'work'))
        self.assertEqual(dict(request.evidence), {'source': 'rate_limit_event',
                         'window': 'seven_day', 'resets_at': '1795269600'})
        with self.assertRaises(dataclasses.FrozenInstanceError):
            request.task_id = 'foreign'
        self.assertFalse(request.writer_stopped(), 'a retained callback is not a reusable grant')
        self.assertFalse(self.r._switch_on_limit(self.a), 'one release cannot route a second time')
        self.assertEqual(len(self.calls), 1)

    def test_empty_gate_without_observed_confirmation_is_a_hold(self):
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_exit_zero_without_release_confirmation_is_a_hold(self):
        self.agent.turn_end_command = [sys.executable, '-c', 'pass']
        self.release()
        self.assertTrue(self.r.store.mark('builder', self.t['id'], GATE_RELEASE_PENDING)[0])
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_best_effort_release_is_not_confirmation(self):
        self.release(admitted=False)
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_unknown_peer_inventory_holds(self):
        self.release()
        self.r.lanes = None
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_live_process_holds_even_after_gate_confirmation(self):
        child = self.live_child()
        self.r.store.update(self.a, pid=child.pid, stamp=proc_stamp(child.pid))
        self.r.procs[self.a.id] = child
        self.release()
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_guard_rechecks_process_state_inside_router(self):
        self.release()
        child = self.live_child()
        def route(request):
            self.assertTrue(request.writer_stopped())
            self.r.store.update(self.a, pid=child.pid, stamp=proc_stamp(child.pid))
            self.r.procs[self.a.id] = child
            self.assertFalse(request.writer_stopped())
            return True  # a buggy consumer must not report a successful route either
        self.route = route
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertFalse(self.calls[0].writer_stopped())

    def test_original_attempt_scope_must_still_match(self):
        for change in ({'turns': 4}, {'task_id': task(2)['id']}, {'harness': 'codex'},
                       {'mode': 'review'}, {'turn_started_at': 'later'}, {'state': 'ready'}):
            with self.subTest(change=change):
                original = self.r.store.get(self.a.id)
                self.release()
                self.r.store.update(self.a, **change)
                self.assertFalse(self.r._switch_on_limit(self.a))
                self.assertEqual(self.calls, [])
                self.r.store.update(self.a, **{key: getattr(original, key) for key in change})

    def test_new_attempt_for_same_card_holds(self):
        self.release()
        self.r.store.create('peer', self.t['id'], 'claude')
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_any_gate_or_pending_mark_holds_including_malformed_and_other_lane(self):
        for lane in ('builder', 'peer'):
            for key in ('gate', GATE_RELEASE_PENDING):
                for raw in ('not-json', '{}', '[]', '{"RES_ID":"new"}'):
                    with self.subTest(lane=lane, key=key, raw=raw):
                        self.release()
                        self.r.store.mark(lane, self.t['id'], key, raw)
                        self.assertFalse(self.r._switch_on_limit(self.a))
                        self.assertEqual(self.calls, [])
                        self.r.store.mark(lane, self.t['id'], key, '')

    def test_pending_release_of_other_card_does_not_hold(self):
        self.release()
        self.r.store.mark('builder', task(2)['id'], GATE_RELEASE_PENDING, 'not-json')
        self.assertTrue(self.r._switch_on_limit(self.a))

    def test_router_error_or_non_boolean_result_never_falls_back_to_command(self):
        marker = self.root / 'legacy-called'
        self.agent.on_limit_command = [sys.executable, '-c',
                                      f'from pathlib import Path; Path({str(marker)!r}).touch()']
        for result in (None, 1, 'true', False, RuntimeError('unavailable')):
            with self.subTest(result=result):
                self.release()
                def route(request):
                    self.assertTrue(request.writer_stopped())
                    if isinstance(result, Exception):
                        raise result
                    return result
                self.route = route
                self.assertFalse(self.r._switch_on_limit(self.a))
                self.assertFalse(marker.exists())
                self.assertFalse(self.calls[-1].writer_stopped())

    def test_process_gone_with_unreadable_store_is_a_hold(self):
        self.release()
        self.r.store.db.close()
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_release_memory_does_not_survive_a_new_runner(self):
        self.release()
        replacement = AgentRunner(self.cfg, self.agent, Store(self.root / 'state' / 'r.sqlite'),
                                  mesh=FakeMesh([self.t]), adapter=self.adapter,
                                  limit_router=self.router)
        self._runners.append(replacement)
        replacement.lanes = [replacement]
        self.assertFalse(replacement._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_ended_peer_with_live_process_still_holds(self):
        peer = self.r.store.create('peer', self.t['id'], 'claude')
        child = self.live_child()
        self.r.store.update(peer, state='done', pid=child.pid, stamp=proc_stamp(child.pid))
        self.release()
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_untracked_process_inventory_holds(self):
        self.r.procs['untracked'] = self.live_child()
        self.release()
        self.assertFalse(self.r._switch_on_limit(self.a))
        self.assertEqual(self.calls, [])

    def test_api_evidence_rejects_non_integer_turn_numbers(self):
        self.r.store.update(self.a, harness='pi', turns=1)
        for turn in (True, 1.0, '1', None):
            with self.subTest(turn=turn, kind=type(turn).__name__):
                self.calls.clear()
                self.release()
                facts = {'attempt': self.a.id, 'turn': turn, 'account_ref': 'neurohub/gemini',
                         'billing_mode': 'api', 'route_generation': '123.4'}
                self.r.store.mark('builder', self.t['id'], 'turn_launch', json.dumps(facts))
                self.assertFalse(self.r._switch_on_limit(self.a))
                self.assertEqual(self.calls, [])

    def test_api_evidence_comes_from_exact_original_turn_launch(self):
        self.r.store.update(self.a, harness='pi')
        facts = {'attempt': self.a.id, 'turn': 3, 'account_ref': 'neurohub/gemini',
                 'billing_mode': 'api', 'route_generation': '123.4'}
        for change in ({'attempt': 'foreign'}, {'turn': 2}, {'account_ref': 'unrelated'},
                       {'billing_mode': 'subscription'}, {'route_generation': ''}):
            with self.subTest(change=change):
                self.release()
                self.r.store.mark('builder', self.t['id'], 'turn_launch',
                                  json.dumps(dict(facts, **change)))
                self.assertFalse(self.r._switch_on_limit(self.a))
                self.assertEqual(self.calls, [])
        self.release()
        self.r.store.mark('builder', self.t['id'], 'turn_launch', json.dumps(facts))
        self.assertTrue(self.r._switch_on_limit(self.a))
        self.assertEqual(dict(self.calls[0].evidence), {
            'source': 'neurohub_quota', 'account': 'neurohub/gemini',
            'attempt': self.a.id, 'turn': '3', 'route_generation': '123.4'})


class FinishedTurnRouter(Bench):
    def test_typed_rejection_routes_after_real_child_and_confirmed_end_hook(self):
        t = task(1)
        calls = []
        ended = self.root / 'released'
        self.agent.start_gate_command = [sys.executable, '-c',
            'print("ACCOUNT_CAPACITY_READY=1\\nRES_ID=res-turn\\nRES_ADMITTED=1")']
        self.agent.turn_end_command = [sys.executable, '-c',
            f'from pathlib import Path; Path({str(ended)!r}).touch(); print("RELEASE_CONFIRMED=1")']
        journal = Path(__file__).parent / 'fixtures' / 'claude_headless_rate_limit_rejected.jsonl'
        write_replies(self.replies, {t['id'][:8]: f'JOURNAL:{journal}',
                                     t['id'][:8] + ':resume': wait_time(why='next turn')})
        def route(request):
            self.assertTrue(ended.exists(), 'release must precede callback')
            self.assertTrue(request.writer_stopped(), 'the real child must be gone')
            self.assertEqual(dict(request.evidence)['window'], 'seven_day')
            calls.append(request)
            return True
        r = AgentRunner(self.cfg, self.agent, Store(self.root / 'state' / 'r.sqlite'),
                        mesh=FakeMesh([t], max_concurrent=1), adapter=self.adapter,
                        limit_router=route)
        self._runners = [r]
        r.lanes = [r]
        r.tick()
        self.settle_all(r)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0].task_id, t['id'])
        self.assertFalse(calls[0].writer_stopped())
        self.assertEqual(self.states(r)[t['id'][:8]], 'waiting')
        self.assertEqual(r._limit_released, {})
