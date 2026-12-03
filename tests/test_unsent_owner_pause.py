"""Owner recovery uses real SQLite, immutable spools and live process groups."""
import copy
import hashlib
import json
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from unittest.mock import patch

from mesh_runner import interactive, unsent_owner_pause as recovery, workspace_requests
from mesh_runner.adapters.base import group_alive, interrupt_group, proc_stamp
import test_delivery_requests as existing
from test_runner import Bench
from fakes import FakeMesh, task
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store


class UnsentOwnerPause(Bench):
    journal = existing.DeliveryRecheck.journal
    assert_pending = existing.DeliveryRecheck.assert_pending
    def tearDown(self):
        for child in self.children:
            if child.poll() is None:
                interrupt_group(child.pid, signal.SIGKILL)
            child.wait(timeout=5)
            if child.stdout:
                child.stdout.close()
        self.r.store.db.close()
        super().tearDown()

    def setUp(self):
        super().setUp()
        self.t = task(903)
        self.r = AgentRunner(self.cfg, self.agent, Store(self.cfg.state_dir / 'runner.sqlite'),
                             mesh=FakeMesh([self.t]), adapter=self.adapter)
        self.r.refresh_me()
        self.a = self.r.store.create('builder', self.t['id'], 'codex')
        log = self.root / 'owner.jsonl'
        log.write_text('')
        self.intent = dict(version=1, token=uuid.uuid4().hex, turn=2, log_path=str(log), prompt='MANDATORY',
                           prior=dict(turns=1, session_id='', log_path='', turn_started_at='', source_read_at=''))
        self.pending = {'ci_delivery': {'key': 'fixture-ci', 'value': 'failed:903'}}
        self.directory = interactive.agent_dir(self.cfg.state_dir, 'builder')
        self.children = []
        self.intent.update(kind='interactive', harness='codex',
                           sha256=hashlib.sha256(b'MANDATORY').hexdigest())
        self.p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], start_new_session=True)
        self.children.append(self.p)
        self.r.procs[self.a.id] = self.p
        self.r.store.update(self.a, state='running', turns=2, log_path=str(log), wake_text='MANDATORY',
                            pid=self.p.pid, stamp=proc_stamp(self.p.pid),
                            wait={**self.pending, 'interactive_prompt_intent': self.intent})
        self.journal('received')

    def request(self, op='pause'):
        observed = recovery.snapshot(self.cfg.state_dir, 'builder', self.a.id)
        return recovery.submit(self.cfg.state_dir, observed, op, str(uuid.uuid4()), 300)

    def apply(self, submitted):
        workspace_requests.consume(self.cfg.state_dir, 'builder',
            lambda r: recovery.handle(self.r, r), recovery.SPOOL, recovery.validate)
        root = workspace_requests.directory(self.cfg.state_dir, 'builder', recovery.SPOOL)
        return workspace_requests._read(root / (submitted['request']['request_id'] + '.receipt.json'))

    def test_live_hold_released_without_consuming_prompt_and_explicit_resume(self):
        peer = copy.copy(self.r)
        peer.agent = copy.copy(self.r.agent)
        peer.agent.name = 'peer'
        self.r.agent.turn_end_command = [sys.executable, '-c', 'print("RELEASE_CONFIRMED=1")']
        self.r.store.mark('builder', self.a.task_id, 'gate', json.dumps(
            {'RES_ID': 'fixture', 'RES_BACKEND': 'server', 'RES_ADMITTED': '1'}))
        self.assertIn('card writer still active', peer._local_writer(self.a.task_id))
        legacy = existing.requests.submit(self.cfg.state_dir,
            existing.requests.snapshot(self.cfg.state_dir, 'builder', self.a.id), str(uuid.uuid4()), 300)
        self.assertEqual(self.r._delivery_recheck_request(legacy['request']), 'unresolved:whole-process-group-live')
        submitted = self.request()
        receipt = self.apply(submitted)
        self.assertEqual(receipt['status'], 'paused:proven-unsent')
        self.assertFalse(group_alive(self.p.pid))
        current = self.assert_pending()
        self.assertEqual(current.state, 'ready')
        self.assertTrue(current.wait['interactive_prompt_intent']['retryable'])
        self.assertEqual(current.wait['interactive_prompt_intent']['prompt'], 'MANDATORY')
        self.assertTrue(recovery.held(self.r, current))
        reopened = Store(self.cfg.state_dir / 'runner.sqlite')
        try:
            self.assertTrue(recovery.held(type('Restart', (), {'store': reopened})(), current))
        finally:
            reopened.db.close()
        self.assertEqual(peer._local_writer(current.task_id), '')
        # The real resume entry point must honor the durable pause before admission.
        self.r._resume_one(current)
        self.assertEqual(self.r.store.get(current.id).state, 'ready')
        self.assertEqual(self.apply(submitted), receipt)
        resumed = self.request('resume')
        self.assertEqual(self.apply(resumed)['status'], 'resumed:normal-admission')
        self.assertFalse(recovery.held(self.r, current))
        self.assert_pending()

    def test_release_without_confirmation_keeps_writer_pending(self):
        self.r.store.mark('builder', self.a.task_id, 'gate', json.dumps(
            {'RES_ID': 'fixture', 'RES_BACKEND': 'server', 'RES_ADMITTED': '1'}))
        receipt = self.apply(self.request())
        self.assertEqual(receipt['status'], 'unresolved:writer-release-pending')
        self.assertFalse(receipt['writer_released'])
        self.assertTrue(self.r._pending_releases(self.a.task_id, 'builder'))
        self.assert_pending()

    def test_signal_without_proven_group_death_keeps_live_writer(self):
        import os
        native_killpg = os.killpg
        # mock: external OS signal boundary — kernel did not complete the kill.
        def held_signal(pid, sig):
            if sig != signal.SIGKILL:
                return native_killpg(pid, sig)
        with patch('os.killpg', side_effect=held_signal):
            receipt = self.apply(self.request())
        self.assertEqual(receipt['status'], 'unresolved:whole-process-group-live')
        self.assertEqual(self.r.store.get(self.a.id).state, 'running')
        self.assertTrue(group_alive(self.p.pid))

    def test_send_crosses_fence_between_validation_and_stop(self):
        import os
        native_killpg = os.killpg
        # mock: external OS signal boundary — driver crossed send fence just before signal delivery.
        def racing_signal(pid, sig):
            if sig == signal.SIGKILL:
                self.journal('send-intent')
            return native_killpg(pid, sig)
        with patch('os.killpg', side_effect=racing_signal):
            receipt = self.apply(self.request())
        self.assertEqual(receipt['status'], 'unresolved:evidence-changed-after-stop')
        self.assertFalse(receipt['writer_released'])
        self.assertEqual(self.r.store.get(self.a.id).state, 'running')
        self.assert_pending()

    def test_recover_after_reconcile_before_receipt_publication(self):
        submitted = self.request()
        receipt = recovery.handle(self.r, submitted['request'])
        self.assertEqual(receipt['status'], 'paused:proven-unsent')
        self.r.store.mark('builder', self.a.task_id,
                          'unsent_owner_pause_receipt:' + submitted['request']['request_id'], '')
        self.assertEqual(self.apply(submitted)['status'], 'paused:proven-unsent')
        self.assert_pending()

    def test_changed_evidence_refuses_without_signalling_live_group(self):
        submitted = self.request()
        self.journal('send-intent')
        self.assertEqual(self.apply(submitted)['status'], 'rejected:evidence-changed')
        self.assertTrue(group_alive(self.p.pid))
        self.assertEqual(self.r.store.get(self.a.id).state, 'running')

    def test_identity_state_and_sent_evidence_refuse(self):
        base = self.request()['request']
        for field, value in (('task', str(uuid.uuid4())), ('turn', 3), ('token', '2'*32),
                             ('pid', self.p.pid + 1), ('stamp', 'foreign'), ('agent', 'peer'),
                             ('generation', '2'*64)):
            with self.subTest(field=field):
                changed = {**base, field: value}
                self.assertTrue(recovery.handle(self.r, changed)['status'].startswith('rejected:'))
                self.assertTrue(group_alive(self.p.pid))
        for phase in ('sent', 'send-intent', 'accepted', 'reserved'):
            self.journal(phase)
            observed = recovery.snapshot(self.cfg.state_dir, 'builder', self.a.id)
            changed = {**base, 'evidence_sha256': observed['evidence_sha256']}
            self.assertEqual(recovery.handle(self.r, changed)['status'], 'rejected:not-exact-received')
            self.assertTrue(group_alive(self.p.pid))

    def test_expired_unknown_or_changed_turn_request_keeps_group(self):
        request = self.request()['request']
        self.assertEqual(recovery.handle(self.r, {**request, 'expires': int(time.time()) - 1})['status'],
                         'rejected:expired')
        self.r.store.update(self.a, turns=3)
        self.assertEqual(recovery.handle(self.r, request)['status'], 'rejected:not-exact-running-turn')
        self.r.store.update(self.a, turns=2, state='unknown')
        self.assertEqual(recovery.handle(self.r, request)['status'], 'rejected:not-exact-running-turn')
        self.assertTrue(group_alive(self.p.pid))

    def test_ack_contradiction_keeps_writer(self):
        Path(self.intent['log_path']).write_text(json.dumps({'type': 'mesh_runner.prompt_ack',
            'token': self.intent['token'], 'sha256': self.intent['sha256']}) + '\n')
        self.assertEqual(self.apply(self.request())['status'], 'rejected:contradictory-ack')
        self.assertTrue(group_alive(self.p.pid))

    def test_malformed_native_event_keeps_writer(self):
        Path(self.intent['log_path']).write_text('[]\n')
        self.assertEqual(self.apply(self.request())['status'], 'rejected:evidence-unreadable')
        self.assertTrue(group_alive(self.p.pid))

    def test_cli_request_is_consumed_by_ordinary_owner_tick(self):
        import os
        key = self.root / 'fixture.key'
        key.write_text('fixture-key')
        key.chmod(0o600)
        config = self.root / 'runner.toml'
        config.write_text('[runner]\nmesh_url="https://mesh.example.test"\nstate_dir=' + json.dumps(str(self.cfg.state_dir)) +
            '\n[[agents]]\nname="builder"\nharness="claude"\nprofile_dir=' + json.dumps(str(self.root / 'profile')) +
            '\nkey_file=' + json.dumps(str(key)) + '\n')
        command = [sys.executable, '-m', 'mesh_runner.cli', 'unsent-owner-pause', '--config', str(config),
                   '--agent', 'builder', '--attempt', self.a.id]
        env = dict(os.environ, PYTHONPATH=os.environ['PYTHONPATH'])
        observed = subprocess.run(command, capture_output=True, text=True, env=env, timeout=10)
        self.assertEqual(observed.returncode, 0, observed.stdout + observed.stderr)
        value = json.loads(observed.stdout)
        request_id = str(uuid.uuid4())
        flags = ['--submit', '--request-id', request_id]
        for field in ('task', 'token', 'turn', 'pid', 'stamp', 'evidence_sha256'):
            flags.extend(['--' + field.replace('_', '-'), str(value[field])])
        stale = subprocess.run(command + [*flags, '--turn', '999'], capture_output=True, text=True, env=env, timeout=10)
        self.assertEqual(stale.returncode, 2)
        published = subprocess.run(command + flags, capture_output=True, text=True, env=env, timeout=10)
        self.assertEqual(published.returncode, 0, published.stdout + published.stderr)
        self.assertTrue(group_alive(self.p.pid))  # CLI publishes, never signals.
        self.r.tick()
        readback = subprocess.run(command + ['--request-id', request_id], capture_output=True, text=True, env=env, timeout=10)
        self.assertEqual(readback.returncode, 0, readback.stdout + readback.stderr)
        self.assertEqual(json.loads(readback.stdout)['status'], 'paused:proven-unsent')
        self.assertTrue(recovery.held(self.r, self.r.store.get(self.a.id)))
        self.assert_pending()

    def test_send_race_after_snapshot_never_releases_writer(self):
        # Real child crosses the durable send fence when signalled, before owner kills it.
        self.p.terminate()
        self.p.wait(timeout=5)
        code = ('import os,signal,time,pathlib; '
                'signal.signal(signal.SIGUSR1, lambda *a: pathlib.Path(' + repr(str(interactive.delivery_path(
                    self.directory, self.a.id))) + ').write_text(' + repr(json.dumps({
                    'token': self.intent['token'], 'sha256': self.intent['sha256'], 'phase': 'send-intent'})) + ')); '
                'print("ready",flush=True); time.sleep(120)')
        child = subprocess.Popen([sys.executable, '-c', code], start_new_session=True, stdout=subprocess.PIPE, text=True)
        self.children.append(child)
        self.assertEqual(child.stdout.readline().strip(), 'ready')
        self.r.procs[self.a.id] = child
        self.r.store.update(self.a, pid=child.pid, stamp=proc_stamp(child.pid))
        submitted = self.request()
        interrupt_group(child.pid, signal.SIGUSR1)
        deadline = time.monotonic() + 2
        while interactive.read_delivery(self.directory, self.a.id)['phase'] != 'send-intent':
            self.assertLess(time.monotonic(), deadline)
            time.sleep(.01)
        self.assertEqual(self.apply(submitted)['status'], 'rejected:evidence-changed')
        self.assertTrue(group_alive(child.pid))
