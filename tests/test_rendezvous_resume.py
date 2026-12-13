"""Ordinary Runner resume with real SQLite, supervisor and external native CLI."""
import copy
import json
import tempfile
import time
import uuid
from pathlib import Path

from fakes import FakeMesh, task
from test_headless_spawn_gate import BoundaryCodex, HeadlessFixture, NATIVE
from mesh_runner import lane_write_policy, rendezvous_requests as requests
from mesh_runner import workspace_requests as spool
from mesh_runner.rendezvous import digest, exchange


JOIN = r'''
match = re.search(r'^RUNTIME_RENDEZVOUS (\{[^\n]+\})$', prompt, re.M)
if match:
    if '--fixture-metadata-only' not in args:
        sys.exit(71)
    import socket
    spec = json.loads(match.group(1))
    with socket.socket(socket.AF_UNIX) as s:
        s.connect(spec['endpoint'])
        s.sendall((json.dumps({'version': 1, 'op': 'join',
                              'rendezvous_id': spec['rendezvous_id']}) + '\n').encode())
        reply = s.makefile('rb').readline()
        record('rendezvous-replies.jsonl', json.loads(reply))
    sys.exit(0)
'''


class HandshakeFixtureCodex(BoundaryCodex):
    """External fixed-function fixture, without a model or business tools.

    This does not certify Codex confinement. The production adapter deliberately
    refuses until its native tool boundary has a separate implementation.
    """
    def metadata_rendezvous_argv(self, argv, env, spec):
        return [*argv, '--fixture-metadata-only']


class ResumeTests(HeadlessFixture):
    def setUp(self):
        super().setUp()
        # Darwin's default temporary root can exceed sockaddr_un.sun_path.
        # Keep only the socket/state fixture short, without changing TMPDIR.
        self.socket_root = tempfile.TemporaryDirectory(prefix='rvr-', dir='/tmp')
        self.addCleanup(self.socket_root.cleanup)
        self.cfg.state_dir = Path(self.socket_root.name) / 'state'

    def prepared(self, bounded=True):
        self.configure('codex')
        if bounded:
            self.adapter = HandshakeFixtureCodex(str(self.native))
            self.adapter.stage = ''
            self.adapter.witness = self.root / 'boundary.json'
        # The external CLI fixture executes only the metadata join instruction.
        self.native.write_text('#!%s\n%s' % (self.native.read_text().splitlines()[0][2:],
            NATIVE.replace("mode = os.environ.get('HEADLESS_TERMINAL', '')", JOIN +
                           "\nmode = os.environ.get('HEADLESS_TERMINAL', '')")))
        t = task(903, cat='in_progress')
        r = self.runner(FakeMesh([t]))
        a = self.prepare(r, t)
        r._resume_one(a)
        r.procs[a.id].wait(timeout=8)
        r._settle_attempt(r.store.get(a.id))
        a = r.store.get(a.id)
        self.assertEqual(a.state, 'ready')
        # A confined native session file is required, rather than a permissive
        # session_known fallback. Content is irrelevant to the native boundary.
        sessions = self.root / '.codex' / 'sessions'
        sessions.mkdir(parents=True, exist_ok=True)
        (sessions / ('rollout-fixture-' + a.session_id + '.jsonl')).write_text('{}\n')
        wait = {'kind': 'shared_result', 'started': '2026-12-04T00:00:00Z',
                'target_task_id': str(uuid.uuid4()), 'result_name': 'business-result'}
        r.store.update(a, state='waiting', wait=wait, wake_text='BUSINESS_WORK_MUST_STAY_BLOCKED',
                       pid=0, stamp='')
        now = int(time.time())
        req = dict(version=1, request_id=str(uuid.uuid4()), agent='builder', task=a.task_id,
                   attempt=a.id, session=a.session_id, generation=spool.generation(a),
                   checkout_generation=a.checkout['generation'], wait_sha256=digest(wait),
                   owner_url='https://example.test/decision', created=now, expires=now + 90)
        return r, a, req

    def test_unrestricted_native_cannot_start_a_metadata_continuation(self):
        r, a, req = self.prepared(bounded=False)
        original = copy.deepcopy(a.wait)
        self.assertTrue(a.workspaces)  # A writable task, not the existing read-only branch.
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        r._resume_one(r.store.get(a.id))
        after = r.store.get(a.id)
        try:
            self.assertEqual(after.state, 'waiting')
            self.assertEqual(after.wait, original)
            self.assertIsNone(requests.active(r.store, after))
            self.assertEqual(len(self.records('starts')), 1)
        finally:
            proc = r.procs.get(a.id)
            if proc is not None and proc.poll() is None:
                proc.rendezvous_cancel()
                proc.wait(timeout=8)

    def test_existing_wait_gets_one_real_held_metadata_resume_then_returns_to_wait(self):
        r, a, req = self.prepared()
        original = copy.deepcopy(a.wait)
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        r._resume_one(r.store.get(a.id))
        current = r.store.get(a.id)
        self.assertEqual(current.state, 'running')
        record = requests.active(r.store, current)
        self.assertEqual(record['phase'], 'claimed')
        endpoint = r.cfg.state_dir / 'rv' / (req['request_id'].replace('-', '') + '.sock')
        held = exchange(str(endpoint), dict(version=1, op='observe', rendezvous_id=req['request_id']))
        self.assertEqual(held['state'], 'held')
        self.assertEqual(held['identity']['binding']['session'], a.session_id)
        self.assertIsNone(r.procs[a.id].poll())
        text = self.records('prompts')[-1]
        self.assertNotIn('BUSINESS_WORK_MUST_STAY_BLOCKED', text)
        self.assertNotIn('continue after exact failed pipeline', text)
        r.procs[a.id].rendezvous_cancel()
        r.procs[a.id].wait(timeout=8)
        r._settle_attempt(r.store.get(a.id))
        after = r.store.get(a.id)
        self.assertEqual(after.state, 'waiting')
        self.assertEqual(after.wait, original)
        self.assertEqual(after.session_id, a.session_id)
        self.assertEqual(after.turns, a.turns + 1)
        self.assertIsNone(requests.active(r.store, after))
        self.assertFalse(endpoint.exists())
        self.assertEqual(r._runtime_rendezvous_request(req), 'rejected_used')
        self.assertEqual(len(self.records('starts')), 2)

    def test_wrong_session_cannot_queue_or_start_metadata_resume(self):
        r, a, req = self.prepared()
        self.assertEqual(r._runtime_rendezvous_request(dict(req, session=str(uuid.uuid4()))),
                         'rejected_identity')
        self.assertEqual(r.store.get(a.id).state, 'waiting')
        self.assertEqual(len(self.records('starts')), 1)

    def test_write_boundary_refuses_new_and_already_armed_metadata_resumes(self):
        r, a, req = self.prepared()
        original = copy.deepcopy(a.wait)
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        witness = self.root.resolve() / 'boundary.json'
        witness.touch()
        r._lane_write_policy = lane_write_policy.LaneWritePolicy(
            lane_write_policy.profile([witness]), witness)
        new_req = dict(req, request_id=str(uuid.uuid4()))
        self.assertEqual(r._runtime_rendezvous_request(new_req), 'rejected_lane_write_boundary')
        r._resume_one(r.store.get(a.id))
        after = r.store.get(a.id)
        self.assertEqual(after.state, 'waiting')
        self.assertEqual(after.wait, original)
        self.assertIsNone(requests.active(r.store, after))
        self.assertEqual(len(self.records('starts')), 1)

    def test_long_endpoint_refuses_before_native_start_and_restores_wait(self):
        # Deliberately model a long macOS TMPDIR; it must fail closed even
        # though ordinary state/log files work at this path.
        self.cfg.state_dir = self.root / ('long-temporary-root-' * 6) / 'state'
        r, a, req = self.prepared()
        before = copy.deepcopy(a.wait)
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        from mesh_runner.rendezvous import Refused
        with self.assertRaisesRegex(Refused, 'endpoint_too_long'):
            r._resume_one(r.store.get(a.id))
        after = r.store.get(a.id)
        self.assertEqual(after.state, 'waiting')
        self.assertEqual(after.wait, before)
        self.assertIsNone(requests.active(r.store, after))
        self.assertEqual(len(self.records('starts')), 1)

    def test_human_gate_refuses_request_without_changing_original_wait(self):
        r, a, req = self.prepared()
        before = copy.deepcopy(r.store.get(a.id))
        r.mesh.tasks[a.task_id]['human_gate'] = True
        self.assertEqual(r._runtime_rendezvous_request(req), 'rejected_human_gate')
        self.assertEqual(r.store.get(a.id), before)
        self.assertIsNone(requests.active(r.store, a))
        self.assertEqual(len(self.records('starts')), 1)

    def test_freshness_reads_current_workspace_even_with_old_attempt_object(self):
        r, a, req = self.prepared()
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        a = r.store.get(a.id)
        record = requests.claim(r.store, a, r._rendezvous_context(a))
        self.assertTrue(r._rendezvous_fresh(a, record))
        other = r.store.get(a.id)
        r.store.update(other, workspaces=['/different/workspace'])
        self.assertFalse(r._rendezvous_fresh(a, record))
        r._resume_one(r.store.get(a.id))
        self.assertEqual(len(self.records('starts')), 1)
        self.assertEqual(r.store.get(a.id).wait, record['wait'])

    def test_profile_drift_cancels_concrete_child_without_starting_business_turn(self):
        r, a, req = self.prepared()
        self.assertEqual(r._runtime_rendezvous_request(req), 'armed')
        r._resume_one(r.store.get(a.id))
        proc = r.procs[a.id]
        endpoint = r.cfg.state_dir / 'rv' / (req['request_id'].replace('-', '') + '.sock')
        held = exchange(str(endpoint), dict(version=1, op='observe', rendezvous_id=req['request_id']))
        self.assertEqual(held['state'], 'held')
        r.agent.codex_profile = 'different-profile'
        r._maintain_rendezvous()
        proc.wait(timeout=8)
        r._maintain_rendezvous()
        after = r.store.get(a.id)
        self.assertEqual(after.state, 'waiting')
        self.assertEqual(after.wait, a.wait)
        self.assertIsNone(requests.active(r.store, after))
        self.assertFalse(endpoint.exists())
        r._resume_one(after)
        self.assertEqual(len(self.records('starts')), 2)
