import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mesh_runner import interactive, ops_review, protected_pi_review as review
from mesh_runner.adapters.base import Adapter, Launch, LaunchProbeDenied


TASK = '7fa4756f-96a5-4fbd-a749-50ffa083a64a'
RESULT = '00000000-0000-4000-8000-000000000002'
AGENT = '00000000-0000-4000-8000-000000000003'
LANE = 'relay-reviewer-claude'
PROFILE = 'neurohub/gemini/api'
GENERATION = '1797360000.1'
DRIFTED_GENERATION = '1797360000.2'


def current_authority():
    now = datetime.now(timezone.utc)
    subject = {'task_id': TASK, 'result_id': RESULT, 'reviewer_id': AGENT, 'lane': LANE,
               'profile': PROFILE, 'reviewer_family': 'google'}
    gate = {'RES_PROFILE': PROFILE, 'RES_TASK_ROUTE': PROFILE, 'RES_TASK_ROUTE_GENERATION': GENERATION,
            ops_review.GATE_HEAD: f'ops-result:{RESULT}',
            ops_review.GATE_RECEIPT: json.dumps({**subject,
                'author_id': '00000000-0000-4000-8000-000000000004', 'author_family': 'codex',
                'author_attempt_id': '00000000-0000-4000-8000-000000000005',
                'checked_at': (now - timedelta(seconds=1)).isoformat(),
                'expires_at': (now + timedelta(minutes=5)).isoformat()})}
    return subject, gate


class ProtectedPiReviewTests(unittest.TestCase):
    def test_exact_receipt_requires_boundary_and_signed_dispatch(self):
        _, gate = current_authority()
        run = SimpleNamespace(agent=SimpleNamespace(name=LANE), agent_id=AGENT,
                              cfg=SimpleNamespace(guarded_reload=None))
        attempt = SimpleNamespace(task_id=TASK, mode='review')
        self.assertTrue(review.required(gate))
        self.assertFalse(review.required({'RES_PROFILE': PROFILE}))
        self.assertTrue(review.required({}, task_id=TASK, lane=LANE))
        self.assertIsNone(review.authorize(run, attempt, 'pi', {}, gate, None))
        self.assertIsNone(review.authorize(run, attempt, 'pi', {}, gate, SimpleNamespace(digest='0' * 64)))

    def test_drift_in_receipt_harness_and_mode_holds_before_assets(self):
        subject, gate = current_authority()
        run = SimpleNamespace(agent=SimpleNamespace(name=LANE), agent_id=AGENT,
                              cfg=SimpleNamespace(guarded_reload=object()))
        attempt = SimpleNamespace(task_id=TASK, mode='review')
        policy = SimpleNamespace(digest='0' * 64)
        approval = {**subject, 'harness': 'pi', 'boundary_sha256': policy.digest, 'route_generation': GENERATION}
        env = {'MESH_RUNNER_NEUROHUB_ACCOUNT': 'neurohub/gemini', 'MESH_RUNNER_NEUROHUB_WORK': '1',
               'MESH_RUNNER_NEUROHUB_PILOT': '1', 'MESH_RUNNER_NEUROHUB_ROUTE_GENERATION': GENERATION}
        with patch.object(review, 'read_binding', return_value=approval):
            self.assertEqual(review.authorize(run, attempt, 'pi', env, gate, policy), approval)
            self.assertIsNone(review.authorize(run, attempt, 'opencode', env, gate, policy))
            self.assertIsNone(review.authorize(run, attempt, 'pi', {}, gate, policy))
            self.assertIsNone(review.authorize(run, attempt, 'pi', env, {**gate, 'RES_PROFILE': 'other/api'}, policy))
            self.assertIsNone(review.authorize(run, attempt, 'pi', env, {**gate, 'RES_TASK_ROUTE_GENERATION': DRIFTED_GENERATION}, policy))
            changed_env = {**env, 'MESH_RUNNER_NEUROHUB_ROUTE_GENERATION': DRIFTED_GENERATION}
            changed_gate = {**gate, 'RES_TASK_ROUTE_GENERATION': DRIFTED_GENERATION}
            self.assertIsNone(review.authorize(run, attempt, 'pi', changed_env, changed_gate, policy))
            self.assertIsNone(review.authorize(run, attempt, 'pi', env, {'RES_TASK_ROUTE_GENERATION': GENERATION}, policy))
            attempt.mode = 'execute'
            self.assertIsNone(review.authorize(run, attempt, 'pi', env, gate, policy))

    def test_bridge_closure_accepts_read_only_modules_and_executable_entry(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        tmp_path = Path(directory.name)
        files = {
            'neurohub-cli': b'#!/opt/homebrew/bin/python3.12\n',
            'neurohub_review_pi.py': b'pass\n',
            'mesh-runner-gate.py': b'pass\n',
            'fiddler.py': b'#' * (1100 * 1024),
        }
        for name in files:
            (tmp_path / name).touch()

        def read(path, *, mode, max_size):
            self.assertEqual(mode, (0o555 if path.name == 'neurohub-cli' else 0o444))
            content = files[path.name]
            self.assertLessEqual(len(content), max_size)
            return content

        with patch.object(review.launch_guard, 'read_root_projection', side_effect=read):
            self.assertEqual(len(review._bridge(tmp_path)), 64)

    def test_protected_bridge_uses_the_registered_prompt_supervisor(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        tmp_path = Path(directory.name)
        prompt, token = 'leased input', 'fixture-token'
        digest = hashlib.sha256(prompt.encode()).hexdigest()
        log_path = tmp_path / 'native.log'
        code = 'import os,sys; print(os.environ["' + review.HANDOFF + '"]); print(sys.stdin.read())'
        launch = Launch([sys.executable, '-I', '-S', '-B', '-c', code], tmp_path, {
            '_MESH_RUNNER_PROMPT_INTENT': token, '_MESH_RUNNER_PROMPT_SHA256': digest,
            review.HANDOFF: 'local proof',
        }, prompt, protected_bridge=True)
        adapter = Adapter(sys.executable)
        with self.assertRaisesRegex(LaunchProbeDenied, 'protected_bridge_requires_supervisor'):
            adapter.spawn(launch, log_path)
        self.assertFalse(log_path.exists())

        registered = []
        launch.gate_path = interactive.delivery_path(tmp_path, 'fixture')
        launch.before_input = lambda: registered.append('input')
        launch.on_created = lambda proc: registered.append('registered')
        interactive.write_delivery(tmp_path, 'fixture', {'token': token, 'sha256': digest, 'phase': 'reserved'})
        proc = adapter.spawn(launch, log_path)
        self.assertEqual(proc.wait(timeout=5), 0)
        self.assertEqual(registered, ['registered', 'input'])
        self.assertEqual(log_path.read_text().splitlines(), ['local proof', prompt])
