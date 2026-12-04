"""Named trigger waits use the bridge attempt, never the downstream outcome."""
import copy
import datetime as dt
import unittest

from fakes import FakeGitLab, FakeMesh, task, wait_pipeline, write_replies
from mesh_runner.wake import (GitLab, JOB_PAGES, UnknownJobs, ci_attempt_baseline,
                              named_jobs_state)
from test_runner import Bench

TARGET = 'g/app#43292'
NAME = 'trigger:prod-contenthub'
SHA = 'a' * 40


def bridge(status='running', ident=976405):
    return dict(id=ident, name=NAME, status=status,
                created_at='2026-01-01T00:00:00Z',
                downstream_pipeline=dict(id=43299, status='manual'))


# mock: external boundary — GitLab responses; Runner and SQLite remain real.
class BridgeGitLab(FakeGitLab):
    def __init__(self):
        super().__init__()
        self.bridges = [bridge()]
        self.bridge_error = None
        self.pipeline_rows[TARGET] = dict(id=43292, sha=SHA, status='running')
        self.jobs[TARGET] = [dict(id=976400, name='test', status='success')]

    def pipeline_bridges(self, target):
        if self.bridge_error:
            raise self.bridge_error
        return copy.deepcopy(self.bridges)


class BridgeState(unittest.TestCase):
    def setUp(self):
        self.gl = BridgeGitLab()

    def test_exact_bridge_success_does_not_require_manual_child(self):
        self.gl.bridges[0]['status'] = 'success'
        self.assertEqual(named_jobs_state(self.gl, TARGET, 43292, [NAME], 'manual'),
                         ('success', NAME + '=976405', {NAME: 'success'}))

    def test_ordinary_job_and_missing_name(self):
        self.assertEqual(named_jobs_state(self.gl, TARGET, 43292, ['test'])[0], 'success')
        with self.assertRaises(UnknownJobs):
            named_jobs_state(self.gl, TARGET, 43292, ['absent'])

    def test_failed_bridge_is_not_success(self):
        self.gl.bridges[0]['status'] = 'failed'
        self.assertEqual(named_jobs_state(self.gl, TARGET, 43292, [NAME])[0], 'failed')

    def test_ambiguous_bridge_or_job_collision_is_unreadable(self):
        for collision in ('bridge', 'job'):
            with self.subTest(collision=collision):
                gl = BridgeGitLab()
                if collision == 'bridge':
                    gl.bridges.append(bridge('success', 976406))
                else:
                    gl.jobs[TARGET].append(dict(id=976406, name=NAME, status='success'))
                with self.assertRaises(ValueError):
                    named_jobs_state(gl, TARGET, 43292, [NAME])
                with self.assertRaises(ValueError):
                    ci_attempt_baseline(gl, 'pipeline', TARGET,
                        dict(sha=SHA, pipeline=43292, jobs=[NAME]),
                        '2026-01-01T00:01:00Z', 'wait-one')

    def test_pin_baseline_and_reject_foreign_retry(self):
        contract = dict(sha=SHA, pipeline=43292, jobs=[NAME])
        bound = ci_attempt_baseline(self.gl, 'pipeline', TARGET, contract,
                                    '2026-01-01T00:01:00Z', 'wait-one')
        self.assertEqual(bound['jobs'], {NAME: 976405})
        self.gl.bridges = [bridge('success', 976406)]
        with self.assertRaises(UnknownJobs):
            named_jobs_state(self.gl, TARGET, 43292, [NAME], attempts=bound['jobs'])

    def test_completion_crossing_baseline_pins_bridge_but_later_retry_does_not(self):
        self.gl.bridges[0].update(status='success', finished_at='2026-01-01T00:02:00Z')
        contract = dict(sha=SHA, pipeline=43292, jobs=[NAME])
        bound = ci_attempt_baseline(self.gl, 'pipeline', TARGET, contract,
                                    '2026-01-01T00:01:00Z', 'wait-one')
        self.assertEqual(bound['jobs'], {NAME: 976405})
        self.gl.bridges[0].update(id=976406, created_at='2026-01-01T00:01:01Z')
        self.assertIsNone(ci_attempt_baseline(self.gl, 'pipeline', TARGET, contract,
                                            '2026-01-01T00:01:00Z', 'wait-one'))

    def test_unreadable_bridge_blocks_ordinary_job_too(self):
        self.gl.bridge_error = TimeoutError('bridges unavailable')
        with self.assertRaises(TimeoutError):
            named_jobs_state(self.gl, TARGET, 43292, ['test'])


class BridgeDelivery(Bench):
    def setup_bridge_wait(self, unreadable=False):
        t = task(1)
        gl = BridgeGitLab()
        if unreadable:
            gl.bridge_error = TimeoutError('registration read unavailable')
        r = self.runner(FakeMesh([t]), gl)
        r.refresh_me()
        write_replies(self.replies, {t['id'][:8]: wait_pipeline(
            'g/app', 43292, until='green', jobs=[NAME], after_sha=SHA,
            after_pipeline_id=43292, after_status='running')})
        self.assertEqual(r.start_new(1), 0)
        a = self.finish_turn(r)
        self.assertEqual(a.state, 'waiting')
        if unreadable:
            self.assertTrue(a.wait['ci_change']['attempt']['pending'])
        else:
            self.assertEqual(a.wait['ci_change']['attempt']['jobs'], {NAME: 976405})
        return r, a, gl

    def test_registration_restart_and_exact_success(self):
        r, a, gl = self.setup_bridge_wait()
        r._wake_one(a)
        self.assertEqual(a.state, 'waiting')
        gl.bridges[0]['status'] = 'success'
        gl.pipeline_rows[TARGET]['status'] = 'manual'
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn(NAME + '=976405', saved.wake_text)
        self.assertIn('success', saved.wake_text)
        self.assertNotIn('43299', saved.wake_text)

    def test_disappeared_attempt_and_foreign_success_stay_waiting(self):
        r, a, gl = self.setup_bridge_wait()
        for rows in ([], [bridge('success', 976406)]):
            gl.bridges = rows
            r._wake_one(a)
            self.assertEqual(a.state, 'waiting')
        gl.bridges = [bridge('success')]
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')

    def test_failed_bridge_delivers_action_required_not_green(self):
        r, a, gl = self.setup_bridge_wait()
        gl.bridges[0]['status'] = 'failed'
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')
        self.assertIn('action required', a.wake_text)
        self.assertIn('success predicate is not met', a.wake_text)

    def test_failed_registration_never_adopts_later_retry(self):
        r, a, gl = self.setup_bridge_wait(unreadable=True)
        at = dt.datetime.fromisoformat(a.wait['since'])
        gl.bridge_error = None
        gl.bridges = [dict(bridge('success', 976406),
                           created_at=(at + dt.timedelta(seconds=1)).isoformat(),
                           finished_at=(at + dt.timedelta(seconds=2)).isoformat())]
        r._wake_one(a)
        self.assertEqual(a.state, 'waiting')
        self.assertTrue(a.wait['ci_change']['attempt']['pending'])
        gl.bridges = [dict(bridge('success'),
                           finished_at=(at + dt.timedelta(seconds=1)).isoformat())]
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')
        self.assertIn(NAME + '=976405', a.wake_text)

    def test_incomplete_recheck_keeps_wait(self):
        r, a, gl = self.setup_bridge_wait()
        gl.bridges[0]['status'] = 'success'
        gl.bridge_error = TimeoutError('partial read')
        with self.assertRaises(TimeoutError):
            r._wake_one(a)  # transport failures are retained by the outer observer
        self.assertEqual(r.store.get(a.id).state, 'waiting')


class BridgeReader(unittest.TestCase):
    def api(self, responses):
        class API(GitLab):
            def get(self, path):
                paths.append(path)
                return responses.pop(0)
        paths = []
        return API('https://git.example', 'stub'), paths

    def test_bridge_pagination(self):
        gl, paths = self.api([[bridge() for _ in range(100)], [bridge('success', 976406)]])
        self.assertEqual(len(gl.pipeline_bridges(TARGET)), 101)
        self.assertIn('page=2', paths[-1])

    def test_malformed_bridge_response_fails_closed(self):
        for row in ({}, None, [None], [dict(id=976405, status='success')]):
            with self.subTest(row=row):
                gl, _ = self.api([row])
                with self.assertRaises(ValueError):
                    gl.pipeline_bridges(TARGET)

    def test_page_limit_fails_closed_for_both_sources(self):
        for reader in ('pipeline_jobs', 'pipeline_bridges'):
            with self.subTest(reader=reader):
                gl, _ = self.api([[bridge() for _ in range(100)] for _ in range(JOB_PAGES)])
                with self.assertRaises(ValueError):
                    getattr(gl, reader)(TARGET)
