"""A repeated pipeline result belongs to the declared wait and exact job attempt."""
import copy
import datetime as dt
import sqlite3

from fakes import FakeGitLab, FakeMesh, calls, task, wait_mr, wait_pipeline, write_replies
from mesh_runner.wake import GitLab, ci_attempt_baseline, ci_change_event, ci_delivery_key, typed_event
from test_runner import Bench


class CIAttemptDelivery(Bench):
    TARGET = 'g/app#41496'
    SHA = 'a' * 40

    def setup_wait(self, jobs=(), before_settle=None, mr=False, until='green'):
        t = task(1)
        gl = FakeGitLab()
        gl.pipeline_rows[self.TARGET] = dict(id=41496, sha=self.SHA, status='running')
        gl.jobs[self.TARGET] = [dict(id=939651, name='deploy', status='success'),
                                dict(id=940069, name='rollback', status='running')]
        if mr:
            gl.mr_rows['g/app!7'] = dict(state='opened', sha=self.SHA,
                                        head_pipeline=dict(gl.pipeline_rows[self.TARGET]))
        r = self.runner(FakeMesh([t]), gl)
        r.refresh_me()
        r.store.mark(self.agent.name, t['id'], ci_delivery_key(self.TARGET, 41496),
                     f'{self.SHA}:41496:success')
        turn = (wait_mr('g/app', 7, until=until, jobs=jobs,
                        after_sha=self.SHA, after_pipeline_id=41496, after_status='running') if mr else
                wait_pipeline('g/app', 41496, until=until, jobs=jobs,
                              after_sha=self.SHA, after_pipeline_id=41496, after_status='running'))
        write_replies(self.replies, {t['id'][:8]: turn})
        self.assertEqual(r.start_new(1), 0)
        if before_settle:
            self.assertEqual(next(iter(r.procs.values())).wait(timeout=10), 0)
            before_settle(gl)
        a = self.finish_turn(r)
        self.assertEqual(a.state, 'waiting')
        # The old receipt survived registration in the incident's race.
        r.store.mark(self.agent.name, t['id'], ci_delivery_key(self.TARGET, 41496),
                     f'{self.SHA}:41496:success')
        return r, a, t, gl

    def succeed(self, gl):
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        gl.jobs[self.TARGET][1]['status'] = 'success'

    def add_optional_jobs(self, gl):
        gl.jobs[self.TARGET].extend(dict(id=940070 + n, name=f'optional-{n}',
                                        status='created', allow_failure=True)
                                    for n in range(4))

    def test_new_ordinary_wait_binds_only_required_attempts(self):
        r, a, t, gl = self.setup_wait(before_settle=self.add_optional_jobs, until='changed')
        self.assertEqual(a.wait['ci_change']['attempt']['jobs'], {'rollback': 940069})
        self.succeed(gl)
        for job, status in zip(gl.jobs[self.TARGET][2:], ('manual', 'created', 'skipped', 'failed')):
            job['status'] = status
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertIn('940069', a.wake_text)
        self.assertIn('success (change)', a.wake_text)

    def test_saved_ordinary_wait_ignores_optional_states_after_restart_and_deduplicates(self):
        r, a, t, gl = self.setup_wait(before_settle=self.add_optional_jobs, until='changed')
        # Real persisted pre-upgrade contract: it pinned optional created jobs too.
        legacy = copy.deepcopy(a.wait)
        legacy['ci_change']['attempt']['jobs'].update(
            {job['name']: job['id'] for job in gl.jobs[self.TARGET][2:]})
        r.store.update(a, wait=legacy)
        self.succeed(gl)
        for job, status in zip(gl.jobs[self.TARGET][2:], ('manual', 'created', 'skipped', 'failed')):
            job['status'] = status
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('rollback=940069', saved.wake_text)
        self.assertEqual(saved.wait['ci_change'], legacy['ci_change'])
        reader = lambda key: restarted._ci_delivered(t['id'], key)
        self.assertEqual(typed_event(gl, 'pipeline', self.TARGET, saved.wait, reader), '')
        newer = copy.deepcopy(saved.wait)
        newer['ci_change']['attempt']['generation'] = 'another-wait'
        self.assertIn('success', typed_event(gl, 'pipeline', self.TARGET, newer, reader))
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        self.assertEqual(self.finish_turn(restarted).id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_explicit_optional_job_keeps_its_own_result_predicate(self):
        r, a, t, gl = self.setup_wait(jobs=('optional-0',), before_settle=self.add_optional_jobs)
        self.assertEqual(a.wait['ci_change']['attempt']['jobs'], {'optional-0': 940070})
        self.succeed(gl)
        for status in ('created', 'manual', 'failed', 'success'):
            with self.subTest(status=status):
                gl.jobs[self.TARGET][2]['status'] = status
                event = ci_change_event(gl, 'pipeline', self.TARGET, a.wait['ci_change'])
                self.assertEqual(bool(event), status == 'success')
                changed = dict(a.wait['ci_change'], predicate='change')
                event = ci_change_event(gl, 'pipeline', self.TARGET, changed)
                self.assertEqual(bool(event), status != 'created')
                if event:
                    self.assertIn(f'finished: {status}', event)

    def test_optional_retry_cannot_replace_required_pinned_result(self):
        r, a, t, gl = self.setup_wait(before_settle=self.add_optional_jobs, until='changed')
        legacy = copy.deepcopy(a.wait)
        legacy['ci_change']['attempt']['jobs']['optional-0'] = 940070
        r.store.update(a, wait=legacy)
        self.succeed(gl)
        pinned = gl.jobs[self.TARGET][1]
        gl.jobs[self.TARGET][1] = dict(id=940075, name='rollback', status='success', allow_failure=True)
        gl.retried_jobs[self.TARGET] = [pinned]
        gl.jobs[self.TARGET][2]['status'] = 'manual'
        for status in ('manual', 'failed'):
            with self.subTest(status=status):
                pinned.update(status=status, allow_failure=False)
                r._wake_one(a)
                self.assertEqual(r.store.get(a.id).state, 'waiting')
        pinned['status'] = 'success'
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertIn('rollback=940069', a.wake_text)
        self.assertNotIn('940075', a.wake_text)

    def test_saved_detail_uses_pinned_success_instead_of_latest_failed_retry(self):
        r, a, t, gl = self.setup_wait(jobs=('rollback',))
        gl.pipeline_rows[self.TARGET]['status'] = 'failed'
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='failed'),
                                dict(id=940071, name='unrelated', status='failed')]
        gl.retried_jobs[self.TARGET] = [dict(id=940069, name='rollback', status='success')]
        traces = []
        # mock: external boundary — GitLab trace endpoint; SQLite and wake delivery are real.
        gl.job_trace_tail = lambda target, job: traces.append(job) or f'trace for {job}'
        r._wake_one(a)
        saved = r.store.get(a.id)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('The runner already read the result', saved.wake_text)
        self.assertIn('940069', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)
        self.assertNotIn('940071', saved.wake_text)
        self.assertIn('jobs: 1 success', saved.wake_text)
        self.assertEqual(traces, [])
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        gl.pipeline_errors[self.TARGET] = TimeoutError('offline after READY')
        gl.jobs.clear()
        gl.retried_jobs.clear()
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        self.assertEqual(self.finish_turn(restarted).id, a.id)
        self.assertIn('jobs: 1 success', calls(self.calls)[1]['prompt'])
        self.assertNotIn('940070', calls(self.calls)[1]['prompt'])
        self.assertEqual(traces, [])

    def test_automatic_pipeline_attempt_detail_excludes_latest_retry(self):
        r, a, t, gl = self.setup_wait()
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='failed')]
        gl.retried_jobs[self.TARGET] = [dict(id=940069, name='rollback', status='success')]
        r._wake_one(a)
        saved = r.store.get(a.id)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('rollback=940069', saved.wake_text)
        self.assertIn('jobs: 1 success', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)

    def test_saved_failure_detail_and_trace_use_only_the_observed_attempt(self):
        r, a, t, gl = self.setup_wait(jobs=('rollback',))
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='success')]
        gl.retried_jobs[self.TARGET] = [dict(id=940069, name='rollback', status='failed')]
        traces = []
        # mock: external boundary — GitLab trace endpoint.
        gl.job_trace_tail = lambda target, job: traces.append((target, job)) or f'trace for {job}'
        r._wake_one(a)
        saved = r.store.get(a.id)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('job 940069', saved.wake_text)
        self.assertIn('trace for 940069', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)
        self.assertEqual(traces, [(self.TARGET, 940069)])

    def test_mr_detail_keeps_observed_head_when_it_moves_during_job_read(self):
        r, a, t, gl = self.setup_wait(jobs=('rollback',), mr=True)
        self.succeed(gl)
        gl.mr_rows['g/app!7']['head_pipeline']['status'] = 'success'
        original = gl.pipeline_job_attempts

        # mock: external boundary — a push reaches GitLab between the MR and jobs reads.
        def move_head(target):
            jobs = original(target)
            gl.mr_rows['g/app!7'] = dict(state='opened', sha='b' * 40,
                head_pipeline=dict(id=41497, sha='b' * 40, status='failed'))
            gl.pipeline_rows['g/app#41497'] = dict(id=41497, sha='b' * 40, status='failed')
            gl.jobs['g/app#41497'] = [dict(id=940070, name='rollback', status='failed')]
            # Also mutate the old provider row after it was read.
            gl.pipeline_rows[self.TARGET]['status'] = 'failed'
            return jobs

        gl.pipeline_job_attempts = move_head
        r._wake_one(a)
        saved = r.store.get(a.id)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('The runner already read the result', saved.wake_text)
        self.assertIn(f'head {self.SHA[:12]}', saved.wake_text)
        self.assertIn(f'pipeline {self.TARGET}: success', saved.wake_text)
        self.assertNotIn('41497', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)
        self.assertNotIn('b' * 12, saved.wake_text)

    def test_success_after_old_success_is_delivered_once_on_same_attempt(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertIn('940069', a.wake_text)
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        # READY is the durable outbox, even if CI is unavailable after restart.
        gl.pipeline_rows.clear()
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        resumed = self.finish_turn(restarted)
        self.assertEqual(resumed.id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)  # initial wait + one continuation

    def test_old_job_and_unrelated_success_cannot_satisfy_current_wait(self):
        r, a, t, gl = self.setup_wait()
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        for jobs in ([dict(id=939651, name='rollback', status='success')],
                     [dict(id=940070, name='other', status='success')],
                     [dict(id=940070, name='rollback', status='success')],
                     [dict(id=940069, name='rollback', status='running')]):
            gl.jobs[self.TARGET] = jobs
            r._wake_one(a)
            self.assertEqual(r.store.get(a.id).state, 'waiting')
        gl.jobs[self.TARGET] = [dict(id=940069, name='rollback', status='success')]
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')

    def test_restart_before_observation_keeps_exact_attempt(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('940069', saved.wake_text)

    def test_created_job_keeps_identity_and_generation_across_restart(self):
        r, a, t, gl = self.setup_wait(
            before_settle=lambda g: g.jobs[self.TARGET][1].update(status='created'))
        self.assertEqual(a.wait['ci_change']['attempt']['jobs'], {'rollback': 940069})
        self.succeed(gl)
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('rollback=940069', saved.wake_text)
        reader = lambda key: restarted._ci_delivered(t['id'], key)
        self.assertEqual(typed_event(gl, 'pipeline', self.TARGET, saved.wait, reader), '')
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        self.assertEqual(self.finish_turn(restarted).id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_empty_job_list_still_scopes_pipeline_delivery_to_wait_generation(self):
        r, a, t, gl = self.setup_wait(before_settle=lambda g: g.jobs.clear())
        self.assertTrue(a.wait['ci_change']['generation'])
        self.assertNotIn('attempt', a.wait['ci_change'])
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        reader = lambda key: r._ci_delivered(t['id'], key)
        self.assertEqual(typed_event(gl, 'pipeline', self.TARGET, a.wait, reader), '')
        self.assertEqual(str(reader(ci_delivery_key(self.TARGET, 41496))),
                         f'{self.SHA}:41496:success')

    def test_another_attempt_success_cannot_replace_pinned_non_success(self):
        r, a, t, gl = self.setup_wait()
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='success')]
        for status in ('failed', 'canceled', 'skipped', 'manual'):
            with self.subTest(pinned_status=status):
                gl.retried_jobs[self.TARGET] = [dict(id=940069, name='rollback', status=status)]
                r._wake_one(a)
                self.assertEqual(r.store.get(a.id).state, 'waiting')
                self.assertEqual(len(calls(self.calls)), 1)
        # Positive control: only the pinned attempt's own success may qualify.
        gl.retried_jobs[self.TARGET][0]['status'] = 'success'
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('rollback=940069', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        self.assertEqual(self.finish_turn(restarted).id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_job_completing_between_registration_and_settlement_is_not_lost(self):
        def complete(gl):
            self.succeed(gl)
            end = dt.datetime.now(dt.timezone.utc)
            gl.jobs[self.TARGET][1].update(started_at=(end - dt.timedelta(minutes=1)).isoformat(),
                                         finished_at=end.isoformat())
        r, a, t, gl = self.setup_wait(before_settle=complete)
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')
        self.assertIn('940069', a.wake_text)

    def test_unavailable_registration_read_retains_binding_across_restart(self):
        def unavailable(gl):
            def fail(target):
                raise TimeoutError()
            gl.pipeline_jobs = fail
        r, a, t, gl = self.setup_wait(before_settle=unavailable)
        del gl.pipeline_jobs
        self.succeed(gl)
        at = dt.datetime.fromisoformat(a.wait['since'])
        gl.jobs[self.TARGET][1].update(started_at=(at - dt.timedelta(minutes=1)).isoformat(),
                                     finished_at=(at + dt.timedelta(seconds=1)).isoformat())
        gl.retried_jobs[self.TARGET] = [gl.jobs[self.TARGET][1]]
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='success',
            created_at=(at + dt.timedelta(seconds=2)).isoformat(),
            finished_at=(at + dt.timedelta(seconds=3)).isoformat())]
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('940069', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)

    def test_completed_queued_job_crossing_baseline_is_bound_but_later_job_is_not(self):
        gl = FakeGitLab()
        gl.pipeline_rows[self.TARGET] = dict(id=41496, sha=self.SHA, status='success')
        gl.jobs[self.TARGET] = [dict(id=940069, name='rollback', status='success',
            created_at='2026-01-01T00:00:00Z', started_at='2026-01-01T00:00:02Z',
            finished_at='2026-01-01T00:00:03Z')]
        contract = dict(sha=self.SHA, pipeline=41496, status='pending', predicate='success')
        bound = ci_attempt_baseline(gl, 'pipeline', self.TARGET, contract,
                                    '2026-01-01T00:00:01Z', 'wait-one')
        self.assertEqual(bound['jobs'], {'rollback': 940069})
        gl.jobs[self.TARGET][0].update(id=940070, status='running', created_at='2026-01-01T00:00:02Z')
        self.assertIsNone(ci_attempt_baseline(gl, 'pipeline', self.TARGET, contract,
                                             '2026-01-01T00:00:01Z', 'wait-one'))

    def test_delivery_is_scoped_to_generation_and_duplicates_are_empty(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        r._wake_one(a)
        reader = lambda key: r._ci_delivered(t['id'], key)
        self.assertEqual(typed_event(gl, 'pipeline', self.TARGET, a.wait, reader), '')
        newer = dict(a.wait, ci_change={**a.wait['ci_change'], 'attempt': {
            **a.wait['ci_change']['attempt'], 'generation': 'another-wait'}})
        self.assertIn('940069', typed_event(gl, 'pipeline', self.TARGET, newer, reader))

    def test_transaction_failure_before_ready_keeps_fact_for_restart(self):
        r, a, t, gl = self.setup_wait(jobs=('rollback',))
        self.succeed(gl)
        # Real SQLite failure at the READY write; do not mock Store or lifecycle.
        r.store.db.execute("CREATE TRIGGER reject_ready BEFORE UPDATE OF state ON attempts "
                           "WHEN NEW.state = 'ready' BEGIN SELECT RAISE(ABORT, 'crash before queue'); END")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'crash before queue'):
            r._wake_one(a)
        self.assertEqual(r.store.get(a.id).state, 'waiting')
        # Neither the scoped delivery nor its terminal-result mirror may escape
        # the failed READY transaction.
        self.assertEqual(r.store.task_marks(a.agent, a.task_id, 'ci_delivery:'),
                         {ci_delivery_key(self.TARGET, 41496): f'{self.SHA}:41496:success'})
        r.store.db.execute('DROP TRIGGER reject_ready')
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')

    def test_named_jobs_pin_the_attempt_even_if_a_newer_job_appears(self):
        r, a, t, gl = self.setup_wait(jobs=('rollback',))
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='success')]
        r._wake_one(a)
        self.assertEqual(a.state, 'waiting')
        gl.jobs[self.TARGET] = [dict(id=940069, name='rollback', status='success')]
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')

    def test_crash_before_queue_then_provider_retry_keeps_the_observed_attempt(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        r.store.db.execute("CREATE TRIGGER reject_ready BEFORE UPDATE OF state ON attempts "
                           "WHEN NEW.state = 'ready' BEGIN SELECT RAISE(ABORT, 'crash before queue'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            r._wake_one(a)
        r.store.db.execute('DROP TRIGGER reject_ready')
        gl.retried_jobs[self.TARGET] = [gl.jobs[self.TARGET][1]]
        gl.jobs[self.TARGET] = [dict(id=940070, name='rollback', status='success')]
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        saved = restarted.store.get(a.id)
        restarted._wake_one(saved)
        self.assertEqual(saved.state, 'ready')
        self.assertIn('rollback=940069', saved.wake_text)
        self.assertNotIn('940070', saved.wake_text)
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        self.assertEqual(restarted.resume_ready(1), 0)
        resumed = self.finish_turn(restarted)
        self.assertEqual(resumed.id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_automatic_job_binding_keeps_the_whole_pipeline_predicate(self):
        r, a, t, gl = self.setup_wait()
        gl.jobs[self.TARGET][1]['status'] = 'success'
        r._wake_one(a)
        self.assertEqual(a.state, 'waiting')
        gl.pipeline_rows[self.TARGET]['status'] = 'success'
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')

    def test_provider_lists_history_only_when_exact_attempts_are_needed(self):
        paths = []
        class API(GitLab):
            def get(self, path):
                paths.append(path)
                return [] if '/jobs?' in path else {'id': 7}
        gl = API('https://git.example', 'stub')
        gl.pipeline_jobs(self.TARGET)
        gl.pipeline_job_attempts(self.TARGET)
        reads = [p for p in paths if '/jobs?' in p]
        self.assertEqual(len(reads), 2)
        self.assertNotIn('include_retried', reads[0])
        self.assertIn('include_retried=true', reads[1])

    def test_pending_result_survives_refused_spawn(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')
        text = a.wake_text
        self.refused_spawn(r, a, ('ready',))
        saved = r.store.get(a.id)
        self.assertEqual(saved.wake_text, text)
        self.assertEqual(saved.state, 'ready')

    def test_foreign_checkout_keeps_fact_until_normal_admission(self):
        r, a, t, gl = self.setup_wait()
        self.succeed(gl)
        r._wake_one(a)
        self.assertEqual(a.state, 'ready')
        r.mesh.refuse_checkout.add(t['id'])
        write_replies(self.replies, {t['id'][:8] + ':resume': {'mesh_turn': 'next'}})
        r.resume_ready(1)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertEqual(len(calls(self.calls)), 1)
        restarted = self.runner(r.mesh, gl)
        restarted.refresh_me()
        r.mesh.refuse_checkout.clear()
        self.assertEqual(restarted.resume_ready(1), 0)
        resumed = self.finish_turn(restarted)
        self.assertEqual(resumed.id, a.id)
        self.assertEqual(len(calls(self.calls)), 2)
