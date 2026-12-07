"""A pinned subject admits one persisted owner resume while the lane flag stays off."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from fakes import calls
from mesh_runner import gate_owner
from mesh_runner.store import Store
from mesh_runner.runner import AgentRunner
import test_gate_owner_waiting_resume as owner_wait


class ExactOwnerAdmission(owner_wait.PersistedOwnerWait):
    # The inherited tests cover the ordinary, lane-wide admission separately.
    test_persisted_seven_turn_owner_wait_resumes_once_and_keeps_session = None
    test_foreign_gate_owner_does_not_resume = None
    test_no_pending_decision_does_not_resume = None
    test_review_attempt_does_not_take_owner_work_turn = None

    def pinned(self):
        r, t, aid, wait = self.prepared()
        self.agent.policy.human_gate = False
        live = r.mesh.tasks[t['id']]
        live['workspace_id'] = r.me['workspace_id']
        live['human_gate_info'].update(clear_path='withdraw_marker', marker_comment_id=str(uuid.uuid4()))
        subject = dict(version=1, workspace_id=live['workspace_id'], owner_agent_id=live['assignee_id'],
                       task_id=t['id'], attempt_id=aid, session_id=r.store.get(aid).session_id,
                       marker_comment_id=live['human_gate_info']['marker_comment_id'],
                       decision_comment_id=live['human_gate_info']['decision_comment_id'], baseline_turns=7)
        path = self.root / 'subject.json'
        path.write_text(json.dumps(subject))
        self.agent.gate_owner_admission = dict(subject=str(path), sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        return r, live, aid, wait, subject

    def test_flag_off_pin_delivers_one_existing_session_turn(self):
        r, t, aid, wait, subject = self.pinned()
        before = copy.deepcopy(t)
        self.assertEqual(r._gate_decision_for(t), subject['decision_comment_id'])
        self.assertIsNone(r.store.mark(r.agent.name, t['id'], 'gate_decision'), 'probe is not a claim')
        r.tick()
        a = r.store.get(aid)
        self.assertEqual((a.state, a.turns, a.session_id), ('running', 8, subject['session_id']), (r.store.events(aid), a.note, r._resume_hold_reason, a.wait))
        self.finish_turn(r)
        r = self.reopen(r)
        r.tick()
        r.tick()
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.store.get(aid).turns, 8)
        self.assertFalse(r.agent.policy.human_gate)
        self.assertEqual(r.mesh.tasks[t['id']]['human_gate_info'], before['human_gate_info'])
        self.assertTrue(r.mesh.tasks[t['id']]['human_gate'])
        self.assertEqual(r.store.get(aid).wait['human_gate_ref'], wait['human_gate_ref'])

    def test_prelaunch_gate_refusal_and_restart_leave_the_claim_retryable(self):
        r, t, aid, wait, subject = self.pinned()
        gate = self.root / 'gate.py'
        gate.write_text('import sys\nprint("waiting for a human decision")\nsys.exit(76)\n')
        self.agent.start_gate_command = [sys.executable, str(gate)]
        r.tick()
        self.assertEqual(r.store.get(aid).turns, 7)
        self.assertEqual(calls(self.calls), [])
        r = self.reopen(r)
        self.agent.start_gate_command = []
        r.tick()
        self.assertEqual(r.store.get(aid).turns, 8, r.store.events(aid))
        self.finish_turn(r)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_every_subject_mismatch_fails_closed(self):
        r, t, aid, wait, subject = self.pinned()
        original = copy.deepcopy(t)
        for field in ('workspace_id', 'id', 'assignee_id'):
            with self.subTest(field=field):
                r.mesh.tasks[t['id']] = dict(original, **{field: 'foreign'})
                self.assertEqual(r._gate_decision_for(original, consume=True, attempt_id=aid), '')
        for field in ('owner_agent_id', 'marker_comment_id', 'decision_comment_id', 'decision_pending', 'clear_path'):
            with self.subTest(field=field):
                r.mesh.tasks[t['id']] = copy.deepcopy(original)
                r.mesh.tasks[t['id']]['human_gate_info'][field] = False if field == 'decision_pending' else 'foreign'
                self.assertEqual(r._gate_decision_for(original, consume=True, attempt_id=aid), '')
        r.mesh.tasks[t['id']] = original
        for field, value in (('session_id', 'foreign-session'), ('turns', 6), ('turns', 8)):
            with self.subTest(field=field, value=value):
                a = r.store.get(aid)
                old = getattr(a, field)
                r.store.update(a, **{field: value})
                self.assertEqual(r._gate_decision_for(original, consume=True, attempt_id=aid), '')
                r.store.update(a, **{field: old})
        self.assertEqual(r._gate_decision_for(original, consume=True, attempt_id='foreign'), '')
        self.assertIsNone(r.store.mark(r.agent.name, t['id'], 'gate_decision'))

    def test_replaced_subject_bytes_are_not_implicitly_adopted(self):
        r, t, aid, wait, subject = self.pinned()
        Path(self.agent.gate_owner_admission['subject']).write_text(json.dumps(dict(subject, baseline_turns=8)))
        self.assertEqual(r._gate_decision_for(t, consume=True, attempt_id=aid), '')

    def test_missing_native_session_never_creates_a_replacement(self):
        r, t, aid, wait, subject = self.pinned()
        # The external CLI's transcript lookup is the real resume lookup in this fixture.
        (self.root / '.claude/projects/fixture' / (subject['session_id'] + '.jsonl')).unlink()
        r.tick()
        a = r.store.get(aid)
        self.assertEqual((a.turns, a.session_id), (7, subject['session_id']))
        self.assertEqual(calls(self.calls), [])
        self.assertEqual(a.wait, wait)

    def test_subject_change_after_outbox_refuses_exec_and_can_retry(self):
        r, t, aid, wait, subject = self.pinned()
        a = r.store.get(aid)
        r.life.to_ready(a)
        path = Path(self.agent.gate_owner_admission['subject'])
        original = path.read_bytes()
        def revoke():
            self.assertEqual(r.store.get(aid).state, 'starting')
            path.write_text('{}')
        self.assertFalse(r._spawn(a, 'owner decision', True, ('ready',), before_spawn=revoke))
        a = r.store.get(aid)
        self.assertEqual((a.state, a.turns, a.session_id), ('ready', 7, subject['session_id']))
        self.assertEqual(a.wait, wait)
        self.assertEqual(calls(self.calls), [])
        path.write_bytes(original)
        r = self.reopen(r)
        r.tick()
        self.assertEqual(r.store.get(aid).turns, 8, r.store.events(aid))
        self.finish_turn(r)
        self.assertEqual(len(calls(self.calls)), 1)

    def test_neighboring_pending_owner_wait_remains_closed(self):
        r, t, aid, wait, subject = self.pinned()
        sibling = copy.deepcopy(t)
        sibling['id'] = str(uuid.uuid4())
        sibling['human_gate_info'].update(marker_comment_id=str(uuid.uuid4()), decision_comment_id=str(uuid.uuid4()))
        r.mesh.tasks[sibling['id']] = sibling
        other = r.store.create(self.agent.name, sibling['id'], 'codex')
        r.store.update(other, state='waiting', turns=2, session_id='neighbor-session', wait=wait)
        self.assertEqual(r._gate_decision_for(sibling, consume=True, attempt_id=other.id), '')
        r.tick()
        self.finish_turn(r)
        other = r.store.get(other.id)
        self.assertEqual((other.state, other.turns, other.session_id), ('waiting', 2, 'neighbor-session'))
        self.assertEqual(other.wait, wait)
        self.assertIsNone(r.store.mark(self.agent.name, sibling['id'], gate_owner.MARK))
        self.assertEqual(len(calls(self.calls)), 1)

    def test_concurrent_admission_uses_existing_launch_cas(self):
        r, t, aid, wait, subject = self.pinned()
        r.life.to_ready(r.store.get(aid))
        # A previous preflight already claimed the decision; both retries can read it.
        self.assertEqual(r._gate_decision_for(t, consume=True, attempt_id=aid), subject['decision_comment_id'])
        barrier = Barrier(2)
        def launch(_):
            store = Store(r.store.path)
            runner = AgentRunner(self.cfg, self.agent, store, mesh=r.mesh, adapter=self.adapter)
            try:
                runner.refresh_me()
                a = store.get(aid)
                self.assertEqual(runner._gate_decision_for(t, consume=True, attempt_id=aid), subject['decision_comment_id'])
                barrier.wait(timeout=10)
                started = runner._spawn(a, 'owner decision', True, ('ready',))
                if started:
                    self.finish_turn(runner)
                return started
            finally:
                store.db.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(launch, range(2))), [False, True])
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.store.get(aid).turns, 8)
        r = self.reopen(r)
        r.tick()
        self.assertEqual(len(calls(self.calls)), 1)

    def test_config_pin_is_strict_and_part_of_the_held_receipt(self):
        from mesh_runner.config import ConfigError, load
        from mesh_runner.config_receipt import digest
        key = self.root / 'fixture-key'
        key.write_text('fixture')
        key.chmod(0o600)
        config = self.root / 'runner.toml'
        def loaded(flag, pin):
            config.write_text(f'[runner]\nmesh_url="http://mesh.test"\nstate_dir="{self.root}"\n'
                f'[[agents]]\nname="fixture"\nkey_file="{key}"\nprofile_dir="{self.root}"\n'
                f'human_gate_flag_holds={flag}\n' + pin)
            return load(config)
        raw = 'gate_owner_admission={subject="/fixture/subject.json",sha256="' + 'a' * 64 + '"}\n'
        valid = loaded('false', raw)
        self.assertFalse(valid.agents[0].policy.human_gate)
        self.assertNotEqual(digest(valid), digest(loaded('false', '')))
        for flag, pin in (('true', raw), ('false', raw.replace('/fixture/', 'relative/')),
                          ('false', raw.replace('a' * 64, '*')),
                          ('false', raw.replace('subject=', 'wildcard='))):
            with self.subTest(flag=flag, pin=pin), self.assertRaises(ConfigError):
                loaded(flag, pin)
