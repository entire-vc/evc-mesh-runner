"""Identity assertions are preflights, not an OS identity switch or isolation proof."""
import json
import fcntl
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

from mesh_runner import config, runtime_identity
from mesh_runner.runner import Runner
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.store import Store
from mesh_runner.workspace import RepoSpec
from test_runner import Bench, make_repo
from fakes import FakeMesh, task, write_replies, wait_time, calls

NONROOT = os.getuid() > 0 and os.getgid() > 0 and 0 not in os.getgroups()


class RetainedPoolConfig(unittest.TestCase):
    def test_separate_registry_can_retain_exact_absolute_pool_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            path = root / 'runner.toml'
            state = root / 'new-state'
            pool = root / 'original-workspaces'
            path.write_text('[runner]\nmesh_url="http://invalid.test"\n'
                            'state_dir=' + json.dumps(str(state)) + '\n'
                            'workspace_pool_root=' + json.dumps(str(pool)) + '\n')
            cfg = config.load(path)
            self.assertEqual(cfg.state_dir, state)
            self.assertEqual(cfg.pool_root, pool)
            self.assertFalse(state.exists())
            self.assertFalse(pool.exists())

    def test_pool_root_default_and_invalid_override(self):
        cfg = config.RunnerConfig(mesh_url='http://invalid.test', state_dir=Path('/fixture/state'),
                                  agents=[])
        self.assertEqual(cfg.pool_root, Path('/fixture/state/worktrees'))
        for value in ('relative', '/fixture/../other', '/fixture//pool', '', 42):
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'runner.toml'
                state = Path(tmp).resolve() / 'state'
                path.write_text('[runner]\nmesh_url="http://invalid.test"\n'
                                'state_dir=' + json.dumps(str(state)) + '\n'
                                'workspace_pool_root=' + json.dumps(value) + '\n')
                with self.subTest(value=value), self.assertRaisesRegex(config.ConfigError,
                                                                      'workspace_pool_root'):
                    config.load(path)


class RuntimeIdentity(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.pin = dict(uid=os.getuid() or 12001, gid=os.getgid() or 12001,
                        groups=sorted((set(os.getgroups()) - {0}) | {os.getgid() or 12001}),
                        home=str(self.root), source_uid=os.getuid() + 1)

    @unittest.skipUnless(NONROOT, 'positive control requires an actual non-root process')
    def test_exact_process_and_home_positive_with_real_kernel_identity(self):
        pin = runtime_identity.parse(self.pin)
        runtime_identity.check(pin, {"HOME": str(self.root)})

    def test_wrong_uid_gid_groups_home_and_source_identity_refused(self):
        for delta in (dict(uid=self.pin['uid'] + 2),
                      dict(gid=self.pin['gid'] + 2, groups=[self.pin['gid'] + 2]),
                      dict(groups=self.pin['groups'] + [max(self.pin['groups']) + 3]),
                      dict(home=str(self.root / 'other'))):
            with self.subTest(delta=delta), self.assertRaisesRegex(ValueError, "runtime-identity"):
                runtime_identity.check(runtime_identity.parse(dict(self.pin, **delta)),
                                       {"HOME": str(self.root)})
        with self.assertRaises(ValueError):
            runtime_identity.parse(dict(self.pin, source_uid=self.pin['uid']))

    def test_strict_pin_refuses_missing_unknown_root_and_relative_fields(self):
        for bad in ({}, dict(self.pin, uid=True), dict(self.pin, uid=0),
                    dict(self.pin, gid=0), dict(self.pin, groups=[0]),
                    dict(self.pin, home="~/isolated"), dict(self.pin, home="relative"),
                    dict(self.pin, extra="ignored"), dict(self.pin, groups="staff")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                runtime_identity.parse(bad)
        self.assertIsNone(runtime_identity.parse(None))

    def write_config(self, pin):
        path = self.root / "runner.toml"
        lines = ['[runner]', 'mesh_url="http://invalid.test"',
                 'state_dir=' + json.dumps(str(self.root / "state")),
                 '[runner.runtime_identity]']
        lines += [k + '=' + json.dumps(v) for k, v in pin.items()]
        path.write_text('\n'.join(lines) + '\n')
        return path

    def test_config_checks_before_secret_read(self):
        path = self.write_config(dict(self.pin, uid=os.getuid() + 2))
        with path.open('a') as out:
            out.write('[[agents]]\nname="builder"\nharness="claude"\n'
                      'profile_dir="/absent/profile"\nkey_file="/absent/credential"\n')
        with self.assertRaisesRegex(config.ConfigError, 'runtime-identity'):
            config.load(path)
        self.assertFalse((self.root / "state").exists())

    def test_guard_refuses_before_creating_state(self):
        release = Path(__file__).resolve().parents[1]
        path = self.write_config(dict(self.pin, uid=os.getuid() + 2))
        argv = [sys.executable, str(release / 'src/mesh_runner/launch_guard.py'),
                '--target-release', str(release), '--config', str(path), '--once']
        env = dict(os.environ, HOME=str(self.root))
        denied = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(denied.returncode, 2, denied.stderr)
        self.assertIn('runtime-identity', denied.stderr)
        self.assertFalse((self.root / 'state').exists())

    @unittest.skipUnless(NONROOT, 'positive control requires an actual non-root process')
    def test_guard_positive_control_execs(self):
        release = Path(__file__).resolve().parents[1]
        path = self.write_config(self.pin)
        argv = [sys.executable, str(release / 'src/mesh_runner/launch_guard.py'),
                '--target-release', str(release), '--config', str(path), '--once']
        env = dict(os.environ, HOME=str(self.root))
        accepted = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        self.assertEqual(json.loads(accepted.stdout), [])
        self.assertTrue((self.root / 'state/runner.sqlite').is_file())

    def test_programmatic_runner_refuses_before_state_creation(self):
        cfg = config.RunnerConfig(mesh_url='http://invalid.test', state_dir=self.root / 'state',
                                  agents=[], runtime_identity=runtime_identity.parse(
                                      dict(self.pin, uid=os.getuid() + 2)))
        with self.assertRaisesRegex(ValueError, 'runtime-identity'):
            Runner(cfg)
        self.assertFalse(cfg.state_dir.exists())

    def test_programmatic_pin_cannot_admit_root_or_source_identity(self):
        for uid, source_uid in ((0, 1), (self.pin['uid'], self.pin['uid'])):
            pin = runtime_identity.RuntimeIdentity(uid, self.pin['gid'],
                                                   tuple(self.pin['groups']), str(self.root), source_uid)
            with self.subTest(uid=uid), self.assertRaisesRegex(ValueError, 'runtime-identity'):
                runtime_identity.check(pin, {'HOME': str(self.root)})

    @unittest.skipUnless(NONROOT, 'offline command requires an actual non-root process')
    def test_native_resume_cli_preview_rearm_and_running_owner_refusal(self):
        path = self.write_config(self.pin)
        profile = self.root / 'profile'
        profile.mkdir()
        with path.open('a') as out:
            out.write('[[agents]]\nname="builder"\nharness="codex"\n'
                      'profile_dir=' + json.dumps(str(profile)) + '\nkey_env="FIXTURE_MESH_KEY"\n')
        state = self.root / 'state'
        state.mkdir(mode=0o700)
        store = Store(state / 'runner.sqlite')
        self.addCleanup(store.close)
        a = store.create('builder', '00000000-0000-0000-0000-000000000001', 'codex')
        store.update(a, state='running', session_id='fixture-session', turns=2)
        runtime_identity.hold_resume(store, a, 'resume_refused')
        argv = [sys.executable, '-m', 'mesh_runner.cli', 'rearm-native-resume',
                '--config', str(path), '--agent', a.agent, '--task', a.task_id,
                '--attempt', a.id, '--session-id', a.session_id, '--reason', 'nonsecret fixture reconciliation']
        env = dict(HOME=str(self.root), PATH=os.defpath, FIXTURE_MESH_KEY='nonsecret-fixture',
                   PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))

        def command(*extra, expected=0):
            result = subprocess.run([*argv, *extra], env=env, capture_output=True,
                                    text=True, timeout=20)
            self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
            self.assertNotIn('Traceback', result.stderr)
            return json.loads(result.stdout)

        preview = command('--dry-run')
        self.assertFalse(preview['applied'])
        self.assertTrue(runtime_identity.resume_held(store, a))
        command('--apply', expected=1)
        command('--apply', '--hold-sha256', '0' * 64, expected=1)
        with (state / 'runner.lock').open('r+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            refused = command('--apply', '--hold-sha256', preview['hold_sha256'], expected=1)
            self.assertEqual(refused['reason'], 'runner_still_running')
        accepted = command('--apply', '--hold-sha256', preview['hold_sha256'])
        self.assertTrue(accepted['applied'])
        self.assertFalse(runtime_identity.resume_held(store, a))
        self.assertEqual(store.get(a.id).session_id, a.session_id)
        self.assertEqual(store.get(a.id).state, 'ready')
        self.assertEqual(store.db.execute("SELECT COUNT(*) FROM events WHERE attempt=? "
                                         "AND kind='runtime_resume_rearmed'", (a.id,)).fetchone()[0], 1)
        command('--apply', '--hold-sha256', preview['hold_sha256'], expected=1)

    @unittest.skipUnless(NONROOT, 'positive control requires an actual non-root process')
    def test_native_config_home_must_stay_inside_the_pinned_home(self):
        pin = runtime_identity.parse(self.pin)
        for key in ('CODEX_HOME', 'CLAUDE_CONFIG_DIR'):
            runtime_identity.check(pin, {'HOME': str(self.root), key: str(self.root / 'native')})
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'runtime-identity'):
                runtime_identity.check(pin, {'HOME': str(self.root), key: str(self.root.parent / 'source')})
        (self.root / '.codex').symlink_to(self.root.parent / 'source')
        with self.assertRaisesRegex(ValueError, 'runtime-identity'):
            runtime_identity.check(pin, {'HOME': str(self.root)})


@unittest.skipUnless(NONROOT, 'resume control requires an actual non-root process')
class ResumeIdentity(Bench):
    def setUp(self):
        super().setUp()
        # This is intentionally the current kernel identity, not a second OS user.
        home = str(self.root.resolve())
        # mock: external process environment boundary; no host-native session files are touched.
        patch = mock.patch.dict(os.environ, HOME=home)
        patch.start()
        self.addCleanup(patch.stop)
        self.cfg.runtime_identity = runtime_identity.parse(dict(
            uid=os.getuid(), gid=os.getgid(), groups=sorted(set(os.getgroups()) | {os.getgid()}),
            home=home, source_uid=os.getuid() + 1))

    def native_session(self, sid):
        path = self.root / '.claude/projects/fixture' / (sid + '.jsonl')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{}\n')  # external native-session fixture, never a host transcript

    def codex_resume_fixture(self, error=''):
        """Real child + production parser; native CLI is the external boundary."""
        sid = '12345678-1234-1234-1234-123456789abc'
        self.reply = self.root / 'codex-reply.json'
        self.reply.write_text(json.dumps(error))
        binary = self.root / 'fixture-codex'
        binary.write_text('#!' + sys.executable + '\n' + '''
import json, sys
from pathlib import Path
root = Path(__file__).parent
sys.stdin.read()
with (root / 'calls.jsonl').open('a') as out:
    out.write(json.dumps({'argv': sys.argv[1:]}) + '\\n')
error = json.loads((root / 'codex-reply.json').read_text())
if isinstance(error, dict):
    print(json.dumps({'type': 'thread.started', 'thread_id': error['session']}))
    print(json.dumps({'type': 'turn.completed', 'usage': {}}))
    sys.exit(0)
if error:
    print(json.dumps({'type': 'error', 'message': error}), flush=True)
    sys.exit(1)
sid = sys.argv[sys.argv.index('resume') + 1] if 'resume' in sys.argv else 'fresh-session'
print(json.dumps({'type': 'thread.started', 'thread_id': sid}))
print(json.dumps({'type': 'turn.completed', 'usage': {}}))
''')
        binary.chmod(0o700)
        self.agent.harness = 'codex'
        self.agent.binary = str(binary)
        self.adapter = CodexAdapter(str(binary))
        t = task(6)
        mesh = FakeMesh([t])
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create('builder', t['id'], 'codex')
        leased = str(r.pool.lease(a.id, 'app'))
        r.store.update(a, state='ready', session_id=sid, turns=1, workspaces=[leased])
        path = self.root / '.codex/sessions/2026/01/02' / ('rollout-fixture-' + sid + '.jsonl')
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({'type': 'session_meta', 'payload': {
            'id': sid, 'cwd': str(self.agent.profile_dir)}}) + '\n')
        self.assertTrue(self.adapter.session_verified(sid, self.agent.profile_dir, r.env))
        return r, a, mesh

    def settle_codex_child(self, r, a):
        r._resume_one(r.store.get(a.id))
        self.assertIn(a.id, r.procs)
        r.procs[a.id].wait(timeout=10)
        r.settle(r.store.get(a.id))

    def assert_codex_resume_refusal_held(self, error):
        r, a, mesh = self.codex_resume_fixture(error)
        sid, leased = a.session_id, r.pool.leased_to(a.id)
        self.settle_codex_child(r, a)
        got = r.store.get(a.id)
        self.assertEqual(got.session_id, sid)
        self.assertEqual(got.state, 'ready')
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.assertFalse(r.store.mark('builder', a.task_id, 'session_restart'))
        self.assertIn('owner reconciliation', got.note)
        # A service restart or elapsed retry delay cannot authorize another writer.
        r.store.close()
        r = self.runner(mesh)
        r.refresh_me()
        r._resume_one(r.store.get(a.id))
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.assertEqual(r.store.get(a.id).session_id, sid)

    def test_codex_missing_saved_session_keeps_pinned_sid_and_lease_across_restart(self):
        self.assert_codex_resume_refusal_held('ERROR: No saved session found with ID fixture')

    def test_codex_unsupported_resume_keeps_pinned_sid_and_lease_across_restart(self):
        self.assert_codex_resume_refusal_held('parent thread must be loaded before child session resume')

    def test_codex_unsupported_resume_hold_precedes_turn_cap(self):
        self.cfg.max_turns = 2
        self.assert_codex_resume_refusal_held('parent thread must be loaded before child session resume')

    def test_codex_replacement_thread_holds_without_adopting_its_sid(self):
        self.assert_codex_resume_refusal_held({'session': '12345678-9999-1234-1234-123456789abc'})

    def test_codex_verified_native_session_positive_resumes_same_sid_and_lease(self):
        r, a, _ = self.codex_resume_fixture()
        sid, leased = a.session_id, r.pool.leased_to(a.id)
        self.settle_codex_child(r, a)
        self.assertEqual(r.store.get(a.id).session_id, sid)
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.assertFalse(r.store.mark('builder', a.task_id, 'session_restart'))
        self.assertEqual(calls(self.calls)[0]['argv'][calls(self.calls)[0]['argv'].index('resume') + 1], sid)

    def test_codex_owner_rearm_is_generation_bound_and_keeps_native_preflight(self):
        r, a, _ = self.codex_resume_fixture('No saved session found')
        sid, leased = a.session_id, r.pool.leased_to(a.id)
        self.settle_codex_child(r, a)
        args = (r.store, a.agent, a.task_id, a.id, sid, 'fixture owner reconciled native runtime')
        preview = runtime_identity.rearm_resume(*args)
        self.assertFalse(preview['applied'])
        self.assertTrue(runtime_identity.resume_held(r.store, a))
        for delta in (dict(hold_sha256='0' * 64), dict()):
            with self.subTest(delta=delta), self.assertRaisesRegex(ValueError, 'SHA256'):
                runtime_identity.rearm_resume(*args, apply=True, **delta)
        with self.assertRaisesRegex(ValueError, 'retained session'):
            runtime_identity.rearm_resume(r.store, a.agent, a.task_id, a.id, 'different', 'fixture')
        # A fresh refusal invalidates a preview from the previous generation.
        runtime_identity.hold_resume(r.store, r.store.get(a.id), 'resume_refused')
        with self.assertRaisesRegex(ValueError, 'SHA256'):
            runtime_identity.rearm_resume(*args, apply=True, hold_sha256=preview['hold_sha256'])
        preview = runtime_identity.rearm_resume(*args)
        self.reply.write_text(json.dumps(''))
        runtime_identity.rearm_resume(*args, apply=True, hold_sha256=preview['hold_sha256'])
        self.agent.inline_env['HOME'] = str(self.root / 'wrong-home')
        r._resume_one(r.store.get(a.id))
        self.assertEqual(len(calls(self.calls)), 1)
        self.agent.inline_env.pop('HOME')
        self.settle_codex_child(r, a)
        self.assertEqual(len(calls(self.calls)), 2)
        self.assertEqual(r.store.get(a.id).session_id, sid)
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.assertFalse(runtime_identity.resume_held(r.store, a))

    def test_home_drift_holds_resume_then_same_session_and_lease_resume(self):
        t = task(1)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        running = r.store.by_state('builder', ('running',))[0]
        a = self.finish_turn(r)
        sid, leased = a.session_id, running.workspaces
        self.assertEqual((a.state, a.workspaces), ('waiting', []))
        self.native_session(sid)
        self.assertEqual(len(calls(self.calls)), 1)
        r.store.update(a, state='ready', wake_text='fixture ready')
        self.agent.inline_env['HOME'] = str(self.root / 'wrong-home')
        r._resume_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.agent.inline_env.pop('HOME')
        r._resume_one(r.store.get(a.id))
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.session_id, resumed.workspaces), ('running', sid, leased))
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.finish_turn(r)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_missing_native_session_holds_without_rotation_or_new_writer(self):
        t = task(3)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        running = r.store.by_state('builder', ('running',))[0]
        a = self.finish_turn(r)
        sid, leased = a.session_id, running.workspaces
        self.assertEqual((a.state, a.workspaces), ('waiting', []))
        r.store.update(a, state='ready', wake_text='fixture ready')
        r._resume_one(a)
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertEqual(r.store.get(a.id).session_id, sid)
        self.assertEqual(r.pool.leased_to(a.id), [])
        self.native_session(sid)
        r._resume_one(r.store.get(a.id))
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.session_id, resumed.workspaces), ('running', sid, leased))
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.finish_turn(r)
        self.assertEqual(len(calls(self.calls)), 2)

    def test_busy_original_slot_returns_the_reissued_slot_until_native_resume_is_safe(self):
        extra = self.root / 'extra'
        extra.mkdir()
        self.agent.repos.append(RepoSpec('extra', make_repo(extra), max_slots=4))
        t = task(3)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        running = r.store.by_state('builder', ('running',))[0]
        self.native_session(running.session_id)
        paths = {Path(path).parent.name: path for path in running.workspaces}
        draft = Path(paths['extra'], 'README')
        draft.write_text('work in progress')
        a = self.finish_turn(r)
        self.assertEqual(a.workspaces, [paths['extra']])
        other = r.store.create('builder', task(9)['id'], 'claude')
        original_path = str(r.pool.lease(other.id, 'app'))
        self.assertEqual(paths['app'], original_path)

        r.store.update(a, state='ready', wake_text='fixture ready')
        r._resume_one(a)
        held = r.store.get(a.id)
        self.assertEqual((held.state, held.session_id, held.workspaces),
                         ('ready', a.session_id, [paths['extra']]))
        self.assertIn('moved native session', held.note)
        self.assertEqual(r.pool.leased_to(a.id), [paths['extra']])
        self.assertEqual(draft.read_text(), 'work in progress')
        self.assertEqual(r.pool.leased_to(other.id), [original_path])
        self.assertEqual(len(calls(self.calls)), 1)

        r.pool.release(other.id)
        r._resume_one(held)
        resumed = r.store.get(a.id)
        self.assertEqual((resumed.state, resumed.session_id), ('running', a.session_id))
        self.assertCountEqual(resumed.workspaces, paths.values())
        self.finish_turn(r)

    def test_supplied_launch_env_cannot_bypass_home_assertion(self):
        t = task(2)
        r = self.runner(FakeMesh([t]))
        a = r.store.create('builder', t['id'], 'claude')
        r.store.update(a, state='ready')
        self.assertFalse(r._spawn(a, 'fixture', True, ('ready',),
                                 env=dict(r.env, HOME=str(self.root / 'wrong-home'))))
        self.assertEqual(calls(self.calls), [])

    def test_checkpoint_cwd_drift_holds_without_erasing_session_then_recovers(self):
        t = task(4)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        running = r.store.by_state('builder', ('running',))[0]
        Path(running.workspaces[0], 'README').write_text('checkpoint work in progress')
        a = self.finish_turn(r)
        self.assertEqual(a.workspaces, running.workspaces)
        sid, leased = a.session_id, r.pool.leased_to(a.id)
        self.native_session(sid)
        r._suspend_waiting(a, requested=True)
        self.assertEqual(r.pool.leased_to(a.id), [])
        old_profile = self.agent.profile_dir
        self.agent.profile_dir = self.root / 'moved-profile'
        self.agent.profile_dir.mkdir()
        r.store.update(a, state='ready', wake_text='fixture ready')
        for _ in range(2):
            r._resume_one(r.store.get(a.id))
            self.settle_all(r)
            self.assertEqual(len(calls(self.calls)), 1)
            self.assertEqual(r.store.get(a.id).state, 'ready')
            self.assertEqual(r.store.get(a.id).session_id, sid)
            self.assertEqual(r.pool.leased_to(a.id), leased)
        self.agent.profile_dir = old_profile
        r._resume_one(r.store.get(a.id))
        self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 2)
        self.assertEqual(r.store.get(a.id).session_id, sid)
        self.assertEqual(r.pool.leased_to(a.id), leased)
        self.assertEqual(Path(leased[0], 'README').read_text(), 'checkpoint work in progress')

    def test_resume_does_not_copy_another_account_transcript(self):
        t = task(5)
        write_replies(self.replies, {t['id'][:8]: wait_time(why='external fixture')})
        r = self.runner(FakeMesh([t]))
        r.tick()
        self.settle_all(r)
        a = r.store.by_state('builder', ('waiting',))[0]
        foreign = self.root / '.claude-accounts/other/projects/fixture' / (a.session_id + '.jsonl')
        foreign.parent.mkdir(parents=True)
        foreign.write_text('{}\n')  # external native-account fixture
        r.store.update(a, state='ready', wake_text='fixture ready')
        r._resume_one(a)
        self.assertEqual(r.store.get(a.id).state, 'ready')
        self.assertEqual(len(calls(self.calls)), 1)
        self.assertFalse((self.root / '.claude/projects').exists())


if __name__ == '__main__':
    unittest.main()
