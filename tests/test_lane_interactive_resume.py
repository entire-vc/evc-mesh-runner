"""Ordinary interactive consumer of a generated, staged two-session handoff.

The source UID/account/seal are assertions in nonsecret fixtures. Only the Linux
root CI wrapper can provision the protected anchor and run the public positive
path as an unprivileged user; this is never evidence about an installed lane.
"""
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from mesh_runner import lane_transfer, lane_writer_lock
from mesh_runner.adapters.base import interrupt_group
from mesh_runner.runner import AgentRunner
from mesh_runner.workspace import RepoSpec, WorkspacePool
import test_lane_admission as admission_fixture
import test_lane_native as native_fixture
from test_interactive import FAKE_HARNESS
from test_workspace import make_repo
from fakes import FakeMesh, task
from tmux_support import TMUX, check_tmux


def fixture(anchor=None):
    class Source(native_fixture.NativeTransport):
        def prepare_source(self):
            self.repo = RepoSpec('app', make_repo(self.root), max_slots=2)
            pool = WorkspacePool(self.store, self.root / 'worktrees', [self.repo], owner='builder')
            self.leases = {}
            for row in self.files:
                attempt = self.store.get(row['attempt'])
                path = str(pool.lease(attempt.id, 'app'))
                self.store.update(attempt, workspaces=[path])
                self.leases[attempt.id] = path

    class Target(admission_fixture.TargetAdmission):
        native_fixture_class = Source

        def configure_target(self):
            f = self.f
            native = FAKE_HARNESS.replace(' + f" [{prompt}]"', '')
            # Resume the staged rollout itself, as the real CLI does; creating a
            # second file for the SID would invalidate the next pinned resume.
            native = native.replace('"2026", "10", "23"', '"2026", "01", "02"')
            native = native.replace('2026-10-23T09-00-00-', '2026-01-02T03-04-05-')
            native = native.replace('said = []', '''said = []
with open(os.path.join(root, "launches"), "a") as fh:
    fh.write(json.dumps({"sid": sid, "uid": os.getuid(), "gid": os.getgid(),
        "cwd": os.getcwd(), "home": os.environ["HOME"],
        "native_home": os.environ["CODEX_HOME"]}) + "\\n")
''')
            native = native.replace('buf, pasting, data =',
                "import codecs\ndecoder = codecs.getincrementaldecoder('utf-8')('replace')\nbuf, pasting, data =")
            native = native.replace('data.decode(errors="replace")', 'decoder.decode(data)')
            native = native.replace('def say(prompt):',
                'def say(prompt):\n    with open(os.path.join(root, "prompts"), "a") as fh:\n'
                '        fh.write(json.dumps({"sid": sid, "prompt": prompt}) + "\\n")')
            binary = f.root / 'fixture-codex'
            binary.write_text('#!%s\n%s' % (sys.executable, native))
            binary.chmod(0o700)
            self.socket = 'mr-transfer-%s-%s' % (os.getpid(), id(self))
            tmux = f.root / 'fixture-tmux'
            tmux.write_text('#!/bin/sh\nexec %s -L %s -f /dev/null "$@"\n' %
                            (shlex.quote(TMUX or 'tmux'), shlex.quote(self.socket)))
            tmux.chmod(0o700)
            self.addCleanup(subprocess.run, [TMUX or 'tmux', '-L', self.socket, 'kill-server'],
                            capture_output=True)
            self.agent.binary = str(binary)
            self.agent.repos = [f.repo]
            self.agent.env.update(FAKE_ROOT=str(f.root), FAKE_KIND='codex',
                                  FAKE_ROLLOUT='normal', FAKE_REPLY='fixture resumed')
            self.agent.inline_env = dict(self.agent.env)
            self.agent.declared_env = dict(self.agent.env)
            self.cfg.tmux_binary = str(tmux)
            self.cfg.load_hold_per_cpu = 0

    result = Target(methodName='runTest')
    if anchor is not None:
        result.protected_anchor = anchor
    result.setUp()
    return result


def exercise_public_resume(t):
    """Use public activation and ordinary constructor/resume, with no adapter override."""
    f = t.f
    t.guard.close()
    with lane_transfer.Offline(f.target) as offline:
        offline.activate_target(f.binding, manifest=f.manifest, metadata_path=f.metadata,
            expected_native_sha256=t.digest, source_seal_path=t.seal_path,
            source_seal_sha256=t.seal_sha)
    mesh = FakeMesh([task(i + 1, cat='in_progress', id=row['task_id'])
                     for i, row in enumerate(f.files)])
    runner = AgentRunner(t.cfg, t.agent, f.target_store, mesh=mesh)
    try:
        # The external identity response normally arrives at the start of tick.
        # Keep this fixture focused on its imported ready attempts, not selection.
        runner.me = mesh.me()
        with t.assertRaises(lane_writer_lock.Refused):
            AgentRunner(t.cfg, t.agent, f.target_store, mesh=mesh)
        for row in f.files:
            attempt = f.target_store.get(row['attempt'])
            f.target_store.update(attempt, state='ready', wait={'wake': 'fixture handoff'})
            runner._resume_one(f.target_store.get(attempt.id))
            current = f.target_store.get(attempt.id)
            t.assertEqual(current.state, 'running')
            t.assertEqual(current.session_id, row['session_id'])
            t.assertEqual(current.workspaces, [f.leases[attempt.id]])
            t.assertEqual(runner.pool.leased_to(attempt.id), [f.leases[attempt.id]])
            t.assertEqual(mesh.checkouts[row['task_id']]['session'], attempt.id)
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            path = f.root / 'prompts'
            prompts = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
            if {row['sid'] for row in prompts} == {row['session_id'] for row in f.files}:
                break
            time.sleep(0.05)
        else:
            raise AssertionError('both resumed native sessions did not receive their prompts')
        starts = [json.loads(line) for line in (f.root / 'starts').read_text().splitlines()]
        t.assertEqual(len(starts), 2)
        for args in starts:
            t.assertIn('resume', args)
            t.assertEqual(args[args.index('-C') + 1], str(f.root))
        t.assertEqual({args[args.index('resume') + 1] for args in starts},
                      {row['session_id'] for row in f.files})
        launches = [json.loads(line) for line in (f.root / 'launches').read_text().splitlines()]
        t.assertEqual(len(launches), 2)
        for launch in launches:
            t.assertEqual((launch['uid'], launch['gid']), (os.getuid(), os.getgid()))
            t.assertEqual(launch['cwd'], f.binding['cwd'])
            t.assertEqual(launch['home'], f.binding['target']['home'])
            t.assertEqual(launch['native_home'], f.binding['target']['native_home'])
        for row in f.files:
            t.assertEqual(len(list(f.destination.glob('sessions/**/rollout-*%s*.jsonl' % row['session_id']))), 1)
    finally:
        for proc in runner.procs.values():
            if proc.poll() is None:
                interrupt_group(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
        runner._writer_lock.close()


@unittest.skipUnless(os.geteuid() > 0, 'local fixture requires a non-root owner')
class ResumeRefusal(unittest.TestCase):
    def test_real_leases_are_staged_but_mutable_anchor_cannot_start_native(self):
        t = fixture()
        try:
            f = t.f
            self.assertEqual(len(set(f.leases.values())), 2)
            for row in f.files:
                attempt = f.target_store.get(row['attempt'])
                self.assertEqual(attempt.workspaces, [f.leases[attempt.id]])
                self.assertEqual(attempt.session_id, row['session_id'])
            with self.assertRaises(lane_writer_lock.Refused):
                exercise_public_resume(t)
            self.assertFalse((f.root / 'starts').exists())
            self.assertEqual(lane_transfer.fence_record(f.target_store, 'builder')['phase'], 'staged')
        finally:
            t.doCleanups()


@unittest.skipUnless(sys.platform == 'linux' and os.geteuid() == 0,
                     'public positive requires a root-provisioned anchor in Linux CI')
class ProtectedInteractiveResume(unittest.TestCase):
    def test_both_staged_sessions_resume_with_their_exact_leases_and_one_supervisor(self):
        check_tmux(self)
        with tempfile.TemporaryDirectory(dir='/run', prefix='runner-resume-test-') as tmp:
            root = Path(tmp)
            root.chmod(0o755)
            anchor = root / 'anchor'
            anchor.touch(mode=0o444)
            shutil.copytree(Path(lane_transfer.__file__).parent, root / 'mesh_runner',
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            for name in ('test_lane_interactive_resume.py', 'test_lane_admission.py',
                         'test_lane_native.py', 'test_interactive.py', 'test_workspace.py',
                         'tmux_support.py', 'fakes.py'):
                shutil.copyfile(Path(__file__).with_name(name), root / name)
            for path in root.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o444)
            code = '''
import sys
from pathlib import Path
from test_lane_interactive_resume import fixture, exercise_public_resume
t=fixture(Path(sys.argv[1]))
try: exercise_public_resume(t)
finally: t.doCleanups()
print('two-session ordinary interactive resume PASS')
'''
            result = subprocess.run([sys.executable, '-c', code, str(anchor)], cwd=root,
                user=12001, group=12001, extra_groups=[], capture_output=True, text=True, timeout=100,
                env={'HOME': '/tmp', 'PATH': os.defpath, 'PYTHONPATH': str(root),
                     'PYTHONDONTWRITEBYTECODE': '1', 'MESH_RUNNER_REQUIRE_TMUX': '1',
                     'LC_CTYPE': 'C.UTF-8'})
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn('two-session ordinary interactive resume PASS', result.stdout)
