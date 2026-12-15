"""A pool's old lease survives a config cutover and restores at the same path."""
import os
import shlex
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from mesh_runner.checkpoint import fingerprint
from mesh_runner.store import Store
from mesh_runner.workspace import RepoSpec, WorkspaceError, WorkspacePool, git
from mesh_runner.workspace_coordinator import WorkspaceCoordinator
from test_workspace import make_repo


class CheckpointPoolRebind(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = Store(root / 'state.sqlite')
        self.addCleanup(self.store.close)
        origin = root / 'origin.git'
        old = make_repo(root)
        new = root / 'new'
        git(root, 'clone', '--quiet', str(origin), str(new))
        project = ('gitlab', 'git.example', 'team/app')
        for base in (old, new):
            git(base, 'remote', 'set-url', 'origin', 'ssh://git@git.example/team/app.git')
        # External SSH transport is a local upload-pack on the real fixture repository.
        self.env = {**os.environ, 'GIT_SSH_VARIANT': 'ssh',
                    'GIT_SSH_COMMAND': f'sh -c {shlex.quote("exec git-upload-pack " + shlex.quote(str(origin)))}'}
        self.root = root / 'pool'
        self.current = RepoSpec('app', new, project=project)
        self.alias = RepoSpec('app-old', old, project=project, pool_alias_of='app')
        original = self.pool([replace(self.alias, name='app', project=(), pool_alias_of='')])
        self.attempt = self.store.create('lane', 'task', 'codex')
        self.source = original.lease(self.attempt.id, 'app')
        git(self.source, 'switch', '-qc', 'saved-branch')
        git(self.source, '-c', 'user.name=Test', '-c', 'user.email=test@example.com',
            'commit', '--quiet', '--allow-empty', '-m', 'local work')
        tracked = self.source / 'README'
        tracked.write_text('staged\n')
        git(self.source, 'add', 'README')
        tracked.write_text('working tree\n')
        (self.source / 'untracked').write_bytes(b'\x00extra\n')
        self.before = fingerprint(self.source)
        self.index = git(self.source, 'ls-files', '--stage', '-z')
        self.profile_dir = root / 'profile'
        self.metadata = {'task': self.attempt.task_id, 'session_id': 'native-session',
                         'harness': 'codex', 'cwd': str(self.profile_dir), 'workspaces': [str(self.source)]}

    def pool(self, specs):
        return WorkspacePool(self.store, self.root, specs, owner='lane', env=self.env)

    def test_checkpoints_old_lease_and_replays_at_original_path_in_new_clone(self):
        pool = self.pool([self.current, self.alias])
        fresh = pool.lease('fresh-attempt', 'app')
        self.assertIsNone(pool._admin_reason(fresh, self.current))
        self.assertNotEqual(fresh, self.source)
        self.assertEqual(fingerprint(self.source), self.before)

        [checkpoint] = pool.suspend(self.attempt.id, self.metadata, writer_stopped=True)
        pool._checkpoints().verify(Path(checkpoint))
        self.assertEqual(pool.leased_to(self.attempt.id), [])
        self.assertFalse(self.source.exists())
        self.assertEqual(pool.leased_to('fresh-attempt'), [str(fresh)])

        restarted = self.pool([self.current, self.alias])
        paths, [manifest] = restarted.restore(self.attempt.id, expected_repos={'app'})
        self.assertEqual(paths, [str(self.source)])
        self.assertIsNone(restarted._admin_reason(self.source, self.current))
        original = replace(self.attempt, session_id='native-session', workspaces=[str(self.source)])
        coordinator = WorkspaceCoordinator(SimpleNamespace(agent=SimpleNamespace(profile_dir=self.profile_dir)))
        self.assertEqual(coordinator.restore_session_verdict(original, paths, [manifest]),
                         (True, 'workspace_restore_same_path'))
        self.assertEqual(fingerprint(self.source), self.before)
        self.assertEqual(git(self.source, 'ls-files', '--stage', '-z'), self.index)
        self.assertEqual(git(self.source, 'symbolic-ref', 'HEAD'), 'refs/heads/saved-branch')

    def test_missing_old_checkout_after_interrupted_release_is_reconciled(self):
        pool = self.pool([self.current, self.alias])
        pool._checkpoints()
        self.store.db.executescript(
            "CREATE TRIGGER interrupt_rebind BEFORE UPDATE OF phase ON workspace_checkpoints "
            "WHEN NEW.phase='released' BEGIN SELECT RAISE(FAIL, 'interrupted release'); END;")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'interrupted release'):
            pool.suspend(self.attempt.id, self.metadata, writer_stopped=True)
        [journal] = pool._checkpoint_rows(self.attempt.id)
        self.assertEqual(journal['phase'], 'releasing')
        self.assertFalse(self.source.exists())
        self.assertEqual(pool.leased_to(self.attempt.id), [str(self.source)])
        self.store.db.execute('DROP TRIGGER interrupt_rebind')

        restarted = self.pool([self.current, self.alias])
        self.assertEqual(restarted.suspend(self.attempt.id, self.metadata, writer_stopped=True),
                         [journal['checkpoint']])
        paths, _ = restarted.restore(self.attempt.id, expected_repos={'app'})
        self.assertEqual(paths, [str(self.source)])
        self.assertEqual(fingerprint(self.source), self.before)

    def test_foreign_admin_remains_refused_even_for_an_explicit_alias(self):
        pool = self.pool([self.current, self.alias])
        admin = Path(git(self.source, 'rev-parse', '--absolute-git-dir'))
        back_link = admin / 'gitdir'
        other = self.source.with_name('slot-99') / '.git'
        back_link.write_text(str(other) + '\n')
        with self.assertRaisesRegex(WorkspaceError, 'admin link requires operator inspection'):
            pool.suspend(self.attempt.id, self.metadata, writer_stopped=True)
        self.assertEqual(back_link.read_text().strip(), str(other))
        self.assertEqual(pool.leased_to(self.attempt.id), [str(self.source)])
        self.assertEqual(pool._checkpoint_rows(self.attempt.id), [])

    def test_equal_remotes_alone_do_not_authorize_the_old_clone(self):
        pool = self.pool([self.current, replace(self.alias, pool_alias_of='')])
        with self.assertRaisesRegex(WorkspaceError, 'admin link requires operator inspection'):
            pool.suspend(self.attempt.id, self.metadata, writer_stopped=True)
        self.assertEqual(pool.leased_to(self.attempt.id), [str(self.source)])
        self.assertEqual(fingerprint(self.source), self.before)
