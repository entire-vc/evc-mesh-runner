"""Pool renames retain the full ownership checkpoint through the ordinary launch path."""
import functools
import hashlib
import http.server
import json
import threading
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import test_ownership_workspace_return as ownership
from fakes import AGENT_ID, calls
from mesh_runner import repo_access, runner as rmod
from mesh_runner.checkpoint import fingerprint
from mesh_runner.checkpoint_admission import clone_identity
from mesh_runner.workspace import RepoSpec, InventoryError, git
from test_runner import Bench
from test_workspace import make_repo


class QuietFiles(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


class OwnershipPoolAlias(Bench):
    give_back = ownership.OwnershipWorkspaceReturn.give_back

    def departed(self, **kwargs):
        self.agent.repos = [replace(spec, max_slots=1) for spec in self.agent.repos]
        # Capture clean ancillary worktrees as well, by losing ownership before
        # the turn can enter WAIT and release them.
        result = ownership.OwnershipWorkspaceReturn.departed(self, ownership_during_turn=True, **kwargs)
        r = result[0]
        for index, spec in enumerate(self.agent.repos[1:], 1):
            self.agent.repos[index] = replace(spec, max_slots=2)
            r.pool.repos[spec.name] = self.agent.repos[index]
        return result

    def migrate(self, r, *, name='renamed'):
        # A real local Git HTTP remote: identity, fetch, bundles and worktrees are not mocked.
        serving = self.root / 'http' / 'g'
        serving.mkdir(parents=True)
        (serving / 'app.git').symlink_to(self.root / 'origin.git', target_is_directory=True)
        git(self.root / 'origin.git', 'update-server-info')
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), functools.partial(
            QuietFiles, directory=str(serving.parent)))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        self.addCleanup(stop)
        url = f'http://{server.server_address[0]}:{server.server_port}/g/app.git'
        old = self.agent.repos[0]
        base = self.root / 'inventory-base'
        git(self.root, 'clone', '-q', str(self.root / 'origin.git'), str(base))
        git(old.base, 'remote', 'set-url', old.remote, url)
        git(old.base, 'remote', 'add', 'showcase', 'https://github.com/g/app.git')
        git(base, 'remote', 'set-url', 'origin', url)
        project = repo_access.identity('gitlab', '127.0.0.1', 'g/app')
        inventory = [RepoSpec(name, base, max_slots=4, project=project)]
        for extra in self.agent.repos[1:]:
            (serving / f'{extra.name}.git').symlink_to(extra.base.parent / 'origin.git',
                                                    target_is_directory=True)
            git(extra.base.parent / 'origin.git', 'update-server-info')
            git(extra.base, 'remote', 'set-url', extra.remote,
                url.replace('/app.git', f'/{extra.name}.git'))
            inventory.append(replace(extra, project=repo_access.identity(
                'gitlab', '127.0.0.1', f'g/{extra.name}')))
        self.cfg.host_repositories = inventory
        r.access.observe({'repository_access': {'revision': 1, 'repositories': [
            spec.project._asdict() for spec in inventory]}})
        r._apply_access()
        return self.cfg.host_repositories[0]

    def snapshots(self, r, attempt):
        return {row['checkpoint']: hashlib.sha256(
            (Path(row['checkpoint']) / 'manifest.json').read_bytes()).hexdigest()
                for row in r.pool._checkpoint_rows(attempt.id)}

    def test_roundtrip_renamed_pool_restores_full_wip_and_prompt_after_restart(self):
        side = self.root / 'side'
        side.mkdir()
        self.agent.repos.append(RepoSpec('side', make_repo(side)))
        r, original, first, holder, branch, head = self.departed(dirty=True)
        # Recapture a complete staged/unstaged/untracked generation through an ordinary return.
        returned = self.give_back(r, original, live=True)
        path = Path(returned.workspaces[0])
        (path / 'README').write_text('staged work\n')
        git(path, 'add', 'README')
        (path / 'README').write_text('unstaged work\n')
        (path / 'untracked').write_text('untracked work\n')
        expected = fingerprint(path)
        side_path = Path(returned.workspaces[1])
        git(side_path, 'checkout', '-q', '-b', 'builder/side-work')
        (side_path / 'README').write_text('independent side commit\n')
        git(side_path, 'commit', '-qam', 'side work')
        (side_path / 'README').write_text('side uncommitted work\n')
        side_expected = fingerprint(side_path)
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        self.finish_turn(r)
        before = self.snapshots(r, returned)
        earlier = self.snapshots(r, first)
        self.assertEqual(len(before), 2)
        spec = self.migrate(r)
        r = self.runner(r.mesh)  # migration and snapshots survive daemon replacement
        later = self.give_back(r, original)
        self.assertEqual(later.state, 'waiting')
        target = Path(later.workspaces[0])
        self.assertEqual(target.parent.name, spec.name)
        self.assertEqual(fingerprint(target), expected)
        self.assertEqual(git(target, 'symbolic-ref', '--short', 'HEAD'), branch)
        self.assertEqual(git(target, 'rev-parse', 'HEAD'), head)
        self.assertEqual(fingerprint(Path(later.workspaces[1])), side_expected)
        self.assertEqual(git(Path(later.workspaces[1]), 'symbolic-ref', '--short', 'HEAD'),
                         'builder/side-work')
        self.assertEqual(r.pool.leased_paths(later.id), later.workspaces)
        self.assertEqual(self.snapshots(r, returned), before)
        self.assertEqual(self.snapshots(r, later), before)
        self.assertEqual(self.snapshots(r, first), earlier)
        self.assertIn(str(target), calls(self.calls)[-1]['prompt'])
        self.assertFalse(calls(self.calls)[-1]['resume'])
        self.assertTrue(r.pool.attempt_holds_slot(holder.id))
        # A later ordinary ownership roundtrip adopts the new generation, with no alias left in it.
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        r.tick()
        again = self.give_back(r, original)
        self.assertEqual(again.state, 'waiting')
        self.assertEqual(fingerprint(Path(again.workspaces[0])), expected)
        self.assertEqual(fingerprint(Path(again.workspaces[1])), side_expected)

    def test_revoked_binding_waits_across_ticks_and_restart_then_restores(self):
        side = self.root / 'side'
        side.mkdir()
        self.agent.repos.append(RepoSpec('side', make_repo(side)))
        r, original, first, holder, branch, head = self.departed(dirty=True)
        side_spec = self.agent.repos.pop()
        r.pool.repos.pop(side_spec.name)
        task_id = original['id']
        r.mesh.tasks[task_id]['assignee_id'] = AGENT_ID
        before = self.snapshots(r, first)
        journal = r.pool._checkpoint_rows(first.id)

        def aborted(runner):
            return runner.store.db.execute(
                "SELECT COUNT(*) FROM attempts WHERE task_id=? AND state='aborted' AND pid=0 AND turns=0",
                (task_id,),
            ).fetchone()[0]

        clock = [1000.]
        counts = []
        with patch.object(rmod.time, 'monotonic', side_effect=lambda: clock[0]):
            r.tick()
            counts.append(aborted(r))
            clock[0] += 1
            r.tick()
            counts.append(aborted(r))
            clock[0] += self.cfg.abort_backoff_minutes * 60 + 1
            r.tick()
            counts.append(aborted(r))
            unrelated = self.root / 'unrelated'
            unrelated.mkdir()
            self.agent.repos.append(RepoSpec('unrelated', make_repo(unrelated)))
            restarted = self.runner(r.mesh)
            restarted.tick()
            counts.append(aborted(restarted))
        self.assertEqual(counts, [1, 1, 1, 1])
        self.assertEqual(self.snapshots(restarted, first), before)
        self.assertEqual(restarted.pool._checkpoint_rows(first.id), journal)
        self.assertIn('repository no longer admitted',
                      next(a.note for a in restarted.store.on_task(task_id) if a.state == 'aborted'))

        self.agent.repos.append(side_spec)
        restarted.pool.repos[side_spec.name] = side_spec
        restarted.tick()
        self.assertEqual(aborted(restarted), 1)
        started = [a for a in restarted.store.on_task(task_id) if a.id != first.id and a.turns]
        self.assertEqual([(a.state, a.turns) for a in started], [('running', 1)])
        paths = {Path(p).parent.name: Path(p) for p in started[0].workspaces}
        self.assertEqual(set(paths), {'app', 'side', 'unrelated'})
        self.assertEqual(git(paths['app'], 'rev-parse', 'HEAD'), head)
        self.assertEqual((paths['app'] / 'README').read_text(), self.expected_tree)
        waiting = self.finish_turn(restarted)
        self.assertEqual((waiting.state, waiting.workspaces), ('waiting', [str(paths['app'])]))
        self.assertEqual(restarted.store.get(holder.id).state, 'waiting')

    def test_refusal_keeps_all_snapshots_and_journals_without_a_lease(self):
        r, original, first, holder, branch, head = self.departed(dirty=True)
        spec = self.migrate(r)
        before = self.snapshots(r, first)
        later = r.store.create('builder', original['id'], self.agent.harness)
        # Positive control: this source must restore when exactly one permitted identity matches.
        for case in ('revoked', 'other-project', 'same-name-other', 'showcase', 'ambiguous',
                     'inventory-clone-differs', 'registered-clone-differs'):
            with self.subTest(case=case):
                self.cfg.host_repositories = [spec]
                r.access.current = repo_access.Access(2, frozenset([spec.project]))
                r.pool.repos[spec.name] = spec
                git(self.agent.repos[0].base, 'remote', 'set-url', 'origin',
                    'http://{host}:1/g/app.git'.format(host='127.0.0.1'))
                git(spec.base, 'remote', 'set-url', 'origin',
                    'http://{host}:1/g/app.git'.format(host='127.0.0.1'))
                if case == 'revoked':
                    r.access.current = repo_access.Access(2, frozenset())
                elif case in ('other-project', 'same-name-other'):
                    self.cfg.host_repositories = [replace(spec,
                        name='app' if case == 'same-name-other' else spec.name, project=repo_access.identity(
                        'gitlab', '127.0.0.1', 'g/other'))]
                    r.access.current = repo_access.Access(2, frozenset([self.cfg.host_repositories[0].project]))
                elif case == 'showcase':
                    git(self.agent.repos[0].base, 'remote', 'set-url', 'origin',
                        'https://github.com/g/app.git')
                elif case == 'ambiguous':
                    self.cfg.host_repositories.append(replace(spec, name='another'))
                elif case == 'inventory-clone-differs':
                    git(spec.base, 'remote', 'set-url', 'origin', 'https://other.example/g/app.git')
                else:
                    r.pool.repos[spec.name] = replace(spec, remote='absent')
                previous = r.pool._checkpoint_rows(first.id)
                with self.assertRaises(InventoryError):
                    r._ownership_checkpoints(later, original)
                self.assertEqual(r.pool._checkpoint_rows(first.id), previous)
                self.assertEqual(r.pool._checkpoint_rows(later.id), [])
                self.assertEqual(r.pool.leased_to(later.id), [])
                self.assertEqual(self.snapshots(r, first), before)

    def two_departed_pools(self):
        base = self.root / 'duplicate-base'
        git(self.root, 'clone', '-q', str(self.root / 'origin.git'), str(base))
        git(base, 'config', 'user.name', 't')
        git(base, 'config', 'user.email', 't@example.com')
        self.agent.repos.append(RepoSpec('renamed', base))
        r, original, first, holder, branch, head = self.departed(dirty=True)
        returned = self.give_back(r, original, live=True)
        expected = {}
        branches = {}
        for index, workspace in enumerate(returned.workspaces):
            path = Path(workspace)
            # Identical branch names in independent clones must retain their different HEADs.
            git(path, 'checkout', '-q', '-b', 'builder/pool-work')
            (path / 'README').write_text(f'pool {index} commit\n')
            git(path, 'commit', '-qam', f'pool {index} work')
            (path / 'README').write_text(f'pool {index} staged\n')
            git(path, 'add', 'README')
            (path / 'README').write_text(f'pool {index} unstaged\n')
            (path / 'untracked').write_text(f'pool {index} untracked\n')
            expected[path.parent.name] = fingerprint(path)
            branches[path.parent.name] = git(path, 'symbolic-ref', 'HEAD')
        self.assertNotEqual(expected['app']['head'], expected['renamed']['head'])
        r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
        self.finish_turn(r)
        before = self.snapshots(r, returned)
        previous = r.pool._checkpoint_rows(returned.id)
        self.assertEqual(len(before), 2)
        spec = self.migrate(r)
        git(base, 'remote', 'set-url', 'origin', git(spec.base, 'remote', 'get-url', 'origin'))
        self.cfg.host_repositories = [spec]
        r.access.observe({'repository_access': {'revision': 2, 'repositories': [spec.project._asdict()]}})
        r._apply_access()
        return r, original, first, returned, before, previous, expected, branches, spec

    def test_two_real_source_pools_refuse_without_choosing_a_head_or_changing_snapshots(self):
        r, original, first, returned, before, previous, expected, branches, spec = self.two_departed_pools()
        later = self.give_back(r, original)
        self.assertEqual(later.state, 'aborted')
        self.assertIn('multiple source pools', later.note)
        self.assertEqual(r.pool._checkpoint_rows(returned.id), previous)
        self.assertEqual(r.pool._checkpoint_rows(later.id), [])
        self.assertEqual(r.pool.leased_to(later.id), [])
        self.assertEqual(self.snapshots(r, returned), before)
        for row in previous:
            checkpoint = Path(row['checkpoint'])
            manifest = r.pool._checkpoints().read(checkpoint)
            self.assertEqual(manifest['fingerprint'], expected[row['repo']])
            self.assertEqual(manifest['branch'], branches[row['repo']])
            r.pool._checkpoints().verify(checkpoint)

    def test_explicit_pool_alias_restores_both_heads_and_full_wip_through_restart_and_return(self):
        r, original, first, returned, before, previous, expected, branches, spec = self.two_departed_pools()
        earlier = self.snapshots(r, first)
        alias = replace(self.agent.repos[0], project=spec.project, pool_alias_of=spec.name)
        self.cfg.host_repositories = [alias, spec]  # declaration order does not select a HEAD
        r = self.runner(r.mesh)
        later = self.give_back(r, original)
        for generation in range(2):
            self.assertEqual(later.state, 'waiting')
            self.assertEqual(len(later.workspaces), 2)
            self.assertEqual(r.pool.leased_paths(later.id), later.workspaces)
            prompt = calls(self.calls)[-1]['prompt']
            prefix = '[runner] Explicit pool aliases: '
            notices = [line for line in prompt.splitlines() if line.startswith(prefix)]
            self.assertEqual(len(notices), 1)
            receipt = {item['pool']: item for item in json.loads(notices[0][len(prefix):])['workspaces']}
            self.assertEqual(set(receipt), {'app', 'renamed'})
            self.assertEqual(receipt['app']['pool_alias_of'], 'renamed')
            self.assertEqual(receipt['renamed']['pool_alias_of'], '')
            for workspace in later.workspaces:
                path = Path(workspace)
                name = path.parent.name
                self.assertEqual(fingerprint(path), expected[name])
                self.assertEqual(git(path, 'symbolic-ref', 'HEAD'), branches[name])
                self.assertIn(str(path), prompt)
                self.assertIn(expected[name]['head'], prompt)
                self.assertIn(branches[name], prompt)
                self.assertEqual(receipt[name]['project'], spec.project._asdict())
                self.assertEqual(receipt[name]['workspace'], str(path))
                self.assertEqual(receipt[name]['head'], expected[name]['head'])
            self.assertEqual(self.snapshots(r, returned), before)
            self.assertEqual(self.snapshots(r, first), earlier)
            if generation == 0:
                self.assertEqual(self.snapshots(r, later), before)
                r.mesh.tasks[original['id']]['assignee_id'] = 'agent-lead'
                r.tick()
                r = self.runner(r.mesh)
                later = self.give_back(r, original)

    def test_explicit_alias_does_not_bypass_identity_revocation_or_clone_separation(self):
        r, original, first, returned, before, previous, expected, branches, spec = self.two_departed_pools()
        alias = replace(self.agent.repos[0], project=spec.project, pool_alias_of=spec.name)
        later = r.store.create('builder', original['id'], self.agent.harness)
        alias_url = git(alias.base, 'remote', 'get-url', alias.remote)
        for case in ('revoked', 'other-project', 'showcase', 'missing-primary', 'ambiguous', 'shared-clone'):
            with self.subTest(case=case):
                self.cfg.host_repositories = [spec, alias]
                r.access.current = repo_access.Access(3, frozenset([spec.project]))
                r.pool.repos[alias.name] = alias
                git(alias.base, 'remote', 'set-url', alias.remote, alias_url)
                if case == 'revoked':
                    r.access.current = repo_access.Access(3, frozenset())
                elif case == 'other-project':
                    other = repo_access.identity('gitlab', '127.0.0.1', 'g/other')
                    self.cfg.host_repositories = [replace(spec, project=other), replace(alias, project=other)]
                    r.access.current = repo_access.Access(3, frozenset([other]))
                elif case == 'showcase':
                    git(alias.base, 'remote', 'set-url', alias.remote, 'https://github.com/g/app.git')
                elif case == 'missing-primary':
                    self.cfg.host_repositories = [alias]
                elif case == 'ambiguous':
                    self.cfg.host_repositories.append(replace(spec, name='another'))
                else:
                    r.pool.repos[alias.name] = replace(alias, base=r.pool.repos[spec.name].base)
                with self.assertRaises(InventoryError):
                    r._ownership_checkpoints(later, original)
                self.assertEqual(r.pool._checkpoint_rows(returned.id), previous)
                self.assertEqual(r.pool._checkpoint_rows(later.id), [])
                self.assertEqual(r.pool.leased_to(later.id), [])
                self.assertEqual(self.snapshots(r, returned), before)

    def test_clone_identity_uses_selected_remote_and_normalizes_git_transports(self):
        spec = self.agent.repos[0]
        expected = repo_access.identity('gitlab', 'forge.example.test', 'g/app')
        for url in ('git@forge.example.test:g/app.git', 'ssh://git@forge.example.test:2222/g/app.git',
                    'https://Forge.Example.Test/g/app.git'):
            with self.subTest(url=url):
                git(spec.base, 'remote', 'set-url', 'origin', url)
                self.assertEqual(clone_identity(spec), expected)
        git(spec.base, 'remote', 'add', 'showcase', 'https://github.com/g/app.git')
        self.assertEqual(clone_identity(replace(spec, remote='showcase')),
                         repo_access.identity('github', 'github.com', 'g/app'))
        self.assertIsNone(clone_identity(replace(spec, remote='absent')))
        for url in (str(self.root / 'origin.git'), 'file:///g/app.git',
                    'https://forge.example.test/g/../app.git', 'https://forge.example.test/g/app.git?token=x'):
            with self.subTest(url=url):
                git(spec.base, 'remote', 'set-url', 'origin', url)
                self.assertIsNone(clone_identity(spec))

    def test_rename_adoption_is_atomic_and_idempotent_across_restart(self):
        r, original, first, holder, branch, head = self.departed(dirty=True)
        self.migrate(r)
        later = r.store.create('builder', original['id'], self.agent.harness)
        before = self.snapshots(r, first)
        rows = r._ownership_checkpoints(later, original)
        self.assertEqual([row['repo'] for row in rows], ['renamed'])
        self.assertEqual(r.pool.leased_to(later.id), [])
        self.assertEqual(r.store.get(later.id).workspaces, first.workspaces)
        r = self.runner(r.mesh)
        self.assertEqual(r._ownership_checkpoints(r.store.get(later.id), original), rows)
        paths, _ = r.pool.restore(later.id, expected_repos={'renamed'})
        self.assertEqual(git(Path(paths[0]), 'rev-parse', 'HEAD'), head)
        self.assertEqual(git(Path(paths[0]), 'symbolic-ref', '--short', 'HEAD'), branch)
        self.assertEqual((Path(paths[0]) / 'README').read_text(), self.expected_tree)
        self.assertEqual(self.snapshots(r, later), before)
