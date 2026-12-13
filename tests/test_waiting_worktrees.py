"""Clean worktrees return to the pool while a real turn waits."""
import datetime as dt
from pathlib import Path

from fakes import FakeMesh, calls, task, wait_time, write_replies
from mesh_runner.store import iso, now
from mesh_runner.workspace import RepoSpec, git
from test_runner import Bench
from test_workspace import make_repo


class WaitingWorktrees(Bench):
    def add_repos(self, count):
        for index in range(count):
            name = f"repo-{index}"
            root = self.root / name
            root.mkdir()
            self.agent.repos.append(RepoSpec(name, make_repo(root), max_slots=4))

    def test_six_tasks_can_wait_with_ten_repositories_and_four_slots_per_repo(self):
        self.add_repos(9)
        cards = [task(index) for index in range(1, 7)]
        mesh = FakeMesh([], max_concurrent=1)
        write_replies(self.replies, {
            card["id"][:8]: wait_time(why="external work") for card in cards
        })
        runner = self.runner(mesh)
        for card in cards:
            mesh.tasks[card["id"]] = card
            self.settle_all(runner)

        waiting = runner.store.by_state(self.agent.name, ("waiting",))
        self.assertEqual({a.task_id for a in waiting}, {card["id"] for card in cards})
        self.assertEqual(len(calls(self.calls)), 6)
        self.assertFalse(runner.status().get("pool_hold"))
        self.assertEqual(len(runner.pool.rows()), 10)
        self.assertEqual({row["state"] for row in runner.pool.rows()}, {"free"})
        self.assertTrue(all(not a.workspaces for a in waiting))

        woken = next(a for a in waiting if a.task_id == cards[0]["id"])
        runner.store.update(woken, wait={**woken.wait, "until": iso(now() - dt.timedelta(seconds=1))})
        runner.tick()
        resumed = runner.store.get(woken.id)
        self.assertEqual((resumed.state, resumed.session_id), ("running", woken.session_id))
        self.assertCountEqual(resumed.workspaces, [row["path"] for row in runner.pool.rows()])
        self.assertCountEqual(runner.pool.leased_paths(resumed.id), resumed.workspaces)
        self.settle_all(runner)

    def test_resume_releases_only_clean_slots_and_rejoins_with_retained_work(self):
        self.add_repos(3)
        card = task(1)
        short = card["id"][:8]
        write_replies(self.replies, {short: wait_time(), short + ":resume": wait_time()})
        mesh = FakeMesh([card], max_concurrent=1)
        runner = self.runner(mesh)
        runner.tick()
        running = runner.store.by_state(self.agent.name, ("running",))[0]
        paths = {Path(path).parent.name: Path(path) for path in running.workspaces}
        git(paths["app"], "checkout", "-b", "published-work")
        (paths["repo-0"] / "README").write_text("tracked change\n")
        (paths["repo-1"] / "draft.txt").write_text("untracked draft\n")
        git(paths["repo-2"], "commit", "--allow-empty", "-m", "unpublished")
        head = git(paths["repo-2"], "rev-parse", "HEAD")
        self.settle_all(runner)

        waiting = runner.store.get(running.id)
        self.assertEqual(waiting.state, "waiting")
        self.assertEqual(set(waiting.workspaces), {str(paths[name]) for name in paths if name != "app"})
        self.assertEqual(set(runner.pool.leased_paths(running.id)), set(waiting.workspaces))
        self.assertEqual(git(paths["app"], "branch", "--show-current"), "")
        self.assertEqual(runner.pool.lease("other-attempt", "app"), paths["app"])

        # Read the durable release receipt in a new Runner and force a different slot on wake.
        runner = self.runner(mesh)
        runner.store.update(waiting, wait={**waiting.wait, "until": iso(now() - dt.timedelta(seconds=1))})
        runner.tick()
        resumed = runner.store.get(running.id)
        self.assertEqual(resumed.state, "running")
        new_paths = {Path(path).parent.name: Path(path) for path in resumed.workspaces}
        self.assertEqual(set(new_paths), set(paths))
        self.assertNotEqual(new_paths["app"], paths["app"])
        self.assertEqual(new_paths["repo-0"], paths["repo-0"])
        self.assertEqual((new_paths["repo-0"] / "README").read_text(), "tracked change\n")
        self.assertEqual(new_paths["repo-1"], paths["repo-1"])
        self.assertEqual((new_paths["repo-1"] / "draft.txt").read_text(), "untracked draft\n")
        self.assertEqual(new_paths["repo-2"], paths["repo-2"])
        self.assertEqual(git(new_paths["repo-2"], "rev-parse", "HEAD"), head)
        self.settle_all(runner)
        initial, continued = calls(self.calls)
        self.assertFalse(initial["resume"])
        self.assertFalse(continued["resume"])
        self.assertIn("Clean workspaces returned to the pool", continued["prompt"])

    def test_restart_reclaims_a_clean_worktree_held_by_an_existing_wait(self):
        card = task(1, cat="in_progress")
        mesh = FakeMesh([card])
        runner = self.runner(mesh)
        attempt = runner.store.create(self.agent.name, card["id"], self.agent.harness)
        path = runner.pool.lease(attempt.id, "app")
        runner.store.update(attempt, state="waiting", workspaces=[str(path)],
                            wait={"kind": "time", "until": "2099-01-01T00:00:00Z"})

        runner = self.runner(mesh)
        runner.tick()
        waiting = runner.store.get(attempt.id)
        self.assertEqual((waiting.state, waiting.workspaces), ("waiting", []))
        self.assertEqual(runner.pool.leased_paths(attempt.id), [])
        self.assertEqual(runner.pool.rows()[0]["state"], "free")
