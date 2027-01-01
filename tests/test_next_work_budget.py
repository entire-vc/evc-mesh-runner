"""Worktree changes earn daily budget credit without extending a consecutive NEXT streak."""
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from fakes import AGENT_ID, FakeMesh, task, write_replies, next_turn
from mesh_runner.runner import CAP_WAIT
from test_requeue_on_cap import CapBench


class NextWorkBudget(CapBench):
    def spend(self, changing):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        self.cfg.daily_next_budget = 2
        self.agent.lead = "lead"
        write_replies(self.replies, {t["id"][:8]: next_turn()})
        r = self.runner(mesh)
        digests = iter(range(1000))
        r._work_digest = (lambda a: str(next(digests))) if changing else (lambda a: "same")
        r.tick()
        for turn in range(4):
            finished = self.finish_turn(r)
            if finished.state != "ready":
                break
            r.tick()
        return r, mesh, t

    def test_nexts_that_changed_the_worktree_do_not_hit_the_turn_cap(self):
        r, mesh, t = self.spend(changing=True)
        self.assertFalse(any("TURN CAP" in b for b in self.bodies(mesh, t)))
        self.assertEqual(r.store.outcomes_today(self.agent.name, t["id"]).get("next"), 0)

    def test_nexts_that_changed_nothing_still_hit_the_turn_cap(self):
        r, mesh, t = self.spend(changing=False)
        self.assertTrue(any("TURN CAP" in b for b in self.bodies(mesh, t)))


class UnknownDigest(NextWorkBudget):
    def test_unreadable_digest_at_the_end_is_still_charged(self):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        self.cfg.daily_next_budget = 2
        self.agent.lead = "lead"
        write_replies(self.replies, {t["id"][:8]: next_turn()})
        r = self.runner(mesh)
        calls = iter(["a", ""] * 10)
        r._work_digest = lambda a: next(calls)         # known at start, unreadable at the end
        r.tick()
        for turn in range(4):
            if self.finish_turn(r).state != "ready":
                break
            r.tick()
        self.assertTrue(any("TURN CAP" in b for b in self.bodies(mesh, t)))


class HardNextCap(CapBench):
    def test_micro_edits_hit_the_hard_cap_across_fresh_sessions(self):
        t = task(1)
        mesh = FakeMesh([t], max_concurrent=1)
        self.cfg.daily_next_budget = 100000
        self.cfg.max_turns = 10
        self.cfg.daily_start_cap = 4
        write_replies(self.replies, {t["id"][:8]: next_turn("one more edit")})
        r = self.runner(mesh)
        for turn in range(1, 31):
            r.tick()
            running = r.store.open_for_task(self.agent.name, t["id"])
            self.assertIsNotNone(running)
            self.assertEqual(running.state, "running")
            Path(running.workspaces[0], "README").write_text(f"Micro edit {turn}\n")
            self.finish_turn(r)
            if r.store.open_for_task(self.agent.name, t["id"]) is None:
                break

        self.assertEqual(turn, 24)
        attempts = r.store.on_task(t["id"])
        self.assertEqual(len(attempts), 3)
        self.assertEqual(sum(kind == "next_work" for a in attempts for _, kind, _ in r.store.events(a.id)), 24)
        self.assertEqual(r.store.outcomes_today(self.agent.name, t["id"])["next"], 0)
        self.assertTrue(any("TURN CAP" in b and "24 consecutive" in b for b in self.bodies(mesh, t)))
        self.assertEqual(mesh.tasks[t["id"]]["assignee_id"], AGENT_ID)
        record = json.loads(r.store.mark(self.agent.name, t["id"], CAP_WAIT)[0])
        record["at"] = "2000-01-01T00:00:00Z"
        r.store.mark(self.agent.name, t["id"], CAP_WAIT, json.dumps(record))
        r.tick()
        self.assertIsNone(r.store.open_for_task(self.agent.name, t["id"]))


class WorkDigest(CapBench):
    def test_digest_moves_with_a_commit_and_with_a_diff(self):
        with tempfile.TemporaryDirectory() as d:
            sh = lambda *c: subprocess.run(["git", "-C", d, *c], check=True, capture_output=True)
            sh("init", "-q")
            sh("config", "user.email", "t@t")
            sh("config", "user.name", "t")
            Path(d, "f").write_text("1")
            sh("add", "f")
            sh("commit", "-qm", "one")
            r = self.runner(FakeMesh([task(1)], max_concurrent=1))
            a = type("A", (), {"workspaces": [d]})()
            first = r._work_digest(a)
            self.assertEqual(first, r._work_digest(a))
            Path(d, "f").write_text("2")
            dirty = r._work_digest(a)
            self.assertNotEqual(first, dirty)
            sh("commit", "-qam", "two")
            clean = r._work_digest(a)
            Path(d, "new").write_text("x")                  # untracked only
            self.assertNotEqual(clean, r._work_digest(a))
            Path(d, "new").unlink()
            self.assertNotEqual(dirty, clean)
            self.assertEqual(r._work_digest(type("A", (), {"workspaces": []})()), "")


if __name__ == "__main__":
    unittest.main()
