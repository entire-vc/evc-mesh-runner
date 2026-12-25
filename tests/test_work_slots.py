"""Admission and status for classified work, using the normal runner and host gates."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fakes import FakeMesh, HarnessGate, finish, task, write_replies
from test_make_room_chats import FakeTmux
from test_runner import Bench

from mesh_runner import config, host_admission, interactive, runner_status, tui_driver, work_slots
from mesh_runner.store import ACTIVE, Store


class SlotConfig(unittest.TestCase):
    def load(self, settings="", lane=""):
        with tempfile.TemporaryDirectory() as root:
            key = Path(root) / "key"
            key.write_text("test-key")
            key.chmod(0o600)
            raw = f"""
[runner]
mesh_url = "http://mesh"
{settings}
[[agents]]
name = "builder"
profile_dir = "{root}"
key_file = "{key}"
max_parallel = 3
{lane}
"""
            return config.load(Path(root) / "runner.toml", source_raw=raw.encode())

    def test_inheritance_and_ordered_overrides(self):
        cfg = self.load('fast_reserve_slots = 1\nlong_max_slots = 2',
                        'long_max_slots = 0\nwork_class_rules = ['
                        '{work_class="long", labels=["epic"], mode="review"},'
                        '{work_class="fast", priority="high"}]')
        agent = cfg.agents[0]
        self.assertEqual((cfg.fast_reserve_slots, cfg.long_max_slots), (1, 2))
        self.assertEqual(agent.long_max_slots, 0)
        card = task(1, priority="high", labels=["epic"])
        self.assertEqual(work_slots.classify(agent.work_class_rules, dict(card, _mode="review")), "long")
        self.assertEqual(work_slots.classify(agent.work_class_rules, card), "fast")
        self.assertEqual(work_slots.classify(agent.work_class_rules, task(2, priority="urgent")), "standard")

    def test_default_rules(self):
        rules = self.load().work_class_rules
        for label in ("wake:manual", "epic", "migration"):
            card = task(1, labels=[label])
            self.assertEqual(work_slots.classify(rules, card), "long")
            self.assertEqual(work_slots.classify(rules, dict(card, priority="urgent")), "fast")
        self.assertEqual(work_slots.classify(rules, task(2, priority="high"), "review"), "fast")
        self.assertEqual(work_slots.classify(rules, task(3), "review"), "standard")

    def test_invalid_limits_and_rules(self):
        for setting in ('fast_reserve_slots = 3', 'fast_reserve_slots = -1', 'long_max_slots = -1',
                        'long_max_slots = true', 'interactive_fast_reserve_sessions = 20',
                        'interactive_fast_reserve_sessions = -1',
                        'work_class_rules = [{work_class="slow", mode="work"}]',
                        'work_class_rules = [{work_class="fast", labels="epic"}]'):
            with self.subTest(setting=setting), self.assertRaises(config.ConfigError):
                self.load(setting)
        with self.assertRaises(config.ConfigError):
            self.load(lane="fast_reserve_slots = 3")

    def test_old_attempts_migrate_once(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "r.sqlite"
            store = Store(path)
            a = store.create("builder", task(1)["id"], "claude")
            store.db.execute("ALTER TABLE attempts DROP COLUMN work_class")
            store.db.close()
            store = Store(path)
            self.assertEqual(store.get(a.id).work_class, "standard")
            store.update(store.get(a.id), work_class="fast")
            store.db.close()
            store = Store(path)
            self.assertEqual(store.get(a.id).work_class, "fast")
            store.db.close()


class LaneSlots(Bench):
    def active(self, r):
        return {a.task_id: a.work_class for a in r.store.by_state(self.agent.name, ACTIVE)}

    def test_new_starts_preserve_the_last_slot_and_admit_fast(self):
        self.agent.fast_reserve_slots = 1
        cards = [task(1), task(2, labels=["migration"]), task(3), task(4, labels=["epic"])]
        mesh = FakeMesh(cards, max_concurrent=3)
        r = self.runner(mesh)
        gate = HarnessGate(self.root / "shared")
        replies = {card["id"][:8]: gate.reply(finish()) for card in cards[:2]}
        write_replies(self.replies, replies)
        r.tick()
        expected = {cards[0]["id"]: "standard", cards[1]["id"]: "long"}
        self.assertEqual(self.active(r), expected)
        for i, fields in enumerate(({"labels": ["auto-incident"]}, {"priority": "urgent"},
                                    {"labels": ["kind:ops"]}), 5):
            fast = task(i, **fields)
            mesh.tasks[fast["id"]] = fast
            write_replies(self.replies, {**replies, fast["id"][:8]: finish()})
            r.start_new(1)
            self.assertEqual(self.active(r), {**expected, fast["id"]: "fast"})
            attempt = r.store.open_for_task(self.agent.name, fast["id"])
            r.procs[attempt.id].wait(timeout=10)
            r.settle_finished()
            self.assertEqual(self.active(r), expected)
        gate.release()

    def test_mesh_cap_change_exposes_invalid_reserve(self):
        self.agent.fast_reserve_slots = 1
        mesh = FakeMesh([task(1)], max_concurrent=1)
        r = self.runner(mesh)
        r.tick()
        self.assertEqual(self.active(r), {})
        self.assertIn("fast_reserve_slots", r.status()["error"])
        mesh.max_concurrent = 2
        r.tick()
        self.assertNotIn("error", r.status())
        self.assertEqual(self.active(r), {task(1)["id"]: "standard"})

    def test_default_order_and_classification(self):
        cards = [task(1, priority="high"), task(2, labels=["kind:ops"]), task(3, labels=["epic"])]
        r = self.runner(FakeMesh(cards))
        r.tick()
        self.assertEqual(self.active(r), {cards[0]["id"]: "standard", cards[1]["id"]: "fast"})

    def test_fast_precedes_ordinary_and_long_limit_skips_only_long(self):
        self.agent.fast_reserve_slots = 1
        self.agent.long_max_slots = 1
        cards = [task(1, labels=["epic"]), task(2, labels=["migration"]), task(3),
                 task(4, labels=["kind:ops"])]
        r = self.runner(FakeMesh(cards, max_concurrent=4))
        r.tick()
        self.assertEqual(self.active(r), {cards[0]["id"]: "long", cards[2]["id"]: "standard",
                                          cards[3]["id"]: "fast"})
        events = (self.cfg.state_dir / "events.jsonl").read_text().splitlines()
        self.assertEqual([e["work_class"] for e in map(json.loads, events) if e["kind"] == "start"],
                         ["fast", "long", "standard"])

    def test_resume_reserves_room_and_keeps_stored_class(self):
        self.agent.fast_reserve_slots = 1
        r = self.runner(FakeMesh([], max_concurrent=3))
        r.refresh_me()
        for i, kind in enumerate(("long", "standard", "fast"), 1):
            a = r.store.create(self.agent.name, task(i)["id"], "claude", work_class=kind)
            r.store.update(a, state="ready")
        r.store.create(self.agent.name, task(4)["id"], "claude")
        with patch.object(r, "_resume_one", side_effect=lambda a: r.store.update(a, state="running")):
            self.assertEqual(r.resume_ready(2), 1)
        self.assertEqual(self.active(r), {task(4)["id"]: "standard", task(3)["id"]: "fast"})

    def test_long_limit_applies_to_resumes(self):
        self.agent.long_max_slots = 1
        r = self.runner(FakeMesh([], max_concurrent=3))
        r.refresh_me()
        r.store.create(self.agent.name, task(1)["id"], "claude", work_class="long")
        for i, kind in enumerate(("long", "standard"), 2):
            a = r.store.create(self.agent.name, task(i)["id"], "claude", work_class=kind)
            r.store.update(a, state="ready")
        with patch.object(r, "_resume_one", side_effect=lambda a: r.store.update(a, state="running")):
            self.assertEqual(r.resume_ready(2), 1)
        self.assertEqual(self.active(r), {task(1)["id"]: "long", task(3)["id"]: "standard"})

    def test_new_fast_precedes_ordinary_resume_for_shared_room(self):
        self.agent.fast_reserve_slots = 1
        ordinary, fast = task(1), task(2, labels=["auto-incident"])
        r = self.runner(FakeMesh([ordinary, fast]))
        a = r.store.create(self.agent.name, ordinary["id"], "claude")
        r.store.update(a, state="ready")
        with patch.object(r, "_resume_one", side_effect=lambda a: r.store.update(a, state="running")):
            r.tick()
        self.assertEqual(self.active(r), {fast["id"]: "fast"})
        self.assertEqual(r.store.get(a.id).state, "ready")

    def test_status_counts_only_active_and_events_include_class(self):
        self.agent.fast_reserve_slots = 1
        self.cfg.interactive_fast_reserve_sessions = 2
        r = self.runner(FakeMesh([task(1, labels=["kind:ops"]), task(2, labels=["epic"])],
                                 max_concurrent=3))
        r.tick()
        a = r.store.create(self.agent.name, task(3)["id"], "claude")
        r.store.update(a, state="waiting")
        row = r.status()
        expected = {"fast": {"active": 1, "reserve": 1}, "long": {"active": 1},
                    "standard": {"active": 0}}
        self.assertEqual(row["slots_by_class"], expected)
        self.assertEqual({a["work_class"] for a in row["attempts"]}, set(expected))
        runner = type("Runner", (), {"cfg": self.cfg, "store": r.store, "outcome_sources": lambda self: {}})()
        other = {"agent": "other", "slots_by_class": work_slots.breakdown(["fast", "standard"], 0)}
        runner_status.publish(runner, [row, other, {"agent": "offline", "error": "unavailable"}], time.time())
        status = json.loads((self.cfg.state_dir / "status.json").read_text())
        self.assertEqual(status["slots_by_class"], {"fast": {"active": 2, "reserve": 2},
                                                   "long": {"active": 1}, "standard": {"active": 1}})
        events = (self.cfg.state_dir / "events.jsonl").read_text().splitlines()
        self.assertEqual([e["work_class"] for e in map(json.loads, events) if e["kind"] == "start"],
                         ["fast", "long"])


class HostSlots(unittest.TestCase):
    def test_driver_options_preserve_harness_arguments(self):
        argv = ["--agent", "builder", "--", "claude", "--resume", "id"]
        self.assertEqual(interactive.with_host_reserve(argv, 0, "fast"), argv)
        opts, harness = tui_driver.parse_args(interactive.with_host_reserve(argv, 1, "fast"))
        self.assertEqual(opts, {"agent": "builder", "fast_reserve": "1", "work_class": "fast"})
        self.assertEqual(harness, argv[3:])

    def test_windows_and_editor_leases_share_the_reserve(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tmux = FakeTmux([("mr-builder", "chat-a")])
            gate = host_admission.HostAdmission(root, 3, tmux, fast_reserve=1)
            release_slot = gate._forget
            with gate.acquire(time.monotonic() + 1):
                for kind, allowed in (("standard", False), ("long", False), ("fast", True)):
                    with host_admission.start_lock(root):
                        self.assertEqual(host_admission.make_room(
                            tmux, root, 3, fast_reserve=1, work_class=kind, read_own_meta=gate._meta,
                            pid_alive=gate._alive, forget=release_slot, chat_prefix="chat-"), allowed)
                with self.assertRaises(host_admission.AdmissionTimeout):
                    gate.acquire(time.monotonic() + 0.01)
