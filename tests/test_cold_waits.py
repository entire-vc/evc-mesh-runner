"""Lane polling, event routing and operator counts for passive waits."""
import datetime as dt
import json
import time
from unittest.mock import patch

from fakes import AGENT_ID, FakeMesh, task
from mesh_runner import config, gmail_watch, store
from mesh_runner.runner import Runner, TaskOwners
from test_runner import Bench


class ColdWaits(Bench):
    def setUp(self):
        super().setUp()
        self.cfg.wake_poll_seconds = 120
        self.cfg.mesh_effects = True
        self.cfg.gmail_watch_v1 = True
        self.cfg.service_processes = ("gmail",)
        self.mesh = FakeMesh([])
        self.lane = self.runner(self.mesh)
        self.lane.refresh_me()
        self.runner_loop = Runner.__new__(Runner)
        self.runner_loop.cfg = self.cfg
        self.runner_loop.store = self.lane.store
        self.runner_loop.agents = [self.lane]
        self.runner_loop._wake_gen = {}
        self.runner_loop._task_owner = self.lane.owners = TaskOwners()
        self.clock = store.now()
        self.mono = 1000.0
        self.requests = []
        self.delay = 0
        # mock: external boundary — count Mesh calls and simulate network latency.
        for method in ("task", "comments", "put_runtime_state"):
            original = getattr(self.mesh, method)

            def request(tid, *args, original=original, method=method, **kwargs):
                self.requests.append((method, tid))
                time.sleep(self.delay)
                return original(tid, *args, **kwargs)

            setattr(self.mesh, method, request)

    def wait(self, kind, **fields):
        card = task(len(self.mesh.tasks) + 1, cat="in_progress", human_gate=kind == "blocking",
                    labels=["wake:manual"] if kind == "manual" else [])
        tid = card["id"]
        self.mesh.tasks[tid] = card
        a = self.lane.store.create(self.agent.name, tid, "claude")
        since = store.iso(self.clock - dt.timedelta(minutes=1))
        self.lane.store.update(a, state="waiting", wait=dict(kind=kind, since=since, started=since, **fields))
        return a

    def advance(self, seconds=0, *, tick=False):
        self.clock += dt.timedelta(seconds=seconds)
        self.mono += seconds
        self.requests.clear()
        # mock: external boundary — advance wall and monotonic clocks together without sleeping.
        with patch("mesh_runner.store.now", return_value=self.clock), patch("time.monotonic", return_value=self.mono):
            if tick:
                return self.lane.tick()
            self.lane.check_wakes()
            return self.lane.status()

    def test_config(self):
        def load(options=""):
            source = f'[runner]\nmesh_url = "http://mesh"\nstate_dir = "{self.root}/st"\n{options}'
            return config.load(self.root / "runner.toml", source_raw=source.encode())

        cfg = load()
        self.assertEqual((cfg.cold_wait_poll_seconds, cfg.time_wait_hot_lead_seconds), (300, 60))
        for interval in (60, 900):
            cfg = load(f"cold_wait_poll_seconds = {interval}\ntime_wait_hot_lead_seconds = 30")
            self.assertEqual((cfg.cold_wait_poll_seconds, cfg.time_wait_hot_lead_seconds), (interval, 30))
        for option in ("cold_wait_poll_seconds = 59", "cold_wait_poll_seconds = 901",
                       "cold_wait_poll_seconds = true", "time_wait_hot_lead_seconds = -1",
                       "time_wait_hot_lead_seconds = '60'"):
            with self.subTest(option=option), self.assertRaises(config.ConfigError):
                load(option)

    def test_full_tick_with_32_cold_waits(self):
        until = store.iso(self.clock + dt.timedelta(hours=1))
        for i in range(8):
            self.wait("manual")
            self.wait("blocking", handle="operator")
            self.wait("time", until=until)
            self.wait("gmail", gmail_reg=f"reg-{i}")
        self.advance(tick=True)
        self.assertEqual({tid for method, tid in self.requests if method == "task"}, set(self.mesh.tasks))
        # Mesh publishes runtime state for manual, blocking and time waits.
        self.assertEqual(len(self.mesh.runtime), 24)
        self.delay = 0.02
        start = time.perf_counter()
        status = self.advance(120, tick=True)
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 10)
        self.assertEqual(self.requests, [])
        print(f"32 cold waits: {elapsed:.3f}s, {len(self.requests)} task/comment/runtime requests")
        self.assertEqual(status["waiting_counts"], {"hot": 0, "cold": 32, "total": 32})
        self.assertTrue(all(row["wait_temp"] == "cold" for row in status["attempts"]))
        self.advance(179, tick=True)
        self.assertEqual(self.requests, [])
        self.delay = 0
        self.advance(1)
        self.assertEqual({tid for method, tid in self.requests if method == "task"}, set(self.mesh.tasks))

    def test_events_recheck_only_the_target_and_use_the_normal_wake_rules(self):
        manual = self.wait("manual")
        gate = self.wait("blocking", handle="operator")
        self.advance(tick=True)
        self.mesh.add_comment(manual.task_id, "ready", author="lead", at=self.clock)
        self.runner_loop.wake_event("comment.created", {"task_id": manual.task_id, "author_id": "agent-lead"})
        self.advance(1)
        self.assertEqual({tid for _, tid in self.requests}, {manual.task_id})
        self.assertEqual(self.lane.store.get(manual.id).state, "ready")
        self.mesh.tasks[gate.task_id]["human_gate"] = False
        self.runner_loop.wake_event("task.updated", {"task_id": gate.task_id, "assignee_id": AGENT_ID})
        self.advance(1)
        self.assertEqual({tid for _, tid in self.requests}, {gate.task_id})
        self.assertEqual(self.lane.store.get(gate.id).state, "ready")

    def test_event_during_poll_survives_and_duplicates_coalesce(self):
        a = self.wait("manual")
        original = self.mesh.task

        def read(tid):
            card = original(tid)
            for _ in range(3):
                self.runner_loop.wake_event("task.updated", {"task_id": tid, "assignee_id": AGENT_ID})
            return card

        # mock: external boundary — the event arrives while the Mesh request is in flight.
        with patch.object(self.mesh, "task", read):
            status = self.advance()
        self.assertEqual(status["attempts"][0]["wait_temp"], "hot")
        status = self.advance(1)
        self.assertEqual(self.requests.count(("task", a.task_id)), 1)
        self.assertEqual(status["attempts"][0]["wait_temp"], "cold")
        self.runner_loop.wake_event("comment.created", {"task_id": a.task_id, "author_id": AGENT_ID})
        self.advance(1)
        self.assertEqual(self.requests, [])

    def test_wait_event_records_temperature(self):
        for kind in ("manual", "mr"):
            self.lane.emit("wait", self.wait(kind), wait=kind)
        events = (self.cfg.state_dir / "events.jsonl").read_text().splitlines()
        self.assertEqual([json.loads(line)["wait_temp"] for line in events], ["cold", "hot"])

    def test_custom_interval_and_hot_lead(self):
        self.cfg.cold_wait_poll_seconds = 60
        self.cfg.time_wait_hot_lead_seconds = 30
        manual = self.wait("manual")
        timer = self.wait("time", until=store.iso(self.clock + dt.timedelta(seconds=100)))
        self.advance()
        self.advance(59)
        self.assertEqual(self.requests, [])
        self.advance(1)
        self.assertEqual({tid for _, tid in self.requests}, {manual.task_id, timer.task_id})
        self.advance(10)
        self.assertEqual({tid for _, tid in self.requests}, {timer.task_id})

    def test_time_window_and_expiry_bypass_the_previous_poll(self):
        timer = self.wait("time", until=store.iso(self.clock + dt.timedelta(seconds=90)))
        self.advance()
        self.advance(29)
        self.assertEqual(self.requests, [])
        status = self.advance(1)
        self.assertIn(("task", timer.task_id), self.requests)
        self.assertEqual(status["attempts"][0]["wait_temp"], "hot")
        self.assertEqual(self.lane.store.get(timer.id).state, "waiting")
        self.advance(60)
        self.assertEqual(self.lane.store.get(timer.id).state, "ready")

    def test_gmail_pending_wake_is_observed_immediately(self):
        a = self.wait("gmail", gmail_reg="reg")
        gmail_watch.ensure_schema(self.lane.store.db)
        db = self.lane.store.db
        db.execute("""INSERT INTO gmail_registration
            (id, mailbox, predicate_json, predicate_hash, observer_task, resume_agent, state,
             baseline_internal_ms, high_water_internal_ms, created_at)
            VALUES ('reg', 'mail', '{}', 'hash', ?, ?, 'active', 0, 0, 0)""", (a.task_id, AGENT_ID))
        self.advance()
        db.execute("UPDATE gmail_registration SET state='fired' WHERE id='reg'")
        db.execute("""INSERT INTO gmail_outbox (registration_id, idempotency_key, kind, target, payload_json)
            VALUES ('reg', 'key', 'wake', ?, '{"text":"new mail"}')""", (a.task_id,))
        self.assertEqual(self.lane.status()["attempts"][0]["wait_temp"], "hot")
        self.advance(1)
        self.assertEqual(self.lane.store.get(a.id).state, "ready")
        self.assertFalse(gmail_watch.pending(db, "reg", "wake"))

    def test_snapshot_sums_lanes_and_omits_temperature_on_ready(self):
        self.wait("manual")
        self.wait("mr")
        ready = self.wait("blocking")
        self.lane.store.update(ready, state="ready")
        row = self.lane.status()
        self.assertEqual(row["waiting_counts"], {"hot": 1, "cold": 1, "total": 2})
        self.assertEqual({a["wait"]: a.get("wait_temp") for a in row["attempts"]},
                         {"manual": "cold", "mr": "hot", "blocking": None})
        other = {"agent": "other", "waiting_counts": {"hot": 2, "cold": 3, "total": 5}}
        self.runner_loop.write_status([row, other, {"agent": "failed", "error": "unavailable"}])
        status = json.loads((self.cfg.state_dir / "status.json").read_text())
        self.assertEqual(status["waiting_counts"], {"hot": 3, "cold": 4, "total": 7})
