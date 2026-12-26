"""Local registry recovery with real SQLite and the external Mesh fixture."""
import os
from unittest.mock import patch

from fakes import FakeMesh, task
from mesh_runner.runner import AgentRunner, Runner
from mesh_runner.store import Store
from test_runner import Bench


class OrphanAttempts(Bench):
    def test_closed_writer_without_checkout_requires_two_consecutive_reads(self):
        card = task(1)
        card["status_category"] = "cancelled"
        mesh = FakeMesh([card])
        r = self.runner(mesh)
        r.refresh_me()
        a = r.store.create(self.agent.name, card["id"], "claude")
        with patch.object(r, "_kill") as stop:
            r.store.update(a, state="running", pid=12345, checkout={})
            r.heartbeat()
            mesh.broken_tasks.add(card["id"])
            r.heartbeat()
            mesh.broken_tasks.clear()
            r.heartbeat()
            first = stop.call_count
            r.heartbeat()
            r.store.update(a, pid=0)
            self.assertEqual(first, 0)
            stop.assert_called_once()

    def test_closed_card_retires_disabled_shared_wait(self):
        card = task(1)
        card["status_category"] = "cancelled"
        r = self.runner(FakeMesh([card]))
        r.refresh_me()
        r.cfg.shared_result_waits = False
        a = r.store.create(self.agent.name, card["id"], "claude")
        r.store.update(a, state="waiting", wait={"kind": "shared_result"})
        r.check_wakes()
        self.assertEqual(r.store.get(a.id).state, "completed")

    def test_only_the_owner_archives_absent_lanes(self):
        store = Store(self.cfg.state_dir / "runner.sqlite")
        self.addCleanup(store.close)
        attempts = {}
        for n, state in enumerate(("waiting", "ready", "running", "starting", "unknown"), 1):
            a = store.create("moved", task(n)["id"], "claude")
            store.update(a, state=state, wait={"kind": "card"}, session_id="session")
            attempts[state] = a
        live = store.create("moved", task(6)["id"], "claude")
        store.update(live, state="running", pid=os.getpgrp())
        local = store.create(self.agent.name, task(7)["id"], "claude")
        store.update(local, state="waiting")
        observer = Runner(self.cfg, lock=False)
        self.addCleanup(observer.store.close)
        self.assertEqual(store.get(attempts["waiting"].id).state, "waiting")
        owner = Runner(self.cfg)
        self.addCleanup(owner.store.close)
        self.addCleanup(owner._lock.close)
        for state in ("waiting", "ready", "running", "starting"):
            archived = store.get(attempts[state].id)
            self.assertEqual(archived.state, "archived-lane")
            self.assertEqual((archived.wait, archived.session_id), ({"kind": "card"}, "session"))
        self.assertEqual(store.get(live.id).state, "running")
        self.assertEqual(store.get(local.id).state, "waiting")
        self.assertEqual(store.get(attempts["unknown"].id).state, "unknown")

    def test_closed_ready_card_retires_even_without_capacity(self):
        closed, active, unknown = task(1, cat="done"), task(2), task(3)
        mesh = FakeMesh([closed, active, unknown])
        mesh.broken_tasks.add(unknown["id"])
        self.cfg.state_dir.mkdir()
        store = Store(self.root / "ready.sqlite")
        self.addCleanup(store.close)
        lane = AgentRunner(self.cfg, self.agent, store, mesh=mesh, adapter=self.adapter)
        lane.refresh_me()
        for card in (closed, active, unknown):
            a = store.create(self.agent.name, card["id"], "claude")
            store.update(a, state="ready")
        lane.check_wakes()
        self.assertEqual([a.task_id for a in store.by_state(self.agent.name, ("ready",))],
                         [active["id"], unknown["id"]])
        self.assertEqual(store.by_state(self.agent.name, ("completed",))[0].task_id, closed["id"])
