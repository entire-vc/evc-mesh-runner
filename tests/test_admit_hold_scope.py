"""Admit hold scope: task-only and pool-scoped server quota refusals do not
starve candidates with another verified route on the same lane, while true
global capacity/host holds preserve bounded backoff and same-pool queues
wait for confirmed evidence."""
import json
import sys
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from fakes import FakeMesh, FakeProfileAdapter, calls, task, wait_time, write_replies
from mesh_runner import runner as rmod
from mesh_runner.config import ConfigError, load
from mesh_runner.store import iso, now
from mesh_runner.runner_messages import pool_hold_ref
from mesh_runner.start_gate import GATE_HOLD, GATE_HOLD_SECONDS, GATE_HOLD_TASK, TASK_HOLD_SECONDS
from mesh_runner.runner import HOLD_WAKE_GUARD_SECONDS
from test_runner import Bench


POOL_KIMI = "kimi/acct/month"
POOL_CODEX = "codex/acct/7d"
POOL_REFUSAL = f"capacity: runtime.capacity: server admit hold pool_exhausted:{POOL_KIMI}"
GLOBAL_REFUSAL = "capacity: runtime.capacity: server admit hold acquire_refused:controller_unavailable"


class PoolHoldRefParsing(unittest.TestCase):
    def test_extracts_pool_scoped_refusals_only(self):
        for text, gate, expected in (
            (POOL_REFUSAL, None, POOL_KIMI),
            ("capacity: runtime.capacity: server admit hold pool_transfer:claude/acct/7d", None, "claude/acct/7d"),
            ("capacity: runtime.capacity: server admit hold pool_threshold:codex/acct/5h", None, "codex/acct/5h"),
            ("route: reserve_refused:pool_full:pool-a profile=SECRET", None, "pool-a"),
            ("capacity: runtime.capacity: server admit hold acquire_refused:pool_exhausted",
             {"RES_PROFILE": POOL_KIMI}, POOL_KIMI),
            ("capacity: runtime.capacity: server admit hold acquire_refused:pool_exhausted", None, ""),
            (GLOBAL_REFUSAL, {"RES_PROFILE": POOL_KIMI}, ""),
            ("HOLD_REASON_CODE=capacity\nRES_PROFILE=ignored", {"RES_PROFILE": POOL_KIMI}, ""),
            ("route: unavailable", {"RES_PROFILE": POOL_KIMI}, ""),
        ):
            with self.subTest(text=text, gate=gate):
                self.assertEqual(pool_hold_ref(text, gate), expected)


class _CheckoutSpyMesh(FakeMesh):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.checkout_calls: list[str] = []

    def checkout(self, tid, session_id, request_id, ttl_minutes=120):
        self.checkout_calls.append(tid)
        return super().checkout(tid, session_id, request_id, ttl_minutes=ttl_minutes)


class AdmitHoldScope(Bench):
    def _setup_two_routes(self, tasks, *, task_local_ids=(), admit_rc=GATE_HOLD,
                          admit_out=POOL_REFUSAL, reserve_profiles=True, use_env=True,
                          task_route_labels=False, ack_phases=(), refuse_phase="admit",
                          refuse_ids=None, open_pool=None, pool_file=None, recover_during_admit=False,
                          block_during_admit=False):
        """Configure a lane whose default route is kimi/acct/month and where
        ``task_local_ids`` have a saved allowed Codex route."""
        self.agent.harness = "claude"
        self.agent.alt = {"codex": {"profile": POOL_CODEX}}
        if task_route_labels:
            self.agent.task_route_harnesses = ["codex"]
        local_list = sorted(task_local_ids)
        ack_list = sorted(ack_phases)
        refuse_list = sorted(refuse_ids) if refuse_ids is not None else None
        if use_env:
            env_script = (
                "import os, json, sys\n"
                f"locals_set = set({local_list!r})\n"
                "tid = os.environ.get('MESH_RUNNER_TASK', '')\n"
                "if tid in locals_set:\n"
                "    print('MESH_RUNNER_HARNESS=codex')\n"
                f"    print('MESH_RUNNER_PROFILE={POOL_CODEX}')\n"
                "else:\n"
                "    print('MESH_RUNNER_HARNESS=claude')\n"
                f"    print('MESH_RUNNER_PROFILE={POOL_KIMI}')\n"
            )
            self.agent.env_command = [sys.executable, "-c", env_script]
        hook_log = self.root / "gate-calls.jsonl"
        first_block = (
            "    if phase == 'admit' and not pool:\n"
            "        from datetime import datetime, timedelta, timezone\n"
            "        observed = datetime.now(timezone.utc) - timedelta(seconds=30)\n"
            "        pool = dict(state='exhausted', verified=True, window='month',\n"
            "                    observed_at=observed.strftime('%Y-%m-%dT%H:%M:%SZ'))\n"
            f"        pathlib.Path(pool_file).write_text(json.dumps({{'pools': {{{POOL_KIMI!r}: pool}}}}))\n"
        ) if block_during_admit else ""
        # Catalog timestamps are rounded to seconds and can precede publication.
        recovery = (
            "        from datetime import datetime, timedelta, timezone\n"
            "        observed = datetime.now(timezone.utc) - timedelta(seconds=5)\n"
            f"        if {block_during_admit!r}:\n"
            "            observed = datetime.fromisoformat(pool['observed_at']) + timedelta(seconds=1)\n"
            "        pool.update(state='available', observed_at=observed.strftime('%Y-%m-%dT%H:%M:%SZ'))\n"
            f"        pathlib.Path(pool_file).write_text(json.dumps({{'pools': {{{POOL_KIMI!r}: pool}}}}))\n"
        ) if recover_during_admit else ""
        gate_script = (
            "import json, os, pathlib, sys\n"
            f"locals_set = set({local_list!r})\n"
            f"ack_set = set({ack_list!r})\n"
            f"refuse_set = {set(refuse_list) if refuse_list is not None else None!r}\n"
            f"log_path = pathlib.Path({str(hook_log)!r})\n"
            "phase = os.environ['MESH_RUNNER_PHASE']\n"
            "tid = os.environ['MESH_RUNNER_TASK']\n"
            "req_cap = os.environ.get('MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY') == '1'\n"
            "with log_path.open('a') as fh:\n"
            "    fh.write(json.dumps({'phase': phase, 'task': tid, 'req_cap': req_cap}) + '\\n')\n"
            "is_local = tid in locals_set\n"
            "should_refuse = (not is_local) if refuse_set is None else (tid in refuse_set)\n"
            f"open_pool = {str(open_pool) if open_pool else ''!r}\n"
            "if open_pool and pathlib.Path(open_pool).exists():\n"
            "    should_refuse = False\n"
            f"pool_file = {str(pool_file) if pool_file else ''!r}\n"
            "if pool_file:\n"
            f"    pool = json.loads(pathlib.Path(pool_file).read_text())['pools'].get({POOL_KIMI!r}, {{}})\n"
            f"{first_block}"
            "    if pool.get('verified') is True and pool.get('state') == 'available':\n"
            "        should_refuse = False\n"
            "if phase == 'reserve':\n"
            f"    if {refuse_phase!r} == 'reserve' and should_refuse:\n"
            f"        print({admit_out!r})\n"
            f"        sys.exit({admit_rc!r})\n"
            "    print('RES_ID=res-' + tid[:8])\n"
            f"    if {reserve_profiles!r}:\n"
            f"        print('RES_PROFILE=' + ({POOL_CODEX!r} if is_local else {POOL_KIMI!r}))\n"
            "        if is_local:\n"
            f"            print('RES_TASK_ROUTE={POOL_CODEX}')\n"
            "    print('RES_BACKEND=server')\n"
            "    if req_cap and 'reserve' in ack_set:\n"
            "        print('ACCOUNT_CAPACITY_READY=1')\n"
            "    sys.exit(0)\n"
            "if phase == 'admit':\n"
            f"    if {refuse_phase!r} == 'admit' and should_refuse:\n"
            f"{recovery}"
            f"        print({admit_out!r})\n"
            f"        sys.exit({admit_rc!r})\n"
            "    print('RES_ADMITTED=1')\n"
            "    print('RES_CONSUMED=1')\n"
            "    if req_cap and 'admit' in ack_set:\n"
            "        print('ACCOUNT_CAPACITY_READY=1')\n"
            "    sys.exit(0)\n"
            "if phase == 'end':\n"
            "    print('RELEASE_CONFIRMED=1')\n"
            "    sys.exit(0)\n"
        )
        self.agent.start_gate_command = [sys.executable, "-c", gate_script]
        self.agent.turn_end_command = [sys.executable, "-c", gate_script]
        mesh = _CheckoutSpyMesh(tasks, max_concurrent=2)
        r = self.runner(mesh)
        r.adapter = FakeProfileAdapter(self.adapter.script, POOL_KIMI)
        r.alt_adapters = {"codex": FakeProfileAdapter(self.adapter.script, POOL_CODEX, native="codex")}
        return r, mesh, hook_log

    def _gate_events(self, hook_log):
        if not hook_log.exists():
            return []
        return [json.loads(line) for line in hook_log.read_text().splitlines() if line.strip()]

    def test_admit_task_only_hold_continues_to_next_candidate_and_keeps_wake_ttl(self):
        t1 = task(1, "high", updated_at="2026-10-01T00:01:00Z")
        t2 = task(2, "medium")
        wake_file = self.root / "wake"
        wake_file.write_text("sig1\n")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        admit_out = (
            "HOLD_REASON_CODE=human\n"
            f"HOLD_WAKE_FILE={wake_file}\n"
            "HOLD_WAKE_SIG=sig1"
        )
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD_TASK, admit_out=admit_out,
        )
        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            held = r._gate_hold[t1["id"]]
            self.assertIsNone(r._agent_gate_hold)
            self.assertFalse(r._start_held)
            self.assertEqual(held[0], "waits for a human decision")
            self.assertEqual(held[1] - 1000.0, HOLD_WAKE_GUARD_SECONDS)
            self.assertEqual(held[2], "2026-10-01T00:01:00Z")
            self.assertEqual(held[3], (str(wake_file), "sig1"))
            self.settle_all(r)
        self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
        self.assertEqual(mesh.checkouts, {})
        ran = calls(self.calls)
        self.assertEqual(len(ran), 1)
        self.assertEqual(ran[0]["profile"], POOL_CODEX)
        aborted = r.store.by_state(self.agent.name, ("aborted",))
        self.assertEqual([(a.task_id, a.note) for a in aborted],
                         [(t1["id"], "held: waits for a human decision")])
        # Without a wake file, a task-only admit refusal uses TASK_HOLD_SECONDS.
        t3 = task(3, "high", updated_at="2026-10-01T00:02:00Z")
        r2, _, _ = self._setup_two_routes(
            [t3], admit_rc=GATE_HOLD_TASK, admit_out="HOLD_REASON_CODE=human",
        )
        with patch.object(rmod.time, "monotonic", return_value=2000.0):
            r2.tick()
        self.assertEqual(r2._gate_hold[t3["id"]][1] - 2000.0, TASK_HOLD_SECONDS)
        self.assertFalse(r2._start_held)

    def test_admit_pool_quota_refusal_runs_task_local_route_without_changing_lane_pin(self):
        t1 = task(1, "high")
        t2 = task(2, "medium")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL,
        )
        r.tick()
        self.settle_all(r)
        # Task 1 aborted at admit with its exact UUID and exact pool refusal reason; checkout released.
        aborted = r.store.by_state(self.agent.name, ("aborted",))
        self.assertEqual(len(aborted), 1)
        self.assertEqual(aborted[0].task_id, t1["id"])
        self.assertEqual(aborted[0].note, f"held: {POOL_REFUSAL}")
        self.assertEqual(mesh.checkouts, {})
        # Task 2 ran its ordinary reserve -> checkout -> admit on its verified task-local Codex route.
        self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
        ran = calls(self.calls)
        self.assertEqual(len(ran), 1)
        self.assertEqual(ran[0]["profile"], POOL_CODEX)
        events = self._gate_events(hook_log)
        t2_phases = [e["phase"] for e in events if e["task"] == t2["id"] and e["phase"] != "renew"]
        self.assertEqual(t2_phases, ["reserve", "admit", "end"])
        # The lane's pinned/default route was untouched.
        r._fresh_env()
        self.assertEqual(r._routed_harness, "claude")
        self.assertEqual(r.adapter_for("claude").profile, POOL_KIMI)

    def test_admit_pool_quota_refusal_allows_label_task_route_without_env_command(self):
        t1 = task(1, "high")
        t2 = task(2, "medium", labels=["runner-harness:codex"])
        t3 = task(3, "low")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL,
            reserve_profiles=False, use_env=False, task_route_labels=True,
        )
        r.tick()
        self.settle_all(r)
        self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
        self.assertEqual(calls(self.calls)[0]["profile"], POOL_CODEX)
        # t3 is on the same lane route as t1 and must not perform an extra checkout or admit.
        self.assertEqual(mesh.checkout_calls, [t1["id"], t2["id"]])
        t3_admits = [e for e in self._gate_events(hook_log) if e["task"] == t3["id"] and e["phase"] == "admit"]
        self.assertEqual(t3_admits, [])

    def test_same_pool_queue_waits_across_ticks_and_restart_without_extra_acquires(self):
        t1, t2, t3 = task(1, "high"), task(2, "medium"), task(3, "low")
        open_pool = self.root / "kimi-available"
        write_replies(self.replies, {t["id"][:8]: wait_time(why="working turn") for t in (t1, t2, t3)})
        r, mesh, hook_log = self._setup_two_routes([t1, t2, t3], open_pool=open_pool)
        workspace = mesh.me()["workspace_id"]
        baseline = {"state": "available", "verified": True, "window": "month", "observed_at": iso()}
        r.prestart.catalog_pools = {workspace: {POOL_KIMI: baseline}}

        def aborted(runner):
            return runner.store.db.execute(
                "SELECT COUNT(*) FROM attempts WHERE agent=? AND state='aborted' AND pid=0 AND turns=0",
                (self.agent.name,),
            ).fetchone()[0]

        clock = [1000.0]
        counts = []
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            counts.append(aborted(r))
            self.assertEqual(mesh.checkout_calls, [t1["id"]])
            self.assertEqual([e["task"] for e in self._gate_events(hook_log) if e["phase"] == "admit"], [t1["id"]])
            for elapsed in (119, 121, 720):
                clock[0] = 1000 + elapsed
                r.tick()
                counts.append(aborted(r))
            restarted = self.runner(mesh)
            restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
            restarted.tick()
            counts.append(aborted(restarted))
            self.assertEqual(counts, [1, 1, 1, 1, 1])
            self.assertEqual(mesh.checkout_calls, [t1["id"]])

            available = {**baseline, "observed_at": iso(now() + timedelta(seconds=1))}
            restarted.prestart.catalog_pools["other-workspace"] = {POOL_KIMI: available}
            restarted.prestart.catalog_pools[workspace] = {POOL_CODEX: available}
            restarted.tick()
            restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: {**available, "verified": False}}
            restarted.tick()
            restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: available}
            restarted.tick()
            self.assertEqual(aborted(restarted), 1)
            self.assertEqual(mesh.checkout_calls, [t1["id"]])

            restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: {**available, "state": "exhausted"}}
            restarted.tick()
            self.assertEqual(aborted(restarted), 1)
            open_pool.touch()
            restarted.prestart.catalog_pools[workspace] = {
                POOL_KIMI: {**available, "observed_at": iso(now() + timedelta(seconds=2))},
            }
            restarted.tick()
        self.settle_all(restarted)
        self.assertEqual(aborted(restarted), 1)
        self.assertCountEqual(mesh.checkout_calls, [t1["id"], t1["id"], t2["id"], t3["id"]])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["task"] == t1["id"] and e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])
        self.assertCountEqual([(a.state, a.turns) for a in restarted.store.on_task(t1["id"])],
                              [("waiting", 1), ("aborted", 0)])
        for peer in (t2, t3):
            self.assertEqual([(a.state, a.turns) for a in restarted.store.on_task(peer["id"])],
                             [("waiting", 1)])

    def test_named_pool_recovers_from_local_controller_with_catalog_disabled(self):
        queued = task(1, "high")
        task_id = queued["id"]
        write_replies(self.replies, {task_id[:8]: wait_time(why="working turn")})
        pool_file = self.root / "pools.json"
        r, mesh, hook_log = self._setup_two_routes([queued], pool_file=pool_file)
        self.assertFalse(self.cfg.catalog.enabled)
        key_file = self.root / "fixture-key"
        key_file.write_text("fixture")
        key_file.chmod(0o600)
        config = self.root / "runner.toml"
        agent_config = (f'[runner]\nmesh_url = "http://mesh.test"\nstate_dir = "{self.root}"\n'
                        f'[[agents]]\nname = "builder"\nkey_file = "{key_file}"\nprofile_dir = "{self.root}"\n')
        config.write_text(agent_config + 'quota_observations_file = "pools.json"\n')
        with self.assertRaisesRegex(ConfigError, "quota_observations_file requires an absolute path"):
            load(config)
        config.write_text(agent_config + f'quota_observations_file = "{pool_file}"\n')
        self.agent.quota_observations_file = load(config).agents[0].quota_observations_file

        def publish(state, *, pool=POOL_KIMI, verified=True, observed_at=None):
            stamp = observed_at or iso(now() + timedelta(seconds=1))
            pool_file.write_text(json.dumps({"observed_at": stamp, "controller_ref": "fixture",
                "pools": {pool: {"state": state, "verified": verified,
                                 "window": "month", "observed_at": stamp}}}))

        def attempts(runner):
            return runner.store.db.execute(
                "SELECT state, pid, turns FROM attempts WHERE agent=? AND task_id=?",
                (self.agent.name, task_id),
            ).fetchall()

        old_stamp = iso(now() - timedelta(seconds=1))
        publish("exhausted", observed_at=old_stamp)
        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            self.assertEqual([tuple(row) for row in attempts(r)], [("aborted", 0, 0)])
            for elapsed in (121, 720, 1800):
                clock[0] = 1000 + elapsed
                r.tick()
                self.assertEqual([tuple(row) for row in attempts(r)], [("aborted", 0, 0)])
            restarted = self.runner(mesh)
            restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
            for state, pool, verified, stamp in (
                ("exhausted", POOL_KIMI, True, None),
                ("available", POOL_CODEX, True, None),
                ("available", POOL_KIMI, False, None),
                ("available", POOL_KIMI, True, old_stamp),
                ("available", POOL_KIMI, True, iso(now() + timedelta(minutes=5))),
            ):
                publish(state, pool=pool, verified=verified, observed_at=stamp)
                restarted.tick()
                self.assertEqual([tuple(row) for row in attempts(restarted)], [("aborted", 0, 0)])
            self.assertEqual(mesh.checkout_calls, [task_id])
            publish("available")
            restarted.tick()
        self.settle_all(restarted)
        rows = [tuple(row) for row in attempts(restarted)]
        self.assertIn(("aborted", 0, 0), rows)
        self.assertCountEqual([(state, turns) for state, _, turns in rows], [("aborted", 0), ("waiting", 1)])
        self.assertEqual(mesh.checkout_calls, [task_id, task_id])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_named_pool_recovers_from_default_external_controller_after_restart(self):
        queued, independent = task(1, "high"), task(2, "medium")
        task_id = queued["id"]
        write_replies(self.replies, {
            t["id"][:8]: wait_time(why="working turn") for t in (queued, independent)
        })
        pool_file = self.root / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        pool_file.parent.mkdir(parents=True)
        r, mesh, hook_log = self._setup_two_routes(
            [queued, independent], task_local_ids={independent["id"]}, pool_file=pool_file,
        )
        self.assertFalse(self.cfg.catalog.enabled)
        self.assertIsNone(self.agent.quota_observations_file)

        def publish(state, stamp):
            pool_file.write_text(json.dumps({"pools": {POOL_KIMI: {
                "state": state, "verified": True, "window": "month", "observed_at": iso(stamp),
            }}}))

        def attempts(runner):
            return [(a.state, a.pid, a.turns) for a in runner.store.on_task(task_id)]

        publish("exhausted", now() - timedelta(seconds=1))
        clock = [1000.0]
        with patch.object(Path, "home", return_value=self.root):
            with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
                self.settle_all(r)
                self.assertEqual(self.states(r)[independent["id"][:8]], "waiting")
                self.assertEqual(attempts(r), [("aborted", 0, 0)])
                restarted = self.runner(mesh)
                restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
                for elapsed in (121, 720, 1800):
                    clock[0] = 1000 + elapsed
                    restarted.tick()
                    self.assertEqual(attempts(restarted), [("aborted", 0, 0)])
                publish("available", now() + timedelta(seconds=1))
                restarted.tick()
            self.settle_all(restarted)
        self.assertCountEqual([(state, turns) for state, _, turns in attempts(restarted)],
                              [("aborted", 0), ("waiting", 1)])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["task"] == task_id and e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_configured_observation_older_than_gate_block_waits_for_recovery(self):
        queued = task(1, "high")
        task_id = queued["id"]
        write_replies(self.replies, {task_id[:8]: wait_time(why="working turn")})
        controller = self.root / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        controller.parent.mkdir(parents=True)
        configured = self.root / "configured-pools.json"
        self.agent.quota_observations_file = configured
        stamp = now()

        def publish(path, state, offset):
            path.write_text(json.dumps({"pools": {POOL_KIMI: {
                "state": state, "verified": True, "window": "month",
                "observed_at": iso(stamp + timedelta(seconds=offset)),
            }}}))

        publish(controller, "exhausted", -20)
        r, mesh, hook_log = self._setup_two_routes([queued], pool_file=controller)
        with patch.object(Path, "home", return_value=self.root):
            r.tick()
            first = [(a.state, a.pid, a.turns) for a in r.store.on_task(task_id)]
            restarted = self.runner(mesh)
            restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters

            publish(configured, "available", -60)
            counts = []
            for _ in range(2):
                restarted.tick()
                counts.append(len(restarted.store.on_task(task_id)))

            publish(controller, "available", 0)
            publish(configured, "available", 0)
            restarted.tick()
            self.settle_all(restarted)

        attempts = restarted.store.on_task(task_id)
        self.assertEqual(first, [("aborted", 0, 0)])
        self.assertEqual(counts + [len(attempts)], [1, 1, 2])
        self.assertCountEqual([(a.state, a.turns) for a in attempts],
                              [("aborted", 0), ("waiting", 1)])
        self.assertEqual(mesh.checkout_calls, [task_id, task_id])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_newest_verified_pool_observation_wakes_with_catalog_enabled(self):
        queued = task(1, "high")
        task_id = queued["id"]
        write_replies(self.replies, {task_id[:8]: wait_time(why="working turn")})
        pool_file = self.root / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        pool_file.parent.mkdir(parents=True)
        self.cfg.catalog.enabled = True
        r, mesh, hook_log = self._setup_two_routes([queued], pool_file=pool_file)
        self.assertIsNone(self.agent.quota_observations_file)
        workspace = mesh.me()["workspace_id"]
        stamp = now()

        def observation(state, offset, *, verified=True):
            return {"state": state, "verified": verified, "window": "month",
                    "observed_at": iso(stamp + timedelta(seconds=offset))}

        def publish(entry, pool=POOL_KIMI):
            pool_file.write_text(json.dumps({"pools": {pool: entry}}))

        def attempts(runner):
            return [(a.state, a.pid, a.turns) for a in runner.store.on_task(task_id)]

        blocked = observation("exhausted", -1)
        publish(blocked)
        r.prestart.catalog_pools[workspace] = {POOL_KIMI: blocked}
        with patch.object(Path, "home", return_value=self.root):
            r.tick()
            self.assertEqual(attempts(r), [("aborted", 0, 0)])
            restarted = self.runner(mesh)
            restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
            # The catalog retains its last accepted report while the gate reads the local file.
            restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("exhausted", 3)}
            restarted.prestart.catalog_pools["other-workspace"] = {POOL_KIMI: observation("exhausted", 9)}
            negatives = (
                (observation("available", 2), POOL_KIMI),
                (observation("available", 3), POOL_KIMI),
                (observation("available", 4, verified=False), POOL_KIMI),
                (observation("available", 4), POOL_CODEX),
                (observation("available", 300), POOL_KIMI),
            )
            for entry, pool in negatives:
                publish(entry, pool)
                restarted.tick()
                self.assertEqual(attempts(restarted), [("aborted", 0, 0)])
            restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("available", 4)}
            publish(observation("exhausted", 4))
            restarted.tick()
            self.assertEqual(attempts(restarted), [("aborted", 0, 0)])
            self.assertEqual(mesh.checkout_calls, [task_id])

            after_cache_loss = self.runner(mesh)
            after_cache_loss.adapter, after_cache_loss.alt_adapters = r.adapter, r.alt_adapters
            publish(observation("available", 2))
            after_cache_loss.tick()
            self.assertEqual(attempts(after_cache_loss), [("aborted", 0, 0)])

            after_cache_loss.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("exhausted", 3)}
            publish(observation("available", 5))
            after_cache_loss.tick()
            self.settle_all(after_cache_loss)
        self.assertCountEqual([(state, turns) for state, _, turns in attempts(after_cache_loss)],
                              [("aborted", 0), ("waiting", 1)])
        self.assertEqual(mesh.checkout_calls, [task_id, task_id])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_local_recovery_wakes_after_refusal_with_available_catalog(self):
        queued = task(1, "high")
        task_id = queued["id"]
        write_replies(self.replies, {task_id[:8]: wait_time(why="working turn")})
        pool_file = self.root / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        pool_file.parent.mkdir(parents=True)
        self.cfg.catalog.enabled = True
        r, mesh, hook_log = self._setup_two_routes([queued], pool_file=pool_file)
        workspace = mesh.me()["workspace_id"]
        stamp = now()

        def observation(state, offset):
            return {"state": state, "verified": True, "window": "month",
                    "observed_at": iso(stamp + timedelta(seconds=offset))}

        def publish(state, offset):
            pool_file.write_text(json.dumps({"pools": {POOL_KIMI: observation(state, offset)}}))

        def attempts(runner):
            return [(a.state, a.pid, a.turns) for a in runner.store.on_task(task_id)]

        publish("exhausted", -2)
        r.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("available", -1)}
        clock = [1000.0]
        with patch.object(Path, "home", return_value=self.root):
            with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
                r.tick()
                self.assertEqual(attempts(r), [("aborted", 0, 0)])
                restarted = self.runner(mesh)
                restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
                publish("exhausted", 1)
                for elapsed, offset in ((121, 2), (720, 3), (1800, 4)):
                    clock[0] = 1000 + elapsed
                    restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("available", offset)}
                    restarted.tick()
                    self.assertEqual(attempts(restarted), [("aborted", 0, 0)])
                self.assertEqual(mesh.checkout_calls, [task_id])

                restarted.prestart.catalog_pools[workspace] = {POOL_KIMI: observation("available", 6)}
                publish("available", 5)
                restarted.tick()
            self.settle_all(restarted)
        self.assertCountEqual([(state, turns) for state, _, turns in attempts(restarted)],
                              [("aborted", 0), ("waiting", 1)])
        self.assertEqual(mesh.checkout_calls, [task_id, task_id])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_verified_recovery_during_admit_survives_restart(self):
        self._check_recovery_from_admit(recover_during_admit=True)

    def test_pool_first_observed_during_admit_recovers_after_restart(self):
        self._check_recovery_from_admit(first_block=True)

    def test_pool_first_observed_and_recovered_during_admit(self):
        self._check_recovery_from_admit(first_block=True, recover_during_admit=True)

    def _check_recovery_from_admit(self, *, first_block=False, recover_during_admit=False):
        queued = task(1, "high")
        task_id = queued["id"]
        write_replies(self.replies, {task_id[:8]: wait_time(why="working turn")})
        pool_file = self.root / ".config" / "mesh-runner" / "runtime-controller" / "pools.json"
        pool_file.parent.mkdir(parents=True)
        block = {
            "state": "exhausted", "verified": True, "window": "month",
            "observed_at": (now() - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        pool_file.write_text(json.dumps({"pools": {} if first_block else {POOL_KIMI: block}}))
        r, mesh, hook_log = self._setup_two_routes([queued], pool_file=pool_file,
                                                 recover_during_admit=recover_during_admit,
                                                 block_during_admit=first_block)

        with patch.object(Path, "home", return_value=self.root):
            r.tick()
            self.assertEqual([(a.state, a.pid, a.turns) for a in r.store.on_task(task_id)], [("aborted", 0, 0)])
            seen = json.loads(pool_file.read_text())["pools"][POOL_KIMI]
            self.assertEqual(seen["state"], "available" if recover_during_admit else "exhausted")
            restarted = self.runner(mesh)
            restarted.adapter, restarted.alt_adapters = r.adapter, r.alt_adapters
            if not recover_during_admit:
                # The gate's block remains authoritative against earlier evidence.
                for evidence in (seen, {**seen, "state": "available", "observed_at": block["observed_at"]}):
                    pool_file.write_text(json.dumps({"pools": {POOL_KIMI: evidence}}))
                    restarted.tick()
                    self.assertEqual([(a.state, a.pid, a.turns) for a in restarted.store.on_task(task_id)],
                                     [("aborted", 0, 0)])
                # Publish a newer measurement with the controller's usual skew/precision.
                recovered_at = datetime.fromisoformat(seen["observed_at"]) + timedelta(seconds=1)
                recovered = {**seen, "state": "available", "observed_at": recovered_at.strftime("%Y-%m-%dT%H:%M:%SZ")}
                pool_file.write_text(json.dumps({"pools": {POOL_KIMI: recovered}}))
            restarted.tick()
            self.settle_all(restarted)
        self.assertCountEqual([(a.state, a.turns) for a in restarted.store.on_task(task_id)],
                              [("aborted", 0), ("waiting", 1)])
        self.assertEqual(mesh.checkout_calls, [task_id, task_id])
        self.assertEqual([e["phase"] for e in self._gate_events(hook_log)
                          if e["phase"] in ("reserve", "admit")],
                         ["reserve", "admit", "reserve", "admit"])

    def test_unrelated_task_local_admit_does_not_clear_exhausted_pool_backoff(self):
        t1 = task(1, "high")
        t2 = task(2, "medium")
        t3 = task(3, "low")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL,
        )
        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            self.settle_all(r)
            self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
            # Even after t2 succeeded on codex, t3 on kimi stays held in backoff (no checkout/admit).
            self.assertEqual(mesh.checkout_calls, [t1["id"], t2["id"]])
            self.assertIn(t3["id"], r._gate_hold)
            clock[0] = r._gate_hold[t1["id"]][1] + 1.0
            r.tick()
            # Admitting t2 on Codex and expiring the quick retry timer leave the Kimi wait intact.
            self.assertEqual(mesh.checkout_calls, [t1["id"], t2["id"]])
            self.assertEqual([e["task"] for e in self._gate_events(hook_log) if e["phase"] == "admit"],
                             [t1["id"], t2["id"]])

    def test_negative_control_global_capacity_refusal_stops_all_candidates_with_bounded_backoff(self):
        for global_out in (GLOBAL_REFUSAL, "HOLD_REASON_CODE=capacity"):
            with self.subTest(global_out=global_out):
                t1 = task(1, "high")
                t2 = task(2, "medium")
                write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
                r, mesh, hook_log = self._setup_two_routes(
                    [t1, t2], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD, admit_out=global_out,
                )
                clock = [1000.0]
                with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
                    r.tick()
                    self.assertTrue(r._start_held)
                    self.assertIsNotNone(r._agent_gate_hold)
                    # Task 2 was never even asked or checked out.
                    self.assertEqual(mesh.checkout_calls, [t1["id"]])
                    t2_events = [e for e in self._gate_events(hook_log) if e["task"] == t2["id"]]
                    self.assertEqual(t2_events, [])
                    self.assertEqual(calls(self.calls), [])
                    # Bounded exponential backoff applies at admit too.
                    clock[0] = r._gate_hold[t1["id"]][1] + 1.0
                    r.tick()
                    self.assertEqual(int(r._gate_hold[t1["id"]][1] - clock[0]), 240)
                    self.assertEqual(mesh.checkout_calls, [t1["id"], t1["id"]])
                r.store.db.close()

    def test_negative_control_host_hold_stops_even_task_local_route(self):
        t1 = task(1, "high")
        t2 = task(2, "medium")
        r, mesh, hook_log = self._setup_two_routes([t1, t2], task_local_ids={t2["id"]})
        with patch.object(r, "host_hold", return_value=True):
            r.tick()
        self.assertEqual(mesh.checkout_calls, [])
        self.assertEqual(self._gate_events(hook_log), [])

    def test_resume_pool_quota_refusal_does_not_block_task_local_start_and_avoids_extra_acquire(self):
        t1 = task(1, "high", cat="in_progress")
        t2 = task(2, "medium", cat="todo")
        t3 = task(3, "low", cat="in_progress")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3], task_local_ids={t2["id"]}, admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL,
        )
        a1 = r.store.create(self.agent.name, t1["id"], "claude", t1["title"])
        r.store.update(a1, state="ready", session_id="s1", wake_text="go")
        a3 = r.store.create(self.agent.name, t3["id"], "claude", t3["title"])
        r.store.update(a3, state="ready", session_id="s3", wake_text="go")
        r.tick()
        self.settle_all(r)
        # a1 failed admit on kimi/acct/month, a3 avoided extra checkout/admit, and t2 started on codex.
        self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
        self.assertEqual(r.store.get(a1.id).state, "ready")
        self.assertEqual(r.store.get(a3.id).state, "ready")
        self.assertNotIn(t3["id"], mesh.checkout_calls)
        self.assertIn(t2["id"], mesh.checkout_calls)
        self.assertIn(a1.id, r._capacity_resume)
        self.assertIn(a3.id, r._capacity_resume)

    def test_admit_overflow_requested_does_not_leave_pool_hold_for_next_card(self):
        t1 = task(1, "high")
        t2 = task(2, "medium")
        state_file = self.root / "overflow-state.json"
        state_file.write_text(json.dumps({}))
        write_replies(self.replies, {
            t1["id"][:8]: wait_time(why="soak window"),
            t2["id"][:8]: wait_time(why="soak window"),
        })
        gate_script = (
            "import json, os, pathlib, sys\n"
            f"st_path = pathlib.Path({str(state_file)!r})\n"
            "st = json.loads(st_path.read_text())\n"
            "phase = os.environ['MESH_RUNNER_PHASE']\n"
            "tid = os.environ['MESH_RUNNER_TASK']\n"
            "if phase == 'reserve':\n"
            "    print('RES_ID=res-' + tid[:8])\n"
            f"    print('RES_PROFILE=' + ({POOL_CODEX!r} if st.get(tid) else {POOL_KIMI!r}))\n"
            "    print('RES_BACKEND=server')\n"
            "    sys.exit(0)\n"
            "if phase == 'admit':\n"
            "    if not st.get(tid):\n"
            "        st[tid] = True\n"
            "        st_path.write_text(json.dumps(st))\n"
            f"        print({POOL_REFUSAL!r})\n"
            "        print('TASK_ROUTE_OVERFLOW=requested')\n"
            "        sys.exit(75)\n"
            "    print('RES_ADMITTED=1')\n"
            "    print('RES_CONSUMED=1')\n"
            "    sys.exit(0)\n"
        )
        self.agent.harness = "claude"
        self.agent.start_gate_command = [sys.executable, "-c", gate_script]
        self.agent.turn_end_command = [sys.executable, "-c", "print('RELEASE_CONFIRMED=1')"]
        mesh = _CheckoutSpyMesh([t1, t2], max_concurrent=2)
        r = self.runner(mesh)
        r.adapter = FakeProfileAdapter(self.adapter.script, POOL_KIMI)
        r.tick()
        self.settle_all(r)
        self.assertEqual(self.states(r)[t1["id"][:8]], "waiting")
        self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")

    def test_quota_required_resume_pool_refusal_keeps_backoff_and_blocks_extra_acquire(self):
        t1 = task(1, "high", cat="in_progress")
        t2 = task(2, "medium", cat="todo")
        t3 = task(3, "low", cat="in_progress")
        t4 = task(4, "medium", cat="in_progress")
        self.agent.inline_env["HOME"] = str(self.root)
        transcript = self.root / ".claude" / "projects" / "fixture" / "s4.jsonl"
        transcript.parent.mkdir(parents=True, exist_ok=True)
        transcript.write_text("{}\n")
        write_replies(self.replies, {
            t2["id"][:8]: wait_time(why="soak window"),
            t4["id"][:8] + ":resume": wait_time(why="soak window"),
        })
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3, t4], task_local_ids={t2["id"], t4["id"]},
            admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL, ack_phases=("reserve", "admit"),
        )
        a1 = r.store.create(self.agent.name, t1["id"], "claude", t1["title"])
        r.store.update(a1, state="ready", session_id="s1", wake_text="go")
        r.store.mark(self.agent.name, t1["id"], "quota_admission_required", a1.id)
        a3 = r.store.create(self.agent.name, t3["id"], "claude", t3["title"])
        r.store.update(a3, state="ready", session_id="s3", wake_text="go")
        r.store.mark(self.agent.name, t3["id"], "quota_admission_required", a3.id)
        a4 = r.store.create(self.agent.name, t4["id"], "codex", t4["title"])
        r.store.update(a4, state="ready", session_id="s4", wake_text=f"go #{t4['id'][:8]}")
        r.store.mark(self.agent.name, t4["id"], "quota_admission_required", a4.id)

        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            self.settle_all(r)
            # t4 (ready, quota_required, codex) and t2 (todo, codex) ran; t3 avoided extra checkout/admit.
            self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
            self.assertEqual(self.states(r)[t4["id"][:8]], "waiting")
            self.assertEqual(r.store.get(a1.id).state, "ready")
            self.assertEqual(r.store.get(a3.id).state, "ready")
            self.assertIn(POOL_KIMI, r._pool_gate_hold)
            self.assertIsNone(r._agent_gate_hold)
            self.assertNotIn(t3["id"], mesh.checkout_calls)
            self.assertEqual([e["task"] for e in self._gate_events(hook_log) if e["phase"] == "admit"],
                             [t1["id"], t4["id"], t2["id"]])
            self.assertIn(a1.id, r._capacity_resume)
            self.assertIn(a3.id, r._capacity_resume)
            self.assertEqual(int(r._resume_hold[a1.id] - 1000.0), GATE_HOLD_SECONDS)
            self.assertEqual(r._resume_hold[a3.id], r._resume_hold[a1.id])

            # Inside backoff window: no reserve, no checkout, no admit.
            clock[0] += GATE_HOLD_SECONDS - 1
            count_before = len(self._gate_events(hook_log))
            r.tick()
            self.assertEqual(len(self._gate_events(hook_log)), count_before)

            # Bounded exponential backoff across retries: 120 -> 240 -> 480 -> 600 -> 600.
            observed = [int(r._resume_hold[a1.id] - 1000.0)]
            for _ in range(4):
                clock[0] = r._resume_hold[a1.id] + 1.0
                r.tick()
                observed.append(int(r._resume_hold[a1.id] - clock[0]))
            self.assertEqual(observed, [120, 240, 480, 600, 600])
            self.assertNotIn(t3["id"], mesh.checkout_calls)
            t3_admits = [e for e in self._gate_events(hook_log) if e["task"] == t3["id"] and e["phase"] == "admit"]
            self.assertEqual(t3_admits, [])

        # Semantic pool change clears both _pool_gate_hold and quota-required _resume_hold.
        self.assertTrue(r.invalidate_capacity_holds("pools changed"))
        self.assertEqual(r._pool_gate_hold, {})
        self.assertNotIn(a1.id, r._resume_hold)
        self.assertNotIn(a3.id, r._resume_hold)

    def test_quota_required_reserve_pool_refusal_without_res_profile_stops_extra_acquire_and_preserves_backoff(self):
        t1 = task(1, "high", cat="in_progress")
        t2 = task(2, "medium", cat="todo")
        t3 = task(3, "low", cat="in_progress")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3], task_local_ids={t2["id"]},
            admit_rc=GATE_HOLD, admit_out=POOL_REFUSAL,
            reserve_profiles=False, ack_phases=("reserve", "admit"),
            refuse_phase="reserve", refuse_ids={t1["id"]},
        )
        a1 = r.store.create(self.agent.name, t1["id"], "claude", t1["title"])
        r.store.update(a1, state="ready", session_id="s1", wake_text="go")
        r.store.mark(self.agent.name, t1["id"], "quota_admission_required", a1.id)
        a3 = r.store.create(self.agent.name, t3["id"], "claude", t3["title"])
        r.store.update(a3, state="ready", session_id="s3", wake_text="go")
        r.store.mark(self.agent.name, t3["id"], "quota_admission_required", a3.id)

        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            self.settle_all(r)
            self.assertEqual(self.states(r)[t2["id"][:8]], "waiting")
            self.assertEqual(mesh.checkout_calls, [t2["id"]])
            self.assertEqual(int(r._resume_hold[a1.id] - 1000.0), GATE_HOLD_SECONDS)
            self.assertEqual(r._resume_hold[a3.id], r._resume_hold[a1.id])
            t3_admits = [e for e in self._gate_events(hook_log) if e["task"] == t3["id"] and e["phase"] == "admit"]
            self.assertEqual(t3_admits, [])

    def test_quota_required_never_bypasses_account_capacity_ready(self):
        for idx, ack_phases in enumerate(((), ("reserve",))):
            with self.subTest(ack_phases=ack_phases):
                t1 = task(10 + idx, "high", cat="in_progress")
                write_replies(self.replies, {t1["id"][:8] + ":resume": wait_time(why="soak window")})
                r, mesh, hook_log = self._setup_two_routes(
                    [t1], task_local_ids={t1["id"]}, ack_phases=ack_phases,
                )
                # Pre-populate another pool's hold to prove an unconfirmed admit neither spawns nor touches holds.
                r._pool_gate_hold[POOL_KIMI] = {"pool": POOL_KIMI, "reason": "held", "until": rmod.time.monotonic() + 9999.0,
                                                "source": "other", "tasks": {"other"}, "res_profile": POOL_KIMI,
                                                "res_task_route": "", "harness": "claude", "profile": POOL_KIMI,
                                                "card_routed": False, "slot_only": False}
                a1 = r.store.create(self.agent.name, t1["id"], "codex", t1["title"])
                r.store.update(a1, state="ready", session_id="s1", wake_text=f"go #{t1['id'][:8]}")
                r.store.mark(self.agent.name, t1["id"], "quota_admission_required", a1.id)
                r.tick()
                self.settle_all(r)
                self.assertEqual(r.store.get(a1.id).state, "ready")
                self.assertEqual(calls(self.calls), [])
                self.assertEqual(mesh.checkouts, {})
                self.assertIn(POOL_KIMI, r._pool_gate_hold)
                if ack_phases == ("reserve",):
                    self.assertIn(("admit", t1["id"]), [(e["phase"], e["task"]) for e in self._gate_events(hook_log)])
                else:
                    self.assertNotIn(("admit", t1["id"]), [(e["phase"], e["task"]) for e in self._gate_events(hook_log)])
                r.store.db.close()

    def test_quota_required_admit_global_refusal_holds_lane_while_quota_only_refusal_does_not(self):
        # Global controller refusal at quota-required admit still stops the lane with bounded backoff.
        t1 = task(1, "high", cat="in_progress")
        t2 = task(2, "medium", cat="todo")
        t3 = task(3, "low", cat="in_progress")
        write_replies(self.replies, {t2["id"][:8]: wait_time(why="soak window")})
        r, mesh, hook_log = self._setup_two_routes(
            [t1, t2, t3], task_local_ids={t2["id"]},
            admit_rc=GATE_HOLD, admit_out=GLOBAL_REFUSAL, ack_phases=("reserve", "admit"),
        )
        a1 = r.store.create(self.agent.name, t1["id"], "claude", t1["title"])
        r.store.update(a1, state="ready", session_id="s1", wake_text="go")
        r.store.mark(self.agent.name, t1["id"], "quota_admission_required", a1.id)
        a3 = r.store.create(self.agent.name, t3["id"], "claude", t3["title"])
        r.store.update(a3, state="ready", session_id="s3", wake_text="go")
        r.store.mark(self.agent.name, t3["id"], "quota_admission_required", a3.id)

        clock = [1000.0]
        with patch.object(rmod.time, "monotonic", side_effect=lambda: clock[0]):
            r.tick()
            self.assertEqual(r._pool_gate_hold, {})
            self.assertIsNotNone(r._agent_gate_hold)
            self.assertEqual(mesh.checkout_calls, [t1["id"]])
            self.assertEqual(calls(self.calls), [])
            t2_events = [e for e in self._gate_events(hook_log) if e["task"] == t2["id"]]
            self.assertEqual(t2_events, [])
            clock[0] = r._resume_hold[a1.id] + 1.0
            r.tick()
            self.assertEqual(int(r._resume_hold[a1.id] - clock[0]), 240)
            self.assertEqual(mesh.checkout_calls, [t1["id"], t1["id"]])
        r.store.db.close()

        # Quota-only refusal ("account capacity reservation missing") does not pause unrelated lane work.
        t4 = task(4, "high", cat="in_progress")
        t5 = task(5, "medium", cat="todo")
        write_replies(self.replies, {t5["id"][:8]: wait_time(why="soak window")})
        r2, mesh2, _ = self._setup_two_routes(
            [t4, t5], task_local_ids={t5["id"]},
            admit_rc=GATE_HOLD, admit_out="capacity: account capacity reservation missing",
            ack_phases=("reserve", "admit"),
        )
        a4 = r2.store.create(self.agent.name, t4["id"], "claude", t4["title"])
        r2.store.update(a4, state="ready", session_id="s4", wake_text="go")
        r2.store.mark(self.agent.name, t4["id"], "quota_admission_required", a4.id)
        r2.tick()
        self.settle_all(r2)
        self.assertIsNone(r2._agent_gate_hold)
        self.assertEqual(self.states(r2)[t5["id"][:8]], "waiting")


if __name__ == "__main__":
    unittest.main()
