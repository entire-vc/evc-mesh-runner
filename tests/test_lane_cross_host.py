"""Public transfer commands and ordinary wake/resume with two host-local identities."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

import fakes
from fakes import FakeMesh, task
from mesh_runner import config, config_receipt, lane_admission, runtime_identity
from mesh_runner.adapters.base import interrupt_group
from mesh_runner.runner import AgentRunner, Runner
from mesh_runner.store import Store
from mesh_runner.workspace import RepoSpec, WorkspacePool
from test_interactive import FAKE_HARNESS
from test_workspace import make_repo
from tmux_support import TMUX, check_tmux

LANE = "fixture"
UIDS = {"shared": 1000, "isolated": 61027}
OTHER = [f"neighbor-{i:02}" for i in range(58)]
ACTOR = "b9de772b-40ff-491c-8e80-c64ef308402e"
TASKS = [task(i)["id"] for i in (1, 2)]
DEPENDENCY = task(3)["id"]
WAITS = [
    dict(kind="blocking", since="2026-12-30T14:54:46+00:00", human_gate_ref="fixture-gate", fx=True),
    dict(kind="card", since="2026-12-31T00:19:23+00:00", target=DEPENDENCY[:8],
         target_id=DEPENDENCY, target_condition="task_done", id="fixture-card-wait",
         edge="edge-1", fx=True),
]


FAKE_AGY = r"""
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

argv = sys.argv[1:]
sid = argv[argv.index("--conversation") + 1]
home = Path(os.environ["HOME"])
native = home / ".gemini" / "antigravity-cli" / "conversations" / (sid + ".db")
with sqlite3.connect(native.as_uri() + "?mode=ro", uri=True) as db:
    assert db.execute("SELECT cascade_id FROM trajectory_meta").fetchone() == (sid,)
    assert db.execute("SELECT text FROM fixture_steps").fetchone() == ("checkpoint " + sid,)
with (home / "starts").open("a") as out:
    out.write(json.dumps(argv) + "\n")
with (home / "prompts").open("a") as out:
    out.write(json.dumps([sid, os.getuid()]) + "\n")
print(json.dumps({"event": "init", "conversation_id": sid, "init": {"cwd": os.getcwd()}}), flush=True)
time.sleep(60)
"""



def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def put(path, obj):
    path.write_text(json.dumps(obj, sort_keys=True))
    path.chmod(0o600)
    return sha(path)


class Endpoint:
    def __init__(self, root, role, harness='codex'):
        self.root, self.role, self.uid = root, role, UIDS[role]
        self.fresh = harness == "fresh"
        self.harness = harness = "codex" if self.fresh else harness
        self.home = root / role
        self.state = self.home / "state"
        self.native = self.home / (".gemini" if harness == "agy" else ".codex")
        self.binary = self.root / f"fixture-{harness}"
        self.version = "1.6.7" if harness == "agy" else "0.177.4"
        self.anchor = root / (role + ".lock")
        # These are canonical coordinates on two independent filesystems.
        self.cwd = root / "profile"
        self.pool = root / "pool"
        self.repo = RepoSpec("app", self.cwd / "base", max_slots=2)

    def cfg(self, *, absent=False, mixed=False):
        home = self.home
        agy = self.harness == "agy"
        env = dict(HOME=str(home), FAKE_ROOT=str(home), FAKE_KIND=self.harness, FAKE_REPLY="fixture resumed")
        if not agy:
            env["CODEX_HOME"] = str(self.native)
        agent = config.AgentConfig(LANE, "fixture", self.harness, self.cwd, [] if agy else [self.repo],
                                   binary=str(self.binary), codex_profile="" if agy else LANE,
                                   args=["--no-server"] if agy else [],
                                   launch_mode="headless" if agy else "interactive",
                                   admission_commands=[["/bin/true"]] if agy else [],
                                   writer_lock=self.anchor, env=env)
        if mixed:
            assert (agy or self.fresh) and self.role == "shared"
            agent.harness = "codex"
            agent.codex_profile = LANE
            agent.args = []
            agent.alt = {"agy": {"binary": str(self.binary), "launch_mode": "headless"}}
            if self.fresh:
                agent.alt["claude"] = {"binary": str(self.binary)}
        neighbors = [config.AgentConfig(name, "fixture", "codex", self.cwd, []) for name in OTHER]
        agents = [agent]
        pin = None
        if self.role == "shared":
            agents = ([] if absent else [agent]) + neighbors
        else:
            pin = runtime_identity.RuntimeIdentity(self.uid, self.uid, (self.uid,),
                                                  str(home), UIDS["shared"])
        cfg = config.RunnerConfig("http://offline.invalid", self.state, agents,
                                  workspace_pool_root=self.pool, runtime_identity=pin,
                                  announce_controllers=True, tmux_binary=str(home / "tmux"),
                                  wake_poll_seconds=0, load_hold_per_cpu=0)
        return cfg, agent

    def transcript(self, sid):
        if self.harness == "agy":
            return self.native / f"antigravity-cli/conversations/{sid}.db"
        return self.native / f"sessions/2026/12/31/rollout-2026-12-31T00-00-00-{sid}.jsonl"

    def store(self):
        return Store(self.state / "runner.sqlite")


def inventory(db):
    waiting = {a.task_id: a for a in db.by_state(LANE, ("waiting",))}
    return [dict(id=a.id, task_id=tid, session_id=a.session_id, workspaces=a.workspaces,
                 wait={key: a.wait[key] for key in original})
            for tid, original in zip(TASKS, WAITS) if (a := waiting.get(tid))]


def seed(endpoint, db):
    agy = endpoint.harness == "agy"
    initial = "agy" if endpoint.fresh else endpoint.harness
    make_repo(endpoint.cwd)
    if agy:
        put(endpoint.cwd / ".mcp.json", {"mcpServers": {"mesh": {"command": "mesh-mcp-agent"}}})
    pool = WorkspacePool(db, endpoint.pool, [] if agy else [endpoint.repo], owner=LANE)
    for i, tid in enumerate(TASKS):
        a = db.create(LANE, tid, initial)
        sid = str(uuid.UUID(int=i + 1))
        workspaces = []
        if not agy:
            slot = pool.lease(a.id, "app")
            (slot / "work.txt").write_text(f"unsaved checkpoint {sid}\n")
            workspaces = [str(slot)]
        db.update(a, state="running", session_id=sid, workspaces=workspaces)
        db.update(a, state="waiting", wait=WAITS[i], turns=i + 11)
        if workspaces:
            pool.suspend(a.id, dict(session_id=sid, harness=initial, task=tid,
                                   cwd=str(endpoint.cwd), workspaces=workspaces, wait=WAITS[i]),
                         writer_stopped=True)
            assert pool._checkpoint_rows(a.id)[0]["phase"] != "active"
        path = endpoint.transcript(sid)
        if endpoint.fresh:
            path = endpoint.home / ".gemini" / "antigravity-cli" / "conversations" / (sid + ".db")
        path.parent.mkdir(parents=True, exist_ok=True)
        if initial == "agy":
            conn = sqlite3.connect(path)
            try:
                # The second session is a checkpointed single-file WAL database.
                if i:
                    conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("CREATE TABLE trajectory_meta (trajectory_id TEXT PRIMARY KEY, cascade_id TEXT)")
                conn.execute("INSERT INTO trajectory_meta VALUES (?, ?)", ("trajectory", sid))
                conn.execute("CREATE TABLE fixture_steps (text TEXT)")
                conn.execute("INSERT INTO fixture_steps VALUES (?)", ("checkpoint " + sid,))
                conn.commit()
            finally:
                conn.close()
        else:
            path.write_text(json.dumps(dict(type="session_meta", payload=dict(
                id=sid, cwd=str(endpoint.cwd), cli_version=endpoint.version))) + "\n")
    for i, name in enumerate(OTHER):
        a = db.create(name, task(i + 10)["id"], "codex")
        db.update(a, state="running")
        db.update(a, state="waiting", wait=dict(kind="manual"))
    if endpoint.fresh:
        from mesh_runner import gmail_watch, queue_wait
        gmail_watch.register(db, lambda request: gmail_watch.Read([], 1000),
            mailbox='fixture@example.org', observer_task=task(10)['id'], resume_agent='neighbor-00',
            predicate=gmail_watch.build_predicate(from_addr='sender@example.org', thread='abcd1234'))
        queue_wait.publish(db, endpoint.home / "requests", endpoint.home / "receipts")
    put(endpoint.home / "inventory", inventory(db))


def manifest(endpoint, db, metadata_sha):
    files = []
    for row in ([] if endpoint.fresh else inventory(db)):
        path = endpoint.transcript(row["session_id"])
        files.append(dict(attempt=row["id"], task_id=row["task_id"], session_id=row["session_id"],
                          path=str(path.relative_to(endpoint.native)), size=path.stat().st_size,
                          sha256=sha(path)))
    return {"version": 2 if endpoint.harness == "agy" else 1, "cli_version": endpoint.version,
            f"{endpoint.harness}_sha256": sha(endpoint.binary), "metadata_sha256": metadata_sha,
            "files": sorted(files, key=lambda row: row["attempt"])}


def refused(reason, call):
    try:
        call()
    except RuntimeError as error:
        assert str(error) == reason, str(error)
    else:
        raise AssertionError(f"expected {reason}")


def assert_controller_expiry(runner, previous):
    from threading import Event
    from types import SimpleNamespace
    from unittest.mock import patch
    from mesh_runner import services

    clock = 0
    leases = {}
    class ControllerMesh:
        def __init__(self, actor):
            self.actor = actor

        def request(self, method, path, body):
            assert (method, path) == ("POST", "/agents/me/controller")
            leases[self.actor] = clock + 120

    old = SimpleNamespace(cfg=previous, agents=[
        SimpleNamespace(agent=agent, mesh=ControllerMesh(agent.name)) for agent in previous.agents])

    for agent in runner.agents:
        agent.mesh = ControllerMesh(agent.agent.name)
    with patch("threading.Thread.start"):
        services.start_announce(old, Event())
        services.start_announce(runner, Event())
    old._announcer.once()
    assert set(leases) == {LANE, *OTHER}
    clock = 119
    runner._announcer.once()
    assert leases[LANE] == 120
    assert {actor for actor, expires in leases.items() if expires > clock} == {LANE, *OTHER}
    clock = 120
    assert {actor for actor, expires in leases.items() if expires > clock} == set(OTHER)


def exercise_wakes(endpoint, db, event=None):
    fakes.AGENT_ID = ACTOR
    cfg, agent = endpoint.cfg()
    mesh = FakeMesh([task(1, cat="in_progress", human_gate=True),
                     task(2, cat="in_progress"), task(3, cat="in_progress")])
    assert mesh.add_dependency(TASKS[1], DEPENDENCY, "task_done")["id"] == WAITS[1]["edge"]
    assert mesh.me()["id"] == ACTOR
    def open_runner(store=db):
        runner = AgentRunner(cfg, agent, store, mesh=mesh)
        runner.refresh_me()
        return runner

    def advance(runner):
        runner.check_wakes()
        for a in runner.store.by_state(LANE, ("ready",)):
            runner._resume_one(a)

    def assert_no_change():
        observed = inventory(db)
        expected = read(endpoint.home / "inventory")
        assert observed == expected, (observed, expected)
        assert not (endpoint.home / "starts").exists()

    if endpoint.harness == "agy":
        agent.args.append("--resume=other")
        try:
            refused("admission_agy_route_mismatch", open_runner)
        finally:
            agent.args.pop()
    runner = open_runner()
    try:
        advance(runner)
        assert_no_change()
        refused("lane_writer_busy", open_runner)
        if event is None:
            return
        mesh.tasks[TASKS[0]]["human_gate"] = False
        if endpoint.harness == "agy":
            first = next(row for row in read(endpoint.home / "inventory") if row["task_id"] == TASKS[0])
            session = endpoint.transcript(first["session_id"])
            parked = session.with_suffix(".parked")
            session.rename(parked)
            try:
                advance(runner)
                held = db.get(first["id"])
                assert held.state == "ready" and held.session_id == first["session_id"]
                assert "native resume requires owner reconciliation" in held.note
                assert not (endpoint.home / "starts").exists()
            finally:
                parked.rename(session)
            runner._writer_lock.close()
            runner = open_runner()
        advance(runner)
        a, = db.by_state(LANE, ("running",))
        assert a.task_id == TASKS[0]
        assert [x.task_id for x in db.by_state(LANE, ("waiting",))] == [TASKS[1]]
        advance(runner)
        mesh.tasks[DEPENDENCY]["status_id"] = fakes.CAT_TO_STATUS["done"]
        advance(runner)
        advance(runner)
        expected = {row["id"]: row for row in read(endpoint.home / "inventory")}
        running = db.by_state(LANE, ("running",))
        assert {a.id for a in running} == set(expected)
        for a in running:
            assert a.session_id == expected[a.id]["session_id"]
            assert a.workspaces == expected[a.id]["workspaces"]
            if a.workspaces:
                original = str(uuid.UUID(int=TASKS.index(a.task_id) + 1))
                assert (Path(a.workspaces[0]) / "work.txt").read_text() == (
                    f"unsaved checkpoint {original}\n")
            assert mesh.checkouts[a.task_id]["session"] == a.id
        starts = endpoint.home / "starts"
        prompts = endpoint.home / "prompts"
        deadline = time.monotonic() + 30
        while not prompts.exists() or len(prompts.read_text().splitlines()) < 2:
            assert time.monotonic() < deadline, "native sessions did not receive both wakes"
            time.sleep(0.05)
        # Reconstruct the ordinary supervisor around the same persisted attempts
        # while the original native children are still running.
        runner._writer_lock.close()
        reopened = endpoint.store()
        restarted = open_runner(reopened)
        try:
            advance(restarted)
            assert not reopened.by_state(LANE, ("ready", "waiting"))
            argv = [json.loads(line) for line in starts.read_text().splitlines()]
            assert len(argv) == 2
            replies = [json.loads(line) for line in prompts.read_text().splitlines()]
            if endpoint.fresh:
                assert all("resume" not in x and x[x.index("--profile") + 1] == LANE for x in argv)
                assert len({sid for sid, uid in replies}) == 2
                assert all(uid == endpoint.uid and uuid.UUID(sid).int > 2 for sid, uid in replies)
            else:
                flag = "--conversation" if endpoint.harness == "agy" else "resume"
                assert {x[x.index(flag) + 1] for x in argv} == {a.session_id for a in running}
                assert sorted((sid, uid) for sid, uid in replies) == sorted(
                    (a.session_id, endpoint.uid) for a in running)
        finally:
            restarted._writer_lock.close()
            reopened.close()
    finally:
        try:
            for proc in runner.procs.values():
                if proc.poll() is None:
                    interrupt_group(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
        finally:
            runner._writer_lock.close()
            # The server outlives its drivers and must be stopped before removing its socket.
            if (endpoint.home / "tmux.sock").exists():
                subprocess.run([cfg.tmux_binary, "kill-server"], check=True, timeout=5)


def worker(root, role, harness, op, args):
    os.umask(0o077)
    endpoint = Endpoint(root, role, harness)
    if op == "config":
        print(config_receipt.digest(endpoint.cfg(mixed=bool(args))[0]))
        return
    if op == "cli":
        from mesh_runner.lane_transfer_cli import command
        raise SystemExit(command(args))
    db = endpoint.store()
    try:
        if op == "seed":
            seed(endpoint, db)
        elif op == "manifest":
            put(endpoint.home / "manifest", manifest(endpoint, db, args[0]))
        elif op == "fenced":
            cfg, agent = endpoint.cfg()
            refused("lane_fenced", lambda: lane_admission.preflight(db, cfg, agent))
            assert inventory(db) == read(endpoint.home / "inventory")
            assert not (endpoint.home / "starts").exists()
        elif op == "departed":
            cfg, _ = endpoint.cfg(absent=True)
            runner = Runner(cfg)
            assert inventory(db) == read(endpoint.home / "inventory")
            assert all(len(db.by_state(name, ("waiting",))) == 1 for name in OTHER)
            assert_controller_expiry(runner, endpoint.cfg(mixed=endpoint.harness == "agy" or endpoint.fresh)[0])
        elif op == "idle":
            exercise_wakes(endpoint, db)
        elif op == "wake":
            exercise_wakes(endpoint, db, event=True)
        elif op != "init":
            raise ValueError(op)
    finally:
        db.close()


class Scenario:
    def __init__(self, root, harness="codex"):
        self.root = root
        self.harness = harness
        self.endpoints = {role: Endpoint(root, role, harness) for role in UIDS}
        root.chmod(0o755)
        binary = self.endpoints["shared"].binary
        native = FAKE_HARNESS.replace(' + f" [{prompt}]"', '')
        native = native.replace('def say(prompt):',
                                'def say(prompt):\n'
                                '    with open(os.path.join(root, "prompts"), "a") as fh:\n'
                                '        fh.write(json.dumps([sid, os.getuid()]) + "\\n")')
        binary.write_text(f"#!{sys.executable}\n" + (FAKE_AGY if harness == "agy" else native))
        binary.chmod(0o755)
        for endpoint in self.endpoints.values():
            endpoint.anchor.touch()
            endpoint.anchor.chmod(0o444)
            for path in (endpoint.home, endpoint.state, endpoint.native):
                path.mkdir()
                self.own(path, endpoint.role, 0o700)
            tmux = endpoint.home / "tmux"
            tmux.write_text(f'#!/bin/sh\nexec {TMUX} -S "{endpoint.home / "tmux.sock"}" -f /dev/null "$@"\n')
            self.own(tmux, endpoint.role, 0o700)
        for path in (self.endpoints["shared"].cwd, self.endpoints["shared"].pool):
            path.mkdir()
            self.own(path, "shared", 0o700)
        self.run("shared", "seed")
        self.run("isolated", "init")
        self.relay("inventory", "shared", "isolated")

    @staticmethod
    def own(path, role, mode=None):
        os.chown(path, UIDS[role], UIDS[role])
        if mode is not None:
            path.chmod(mode)

    def path(self, role, name):
        return self.endpoints[role].home / name

    def run(self, role, op, *args, rc=0):
        endpoint = self.endpoints[role]
        result = subprocess.run([sys.executable, __file__, str(self.root), role, self.harness, op,
                                 *map(str, args)], user=endpoint.uid, group=endpoint.uid,
                                extra_groups=[], env=dict(HOME=str(endpoint.home),
                                    LC_CTYPE="C.UTF-8",
                                    PATH=os.defpath, PYTHONPATH=os.environ["PYTHONPATH"],
                                    PYTHONDONTWRITEBYTECODE="1"),
                                capture_output=True, text=True, timeout=100)
        if result.returncode != rc:
            raise AssertionError((role, op, args, result.returncode, result.stdout, result.stderr))
        return result.stdout.strip()

    def relay(self, name, source, target):
        path = self.path(target, name)
        shutil.copyfile(self.path(source, name), path)
        self.own(path, target, 0o600)

    def controls(self, role, *names):
        result = []
        for name in names:
            path = self.path(role, name)
            result += ["--" + name, path, "--" + name + "-sha256", sha(path)]
        return result

    def cli(self, role, op, *args, reason=None):
        result = json.loads(self.run(role, "cli", op, *self.controls(role, "binding"), *args,
                                     rc=3 if reason else 0))
        if reason:
            assert result == dict(refused=True, reason=reason), result
        return result

    def binding(self, source, target):
        if source == "shared":
            route = self.endpoints[source].harness
            codex = route == "codex"
            binding = dict(version=3, lane=LANE, harness=route,
                           launch_mode="interactive" if codex else "headless",
                           code_sha="a" * 40, launcher_sha256="b" * 64,
                           account_ref=f"{route}/fixture", codex_profile=LANE if codex else "",
                           task_ids=TASKS, shared_endpoint="source", writer_locks={})
            if self.harness == "fresh":
                binding.update(actor_id=ACTOR, fresh_sessions={
                    row["id"]: row["session_id"] for row in read(self.path(source, "inventory"))})
            for name, role in (("source", source), ("target", target)):
                ep = self.endpoints[role]
                binding.update(cwd=str(ep.cwd), pool_root=str(ep.pool))
                binding[name] = dict(uid=ep.uid, gid=ep.uid, groups=[ep.uid], home=str(ep.home),
                                     state_dir=str(ep.state), native_home=str(ep.native),
                                     config_sha256=self.run(
                                         role, "config", *(
                                             ("mixed",) if role == "shared" and self.harness != "codex" else ())))
                stamp = ep.anchor.stat()
                binding["writer_locks"][name] = dict(path=str(ep.anchor), device=stamp.st_dev,
                                                     inode=stamp.st_ino)
        else:
            previous = read(self.path(source, "previous-binding"))
            binding = dict(previous, source=previous["target"], target=previous["source"],
                           writer_locks=dict(source=previous["writer_locks"]["target"],
                                             target=previous["writer_locks"]["source"]),
                           shared_endpoint="target")
            if self.harness != "codex":
                binding["target"] = dict(binding["target"], config_sha256=self.run(target, "config"))
        binding["transfer"] = str(uuid.uuid4())
        for role in (source, target):
            path = self.path(role, "binding")
            put(path, binding)
            self.own(path, role)

    def switch_filesystems(self, source, target):
        # The fixture has one namespace. Park each host's independent copies
        # outside the canonical names while it is offline.
        ep = self.endpoints[source]
        for path in (ep.cwd, ep.pool):
            parked = self.path(source, path.name)
            path.rename(parked)
            destination = self.path(target, path.name)
            if destination.exists():
                destination.rename(path)
                continue
            shutil.copytree(parked, path)
            for entry in [path, *path.rglob("*")]:
                self.own(entry, target)

    def transfer(self, source, target, previous_native=None):
        self.binding(source, target)
        returning = previous_native is not None
        previous = lambda role: [*self.controls(role, "previous-binding", "previous-manifest",
                                                "previous-seal"), "--previous-native-sha256",
                                 previous_native]
        if returning:
            self.cli(source, "fence-source", reason="active_export_source_required")
            self.cli(source, "fence-active", *self.controls(source, "previous-binding"))
        else:
            self.cli(source, "fence-source")
        self.run(source, "fenced")
        md = self.cli(source, "export-metadata", "--output", self.path(source, "metadata"))["sha256"]
        self.run(source, "manifest", md)
        native = self.cli(source, "export-native", *self.controls(source, "manifest"),
                          "--output", self.path(source, "native"))["sha256"]
        for name in ("metadata", "native", "manifest"):
            self.relay(name, source, target)
        meta = ("--capsule", self.path(target, "metadata"), "--capsule-sha256", md)
        native_input = ("--capsule", self.path(target, "native"), "--capsule-sha256", native)
        if returning:
            self.cli(target, "stage-metadata", *meta, reason="retired_return_target_required")
            self.cli(target, "restage-metadata", *meta, *previous(target))
        else:
            self.cli(target, "stage-metadata", *meta)
        if self.harness == "fresh":
            path = self.path(target, "inventory")
            put(path, [dict(row, session_id="") for row in read(path)])
            self.own(path, target)
        dest = (*self.controls(target, "manifest"), "--metadata", self.path(target, "metadata"))
        operation = "restage-native" if returning else "stage-native"
        flags = (*dest, *native_input, *(previous(target) if returning else []))
        assert self.cli(target, operation, *flags)["staged_only"]
        assert self.cli(target, operation, *flags)["staged_only"]
        self.cli(target, "verify-native-stage", *dest, "--native-sha256", native)
        self.run(target, "fenced")
        seal = self.cli(source, "retire-source", *self.controls(source, "manifest"),
                        "--native-sha256", native, "--output", self.path(source, "seal"))["sha256"]
        self.relay("seal", source, target)
        if source == "shared":
            self.run(source, "departed")
        self.switch_filesystems(source, target)
        activation = (*dest, "--native-sha256", native, "--source-seal", self.path(target, "seal"))
        # A broken handoff cannot open the writer. Retry after recovering the
        # reviewed seal and verify that activation is idempotent.
        self.cli(target, "activate-target", *activation, "--source-seal-sha256", "0" * 64,
                 reason="capsule_digest_mismatch")
        self.run(source, "fenced")
        self.run(target, "fenced")
        for _ in range(2):
            assert self.cli(target, "activate-target", *activation,
                            "--source-seal-sha256", seal)["phase"] == "active"
        if not returning:
            for role in UIDS:
                for name in ("binding", "manifest", "seal", "metadata", "native"):
                    self.path(role, name).rename(self.path(role, "previous-" + name))
        return native


@unittest.skipUnless(sys.platform == "linux" and os.geteuid() == 0,
                     "requires root to provision two protected anchors and drop privileges")
class CrossHostTransfer(unittest.TestCase):
    def exercise(self, returning, harness="codex"):
        check_tmux(self)
        with tempfile.TemporaryDirectory(dir="/run", prefix="runner-cross-host-") as directory:
            scenario = Scenario(Path(directory), harness)
            native = scenario.transfer("shared", "isolated")
            if returning:
                scenario.run("isolated", "idle")
                scenario.transfer("isolated", "shared", native)
                scenario.run("shared", "wake")
                scenario.run("isolated", "fenced")
            else:
                scenario.run("isolated", "wake")
                scenario.run("shared", "fenced")

    def test_move_two_waiting_checkpoints(self):
        self.exercise(returning=False)

    def test_return_two_waiting_checkpoints(self):
        self.exercise(returning=True)


    def test_move_two_waiting_agy_checkpoints(self):
        self.exercise(returning=False, harness="agy")

    def test_return_two_waiting_agy_checkpoints(self):
        self.exercise(returning=True, harness="agy")

    def test_move_two_agy_waits_to_fresh_codex(self):
        self.exercise(returning=False, harness="fresh")

    def test_return_two_agy_waits_before_fresh_codex_start(self):
        self.exercise(returning=True, harness="fresh")


if __name__ == "__main__":
    worker(Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5:])
