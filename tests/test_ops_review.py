import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from mesh_runner import lane_write_policy, ops_review, protected_pi_review
from mesh_runner.adapters.agy import AgyAdapter
from mesh_runner.store import Store
from fakes import FakeMesh, calls, task
from test_runner import Bench


class OpsReviewTest(unittest.TestCase):
    def setUp(self):
        self.task, self.result, self.author, self.attempt, self.reviewer = (
            str(uuid4()) for _ in range(5)
        )
        self.now = datetime(2026, 8, 20, 9, tzinfo=timezone.utc)
        self.binding = {
            "task_id": self.task, "result_id": self.result,
            "author_id": self.author, "author_attempt_id": self.attempt, "author_family": "codex",
            "reviewer_id": self.reviewer, "lane": "test-lane",
            "profile": "neurohub/gemini/api", "reviewer_family": "google",
        }
        self.receipt = {**self.binding, "checked_at": self.now.isoformat(),
                        "expires_at": (self.now + timedelta(seconds=60)).isoformat()}
        self.gate = {"RES_SPEND_HEAD": "ops-result:" + self.result,
                     "RES_OPS_REVIEW": json.dumps(self.receipt),
                     "RES_PROFILE": self.binding["profile"], "RES_TASK_ROUTE": self.binding["profile"]}
        self.comment = {"id": self.result, "task_id": self.task, "author_id": self.author,
                        "author_type": "agent", "created_at": self.now.isoformat(),
                        "body": "**Result: review**\nLive receipt.",
                        "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"}}

    def test_preflight_selects_latest_typed_ops_result_while_card_waits(self):
        task = {"id": self.task, "status_category": "in_progress", "runtime_state": {"kind": "waiting"}}
        older = {**self.comment, "id": str(uuid4()),
                 "created_at": (self.now - timedelta(seconds=1)).isoformat()}
        copied = {**self.comment, "id": str(uuid4()), "metadata": {},
                  "created_at": (self.now + timedelta(seconds=1)).isoformat()}
        self.assertEqual(ops_review.select_result(task, [older, self.comment, copied], self.author),
                         self.comment)
        superseded = {**copied, "metadata": {**self.comment["metadata"], "result_kind": "change"}}
        with self.assertRaises(ops_review.Refused):
            ops_review.select_result(task, [self.comment, superseded], self.author)
        for invalid in ({**self.comment, "task_id": str(uuid4())},
                        {**self.comment, "author_type": "user"}, copied):
            with self.subTest(invalid=invalid), self.assertRaises(ops_review.Refused):
                ops_review.select_result(task, [invalid], self.author)

    def validate(self, gate, **overrides):
        context = dict(task_id=self.task, agent_id=self.reviewer, lane="test-lane",
                       mode="review", now=self.now)
        return ops_review.check_gate(gate, **{**context, **overrides})

    def test_subscription_gate_requires_the_operator_bound_subject(self):
        profile = "google/review-fixture/subscription"
        binding = {**self.binding, "task_id": protected_pi_review.TASK,
                   "lane": protected_pi_review.LANE, "profile": profile}
        receipt = {**self.receipt, **binding}
        gate = {**self.gate, "RES_PROFILE": profile, "RES_TASK_ROUTE": profile,
                "RES_TASK_ROUTE_GENERATION": "1234.5", "RES_OPS_REVIEW": json.dumps(receipt)}
        context = dict(task_id=binding["task_id"], lane=binding["lane"])
        with patch.object(ops_review.launch_guard, "read_root_projection",
                          return_value=json.dumps({"version": 1, "agy_home": "/test/agy", **binding}).encode()) as read:
            self.assertEqual(self.validate(gate, **context), receipt)
            self.assertEqual(read.call_args.args[0].name, "agy-review.json")
            for drift in ({"result_id": str(uuid4())}, {"author_attempt_id": str(uuid4())},
                          {"author_family": "google"}, {"lane": "another-reviewer"},
                          {"task_id": str(uuid4())}, {"profile": "google/other/subscription"}):
                changed = {**receipt, **drift}
                changed_gate = {**gate, "RES_OPS_REVIEW": json.dumps(changed),
                                "RES_SPEND_HEAD": "ops-result:" + changed["result_id"],
                                "RES_PROFILE": changed["profile"], "RES_TASK_ROUTE": changed["profile"]}
                with self.subTest(drift=drift), self.assertRaises(ops_review.Refused):
                    self.validate(changed_gate, task_id=changed["task_id"], lane=changed["lane"])
        with patch.object(ops_review.launch_guard, "read_root_projection", side_effect=FileNotFoundError):
            with self.assertRaises(ops_review.Refused):
                self.validate(gate, **context)

    def test_subscription_admit_rechecks_route_and_launch_needs_the_boundary(self):
        profile = "google/review-fixture/subscription"
        task_id, lane = protected_pi_review.TASK, protected_pi_review.LANE
        binding = {**self.binding, "task_id": task_id, "lane": lane, "profile": profile}
        now = datetime.now(timezone.utc)
        receipt = {**binding, "checked_at": (now - timedelta(seconds=2)).isoformat(),
                   "expires_at": (now + timedelta(minutes=5)).isoformat()}
        route = {"RES_PROFILE": profile, "RES_TASK_ROUTE": profile, "RES_TASK_ROUTE_GENERATION": "1234.5"}
        reserve = {**route, "RES_SPEND_HEAD": "ops-result:" + self.result,
                   "RES_OPS_REVIEW": json.dumps(receipt)}
        admit = {**route, "RES_ADMITTED": "1", "RES_OPS_REVIEW": json.dumps(
            {**receipt, "checked_at": now.isoformat()})}
        author = {key: binding[key] for key in ("task_id", "result_id", "author_id",
                                                "author_family", "author_attempt_id")}
        context = dict(task_id=task_id, agent_id=self.reviewer, lane=lane, mode="review")
        runner = SimpleNamespace(agent=SimpleNamespace(name=lane), agent_id=self.reviewer,
                                 cfg=SimpleNamespace(guarded_reload=object()))
        attempt = SimpleNamespace(task_id=task_id, mode="review")
        agy_home = str(Path(self.enterContext(tempfile.TemporaryDirectory())).resolve())
        projection = {"version": 1, "agy_home": agy_home, **binding}
        env = {"MESH_RUNNER_OPS_REVIEW_PROFILE": profile,
               "MESH_RUNNER_TASK_ROUTE_GENERATION": "1234.5", "AGY_HOME": agy_home}
        policy = object()

        with (patch.object(ops_review.launch_guard, "read_root_projection",
                           return_value=json.dumps(projection).encode()),
              patch.object(ops_review, "preflight", return_value=author) as preflight):
            ops_review.check_phase(None, None, "reserve", {}, reserve, **context)
            ops_review.check_phase(None, None, "admit", reserve, admit, **context)
            self.assertEqual(preflight.call_count, 2)
            for drift in ({"RES_TASK_ROUTE_GENERATION": "1234.6"}, {"RES_ADMITTED": "0"},
                          {"RES_TASK_ROUTE": ""}, {"RES_OPS_REVIEW": reserve["RES_OPS_REVIEW"]}):
                with self.subTest(drift=drift), self.assertRaises(ops_review.Refused):
                    ops_review.check_phase(None, None, "admit", reserve, {**admit, **drift}, **context)
            preflight.return_value = {**author, "author_attempt_id": str(uuid4())}
            with self.assertRaisesRegex(ops_review.Refused, "author provenance differs"):
                ops_review.check_phase(None, None, "admit", reserve, admit, **context)
            accepted = {**reserve, **admit}
            self.assertEqual(ops_review.authorize_subscription(runner, attempt, "agy", env, accepted, policy),
                             binding)
            for harness, candidate, gate, boundary in (
                ("pi", env, accepted, policy), ("agy", env, accepted, None), ("agy", env, reserve, policy),
                ("agy", {**env, "MESH_RUNNER_OPS_REVIEW_PROFILE": "google/other/subscription"}, accepted, policy),
                ("agy", {**env, "MESH_RUNNER_TASK_ROUTE_GENERATION": "1234.6"}, accepted, policy),
                ("agy", {**env, "AGY_HOME": "/other/agy"}, accepted, policy),
                ("agy", {**env, "AGY_HOME": ""}, accepted, policy),
                ("agy", {"MESH_RUNNER_TASK_PROFILE": profile, "AGY_HOME": agy_home,
                         "MESH_RUNNER_TASK_ROUTE_GENERATION": "1234.5"}, accepted, policy),
            ):
                with self.subTest(harness=harness, candidate=candidate, gate=gate, boundary=boundary):
                    self.assertIsNone(ops_review.authorize_subscription(runner, attempt, harness,
                                                                        candidate, gate, boundary))
            runner.cfg.guarded_reload = None
            self.assertIsNone(ops_review.authorize_subscription(runner, attempt, "agy", env, accepted, policy))

    def test_preflight_binds_result_to_its_exact_author_attempt_and_turn(self):
        state = Path(self.enterContext(tempfile.TemporaryDirectory())) / "runner.sqlite"
        store = Store(state)
        self.addCleanup(store.close)
        mesh = FakeMesh([{"id": self.task, "status_category": "in_progress"}])
        mesh.comment_log[self.task] = [self.comment]

        def launch(attempt, turn, harness, seconds_before_result):
            at = self.now - timedelta(seconds=seconds_before_result)
            with patch("mesh_runner.store.iso", return_value=at.isoformat()):
                store.event(attempt.id, "launch", json.dumps({
                    "observed_assignee": self.author, "harness": harness, "turn": turn,
                }))

        author_attempt = store.create("author-lane", self.task, "codex")
        launch(author_attempt, 1, "codex", 10)
        launch(author_attempt, 2, "claude", 8)
        store.update(author_attempt, state="completed", harness="claude")
        later_attempt = store.create("author-lane", self.task, "claude")
        launch(later_attempt, 1, "claude", 5)
        comment = mesh.comment_log[self.task][0]
        outcome = {
            "id": str(uuid4()), "task_id": self.task, "agent_id": self.author,
            "kind": "review", "result_kind": "ops", "note": "Live receipt.",
            "created_at": (self.now - timedelta(milliseconds=10)).isoformat(),
            "session_id": author_attempt.id, "turn_id": "1",
        }
        mesh.outcomes = {self.task: [outcome]}
        reader = Store(state, initialize=False, readonly=True)
        self.addCleanup(reader.close)
        observed = ops_review.preflight(mesh, reader, task_id=self.task, author_id=self.author,
                                        result_id=self.result)
        self.assertEqual(observed, {"task_id": self.task, "result_id": self.result,
                                    "author_id": self.author, "author_attempt_id": author_attempt.id,
                                    "author_family": "codex"})
        other_card = store.create("author-lane", str(uuid4()), "claude")
        launch(other_card, 1, "claude", 3)
        for drift in ({"session_id": ""}, {"session_id": other_card.id},
                      {"turn_id": ""}, {"turn_id": "01"}, {"turn_id": "3"}):
            with self.subTest(drift=drift), self.assertRaises(ops_review.Refused):
                mesh.outcomes[self.task] = [{**outcome, **drift}]
                ops_review.preflight(mesh, reader, task_id=self.task, author_id=self.author,
                                     result_id=self.result)
        mesh.outcomes[self.task] = [outcome]
        with self.assertRaises(ops_review.Refused):
            ops_review.preflight(mesh, reader, task_id=self.task, author_id=self.author,
                                 result_id=str(uuid4()))
        forged = {**comment, "id": str(uuid4()), "created_at": (
            datetime.fromisoformat(comment["created_at"]) + timedelta(milliseconds=1)).isoformat()}
        mesh.comment_log[self.task].append(forged)
        with self.assertRaisesRegex(ops_review.Refused, "unique finish_task outcome"):
            ops_review.preflight(mesh, reader, task_id=self.task, author_id=self.author,
                                 result_id=forged["id"])
        mesh.comment_log[self.task] = [comment]
        launch(author_attempt, 1, "claude", 2)
        with self.assertRaisesRegex(ops_review.Refused, "ambiguous ops review author launch"):
            ops_review.preflight(mesh, reader, task_id=self.task, author_id=self.author,
                                 result_id=self.result)

    def test_legacy_outcome_requires_the_verified_result_and_launch(self):
        state = Path(self.enterContext(tempfile.TemporaryDirectory()))
        store = Store(state / "runner.sqlite")
        self.addCleanup(store.close)
        mesh = FakeMesh([{"id": self.task, "status_category": "in_progress",
                          "runtime_state": {"kind": "waiting"}}])
        mesh.comment_log[self.task] = [self.comment]
        attempt = store.create("author-lane", self.task, "codex")
        store.update(attempt, state="completed")
        later_attempt = store.create("author-lane", self.task, "claude")
        for session, turn, harness, seconds in (
            (attempt, 1, "claude", 20), (attempt, 4, "codex", 10),
            (later_attempt, 1, "claude", 5),
        ):
            with patch("mesh_runner.store.iso", return_value=(self.now - timedelta(seconds=seconds)).isoformat()):
                store.event(session.id, "launch", json.dumps({
                    "observed_assignee": self.author, "harness": harness, "turn": turn,
                }))
        outcome = {
            "id": str(uuid4()), "task_id": self.task, "agent_id": self.author,
            "kind": "review", "result_kind": "ops", "note": "Live receipt.",
            "created_at": self.now.isoformat(), "session_id": None, "turn_id": None,
        }
        mesh.outcomes = {self.task: [outcome]}

        def preflight():
            return ops_review.preflight(mesh, store, task_id=self.task, author_id=self.author,
                                        result_id=self.result)

        with self.assertRaises(ops_review.Refused):
            preflight()
        directory = state / "ops-review-provenance"
        directory.mkdir(mode=0o700)
        path = directory / (outcome["id"] + ".json")
        receipt = {
            "version": 1, "outcome_id": outcome["id"], "task_id": self.task,
            "result_id": self.result, "author_id": self.author, "attempt_id": attempt.id,
            "turn_id": "4", "evidence_artifact_id": str(uuid4()),
        }
        path.touch(mode=0o600)
        path.write_text(json.dumps(receipt))
        with self.assertRaises(ops_review.Refused):
            preflight()
        receipt["author_family"] = "codex"
        path.write_text(json.dumps(receipt))
        with self.assertRaises(ops_review.Refused):
            preflight()
        path.chmod(0o444)
        directory.chmod(0o777)
        with (
            patch.object(ops_review, "_PROVENANCE_DIR", directory),
            self.assertRaisesRegex(ops_review.Refused, "provenance is unreadable"),
        ):
            preflight()

        reader = self.enterContext(patch.object(
            ops_review.launch_guard, "read_root_projection", return_value=json.dumps(receipt).encode(),
        ))
        observed = preflight()
        self.assertEqual(observed["author_attempt_id"], attempt.id)
        self.assertEqual(observed["author_family"], "codex")
        reader.assert_called_once_with(ops_review._PROVENANCE_DIR / path.name, max_size=4096)

        at = (self.now - timedelta(seconds=10)).isoformat()
        different_family = json.dumps({"observed_assignee": self.author, "harness": "claude", "turn": 4})
        with (
            patch.object(store, "events", return_value=[(at, "launch", different_family)]),
            self.assertRaisesRegex(ops_review.Refused, "family differs from attested launch"),
        ):
            preflight()

        for changes in ({"task_id": str(uuid4())}, {"result_id": str(uuid4())},
                        {"author_id": str(uuid4())}, {"outcome_id": str(uuid4())},
                        {"attempt_id": str(uuid4())}, {"turn_id": "3"},
                        {"attempt_id": later_attempt.id}):
            with self.subTest(changes=changes), self.assertRaises(ops_review.Refused):
                reader.return_value = json.dumps({**receipt, **changes}).encode()
                preflight()
        reader.return_value = json.dumps(receipt).encode()
        reader.reset_mock()
        for partial in ({"session_id": attempt.id}, {"turn_id": "4"}):
            with self.subTest(partial=partial), self.assertRaises(ops_review.Refused):
                mesh.outcomes[self.task] = [{**outcome, **partial}]
                preflight()
        reader.assert_not_called()

    def test_same_binding_survives_fresh_reserve_admit_and_recheck(self):
        expected = self.validate(self.gate)
        self.assertEqual(expected, self.receipt)
        refreshed = {**self.gate, "RES_OPS_REVIEW": json.dumps(
            {**self.receipt, "checked_at": (self.now + timedelta(seconds=1)).isoformat()})}
        self.assertEqual(self.validate(refreshed, previous=expected, now=self.now + timedelta(seconds=1)),
                         json.loads(refreshed["RES_OPS_REVIEW"]))
        self.assertIsNone(self.validate({"RES_SPEND_HEAD": "a" * 40}))
        self.assertIsNone(self.validate({"RES_SPEND_HEAD": "-"}, mode="work"))

    def test_holds_on_missing_or_stale_receipt_or_binding_drift(self):
        expected = self.validate(self.gate)
        other_result = str(uuid4())
        for gate, context in (
            ({**self.gate, "RES_OPS_REVIEW": ""}, {}),
            (self.gate, {"now": self.now + timedelta(seconds=61)}),
            (self.gate, {"task_id": str(uuid4())}),
            (self.gate, {"agent_id": str(uuid4())}),
            (self.gate, {"lane": "other-lane"}),
            ({**self.gate, "RES_TASK_ROUTE": "codex/native/subscription"}, {}),
            ({**self.gate, "RES_OPS_REVIEW": json.dumps({**self.receipt, "author_family": "google"})}, {}),
            ({**self.gate, "RES_SPEND_HEAD": "ops-result:" + other_result,
              "RES_OPS_REVIEW": json.dumps({**self.receipt, "result_id": other_result})}, {}),
            ({"RES_SPEND_HEAD": "a" * 40}, {}),
        ):
            with self.subTest(gate=gate, context=context), self.assertRaises(ops_review.Refused):
                self.validate(gate, previous=expected, **context)


class SubscriptionSpawnTest(Bench):
    def setUp(self):
        super().setUp()
        tid = ops_review.PROTECTED_TASK
        reviewer, author, result = (str(uuid4()) for _ in range(3))
        mesh = FakeMesh([task(1, cat="review", id=tid, assignee_id=reviewer)])
        mesh.me = lambda: {"id": reviewer, "name": self.agent.name, "workspace_id": "ws1",
                           "max_concurrent_tasks": 1}
        self.agent.name = ops_review.PROTECTED_LANE
        self.agent.harness = "agy"
        self.agent.repos = []
        self.lock_paths = [self.root / name for name in ("cleanup", "route", "projection")]
        self.lock_paths[0].mkdir()
        self.lock_paths[1].touch()
        self.lock_paths[2].mkdir()
        self.agent.start_gate_command = self.agent.turn_end_command = [
            sys.executable, "-c", """
import array, fcntl, json, os, socket, sys
from pathlib import Path
root = Path(sys.argv[1])
phase = os.environ["MESH_RUNNER_PHASE"]
paths = [root / name for name in ("cleanup", "route", "projection")]
if phase == "end":
    for path in paths:
        fcntl.flock(os.open(path, os.O_RDONLY), fcntl.LOCK_EX | fcntl.LOCK_NB)
    (root / "end").write_text(json.dumps({k: v for k, v in os.environ.items()
                                         if k.startswith("MESH_RUNNER_GATE_RES_")}))
    if not (root / "unconfirmed").exists():
        print("RELEASE_CONFIRMED=1")
elif phase == "agy-spawn":
    (root / "checked").touch()
    if not (root / "grant").exists():
        sys.exit(76)
    expected = json.loads((root / "expected").read_text())
    if any(os.environ.get(k) != v for k, v in expected.items()):
        sys.exit(76)
    fds = [os.open(path, os.O_RDONLY) for path in paths]
    for fd, lock in zip(fds, (fcntl.LOCK_EX, fcntl.LOCK_SH, fcntl.LOCK_SH)):
        fcntl.flock(fd, lock | fcntl.LOCK_NB)
    channel = socket.socket(fileno=int(os.environ["MESH_RUNNER_AGY_LOCK_SOCKET"]))
    grant = (root / "grant").read_bytes()
    if grant == b"short":
        fds.pop()
        grant = b"AGY_SPAWN_V1"
    if grant:
        channel.sendmsg([grant], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds))])
    if (root / "failed").exists():
        sys.exit(76)
else:
    sys.exit(1)
""", str(self.root)]
        (self.agent.profile_dir / ".mcp.json").write_text(json.dumps({
            "mcpServers": {"mesh": {"command": "/test/mesh-mcp", "args": []}},
        }))
        cli = self.root / "agy"
        cli.write_text(f'#!/bin/sh\necho "$@" > {self.root / "native"}\n')
        cli.chmod(0o755)
        # A concurrent local cleanup, route edit or projection replacement must fail
        # during the real adapter's pre-launch admission, after the Gate has exited.
        check = [sys.executable, "-c", """
import fcntl, os, sys
from pathlib import Path
for path in sys.argv[1:]:
    try:
        fcntl.flock(os.open(path, os.O_RDONLY), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        continue
    sys.exit(1)
Path(sys.argv[1]).parent.joinpath("prepared").touch()
""", *map(str, self.lock_paths)]
        self.adapter = AgyAdapter(str(cli), admission_commands=[check])
        self.r = r = self.runner(mesh)
        r.refresh_me()
        self.cfg.guarded_reload = SimpleNamespace(startup_binding="{}")
        witness = self.root.resolve() / "witness"
        witness.touch()
        r._lane_write_policy = lane_write_policy.LaneWritePolicy(lane_write_policy.profile([witness]), witness)
        source = r.store.create("author", tid, "codex")
        r.store.event(source.id, "launch", json.dumps({"observed_assignee": author, "harness": "codex", "turn": 1}))
        now = datetime.now(timezone.utc)
        mesh.comment_log[tid] = [{
            "id": result, "task_id": tid, "author_id": author, "author_type": "agent",
            "created_at": now.isoformat(), "body": "**Result: review**\nLive receipt.",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
        }]
        mesh.outcomes = {tid: [{
            "id": str(uuid4()), "task_id": tid, "agent_id": author, "kind": "review",
            "result_kind": "ops", "note": "Live receipt.", "created_at": now.isoformat(),
            "session_id": source.id, "turn_id": "1",
        }]}
        profile = "google/review-fixture-2/subscription"
        binding = dict(task_id=tid, lane=self.agent.name, profile=profile, result_id=result,
                       author_id=author, author_attempt_id=source.id, author_family="codex",
                       reviewer_id=reviewer, reviewer_family="google")
        home = str(self.root.resolve())
        # mock: external boundary — operator-owned projection outside the test workspace.
        self.enterContext(patch.object(ops_review.launch_guard, "read_root_projection",
                                       return_value=json.dumps(dict(binding, version=1, agy_home=home)).encode()))
        self.env = {"MESH_RUNNER_OPS_REVIEW_PROFILE": profile, "AGY_HOME": home,
                    "MESH_RUNNER_TASK_ROUTE_GENERATION": "1234.5"}
        pin = dict(reservation_id="reservation", lane=self.agent.name, binding_id="binding", task_id=tid,
                   profile_id=profile, server_id="server", fence=42, checkout_request_id="request",
                   checkout_generation=4, worker_ref="worker", pools=["pool"])
        intent = [pin[k] for k in ("reservation_id", "lane", "binding_id", "task_id", "profile_id")]
        intent.append(now.timestamp())
        self.gate = {
            "RES_SPEND_HEAD": "ops-result:" + result, "RES_PROFILE": profile, "RES_TASK_ROUTE": profile,
            "RES_TASK_ROUTE_GENERATION": "1234.5", "RES_BACKEND": "server", "RES_ID": "reservation",
            "RES_ADMITTED": "1", "RES_CONSUMED": "1", "RES_GENERATION": "4",
            "RES_RELAY_SERVER_PIN": json.dumps(pin),
            "RES_RELAY_INTENT": hashlib.sha256(json.dumps(intent).encode()).hexdigest(),
            "RES_OPS_REVIEW": json.dumps(dict(binding, checked_at=now.isoformat(),
                                             expires_at=(now + timedelta(minutes=5)).isoformat())),
        }
        self.a = r.store.create(self.agent.name, tid, "agy", mode="review")
        r.store.update(self.a, checkout={"generation": 4, "request_id": "request", "session_id": "session"})
        r._remember_gate(self.a, self.gate)
        expected = {"MESH_RUNNER_GATE_" + k: v for k, v in self.gate.items()}
        expected.update(MESH_RUNNER_AGENT=self.agent.name, MESH_RUNNER_AGENT_ID=reviewer,
                        MESH_RUNNER_TASK=tid, MESH_RUNNER_MODE="review", MESH_RUNNER_HARNESS="agy",
                        MESH_RUNNER_ATTEMPT=self.a.id, MESH_RUNNER_CHECKOUT_GENERATION="4",
                        MESH_RUNNER_CHECKOUT_REQUEST="request", MESH_RUNNER_CHECKOUT_SESSION="session")
        (self.root / "expected").write_text(json.dumps(expected))

    def test_grant_holds_all_locks_until_handoff_returns(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        policy = self.r._lane_write_policy
        binding = ops_review.authorize_subscription(self.r, self.a, "agy", self.env, self.gate, policy)
        self.assertIsNotNone(binding)
        with ops_review.subscription_spawn(self.r, self.a, self.gate, self.env, policy, binding):
            subprocess.run(self.adapter.admission_commands[0], check=True, timeout=10)
        self.r._release_gate(self.a, "turn-end")
        self.assertTrue((self.root / "end").exists())
        self.assertEqual(self.r._pending_releases(self.a.task_id), [])

    @unittest.skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_exact_grant_holds_locks_through_start_and_resume(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        for resume in (False, True):
            with self.subTest(resume=resume):
                if resume:
                    self.r.store.update(self.a, state="ready", pid=0, stamp="", wait={})
                    self.r._remember_gate(self.a, self.gate)
                    (self.root / "checked").unlink()
                self.assertTrue(self.r._spawn(self.a, "review", resume, (self.a.state,), env=self.env))
                self.assertTrue((self.root / "checked").exists())
                self.assertEqual(self.r.procs.pop(self.a.id).wait(timeout=10), 0)
                self.assertIn("--print=review", (self.root / "native").read_text())
                (self.root / "native").unlink()
                self.r._release_gate(self.a, "turn-end")
                self.assertEqual(self.r._pending_releases(self.a.task_id), [])
                (self.root / "end").unlink()

    @unittest.skipUnless(sys.platform == "linux", "Linux has no Seatbelt backend")
    def test_valid_grant_cannot_bypass_missing_confinement(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        self.assert_held()
        self.assertIn(("launch_probe_denied", "agy-admission-1-unavailable"),
                      [(kind, detail) for _, kind, detail in self.r.store.events(self.a.id)])

    def assert_held(self, *, resume=False, checked=True):
        started = self.r._spawn(self.a, "review", resume, (self.a.state,), env=self.env)
        if started:
            self.r.procs[self.a.id].wait(timeout=10)
        self.assertFalse((self.root / "native").exists(), "AGY ran without the final reservation check")
        self.assertFalse(started)
        self.assertEqual((self.root / "checked").exists(), checked)
        self.assertEqual(self.r.procs, {})
        self.assertEqual(self.r.store.get(self.a.id).state, "ready")
        self.assertEqual(json.loads((self.root / "end").read_text()),
                         {"MESH_RUNNER_GATE_" + k: v for k, v in self.gate.items() if k.startswith("RES_")})

    def test_denial_before_spawn_releases_exact_pin(self):
        self.assert_held()

    def test_failed_hook_cannot_grant_even_with_valid_descriptors(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        (self.root / "failed").touch()
        self.assert_held()

    def test_pending_release_blocks_even_a_valid_grant(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        previous = {"gate": dict(self.gate, RES_ID="previous")}
        self.r._save_pending(self.a.task_id, [previous])
        self.assert_held(checked=False)
        self.assertEqual(self.r._pending_releases(self.a.task_id), [previous])

    def test_missing_or_malformed_grant_never_authorizes_spawn(self):
        for data in (b"", b"ALLOW", b"short"):
            with self.subTest(data=data):
                (self.root / "grant").write_bytes(data)
                self.r._remember_gate(self.a, self.gate)
                self.assert_held()
                (self.root / "checked").unlink()
                (self.root / "end").unlink()

    def test_resume_denial_preserves_session_and_retries_unconfirmed_end(self):
        self.r.store.update(self.a, state="ready", session_id="previous", turns=1, wait={"input": "pending"})
        (self.root / "unconfirmed").touch()
        self.assert_held(resume=True)
        saved = self.r.store.get(self.a.id)
        self.assertEqual((saved.session_id, saved.turns, saved.wait), ("previous", 1, {"input": "pending"}))
        pending, = self.r._pending_releases(self.a.task_id)
        self.assertEqual(pending["gate"], self.gate)
        pending["next_at"] = None
        self.r._save_pending(self.a.task_id, [pending])
        (self.root / "unconfirmed").unlink()
        (self.root / "end").unlink()
        self.r.retry_gate_releases()
        self.assertEqual(self.r._pending_releases(self.a.task_id), [])
        self.assertEqual(json.loads((self.root / "end").read_text()),
                         {"MESH_RUNNER_GATE_" + k: v for k, v in self.gate.items()})

    def test_profile_drift_and_missing_pins_are_held_before_hook(self):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        for key in ("RES_RELAY_SERVER_PIN", "RES_RELAY_INTENT", "RES_GENERATION", "RES_CONSUMED"):
            with self.subTest(key=key):
                original = self.gate.pop(key)
                self.r._remember_gate(self.a, self.gate)
                self.assert_held(checked=False)
                self.gate[key] = original
                (self.root / "end").unlink()
        self.r._remember_gate(self.a, self.gate)
        self.env["MESH_RUNNER_OPS_REVIEW_PROFILE"] = "google/review-fixture/subscription"
        self.assert_held(checked=False)

    def test_expiry_during_gate(self):
        self.assert_expired_after("checked")

    @unittest.skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_expiry_during_adapter_preparation(self):
        self.assert_expired_after("prepared")

    def assert_expired_after(self, marker):
        (self.root / "grant").write_bytes(b"AGY_SPAWN_V1")
        expiry = datetime.fromisoformat(json.loads(self.gate["RES_OPS_REVIEW"])["expires_at"])
        # mock: external boundary — advance the clock after the grant or just before native input.
        with patch.object(ops_review, "datetime", wraps=datetime) as clock:
            clock.now.side_effect = lambda _: (
                expiry if (self.root / marker).exists() else expiry - timedelta(seconds=1))
            self.assert_held()
        self.assertTrue((self.root / marker).exists())
        self.assertIn(("launch_probe_denied", ops_review.AGY_UNVERIFIED),
                      [(kind, detail) for _, kind, detail in self.r.store.events(self.a.id)])


class OpsReviewStartGateTest(Bench):
    def test_refused_admit_releases_exact_server_pin(self):
        self.check_refused_release("writer:42/7=AgY")

    def test_refused_admit_without_pin_still_requires_confirmation(self):
        self.check_refused_release(None)

    def check_refused_release(self, pin):
        card = task(1)
        runner = self.runner(FakeMesh([card], max_concurrent=1))
        self.agent.start_gate_command = ["board-gate"]
        self.agent.turn_end_command = ["release-gate"]
        task_id = card["id"]
        ends = []

        def hook(argv, env, timeout):
            phase = env["MESH_RUNNER_PHASE"]
            if phase == "reserve":
                return 0, "RES_ID=reservation\nRES_BACKEND=server", ""
            if phase == "admit":
                # The server consumed the reservation but the Board receipt is missing.
                output = ("RES_ADMITTED=1\nRES_CONSUMED=1\nRES_GENERATION=4\n"
                          "RES_SPEND_HEAD=ops-result:missing\nRES_RELAY_INTENT=exact-intent")
                if pin is not None:
                    output += f"\nRES_RELAY_SERVER_PIN={pin}"
                return 0, output, ""
            self.assertEqual((phase, argv), ("end", ["release-gate"]))
            ends.append(env)
            return 0, "RELEASE_CONFIRMED=1" if len(ends) == 2 else "", ""

        with patch.object(runner, "_run_hook", side_effect=hook):
            runner.tick()
            self.assertEqual(calls(self.calls), [])
            self.assertIn("ops review phase receipt missing or changed", runner.hold_reason(card, "work"))
            self.assertEqual(len(ends), 1)
            pending, = runner._pending_releases(task_id)
            gate = pending["gate"]
            self.assertEqual(gate.get("RES_RELAY_SERVER_PIN"), pin)
            self.assertEqual(gate["RES_RELAY_INTENT"], "exact-intent")
            self.assertNotIn("RES_SPEND_HEAD", gate)
            self.assertEqual(gate["RES_GENERATION"], "4")
            pending["next_at"] = None
            runner._save_pending(task_id, [pending])
            runner.retry_gate_releases()
            self.assertEqual(runner._pending_releases(task_id), [])
            self.assertEqual(len(ends), 2)
            for env in ends:
                self.assertEqual(env["MESH_RUNNER_OUTCOME"], "aborted")
                self.assertEqual(env.get("MESH_RUNNER_GATE_RES_RELAY_SERVER_PIN"), pin)
                self.assertEqual(env["MESH_RUNNER_GATE_RES_RELAY_INTENT"], "exact-intent")
                self.assertEqual(env["MESH_RUNNER_GATE_RES_ID"], "reservation")

    def test_admit_requires_a_new_board_receipt_and_keeps_release_generation(self):
        task_id, result_id, author_id = (str(uuid4()) for _ in range(3))
        mesh = FakeMesh([{"id": task_id, "status_category": "in_progress"}])
        runner = self.runner(mesh)
        runner.me = {**mesh.me(), "id": str(uuid4())}
        self.agent.start_gate_command = ["board-gate"]
        attempt = runner.store.create("author-lane", task_id, "codex")
        runner.store.event(attempt.id, "launch", json.dumps({
            "observed_assignee": author_id, "harness": "codex", "turn": 1,
        }))
        now = datetime.now(timezone.utc)
        mesh.comment_log[task_id] = [{
            "id": result_id, "task_id": task_id, "author_id": author_id, "author_type": "agent",
            "created_at": now.isoformat(), "body": "**Result: review**\nLive receipt.",
            "metadata": {"command": "finish_task", "result_kind": "ops", "to": "review"},
        }]
        mesh.outcomes = {task_id: [{
            "id": str(uuid4()), "task_id": task_id, "agent_id": author_id, "kind": "review",
            "result_kind": "ops", "note": "Live receipt.", "created_at": now.isoformat(),
            "session_id": attempt.id, "turn_id": "1",
        }]}
        receipt = {
            "task_id": task_id, "result_id": result_id,
            "author_id": author_id, "author_attempt_id": attempt.id, "author_family": "codex",
            "reviewer_id": runner.agent_id, "lane": self.agent.name,
            "reviewer_family": "google", "profile": "neurohub/gemini/api",
            "checked_at": (now - timedelta(seconds=2)).isoformat(),
            "expires_at": (now + timedelta(seconds=60)).isoformat(),
        }
        reserve = {"RES_SPEND_HEAD": "ops-result:" + result_id,
                   "RES_OPS_REVIEW": json.dumps(receipt), "RES_ID": "test-server-reservation",
                   "RES_PROFILE": receipt["profile"], "RES_TASK_ROUTE": receipt["profile"]}
        capacity = {"RES_ADMITTED": "1", "RES_CONSUMED": "1", "RES_GENERATION": "4"}
        admitted = {**receipt, "checked_at": now.isoformat()}

        def run(phase, response, prior=None):
            with patch.object(runner, "_run_hook", return_value=(
                0, "\n".join(f"{key}={value}" for key, value in response.items()), ""
            )):
                return runner._gate(phase, task_id, "review", gate=prior)

        reason, gate = run("reserve", reserve)
        self.assertEqual(reason, "")
        pin = "writer:42/7=AgY"
        reason, admitted_gate = run("admit", {**capacity, "RES_OPS_REVIEW": json.dumps(admitted),
                                             "RES_RELAY_SERVER_PIN": pin}, gate)
        self.assertEqual(reason, "")
        self.assertEqual(admitted_gate["RES_RELAY_SERVER_PIN"], pin)

        outcome = mesh.outcomes[task_id][0]
        outcome.update(session_id=None, turn_id=None)
        evidence = json.dumps({
            "version": 1, "outcome_id": outcome["id"], "task_id": task_id,
            "result_id": result_id, "author_id": author_id, "attempt_id": attempt.id,
            "turn_id": "1", "author_family": "codex", "evidence_artifact_id": str(uuid4()),
        }).encode()
        fresh = {**capacity, "RES_OPS_REVIEW": json.dumps(admitted)}
        with patch.object(ops_review.launch_guard, "read_root_projection", return_value=evidence):
            reason, gate = run("reserve", reserve)
            self.assertEqual(reason, "")
            reason, _ = run("admit", fresh, gate)
            self.assertEqual(reason, "")
        for response, refused in (
            (capacity, "ops review phase receipt missing or changed"),
            ({**capacity, "RES_OPS_REVIEW": json.dumps(receipt)}, "ops review observation was not refreshed"),
            ({**capacity, "RES_OPS_REVIEW": json.dumps({**admitted, "author_family": "google"})},
             "ops review family differs or is shared"),
            (fresh, "ops review outcome lacks an exact Runner attempt and turn"),
        ):
            with self.subTest(response=response):
                reason, release = run("admit", response, gate)
                self.assertEqual(reason, refused)
                self.assertEqual(release["RES_ID"], reserve["RES_ID"])
                self.assertEqual(release["RES_GENERATION"], capacity["RES_GENERATION"])
                self.assertTrue(runner._gate_task_only)
