"""The native CLI process boundary, with real Runner launch, delivery and session reporting."""
import json
import sys
import time
from pathlib import Path

from fakes import FakeMesh, task
from mesh_runner import auth, delivery_requests, interactive
from mesh_runner.adapters import neurohub
from mesh_runner.execution_observations import launch_route
from mesh_runner.runner import UNKNOWN_QUIET_MINUTES, make_adapter, make_alt_adapter
from mesh_runner.turn_usage import launch_facts
from test_runner import Bench


WRAPPER = r'''
import argparse
import json
import os
import sys
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--model")
parser.add_argument("--session-id")
parser.add_argument("--resume")
parser.add_argument("--read-only", action="store_true")
a = parser.parse_args()
assert not a.read_only
assert os.environ["MESH_RUNNER_TASK"] == os.environ["FIXTURE_TASK"]
assert os.environ["MESH_RUNNER_LANE"] == os.environ["FIXTURE_LANE"]
prompt = sys.stdin.read()
assert prompt and bool(a.session_id) != bool(a.resume)
root = Path(os.environ["FIXTURE_ROOT"])
session = a.session_id or a.resume
status = os.environ.get("FIXTURE_STATUS", "ok")
if status in ("auth", "quota", "rate_limit", "delivery_unknown") or (status == "session_missing" and a.resume):
    print(json.dumps({"type": "result", "status": status, "retry_after_seconds": 240}))
    sys.exit(1)
if a.resume:
    assert (root / "session").read_text() == session
else:
    (root / "session").write_text(session)
with (root / "sessions.jsonl").open("a") as fh:
    fh.write(json.dumps({"session": session, "resume": bool(a.resume), "prompt": prompt}) + "\n")

print(json.dumps({"type": "session", "session_id": session}))
usage = {"input_tokens": 140, "output_tokens": 9, "cached_input_tokens": 120, "reasoning_output_tokens": 2}
model = "deepseek-v4-pro" if os.environ.get("MESH_RUNNER_NEUROHUB_ACCOUNT") == "deepseek/neurohub" else "qwen4-max"
receipt = {"type": "model_call", "request_id": "call-1", "model": model,
           "usage": usage, "cost_usd": 0.0015}
print(json.dumps(receipt))
print(json.dumps(receipt))
print(json.dumps({"type": "assistant", "text": "No quota change"}))
if status == "interrupted":
    sys.exit(1)
print(json.dumps({"type": "result", "status": "ok"}))
if status == "wrong_exit":
    sys.exit(1)
'''


GATE = r'''
import os
import sys
from pathlib import Path

route, capacity, variant = map(Path, sys.argv[1:])
harness = route.read_text()
case = variant.read_text()
phase = os.environ["MESH_RUNNER_PHASE"]
if phase == "end":
    with (route.parent / "releases").open("a") as out:
        out.write(os.environ.get("MESH_RUNNER_GATE_RES_PROFILE", "") + "\n")
    print("RELEASE_CONFIRMED=1")
    sys.exit(0)
ordinary = route.parent / "ordinary-card"
if ordinary.exists() and ordinary.read_text() == os.environ.get("MESH_RUNNER_TASK"):
    sys.exit(0)
if harness == "deepseek" and not capacity.exists():
    print("ACCOUNT_CAPACITY_READY=0")
    sys.exit(0)
print("ACCOUNT_CAPACITY_READY=1")
if case == "bare_ack":
    sys.exit(0)
if phase == "reserve":
    print("RES_ID=5684a97d-e226-4146-a109-b5159b5ca4c3")
    actual_profile = harness + "/neurohub/api"
    profile = "grok/neurohub/api" if case == "wrong_profile" else actual_profile
    print("RES_PROFILE=" + profile)
    print("RES_TASK_ROUTE_GENERATION=" + ("1234.5" if harness == "qwen" else "1234.6"))
    print("RES_TASK_ROUTE=" + ("grok/neurohub/api" if case == "wrong_task_route" else profile))
    print("RES_BACKEND=" + ("local" if case == "local" else "server"))
    if case == "stale":
        print("RES_CONSUMED=1")
        print("RES_ADMITTED=1")
        print("RES_GENERATION=1")
elif phase == "admit" and case != "stale":
    print("RES_CONSUMED=1")
    print("RES_ADMITTED=1")
    expected = os.environ["MESH_RUNNER_CHECKOUT_GENERATION"]
    print("RES_GENERATION=" + (str(int(expected) + 1) if case == "wrong_generation" else expected))
    if case.startswith("switch:"):
        variant.write_text(case.removeprefix("switch:"))
'''


class NeuroHubDelivery(Bench):
    def setUp(self):
        super().setUp()
        self.ordinary_adapter, self.ordinary_env = self.adapter, dict(self.agent.env)
        self.agent.harness = "qwen"
        self.configured_repos = list(self.agent.repos)
        self.agent.repos = []
        self.agent.api_optin = True
        self.agent.args = ["--model", "requested-alias"]
        card = task(995, cat="in_progress")
        self.agent.inline_env = {
            neurohub.ACCOUNT_VAR: "qwen/neurohub",
            neurohub.PILOT_VAR: "1",
            neurohub.ROUTE_GENERATION_VAR: "1234.5",
            "FIXTURE_ROOT": str(self.root),
            "FIXTURE_TASK": card["id"],
            "FIXTURE_LANE": self.agent.name,
            "MESH_RUNNER_TASK": card["id"],
            "MESH_RUNNER_LANE": self.agent.name,
        }
        self.agent.env = dict(self.agent.inline_env)
        self.cfg.spend_report_turn_fields = True
        native = self.root / "mesh-neurohub-qwen"
        native.write_text(f"#!{sys.executable}\n{WRAPPER}")
        native.chmod(0o700)
        self.agent.binary = str(native)
        self.route = self.root / "route"
        self.route.write_text("qwen")
        self.capacity = self.root / "admit"
        self.gate_variant = self.root / "gate-variant"
        self.gate_variant.write_text("valid")
        gate = self.root / "gate.py"
        gate.write_text(GATE)
        command = [sys.executable, str(gate), str(self.route), str(self.capacity), str(self.gate_variant)]
        self.agent.start_gate_command = command
        self.agent.turn_end_command = command
        self.adapter = make_adapter(self.agent)
        self.mesh = FakeMesh([card])  # mock: external boundary — Mesh API receives actual Runner reports
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.a = self.r.store.create(self.agent.name, card["id"], self.agent.harness)
        self.r.store.update(self.a, state="ready", wake_text="Exact pending wake.")

    def current(self):
        return self.r.store.get(self.a.id)

    def run_turn(self, status="ok"):
        self.agent.inline_env["FIXTURE_STATUS"] = status
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual(a.state, "running", a.note)
        self.assertEqual(self.r.procs[a.id].wait(timeout=10), 0)
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        code = interactive.read_delivery(directory, a.id)["returncode"]
        self.r.settle_finished()
        return code, self.current()

    def test_start_resume_and_two_turn_costs(self):
        code, initial = self.run_turn()
        self.assertEqual((code, initial.state, initial.turns), (0, "ready", 1))
        code, resumed = self.run_turn()
        self.assertEqual((code, resumed.state, resumed.turns), (0, "completed", 2))
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual([(x["session"], x["resume"]) for x in launches],
                         [(initial.session_id, False), (initial.session_id, True)])
        self.assertEqual(self.mesh.report_ids, [f"{self.a.id}:1", f"{self.a.id}:2"])
        for report, turn in zip(self.mesh.reports, self.mesh.report_turns, strict=True):
            self.assertEqual((report["in"], report["out"], report["model"], report["cost"]),
                             (140, 9, "qwen4-max", 0.0015))
            self.assertEqual((turn["provider"], turn["account_ref"], turn["billing_mode"], turn["cache_read"]),
                             ("alibaba", "qwen/neurohub", "api", 120))

    def test_rate_limit_preserves_exact_input_and_retry_uses_new_log(self):
        code, failed = self.run_turn(status="rate_limit")
        self.assertEqual((code, failed.state, failed.turns), (1, "ready", 0))
        pending = failed.wait["interactive_prompt_intent"]
        self.assertTrue(pending["retryable"])
        self.assertTrue(pending["neurohub_retry_after"])
        self.assertFalse(self.mesh.reports)
        # Reuse the production retry path with elapsed backoff.
        self.r.store.update(failed, wait={**failed.wait, "interactive_prompt_intent":
                                {**pending, "neurohub_retry_after": 0}})
        self.r._clear_resume_hold(failed.id)
        code, retried = self.run_turn()
        self.assertEqual((code, retried.state, retried.turns), (0, "ready", 1))
        self.assertIn("-retry", Path(retried.log_path).name)
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual(len(launches), 1)
        self.assertIn(pending["prompt"], launches[0]["prompt"])

    def test_unacknowledged_delivery_does_not_erase_actual_spend(self):
        for status, expected in (("interrupted", "headless-native-result-incomplete"),
                                 ("wrong_exit", "headless-native-exit-mismatch")):
            with self.subTest(status=status):
                self.r.store.update(self.current(), state="ready", wait={})
                code, a = self.run_turn(status=status)
                self.assertEqual((code, a.state), (1, "unknown"))
                self.assertEqual(a.wait["interactive_prompt_intent"]["resolution"], expected)
        self.assertEqual([(r["in"], r["out"]) for r in self.mesh.reports], [(140, 9), (140, 9)])

    def test_typed_auth_holds_exact_account_without_consuming_turn(self):
        code, failed = self.run_turn(status="auth")
        self.assertEqual((code, failed.state, failed.turns), (1, "ready", 0))
        self.assertTrue(failed.wait["interactive_prompt_intent"]["retryable"])
        self.assertFalse(self.r._quota_admission_required(failed))
        self.assertFalse(self.mesh.reports)
        profile = self.r._auth_profile_id("qwen", self.agent.env)
        self.assertTrue(auth.held(self.r.store, profile))
        self.assertEqual(auth.account(self.r.store, profile), "qwen/neurohub")

    def test_missing_session_starts_fresh_with_exact_pending_input(self):
        _, initial = self.run_turn()
        code, missing = self.run_turn(status="session_missing")
        self.assertEqual((code, missing.state, missing.turns), (1, "ready", 1))
        pending = missing.wait["interactive_prompt_intent"]
        self.assertTrue(pending["retryable"])
        code, restarted = self.run_turn()
        self.assertEqual((code, restarted.turns), (0, 2))
        self.assertNotEqual(restarted.session_id, initial.session_id)
        launches = [json.loads(line) for line in (self.root / "sessions.jsonl").read_text().splitlines()]
        self.assertEqual([(x["session"], x["resume"]) for x in launches],
                         [(initial.session_id, False), (restarted.session_id, False)])
        self.assertIn(pending["prompt"], launches[1]["prompt"])

    def test_alt_harness_quota_switch_waits_for_new_capacity_and_keeps_exact_prompt(self):
        native = self.agent.binary
        self.agent.harness = "codex"
        self.agent.binary = ""
        self.agent.alt = {
            "deepseek": {"binary": native, "args": ["--model", "deepseek-v4-pro"]},
            "qwen": {"binary": native, "args": ["--model", "qwen4-max"]},
        }
        self.agent.inline_env = {k: v for k, v in self.agent.inline_env.items() if k.startswith("FIXTURE_")}
        route = self.route
        env_hook = self.root / "env.py"
        env_hook.write_text(
            "import os, sys\nfrom pathlib import Path\n"
            "assert os.environ['MESH_RUNNER_TASK'] == sys.argv[2]\n"
            "harness = Path(sys.argv[1]).read_text()\n"
            "print('MESH_RUNNER_HARNESS=' + harness)\n"
            "print('MESH_RUNNER_NEUROHUB_ACCOUNT=' + harness + '/neurohub')\n"
            "print('MESH_RUNNER_NEUROHUB_PILOT=1')\n"
            "print('MESH_RUNNER_TASK=' + os.environ['MESH_RUNNER_TASK'])\n"
            "print('MESH_RUNNER_LANE=' + os.environ['MESH_RUNNER_LANE'])\n"
            "print('MESH_RUNNER_NEUROHUB_ROUTE_GENERATION=' + ('1234.5' if harness == 'qwen' else '1234.6'))\n"
            "print('FIXTURE_STATUS=' + ('quota' if harness == 'qwen' else 'ok'))\n")
        on_limit = self.root / "limit.py"
        on_limit.write_text(
            "import os, sys\nfrom pathlib import Path\n"
            "assert os.environ['MESH_RUNNER_TASK'] == sys.argv[2]\n"
            "assert os.environ['MESH_RUNNER_LIMIT_SOURCE'] == 'neurohub_quota'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ACCOUNT'] == 'qwen/neurohub'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ATTEMPT'] == sys.argv[3]\n"
            "assert os.environ['MESH_RUNNER_LIMIT_TURN'] == '1'\n"
            "assert os.environ['MESH_RUNNER_LIMIT_ROUTE_GENERATION'] == '1234.5'\n"
            "Path(sys.argv[1]).write_text('deepseek')\n")
        self.agent.env_command = [sys.executable, str(env_hook), str(route), self.a.task_id]
        self.agent.on_limit_command = [sys.executable, str(on_limit), str(route), self.a.task_id, self.a.id]
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.r.store.update(self.current(), harness="codex")
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual((a.state, a.harness), ("running", "qwen"))
        self.r.procs[a.id].wait(timeout=10)
        self.r.settle_finished()
        refused = self.current()
        self.assertEqual((refused.state, refused.turns, route.read_text()), ("ready", 0, "deepseek"))
        self.assertTrue(self.r._quota_admission_required(refused))
        pending = refused.wait["interactive_prompt_intent"]["prompt"]
        self.r._resume_one(refused)
        self.assertEqual(self.current().state, "ready")
        self.assertIn("account capacity admission", self.r._resume_hold_reason[refused.id])
        self.assertFalse(self.mesh.reports)
        self.r._clear_resume_hold(refused.id)
        self.capacity.touch()
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual((a.state, a.harness), ("running", "deepseek"))
        self.r.procs[a.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(self.current().harness, "deepseek")
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual(self.mesh.reports[0]["model"], "deepseek-v4-pro")
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "deepseek/neurohub")
        launched = json.loads((self.root / "sessions.jsonl").read_text())
        self.assertIn(pending, launched["prompt"])

    def test_upstream_delivery_unknown_preserves_input_without_automatic_retry(self):
        code, a = self.run_turn(status="delivery_unknown")
        self.assertEqual((code, a.state), (1, "unknown"))
        pending = a.wait["interactive_prompt_intent"]
        self.assertEqual(pending["resolution"], "headless-native-delivery-unknown")
        self.assertFalse(pending.get("retryable"))
        self.assertFalse(self.mesh.reports)
        expired = time.time() - (UNKNOWN_QUIET_MINUTES + 5) * 60
        evidence = delivery_requests.evidence(self.cfg.state_dir, a)
        self.r.store.mark(self.agent.name, a.task_id, f"unknown_quiet:{a.id}",
                          json.dumps({"evidence": evidence, "since": expired}))
        self.r.settle_finished()
        self.assertEqual(self.current().state, "unknown")
        self.assertEqual(self.current().wait["interactive_prompt_intent"], pending)
        Path(a.log_path).write_text("")
        self.r.settle_finished()
        self.assertEqual(self.current().wait["interactive_prompt_intent"], pending)
        comments = [c["body"] for c in self.mesh.comment_log[a.task_id]]
        self.assertTrue(any("delivery evidence or operator resolution" in c for c in comments))

    def test_nonscoped_route_never_spawns_native(self):
        self.agent.inline_env.pop(neurohub.PILOT_VAR)
        self.r._resume_one(self.current())
        a = self.current()
        self.assertEqual(a.state, "ready", a.note)
        self.assertIn("scoped pilot route", a.note)
        self.assertFalse((self.root / "sessions.jsonl").exists())

    def test_first_start_uses_fresh_admit_and_writer_bound_task(self):
        self.r.store.update(self.current(), state="aborted")
        card = self.mesh.tasks[self.a.task_id]
        self.assertTrue(self.r._start_one(card))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((started.task_id, started.harness, started.workspaces), (card["id"], "qwen", []))
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "qwen/neurohub")

    def repo_lane(self):
        self.agent.repos = self.configured_repos
        self.agent.inline_env.update(MESH_RUNNER_TASK=self.a.task_id, MESH_RUNNER_LANE=self.agent.name)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()

    def test_text_pilot_start_and_resume_on_repo_lane(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        self.assertTrue(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.a = started
        self.assertEqual(started.workspaces, [])
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)
        self.run_turn()
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.assertEqual(len(self.mesh.reports), 2)

    def test_text_pilot_refuses_required_repo_before_lease_or_native(self):
        self.repo_lane()
        self.mesh.tasks[self.a.task_id]["labels"] = ["runner:workspace-required"]
        self.r.store.update(self.current(), state="aborted")
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(any(row["state"] == "leased" for row in self.r.pool.rows()))

    def test_text_pilot_refuses_vcs_intent_and_unreadable_intent(self):
        self.repo_lane()
        # mock: external boundary — typed Mesh VCS responses, including transport failure.
        for links in ([{"link_type": "pr", "url": "https://git.invalid/g/app/-/merge_requests/1"}], None):
            with self.subTest(links=links):
                if links is None:
                    def unreadable(tid):
                        from mesh_runner.mesh import MeshError
                        raise MeshError(503, "transport unavailable")
                    self.mesh.vcs_links = unreadable
                else:
                    self.mesh.links = {self.a.task_id: links}
                self.r._resume_one(self.current())
                self.assertEqual(self.current().state, "ready")
                self.assertEqual(self.r.pool.leased_to(self.a.id), [])
                self.assertFalse((self.root / "sessions.jsonl").exists())
                self.r._clear_resume_hold(self.a.id)

    def test_text_scope_requires_exact_card_and_lane(self):
        self.repo_lane()
        for key in ("MESH_RUNNER_TASK", "MESH_RUNNER_LANE"):
            with self.subTest(key=key):
                original = self.agent.inline_env[key]
                self.agent.inline_env[key] = "other"
                self.r._resume_one(self.current())
                self.assertIn("exact-card", self.current().note)
                self.assertEqual(self.r.pool.leased_to(self.a.id), [])
                self.assertFalse((self.root / "sessions.jsonl").exists())
                self.agent.inline_env[key] = original
                self.r._clear_resume_hold(self.a.id)

    def test_text_scope_preserves_existing_git_lease(self):
        self.repo_lane()
        path = str(self.r.pool.lease(self.a.id, self.configured_repos[0].name))
        self.r.store.update(self.current(), workspaces=[path])
        self.r._resume_one(self.current())
        self.assertIn("existing repository evidence", self.current().note)
        self.assertEqual(self.r.pool.leased_to(self.a.id), [path])
        self.assertFalse((self.root / "sessions.jsonl").exists())

    def test_adapter_rejects_nonempty_scope(self):
        for method in (self.adapter.start_argv, self.adapter.resume_argv):
            with self.assertRaisesRegex(ValueError, "empty repository scope"):
                method("12345678-1234-1234-1234-123456789abc", self.root, [self.root])

    def test_second_exact_card_deepseek_text_start_on_repo_lane(self):
        self.r.store.update(self.current(), state="aborted")
        card = task(994, cat="in_progress")
        self.mesh.tasks[card["id"]] = card
        self.agent.harness = "deepseek"
        self.route.write_text("deepseek")
        self.capacity.touch()
        self.agent.inline_env.update({neurohub.ACCOUNT_VAR: "deepseek/neurohub",
                                     neurohub.ROUTE_GENERATION_VAR: "1234.6",
                                     "MESH_RUNNER_TASK": card["id"],
                                     "FIXTURE_TASK": card["id"]})
        self.agent.repos = self.configured_repos
        self.adapter = make_adapter(self.agent)
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.assertTrue(self.r._start_one(card))
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual(started.workspaces, [])
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(self.mesh.reports[0]["model"], "deepseek-v4-pro")
        self.assertEqual(self.mesh.report_turns[0]["account_ref"], "deepseek/neurohub")

    def test_repo_intent_refreshed_before_native_launch(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        reads = []
        # mock: external boundary — Mesh adds typed VCS intent after checkout.
        def links(tid):
            reads.append(tid)
            return [] if len(reads) < 3 else [{"link_type": "pr"}]
        self.mesh.vcs_links = links
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertGreaterEqual(len(reads), 3)
        self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(any(row["state"] == "leased" for row in self.r.pool.rows()))

    def test_text_pilot_starts_when_git_pool_is_full(self):
        self.repo_lane()
        self.r.store.update(self.current(), state="aborted")
        for number in range(self.configured_repos[0].max_slots):
            other = self.r.store.create(self.agent.name, task(980 + number)["id"], "claude")
            self.r.store.update(other, state="waiting")
            self.r.pool.lease(other.id, self.configured_repos[0].name)
        self.assertTrue(self.r._pool_full())
        self.r.start_new(1)
        started, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((started.task_id, started.workspaces), (self.a.task_id, []))
        self.assertEqual(self.r.pool.leased_to(started.id), [])
        self.r.procs[started.id].wait(timeout=10)
        self.r.settle_finished()
        self.assertEqual(len(self.mesh.reports), 1)

    def test_paid_launch_requires_current_exact_server_reservation(self):
        for case in ("bare_ack", "local", "wrong_profile", "wrong_task_route", "wrong_generation", "stale"):
            with self.subTest(case=case):
                self.gate_variant.write_text(case)
                self.r._clear_resume_hold(self.a.id)
                self.r._resume_one(self.current())
                a = self.current()
                self.assertEqual((a.state, a.turns), ("ready", 0), a.note)
                if case in ("wrong_profile", "wrong_task_route"):
                    self.assertIn("the admitted route changed", a.note)
                else:
                    self.assertIn("consumed server reservation for the exact paid profile", a.note)
                self.assertFalse((self.root / "sessions.jsonl").exists())
        self.assertFalse(self.mesh.reports)

    def test_expired_pilot_releases_reserve_and_ordinary_card_can_start(self):
        self.r.store.update(self.current(), state="aborted")
        pilot = self.mesh.tasks[self.a.task_id]
        ordinary = task(996, cat="in_progress")
        self.mesh.tasks[ordinary["id"]] = ordinary
        (self.root / "ordinary-card").write_text(ordinary["id"])
        self.agent.alt = {"qwen": {"binary": self.agent.binary, "args": self.agent.args}}
        self.agent.harness = "claude"
        self.agent.repos = self.configured_repos
        self.agent.inline_env = self.ordinary_env
        self.agent.env_command = [
            sys.executable, "-c",
            "import os, sys\n"
            "if os.environ['MESH_RUNNER_TASK'] == sys.argv[1]:\n"
            "    print('TASK_ENV_HOLD=neurohub_pilot_not_admitted')\n"
            "    sys.exit(76)\n",
            pilot["id"],
        ]
        self.adapter = self.ordinary_adapter
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        self.assertFalse(self.r._start_one(pilot))
        held, = self.r.store.by_state(self.agent.name, ("ready",))
        self.assertEqual((held.task_id, held.turns, held.checkout), (pilot["id"], 0, {}))
        self.assertIn("the card is no longer admitted", held.note)
        self.assertEqual((self.root / "releases").read_text().splitlines(), ["qwen/neurohub/api"])
        self.assertEqual(self.r._starts_paused_until, 0.0)
        self.assertFalse(self.r._start_held)
        self.assertEqual(self.r.start_new(1), 0)
        running, = self.r.store.by_state(self.agent.name, ("running",))
        self.assertEqual((running.task_id, running.harness), (ordinary["id"], "claude"))
        self.assertEqual(len(running.workspaces), 1)

    def test_regular_env_failure_preserves_lane_pause(self):
        self.r.store.update(self.current(), state="aborted")
        self.agent.env_command = [
            sys.executable, "-c",
            "import sys; print('TASK_ENV_HOLD=neurohub_pilot_not_admitted'); sys.exit(3)",
        ]
        self.assertFalse(self.r._start_one(self.mesh.tasks[self.a.task_id]))
        self.assertEqual(self.r.store.by_state(self.agent.name, ("ready",)), [])
        self.assertGreater(self.r._starts_paused_until, time.monotonic())

    def test_paid_admit_cannot_be_used_after_the_task_route_changes(self):
        self.agent.alt = {"qwen": {"binary": self.agent.binary, "args": self.agent.args}}
        self.agent.harness = "codex"
        self.agent.binary = sys.executable
        self.adapter = make_adapter(self.agent)
        self.agent.inline_env = {k: v for k, v in self.agent.inline_env.items() if k.startswith("FIXTURE_")}
        self.agent.env_command = [
            sys.executable, "-c",
            "import pathlib, sys\n"
            "change = pathlib.Path(sys.argv[1]).read_text()\n"
            "if change == 'expired':\n"
            "    print('TASK_ENV_HOLD=neurohub_pilot_not_admitted')\n"
            "    sys.exit(76)\n"
            "if change == 'base':\n"
            "    sys.exit(0)\n"
            "print('MESH_RUNNER_HARNESS=qwen')\n"
            "print('MESH_RUNNER_NEUROHUB_ACCOUNT=qwen/neurohub')\n"
            "print('MESH_RUNNER_NEUROHUB_PILOT=1')\n"
            "print('MESH_RUNNER_NEUROHUB_ROUTE_GENERATION=' + ('1234.6' if change == 'repinned' else '1234.5'))\n",
            str(self.gate_variant),
        ]
        self.r = self.runner(self.mesh)
        self.addCleanup(self.r.store.db.close)
        self.r.refresh_me()
        for change, reason in (("expired", "the card is no longer admitted"),
                               ("base", "the admitted route changed"), ("repinned", "the admitted route changed")):
            with self.subTest(change=change):
                self.gate_variant.write_text(f"switch:{change}")
                self.r._clear_resume_hold(self.a.id)
                self.r._resume_one(self.current())
                held = self.current()
                self.assertEqual((held.state, held.turns, held.checkout), ("ready", 0, {}), held.note)
                self.assertIn(reason, held.note)
                self.assertEqual(held.wake_text, "Exact pending wake.")
                self.assertEqual(self.r._gate_of(held), {})
                self.assertEqual(self.r.procs, {})
        self.assertEqual((self.root / "releases").read_text().splitlines(), ["qwen/neurohub/api"] * 3)
        self.assertEqual(self.r._starts_paused_until, 0.0)
        self.assertFalse(self.mesh.reports)

    def test_actual_provider_observation_and_no_cross_harness_billing(self):
        env = {neurohub.ACCOUNT_VAR: "deepseek/neurohub"}
        self.assertEqual(launch_facts("deepseek", env)["provider"], "deepseek")
        self.assertEqual(launch_facts("grok", env), {})
        for harness in neurohub.PROVIDERS:
            with self.subTest(harness=harness):
                adapter = make_alt_adapter(harness, {"args": ["--model=first"]})
                argv = adapter.start_argv("12345678-1234-1234-1234-123456789abc", self.root, [])
                argv = adapter.with_model(argv, "second")
                self.assertEqual(argv[-2:], ["--model", "second"])
                self.assertEqual(launch_route(harness, argv).harness, harness)
