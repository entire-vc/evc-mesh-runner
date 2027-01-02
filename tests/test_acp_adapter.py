import datetime as dt
import hashlib
import json
import socket
import sys
import tempfile
import unittest
from dataclasses import replace
from functools import partial
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from unittest.mock import patch

from acp_config_fixture import GIT_IDENTITY, load_acp_lane
from fakes import AGENT_ID, FakeGitLab, FakeMesh, mesh_turn, next_turn, task, turn_rows, wait_card
from mesh_runner import acp_deployment, acp_lifecycle, prompt
from mesh_runner.acp_bridge import Config as ACPConfig, rejecting_reviewer, verifier_failed
from mesh_runner import repo_access
from mesh_runner.checkout_scope import acp_gitlab_target
from mesh_runner import host_bridge_admission, lane_write_policy
from mesh_runner.adapters.base import TurnResult
from mesh_runner.config import AgentConfig, ConfigError
from mesh_runner.runner import AgentRunner, make_adapter
from mesh_runner.workspace import RepoSpec, git
from test_ownership_pool_alias import QuietFiles
from test_runner import Bench

SESSION = "b5a24f06-770d-4c48-b860-e3c035501339"
TASK = "10edbf1e-5cc5-45eb-83d6-d188b1798667"
ATTEMPT = "cca86294-42a4-4c06-bc22-a339a01ab5c2"
REVIEWER = "0ea934c5-a0c8-4a2d-a8af-bfa0cf6b94ee"


class ACPPromptTests(unittest.TestCase):
    def test_only_container_paths_are_rendered_for_acp(self):
        source = task(1)
        old, current = "/host/worktrees/slot-1", "/host/worktrees/slot-2"
        preamble = "Read ~/host/fleet/AGENTS.md before touching the checkout."
        self.assertNotIn(preamble, prompt.start_prompt(source, "agent", [current], [], preamble, harness="acp"))
        for render in (
            lambda h: prompt.start_prompt(source, "agent", [current], [], harness=h),
            lambda h: prompt.review_prompt(source, "agent", [current], [], harness=h),
            lambda h: prompt.where_you_stopped_block("a new session", None, "", [],
                                                     [(current, [" M app.py"])], harness=h),
            lambda h: prompt.moved_workspaces_block({old: current}, harness=h),
        ):
            with self.subTest(render=render):
                self.assertIn(current, render("codex"))
                message = render("acp")
                self.assertIn("/tmp/workspace", message)
                self.assertNotIn(current, message)
                self.assertNotIn(old, message)
        self.assertIn(" M app.py", prompt.where_you_stopped_block(
            "a new session", None, "", [], [(current, [" M app.py"])], harness="acp"))
        rule = prompt.harness_rules("acp")
        self.assertIn("cwd=/tmp/workspace", rule)
        self.assertIn("exactly one Mesh turn command", rule)
        self.assertIn("even if a tool fails", rule)
        wake = prompt.ensure_turn_rule("Wake", "acp")
        self.assertIn(rule.strip(), wake)
        self.assertEqual(prompt.ensure_turn_rule(wake, "acp"), wake)


class DeploymentGitLab(FakeGitLab):
    """GitLab API fixture for a merge and its deployment on the target branch."""

    def __init__(self):
        super().__init__()
        self.bridges = {}
        self.merge_base = None

    def pipeline_of_sha(self, project, sha):
        return next((row for target, row in self.pipeline_rows.items()
                     if target.startswith(project + "#") and row["sha"] == sha), None)

    def pipeline_bridges(self, target):
        return self.bridges.get(target, [])

    def project(self, path):
        return path.replace("/", "%2F")

    def get(self, path):
        if not path.startswith("projects/g%2Fapp/repository/merge_base?refs[]="):
            raise AssertionError(path)
        return {"id": self.merge_base}


class ACPDeploymentTests(unittest.TestCase):
    def setUp(self):
        self.gitlab = DeploymentGitLab()
        self.gitlab.base_url = "https://git.example"
        self.publication = SimpleNamespace(project="g/app", branch="main")
        self.commit = "c" * 40
        self.parent = dict(id=72, sha=self.commit, ref="main", status="success")
        self.gitlab.pipeline_rows["g/app#72"] = self.parent

    def instruction(self):
        return acp_deployment.instruction(self.gitlab, self.publication, self.commit)

    def test_downstream_wait_and_success_use_the_deploy_project_and_its_own_sha(self):
        child = dict(id=73, sha="d" * 40, web_url="https://git.example/g/deploy/-/pipelines/73")
        self.gitlab.bridges["g/app#72"] = [dict(id=109, name="deploy", status="running",
                                               downstream_pipeline=child)]
        self.parent["status"] = "running"
        row = dict(id=73, sha=child["sha"], ref="main", status="running")
        self.gitlab.pipeline_rows["g/deploy#73"] = row
        job = dict(id=110, name="verify:spark", status="running")
        self.gitlab.jobs["g/deploy#73"] = [job]
        message = self.instruction()
        args = json.loads(message.split("Call mesh_wait_for with ", 1)[1].rstrip("."))
        self.assertEqual(args, dict(on="pipeline", project_path="g/deploy", pipeline_id=73, until="green",
                                    required_jobs=["verify:spark"], after_sha=child["sha"],
                                    after_pipeline_id=73, after_status="running"))
        row["status"] = job["status"] = self.parent["status"] = "success"
        self.gitlab.bridges["g/app#72"][0]["status"] = "success"
        self.assertIn("verify:spark #110 success", self.instruction())
        self.assertIn("to=done", self.instruction())
        row["sha"] = "f" * 40
        self.assertNotIn("to=done", self.instruction())
        row["sha"] = child["sha"]
        child["web_url"] = "https://other.example/g/deploy/-/pipelines/73"
        self.assertNotIn("to=done", self.instruction())

    def test_superseding_pipeline_must_include_the_merge(self):
        self.parent["status"] = "canceled"
        self.gitlab.newer["g/app#72"] = dict(id=75, sha="e" * 40, ref="main", status="success")
        self.gitlab.jobs["g/app#75"] = [dict(id=112, name="verify:prod-spark-ready", status="success")]
        self.gitlab.merge_base = "b" * 40
        self.assertNotIn("to=done", self.instruction())
        self.gitlab.merge_base = self.commit
        self.assertIn("g/app#75", self.instruction())
        self.assertIn("to=done", self.instruction())

    def test_pipeline_success_alone_is_insufficient(self):
        self.assertNotIn("to=done", self.instruction())
        job = dict(id=108, name="verify:spark", status="failed")
        self.gitlab.jobs["g/app#72"] = [job]
        self.assertIn("verify:spark #108 failed", self.instruction())
        self.assertNotIn("to=done", self.instruction())
        job["status"] = "success"
        self.assertIn("to=done", self.instruction())
        self.parent["ref"] = "feature"
        self.assertNotIn("to=done", self.instruction())

    def test_pipeline_without_a_visible_job_waits_for_the_pipeline_first(self):
        self.parent["status"] = "running"
        message = self.instruction()
        args = json.loads(message.split("Call mesh_wait_for with ", 1)[1].rstrip("."))
        self.assertEqual(args, dict(on="pipeline", project_path="g/app", pipeline_id=72, until="finished"))
        self.gitlab.pipeline_rows.clear()
        self.assertNotIn("to=done", self.instruction())


class ACPNativeReceiptTests(Bench):
    def start_lane(self, status, *, guarded=False, review=None, routed=False):
        # mock: external boundary — stand in for the native evc-cli process and its receipt contract
        binary = self.root / "evc-cli"
        binary.write_text(f"#!{sys.executable}\nfirst = {status!r}\n" + '''\
import json, sys
from pathlib import Path
args = sys.argv[1:]
def arg(name):
    return args[args.index(name) + 1]
turn = int(arg("--acp-turn"))
with Path(__file__).with_name("calls.jsonl").open("a") as out:
    print(json.dumps({"turn": turn, "prompt": sys.stdin.read(), "workdir": arg("--workdir"),
                      "verdict": arg("--routing-verdict") if "--routing-verdict" in args else "",
                      "can_publish": "--acp-gitlab-project" in args}), file=out)
if turn > 1 and first != "passed":
    sys.exit("evc-cli headless: previous ACP turn has no successful receipt")
status = first if turn == 1 else "passed"
print(json.dumps(dict(type="acp_result", version=1, session_id=arg("--acp-session"), turn=turn, status=status)))
sys.exit(0 if status == "passed" else 1)
''')
        binary.chmod(0o700)
        self.agent.harness = "acp"
        self.agent.launch_mode = "headless"
        self.agent.api_optin = True
        self.agent.binary = str(binary)
        self.agent.acp = ACPConfig("docker", "build", "sha256:" + "a" * 64, "sha256:" + "b" * 64,
                                   "neurohub", "https://provider.test", "fixture", "TEST_ACP_KEY",
                                   1.0, 2.0, 2.0, 1.0, 1.0)
        self.cfg.mesh_url = "https://mesh.test"
        if routed:
            policy = self.root / "routing_policy.json"
            policy.write_text(json.dumps({"version": 2, "pricing_version": "fixture", "default": [
                {"model": model, "effort": "medium", "input_usd_per_mtok": 1, "output_usd_per_mtok": 1}
                for model in ("pilot", "frontier")]}))
            self.agent.acp = replace(self.agent.acp, routing_policy_file=str(policy),
                                     routing_reviewer_ids=(REVIEWER,))
        source = task(1, input_revision=7)
        mesh = FakeMesh([source], max_concurrent=1)
        gitlab = None
        if review is not None:
            # Serve a real Git remote while faking the GitLab API.
            origin = self.root / "origin.git"
            published = self.root / "forge" / "g"
            published.mkdir(parents=True)
            (published / "app.git").symlink_to(origin, target_is_directory=True)
            git(origin, "update-server-info")
            server = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=str(published.parent)))
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(thread.join, 5)
            self.addCleanup(server.shutdown)
            gitlab = DeploymentGitLab()
            gitlab.base_url = f"http://127.0.0.1:{server.server_port}"
            self.cfg.gitlab_url = gitlab.base_url
            # mock: external boundary — a merge gate failing before it can call GitLab.
            self.cfg.merge_command = (sys.executable, "-c", "raise FileNotFoundError('glab')")
            self.agent.gitlab_username = "publisher"
            self.agent.acp = replace(self.agent.acp, mesh_checkout_fence=True, gitlab_publish=True)
            project = repo_access.card_identity(gitlab.base_url, "g/app")
            spec = replace(self.agent.repos[0], project=project)
            self.cfg.host_repositories = self.agent.repos = [spec]
            me = mesh.me
            mesh.me = lambda: {**me(), "repository_access": {"revision": 1, "repositories": [project._asdict()]}}
            git(spec.base, "remote", "set-url", spec.remote, f"{gitlab.base_url}/g/app.git")
            # This is a fresh author session with a healthy provider but no automatic merge declaration.
            mr = "g/app!56"
            head = "e" * 40
            gitlab.mr_rows[mr] = {"state": "opened", "sha": head}
            mesh.links = {source["id"]: [{"link_type": "pr", "url": f"{gitlab.base_url}/g/app/-/merge_requests/56"}]}
            for author, verdict, sha in review:
                mesh.add_comment(source["id"], f"Handed over.\n\nVerify: {verdict} @{sha}", author=author)
        self.adapter = make_adapter(self.agent)
        if guarded:
            self.cfg.workspace_pool_root = self.root.resolve() / "worktrees"
        runner = self.runner(mesh, gitlab)
        if guarded:
            root = self.root.resolve()
            state = runner.cfg.state_dir.resolve()
            journal = state / "logs" / self.agent.name
            journal.mkdir(parents=True, exist_ok=True)
            docker = root / "docker"
            docker.write_bytes(b"fixture")
            docker.chmod(0o500)
            sockets = root / "sockets"
            sockets.mkdir()
            colima = sockets / "colima.sock"
            listener = socket.socket(socket.AF_UNIX)
            self.addCleanup(listener.close)
            listener.bind(str(colima))
            colima.chmod(0o600)
            witness = root / "runner.toml"
            witness.touch()
            self.agent.binary = str(binary.resolve())
            self.adapter.binary = self.agent.binary
            runner.cfg.lane_write_boundary = lane_write_policy.BoundarySettings(
                (binary.resolve(), docker, sockets), state / "tmux.sock", sockets / "provenance.sock")
            rules = lane_write_policy.profile([witness, state, binary.resolve(), docker, sockets])
            runner._lane_write_policy = lane_write_policy.LaneWritePolicy(rules, witness)
            pin = {
                "binary": {"path": self.agent.binary, "sha256": hashlib.sha256(binary.read_bytes()).hexdigest()},
                "docker": {"path": str(docker), "sha256": hashlib.sha256(docker.read_bytes()).hexdigest()},
                "colima_socket": str(colima), "journal": str(journal),
                "sidecar_image": self.agent.acp.sidecar_image, "workspace_image": self.agent.acp.workspace_image,
            }
            binding = {"state": str(state), "release": str(root), host_bridge_admission.PROOF: {
                "acp": {self.agent.name: pin}}}
            runner.cfg.guarded_reload = SimpleNamespace(startup_binding=json.dumps(binding))
            # mock: external boundary — root-owned dispatch projection
            dispatch = patch.object(host_bridge_admission, "_verify_dispatch", return_value=binding)
            dispatch.start()
            self.addCleanup(dispatch.stop)
        runner.tick()
        running = runner.store.by_state(self.agent.name, ("running",))
        self.assertEqual(len(running), 1, [(a.state, a.note) for a in runner.store.on_task(source["id"])])
        attempt, = running
        runner.procs[attempt.id].wait(timeout=10)
        self.assertTrue(self.calls.exists(), Path(attempt.log_path).with_suffix(".stderr").read_text())
        return runner, attempt

    def calls_made(self):
        return [json.loads(row) for row in self.calls.read_text().splitlines()]

    def test_acp_ship_handback_launches_with_a_pinned_merge_instruction_and_no_publisher(self):
        head = "e" * 40
        runner, attempt = self.start_lane("passed", review=[
            (REVIEWER, "SHIP", head),
            (REVIEWER, "DO-NOT-SHIP", "f" * 40),
        ])
        call, = self.calls_made()
        self.assertFalse(call["can_publish"])
        self.assertIn(f"`wait_for on=merge project_path=g/app mr_iid=56 after_sha={head}`", call["prompt"])
        self.assertIn("Do not send `until`, `after_status`, or `vcs_link_id`.", call["prompt"])
        self.assertIn("Do not edit, publish, or call finish_task to=review", call["prompt"])
        self.assertEqual(runner.gitlab.get_mr("g/app!56")["state"], "opened")
        self.assertEqual(attempt.turns, 1)

    def test_acp_gate_failure_wake_preserves_ship_without_rearming_merge(self):
        head = "e" * 40
        runner, attempt = self.start_lane("passed", review=[(REVIEWER, "SHIP", head)])
        self.assertTrue(runner._reconcile_interactive_prompt(attempt))
        since = dt.datetime.now(dt.timezone.utc).isoformat()
        runner.store.update(attempt, state="waiting", pid=0, stamp="", wait={
            "kind": "merge", "target": "g/app!56", "merge": {"sha": head},
            "since": since, "started": since,
        })
        waiting = runner.store.get(attempt.id)
        runner._wake_one(waiting)
        gate = runner._merge_jobs[attempt.id]
        gate["thread"].join(timeout=10)
        runner._wake_one(runner.store.get(attempt.id))
        ready = runner.store.get(attempt.id)
        self.assertEqual(ready.state, "ready")
        self.assertIn("the merge gate for MR g/app!56 failed (exit 1)", ready.wake_text)

        runner.resume_ready(1)
        current = runner.store.get(attempt.id)
        self.assertIn(attempt.id, runner.procs, (current.state, current.note))
        runner.procs[attempt.id].wait(timeout=10)
        first, resumed = self.calls_made()
        merge_call = f"`wait_for on=merge project_path=g/app mr_iid=56 after_sha={head}`"
        self.assertIn(merge_call, first["prompt"])
        self.assertEqual(resumed["turn"], 2)
        self.assertFalse(resumed["can_publish"])
        self.assertNotIn("Call `wait_for on=merge", resumed["prompt"])
        self.assertIn("The merge gate failed on this head.", resumed["prompt"])
        self.assertIn("Preserve the reviewed MR and its approved head.", resumed["prompt"])
        self.assertIn("kind:ops", resumed["prompt"])
        self.assertIn("hand_off", resumed["prompt"])

    def test_acp_merge_wake_and_pipeline_wake_use_the_same_verified_deployment(self):
        head, commit = "e" * 40, "c" * 40
        runner, attempt = self.start_lane("passed", review=[(REVIEWER, "SHIP", head)])
        self.assertTrue(runner._reconcile_interactive_prompt(attempt))
        since = dt.datetime.now(dt.timezone.utc).isoformat()
        gitlab = runner.gitlab
        branch = self.agent.repos[0].branch
        gitlab.mr_rows["g/app!56"].update(state="merged", merge_commit_sha=commit,
                                         target_branch=branch, merged_at=since)
        runner.mesh.links[attempt.task_id][0].update(
            id="link-1", task_id=attempt.task_id, provider="gitlab", external_id="56",
            status="merged", metadata={"head_sha": head, "implementation_sha": head, "merged_sha": commit})
        gitlab.pipeline_rows["g/app#72"] = dict(id=72, sha=commit, ref=branch, status="running")
        job = dict(id=108, name="verify:prod-spark-ready", status="created")
        gitlab.jobs["g/app#72"] = [job]
        runner.store.update(attempt, state="waiting", pid=0, stamp="", wait={
            "kind": "merge", "target": "g/app!56", "merge": {"sha": head},
            "since": since, "started": since, "mesh_wait_id": "wait-1",
        })
        runner._wake_one(runner.store.get(attempt.id))
        ready = runner.store.get(attempt.id)
        self.assertEqual(ready.state, "ready", ready.note)
        runner.resume_ready(1)
        self.assertIn(attempt.id, runner.procs)
        runner.procs[attempt.id].wait(timeout=10)
        _, resumed = self.calls_made()
        self.assertFalse(resumed["can_publish"])
        args = json.loads(resumed["prompt"].split("Call mesh_wait_for with ", 1)[1].split(".\n", 1)[0])
        self.assertEqual(args, dict(on="pipeline", project_path="g/app", pipeline_id=72, until="green",
                                    required_jobs=["verify:prod-spark-ready"], after_sha=commit,
                                    after_pipeline_id=72, after_status="running"))
        self.assertNotIn("finish_task result_kind=change to=done", resumed["prompt"])

        current = runner.store.get(attempt.id)
        self.assertTrue(runner._reconcile_interactive_prompt(current))
        row, wait = turn_rows(mesh_turn("wait", **args))
        row.update(task_id=current.task_id, session_id=current.id, turn_id=str(current.turns))
        runner.mesh.outcomes = {current.task_id: [row]}
        runner.mesh.waits = {current.task_id: wait}
        runner.mesh._apply_turn(current.task_id, {"row": row, "wait": wait})
        runner.settle(current)
        parked = runner.store.get(attempt.id)
        self.assertEqual(parked.state, "waiting", parked.wake_text)
        self.assertEqual(parked.wait["post_merge"]["commit"], commit)
        self.assertEqual(parked.wait["ci_change"]["jobs"], ["verify:prod-spark-ready"])
        runner._wake_one(runner.store.get(attempt.id))
        self.assertEqual(runner.store.get(attempt.id).state, "waiting")
        gitlab.pipeline_rows["g/app#72"]["status"] = job["status"] = "success"
        gitlab.pipelines["g/app#72"] = "success"
        runner._wake_one(runner.store.get(attempt.id))
        ready = runner.store.get(attempt.id)
        self.assertEqual(ready.state, "ready", ready.note)
        runner.resume_ready(1)
        self.assertIn(attempt.id, runner.procs, runner.store.get(attempt.id).note)
        runner.procs[attempt.id].wait(timeout=10)
        _, _, verified = self.calls_made()
        self.assertFalse(verified["can_publish"])
        message = verified["prompt"]
        self.assertIn("verify:prod-spark-ready #108 success", message)
        self.assertIn("finish_task result_kind=change to=done", message)
        self.assertIn(head, message)
        self.assertIn(commit, message)
        current = runner.store.get(attempt.id)
        gitlab.mr_rows["g/app!56"]["merge_commit_sha"] = "b" * 40
        blocked = acp_lifecycle.publication_guard(runner, current, acp_gitlab_target(runner, current))
        self.assertTrue(blocked)
        self.assertNotIn("to=done", blocked)
        gitlab.mr_rows["g/app!56"]["merge_commit_sha"] = commit
        row, _ = turn_rows(mesh_turn("finish", to="done", result_kind="change",
                                     evidence=f"SHIP {head}, merged {commit}, g/app#72 verify:prod-spark-ready #108 success"))
        row.update(task_id=current.task_id, session_id=current.id, turn_id=str(current.turns))
        runner.mesh.outcomes[current.task_id].append(row)
        runner.mesh._apply_turn(current.task_id, {"row": row})
        runner.settle(current)
        self.assertEqual(runner.store.get(attempt.id).state, "completed")
        self.assertEqual(runner.cats.category(runner.mesh.task(current.task_id)), "done")

    def test_acp_keeps_publication_after_an_independent_rejection_of_the_same_head(self):
        head = "e" * 40
        self.start_lane("passed", review=[
            (REVIEWER, "SHIP", head),
            (REVIEWER, "DO-NOT-SHIP", head),
            (AGENT_ID, "SHIP", head),
        ])
        call, = self.calls_made()
        self.assertTrue(call["can_publish"])
        self.assertNotIn("Do not edit, publish, or call finish_task to=review", call["prompt"])

    def test_failed_result_settles_without_a_second_native_launch(self):
        runner, attempt = self.start_lane("provider_usage_unavailable")
        runner.tick()
        if proc := runner.procs.get(attempt.id):
            proc.wait(timeout=10)
            runner.tick()
        current = runner.store.get(attempt.id)
        self.assertEqual(current.state, "failed")
        self.assertIn("provider_usage_unavailable", current.note)
        self.assertEqual(current.turns, 1)
        self.assertNotIn("interactive_prompt_intent", current.wait)
        self.assertEqual([call["turn"] for call in self.calls_made()], [1])

    def test_restart_cannot_resume_a_legacy_ready_attempt_without_a_receipt(self):
        self.assert_resume_held("provider_usage_unavailable")

    def test_restart_cannot_resume_a_ready_attempt_with_a_missing_receipt(self):
        self.assert_resume_held("passed", remove_log=True)

    def assert_resume_held(self, status, *, remove_log=False):
        runner, attempt = self.start_lane(status)
        self.assertTrue(runner._reconcile_interactive_prompt(attempt))
        if remove_log:
            Path(attempt.log_path).unlink()
        runner.store.update(attempt, state="ready", pid=0, stamp="", wake_text="pending wake")
        runner = self.runner(runner.mesh)
        runner.tick()
        current = runner.store.get(attempt.id)
        self.assertEqual((current.state, current.session_id, current.turns, current.wake_text),
                         ("ready", attempt.session_id, 1, "pending wake"))
        self.assertIn("ACP resume held: previous turn has no verified session receipt", current.note)
        self.assertNotIn("interactive_prompt_intent", current.wait)
        self.assertEqual([call["turn"] for call in self.calls_made()], [1])

    def test_review_handback_routes_the_first_turn_of_the_new_session(self):
        runner, first = self.start_lane("passed", routed=True)
        mesh = runner.mesh
        runner.gitlab = FakeGitLab()
        runner.gitlab.mr_rows["g/app!56"] = {"state": "opened", "sha": "e" * 40}
        mesh.links = {first.task_id: [{"link_type": "pr", "url": f"{runner.gitlab.base_url}/g/app/-/merge_requests/56"}]}
        mesh.set_category(first.task_id, "review")
        runner.tick()
        self.assertEqual(runner.store.get(first.id).state, "completed")
        mesh.set_category(first.task_id, "in_progress")
        comment = mesh.add_comment(first.task_id,
                                   f"Handed over to {self.agent.name}.\n\nVerify: DO-NOT-SHIP @{'e' * 40}\nP1 fix",
                                   author=REVIEWER)
        comment.update(author_type="agent", metadata={"typed_outcome": {"kind": "handoff", "outcome_id": TASK}})
        mesh.tasks[first.task_id]["updated_at"] = comment["created_at"]
        runner.tick()
        returned, = [a for a in runner.store.on_task(first.task_id) if a.id != first.id]
        self.assertEqual(returned.state, "running", returned.note)
        runner.procs[returned.id].wait(timeout=10)
        self.assertNotEqual(first.session_id, returned.session_id)
        self.assertEqual([(c["turn"], c["verdict"]) for c in self.calls_made()],
                         [(1, ""), (1, "review_failed")])

    def test_three_idle_continuations_stop_before_the_fourth_launch(self):
        self.cfg.daily_next_budget = 100
        self.cfg.max_turns = 12
        runner, attempt = self.start_lane("passed")
        for turn in range(1, 4):
            row, _ = turn_rows(next_turn(f"another check {turn}"))
            row.update(task_id=attempt.task_id, session_id=attempt.id, turn_id=str(turn))
            runner.mesh.outcomes = {attempt.task_id: [row]}
            runner.tick()
            if attempt.id in runner.procs:
                runner.procs[attempt.id].wait(timeout=10)
        self.assertEqual([call["turn"] for call in self.calls_made()], [1, 2, 3])
        self.assertTrue(any("3 consecutive ACP continue_next" in c["body"]
                            for c in runner.mesh.comments(attempt.task_id)))

    def test_idle_streak_survives_restart_but_resets_on_work_or_wait(self):
        runner, first = self.start_lane("passed")
        store = runner.store
        store.outcome(first, "next")
        store.outcome(first, "next")
        store.update(first, state="completed")
        second = store.create(first.agent, first.task_id, "acp")
        store.outcome(second, "next")
        self.assertTrue(store.has_next_streak(first.agent, first.task_id, 3, idle_only=True))
        store.event(second.id, "next_work")
        for _ in range(2):
            store.outcome(second, "next")
        self.assertFalse(store.has_next_streak(first.agent, first.task_id, 3, idle_only=True))
        self.assertTrue(store.has_next_streak(first.agent, first.task_id, 3))
        store.outcome(second, "wait")
        store.outcome(second, "next")
        self.assertFalse(store.has_next_streak(first.agent, first.task_id, 3, idle_only=True))

    def test_review_return_starts_a_new_acp_session_after_a_verified_turn(self):
        runner, first = self.start_lane("passed")
        mesh = runner.mesh
        mesh.set_category(first.task_id, "review")
        runner.tick()
        first = runner.store.get(first.id)
        self.assertEqual(first.state, "completed")
        self.assertTrue(acp_lifecycle.resume_receipt_verified(self.adapter, first))

        mesh.set_category(first.task_id, "in_progress")
        mesh.add_comment(first.task_id, "Please fix the missing check", author="reviewer")
        mesh.tasks[first.task_id]["updated_at"] = "2026-12-29T09:00:00Z"
        runner.tick()
        returned, = [a for a in runner.store.by_state(self.agent.name, ("running", "aborted", "ready"))
                     if a.id != first.id]
        self.assertEqual(returned.state, "running", (returned.note, returned.turns, returned.log_path))
        runner.procs[returned.id].wait(timeout=10)
        self.assertNotEqual(returned.session_id, first.session_id)
        calls = self.calls_made()
        self.assertEqual([call["turn"] for call in calls], [1, 1])
        self.assertIn("Please fix the missing check", calls[-1]["prompt"])
        self.assertIn("ACP starts a new session for each attempt", calls[-1]["prompt"])

    def test_passed_receipt_can_resume_and_both_prompts_use_the_container_path(self):
        runner, attempt = self.start_lane("passed")
        runner.tick()
        runner.procs[attempt.id].wait(timeout=10)
        calls = self.calls_made()
        self.assertEqual([call["turn"] for call in calls], [1, 2])
        for call in calls:
            self.assertEqual(call["workdir"], attempt.workspaces[0])
            self.assertIn("cwd=/tmp/workspace", call["prompt"])
            self.assertNotIn(call["workdir"], call["prompt"])

    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(), "Darwin Seatbelt")
    def test_signed_acp_route_runs_and_resumes_through_the_native_gate(self):
        runner, attempt = self.start_lane("passed", guarded=True)
        runner.tick()
        runner.procs[attempt.id].wait(timeout=10)
        self.assertEqual([call["turn"] for call in self.calls_made()], [1, 2])
        self.assertEqual(runner.store.get(attempt.id).session_id, attempt.session_id)


class ACPBoundaryTests(Bench):
    def test_legacy_gitlab_publication_requires_exact_inventory_and_lease(self):
        source = task(1)
        mesh = FakeMesh([source])
        self.cfg.gitlab_url = "https://forge.example.test"
        self.agent.gitlab_username = "publisher"
        legacy = self.agent.repos[0]
        project = repo_access.card_identity(self.cfg.gitlab_url, "pilot/app")
        canonical = replace(legacy, project=project)
        self.cfg.host_repositories = [canonical]
        runner = self.runner(mesh)
        self.addCleanup(runner.store.db.close)
        runner.refresh_me()
        attempt = runner.store.create(self.agent.name, source["id"], "acp")
        slot = runner.pool.lease(attempt.id, legacy.name)
        runner.store.update(attempt, workspaces=[str(slot)])
        remote = "ssh://git@forge.example.test:2222/pilot/app.git"
        git(legacy.base, "remote", "set-url", legacy.remote, remote)

        self.assertEqual(runner.access.describe(), {"source": "legacy"})
        self.assertEqual(runner.lane_repos, [legacy])
        target = acp_gitlab_target(runner, attempt)
        self.assertIsNotNone(target)
        self.assertEqual((target.host, target.project, target.remote, target.branch, target.username),
                         ("forge.example.test", "pilot/app", legacy.remote, legacy.branch, "publisher"))

        for inventory in ([], [replace(canonical, base=self.root / "other")],
                          [replace(canonical, name="other")], [replace(canonical, branch="other")]):
            with self.subTest(inventory=inventory):
                self.cfg.host_repositories = inventory
                self.assertIsNone(acp_gitlab_target(runner, attempt))
        self.cfg.host_repositories = [canonical]
        git(legacy.base, "remote", "set-url", legacy.remote, remote.replace("pilot/app", "pilot/other"))
        self.assertIsNone(acp_gitlab_target(runner, attempt))
        git(legacy.base, "remote", "set-url", legacy.remote, remote)
        self.assertEqual(acp_gitlab_target(runner, attempt), target)

        denied = {**mesh.me(), repo_access.FIELD: {"revision": 1, "repositories": []}}
        with patch.object(mesh, "me", return_value=denied):
            self.assertIsNone(acp_gitlab_target(runner, attempt))
        self.assertIsNone(acp_gitlab_target(runner, attempt))

    def test_admitted_container_start_and_resume_reach_readiness(self):
        sources = [task(1), task(2)]
        runner = self.runner(FakeMesh(sources))
        self.addCleanup(runner.store.db.close)
        runner.agent.harness = runner._routed_harness = "acp"
        witness = self.root.resolve() / "boundary.json"
        witness.touch()
        runner._lane_write_policy = lane_write_policy.LaneWritePolicy(
            lane_write_policy.profile([witness]), witness)
        pin = {"binary": {"path": "/test/evc-cli", "sha256": "a" * 64}}
        binding = {"lane_write_boundary_host_bridges": {"acp": {runner.agent.name: pin}}}
        runner.cfg.guarded_reload = SimpleNamespace(startup_binding=json.dumps(binding))
        for source, resume in zip(sources, (False, True)):
            with self.subTest(resume=resume):
                attempt = runner.store.create(self.agent.name, source["id"], "acp")
                runner.store.update(attempt, state="ready", session_id=SESSION if resume else "", turns=int(resume))
                with patch.object(runner, "_launch_ready", return_value=False) as readiness:
                    self.assertFalse(runner._spawn(attempt, "prompt", resume, ("ready",), env={}))
                readiness.assert_called_once()
                self.assertFalse(runner.procs)

    def test_boundary_refuses_container_before_native_readiness_or_spawn(self):
        sources = [task(1), task(2)]
        runner = self.runner(FakeMesh(sources))
        self.addCleanup(runner.store.db.close)
        runner.agent.harness = runner._routed_harness = "acp"
        witness = self.root.resolve() / "boundary.json"
        witness.touch()
        runner._lane_write_policy = lane_write_policy.LaneWritePolicy(
            lane_write_policy.profile([witness]), witness)
        for source, resume in zip(sources, (False, True)):
            with self.subTest(resume=resume):
                attempt = runner.store.create(self.agent.name, source["id"], "acp")
                runner.store.update(attempt, state="ready", session_id=SESSION if resume else "", turns=int(resume))
                with patch.object(runner, "_launch_ready", return_value=False) as readiness:
                    self.assertFalse(runner._spawn(attempt, "prompt", resume, ("ready",), env={}))
                readiness.assert_not_called()
                held = runner.store.get(attempt.id)
                self.assertEqual(held.note, "lane-write-boundary-unsupported-route")
                self.assertEqual((held.pid, held.session_id, held.turns),
                                 (0, SESSION if resume else "", int(resume)))
                self.assertFalse(runner.procs)


class ACPWaitSettlement(Bench):
    def test_acp_wall_timeout_ends_the_attempt_without_retrying(self):
        source = task(1)
        runner = self.runner(FakeMesh([source], max_concurrent=1))
        self.addCleanup(runner.store.db.close)
        runner.tick()
        attempt = runner.store.by_state(self.agent.name, ("running",))[0]
        runner.procs[attempt.id].wait(timeout=10)
        runner.store.update(attempt, harness="acp", session_id=SESSION)
        result = TurnResult(session_id=SESSION, finished=True, is_error=True,
                            error="max_wall_minutes", provider_status="max_wall_minutes")
        with patch.object(runner.adapter, "parse_turn", return_value=result):
            runner.settle(attempt)
        settled = runner.store.get(attempt.id)
        self.assertIn(settled.state, ("failed", "completed"))
        self.assertEqual((settled.turns, settled.no_outcome), (1, 0))

    def test_acp_timeout_after_a_durable_wait_does_not_reopen_the_session(self):
        source, target = task(1), task(2)
        mesh = FakeMesh([source, target], max_concurrent=1)
        runner = self.runner(mesh)
        runner.tick()
        attempt = runner.store.by_state(self.agent.name, ("running",))[0]
        runner.procs[attempt.id].wait(timeout=10)
        runner.store.update(attempt, harness="acp", session_id=SESSION)
        row, wait = turn_rows(wait_card(target["id"][:8]))
        row.update(task_id=attempt.task_id, session_id=attempt.id, turn_id=str(attempt.turns))
        wait.update(target_task_id=target["id"])
        mesh.outcomes = {attempt.task_id: [row]}
        mesh.waits = {attempt.task_id: wait}
        result = TurnResult(session_id=SESSION, finished=True, is_error=True,
                            error="max_wall_minutes", provider_status="max_wall_minutes")
        with patch.object(runner.adapter, "parse_turn", return_value=result):
            runner.settle(attempt)
        settled = runner.store.get(attempt.id)
        self.assertIn(settled.state, ("failed", "completed"))
        self.assertEqual((settled.turns, settled.no_outcome), (1, 0))
        self.assertEqual(mesh.resolved[0][:3], (attempt.task_id, wait["id"], "cancelled"))

    def test_aggregate_mr_failure_checks_the_exact_pipeline_jobs(self):
        source = task(1)
        mesh = FakeMesh([source])
        gitlab = FakeGitLab()
        head = "a" * 40
        pipeline = {"sha": head, "id": 80, "status": "failed"}
        gitlab.mr_rows["g/app!8"] = {"state": "opened", "sha": head, "head_pipeline": pipeline}
        gitlab.jobs["g/app#80"] = [{"name": "verify:app", "id": 81, "status": "failed",
                                    "failure_reason": "script_failure"}]
        mesh.links = {source["id"]: [{"url": "https://git.example/g/app/-/merge_requests/8"}]}
        runner = self.runner(mesh, gitlab)
        runner.refresh_me()
        runner.agent.acp = load_acp_lane(pilot_files=True).acp
        attempt = runner.store.create(self.agent.name, source["id"], "acp")
        since = dt.datetime.now(dt.timezone.utc).isoformat()
        wait = {"kind": "mr", "target": "g/app!8", "since": since, "started": since,
                "mr_state": {"predicate": "merged", "state": "opened", "sha": head}}
        runner.store.update(attempt, state="waiting", wait=wait, turns=1)
        runner._wake_one(attempt)
        current = runner.store.get(attempt.id)
        self.assertEqual(current.state, "ready")
        self.assertEqual(current.wait.get("acp_routing_verdict"),
                         {"turn": 2, "job": "verify:app", "target": "g/app!8", "sha": head})

    def test_pipeline_failure_requires_the_linked_mrs_current_pipeline(self):
        source = task(1)
        mesh = FakeMesh([source])
        gitlab = FakeGitLab()
        head = "a" * 40
        pipeline = {"sha": head, "id": 80, "status": "failed"}
        mr = {"state": "opened", "sha": head, "head_pipeline": pipeline}
        gitlab.mr_rows["g/app!8"] = mr
        mesh.links = {source["id"]: [{"url": "https://git.example/g/app/-/merge_requests/8"}]}
        runner = self.runner(mesh, gitlab)
        runner.refresh_me()
        runner.agent.acp = load_acp_lane(pilot_files=True).acp
        attempt = runner.store.create(self.agent.name, source["id"], "acp")
        wait = {"kind": "pipeline", "target": "g/app#80"}
        runner.store.update(attempt, wait=wait, turns=1)
        result = {"row": {}, "pipeline": pipeline, "jobs": [
            {"id": 81, "name": "verify:app", "status": "failed", "failure_reason": "script_failure"}]}
        acp_lifecycle.record_verifier_failure(runner, attempt, wait, result)
        self.assertEqual(acp_lifecycle.current_routing_head(runner, attempt), ("g/app!8", head))
        mr["head_pipeline"] = dict(pipeline, id=82)
        self.assertIsNone(acp_lifecycle.current_routing_head(runner, attempt))
        del wait["acp_routing_verdict"]
        acp_lifecycle.record_verifier_failure(runner, attempt, wait, result)
        self.assertNotIn("acp_routing_verdict", wait)

    def test_only_a_fresh_reviewer_rejection_on_the_waited_linked_mr_routes_the_next_turn(self):
        cases = ("unsigned", "user", "stale", "wrong-sha", "moved-head", "unlinked", "quoted", "superseded", "valid")
        for number, case in enumerate(cases, 1):
            with self.subTest(case=case):
                source = task(number)
                mesh = FakeMesh([source])
                head, old = "a" * 40, "b" * 40
                mr = {"state": "opened", "sha": old if case == "moved-head" else head}
                gitlab = SimpleNamespace(base_url="https://git.test", get_mr=lambda _: mr)
                if case != "unlinked":
                    mesh.links = {source["id"]: [{"url": "https://git.test/g/app/-/merge_requests/8"}]}
                self.cfg.comment_wake = "addressed"
                runner = self.runner(mesh, gitlab)
                runner.refresh_me()
                runner.agent.acp = load_acp_lane(pilot_files=True, reviewers=json.dumps([REVIEWER]),
                                                 verifier_job='""').acp
                attempt = runner.store.create(self.agent.name, source["id"], "acp")
                now = dt.datetime.now(dt.timezone.utc)
                since = (now - dt.timedelta(seconds=10)).isoformat()
                wait = {"kind": "mr", "target": "g/app!8", "since": since, "started": since,
                        "mr_state": {"predicate": "merged", "state": "opened", "sha": head}}
                runner.store.update(attempt, state="waiting", wait=wait, turns=1)
                sha = old if case == "wrong-sha" else head
                at = now - dt.timedelta(seconds=20 if case == "stale" else 3)
                prefix = "> " if case == "quoted" else ""
                comment = mesh.add_comment(source["id"], f"{prefix}Verify: DO-NOT-SHIP @{sha}",
                                           author=TASK if case == "unsigned" else REVIEWER, at=at)
                comment["author_type"] = "user" if case == "user" else "agent"
                if case == "superseded":
                    ship = mesh.add_comment(source["id"], f"Verify: SHIP @{head}",
                                            author=REVIEWER, at=now - dt.timedelta(seconds=1))
                    ship["author_type"] = "agent"
                runner._wake_one(attempt)
                current = runner.store.get(attempt.id)
                verdict = current.wait.get("acp_routing_verdict")
                if case == "valid":
                    self.assertEqual(current.state, "ready")
                    self.assertEqual(verdict, {"turn": 2, "reviewer": REVIEWER,
                                               "target": "g/app!8", "sha": head})
                    self.assertEqual(acp_lifecycle.current_routing_head(runner, current), ("g/app!8", head))
                    mr["sha"] = old
                    self.assertIsNone(acp_lifecycle.current_routing_head(runner, current))
                    mr["sha"] = head
                    mesh.links = {}
                    self.assertIsNone(acp_lifecycle.current_routing_head(runner, current))
                else:
                    self.assertIsNone(verdict)

    def test_ingest_failure_cannot_discard_the_current_turn_wait(self):
        source, target = task(1), task(2)
        mesh = FakeMesh([source, target], max_concurrent=1)
        runner = self.runner(mesh)
        self.addCleanup(runner.store.db.close)
        runner.tick()
        attempt = runner.store.by_state(self.agent.name, ("running",))[0]
        runner.procs[attempt.id].wait(timeout=10)
        runner.store.update(attempt, harness="acp", session_id=SESSION)
        row, wait = turn_rows(wait_card(target["id"][:8]))
        row.update(task_id=attempt.task_id, session_id=attempt.id, turn_id=str(attempt.turns))
        wait.update(target_task_id=target["id"])
        mesh.outcomes = {attempt.task_id: [row]}
        mesh.waits = {attempt.task_id: wait}
        result = TurnResult(session_id=SESSION, finished=True, is_error=True,
                            error="telemetry_failed", provider_status="telemetry_failed")
        with patch.object(runner.adapter, "parse_turn", return_value=result):
            runner.settle(attempt)
        settled = runner.store.get(attempt.id)
        self.assertEqual((settled.state, settled.session_id, settled.no_outcome), ("waiting", SESSION, 0))
        self.assertEqual(settled.wait["target"], target["id"][:8])


class ACPConfigTests(unittest.TestCase):
    def test_wrapped_verdict_requires_a_typed_handoff_to_the_author(self):
        head = "e" * 40
        handoff = {"author_type": "agent", "author_id": REVIEWER, "created_at": "2026-01-02T00:00:00Z",
                   "metadata": {"typed_outcome": {"kind": "handoff", "outcome_id": TASK}},
                   "body": f"Handed over to Builder.\n\nVerify: DO-NOT-SHIP @{head}"}
        since = "2026-01-01T00:00:00Z"
        self.assertEqual(rejecting_reviewer((REVIEWER,), [handoff], since, head, "builder"), REVIEWER)
        self.assertFalse(rejecting_reviewer((REVIEWER,), [handoff], since, head, "other"))
        self.assertFalse(rejecting_reviewer((REVIEWER,), [dict(handoff, metadata={})], since, head, "builder"))
        ship = dict(handoff, body=f"Verify: SHIP @{head}")
        self.assertFalse(rejecting_reviewer((REVIEWER,), [ship, handoff], since, head, "builder"))

    def test_verifier_job_names_are_exact_and_distinct(self):
        load_acp_lane(pilot_files=True, verifier_job='"test:backend 1/3"')
        for value in ([""], [" "], [" test"], ["test "], ["a\tb"], ["a\nb"], ["a*"], ["a", "a"],
                      ["a", 1], ["a" * 129], 123):
            with self.subTest(value=value), self.assertRaisesRegex(ConfigError, "routing_verifier_job"):
                load_acp_lane(pilot_files=True, verifier_job=json.dumps(value))
        with self.assertRaisesRegex(ValueError, "routing_verifier_job"):
            replace(load_acp_lane().acp, routing_verifier_job=("test:backend 1/3",))

    def test_verifier_failure_records_the_matching_job_and_rechecks_it_on_resume(self):
        names = ["frontend:check-test", "test:backend 1/3", "test:backend 2/3", "test:backend 3/3"]
        lane = load_acp_lane(pilot_files=True, verifier_job=json.dumps(names))
        adapter = make_adapter(lane)
        head = ("g/app!8", "a" * 40)
        link = {"url": "https://git.test/g/app/-/merge_requests/8"}
        runner = SimpleNamespace(agent=lane, gitlab=SimpleNamespace(base_url="https://git.test"),
                                 mesh=SimpleNamespace(vcs_links=lambda task_id: [link]))
        attempt = SimpleNamespace(task_id=TASK, turns=1, harness="acp")
        result = {"row": {"state": "opened", "sha": head[1]}, "pipeline": {"sha": head[1]}}
        for name in [*names, "test:backend", "test:backend 1/30", "other"]:
            with self.subTest(job=name):
                attempt.wait = {"kind": "mr", "target": head[0]}
                result["jobs"] = [{"name": "unrelated", "status": "failed", "failure_reason": "script_failure"},
                                  {"name": name, "status": "failed", "failure_reason": "script_failure"}]
                acp_lifecycle.record_verifier_failure(runner, attempt, attempt.wait, result)
                flags = adapter.route_resume_argv([], attempt, head)
                if name in names:
                    self.assertEqual(attempt.wait["acp_routing_verdict"]["job"], name)
                    self.assertEqual(flags, ["--routing-verdict", "verifier_failed"])
                    attempt.wait["acp_routing_verdict"]["job"] = "other"
                    self.assertEqual(adapter.route_resume_argv([], attempt, head), [])
                else:
                    self.assertNotIn("acp_routing_verdict", attempt.wait)
                    self.assertEqual(flags, [])

        result["jobs"] = [dict(result["jobs"][0], name=names[1])] * 2
        acp_lifecycle.record_verifier_failure(runner, attempt, attempt.wait, result)
        self.assertNotIn("acp_routing_verdict", attempt.wait)

    def test_acp_routing_requires_the_configured_verifier_on_the_current_mr_head(self):
        sha = "a" * 40
        job = {"id": 90, "name": "verify:app", "status": "failed", "failure_reason": "script_failure"}
        result = {"row": {"state": "opened", "sha": sha}, "pipeline": {"sha": sha, "id": 80}, "jobs": [job]}
        self.assertTrue(verifier_failed("verify:app", result))
        self.assertFalse(verifier_failed("verify:app", {**result, "jobs": [dict(job, allow_failure=True)]}))
        self.assertFalse(verifier_failed("verify:other", result))
        self.assertFalse(verifier_failed("", result))
        self.assertFalse(verifier_failed("verify:app", {**result, "pipeline": {"sha": "b" * 40, "id": 80}}))
        for reason in ("", "job_execution_timeout", "stuck_or_timeout_failure", "runner_system_failure"):
            with self.subTest(reason=reason):
                self.assertFalse(verifier_failed("verify:app", {**result, "jobs": [dict(job, failure_reason=reason)]}))

    def test_optional_cached_input_rate_reaches_the_cli(self):
        for rate in ("", "0", "0.3", "1.0"):
            with self.subTest(rate=rate):
                setting = f"cached_input_usd_per_mtok = {rate}" if rate else ""
                adapter = make_adapter(load_acp_lane(cached_rate=setting))
                argv = adapter.start_argv(SESSION, Path("/private/profile"), [Path("/private/leased-slot")])
                flag = "--cached-input-usd-per-mtok"
                if rate:
                    self.assertEqual(argv[argv.index(flag) + 1], rate)
                else:
                    self.assertNotIn(flag, argv)
        for rate in ("-0.1", "1.1", "nan", "inf", "true", '"0.3"'):
            with self.subTest(rate=rate), self.assertRaisesRegex(ConfigError, "cached_input_usd_per_mtok"):
                load_acp_lane(cached_rate=f"cached_input_usd_per_mtok = {rate}")

    def test_only_approved_relative_submodule_paths_reach_the_cli(self):
        agent = load_acp_lane(submodules='["design/brandkit", "vendor/ui"]')
        adapter = make_adapter(agent)
        argv = adapter.start_argv(SESSION, Path("/private/profile"), [Path("/private/leased-slot")])
        self.assertEqual([argv[i + 1] for i, flag in enumerate(argv) if flag == "--acp-submodule"],
                         ["design/brandkit", "vendor/ui"])
        for invalid in ('"design/brandkit"', '["../brandkit"]', '["/tmp/brandkit"]',
                        '["design/./brandkit"]', '["design/.git"]', '["ui", "ui"]'):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ConfigError, "ACP"):
                load_acp_lane(submodules=invalid)

    def test_pilot_files_and_supported_providers_reach_the_cli(self):
        for provider in ("anthropic", "openai", "neurohub"):
            with self.subTest(provider=provider):
                adapter = make_adapter(load_acp_lane(provider=provider, pilot_files=True))
                argv = adapter.start_argv(SESSION, Path("/private/profile"), [Path("/private/leased-slot")])
                self.assertEqual(argv[argv.index("--provider") + 1], provider)
                for flag, name in (("--routing-policy", "routing_policy.json"), ("--skill-file", "SKILL.md")):
                    path = Path(argv[argv.index(flag) + 1])
                    self.assertTrue(path.is_absolute())
                    self.assertEqual(path.name, name)

    def test_refuses_host_write_and_unverified_modes_before_creating_an_adapter(self):
        for kwargs in ({"backend": "host"}, {"mode": "workspace-write"}, {"launch": "interactive"},
                       {"extra": 'chat = { command = "opencode acp" }'},
                       {"extra": 'args = ["--backend", "host"]'}, {"harness": "codex"}):
            with self.subTest(**kwargs), self.assertRaisesRegex(ConfigError, "ACP"):
                load_acp_lane(**kwargs)

    def test_direct_adapter_construction_cannot_bypass_config_gate(self):
        agent = AgentConfig("ACP lane", "", "acp", Path("/private/lane"), [])
        with self.assertRaisesRegex(ValueError, "ACP"):
            make_adapter(agent)

    def test_container_pair_has_typed_adapter(self):
        adapter = make_adapter(load_acp_lane())
        self.assertEqual(adapter.name, "acp")
        self.assertTrue(adapter.session_id_known_upfront)
        slot = Path("/private/leased-slot")
        argv = adapter.start_argv(SESSION, Path("/private/profile"), [slot])
        self.assertEqual(argv[:8], ["/opt/evc/evc-cli", "headless", "--harness", "acp",
                                    "--workdir", str(slot), "--acp-session", SESSION])
        self.assertEqual(adapter.resume_argv(SESSION, Path("/private/profile"), [slot]), argv)
        with self.assertRaises(NotImplementedError):
            adapter.with_slot_confined(argv)

    def test_cli_mcp_binding_comes_from_the_current_attempt(self):
        adapter = make_adapter(load_acp_lane())
        current = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1)
        path = Path("/private/state/attempt.turn2.acp.jsonl")
        flags = adapter.bind_turn(["evc-cli"], path.parent, path, current, "https://mesh.test/")
        self.assertIn("--acp-mesh-task", flags)
        self.assertEqual(flags[flags.index("--acp-mesh-task") + 1], TASK)
        self.assertEqual(flags[flags.index("--acp-mesh-attempt") + 1], ATTEMPT)
        self.assertEqual(flags[flags.index("--acp-mesh-url") + 1], "https://mesh.test/mcp")
        self.assertEqual(flags[flags.index("--acp-turn") + 1], "2")
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            adapter.bind_turn(["evc-cli"], path.parent, path, current, "http://mesh.test/")

    def test_fenced_cli_binding_requires_the_current_host_fence_path(self):
        adapter = make_adapter(load_acp_lane(mesh_fence="true", extra=GIT_IDENTITY))
        current = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1)
        path = Path("/private/state/attempt.turn2.acp.jsonl")
        fence = Path(f"/private/fences/agent/{TASK}.json")
        args = adapter.bind_turn(["evc-cli"], path.parent, path, current, "https://mesh.test/", fence_path=fence)
        self.assertEqual(args[args.index("--acp-checkout-fence-file") + 1], str(fence))
        with self.assertRaisesRegex(ValueError, "checkout fence"):
            adapter.bind_turn(["evc-cli"], path.parent, path, current, "https://mesh.test/")
        with self.assertRaisesRegex(ConfigError, "checkout_fence"):
            load_acp_lane(mesh_fence="true", extra=GIT_IDENTITY, checkout_fence="false")

    def test_gitlab_publication_is_bound_to_the_authorized_leased_repository(self):
        with self.assertRaisesRegex(ConfigError, "mesh_checkout_fence"):
            load_acp_lane(gitlab_publish="true")
        agent = load_acp_lane(mesh_fence="true", extra=GIT_IDENTITY, gitlab_publish="true")
        adapter = make_adapter(agent)
        path = Path("/private/state/attempt.turn2.acp.jsonl")
        fence = Path(f"/private/fences/agent/{TASK}.json")
        actual = "/private/leased-slot"
        attempt = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1, workspaces=[actual])
        project = repo_access.identity("gitlab", "git.example.test", "pilot/private")
        repo = RepoSpec("private", Path("/private/source"), branch="pilot-target", project=project)
        row = dict(path=actual, pool=f"{agent.name}/private", state="leased", attempt=ATTEMPT)
        runner = SimpleNamespace(agent=agent, cfg=SimpleNamespace(gitlab_url="https://git.example.test"),
                                 pool=SimpleNamespace(rows=lambda: [row]), lane_repos=[repo])

        with patch("mesh_runner.checkout_scope._refresh_access", return_value=True):
            target = acp_gitlab_target(runner, attempt)
            flags = adapter.bind_turn([], path.parent, path, attempt, "https://mesh.test/",
                                      fence_path=fence, gitlab_target=target)
            for flag, value in (("--acp-gitlab-host", project.host), ("--acp-gitlab-project", project.project_path),
                                ("--acp-gitlab-remote", "origin"), ("--acp-gitlab-target-branch", "pilot-target"),
                                ("--acp-gitlab-user", agent.gitlab_username)):
                self.assertEqual(flags[flags.index(flag) + 1], value)
            for field, value in (("attempt", SESSION), ("state", "held"), ("pool", "other/private")):
                with patch.dict(row, {field: value}):
                    self.assertIsNone(acp_gitlab_target(runner, attempt))
            runner.lane_repos = []
            self.assertIsNone(acp_gitlab_target(runner, attempt))
            runner.lane_repos = [repo]
        with patch("mesh_runner.checkout_scope._refresh_access", return_value=False):
            self.assertIsNone(acp_gitlab_target(runner, attempt))
        with self.assertRaisesRegex(ValueError, "GitLab publication"):
            adapter.bind_turn([], path.parent, path, attempt, "https://mesh.test/", fence_path=fence)

    def test_only_the_woken_acp_turn_receives_a_verifier_verdict(self):
        adapter = make_adapter(load_acp_lane(pilot_files=True))
        path = Path("/private/state/attempt.turn2.acp.jsonl")
        current = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1,
                                  wait={"acp_routing_verdict": {"turn": 2, "job": "verify:app",
                                                                "target": "g/app!8", "sha": "a" * 40}})
        self.assertNotIn("--routing-verdict", adapter.route_resume_argv([], current, None))
        head = ("g/app!8", "a" * 40)
        for mismatch in (("g/app!9", head[1]), (head[0], "b" * 40)):
            self.assertNotIn("--routing-verdict", adapter.route_resume_argv([], current, mismatch))
        flags = adapter.route_resume_argv([], current, head)
        self.assertEqual(flags[flags.index("--routing-verdict") + 1], "verifier_failed")
        self.assertNotIn("--routing-verdict", adapter.bind_turn([], path.parent, path, current, "https://mesh.test/"))
        current.turns = 2
        flags = adapter.route_resume_argv([], current, head)
        self.assertNotIn("--routing-verdict", flags)

    def test_only_the_woken_acp_turn_receives_an_approved_review_verdict(self):
        reviewers = json.dumps([REVIEWER])
        adapter = make_adapter(load_acp_lane(pilot_files=True, reviewers=reviewers))
        current = SimpleNamespace(task_id=TASK, id=ATTEMPT, turns=1, wait={})
        for turn, reviewer in ((2, REVIEWER), (1, REVIEWER), (2, TASK)):
            with self.subTest(turn=turn, reviewer=reviewer):
                head = ("g/app!8", "a" * 40)
                current.wait["acp_routing_verdict"] = {"turn": turn, "reviewer": reviewer,
                                                      "target": head[0], "sha": head[1]}
                flags = adapter.route_resume_argv([], current, head)
                if turn == 2 and reviewer == REVIEWER:
                    self.assertEqual(flags[flags.index("--routing-verdict") + 1], "review_failed")
                else:
                    self.assertNotIn("--routing-verdict", flags)
        for kwargs in ({"reviewers": reviewers}, {"pilot_files": True, "reviewers": '["spark-reviewer-*"]'},
                       {"pilot_files": True, "reviewers": json.dumps([REVIEWER, REVIEWER])}):
            with self.subTest(**kwargs), self.assertRaisesRegex(ConfigError, "ACP"):
                load_acp_lane(**kwargs)

    def test_only_the_current_acp_turn_can_park_the_attempt(self):
        created_at = "2026-12-11T00:01:00Z"
        started = dt.datetime(2026, 12, 11, tzinfo=dt.timezone.utc)
        row = dict(id="outcome-1", kind="wait", task_id=TASK, agent_id="agent", wait_id="wait-1",
                   session_id=ATTEMPT, turn_id="2", created_at=created_at)
        wait = dict(id="wait-1", task_id=TASK, agent_id="agent", kind="card",
                    target_task_id="a3fad445-2673-494d-a0b1-ae1189291648")
        attempt = SimpleNamespace(harness="acp", task_id=TASK, task8=TASK[:8], id=ATTEMPT, turns=2)
        mesh = SimpleNamespace(turn_outcomes=lambda _: [row], active_wait=lambda *_: wait)
        runner = SimpleNamespace(mesh=mesh, agent_id="agent", merge_enabled=False,
                                 cfg=SimpleNamespace(shared_result_waits=False),
                                 store=SimpleNamespace(event=lambda *_: None))
        for field in ("task_id", "session_id", "turn_id"):
            for value in ("", "another"):
                with self.subTest(field=field, value=value), patch.dict(row, {field: value}):
                    self.assertIsNone(AgentRunner._typed_outcome(runner, attempt, started))
                    self.assertIsNone(AgentRunner._typed_outcome(runner, attempt, started, prompt_wait=True))
        result, at = AgentRunner._typed_outcome(runner, attempt, started)
        self.assertEqual((result.kind, result.target, at), ("card", wait["target_task_id"][:8], created_at))

    def test_exact_terminal_result_is_required_to_ack_a_start(self):
        adapter = make_adapter(load_acp_lane())
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "turn.acp.jsonl"
            intent = dict(log_path=str(log), token="token", sha256="hash", turn=2, session_id=SESSION)
            journal = dict(token="token", sha256="hash", phase="native-exited", returncode=0)
            runner = SimpleNamespace(cfg=SimpleNamespace(state_dir=log.parent),
                                     agent=SimpleNamespace(name="fixture"), adapter_for=lambda h: adapter)
            attempt = SimpleNamespace(id="attempt", harness="acp")
            terminal = dict(type="acp_result", version=1, session_id=SESSION, turn=2, status="passed",
                            usage=dict(input_tokens=12, cache_read_input_tokens=2, output_tokens=3))
            log.write_text(json.dumps(terminal) + "\n")
            self.assertEqual(adapter.parse(log).usage["input_tokens"], 12)
            self.assertTrue(adapter.session_receipt_verified(log, SESSION, 2))
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 1))
            self.assertFalse(adapter.session_receipt_verified(log, "a" + SESSION[1:], 2))
            log.write_text(json.dumps(dict(terminal, status="telemetry_failed")) + "\n")
            trace = log.with_suffix(".trace.jsonl")
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
            trace.write_text(json.dumps(dict(event="run_finish", status="failed")) + "\n")
            self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
            trace.write_text(json.dumps(dict(event="run_finish", status="passed")) + "\n")
            self.assertTrue(adapter.session_receipt_verified(log, SESSION, 2))
            log.write_text(json.dumps(terminal) + "\n")
            with patch("mesh_runner.interactive.read_delivery", return_value=journal):
                self.assertEqual(AgentRunner._headless_verdict(runner, attempt, intent),
                                 ("completed", "headless.bound-terminal"))
                for rows in ([dict(terminal, turn=1)], [dict(terminal, status="delivery_unknown")],
                             [terminal, terminal], []):
                    with self.subTest(rows=rows):
                        log.write_text("".join(json.dumps(row) + "\n" for row in rows))
                        self.assertFalse(adapter.session_receipt_verified(log, SESSION, 2))
                        self.assertNotEqual(AgentRunner._headless_verdict(runner, attempt, intent)[0], "completed")
