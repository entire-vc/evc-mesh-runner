import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

from mesh_runner import delivery_resolution, neurohub_recovery, repo_access, single_start, start_gate
from mesh_runner.adapters.neurohub import NeuroHubAdapter
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store


class RecoveryPreflight(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.state = Path(directory.name)
        self.store = Store(self.state / "runner.sqlite")
        self.addCleanup(self.store.db.close)
        self.task = str(uuid4())
        self.project = str(uuid4())
        self.owner = str(uuid4())
        self.intent = str(uuid4())
        self.prior = self.store.create("tester-lane", self.task, "codex")
        self.store.update(self.prior, state="completed", turns=1, session_id="preserved")
        self.store.event(self.prior.id, "fence_published", '{"generation":22,"turn":1}')
        self.other = self.store.create("foreign-lane", self.task, "codex")
        self.store.update(self.other, state="unknown", wait={"delivery": "historical"})
        self.repo = repo_access.identity("gitlab", "git.example.test", "example/plugin")
        self.cfg = SimpleNamespace(state_dir=self.state, host_repositories=[SimpleNamespace(project=self.repo)])
        self.agent = SimpleNamespace(name="tester-lane", api_optin=True, neurohub_work_tasks=True,
                                     start_gate_command=["fake-gate"])
        self.mesh = Mock()
        self.mesh.me.return_value = {"id": self.owner, "repository_access": {
            "revision": 8, "repositories": [self.repo._asdict()],
        }}
        self.mesh.task.return_value = {"id": self.task, "project_id": self.project, "checked_out_by": None,
                                      "assignee_id": str(uuid4()), "status_category": "in_progress"}
        self.mesh.vcs_links_for_checkout.return_value = ([], True)
        self.args = dict(intent_id=self.intent, task_id=self.task, project_id=self.project,
                         repository="example/plugin", previous_attempt=self.prior.id,
                         previous_generation=22)

    def authorize_fixture(self):
        scope = {**self.args, "lane": self.agent.name}
        patcher = patch.object(neurohub_recovery, "AUTHORIZED_SCOPE", neurohub_recovery.scope_digest(scope))
        patcher.start()
        self.addCleanup(patcher.stop)

    def call(self, gate, **overrides):
        with patch.object(neurohub_recovery.subprocess, "run", gate):
            return neurohub_recovery.preflight(self.cfg, self.agent, self.mesh, **{**self.args, **overrides})

    def test_unrelated_task_refused_before_mesh_or_gate(self):
        gate = Mock(return_value=SimpleNamespace(returncode=0, stdout=""))
        with self.assertRaisesRegex(ValueError, "scope"):
            self.call(gate)
        self.mesh.me.assert_not_called()
        gate.assert_not_called()

    def test_existing_history_is_read_without_replay_or_mutation(self):
        self.authorize_fixture()
        prior = self.store.get(self.prior.id)
        unknown = self.store.get(self.other.id)
        events = self.store.events(prior.id)

        def exact_gate(command, **kwargs):
            env = kwargs["env"]
            self.assertEqual(env["MESH_RUNNER_PHASE"], "neurohub-recovery-preflight")
            raw = env["MESH_RUNNER_NEUROHUB_RECOVERY"]
            payload = json.loads(raw)
            self.assertEqual(payload["intent_id"], self.intent)
            self.assertEqual(payload["previous_attempt"], self.prior.id)
            self.assertEqual(payload["previous_generation"], 22)
            self.assertEqual(payload["profile_id"], "deepseek/neurohub/api")
            digest = hashlib.sha256(raw.encode()).hexdigest()
            return SimpleNamespace(returncode=0, stdout=f"RECOVERY_BINDING={digest}\n"
                                   "RES_PROFILE=deepseek/neurohub/api\nRES_HARNESS=deepseek\n")

        gate = Mock(side_effect=exact_gate)
        result = self.call(gate)
        self.assertEqual(result["profile_id"], "deepseek/neurohub/api")
        self.assertEqual(set(result["launch_holds"]), {"assignee_changed", "open_attempt"})
        gate.assert_called_once()
        self.assertEqual(self.store.get(self.prior.id), prior)
        self.assertEqual(self.store.get(self.other.id), unknown)
        self.assertEqual(self.store.events(prior.id), events)
        self.assertIsNone(self.store.mark("_task_start_fence", self.task, "single_start"))

    def test_gate_route_hold_preserves_the_selected_profile(self):
        self.authorize_fixture()

        def held_gate(command, **kwargs):
            digest = neurohub_recovery.digest(kwargs["env"][neurohub_recovery.ENV])
            return SimpleNamespace(returncode=0, stdout=f"RECOVERY_BINDING={digest}\n"
                                   "RES_PROFILE=deepseek/neurohub/api\nRES_HARNESS=deepseek\n"
                                   "RECOVERY_HOLD=recovery_existing_route\n")

        result = self.call(held_gate)
        self.assertEqual(result["profile_id"], neurohub_recovery.PROFILE)
        self.assertIn("recovery_existing_route", result["launch_holds"])

    def test_mismatched_history_fails_before_gate(self):
        self.authorize_fixture()
        gate = Mock()
        with self.assertRaisesRegex(ValueError, "scope"):
            self.call(gate, previous_generation=23)
        gate.assert_not_called()
        with self.assertRaisesRegex(ValueError, "scope"):
            self.call(gate, repository="example/other")
        for field in ("task_id", "project_id", "previous_attempt"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "scope"):
                self.call(gate, **{field: str(uuid4())})
        self.store.event(self.prior.id, "fence_published", '{"generation":23,"turn":2}')
        with self.assertRaisesRegex(ValueError, "historical checkout generation"):
            self.call(gate)
        gate.assert_not_called()

    def test_old_gate_or_changed_profile_cannot_authorize(self):
        self.authorize_fixture()
        for reply in ("", "RES_PROFILE=qwen/neurohub/api\nRES_HARNESS=qwen\n"):
            with self.subTest(reply=reply), self.assertRaisesRegex(ValueError, "gate"):
                self.call(Mock(return_value=SimpleNamespace(returncode=0, stdout=reply)))

    def test_authorized_stopped_unknown_preserves_history_before_a_fresh_claim(self):
        self.store.update(self.other, state="aborted")
        self.prior = self.store.create(self.agent.name, self.task, "codex")
        self.store.event(self.prior.id, "fence_published", '{"generation":22,"turn":1}')
        self.args["previous_attempt"] = self.prior.id
        self.authorize_fixture()
        self.store.update(self.prior, state="unknown",
                          wait={"interactive_prompt_intent": {"kind": "interactive", "result": "UNKNOWN"}},
                          checkout={"generation": 22, "session_id": self.prior.id})
        prior = self.store.get(self.prior.id)
        history_before = self.store.events(prior.id)
        self.mesh.task.return_value.update(assignee_id=self.owner, checked_out_by=None)
        scope, _ = neurohub_recovery._scope(self.cfg, self.agent, self.mesh, **self.args)
        single_start.request(self.store, self.agent.name, self.task, self.intent,
                             "https://mesh.example.test/decision", reason="preserve stopped historical UNKNOWN",
                             apply=True, neurohub=scope)
        with self.assertRaises(single_start.Denied):
            single_start.claim(self.store, self.agent.name, self.task, neurohub_id=self.intent)

        runner = SimpleNamespace(store=self.store, cfg=self.cfg, agent=self.agent, mesh=self.mesh,
                                 _still_ours=lambda task, _: task["assignee_id"] == self.owner)
        with patch.object(neurohub_recovery, "historical_writer_stopped", return_value=False):
            self.assertTrue(neurohub_recovery.preserve_unknown(runner, prior))
        self.assertEqual(self.store.get(prior.id).state, "unknown")
        self.mesh.task.return_value["checked_out_by"] = self.owner
        with patch.object(neurohub_recovery, "historical_writer_stopped", return_value=True):
            self.assertTrue(neurohub_recovery.preserve_unknown(runner, prior))
            self.assertEqual(self.store.get(prior.id).state, "unknown")
            self.mesh.task.return_value["checked_out_by"] = None
            self.assertTrue(neurohub_recovery.preserve_unknown(runner, prior))
        stored = self.store.get(prior.id)
        self.assertEqual(stored.state, "archived-unknown")
        self.assertEqual(stored.wait, prior.wait)
        self.assertEqual(stored.checkout, prior.checkout)
        self.assertIn("Codex delivery pending", delivery_resolution.pending_reason(self.store, self.task))
        self.assertEqual(delivery_resolution.pending_reason(self.store, self.task, lane=self.agent.name), "")
        self.assertEqual(self.store.terminal_with_intent(self.agent.name), [])
        history_after = self.store.events(prior.id)
        self.assertEqual(history_after[:-2], history_before)
        self.assertEqual(history_after[-1][1], "neurohub_unknown_preserved")
        self.assertTrue(single_start.claim(self.store, self.agent.name, self.task, neurohub_id=self.intent))

    def test_writer_stop_proof_respects_a_different_lane_lease(self):
        self.cfg.tmux_binary = "tmux"
        prior = self.store.create(self.agent.name, self.task, "codex")
        self.store.update(prior, state="unknown", session_id=str(uuid4()))
        window = (neurohub_recovery.interactive.session_name(prior.agent), prior.id)
        with patch.object(neurohub_recovery.interactive, "Tmux") as tmux, patch.object(
                neurohub_recovery.delivery_recovery, "_session_process_absent", return_value=True) as absent:
            tmux.return_value.windows_strict.return_value = [window]
            self.assertFalse(neurohub_recovery.historical_writer_stopped(self.cfg, self.store, prior))
            absent.assert_not_called()
            tmux.return_value.windows_strict.return_value = []
            self.assertTrue(neurohub_recovery.historical_writer_stopped(self.cfg, self.store, prior))
            absent.assert_called_once_with(prior.session_id, prior.id)
            self.store.mark("foreign-lane", self.task, "gate", "existing-lease")
            self.assertFalse(neurohub_recovery.historical_writer_stopped(self.cfg, self.store, prior))
            self.assertEqual(self.store.mark("foreign-lane", self.task, "gate")[0], "existing-lease")

    def test_paid_permission_cannot_be_claimed_as_an_ordinary_start_or_reused(self):
        self.authorize_fixture()
        self.store.update(self.other, state="aborted")
        scope, _ = neurohub_recovery._scope(self.cfg, self.agent, self.mesh, **self.args)
        single_start.request(self.store, self.agent.name, self.task, self.intent,
                             "https://mesh.example.test/decision", reason="exact paid recovery",
                             apply=True, neurohub=scope)
        with self.assertRaises(single_start.Denied):
            single_start.claim(self.store, self.agent.name, self.task)
        ticket = single_start.claim(self.store, self.agent.name, self.task, neurohub_id=self.intent)
        self.assertTrue(ticket)
        with self.assertRaises(single_start.Denied):
            single_start.claim(self.store, self.agent.name, self.task, neurohub_id=self.intent)
        self.assertTrue(single_start.hold(self.store, self.agent.name, self.task))
        self.assertTrue(single_start.hold(self.store, "foreign-lane", self.task))

    def scoped_attempt(self, harness):
        self.authorize_fixture()
        self.store.update(self.other, state="aborted")
        scope, _ = neurohub_recovery._scope(self.cfg, self.agent, self.mesh, **self.args)
        single_start.request(self.store, self.agent.name, self.task, self.intent,
                             "https://mesh.example.test/decision", reason="exact paid recovery",
                             apply=True, neurohub=scope)
        ticket = single_start.claim(self.store, self.agent.name, self.task, neurohub_id=self.intent)
        attempt = self.store.create(self.agent.name, self.task, harness)
        single_start.bind(self.store, attempt, ticket)
        return scope, attempt

    def test_scoped_start_requires_deepseek_even_without_ordinary_route_markers(self):
        _, attempt = self.scoped_attempt("codex")
        runner = SimpleNamespace(store=self.store, _routed_harness="codex",
                                 _gate_of=lambda a: {}, _neurohub_admits={})
        self.assertTrue(AgentRunner._neurohub_route_changed(runner, attempt, {}))

    def test_scoped_admit_requires_positive_exact_checkout_receipt(self):
        scope, attempt = self.scoped_attempt("deepseek")
        checkout = {"generation": 23, "request_id": str(uuid4()), "session_id": attempt.id}
        self.store.update(attempt, checkout=checkout)
        reserve = {
            "RECOVERY_BINDING": neurohub_recovery.digest(neurohub_recovery.encode(scope)),
            "RES_BACKEND": "server", "RES_ID": "reservation", "RES_PROFILE": scope["profile_id"],
            "RES_HARNESS": "deepseek", "RES_TASK_ROUTE": scope["profile_id"],
            "RES_TASK_ROUTE_GENERATION": "1234.5",
        }
        admit = {"RES_ADMITTED": "1", "RES_CONSUMED": "1", "RES_GENERATION": "23",
                 "RECOVERY_WRITER": neurohub_recovery.writer_digest(scope, attempt, reserve["RES_ID"])}
        runner = SimpleNamespace(_neurohub_reservation=AgentRunner._neurohub_reservation)

        def accepted(receipt):
            return start_gate.recovery_confirmed(runner, "admit", attempt, scope, reserve, receipt)

        self.assertTrue(accepted(admit))
        self.assertFalse(accepted({**admit, "RES_PROFILE": "qwen/neurohub/api"}))
        self.store.update(attempt, checkout={**checkout, "request_id": str(uuid4())})
        self.assertFalse(accepted(admit))
        self.store.update(attempt, checkout={**checkout, "generation": 22})
        self.assertFalse(accepted({**admit, "RES_GENERATION": "22", "RECOVERY_WRITER": ""}))

    def test_first_pre_post_refusal_can_end_undelivered_attempt(self):
        _, attempt = self.scoped_attempt("deepseek")
        path = self.state / "turn.jsonl"
        refusal = dict(type="diagnostic", stage="transport", code="neurohub_payment_route_changed",
                       status="error", sent=False, calls=0, receipts=0)
        intent = dict(log_path=str(path), token="turn", sha256="input", session_id=attempt.id)
        journal = dict(token="turn", sha256="input", phase="native-exited", returncode=1)
        runner = SimpleNamespace(store=self.store, agent=self.agent, cfg=self.cfg,
                                 adapter_for=lambda _: NeuroHubAdapter("pi", "bridge"),
                                 _neurohub_unsent=AgentRunner._neurohub_unsent,
                                 _headless_start_refused=lambda *args: False)
        for event, status, expected in (
            (refusal, "error", "unsent"),
            ({**refusal, "sent": True, "calls": 1}, "delivery_unknown", "headless-native-delivery-unknown"),
        ):
            path.write_text(json.dumps(event) + "\n" + json.dumps(dict(type="result", status=status)) + "\n")
            with patch("mesh_runner.runner.interactive.read_delivery", return_value=journal):
                verdict, _ = AgentRunner._headless_verdict(runner, attempt, intent)
            self.assertEqual(verdict, expected)
