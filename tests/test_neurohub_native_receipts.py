"""Native receipts through the real adapter and existing Mesh cache accounting."""
import copy
from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
import tempfile
import unittest
import urllib.error

from mesh_runner.adapters.neurohub import NeuroHubAdapter
from mesh_runner.turn_usage import cache_fields
from mesh_runner.config import AgentConfig, RunnerConfig
from mesh_runner.mesh import MeshClient
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Attempt, Store
from mesh_runner import spend, receipt_spend

ROUTES = ("acp/claude-sonnet-5-5-low", "acp/gemini-4-neon-low")
COUNTERS = ("input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens")
OPERATION = "saved-operation"
EXECUTION = "22222222-2222-4222-8222-222222222222"
ORIGINAL = {"namespace": "sse_completion", "name": "id", "value": "chatcmpl-original"}


def fixture(state="UNKNOWN", route=ROUTES[0]):
    value = dict(schema_version="neurohub-acp-native-usage-receipt/v1",
        receipt_id="11111111-1111-4111-8111-111111111111", execution_id=EXECUTION,
        operation_id=OPERATION, revision=1, state=state, reason="AWAITING_NATIVE_FINAL",
        principal=dict(tenant_id="test-tenant", caller_id="test-caller"),
        request_fingerprint="a" * 64,
        model=dict(requested_route=route, actual_model=None, mapping_version=None),
        correlation=dict(verified=False, provider_execution_id=None,
            provider_session_id=None, provider_turn_id=None, original_ids=[dict(ORIGINAL)]),
        usage=dict.fromkeys(COUNTERS), native=None,
        created_at="2026-12-03T00:00:00Z", updated_at="2026-12-03T00:00:00Z")
    if state == "UNSUPPORTED":
        value["reason"] = "PROVIDER_USAGE_UNSUPPORTED"
    if state == "COMPLETE":
        value.update(reason=None, revision=2, updated_at="2026-12-03T00:01:00Z")
        value["model"].update(actual_model="synthetic-native-model", mapping_version="test/v1")
        value["correlation"].update(verified=True, provider_execution_id="provider-execution")
        value["usage"] = dict(zip(COUNTERS, (20, 5, 2, 3)))
        value["native"] = dict(source_ref="urn:synthetic:final", source_sha256="b" * 64,
            mapping_version="test/v1", final=True, mode="FINAL_CUMULATIVE",
            input_cache_relation="INCLUSIVE", paths={k: "/usage/" + k for k in COUNTERS})
    return value


SESSION = "33333333-3333-4333-8333-333333333333"


def event(relation="INCLUSIVE", route=ROUTES[0]):
    value = fixture("COMPLETE", route)
    model = "claude-sonnet-5-5" if route == ROUTES[0] else "gemini-4-neon"
    value["model"]["actual_model"] = model
    value["native"]["input_cache_relation"] = relation
    usage = dict(value["usage"])
    if relation == "EXCLUSIVE":
        usage["input_tokens"] += usage["cache_read_tokens"] + usage["cache_creation_tokens"]
    return dict(type="model_call", request_id=value["execution_id"], meter="tokens",
        model=model, usage_at=value["created_at"], usage=usage, usage_receipt=value)


class NativeReceipts(unittest.TestCase):
    def parse(self, *calls, raw=None):
        with tempfile.TemporaryDirectory() as home:
            path = Path(home) / "turn.jsonl"
            lines = [json.dumps(dict(type="session", session_id=SESSION))]
            lines += [json.dumps(call) for call in calls]
            if raw is not None:
                lines.append(raw)
            lines.append(json.dumps(dict(type="result", status="ok")))
            path.write_text("\n".join(lines) + "\n")
            return NeuroHubAdapter("pi", "bridge").parse(path)

    def test_native_cache_relations_both_models_and_duplicate_execution(self):
        for route in ROUTES:
            for relation, fresh in (("INCLUSIVE", 15), ("EXCLUSIVE", 20)):
                with self.subTest(route=route, relation=relation):
                    call = event(relation, route)
                    result = self.parse(call, call)
                    self.assertEqual(result.usage, dict(input_tokens=fresh, output_tokens=5,
                        cache_read_input_tokens=3, cache_creation_input_tokens=2))
                    self.assertEqual(cache_fields(result.usage), ({"cache_read": 3, "cache_write": 2}, []))
                    self.assertEqual(result.peak_context, fresh + 5)
                    self.assertEqual(result.model, call["model"])
                    self.assertIsNone(result.cost_usd)
                    self.assertEqual(result.usage_receipts, {call["request_id"]: call})

    def test_invalid_or_unproven_native_event_never_becomes_legacy_usage(self):
        changes = [
            lambda c: c["usage"].update(cache_creation_tokens=0),
            lambda c: c["usage"].update(input_tokens=20.0),
            lambda c: c["usage"].update(cache_read_tokens=None),
            lambda c: c.update(request_id="replacement"),
            lambda c: c.update(usage_at="2026-12-03T00:02:00Z"),
            lambda c: c.update(meter="cost"),
            lambda c: c["usage_receipt"].update(state="UNKNOWN", reason="TIMEOUT"),
            lambda c: c["usage_receipt"]["native"].update(final=False),
            lambda c: c["usage_receipt"]["correlation"].update(verified=False),
            lambda c: c.pop("usage_receipt"),
            lambda c: c["usage_receipt"]["native"].update(mode="UNKNOWN"),
            lambda c: c["usage_receipt"]["native"]["paths"].update(cache_read_tokens=None),
        ]
        for index, change in enumerate(changes):
            with self.subTest(index=index):
                call = event()
                change(call)
                result = self.parse(call)
                self.assertEqual(result.usage, {})
                self.assertEqual(result.model, "")
                self.assertFalse(result.finished)

    def test_two_tool_cycle_executions_keep_separate_receipts_and_peak_context(self):
        first = event()
        second = copy.deepcopy(first)
        second["request_id"] = "44444444-4444-4444-8444-444444444444"
        second["usage_receipt"]["execution_id"] = second["request_id"]
        second["usage_receipt"]["receipt_id"] = "55555555-5555-4555-8555-555555555555"
        second["usage_receipt"]["operation_id"] = "second-operation"
        result = self.parse(first, second, first)
        self.assertEqual(result.usage, dict(input_tokens=30, output_tokens=10,
            cache_read_input_tokens=6, cache_creation_input_tokens=4))
        self.assertEqual(len(result.usage_receipts), 2)
        self.assertEqual(result.peak_context, 20)

    def test_large_legacy_assistant_keeps_existing_delivery_path(self):
        text = "x" * (512 * 1024)
        result = self.parse(raw=json.dumps(dict(type="assistant", text=text)))
        self.assertEqual(result.final_text, text)

    def test_malformed_legacy_request_id_is_rejected_without_crashing(self):
        for request_id in ([], {}, None):
            with self.subTest(request_id=request_id):
                result = self.parse(dict(type="model_call", request_id=request_id,
                    model="qwen4-max", usage={"input_tokens": 20, "output_tokens": 5}))
                self.assertEqual(result.usage, {})

    def test_duplicate_json_keys_cannot_replace_unknown_with_complete(self):
        raw = json.dumps(event()).replace('"state": "COMPLETE"',
            '"state": "UNKNOWN", "state": "COMPLETE"')
        self.assertEqual(self.parse(raw=raw).usage, {})

    def test_conflicting_final_preserves_first_proven_execution(self):
        first = event()
        conflicting = copy.deepcopy(first)
        conflicting["usage"]["output_tokens"] = 99
        conflicting["usage_receipt"]["usage"]["output_tokens"] = 99
        conflicting["usage_receipt"]["revision"] = 3
        result = self.parse(first, conflicting)
        self.assertEqual(result.usage["output_tokens"], 5)
        self.assertEqual(result.usage_receipts[first["request_id"]], first)
        self.assertFalse(result.finished)

    def test_normalized_overflow_is_rejected(self):
        call = event("EXCLUSIVE")
        call["usage_receipt"]["usage"]["input_tokens"] = 2**53 - 1
        call["usage"]["input_tokens"] = 2**53 + 4
        self.assertEqual(self.parse(call).usage, {})

    def test_existing_mesh_report_preserves_total_input_cache_and_selected_account(self):
        for route in ROUTES:
            for relation, total in (("INCLUSIVE", 20), ("EXCLUSIVE", 25)):
                with self.subTest(route=route, relation=relation), tempfile.TemporaryDirectory() as home:
                    root = Path(home)
                    bodies = []

                    def opener(request, timeout=None):
                        # mock: external boundary — Mesh HTTP; retain the encoded report body.
                        bodies.append(json.loads(request.data))
                        return io.BytesIO(b"{}")

                    account = "neurohub/claude" if route == ROUTES[0] else "neurohub/gemini"
                    provider = "anthropic" if route == ROUTES[0] else "google"
                    agent = AgentConfig("builder", "test-key", "pi", root, [])
                    config = RunnerConfig(mesh_url="https://mesh.example", state_dir=root,
                        agents=[agent], spend_report_turn_fields=True)
                    store = Store(root / "state.sqlite")
                    try:
                        attempt = Attempt("a1", "builder", "t1", "pi", "waiting", turns=1)
                        store.mark("builder", "t1", "turn_launch", json.dumps(dict(attempt="a1",
                            turn=1, provider=provider, account_ref=account, billing_mode="api")))
                        runner = AgentRunner(config, agent, store,
                            mesh=MeshClient(config.mesh_url, "test-key", opener=opener))
                        runner._report_spend(attempt, self.parse(event(relation, route)))
                        body = bodies[-1]
                        self.assertEqual((body["tokens_in"], body["tokens_out"]), (total, 5))
                        self.assertEqual((body["cache_read"], body["cache_write"]), (3, 2))
                        self.assertEqual((body["provider"], body["account_ref"]), (provider, account))
                        self.assertNotIn("usage_receipt", body)
                    finally:
                        store.db.close()


class DurableNativeSpend(unittest.TestCase):
    parse = NativeReceipts.parse

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.requests = []
        self.unavailable = False
        self.attempt = Attempt("a1", "builder", "t1", "pi", "waiting", turns=1)

    def opener(self, request, timeout=None):
        # mock: external boundary — Mesh HTTP, including a failed report acknowledgement.
        self.requests.append(request)
        if self.unavailable:
            error = urllib.error.HTTPError(request.full_url, 503, "unavailable", {}, None)
            self.addCleanup(error.close)
            raise error
        return io.BytesIO(b"{}")

    def runner(self, name="builder", keyed=True):
        agent = AgentConfig(name, "test-key", "pi", self.root, [])
        config = RunnerConfig(mesh_url="https://mesh.example", state_dir=self.root,
            agents=[agent], spend_report_turn_fields=True, idempotency_keys=keyed)
        store = Store(self.root / "state.sqlite")
        self.addCleanup(store.db.close)
        mesh = MeshClient(config.mesh_url, "test-key", opener=self.opener)
        mesh.idempotency_keys = keyed
        return AgentRunner(config, agent, store, mesh=mesh)

    def test_execution_is_reported_once_across_restart_attempt_and_agent(self):
        first = self.runner()
        first._report_spend(self.attempt, self.parse(event()))
        restarted = self.runner()
        self.attempt.turns = 2
        restarted._report_spend(self.attempt, self.parse(event()))
        restarted._report_spend(Attempt("a2", "builder", "t2", "pi", "waiting", turns=1), self.parse(event()))
        self.runner("reviewer")._report_spend(
            Attempt("a3", "reviewer", "t3", "pi", "waiting", turns=1), self.parse(event()))
        self.assertEqual(len(self.requests), 1)

    def test_retry_uses_the_original_body_and_key_after_route_change(self):
        first = self.runner()
        first.store.mark("builder", "t1", "turn_launch", json.dumps(dict(attempt="a1", turn=1,
            account_ref="neurohub/claude", provider="anthropic", billing_mode="api",
            started_at="2026-12-03T00:00:00Z")))
        self.unavailable = True
        first._report_spend(self.attempt, self.parse(event()))
        original = self.requests[0]
        self.unavailable = False
        restarted = self.runner()
        self.attempt.turns = 2
        restarted.store.mark("builder", "t1", "turn_launch", json.dumps(dict(attempt="a1", turn=2,
            account_ref="neurohub/gemini", provider="google", billing_mode="api")))
        restarted._report_spend(self.attempt, self.parse(event()))
        final = self.requests[-1]
        self.assertEqual(final.data, original.data)
        self.assertEqual(final.get_header("Idempotency-key"), original.get_header("Idempotency-key"))
        body = json.loads(final.data)
        self.assertEqual(body["account_ref"], "neurohub/claude")
        self.assertEqual(body["turn_id"], "neurohub:tokens:" + EXECUTION)
        self.assertNotIn("started_at", body)
        restarted._report_spend(self.attempt, self.parse(event()))
        self.assertIs(self.requests[-1], final)

    def test_late_final_after_unknown_on_the_same_turn_is_not_lost(self):
        runner = self.runner()
        runner._report_spend(self.attempt, self.parse())
        before = len(self.requests)
        runner._report_spend(self.attempt, self.parse(event()))
        self.assertEqual(len(self.requests), before + 1)
        body = json.loads(self.requests[-1].data)
        self.assertEqual((body["tokens_in"], body["tokens_out"]), (20, 5))
        runner._report_spend(self.attempt, self.parse(event()))
        self.assertEqual(len(self.requests), before + 1)

    def test_a_second_tool_execution_reports_only_its_own_counters(self):
        runner = self.runner()
        first = event()
        second = copy.deepcopy(first)
        second["request_id"] = second["usage_receipt"]["execution_id"] = "44444444-4444-4444-8444-444444444444"
        second["usage_receipt"]["receipt_id"] = "55555555-5555-4555-8555-555555555555"
        second["usage_receipt"]["operation_id"] = "second-operation"
        runner._report_spend(self.attempt, self.parse(first))
        self.attempt.turns = 2
        runner._report_spend(self.attempt, self.parse(first, second))
        bodies = [json.loads(request.data) for request in self.requests]
        self.assertEqual([(b["tokens_in"], b["tokens_out"]) for b in bodies], [(20, 5), (20, 5)])
        self.assertNotEqual(bodies[0]["turn_id"], bodies[1]["turn_id"])

    def test_no_key_rollback_does_not_repeat_an_unacknowledged_write(self):
        runner = self.runner(keyed=False)
        self.unavailable = True
        runner._report_spend(self.attempt, self.parse(event()))
        self.unavailable = False
        self.attempt.turns = 2
        self.runner(keyed=False)._report_spend(self.attempt, self.parse(event()))
        self.assertEqual(len(self.requests), 1)
        self.assertIsNone(self.requests[0].get_header("Idempotency-key"))

    def test_completion_totals_deduplicate_executions_between_logs(self):
        result = spend.attempt_spend([self.parse(), self.parse(event()), self.parse(event())], lambda sid: None)
        self.assertEqual(sum(u.get("output_tokens", 0) for _, u in result), 5)
        self.assertEqual(sum(u.get("cache_creation_input_tokens", 0) for _, u in result), 2)

    def test_mixed_legacy_and_native_receipts_keep_the_existing_usage(self):
        legacy = dict(type="model_call", request_id="legacy-call", model="claude-sonnet-5-5",
            usage=dict(input_tokens=7, output_tokens=4))
        runner = self.runner()
        runner._report_spend(self.attempt, self.parse(event(), legacy))
        bodies = [json.loads(request.data) for request in self.requests]
        self.assertEqual(sum(body["tokens_in"] for body in bodies), 27)
        self.assertEqual(sum(body["tokens_out"] for body in bodies), 9)
        self.assertEqual(len(bodies), 2)

    def test_pending_report_is_retried_without_reappearing_in_the_next_log(self):
        self.unavailable = True
        self.runner()._report_spend(self.attempt, self.parse(event()))
        original = self.requests[0]
        self.unavailable = False
        restarted = self.runner()
        restarted._report_spend(Attempt("a2", "builder", "t2", "pi", "waiting", turns=1), self.parse())
        matching = [r for r in self.requests if r.get_header("Idempotency-key") == original.get_header("Idempotency-key")]
        self.assertEqual(len(matching), 2)
        self.assertEqual(matching[-1].data, original.data)
        self.assertEqual(json.loads(matching[-1].data)["task_id"], "t1")

    def test_concurrent_lanes_pin_one_owner_before_http(self):
        def claim(index):
            store = Store(self.root / "state.sqlite")
            try:
                value = receipt_spend.claim(store, "lane" + str(index), "task", event(), {"index": index})
                return value
            finally:
                store.db.close()

        # Initialize the actual database before racing independent SQLite connections.
        self.runner()
        with ThreadPoolExecutor(max_workers=2) as pool:
            winners = [value for value in pool.map(claim, (1, 2)) if value is not None]
        self.assertEqual(len(winners), 1)

    def test_conflicting_final_cannot_replace_the_pending_original_report(self):
        self.unavailable = True
        self.runner()._report_spend(self.attempt, self.parse(event()))
        original = self.requests[0]
        conflicting = event()
        conflicting["usage"]["output_tokens"] = conflicting["usage_receipt"]["usage"]["output_tokens"] = 99
        conflicting["usage_receipt"]["revision"] = 3
        self.unavailable = False
        self.attempt.turns = 2
        self.runner()._report_spend(self.attempt, self.parse(conflicting))
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self.requests[-1].data, original.data)

    def test_disabling_keys_cannot_resend_a_pending_keyed_report(self):
        self.unavailable = True
        self.runner()._report_spend(self.attempt, self.parse(event()))
        self.unavailable = False
        self.attempt.turns = 2
        self.runner(keyed=False)._report_spend(self.attempt, self.parse(event()))
        self.assertEqual(len(self.requests), 1)

    def test_native_provider_follows_actual_model_instead_of_a_stale_launch_label(self):
        runner = self.runner()
        runner.store.mark("builder", "t1", "turn_launch", json.dumps(dict(attempt="a1", turn=1,
            provider="anthropic", account_ref="neurohub/gemini", billing_mode="api")))
        runner._report_spend(self.attempt, self.parse(event(route=ROUTES[1])))
        body = json.loads(self.requests[0].data)
        self.assertEqual(body["model"], "gemini-4-neon")
        self.assertEqual(body["provider"], "google")

    def test_a_partial_local_outbox_record_does_not_break_other_turn_reports(self):
        runner = self.runner()
        runner.store.add_mark("_neurohub_native_usage", EXECUTION, "tokens", json.dumps(dict(
            version=1, agent="builder", task_id="t1", fingerprint="a" * 64, report={})))
        runner._report_spend(self.attempt, self.parse())
        self.assertEqual(len(self.requests), 1)
        self.assertNotIn("tokens_in", json.loads(self.requests[0].data))

    def test_completion_does_not_present_unknown_native_cost_as_zero(self):
        runner = self.runner()
        directory = runner.log_dir()
        directory.mkdir(parents=True, exist_ok=True)
        call = event()
        call["usage"]["input_tokens"] = call["usage_receipt"]["usage"]["input_tokens"] = 2000
        for turn in (1, 2):
            path = directory / f"a1.turn{turn}.pi.jsonl"
            path.write_text("\n".join(json.dumps(value) for value in (
                dict(type="session", session_id=SESSION), call, dict(type="result", status="ok"))))
        line = runner._completion_line(self.attempt)
        self.assertIn("cost unknown", line)
        self.assertIn("in 2.0k tok", line)
        self.assertNotIn("$0.00", line)
