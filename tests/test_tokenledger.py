"""Run with TOKENLEDGER_REPO pointing at the TokenLedger checkout for schema checks."""
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from acp_config_fixture import write_acp_config
from mesh_runner import config, tokenledger, turn_usage
from mesh_runner.adapters.base import TurnResult
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Attempt, Store

BASE = """[runner]
mesh_url = "https://mesh.test"
[[agents]]
name = "Lane"
profile_dir = "/tmp"
harness = "codex"
key_env = "TEST_MESH_KEY"
"""
SECTION = """[tokenledger]
url = "https://ledger.test"
token_env = "TEST_INGEST"
host = "node-1"
"""
TIME = "2026-12-26T14:00:00+00:00"
ID = "09f5b98f-e101-46a9-9eba-402a769f190a"


def attempt(harness="codex"):
    return Attempt(ID, "Lane", ID, harness, "completed", created_at=TIME, updated_at=TIME, turns=2)


def call(cfg, a):
    result = TurnResult(model="gemini-4-neon", session_id="session", final_text="PRIVATE_PROMPT",
                        usage={"input_tokens": 42, "output_tokens": 10, "prompt": "PRIVATE_PROMPT"})
    return tokenledger.call_row(cfg, a, ID, result, {"account_ref": "agy/builder", "started_at": TIME,
                                                      "effort": "high"})


def diagnostic(tmp_path):
    a = attempt()
    a.log_path = str(tmp_path / f"{ID}.turn2.codex.jsonl")
    items = [{"type": "command_execution", "command": "cat PRIVATE_PROMPT", "exit_code": 1}] * 3
    items.append({"type": "file_change", "changes": [{"path": "PRIVATE_PROMPT.py"}]})
    Path(a.log_path).write_text("\n".join(json.dumps({"type": "item.completed", "item": i}) for i in items))
    events = [(TIME, "typed_outcome", "review:PRIVATE_PROMPT"), (TIME, "harness_switch", "PRIVATE_PROMPT")]
    usage = {2: {"model": "gpt-5", "cache_read": 160001, "output": 5, "reasoning": 6}}
    return tokenledger.diagnostic_row(a, ID, events, usage)

class TokenLedgerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tmp_path = Path(directory.name)
        env = patch.dict(os.environ, TEST_MESH_KEY="fixture", TEST_INGEST="secret-fixture")
        env.start()
        self.addCleanup(env.stop)

    def load(self, section=SECTION):
        return config.load(self.tmp_path / "runner.toml", source_raw=(BASE + section).encode()).tokenledger

    def test_opt_in(self):
        assert self.load("") is None
        cfg = self.load()
        assert cfg.send_calls and cfg.send_diagnostics
        assert "secret-fixture" not in repr(cfg)

    def test_bad_config(self):
        for change in (
            "url = 'http://ledger.test'", "url = 'https://x@y.test'", "url = 'https://x?y'",
            "host = 'bad_name'", "host = ''", "token_env = ''", "send_calls = 1",
            "timeout_seconds = inf", "spool_max_rows = 0", "spool_max_bytes = -1",
            "other = true", "token_file = '/tmp/other'",
        ):
            with self.subTest(change=change):
                name = change.split()[0]
                lines = [line for line in SECTION.splitlines() if not line.startswith(name + " ")]
                with self.assertRaisesRegex(config.ConfigError, "tokenledger"):
                    self.load("\n".join(lines + [change]))

    def test_file(self):
        for content in ("raw-token", "OTHER=ignore\nexport TOKENLEDGER_INGEST_TOKEN='raw-token'\n",):
            with self.subTest(content=content):
                path = self.tmp_path / "credential"
                path.write_text(content)
                path.chmod(0o600)
                cfg = self.load(SECTION.replace('token_env = "TEST_INGEST"', f'token_file = "{path}"'))
                assert cfg.credential() == "raw-token"

    def test_disjoint(self):
        for harness, usage, expected in (
            ("codex", dict(cached_input_tokens=40, reasoning_output_tokens=3), (60, 40, 0, 7, 3)),
            ("claude", dict(cache_read_input_tokens=40, cache_creation_input_tokens=9,
                            output_tokens_details={"thinking_tokens": 2}), (100, 40, 9, 8, 2)),
            ("agy", dict(cache_read_input_tokens=40, thinking_tokens=5), (100, 40, 0, 5, 5)),
            ("kimi", dict(cache_read_input_tokens=0), (100, 0, None, 10, None)),
        ):
            with self.subTest(harness=harness, usage=usage, expected=expected):
                buckets = turn_usage.ledger_tokens(harness, dict(input_tokens=100, output_tokens=10, **usage))
                assert tuple(buckets[k] for k in ("input", "cache_read", "cache_creation", "output", "reasoning")) == expected

    def test_keys_and_ban(self):
        cfg = self.load()
        a = attempt("agy")
        row = call(cfg, a)
        assert row["cli"] == "gemini" and row["account"] == "builder"
        assert row["turn"] == 2 and row["effort"] == "high"
        assert row["message_id"] == call(cfg, a)["message_id"]
        a.turns += 1
        assert row["message_id"] != call(cfg, a)["message_id"]
        assert "PRIVATE_PROMPT" not in json.dumps(row)
        assert len(call(self.load(SECTION.replace("node-1", "x" * 128)), a)["message_id"]) <= 200

    def test_account_forbids_at_before_network_and_for_spooled_batches(self):
        cfg = self.load()
        a = attempt("agy")
        result = TurnResult(model="gemini-4-neon", session_id="session",
                            usage={"input_tokens": 42, "output_tokens": 10})
        for ref in ("agy/alice@example.test", "alice@example.test"):
            row = tokenledger.call_row(cfg, a, ID, result, {"account_ref": ref, "started_at": TIME})
            assert row is not None and row["account"] is None

        bad_model = TurnResult(model="alice@example.test", session_id="session",
                               usage={"input_tokens": 10, "output_tokens": 5})
        assert tokenledger.call_row(cfg, a, ID, bad_model, {"started_at": TIME})["model"] == "unknown"
        ok_pin = TurnResult(model="gemini-1.5-pro@002", session_id="session",
                            usage={"input_tokens": 10, "output_tokens": 5})
        assert tokenledger.call_row(cfg, a, ID, ok_pin, {"started_at": TIME})["model"] == "gemini-1.5-pro@002"

        # Pre-spooled calls & diagnostics batches carrying emails in account/model/judge_model are sanitized before network egress.
        spool = tokenledger.Spool(cfg, self.tmp_path)
        spooled_row = call(cfg, a)
        spooled_row["account"] = "alice@example.test"
        spooled_row["model"] = "alice@example.test"
        spool.root.mkdir(mode=0o700, exist_ok=True)
        raw_batch = json.dumps(tokenledger.batch(cfg, "calls", spooled_row), separators=(",", ":")).encode()
        spooled_file = spool.root / f"00000000000000000001-{spool.route}-calls-{ID.replace('-', '')}.json"
        spooled_file.write_bytes(raw_batch)

        spooled_diag = diagnostic(self.tmp_path)
        spooled_diag["model"] = "alice@example.test"
        spooled_diag["judge_model"] = "bob@example.test"
        raw_diag_batch = json.dumps(tokenledger.batch(cfg, "diagnostics", spooled_diag), separators=(",", ":")).encode()
        spooled_diag_file = spool.root / f"00000000000000000002-{spool.route}-diagnostics-{ID.replace('-', '')}.json"
        spooled_diag_file.write_bytes(raw_diag_batch)

        with patch.object(tokenledger.http.client, "HTTPSConnection") as https:
            conn = https.return_value
            conn.getresponse.return_value.status = 200
            spool.drain()
            sent_bodies = [c.args[2] for c in conn.request.call_args_list]
        assert len(sent_bodies) == 2
        for body in sent_bodies:
            assert b"alice@example.test" not in body and b"bob@example.test" not in body and b"@" not in body
        sent_calls = json.loads(sent_bodies[0])["calls"][0]
        assert sent_calls["account"] is None and sent_calls["model"] == "unknown"
        sent_diag = json.loads(sent_bodies[1])["diagnostics"][0]
        assert sent_diag["model"] == "unknown" and sent_diag["judge_model"] is None

        # Spool.put() also strips emails before writing to disk, and direct post() strips before wire egress.
        spool.put("calls", spooled_row)
        written = next(spool.root.glob("*.json")).read_bytes()
        assert b"alice@example.test" not in written
        assert json.loads(written)["calls"][0]["account"] is None
        assert json.loads(written)["calls"][0]["model"] == "unknown"
        with patch.object(tokenledger.http.client, "HTTPSConnection") as https:
            conn = https.return_value
            conn.getresponse.return_value.status = 200
            assert tokenledger.post(cfg, "calls", raw_batch) == 200
            assert tokenledger.post(cfg, "diagnostics", raw_diag_batch) == 200
            direct_calls, direct_diag = [c.args[2] for c in conn.request.call_args_list]
        assert b"alice@example.test" not in direct_calls and json.loads(direct_calls)["calls"][0]["model"] == "unknown"
        assert b"alice@example.test" not in direct_diag and b"bob@example.test" not in direct_diag
        assert json.loads(direct_diag)["diagnostics"][0]["model"] == "unknown"
        assert json.loads(direct_diag)["diagnostics"][0]["judge_model"] is None

    def test_detectors(self):
        row = diagnostic(self.tmp_path)
        assert all(row["flags"].values())
        assert row["flag_values"] == dict(reread_thrashing=3, tool_error_loop=3, blind_no_verify=0,
                                          context_bloat=160001, reasoning_overkill=1.2, harness_friction=1)
        assert "PRIVATE_PROMPT" not in json.dumps(row)

    def test_detector_resets_across_turns(self):
        a = attempt()
        a.log_path = str(self.tmp_path / f"{ID}.turn2.codex.jsonl")
        read = {"type": "command_execution", "command": "/bin/bash -lc 'cat src/file.py'", "exit_code": 1}
        edit = {"type": "file_change", "changes": [{"path": "/repo/src/file.py"}]}
        verify = {"type": "command_execution", "command": "pytest", "exit_code": 1}
        for turn, items in [(1, [read, read, edit]), (2, [read, read, verify])]:
            path = self.tmp_path / f"{ID}.turn{turn}.codex.jsonl"
            path.write_text("\n".join(json.dumps({"type": "item.completed", "item": i}) for i in items))
        usage = {2: {"cache_read": 300000, "cache_peak": 140000, "output": 5, "reasoning": 6}}
        row = tokenledger.diagnostic_row(a, ID, [(TIME, "typed_outcome", "review:ok")], usage)
        assert not any(row["flags"].values())
        assert row["flag_values"]["reread_thrashing"] == 2
        assert row["flag_values"]["tool_error_loop"] == 2
        assert row["flag_values"]["blind_no_verify"] == 1

    def test_parallel_failures_are_one_step(self):
        a = attempt()
        a.log_path = str(self.tmp_path / f"{ID}.turn2.codex.jsonl")
        items = [{"type": "command_execution", "id": str(i), "command": "false", "exit_code": 1}
                 for i in range(3)]
        Path(a.log_path).write_text("\n".join(json.dumps({"type": kind, "item": i})
                                              for kind in ("item.started", "item.completed") for i in items))
        row = tokenledger.diagnostic_row(a, ID, [], {})
        assert row["flag_values"]["tool_error_loop"] == 1
        assert not row["flags"]["tool_error_loop"]

    def test_schema(self):
        for kind, path in (
            ("calls", "service/ingest/schema/ingest-batch.v1.json"),
            ("diagnostics", "ee/ingest/schema/diagnostics-batch.v1.json"),
        ):
            with self.subTest(kind=kind, path=path):
                cfg = self.load()
                row = call(cfg, attempt("agy")) if kind == "calls" else diagnostic(self.tmp_path)
                batch = tokenledger.batch(cfg, kind, row)
                assert set(batch) == {"schema_version", "batch_id", "sent_at", "collector", kind}
                assert batch["schema_version"] == ("1.2" if kind == "calls" else "1.0")
                assert batch["collector"]["version"].endswith("-runner")
                assert "PRIVATE_PROMPT" not in json.dumps(batch)
                root = os.getenv("TOKENLEDGER_REPO")
                if not root:
                    continue
                import jsonschema

                schema = json.loads((Path(root) / path).read_text())
                jsonschema.validate(batch, schema, format_checker=jsonschema.FormatChecker())
                batch[kind][0]["prompt"] = "PRIVATE_PROMPT"
                with self.assertRaises(jsonschema.ValidationError):
                    jsonschema.validate(batch, schema)

    def test_retry_and_drop(self):
        for failure in (TimeoutError(), 500, 422):
            with self.subTest(failure=failure):
                cfg = self.load(SECTION + "spool_max_rows = 1\n")
                spool = tokenledger.Spool(cfg, self.tmp_path)
                spool.put("calls", call(cfg, attempt()))
                with self.assertLogs(tokenledger.log, "WARNING") as logs:
                    spool.put("calls", call(cfg, attempt()))
                    # mock: external boundary — simulate unavailable and rejecting ingest endpoints
                    with patch.object(tokenledger, "post", side_effect=[failure, 200]) as send:
                        spool.drain()
                        tokenledger.Spool(cfg, self.tmp_path).drain()
                        assert send.call_count == (1 if failure == 422 else 2)
                        if send.call_count == 2:
                            assert send.call_args_list[0] == send.call_args_list[1]
                assert "spool_full" in str(logs.output)
                assert ("reason=http" if failure == 422 else "retry") in str(logs.output)
                assert "secret-fixture" not in str(logs.output)

    def test_byte_limit(self):
        cfg = self.load(SECTION + "spool_max_bytes = 1\n")
        spool = tokenledger.Spool(cfg, self.tmp_path)
        with self.assertLogs(tokenledger.log, "WARNING") as logs:
            spool.put("calls", call(cfg, attempt()))
        assert not list(spool.root.iterdir())
        assert "spool_full" in str(logs.output)

    def test_https_request(self):
        for kind, endpoint in (("calls", "batches"), ("diagnostics", "diagnostics")):
            with self.subTest(kind=kind, endpoint=endpoint):
                cfg = self.load(SECTION.replace("ledger.test", "ledger.test:8443/partner/"))
                # mock: external boundary — inspect the actual HTTPS request before it leaves the process
                with patch.object(tokenledger.http.client, "HTTPSConnection") as https:
                    conn = https.return_value
                    conn.getresponse.return_value.status = 202
                    assert tokenledger.post(cfg, kind, b"{}") == 202
                    https.assert_called_once_with("ledger.test", 8443, timeout=3.0)
                    conn.request.assert_called_once_with("POST", f"/partner/api/ingest/v1/{endpoint}", b"{}", {
                        "Authorization": "Bearer secret-fixture", "Content-Type": "application/json",
                    })
                    conn.close.assert_called_once()

    def test_pending_delivery_does_not_block_turn(self):
        cfg = self.load(SECTION + "send_diagnostics = false\n")
        pub = tokenledger.Publisher(cfg, self.tmp_path)
        started, release = threading.Event(), threading.Event()

        def timeout(*args):
            started.set()
            release.wait(3)
            raise TimeoutError("secret-fixture")

        # mock: external boundary — hold the network call open during a second turn
        with patch.object(tokenledger, "post", side_effect=timeout):
            pub.submit("calls", lambda: call(cfg, attempt()))
            try:
                assert started.wait(2)
                pub.submit("calls", lambda: call(cfg, attempt()))
                assert not release.is_set() and pub.worker.is_alive()
            finally:
                release.set()
                pub.worker.join(2)
        with patch.object(tokenledger, "post", return_value=200) as send:
            pub.tick()
            pub.worker.join(2)
        assert send.call_count == 2
        assert all(b"secret-fixture" not in args[2] for args, _ in send.call_args_list)

    def test_agent_records_without_mesh_reports(self):
        for switch, expected in (
            ("", {"calls", "diagnostics"}), ("send_calls = false", {"diagnostics"}),
            ("send_diagnostics = false", {"calls"}),
        ):
            with self.subTest(switch=switch, expected=expected):
                cfg = config.load(self.tmp_path / "runner.toml", source_raw=(BASE + SECTION + switch).encode())
                cfg.state_dir = self.tmp_path
                cfg.session_reports = False
                db = Store(self.tmp_path / "runner.sqlite")
                self.addCleanup(db.close)
                lane = AgentRunner(cfg, cfg.agents[0], db)
                lane.me = {"id": ID}
                a = db.create("Lane", ID, "codex")
                db.update(a, state="running", turns=1)
                result = TurnResult(model="gpt-5", usage={"input_tokens": 40, "output_tokens": 10,
                                                          "cached_input_tokens": 15, "reasoning_output_tokens": 8})
                # mock: external boundary — collect HTTP bodies without an ingest credential
                with patch.object(tokenledger, "post", return_value=200) as send:
                    lane._report_spend(a, result)
                    if lane.tokenledger.worker:
                        lane.tokenledger.worker.join(2)
                    lane.life.to_failed(a, note="checkout lost: PRIVATE_PROMPT")
                    lane.tokenledger.worker.join(2)
                sent = {args[1]: json.loads(args[2])[args[1]][0] for args, _ in send.call_args_list}
                assert set(sent) == expected
                if "calls" in expected:
                    assert sent["calls"]["tokens"]["input"] == 25
                    assert sent["calls"]["agent_id"] == ID
                if "diagnostics" in expected:
                    assert sent["diagnostics"]["flag_values"]["reasoning_overkill"] == 4
                    assert sent["diagnostics"]["abort_reason_code"] == "checkout_lost"
                assert "PRIVATE_PROMPT" not in json.dumps(sent)

    def acp_turn(self, settings=""):
        path = write_acp_config(self.tmp_path)
        cfg = config.load(path, source_raw=(path.read_text() + SECTION + settings).encode())
        cfg.session_reports = False
        db = Store(self.tmp_path / "runner.sqlite")
        self.addCleanup(db.close)
        lane = AgentRunner(cfg, cfg.agents[0], db)
        lane.me = {"id": ID}
        a = db.create(lane.agent.name, ID, "acp")
        log = self.tmp_path / f"{a.id}.turn2.acp.jsonl"
        db.update(a, state="running", turns=2, session_id=ID, log_path=str(log))
        db.mark(a.agent, a.task_id, "turn_launch", json.dumps(
            dict(attempt=a.id, turn=a.turns, started_at=TIME)))
        terminal = dict(type="acp_result", version=1, session_id=ID, turn=2, status="passed",
                        usage=dict(input_tokens=60, cache_read_input_tokens=40, output_tokens=10,
                                   reasoning_tokens=3, prompt="PRIVATE_PROMPT"))
        log.write_text(json.dumps(terminal) + "\n")
        envelope = dict(schema_version="2.0", run_id="run-2", suite_id="evc-headless",
                        config=dict(harness="acp", model="routed-model", effort="high"),
                        accounting=dict(provider_calls=3),
                        usage_raw=dict(input_tokens=100, cached_input_tokens=40, output_tokens=10,
                                       reasoning_tokens=3), secret="secret-fixture")
        return lane, a, log, envelope

    def test_acp_turn_reaches_ingest(self):
        lane, a, log, envelope = self.acp_turn()
        log.with_suffix(".eval.json").write_text(json.dumps(envelope))
        # mock: external boundary — capture the final HTTPS request without a live ingest token
        with patch.object(tokenledger.http.client, "HTTPSConnection") as https:
            conn = https.return_value
            conn.getresponse.return_value.status = 200
            lane._report_spend(a, lane.adapter_for("acp").parse(log))
            if lane.tokenledger.worker:
                lane.tokenledger.worker.join(2)
            conn.request.assert_called_once()
            method, endpoint, body, headers = conn.request.call_args.args
            self.assertEqual(headers["Authorization"], "Bearer secret-fixture")
        self.assertEqual((method, endpoint), ("POST", "/api/ingest/v1/batches"))
        self.assertNotIn(b"PRIVATE_PROMPT", body)
        self.assertNotIn(b"secret-fixture", body)
        batch = json.loads(body)
        self.assertEqual(batch["schema_version"], "1.3")
        row, = batch["calls"]
        self.assertEqual((row["cli"], row["model"], row["task_id"], row["turn"]),
                         ("acp", "routed-model", ID, 2))
        self.assertEqual(row["provider_calls"], 3)
        self.assertEqual(row["tokens"], dict(input=60, cache_read=40, output=7, reasoning=3,
                                             cache_creation=None, cache_write_5m=None, cache_write_1h=None))
        self.assertEqual(row["effort"], "high")
        self.assertIsNone(row["account"])
        self.assertEqual(row["session_id"], ID)

    def test_acp_single_call_and_replay(self):
        lane, a, log, envelope = self.acp_turn()
        envelope["accounting"]["provider_calls"] = 1
        log.with_suffix(".eval.json").write_text(json.dumps(envelope))
        # mock: external boundary — collect both deliveries of one settled turn
        with patch.object(tokenledger, "post", return_value=200) as send:
            for _ in range(2):
                lane._report_spend(a, lane.adapter_for("acp").parse(log))
                lane.tokenledger.worker.join(2)
        first, second = [json.loads(args[2]) for args, _ in send.call_args_list]
        self.assertEqual(first["calls"], second["calls"])
        self.assertEqual(first["calls"][0]["ts"], "2026-12-26T14:00:00.000Z")
        self.assertEqual(first["calls"][0]["provider_calls"], 1)

    def test_acp_ingest_schema(self):
        root = os.getenv("TOKENLEDGER_REPO")
        if not root:
            self.skipTest("TOKENLEDGER_REPO is unset")
        schema = json.loads((Path(root) / "service/ingest/schema/ingest-batch.v1.json").read_text())
        if "1.3" not in schema["properties"]["schema_version"]["enum"]:
            self.skipTest("TokenLedger checkout predates ingest 1.3")
        import jsonschema

        lane, a, log, envelope = self.acp_turn()
        log.with_suffix(".eval.json").write_text(json.dumps(envelope))
        cfg = lane.tokenledger.spool.cfg
        row = tokenledger._acp_call_row(cfg, a, ID, lane.adapter_for("acp").parse(log), {})
        jsonschema.validate(tokenledger.batch(cfg, "calls", row), schema, format_checker=jsonschema.FormatChecker())

    def test_acp_rejects_unbound_or_invalid_usage(self):
        lane, a, log, envelope = self.acp_turn()
        result = lane.adapter_for("acp").parse(log)
        path = log.with_suffix(".eval.json")
        # mock: external boundary — no rejected turn may reach ingest
        with patch.object(tokenledger, "post", return_value=200) as send:
            for section, key, value in (
                ("accounting", "provider_calls", 0), ("accounting", "provider_calls", True),
                ("accounting", "provider_calls", 100_000_001),
                ("config", "model", "private@example.test"), ("config", "harness", "codex"),
                ("usage_raw", "cached_input_tokens", 41), ("usage_raw", "input_tokens", 101),
                ("usage_raw", "output_tokens", 11), ("usage_raw", "reasoning_tokens", 2),
            ):
                with self.subTest(key=key, value=value), patch.dict(envelope[section], {key: value}):
                    path.write_text(json.dumps(envelope))
                    lane._report_spend(a, result)
                    lane.tokenledger.worker.join(2)
                    send.assert_not_called()
            path.write_text(json.dumps(envelope))
            for field, value in (("native_turn", 1), ("session_id", "another-session")):
                with patch.object(result, field, value):
                    lane._report_spend(a, result)
                    lane.tokenledger.worker.join(2)
                    send.assert_not_called()

    def test_acp_respects_send_calls(self):
        lane, a, log, envelope = self.acp_turn(settings="send_calls = false")
        log.with_suffix(".eval.json").write_text(json.dumps(envelope))
        lane._report_spend(a, lane.adapter_for("acp").parse(log))
        self.assertIsNone(lane.tokenledger.worker)
        self.assertFalse(any(kind == "tokenledger_usage" for _, kind, _ in lane.store.events(a.id)))

    def test_stopped_attempt_and_acp(self):
        cfg = config.load(self.tmp_path / "runner.toml", source_raw=(BASE + SECTION).encode())
        cfg.state_dir = self.tmp_path
        db = Store(self.tmp_path / "runner.sqlite")
        self.addCleanup(db.close)
        lane = AgentRunner(cfg, cfg.agents[0], db)
        lane.me = {"id": ID}
        # mock: external boundary — observe attempts that never started a harness
        with patch.object(tokenledger, "post", return_value=200) as send:
            a = db.create("Lane", ID, "agy")
            lane.life.to_aborted(a, note="checkout refused")
            lane.life.to_aborted_notified(a)
            lane.life.to_aborted(db.create("Lane", ID, "acp"))
            lane.tokenledger.worker.join(2)
        assert send.call_count == 1
        row = json.loads(send.call_args.args[2])["diagnostics"][0]
        assert row["cli"] == "gemini" and row["flags"]["harness_friction"]
