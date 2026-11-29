"""Per-call context, including native Codex rollouts hidden from exec's JSON stream."""
import json
import tempfile
import unittest
from pathlib import Path

from mesh_runner import interactive, tui_driver
from mesh_runner.adapters.claude import ClaudeAdapter
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.config import ConfigError
import test_agy_context_rotation as fixtures


class Peak(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.log = self.root / "turn.jsonl"

    def write(self, events):
        self.log.write_text("".join(json.dumps(e) + "\n" for e in events))
        return self.log

    def test_claude_peak_includes_both_caches_and_is_not_the_turn_sum(self):
        events = [{"type": "assistant", "message": {"usage": {
            "input_tokens": n - 100_000, "cache_read_input_tokens": 90_000,
            "cache_creation_input_tokens": 10_000}}} for n in (120_000, 180_000, 150_000)]
        events.append({"type": "result", "usage": {"input_tokens": 450_000}})
        result = ClaudeAdapter().parse(self.write(events))
        self.assertEqual(result.peak_context, 180_000)
        self.assertEqual(result.usage["input_tokens"], 450_000)

    def test_claude_interactive_transcript_keeps_per_message_usage(self):
        events = [tui_driver.Driver._claude_record({"type": "assistant", "message": {
            "usage": {"input_tokens": n}}}) for n in (120_000, 180_000, 150_000)]
        wrapped = interactive.wrap(ClaudeAdapter(), "builder", "interactive", self.root, "tmux", 4)
        self.assertEqual(wrapped.parse(self.write(events)).peak_context, 180_000)

    def test_missing_or_bad_usage_is_unknown(self):
        for adapter, events in (
            (ClaudeAdapter(), [{"type": "assistant", "message": {"usage": {
                "input_tokens": None, "cache_read_input_tokens": "bad", "cache_creation_input_tokens": True}}}]),
            (CodexAdapter(), [{"type": "token_usage_record", "payload": {"usage": {"input_tokens": "bad"}}}]),
            (CodexAdapter(), [{"type": "turn.completed", "usage": {"input_tokens": 450_000}}]),
        ):
            with self.subTest(adapter=type(adapter).__name__, events=events):
                self.assertEqual(adapter.parse(self.write(events)).peak_context, 0)

    @staticmethod
    def record(n):
        return {"type": "token_usage_record", "timestamp": "2026-11-28T10:01:00Z", "payload": {
            "usage": {"input_tokens": n, "cached_input_tokens": 100_000}}}

    def test_codex_peak_is_per_call_and_cache_is_already_in_input(self):
        events = [self.record(n) for n in (120_000, 180_000, 150_000)]
        events += [{"type": "event_msg", "payload": {"type": "token_count", "info": {
            "total_token_usage": {"input_tokens": 900_000}}}},
            {"type": "turn.completed", "usage": {"input_tokens": 450_000}}]
        result = CodexAdapter().parse(self.write(events))
        self.assertEqual(result.peak_context, 180_000)
        self.assertEqual(result.usage["input_tokens"], 450_000)

    def test_codex_exec_reads_only_this_turn_from_the_launched_home(self):
        sid = "00000000-0000-4000-8000-000000000001"
        sessions = self.root / "sessions" / "2026" / "11" / "28"
        sessions.mkdir(parents=True)
        rollout = sessions / f"rollout-example-{sid}.jsonl"
        start = {"type": "event_msg", "payload": {"type": "task_started"}}
        old = dict(self.record(400_000), timestamp="2026-11-28T09:00:00Z")
        rollout.write_text("".join(json.dumps(e) + "\n" for e in
                                  [start, old, start, *[self.record(n) for n in (120_000, 180_000, 150_000)]]))
        stream = [{"type": "thread.started", "thread_id": sid},
                  {"type": "turn.completed", "usage": {"input_tokens": 450_000}}]
        adapter = CodexAdapter()
        result = adapter.parse_turn(self.write(stream), {"CODEX_HOME": str(self.root)}, "2026-11-28T10:00:00Z")
        self.assertEqual(result.peak_context, 180_000)
        self.assertEqual(result.usage["input_tokens"], 450_000)
        self.assertEqual(adapter.parse_turn(self.log, {"CODEX_HOME": str(self.root / "other")}).peak_context, 0)
        self.assertEqual(adapter.parse_turn(self.log, {"CODEX_HOME": str(self.root)},
                                           "2026-11-28T11:00:00Z").peak_context, 0)
        wrapped = interactive.wrap(adapter, "builder", "interactive", self.root, "tmux", 4)
        self.assertEqual(wrapped.parse_turn(self.log, {"CODEX_HOME": str(self.root)}).peak_context, 180_000)


class Config(fixtures.Config):
    def test_common_default_explicit_value_and_off(self):
        self.assertEqual(self.load().context_rotate_tokens, 200_000)
        for value in (0, 180_000, 220_000):
            with self.subTest(value=value):
                self.assertEqual(self.load(f"context_rotate_tokens = {value}").context_rotate_tokens, value)

    def test_invalid_common_threshold_is_refused(self):
        for bad in ("250000", "501000", "-1", '"200000"', "true", "200000.0"):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                self.load(f"context_rotate_tokens = {bad}")

    def test_agy_key_remains_independent(self):
        cfg = self.load("context_rotate_tokens = 0\nagy_context_rotate_tokens = 180000")
        self.assertEqual((cfg.context_rotate_tokens, cfg.agy_context_rotate_tokens), (0, 180_000))
