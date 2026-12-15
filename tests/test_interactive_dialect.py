"""Unit tests for ``mesh_runner.adapters.interactive_dialect`` and dialect dispatch."""
from __future__ import annotations

import ast
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from mesh_runner import delivery_recovery, interactive, tui_driver
from mesh_runner.adapters import interactive_dialect as idialect
from mesh_runner.adapters import registry
from mesh_runner.adapters.interactive_dialect import (
    CLAUDE_DIALECT,
    CODEX_DIALECT,
    ClaudeInteractiveDialect,
    CodexInteractiveDialect,
    InteractiveDialect,
    get_interactive_dialect,
)
from mesh_runner.tui_driver import Driver, DriverError


def _codex_rec(kind: str, payload: dict, ts: str = "2026-11-10T10:00:00Z") -> bytes:
    return (json.dumps({"timestamp": ts, "type": kind, "payload": payload}) + "\n").encode()


class DialectLeafAndRegistryTests(unittest.TestCase):
    def test_interactive_dialect_is_pure_stdlib_leaf(self):
        tree = ast.parse(Path(idialect.__file__).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(alias.name.startswith("mesh_runner"), alias.name)
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(node.level, 0, ast.dump(node))
                if node.module:
                    self.assertFalse(node.module.startswith("mesh_runner"), node.module)

    def test_protocol_and_fail_closed_lookup(self):
        self.assertIsInstance(CLAUDE_DIALECT, InteractiveDialect)
        self.assertIsInstance(CODEX_DIALECT, InteractiveDialect)
        self.assertIsInstance(CLAUDE_DIALECT, ClaudeInteractiveDialect)
        self.assertIsInstance(CODEX_DIALECT, CodexInteractiveDialect)
        self.assertIs(get_interactive_dialect("claude"), CLAUDE_DIALECT)
        self.assertIs(get_interactive_dialect("codex"), CODEX_DIALECT)
        self.assertIs(registry.interactive_dialect("claude"), CLAUDE_DIALECT)
        self.assertIs(registry.interactive_dialect("codex"), CODEX_DIALECT)
        for bad in ("kimi", "zcode", "agy", "acp", "deepseek", "unknown", "", None, 42):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    get_interactive_dialect(bad)  # type: ignore[arg-type]
                self.assertIsNone(registry.interactive_dialect(bad))  # type: ignore[arg-type]

    def test_driver_fails_closed_for_unsupported_harness_and_tracks_dynamic_harness(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for bad in ("kimi", "agy", "unknown", ""):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    Driver(bad, "builder", root, interactive.Tmux("tmux"), 1, root, "s", "start", "k", [])
            drv = Driver("codex", "builder", root, interactive.Tmux("tmux"), 1, root, "s", "start", "k", [])
            self.assertIs(drv.dialect, CODEX_DIALECT)
            drv.harness = "claude"
            self.assertIs(drv.dialect, CLAUDE_DIALECT)

    def test_tui_driver_isolated_script_startup_loads_dialect(self):
        # Exercises standalone -I -S execution with empty stdin (clean exit 0, no traceback).
        proc = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                str(Path(tui_driver.__file__).resolve()),
                "--harness",
                "claude",
                "--agent",
                "builder",
                "--state",
                os.devnull,
                "--cwd",
                "/tmp",
                "--key",
                "probe",
                "--",
                "claude",
            ],
            input="",
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stderr, "")


class ArgvAndStartupTests(unittest.TestCase):
    def test_strip_session_argv(self):
        self.assertEqual(
            CLAUDE_DIALECT.strip_session_argv(["claude", "--session-id", "s1", "--model", "opus"]),
            ["claude", "--model", "opus"],
        )
        self.assertEqual(
            CLAUDE_DIALECT.strip_session_argv(["claude", "--resume", "s1", "--add-dir", "/w"]),
            ["claude", "--add-dir", "/w"],
        )
        self.assertEqual(
            CODEX_DIALECT.strip_session_argv(["codex", "-C", "/w", "resume", "t-1", "--model", "gpt"]),
            ["codex", "-C", "/w", "--model", "gpt"],
        )
        # Positional 'resume' is only stripped by Codex, not Claude.
        self.assertEqual(
            CLAUDE_DIALECT.strip_session_argv(["claude", "resume", "t-1"]),
            ["claude", "resume", "t-1"],
        )

    def test_build_harness_argv_writes_claude_settings_and_codex_notify(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = root / "att.settings.json"
            events = root / "att.events.jsonl"
            hook = root / "tui_hook.py"
            guard_calls = 0

            def guard() -> dict:
                nonlocal guard_calls
                guard_calls += 1
                return {"PreToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": "guard"}]}]}

            c_argv = CLAUDE_DIALECT.build_harness_argv(
                ["claude", "--resume", "s1"],
                python="/usr/bin/python3",
                hook_path=hook,
                events_path=events,
                settings_path=settings,
                cwd=root,
                guard_hooks=guard,
            )
            self.assertEqual(guard_calls, 1)
            self.assertEqual(c_argv, ["claude", "--resume", "s1", "--settings", str(settings)])
            cfg = json.loads(settings.read_text())
            self.assertTrue(cfg["skipDangerousModePermissionPrompt"])
            self.assertEqual(
                sorted(cfg["hooks"]),
                ["PreToolUse", "SessionStart", "Stop", "StopFailure", "UserPromptSubmit"],
            )

            x_argv = CODEX_DIALECT.build_harness_argv(
                ["codex", "-C", str(root), "resume", "t-1"],
                python="/usr/bin/python3",
                hook_path=hook,
                events_path=events,
                settings_path=settings,
                cwd=root,
                guard_hooks=lambda: self.fail("codex must not invoke Claude guard_hooks"),
            )
            self.assertEqual(x_argv[0], "codex")
            self.assertIn(f"notify={json.dumps(['/usr/bin/python3', str(hook), str(events)])}", x_argv)
            self.assertIn(f'projects."{root}".trust_level="trusted"', x_argv)
            self.assertIn("check_for_update_on_startup=false", x_argv)
            self.assertEqual(x_argv[-4:], ["-C", str(root), "resume", "t-1"])

    def test_startup_readiness_and_menus(self):
        # Claude readiness comes only from SessionStart events, never from screen text.
        self.assertEqual(CLAUDE_DIALECT.ready_from_events([]), (False, {}))
        self.assertEqual(
            CLAUDE_DIALECT.ready_from_events([{"hook_event_name": "SessionStart", "transcript_path": "/t.jsonl"}]),
            (True, {"transcript": "/t.jsonl"}),
        )
        self.assertEqual(CODEX_DIALECT.ready_from_events([{"hook_event_name": "SessionStart"}]), (False, {}))
        self.assertEqual(CLAUDE_DIALECT.screen_ready_step("› Ask Codex to do anything", None), (False, None))

        # Codex readiness requires CODEX_READY_RE, settled across 2 captures, no TRUST_RE, not starting.
        ready_screen = "› Ask Codex to do anything\n  ? for shortcuts"
        self.assertEqual(CODEX_DIALECT.screen_ready_step(ready_screen, None), (False, ready_screen))
        self.assertEqual(CODEX_DIALECT.screen_ready_step(ready_screen, ready_screen), (True, ready_screen))
        resuming = "Resuming session…\n" + ready_screen
        self.assertTrue(CODEX_DIALECT.is_starting(resuming))
        self.assertFalse(CLAUDE_DIALECT.is_starting(resuming))
        self.assertEqual(CODEX_DIALECT.screen_ready_step(resuming, resuming), (False, None))

        # Update menu is Codex-only and suppressed once ready prompt is visible.
        update_screen = "Update available!\n› 1. Update now\n  2. Skip"
        self.assertFalse(CLAUDE_DIALECT.startup_menu_open(update_screen))
        self.assertTrue(CODEX_DIALECT.startup_menu_open(update_screen))
        self.assertFalse(CODEX_DIALECT.startup_menu_open(update_screen + "\n" + ready_screen))
        # Trust question + shortcuts still counts as an open menu.
        trust_with_shortcuts = "Do you trust the files in this folder?\n? for shortcuts"
        self.assertTrue(CODEX_DIALECT.startup_menu_open(trust_with_shortcuts))
        self.assertEqual(CODEX_DIALECT.screen_ready_step(trust_with_shortcuts, trust_with_shortcuts), (False, trust_with_shortcuts))

        # Queued first input and post-start ready check are Codex-specific.
        self.assertTrue(CODEX_DIALECT.needs_post_start_ready_check("start", False))
        self.assertFalse(CODEX_DIALECT.needs_post_start_ready_check("start", True))
        self.assertFalse(CODEX_DIALECT.needs_post_start_ready_check("resume", False))
        self.assertFalse(CLAUDE_DIALECT.needs_post_start_ready_check("start", False))

        queued_screen = "  shift + ← edit last queued message\n› Ask Codex to do anything"
        self.assertTrue(CODEX_DIALECT.queued_first_input(queued_screen))
        self.assertFalse(CLAUDE_DIALECT.queued_first_input(queued_screen))
        self.assertFalse(CODEX_DIALECT.queued_first_input(queued_screen + "\n" + "\n".join(f"line {i}" for i in range(10))))


class TranscriptAndRolloutParsingTests(unittest.TestCase):
    def test_claude_continuations_and_turn_command_and_usage(self):
        events = [
            {"hook_event_name": "UserPromptSubmit", "prompt_id": "old", "prompt": "<task-notification>old</task-notification>"},
            {"hook_event_name": "UserPromptSubmit", "prompt_id": "p1", "prompt": "our task"},
            {"hook_event_name": "UserPromptSubmit", "prompt_id": "p2", "prompt": "<task-notification>done</task-notification>"},
            {"hook_event_name": "UserPromptSubmit", "prompt_id": "p3", "prompt": "unrelated"},
        ]
        self.assertEqual(CLAUDE_DIALECT.continuations(events, "p1"), {"p2"})
        self.assertEqual(CLAUDE_DIALECT.continuations(events, ""), set())

        # Refused turn command does not satisfy turn_command_called; succeeded one does.
        refused_entries = [
            {"message": {"content": [{"type": "tool_use", "id": "t1", "name": "mcp__evc-mesh__wait_for"}]}},
            {"message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "is_error": True}]}},
        ]
        self.assertFalse(CLAUDE_DIALECT.turn_command_called(refused_entries))
        ok_entries = refused_entries + [
            {"message": {"content": [{"type": "tool_use", "id": "t2", "name": "mcp__evc-mesh__finish_task"}]}},
            {"message": {"content": [{"type": "tool_result", "tool_use_id": "t2", "is_error": False}]}},
        ]
        self.assertTrue(CLAUDE_DIALECT.turn_command_called(ok_entries))

        # Usage deduplication by message id + 5m/1h cache split + unknown propagation.
        entries = [
            {
                "type": "assistant",
                "message": {
                    "id": "m1",
                    "model": "claude-opus",
                    "usage": {
                        "input_tokens": 10,
                        "output_tokens": 4,
                        "cache_creation": {"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 3},
                    },
                },
            },
            {
                "type": "assistant",
                "message": {
                    "id": "m1",
                    "model": "claude-opus",
                    "usage": {
                        "input_tokens": 10,
                        "output_tokens": 6,
                        "cache_creation": {"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 3},
                    },
                },
            },
        ]
        model, total, error = CLAUDE_DIALECT.aggregate_usage(entries)
        self.assertEqual(model, "claude-opus")
        self.assertEqual(error, "")
        self.assertEqual(total["input_tokens"], 10)
        self.assertEqual(total["output_tokens"], 6)
        self.assertEqual(total["cache_creation"], {"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 3})

    def test_codex_rollout_scan_and_usage_and_prompt_start(self):
        lines = [
            _codex_rec("event_msg", {"type": "task_started", "turn_id": "t1"}),
            _codex_rec("response_item", {"type": "local_shell_call", "call_id": "c1"}),
            _codex_rec("response_item", {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "step 1"}]}),
            _codex_rec("event_msg", {"type": "task_complete", "last_agent_message": "step 1"}),
        ]
        tools, texts, empties = [], [], []
        scan = CODEX_DIALECT.scan_reply_lines(
            lines,
            reply_fn=CODEX_DIALECT.is_reply_line,
            turn_id="",
            prev_replied=False,
            on_tool=tools.append,
            on_text=texts.append,
            on_empty_message=lambda: empties.append(1),
        )
        self.assertTrue(scan.replied)
        self.assertEqual(scan.turn_id, "t1")
        self.assertEqual(scan.turn_end, {"message": "step 1", "error": "", "output": True})
        self.assertEqual(tools, [{"id": "c1", "name": "shell"}])
        self.assertEqual(texts, ["step 1"])
        self.assertEqual(empties, [])

        # Usage delta respects start vs resume baseline.
        self.assertEqual(
            CODEX_DIALECT.compute_usage({}, {"input_tokens": 12, "cached_input_tokens": 4, "output_tokens": 5}, "start"),
            {"input_tokens": 12, "cached_input_tokens": 4, "output_tokens": 5},
        )
        self.assertEqual(
            CODEX_DIALECT.compute_usage({}, {"input_tokens": 12, "cached_input_tokens": 4, "output_tokens": 5}, "resume"),
            {"input_tokens": None, "cached_input_tokens": None, "output_tokens": None},
        )

        # rollout_prompt_start allows pending only when requested and binds exact prompt skipping environment context.
        chunk = b"".join([
            _codex_rec("event_msg", {"type": "task_started", "turn_id": "t2"}),
            _codex_rec("response_item", {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "<environment_context>x</environment_context>"}]}),
            _codex_rec("response_item", {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "do work"}]}),
        ])
        start = CODEX_DIALECT.rollout_prompt_start(chunk, 100, None, "do work", allow_pending=True)
        self.assertIsNotNone(start)
        assert start is not None
        self.assertEqual((start.offset, start.turn_id, start.matched), (100, "t2", True))

        pending_chunk = _codex_rec("event_msg", {"type": "task_started", "turn_id": "t3"})
        pending = CODEX_DIALECT.rollout_prompt_start(pending_chunk, 50, None, "do work", allow_pending=True)
        self.assertEqual((pending.offset, pending.turn_id, pending.matched), (50, "t3", False))
        self.assertIsNone(CODEX_DIALECT.rollout_prompt_start(pending_chunk, 50, None, "do work", allow_pending=False))

    def test_error_and_start_event_formatting(self):
        self.assertEqual(
            CLAUDE_DIALECT.format_start_event("s1"),
            {"type": "system", "subtype": "init", "session_id": "s1", "launch_mode": "interactive"},
        )
        self.assertEqual(
            CODEX_DIALECT.format_start_event("th1"),
            {"type": "thread.started", "thread_id": "th1", "launch_mode": "interactive"},
        )

        c_events: list[dict] = []
        inits: list[tuple[str, str]] = []
        CLAUDE_DIALECT.emit_error_events(
            "s1",
            "boom",
            emit_init=lambda s, m: inits.append((s, m)),
            emit=c_events.append,
        )
        self.assertEqual(inits, [("s1", "")])
        self.assertEqual(c_events[-1]["type"], "result")
        self.assertTrue(c_events[-1]["is_error"])

        x_events: list[dict] = []
        CODEX_DIALECT.emit_error_events(
            "",
            "boom",
            emit_init=lambda s, m: self.fail("codex should not call emit_init"),
            emit=x_events.append,
        )
        self.assertEqual(x_events, [{"type": "turn.failed", "error": {"message": "boom"}}])

        x_with_thread: list[dict] = []
        CODEX_DIALECT.emit_error_events(
            "th1",
            "boom",
            emit_init=lambda s, m: None,
            emit=x_with_thread.append,
        )
        self.assertEqual(
            x_with_thread,
            [
                {"type": "thread.started", "thread_id": "th1", "launch_mode": "interactive"},
                {"type": "turn.failed", "error": {"message": "boom"}},
            ],
        )


class RecoveryDialectTests(unittest.TestCase):
    def test_resolve_bound_session_id_differs_between_claude_and_codex(self):
        sid = "11111111-2222-3333-4444-555555555555"
        intent_claude = {"harness": "claude", "token": "tok", "sha256": "abc", "session_id": sid}
        # Claude allows empty journal when registered UUID is present without conflict.
        self.assertEqual(CLAUDE_DIALECT.resolve_bound_session_id({}, intent_claude), sid)
        self.assertIsNone(CLAUDE_DIALECT.resolve_bound_session_id({"session_id": "other"}, intent_claude))

        # Codex rejects empty journal even when intent has session_id.
        intent_codex = {"harness": "codex", "token": "tok", "sha256": "abc", "session_id": sid}
        self.assertIsNone(CODEX_DIALECT.resolve_bound_session_id({}, intent_codex))
        self.assertEqual(
            CODEX_DIALECT.resolve_bound_session_id(
                {"harness": "codex", "token": "tok", "sha256": "abc", "session_id": sid},
                intent_codex,
            ),
            sid,
        )

    def test_recover_fails_closed_for_non_interactive_harnesses(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for harness in ("kimi", "zcode", "agy", "acp", "deepseek", "unknown", "", None):
                with self.subTest(harness=harness):
                    intent = {"token": "tok", "sha256": "0" * 64, "prompt": "p", "log_path": str(root / "l.jsonl")}
                    interactive.write_delivery(root, "att", {
                        "token": "tok",
                        "sha256": "0" * 64,
                        "phase": "send-intent",
                        "harness": harness,
                        "cwd": str(root),
                        "native_base": 0,
                        "native_prefix": hashlib.sha256(b"[]").hexdigest(),
                    })
                    self.assertEqual(
                        delivery_recovery.recover(root, "att", intent, "builder", interactive.Tmux("tmux")),
                        "native-contract-unavailable",
                    )

    def test_claude_recover_turn_transcript_mismatch_and_stop_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sid = "11111111-2222-3333-4444-555555555555"
            transcript = root / "transcript.jsonl"
            transcript.write_text(json.dumps({"type": "assistant", "message": {"id": "m1", "content": []}}) + "\n")
            log = root / "turn.jsonl"
            intent = {"token": "tok", "sha256": "0" * 64, "prompt": "go", "log_path": str(log), "harness": "claude"}
            submit = {"hook_event_name": "UserPromptSubmit", "session_id": sid, "prompt_id": "p1", "prompt": "go"}
            stop = {
                "hook_event_name": "Stop",
                "session_id": sid,
                "prompt_id": "p1",
                "transcript_path": str(root / "other.jsonl"),
            }
            (root / "att.events.jsonl").write_text(json.dumps(submit) + "\n" + json.dumps(stop) + "\n")
            journal = {
                "token": "tok",
                "sha256": "0" * 64,
                "phase": "accepted",
                "harness": "claude",
                "session_id": sid,
                "cwd": str(root),
                "native_base": 0,
                "native_prefix": hashlib.sha256(b"[]").hexdigest(),
                "offset": 0,
                "meta": {"transcript": str(transcript)},
            }
            interactive.write_delivery(root, "att", journal)
            tmux = mock.Mock()
            tmux.run.return_value = subprocess.CompletedProcess([], 1, "", "")
            self.assertEqual(
                delivery_recovery.recover(root, "att", intent, "builder", tmux),
                "transcript-mismatch",
            )

            # Matching transcript completes recovery cleanly.
            stop["transcript_path"] = str(transcript)
            (root / "att.events.jsonl").write_text(json.dumps(submit) + "\n" + json.dumps(stop) + "\n")
            self.assertEqual(
                delivery_recovery.recover(root, "att", intent, "builder", tmux),
                "completed",
            )
            self.assertIn("claude.session-prompt-id-stop", log.read_text())

    def test_claude_driver_error_in_emit_maps_to_native_result_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sid = "11111111-2222-3333-4444-555555555555"
            transcript = root / "empty.jsonl"
            transcript.write_text("")
            log = root / "turn.jsonl"
            intent = {"token": "tok", "sha256": "0" * 64, "prompt": "go", "log_path": str(log), "harness": "claude"}
            submit = {"hook_event_name": "UserPromptSubmit", "session_id": sid, "prompt_id": "p1", "prompt": "go"}
            stop = {"hook_event_name": "Stop", "session_id": sid, "prompt_id": "p1", "transcript_path": str(transcript)}
            (root / "att.events.jsonl").write_text(json.dumps(submit) + "\n" + json.dumps(stop) + "\n")
            interactive.write_delivery(root, "att", {
                "token": "tok",
                "sha256": "0" * 64,
                "phase": "accepted",
                "harness": "claude",
                "session_id": sid,
                "cwd": str(root),
                "native_base": 0,
                "native_prefix": hashlib.sha256(b"[]").hexdigest(),
                "offset": 0,
                "meta": {"transcript": str(transcript)},
            })
            tmux = mock.Mock()
            tmux.run.return_value = subprocess.CompletedProcess([], 1, "", "")
            self.assertEqual(
                delivery_recovery.recover(root, "att", intent, "builder", tmux),
                "native-result-incomplete",
            )


if __name__ == "__main__":
    unittest.main()
