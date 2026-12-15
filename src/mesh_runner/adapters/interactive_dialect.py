"""Interactive TUI session dialects for Claude Code and Codex.

Pure stdlib leaf module defining the ``InteractiveDialect`` protocol and concrete
dialects for the interactive harnesses supported by ``tui_driver`` and
``delivery_recovery``.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import glob
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
from types import MappingProxyType
from typing import Any, NamedTuple, Protocol, runtime_checkable


PASTE_WRAP_RE = re.compile(r"</?pasted_content[^>]*>")
SCAN_CHUNK = 1 << 20
ROLLOUT_TAIL = 1 << 16         # Codex: how much of the rollout's end says whether a task is open
ROLLOUT_HEAD = 1 << 20         # Codex: how much of its start is searched for the prompt that opened it
PROCESS_START_SLACK = 5.0
TAKEN_THEN_FAILED = "prompt-taken-session-failed"

# Banners shown when a turn cannot run; matched only on the trailing lines of an idle screen.
LIMIT_RE = re.compile(
    r"(usage limit|hit your (usage )?limit|limit reached|limit will reset|resets at|"
    r"rate limit(ed)?\b|api error:? ?\d{3}|overloaded_error)",
    re.I,
)
AUTH_RE = re.compile(
    r"(not logged in|run /login|please log in|oauth token (has )?expired|invalid api key|"
    r"authentication_error|please run codex login)",
    re.I,
)
LIMIT_LEFT_RE = re.compile(r"\b(?:[1-9]\d?|100)\s?% left\b", re.I)
CODEX_USAGE_TIP_RE = re.compile(
    r"\bTip:\s*When\s+signed\s+in\s+with\s+ChatGPT,\s+use\s+/usage\s+to\s+check\s+"
    r"your\s+account\s+usage\s+and\s+access\s+available\s+usage\s+limit\s+resets\.",
    re.I,
)
BUSY_RE = re.compile(
    r"(esc to interrupt|esc to cancel|working \(|ctrl\+b to run in background|…\s*\(\d+[ms])",
    re.I,
)
LIMIT_NOTICE_RE = re.compile(
    r"(usage limit reached|continuing automatically at|hit your [\w -]{0,30}limit\b.*\bresets?\b)",
    re.I,
)
LIMIT_NOTICE_LINES = 10
NATIVE_LIMIT_NOTICE_RE = re.compile(
    r"^(?:[⏺●⎿]\s*)?(?:you[’']?ve |you have )?(?:" + LIMIT_NOTICE_RE.pattern + ")",
    re.I,
)
CODEX_READY_RE = re.compile(r"(ask codex to do anything|\? for shortcuts)", re.I)
CODEX_STARTUP_RE = re.compile(r"waiting for startup", re.I)
CODEX_RESUMING_RE = re.compile(r"resuming session", re.I)
CODEX_QUEUED_INPUT_RE = re.compile(r"(?im)^[ \t]*\S[^\n]{0,40}[ \t]+edit last queued message[ \t]*$")
STARTUP_TAIL_LINES = 8
CODEX_QUOTA_ADVISORY_RE = re.compile(
    r"^\s*⚠\ufe0f?\s*(?:weekly|daily|hourly|\d+h) limit:\s*(?:only\s+)?(?:[1-9]\d?|100)\s?% left\b.*\bresets at\b",
    re.I,
)

TRUST_RE = re.compile(r"trust this folder|do you trust the files|one you trust|adding a new directory", re.I)
ADD_DIR_RE = re.compile(r"adding a new directory:?", re.I)
UPDATE_RE = re.compile(r"update available|update now|new version", re.I)
CURSOR_RE = re.compile(r"^\s*[❯›>]\s*(.*)$")
STARTUP_MENUS = 3
STARTUP_MENU_KEYS = 4
SESSION_ARGS = ("--session-id", "--resume")

PROMPT_RULE_RE = re.compile(r"^\s*─{8,}\s*$")
TASK_ROW_RE = re.compile(r"^\s*(?:❯\s*)?[│├└─\s]*[⏺●◯]\s+(\S.*?)\s*$")
MAIN_ROW_RE = re.compile(r"^main(?:\s+↑\s*\d+\s+more)?$")
IDLE_ROW_RE = re.compile(r"(?:^\d+\s+idle\s+agents?$|\s(?:idle|waiting)$)")
STATUS_LINE_RE = re.compile(r"[^\w\s⏺●❯>─]\s\S[^…]{0,100}…\s*\(")

TASK_NOTIFICATION_RE = re.compile(r"^\s*<task-notification>")
TURN_COMMAND_RE = re.compile(r"^mcp__[^_].*__(?:wait_for|continue_next|ask_agent|ask_human|finish_task|hand_off)$")

CODEX_MODEL_ITEMS = (
    "agent_message",
    "reasoning",
    "function_call",
    "custom_tool_call",
    "local_shell_call",
    "web_search_call",
)
CODEX_TOOL_ITEMS = {
    "function_call": "",
    "custom_tool_call": "",
    "local_shell_call": "shell",
    "web_search_call": "web_search",
}
UUID_RE = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
ROLLOUT_UUID_RE = re.compile(r"([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\.jsonl$")


def squash_text(text: str) -> str:
    return re.sub(r"\s+", "", text or "")


def said_text(text: str) -> str:
    """Prompt normalized for approximate matching: strips paste wrappers and collapses whitespace."""
    return squash_text(PASTE_WRAP_RE.sub("", text or ""))


def exact_text(text: str) -> str:
    """Prompt normalized for delivery proof: preserves internal whitespace while normalizing wrappers/newlines."""
    return PASTE_WRAP_RE.sub("", text or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def background_agents(screen: str) -> list[str]:
    """Names of running background agents listed beneath the Claude Code prompt box."""
    lines = screen.splitlines()
    rules = [i for i, line in enumerate(lines) if PROMPT_RULE_RE.match(line)]
    if not rules:
        return []
    agents: list[str] = []
    listed = False
    for line in lines[rules[-1] + 1 :]:
        m = TASK_ROW_RE.match(line)
        if not m:
            continue
        row = m.group(1)
        if not listed:
            listed = bool(MAIN_ROW_RE.match(row))
            continue
        if MAIN_ROW_RE.match(row) or IDLE_ROW_RE.search(row):
            continue
        agents.append(row.split()[0])
    return agents


def quota_menu_footer(text: str) -> int | None:
    """Line index of Claude Code's trailing quota menu ``Esc to cancel`` footer, or ``None``."""
    tail = [(i, line.strip()) for i, line in enumerate(text.splitlines()) if line.strip()][-LIMIT_NOTICE_LINES:]
    if len(tail) < 6 or background_agents(text):
        return None
    question, first, second, third, footer = tail[-5:]
    if question[1] != "What do you want to do?" or not re.fullmatch(
        r"Enter to confirm\s*·\s*Esc to cancel", footer[1], re.I
    ):
        return None
    choices = (
        (first[1], r"(?:❯\s*)?1\.\s+Stop and wait for limit to reset"),
        (second[1], r"(?:❯\s*)?2\.\s+Wait here, then continue automatically at .+"),
        (third[1], r"(?:❯\s*)?3\.\s+Ask your admin for more usage"),
    )
    if not all(re.fullmatch(pattern, line) for line, pattern in choices):
        return None
    if sum(line.startswith("❯") for line, _ in choices) != 1:
        return None
    if not any(line.startswith("⎿") and LIMIT_NOTICE_RE.search(line) for _, line in tail[:-5]):
        return None
    return footer[0]


def claude_live_start(lines: list[str]) -> int:
    """First line of Claude Code's live UI region (input box, status spinner above it, footer below it)."""
    filled = [i for i, line in enumerate(lines) if line.strip()]
    box = None
    for n in range(len(filled) - 2, 0, -1):
        i = filled[n]
        if (
            lines[i].lstrip().startswith("❯")
            and PROMPT_RULE_RE.match(lines[filled[n - 1]])
            and any(PROMPT_RULE_RE.match(lines[j]) for j in filled[n + 1 :])
        ):
            box = filled[n - 1]
            break
    if box is None:
        return 0
    above = [i for i in filled if i < box]
    k = len(above) - 1
    while k >= 0 and lines[above[k]][0] in " \t":
        k -= 1
    if k >= 0 and STATUS_LINE_RE.match(lines[above[k]]):
        return above[k]
    return box


def codex_live_start(lines: list[str]) -> int:
    """First line of Codex's live UI region (last composer and any active status line directly above it)."""
    filled = [i for i, line in enumerate(lines) if line.strip()]
    for n in range(len(filled) - 1, -1, -1):
        i = filled[n]
        if re.match(r"\s*›(?:\s|$)", lines[i]):
            previous = n - 1
            while previous >= 0 and CODEX_QUOTA_ADVISORY_RE.match(lines[filled[previous]]):
                previous -= 1
            if previous >= 0:
                above = filled[previous]
                if (
                    re.match(r"\s*(?:[•◦]\s*)?Working \(", lines[above], re.I)
                    or re.fullmatch(r"\s*(?:esc to interrupt|esc to cancel)\s*", lines[above], re.I)
                    or re.fullmatch(
                        r"\s*[•◦] [^()]{1,100}\(\d+[smh][^)]*esc to interrupt\)\s*",
                        lines[above],
                        re.I,
                    )
                ):
                    return above
            return i
    return 0


def is_busy(text: str) -> bool:
    """Whether ``text`` shows a running turn in any supported interactive live UI."""
    quota_footer = quota_menu_footer(text)
    lines = text.splitlines()
    live = max(CLAUDE_DIALECT.live_start(lines), CODEX_DIALECT.live_start(lines))
    return bool(
        BUSY_RE.search(
            "\n".join(
                x
                for i, x in enumerate(lines)
                if i >= live and i != quota_footer and not LIMIT_NOTICE_RE.search(x)
            )
        )
    )


def limit_notice(text: str) -> str:
    """Trailing native usage-limit notice on an idle screen, or ``''``."""
    if is_busy(text):
        return ""
    lines = [x.strip() for x in text.splitlines() if x.strip()][-LIMIT_NOTICE_LINES:]
    for line in reversed(lines):
        if NATIVE_LIMIT_NOTICE_RE.search(line):
            return line[:300]
    return ""


def menu_identity(text: str) -> str:
    """Canonical identity of a start-up menu independent of cursor position and line wrapping."""
    out = []
    for line in text.splitlines():
        m = CURSOR_RE.match(line)
        out.append((m.group(1) if m else line).strip())
    return "".join(out)


def describe_menu(text: str) -> str:
    """Human-readable summary of an open start-up menu and its options."""
    lines = [x.strip() for x in text.splitlines() if x.strip()]
    head = ""
    add = next((i for i, x in enumerate(lines) if ADD_DIR_RE.match(x)), None)
    if add is not None:
        path, j = ADD_DIR_RE.sub("", lines[add]).strip(), add + 1
        while j < len(lines) and not lines[j].startswith("This ") and not CURSOR_RE.match(lines[j]):
            path += lines[j]
            j += 1
        head = "Adding a new directory: " + path
        repo = re.search(r"part of the repository at (\S+?)\.(?:\s|$)", "".join(lines[j : j + 4]))
        if repo:
            head += f" (repository {repo.group(1)})"
    else:
        head = next((x for x in lines if TRUST_RE.search(x) or UPDATE_RE.search(x)), "")
    cur = next((i for i, x in enumerate(lines) if CURSOR_RE.match(x)), None)
    opts = []
    if cur is not None:
        lo = cur
        while (
            lo > 0
            and cur - lo < 5
            and len(lines[lo - 1]) <= 60
            and not TRUST_RE.search(lines[lo - 1])
            and not lines[lo - 1].lower().startswith(("security guide", "this "))
        ):
            lo -= 1
        hi = cur
        while (
            hi + 1 < len(lines)
            and hi - lo < 5
            and len(lines[hi + 1]) <= 60
            and not re.search(r"enter to confirm|esc to", lines[hi + 1], re.I)
        ):
            hi += 1
        for x in lines[lo : hi + 1]:
            m = CURSOR_RE.match(x)
            opts.append(f"[{m.group(1).strip()}]" if m else x)
    out = head + ("; options: " + " | ".join(opts) if opts else "")
    return (out or "unrecognised menu")[:600]


def banner(text: str) -> str:
    """Terminal auth or exhausted-limit banner on the bottom 6 non-empty lines of a screen."""
    masked = CODEX_USAGE_TIP_RE.sub(lambda m: re.sub(r"\S", " ", m[0]), text)
    lines = [clean.strip() for raw, clean in zip(text.splitlines(), masked.splitlines()) if raw.strip()]
    for line in reversed(lines[-6:]):
        if AUTH_RE.search(line) or (LIMIT_RE.search(line) and not LIMIT_LEFT_RE.search(line)):
            return line[:300]
    return ""


def strip_common_session_args(argv: list[str]) -> list[str]:
    """Strip ``--session-id <id>`` and ``--resume <id>`` pairs from ``argv``."""
    out: list[str] = []
    skip = False
    for arg in argv:
        if skip:
            skip = False
            continue
        if arg in SESSION_ARGS:
            skip = True
            continue
        out.append(arg)
    return out


class CodexPromptStart(NamedTuple):
    offset: int
    turn_id: str
    matched: bool


@dataclass(frozen=True)
class ReplyScanResult:
    replied: bool
    turn_id: str
    turn_end: dict | None = None


@runtime_checkable
class RecoveryDriver(Protocol):
    """Minimal driver surface used by ``InteractiveDialect.recover_turn``."""

    meta: dict
    prompt: str
    prompt_id: str
    turn_offset: int
    rollout: str
    scan_from: int
    turn_id: str
    t: dict

    def window_state(self) -> str: ...
    def busy(self) -> bool: ...
    def transcript_size(self) -> int: ...
    def read_events(self) -> list[dict]: ...
    def emit(self, event: dict) -> None: ...
    def emit_claude(self, done: dict) -> bool: ...
    def emit_codex(self, done: dict) -> bool: ...
    def rollout_thread(self) -> str: ...
    def codex_task_start(self, line: bytes) -> str | None: ...
    def codex_task_end(self, line: bytes) -> dict | None: ...
    def codex_turn_aborted(self, line: bytes) -> dict | None: ...
    def codex_reply(self, line: bytes) -> bool: ...


@runtime_checkable
class InteractiveDialect(Protocol):
    """Behavioral contract for one interactive CLI harness dialect."""

    harness: str
    supports_background_agents: bool
    filters_presend_limit_notice: bool
    records_presend_quota_failure: bool
    tracks_rollout: bool
    tracks_output_until_turn_end: bool
    streams_transcript_live: bool
    accepts_via_rollout: bool
    detects_queued_first_input: bool
    resends_enter_on_accept_timeout: bool
    binds_fresh_rollout_on_accept: bool
    supports_late_native_binding: bool
    supports_bootstrap_unsent: bool
    supports_legacy_journal_unsent: bool

    def strip_session_argv(self, argv: list[str]) -> list[str]: ...
    def build_harness_argv(
        self,
        argv: list[str],
        *,
        python: str,
        hook_path: Path,
        events_path: Path,
        settings_path: Path,
        cwd: Path,
        guard_hooks: Callable[[], dict],
    ) -> list[str]: ...
    def live_start(self, lines: list[str]) -> int: ...
    def is_starting(self, screen: str) -> bool: ...
    def background_agents(self, screen: str) -> list[str]: ...
    def startup_menu_open(self, screen: str) -> bool: ...
    def ready_from_events(self, events: list[dict]) -> tuple[bool, dict]: ...
    def screen_ready_step(self, screen: str, last_screen: str | None) -> tuple[bool, str | None]: ...
    def needs_post_start_ready_check(self, mode: str, has_session: bool) -> bool: ...
    def idle_progress_size(
        self,
        *,
        progress_size: Callable[[], int],
        transcript_size: Callable[[], int],
    ) -> int: ...
    def queued_first_input(self, screen: str) -> bool: ...
    def progress_path(self, meta: Mapping[str, Any], rollout: str) -> str: ...
    def should_poll_reply(self, phase: str) -> bool: ...
    def is_reply_line(self, line: bytes) -> bool: ...
    def scan_reply_lines(
        self,
        lines: list[bytes],
        *,
        reply_fn: Callable[[bytes], bool],
        turn_id: str,
        prev_replied: bool,
        on_tool: Callable[[dict], None],
        on_text: Callable[[str], None],
        on_empty_message: Callable[[], None],
    ) -> ReplyScanResult: ...
    def pre_send_snapshot(
        self,
        *,
        progress_size: Callable[[], int],
        rollout: str,
        meta: Mapping[str, Any],
        sid: str,
    ) -> tuple[int, int | None, str, str, str]: ...
    def check_hook_accepted(
        self,
        events: list[dict],
        matches_prompt: Callable[[str], bool],
    ) -> tuple[bool, str]: ...
    def find_done_event(
        self,
        events: list[dict],
        *,
        prompt_id: str,
        continuations: Callable[[list[dict]], set[str]],
        reply_in_turn: Callable[[dict], bool],
        is_ours: Callable[[dict], bool],
    ) -> dict | None: ...
    def requires_done_settle(self, event: dict) -> bool: ...
    def running_background_tasks(
        self,
        event: dict,
        turn_command_called: Callable[[str], bool],
    ) -> list[str]: ...
    def format_start_event(self, session_id: str) -> dict: ...
    def emit_error_events(
        self,
        session_id: str,
        message: str,
        *,
        emit_init: Callable[[str, str], None],
        emit: Callable[[dict], None],
    ) -> None: ...
    def dispatch_emit(
        self,
        emit_claude: Callable[[dict], bool],
        emit_codex: Callable[[dict], bool],
        done: dict,
    ) -> bool: ...
    def resolve_bound_session_id(self, journal: Mapping[str, Any], intent: Mapping[str, Any]) -> str | None: ...
    def recover_turn(
        self,
        driver: RecoveryDriver,
        journal: dict,
        native: list[dict],
        base: int,
        sid: str,
        intent: dict,
        *,
        sleep_fn: Callable[[float], None],
        persist_fn: Callable[[], None],
        driver_error_cls: type[Exception],
    ) -> str: ...


@dataclass(frozen=True)
class ClaudeInteractiveDialect:
    """Claude Code interactive session dialect (hooks + transcript JSONL)."""

    harness: str = "claude"
    supports_background_agents: bool = True
    filters_presend_limit_notice: bool = True
    records_presend_quota_failure: bool = True
    tracks_rollout: bool = False
    tracks_output_until_turn_end: bool = False
    streams_transcript_live: bool = True
    accepts_via_rollout: bool = False
    detects_queued_first_input: bool = False
    resends_enter_on_accept_timeout: bool = True
    binds_fresh_rollout_on_accept: bool = False
    supports_late_native_binding: bool = False
    supports_bootstrap_unsent: bool = False
    supports_legacy_journal_unsent: bool = True

    def strip_session_argv(self, argv: list[str]) -> list[str]:
        return strip_common_session_args(argv)

    def build_harness_argv(
        self,
        argv: list[str],
        *,
        python: str,
        hook_path: Path,
        events_path: Path,
        settings_path: Path,
        cwd: Path,
        guard_hooks: Callable[[], dict],
    ) -> list[str]:
        hook = f"{shlex.quote(python)} {shlex.quote(str(hook_path))} {shlex.quote(str(events_path))}"
        entry = [{"hooks": [{"type": "command", "command": hook}]}]
        hooks = {name: entry for name in ("SessionStart", "UserPromptSubmit", "Stop", "StopFailure")}
        hooks.update(guard_hooks())
        settings_path.write_text(json.dumps({"hooks": hooks, "skipDangerousModePermissionPrompt": True}))
        return [*argv, "--settings", str(settings_path)]

    def live_start(self, lines: list[str]) -> int:
        return claude_live_start(lines)

    def is_starting(self, screen: str) -> bool:
        return False

    def background_agents(self, screen: str) -> list[str]:
        return background_agents(screen)

    def startup_menu_open(self, screen: str) -> bool:
        return bool(TRUST_RE.search(screen))

    def ready_from_events(self, events: list[dict]) -> tuple[bool, dict]:
        for ev in events:
            if ev.get("hook_event_name") == "SessionStart":
                updates = {"transcript": ev["transcript_path"]} if ev.get("transcript_path") else {}
                return True, updates
        return False, {}

    def screen_ready_step(self, screen: str, last_screen: str | None) -> tuple[bool, str | None]:
        return False, last_screen

    def needs_post_start_ready_check(self, mode: str, has_session: bool) -> bool:
        return False

    def idle_progress_size(
        self,
        *,
        progress_size: Callable[[], int],
        transcript_size: Callable[[], int],
    ) -> int:
        return transcript_size()

    def queued_first_input(self, screen: str) -> bool:
        return False

    def progress_path(self, meta: Mapping[str, Any], rollout: str) -> str:
        return str(meta.get("transcript") or "")

    def should_poll_reply(self, phase: str) -> bool:
        return phase == "sent"

    @staticmethod
    def is_reply_line(line: bytes) -> bool:
        """A transcript line whose top-level ``type`` is ``assistant``."""
        if b"assistant" not in line:
            return False
        try:
            rec = json.loads(line)
        except ValueError:
            return False
        return isinstance(rec, dict) and rec.get("type") == "assistant"

    def scan_reply_lines(
        self,
        lines: list[bytes],
        *,
        reply_fn: Callable[[bytes], bool],
        turn_id: str,
        prev_replied: bool,
        on_tool: Callable[[dict], None],
        on_text: Callable[[str], None],
        on_empty_message: Callable[[], None],
    ) -> ReplyScanResult:
        return ReplyScanResult(replied=any(reply_fn(line) for line in lines), turn_id=turn_id)

    def pre_send_snapshot(
        self,
        *,
        progress_size: Callable[[], int],
        rollout: str,
        meta: Mapping[str, Any],
        sid: str,
    ) -> tuple[int, int | None, str, str, str]:
        return 0, None, "", "", ""

    def check_hook_accepted(
        self,
        events: list[dict],
        matches_prompt: Callable[[str], bool],
    ) -> tuple[bool, str]:
        for e in events:
            if e.get("hook_event_name") == "UserPromptSubmit" and matches_prompt(str(e.get("prompt") or "")):
                return True, str(e.get("prompt_id") or "")
        return False, ""

    @staticmethod
    def user_text(entry: dict) -> str:
        content = (entry.get("message") or {}).get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            return " ".join(
                str(b.get("text") or "")
                for b in content
                if isinstance(b, dict) and b.get("type") == "text"
            )
        return ""

    @staticmethod
    def format_record(entry: dict) -> dict | None:
        kind = entry.get("type")
        if kind in ("user", "assistant"):
            return {"type": kind, "message": entry.get("message") or {}}
        if kind == "system" and entry.get("subtype") == "compact_boundary":
            return {"type": "system", "subtype": "compact_boundary"}
        return None

    @staticmethod
    def continuations(events: list[dict], prompt_id: str) -> set[str]:
        if not prompt_id:
            return set()
        ids: set[str] = set()
        after = False
        for ev in events:
            if ev.get("hook_event_name") != "UserPromptSubmit":
                continue
            pid = str(ev.get("prompt_id") or "")
            if pid == prompt_id:
                after = True
            elif after and pid and TASK_NOTIFICATION_RE.match(str(ev.get("prompt") or "")):
                ids.add(pid)
        return ids

    @staticmethod
    def turn_command_called(entries: list[dict]) -> bool:
        calls: set[str] = set()
        failed: set[str] = set()
        for entry in entries:
            for block in (entry.get("message") or {}).get("content") or []:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "tool_use" and TURN_COMMAND_RE.match(str(block.get("name") or "")):
                    calls.add(str(block.get("id") or ""))
                elif block.get("type") == "tool_result" and block.get("is_error"):
                    failed.add(str(block.get("tool_use_id") or ""))
        return bool(calls - failed)

    def find_done_event(
        self,
        events: list[dict],
        *,
        prompt_id: str,
        continuations: Callable[[list[dict]], set[str]],
        reply_in_turn: Callable[[dict], bool],
        is_ours: Callable[[dict], bool],
    ) -> dict | None:
        found = None
        follow = continuations(events)
        for ev in events:
            if ev.get("hook_event_name") in ("Stop", "StopFailure"):
                pid = str(ev.get("prompt_id") or "")
                if (
                    (not pid and ev.get("hook_event_name") == "StopFailure")
                    or (pid and (pid == prompt_id or pid in follow))
                    or (not pid and not prompt_id and reply_in_turn(ev))
                ):
                    found = ev
        return found

    def requires_done_settle(self, event: dict) -> bool:
        return event.get("hook_event_name") != "StopFailure"

    def running_background_tasks(
        self,
        event: dict,
        turn_command_called: Callable[[str], bool],
    ) -> list[str]:
        if event.get("hook_event_name") != "Stop":
            return []
        running = [
            str(t.get("id") or t.get("type") or "task")
            for t in event.get("background_tasks") or []
            if isinstance(t, dict) and str(t.get("status") or "") == "running"
        ]
        if not running or turn_command_called(str(event.get("transcript_path") or "")):
            return []
        return running

    @staticmethod
    def aggregate_usage(entries: list[dict]) -> tuple[str, dict, str]:
        """Compute ``(model, usage_totals, api_error)`` from a turn's transcript entries."""
        model = ""
        usage: dict[str | None, dict] = {}
        error = ""
        for e in entries:
            if e.get("type") != "assistant":
                continue
            msg = e.get("message") or {}
            model = model or str(msg.get("model") or "")
            if msg.get("id"):
                usage[msg["id"]] = msg.get("usage") or {}
            else:
                # Without a message id its usage cannot be deduplicated reliably.
                usage[None] = {}
            if e.get("isApiErrorMessage"):
                error = (
                    " ".join(
                        str(b.get("text") or "")
                        for b in msg.get("content") or []
                        if isinstance(b, dict)
                    ).strip()
                    or "API error"
                )
        total: dict[str, Any] = {}
        for u in usage.values():
            for k in set(u) | {"input_tokens", "output_tokens"}:
                v = u.get(k)
                if k == "cache_creation" and isinstance(v, dict) and total.get(k, {}) is not None:
                    split = total.setdefault(k, {})
                    for kk, vv in v.items():
                        known = isinstance(vv, (int, float)) and split.get(kk, 0) is not None
                        split[kk] = split.get(kk, 0) + vv if known else None
                elif not isinstance(v, (int, float)) or (k in total and total[k] is None):
                    total[k] = None
                else:
                    total[k] = total.get(k, 0) + v
        return model, total, error

    def format_start_event(self, session_id: str) -> dict:
        return {"type": "system", "subtype": "init", "session_id": session_id, "launch_mode": "interactive"}

    def emit_error_events(
        self,
        session_id: str,
        message: str,
        *,
        emit_init: Callable[[str, str], None],
        emit: Callable[[dict], None],
    ) -> None:
        emit_init(session_id, "")
        emit(
            {
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "result": message,
                "session_id": session_id,
                "usage": {},
                "total_cost_usd": None,
            }
        )

    def dispatch_emit(
        self,
        emit_claude: Callable[[dict], bool],
        emit_codex: Callable[[dict], bool],
        done: dict,
    ) -> bool:
        return emit_claude(done)

    def resolve_bound_session_id(self, journal: Mapping[str, Any], intent: Mapping[str, Any]) -> str | None:
        binding = {"harness": self.harness, "token": intent["token"], "sha256": intent["sha256"]}
        registered = intent.get("session_id")
        session = journal.get("session_id")
        if intent.get("harness") == self.harness and registered:
            # Claude receives this UUID in its launch argv. Preserve any conflicting journal evidence.
            session = registered
            binding["session_id"] = registered
            if any(journal.get(field) not in (None, "", value) for field, value in binding.items()):
                return None
        elif (
            any(journal.get(field) != value for field, value in binding.items())
            or registered not in (None, "", session)
        ):
            return None
        return session if isinstance(session, str) else None

    def recover_turn(
        self,
        driver: RecoveryDriver,
        journal: dict,
        native: list[dict],
        base: int,
        sid: str,
        intent: dict,
        *,
        sleep_fn: Callable[[float], None],
        persist_fn: Callable[[], None],
        driver_error_cls: type[Exception],
    ) -> str:
        submits = [
            (i, e)
            for i, e in enumerate(native[base:], base)
            if e.get("hook_event_name") == "UserPromptSubmit"
        ]
        expected = exact_text(intent["prompt"])
        ours = [
            (i, e)
            for i, e in submits
            if e.get("session_id") == sid
            and e.get("prompt_id")
            and exact_text(str(e.get("prompt") or "")) == expected
        ]
        if len(ours) != 1:
            return TAKEN_THEN_FAILED if not ours and journal.get("phase") == "accepted" else "acceptance-unproven"
        index, submitted = ours[0]
        if any(i > index for i, _ in submits):
            return "later-native-prompt"
        ends = [
            e
            for e in native[index + 1 :]
            if e.get("hook_event_name") in ("Stop", "StopFailure")
            and e.get("session_id") == sid
            and e.get("prompt_id") == submitted["prompt_id"]
        ]
        if not ends:
            return "native-running-or-incomplete"
        end = ends[-1]
        driver.meta = dict(journal.get("meta") or {})
        if driver.meta.get("transcript") and end.get("transcript_path") != driver.meta["transcript"]:
            return "transcript-mismatch"
        driver.prompt, driver.prompt_id, driver.turn_offset = intent["prompt"], submitted["prompt_id"], journal["offset"]
        if driver.window_state() == "alive":
            if driver.busy():
                return "native-running-or-incomplete"
            size = driver.transcript_size()
            sleep_fn(driver.t["settle"])
            if driver.busy() or driver.transcript_size() != size:
                return "native-running-or-incomplete"
        if driver.read_events() != native:
            return "native-evidence-changing"
        try:
            driver.emit_claude({"event": end, "offset": journal["offset"], "totals": {}})
        except driver_error_cls:
            return "native-result-incomplete"
        driver.emit(
            {
                "type": "mesh_runner.prompt_ack",
                "token": intent["token"],
                "sha256": intent["sha256"],
                "recovered_from": "claude.session-prompt-id-stop",
            }
        )
        persist_fn()
        return "completed"


@dataclass(frozen=True)
class CodexInteractiveDialect:
    """Codex interactive TUI dialect (rollout JSONL + notify events + PTY status)."""

    harness: str = "codex"
    supports_background_agents: bool = False
    filters_presend_limit_notice: bool = False
    records_presend_quota_failure: bool = False
    tracks_rollout: bool = True
    tracks_output_until_turn_end: bool = True
    streams_transcript_live: bool = False
    accepts_via_rollout: bool = True
    detects_queued_first_input: bool = True
    resends_enter_on_accept_timeout: bool = False
    binds_fresh_rollout_on_accept: bool = True
    supports_late_native_binding: bool = True
    supports_bootstrap_unsent: bool = True
    supports_legacy_journal_unsent: bool = False

    def strip_session_argv(self, argv: list[str]) -> list[str]:
        stripped = strip_common_session_args(argv)
        if "resume" in stripped:
            i = stripped.index("resume")
            stripped = stripped[:i] + stripped[i + 2 :]
        return stripped

    def build_harness_argv(
        self,
        argv: list[str],
        *,
        python: str,
        hook_path: Path,
        events_path: Path,
        settings_path: Path,
        cwd: Path,
        guard_hooks: Callable[[], dict],
    ) -> list[str]:
        notify = json.dumps([python, str(hook_path), str(events_path)])
        return [
            argv[0],
            "-c",
            f"notify={notify}",
            "-c",
            f'projects."{cwd}".trust_level="trusted"',
            "-c",
            "check_for_update_on_startup=false",
            *argv[1:],
        ]

    def live_start(self, lines: list[str]) -> int:
        return codex_live_start(lines)

    def is_starting(self, screen: str) -> bool:
        lines = [x for x in screen.splitlines() if x.strip()]
        tail = "\n".join(lines[-STARTUP_TAIL_LINES:])
        return bool(CODEX_STARTUP_RE.search(tail) or CODEX_RESUMING_RE.search(tail))

    def background_agents(self, screen: str) -> list[str]:
        return []

    def startup_menu_open(self, screen: str) -> bool:
        return bool(TRUST_RE.search(screen) or (UPDATE_RE.search(screen) and not CODEX_READY_RE.search(screen)))

    def ready_from_events(self, events: list[dict]) -> tuple[bool, dict]:
        return False, {}

    def screen_ready_step(self, screen: str, last_screen: str | None) -> tuple[bool, str | None]:
        if CODEX_READY_RE.search(screen) and not TRUST_RE.search(screen):
            if self.is_starting(screen):
                return False, None
            if screen == last_screen:
                return True, last_screen
            return False, screen
        return False, last_screen

    def needs_post_start_ready_check(self, mode: str, has_session: bool) -> bool:
        return mode == "start" and not has_session

    def idle_progress_size(
        self,
        *,
        progress_size: Callable[[], int],
        transcript_size: Callable[[], int],
    ) -> int:
        return progress_size()

    def queued_first_input(self, screen: str) -> bool:
        lines = [line for line in screen.splitlines() if line.strip()]
        return bool(CODEX_QUEUED_INPUT_RE.search("\n".join(lines[-STARTUP_TAIL_LINES:])))

    def progress_path(self, meta: Mapping[str, Any], rollout: str) -> str:
        return rollout

    def should_poll_reply(self, phase: str) -> bool:
        return phase in ("sent", "output")

    @staticmethod
    def is_reply_line(line: bytes) -> bool:
        """A rollout line written by the model (assistant message, reasoning, or tool call)."""
        if b'"response_item"' not in line:
            return False
        try:
            rec = json.loads(line)
        except ValueError:
            return False
        item = rec.get("payload") if rec.get("type") == "response_item" else None
        if not isinstance(item, dict):
            return False
        kind = item.get("type")
        if kind == "message":
            return item.get("role") == "assistant"
        return kind in CODEX_MODEL_ITEMS

    @staticmethod
    def rollout_text(line: bytes) -> str | None:
        if b'"response_item"' not in line or b'"assistant"' not in line:
            return None
        try:
            rec = json.loads(line)
        except ValueError:
            return None
        item = rec.get("payload") if isinstance(rec, dict) and rec.get("type") == "response_item" else None
        if not isinstance(item, dict) or item.get("type") != "message" or item.get("role") != "assistant":
            return None
        return "".join(
            str(c.get("text") or "")
            for c in item.get("content") or []
            if isinstance(c, dict) and c.get("type") in ("output_text", "text")
        )

    @staticmethod
    def rollout_tool(line: bytes) -> dict | None:
        if b'"response_item"' not in line or b'_call"' not in line:
            return None
        try:
            rec = json.loads(line)
        except ValueError:
            return None
        item = rec.get("payload") if rec.get("type") == "response_item" else None
        if not isinstance(item, dict) or item.get("type") not in CODEX_TOOL_ITEMS:
            return None
        name = str(item.get("name") or CODEX_TOOL_ITEMS[item["type"]] or "a tool")
        return {"id": str(item.get("call_id") or item.get("id") or ""), "name": name}

    @staticmethod
    def rollout_task_start(line: bytes) -> str | None:
        if b'"task_started"' not in line:
            return None
        try:
            rec = json.loads(line)
        except ValueError:
            return None
        item = rec.get("payload") if rec.get("type") == "event_msg" else None
        if not isinstance(item, dict) or item.get("type") != "task_started":
            return None
        return str(item.get("turn_id") or "")

    @staticmethod
    def rollout_turn_aborted(line: bytes) -> dict | None:
        if b"turn_aborted" not in line:
            return None
        try:
            rec = json.loads(line)
        except ValueError:
            return None
        item = rec.get("payload")
        if not isinstance(item, dict):
            return None
        if rec.get("type") == "event_msg" and item.get("type") == "turn_aborted":
            return {"message": "", "error": "interrupted", "aborted": True}
        if rec.get("type") == "response_item" and item.get("type") == "message" and item.get("role") == "developer":
            text = "".join(str(c.get("text") or "") for c in item.get("content") or [] if isinstance(c, dict))
            if text.lstrip().startswith("<turn_aborted>"):
                return {"message": "", "error": "interrupted", "aborted": True}
        return None

    @classmethod
    def rollout_task_end(cls, line: bytes) -> dict | None:
        if b'"task_complete"' not in line:
            return cls.rollout_turn_aborted(line)
        try:
            rec = json.loads(line)
        except ValueError:
            return None
        item = rec.get("payload") if rec.get("type") == "event_msg" else None
        if not isinstance(item, dict) or item.get("type") != "task_complete":
            return None
        err = item.get("error")
        text = (
            "%s: %s" % (str(err.get("codex_error_info") or "?")[:60], str(err.get("message") or "")[:200])
            if isinstance(err, dict)
            else ""
        )
        return {"message": str(item.get("last_agent_message") or ""), "error": text}

    @staticmethod
    def rollout_user_text(line: bytes) -> str | None:
        """Extract a strict text-only user message from a rollout line, or raise ``ValueError`` on invalid shape."""
        if b'"response_item"' not in line or b'"user"' not in line:
            return None
        rec = json.loads(line)
        item = rec.get("payload") if isinstance(rec, dict) and rec.get("type") == "response_item" else None
        if not isinstance(item, dict) or item.get("type") != "message" or item.get("role") != "user":
            return None
        content = item.get("content")
        if (
            not isinstance(content, list)
            or not content
            or not all(
                isinstance(part, dict)
                and set(part) == {"type", "text"}
                and part["type"] in ("input_text", "text")
                and isinstance(part["text"], str)
                for part in content
            )
        ):
            raise ValueError("user message is not exclusively typed text")
        return "".join(part["text"] for part in content)

    @staticmethod
    def typed_error(error: Any) -> bool:
        """Exact typed Codex task error: ``message`` and ``codex_error_info``, both non-empty strings."""
        return (
            isinstance(error, dict)
            and set(error) == {"message", "codex_error_info"}
            and all(isinstance(error[k], str) and error[k].strip() for k in error)
        )

    @staticmethod
    def rollout_thread(rollout: str) -> str:
        m = ROLLOUT_UUID_RE.search(rollout or "")
        return m.group(1) if m else ""

    @staticmethod
    def codex_home(env: Mapping[str, str]) -> str:
        return env.get("CODEX_HOME") or os.path.join(env.get("HOME") or os.path.expanduser("~"), ".codex")

    @classmethod
    def find_rollout(cls, env: Mapping[str, str], thread: str) -> str:
        if not thread:
            return ""
        home = cls.codex_home(env)
        found = glob.glob(os.path.join(home, "sessions", "**", f"rollout-*{thread}*.jsonl"), recursive=True)
        return max(found, key=os.path.getmtime) if found else ""

    @staticmethod
    def rollout_user_texts(path: str, *, rollout_head: int = ROLLOUT_HEAD) -> list[str]:
        out: list[str] = []
        try:
            with open(path, "rb") as fh:
                head = fh.read(rollout_head)
        except OSError:
            return out
        for line in head.splitlines():
            if b'"user"' not in line:
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            item = rec.get("payload") if rec.get("type") == "response_item" else None
            if isinstance(item, dict) and item.get("type") == "message" and item.get("role") == "user":
                text = " ".join(str(b.get("text") or "") for b in item.get("content") or [] if isinstance(b, dict))
                if text.strip() and not text.lstrip().startswith(("<environment_context>", "# AGENTS.md")):
                    out.append(text)
        return out

    @classmethod
    def find_fresh_rollout(
        cls,
        env: Mapping[str, str],
        cwd: Path,
        *,
        started_at: float,
        prompt: str,
        opens_with_ours: Callable[[str], bool],
        rollout_head: int = ROLLOUT_HEAD,
        scan_chunk: int = SCAN_CHUNK,
    ) -> str:
        home = cls.codex_home(env)
        since = started_at - 2
        found: list[str] = []
        for path in glob.glob(os.path.join(home, "sessions", "*", "*", "*", "rollout-*.jsonl")):
            try:
                if os.path.getmtime(path) >= since:
                    found.append(path)
            except OSError:
                continue
        for path in sorted(found, key=os.path.getmtime, reverse=True):
            try:
                with open(path, "rb") as fh:
                    meta = json.loads(fh.readline(scan_chunk))
                payload = meta.get("payload") or {}
                if os.path.realpath(str(payload.get("cwd") or "")) != os.path.realpath(str(cwd)):
                    continue
                if (
                    payload.get("forked_from_id")
                    or payload.get("parent_thread_id")
                    or "subagent" in json.dumps(payload.get("source") or "").lower()
                ):
                    continue
            except (OSError, ValueError, AttributeError):
                continue
            said = cls.rollout_user_texts(path, rollout_head=rollout_head)
            if not prompt and not said:
                return path
            if any(opens_with_ours(x) for x in said):
                return path
        return ""

    @staticmethod
    def rollout_time(record: dict) -> float:
        try:
            stamp = datetime.fromisoformat(record["timestamp"])
            return stamp.timestamp() if stamp.tzinfo else 0
        except (KeyError, TypeError, ValueError, OverflowError):
            return 0

    @classmethod
    def rollout_prompt_start(
        cls,
        chunk: bytes,
        offset: int,
        since: float | None,
        prompt: str,
        *,
        allow_pending: bool,
    ) -> CodexPromptStart | None:
        if not chunk.endswith(b"\n"):
            return None
        found = None
        active = None
        started = False
        user_seen = False
        expected = exact_text(prompt)
        if not expected:
            return None
        for line in chunk.splitlines(keepends=True):
            current, offset = offset, offset + len(line)
            try:
                record = json.loads(line)
                item = record["payload"]
                kind = item.get("type")
            except (KeyError, ValueError, TypeError, AttributeError):
                return None
            if record.get("type") == "event_msg" and kind == "task_started":
                if since is not None and cls.rollout_time(record) < since:
                    continue
                if started:
                    return None
                started = True
                turn = item.get("turn_id")
                active = (current, turn) if isinstance(turn, str) and turn else None
                continue
            if cls.rollout_task_end(line):
                active = None
                continue
            if record.get("type") != "response_item" or kind != "message" or item.get("role") != "user":
                continue
            content = item.get("content")
            if not isinstance(content, list) or not all(
                isinstance(part, dict)
                and part.get("type") in ("input_text", "text")
                and isinstance(part.get("text"), str)
                for part in content
            ):
                return None
            said = exact_text("".join(part["text"] for part in content))
            if not found and said.startswith(("<environment_context>", "# AGENTS.md")) and said != expected:
                continue
            if since is not None and cls.rollout_time(record) < since:
                continue
            if user_seen:
                return None
            user_seen = True
            if active and said == expected and item.get("turn_id") in (None, active[1]):
                found = active
            active = None
        if found:
            return CodexPromptStart(*found, matched=True)
        if allow_pending and active and not user_seen:
            return CodexPromptStart(*active, matched=False)
        return None

    @classmethod
    def rollout_prompt(
        cls,
        env: Mapping[str, str],
        cwd: Path,
        thread: str,
        bound_path: str,
        cursor: int | None,
        prefix: str,
        sent_at: float,
        *,
        prompt: str,
        started_at: float,
        now: float,
        allow_pending: bool,
        rollout_head: int = ROLLOUT_HEAD,
        scan_chunk: int = SCAN_CHUNK,
    ) -> tuple[str, CodexPromptStart] | None:
        home = cls.codex_home(env)
        sessions = Path(home).resolve() / "sessions"
        if thread:
            paths = [str(path) for path in sessions.glob(f"*/*/*/rollout-*-{thread}.jsonl")]
        else:
            days = {
                stamp.strftime("%Y/%m/%d")
                for clock_zone in (None, timezone.utc)
                for stamp in (
                    datetime.fromtimestamp(started_at, clock_zone),
                    datetime.fromtimestamp(now, clock_zone) - timedelta(days=1),
                    datetime.fromtimestamp(now, clock_zone),
                )
            }
            paths = [str(path) for day in days for path in (sessions / day).glob("rollout-*.jsonl")]
        if thread and (len(paths) != 1 or paths[0] != os.path.realpath(bound_path) or cursor is None or not prefix):
            return None
        found = None
        for path in paths:
            try:
                if os.path.realpath(path) != path:
                    continue
                if not thread and os.path.getmtime(path) < started_at:
                    continue
                with open(path, "rb") as fh:
                    meta = json.loads(fh.readline(scan_chunk))
                    root = meta["payload"]
                    root_id = str(root.get("id") or "")
                    if meta["type"] != "session_meta" or not UUID_RE.fullmatch(root_id):
                        continue
                    if not path.endswith(f"-{root_id}.jsonl") or (thread and root_id != thread):
                        continue
                    if os.path.realpath(str(root.get("cwd") or "")) != os.path.realpath(str(cwd)):
                        continue
                    if root.get("forked_from_id") or root.get("parent_thread_id") or root.get("source") not in (
                        "cli",
                        "tui",
                    ):
                        continue
                    if thread:
                        if cursor < fh.tell():
                            continue
                        fh.seek(cursor - 1)
                        if fh.read(1) != b"\n":
                            continue
                    elif cls.rollout_time(meta) < started_at:
                        continue
                    start_at = fh.tell()
                    chunk = fh.read(rollout_head + 1)
                    if len(chunk) > rollout_head:
                        continue
                    candidate = cls.rollout_prompt_start(
                        chunk,
                        start_at,
                        sent_at if not thread else None,
                        prompt,
                        allow_pending=bool(thread) and allow_pending,
                    )
                    if candidate and thread:
                        fh.seek(0)
                        if hashlib.sha256(fh.read(cursor)).hexdigest() != prefix:
                            continue
            except (OSError, KeyError, ValueError, TypeError, AttributeError):
                continue
            if candidate:
                if found:
                    return None
                found = (path, candidate)
        return found

    @staticmethod
    def read_totals(path: str) -> dict:
        last: dict = {}
        try:
            with open(path) as fh:
                for line in fh:
                    if "token_count" not in line:
                        continue
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    info = (e.get("payload") or {}).get("info") or {}
                    if isinstance(info.get("total_token_usage"), dict):
                        last = info["total_token_usage"]
        except (OSError, TypeError):
            pass
        return last

    @staticmethod
    def compute_usage(before: dict, after: dict, mode: str) -> dict[str, int | None]:
        usage: dict[str, int | None] = {}
        for k in ("input_tokens", "cached_input_tokens", "output_tokens"):
            previous = before.get(k, 0 if mode == "start" and not before else None)
            current = after.get(k)
            usage[k] = (
                max(0, int(current) - int(previous))
                if current is not None and previous is not None
                else None
            )
        return usage

    def scan_reply_lines(
        self,
        lines: list[bytes],
        *,
        reply_fn: Callable[[bytes], bool],
        turn_id: str,
        prev_replied: bool,
        on_tool: Callable[[dict], None],
        on_text: Callable[[str], None],
        on_empty_message: Callable[[], None],
    ) -> ReplyScanResult:
        replied = False
        turn_end: dict | None = None
        for line in lines:
            tool = self.rollout_tool(line)
            if tool is not None:
                on_tool(tool)
            said = self.rollout_text(line)
            if said:
                on_text(said)
            elif said is not None:
                on_empty_message()
            if reply_fn(line):
                replied = True
                continue
            started = self.rollout_task_start(line)
            if started is not None:
                turn_id = turn_id or started
                continue
            ended = self.rollout_task_end(line)
            if ended is not None:
                ended["output"] = replied or prev_replied
                turn_end = ended
                break
        return ReplyScanResult(replied=replied, turn_id=turn_id, turn_end=turn_end)

    def pre_send_snapshot(
        self,
        *,
        progress_size: Callable[[], int],
        rollout: str,
        meta: Mapping[str, Any],
        sid: str,
    ) -> tuple[int, int | None, str, str, str]:
        before = progress_size()
        thread = str(meta.get("session_id") or sid)
        cursor = before if (rollout or not thread) else None
        bound_path = rollout if thread else ""
        rollout_prefix = ""
        if rollout and cursor is not None:
            with open(rollout, "rb") as fh:
                rollout_prefix = hashlib.sha256(fh.read(cursor)).hexdigest()
        return before, cursor, thread, bound_path, rollout_prefix

    def check_hook_accepted(
        self,
        events: list[dict],
        matches_prompt: Callable[[str], bool],
    ) -> tuple[bool, str]:
        return False, ""

    def find_done_event(
        self,
        events: list[dict],
        *,
        prompt_id: str,
        continuations: Callable[[list[dict]], set[str]],
        reply_in_turn: Callable[[dict], bool],
        is_ours: Callable[[dict], bool],
    ) -> dict | None:
        found = None
        for ev in events:
            if ev.get("type") == "agent-turn-complete" and is_ours(ev):
                found = ev
        return found

    def requires_done_settle(self, event: dict) -> bool:
        return False

    def running_background_tasks(
        self,
        event: dict,
        turn_command_called: Callable[[str], bool],
    ) -> list[str]:
        return []

    def format_start_event(self, session_id: str) -> dict:
        return {"type": "thread.started", "thread_id": session_id, "launch_mode": "interactive"}

    def emit_error_events(
        self,
        session_id: str,
        message: str,
        *,
        emit_init: Callable[[str, str], None],
        emit: Callable[[dict], None],
    ) -> None:
        if session_id:
            emit({"type": "thread.started", "thread_id": session_id, "launch_mode": "interactive"})
        emit({"type": "turn.failed", "error": {"message": message}})

    def dispatch_emit(
        self,
        emit_claude: Callable[[dict], bool],
        emit_codex: Callable[[dict], bool],
        done: dict,
    ) -> bool:
        return emit_codex(done)

    def resolve_bound_session_id(self, journal: Mapping[str, Any], intent: Mapping[str, Any]) -> str | None:
        binding = {"harness": self.harness, "token": intent["token"], "sha256": intent["sha256"]}
        registered = intent.get("session_id")
        session = journal.get("session_id")
        if (
            any(journal.get(field) != value for field, value in binding.items())
            or registered not in (None, "", session)
        ):
            return None
        return session if isinstance(session, str) else None

    @staticmethod
    def _evidence_unstable(
        driver: RecoveryDriver,
        rollout: str,
        raw: bytes,
        native: list[dict],
        sleep_fn: Callable[[float], None],
    ) -> str | None:
        if driver.window_state() == "alive":
            if driver.busy():
                return "native-running-or-incomplete"
            sleep_fn(driver.t["settle"])
            try:
                changed = driver.busy() or Path(rollout).read_bytes() != raw
            except OSError:
                return "native-evidence-changing"
            if changed:
                return "native-evidence-changing"
        if driver.read_events() != native:
            return "native-evidence-changing"
        return None

    def recover_failed_turn(
        self,
        driver: RecoveryDriver,
        journal: dict,
        native: list[dict],
        sid: str,
        intent: dict,
        *,
        sleep_fn: Callable[[float], None],
        persist_fn: Callable[[], None],
    ) -> str | None:
        cursor, rollout = journal.get("rollout_cursor"), journal.get("rollout")
        if type(cursor) is not int or cursor < 0 or not rollout:
            return None
        try:
            raw = Path(rollout).read_bytes()
        except OSError:
            return None
        if len(raw) < cursor or hashlib.sha256(raw[:cursor]).hexdigest() != journal.get("rollout_prefix"):
            return None
        starts: list[tuple[int, str]] = []
        users: list[tuple[int, str]] = []
        ends: list[tuple[int, dict, dict | None]] = []
        try:
            for index, line in enumerate(raw[cursor:].splitlines()):
                if not line.strip():
                    continue
                if driver.codex_turn_aborted(line) is not None or driver.codex_reply(line):
                    return None
                started = driver.codex_task_start(line)
                if started is not None:
                    starts.append((index, started))
                    continue
                text = self.rollout_user_text(line)
                if text is not None:
                    users.append((index, text))
                    continue
                if b'"task_complete"' in line:
                    payload = json.loads(line).get("payload") or {}
                    ends.append((index, payload, driver.codex_task_end(line)))
        except (ValueError, AttributeError):
            return None
        if len(starts) != 1 or len(users) != 1 or len(ends) != 1:
            return None
        (s_at, turn), (u_at, text), (e_at, payload, end) = starts[0], users[0], ends[0]
        if (
            not turn
            or not s_at < u_at < e_at
            or exact_text(text) != exact_text(intent["prompt"])
            or end is None
            or not end["error"]
            or end["message"]
            or not self.typed_error(payload.get("error"))
            or payload.get("turn_id") != turn
            or (journal.get("turn_id") and journal["turn_id"] != turn)
        ):
            return None
        driver.meta = dict(journal.get("meta") or {})
        driver.prompt, driver.turn_id = intent["prompt"], turn
        driver.rollout, driver.scan_from = rollout, cursor
        if driver.rollout_thread() != sid:
            return None
        unstable = self._evidence_unstable(driver, rollout, raw, native, sleep_fn)
        if unstable is not None:
            return unstable
        why = "no model output; " + end["error"]
        driver.emit_codex(
            {
                "event": {
                    "type": "agent-turn-complete",
                    "thread-id": sid,
                    "turn-id": turn,
                    "last-assistant-message": "",
                    "no-reply": why,
                },
                "totals": journal.get("totals") or {},
            }
        )
        driver.emit(
            {
                "type": "mesh_runner.prompt_ack",
                "token": intent["token"],
                "sha256": intent["sha256"],
                "recovered_from": "codex.session-rollout-failed-turn",
            }
        )
        persist_fn()
        return "completed"

    def recover_turn(
        self,
        driver: RecoveryDriver,
        journal: dict,
        native: list[dict],
        base: int,
        sid: str,
        intent: dict,
        *,
        sleep_fn: Callable[[float], None],
        persist_fn: Callable[[], None],
        driver_error_cls: type[Exception],
    ) -> str:
        notes = [e for e in native[base:] if e.get("type") == "agent-turn-complete" and e.get("thread-id") == sid]
        if not any(e.get("type") == "agent-turn-complete" for e in native[base:]):
            failed = self.recover_failed_turn(
                driver,
                journal,
                native,
                sid,
                intent,
                sleep_fn=sleep_fn,
                persist_fn=persist_fn,
            )
            if failed is not None:
                return failed
        expected = exact_text(intent["prompt"])
        ours = [
            e
            for e in notes
            if e.get("turn-id")
            and isinstance(e.get("input-messages"), list)
            and e["input-messages"]
            and isinstance(e["input-messages"][-1], str)
            and exact_text(e["input-messages"][-1]) == expected
        ]
        if len(ours) != 1:
            return TAKEN_THEN_FAILED if not ours and journal.get("phase") == "accepted" else "codex-acceptance-unproven"
        end = ours[0]
        if notes != [end]:
            return "later-native-prompt"
        if journal.get("turn_id") and journal["turn_id"] != end["turn-id"]:
            return "codex-turn-mismatch"
        cursor, rollout = journal.get("rollout_cursor"), journal.get("rollout")
        if type(cursor) is not int or cursor < 0 or not rollout:
            return "codex-rollout-unbound"
        raw = Path(rollout).read_bytes()
        if len(raw) < cursor or hashlib.sha256(raw[:cursor]).hexdigest() != journal.get("rollout_prefix"):
            return "codex-rollout-cursor-mismatch"
        lines = raw[cursor:].splitlines()
        starts = [s for line in lines if (s := driver.codex_task_start(line)) is not None]
        ends = [e for line in lines if (e := driver.codex_task_end(line)) is not None]
        if starts != [end["turn-id"]] or len(ends) != 1 or ends[0]["error"]:
            return "codex-native-turn-incomplete"
        if ends[0]["message"] != end.get("last-assistant-message"):
            return "codex-native-result-mismatch"
        driver.meta = dict(journal.get("meta") or {})
        driver.prompt, driver.turn_id = intent["prompt"], end["turn-id"]
        driver.rollout, driver.scan_from = rollout, cursor
        if driver.rollout_thread() != sid:
            return "codex-native-session-mismatch"
        unstable = self._evidence_unstable(driver, rollout, raw, native, sleep_fn)
        if unstable is not None:
            return unstable
        driver.emit_codex({"event": end, "totals": journal.get("totals") or {}})
        driver.emit(
            {
                "type": "mesh_runner.prompt_ack",
                "token": intent["token"],
                "sha256": intent["sha256"],
                "recovered_from": "codex.session-turn-notify-rollout",
            }
        )
        persist_fn()
        return "completed"


CLAUDE_DIALECT = ClaudeInteractiveDialect()
CODEX_DIALECT = CodexInteractiveDialect()

INTERACTIVE_DIALECTS: Mapping[str, InteractiveDialect] = MappingProxyType({
    "claude": CLAUDE_DIALECT,
    "codex": CODEX_DIALECT,
})


def get_interactive_dialect(harness: str) -> InteractiveDialect:
    """Return the interactive dialect for ``harness``, failing closed on unsupported harnesses."""
    key = harness if isinstance(harness, str) else ""
    dialect = INTERACTIVE_DIALECTS.get(key)
    if dialect is None:
        raise ValueError(f"unsupported interactive harness: {harness!r}")
    return dialect
