"""One turn in an interactive harness session (see interactive.py).

    python3 tui_driver.py --harness claude|codex --agent A --state DIR --tmux BIN
        --max-sessions N --cwd DIR --session ID --mode start|resume --key ATTEMPT -- <harness argv>

The prompt arrives on stdin; the turn's events go to stdout (the runner points stdout at
the turn log), in the format of the headless adapters, so the runner parses them
unchanged. Exit 0 when the harness ended its turn, 1 otherwise (the events say why).
SIGTERM/SIGINT interrupt the turn (Escape in the session); the session itself stays and
no result is written, so the runner treats the turn as cut off.
"""
from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import shlex
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

if __package__ in (None, ""):                         # run as a file by the runner
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mesh_runner.adapters import registry as adapters_registry  # noqa: E402
from mesh_runner.adapters.base import STAMP_V2, precise_stamp  # noqa: E402
from mesh_runner.adapters.interactive_dialect import (  # noqa: E402
    ADD_DIR_RE as ADD_DIR_RE,
    AUTH_RE as AUTH_RE,
    BUSY_RE as BUSY_RE,
    CLAUDE_DIALECT,
    CODEX_DIALECT,
    CODEX_MODEL_ITEMS as CODEX_MODEL_ITEMS,
    CODEX_QUEUED_INPUT_RE as CODEX_QUEUED_INPUT_RE,
    CODEX_QUOTA_ADVISORY_RE as CODEX_QUOTA_ADVISORY_RE,
    CODEX_READY_RE as CODEX_READY_RE,
    CODEX_RESUMING_RE as CODEX_RESUMING_RE,
    CODEX_STARTUP_RE as CODEX_STARTUP_RE,
    CODEX_TOOL_ITEMS as CODEX_TOOL_ITEMS,
    CODEX_USAGE_TIP_RE as CODEX_USAGE_TIP_RE,
    CURSOR_RE as CURSOR_RE,
    IDLE_ROW_RE as IDLE_ROW_RE,
    LIMIT_LEFT_RE as LIMIT_LEFT_RE,
    LIMIT_NOTICE_LINES as LIMIT_NOTICE_LINES,
    LIMIT_NOTICE_RE as LIMIT_NOTICE_RE,
    LIMIT_RE as LIMIT_RE,
    MAIN_ROW_RE as MAIN_ROW_RE,
    NATIVE_LIMIT_NOTICE_RE as NATIVE_LIMIT_NOTICE_RE,
    PASTE_WRAP_RE as PASTE_WRAP_RE,
    PROCESS_START_SLACK,
    PROMPT_RULE_RE as PROMPT_RULE_RE,
    ROLLOUT_HEAD,
    ROLLOUT_TAIL,
    SCAN_CHUNK,
    SESSION_ARGS as SESSION_ARGS,
    STARTUP_MENUS,
    STARTUP_MENU_KEYS,
    STARTUP_TAIL_LINES as STARTUP_TAIL_LINES,
    STATUS_LINE_RE as STATUS_LINE_RE,
    TASK_NOTIFICATION_RE as TASK_NOTIFICATION_RE,
    TASK_ROW_RE as TASK_ROW_RE,
    TRUST_RE,
    TURN_COMMAND_RE as TURN_COMMAND_RE,
    UPDATE_RE,
    CodexPromptStart,
    InteractiveDialect,
    background_agents as background_agents,
    banner as dialect_banner,
    claude_live_start,
    codex_live_start,
    describe_menu,
    exact_text,
    is_busy,
    limit_notice,
    menu_identity,
    quota_menu_footer,
    said_text as _said,
    squash_text as _squash,
)

_claude_live_start = claude_live_start
_codex_live_start = codex_live_start
_quota_menu_footer = quota_menu_footer
_exact = exact_text

from mesh_runner.interactive import (BACKGROUND_WAIT_MINUTES, CHAT_PREFIX, GUARD, HOOK, HOST_WAIT_EVENT,  # noqa: E402
                                     PATH_GUARD_ENV, Tmux, forget, pid_alive,
                                     read_own_meta, read_meta, session_name, write_meta, write_progress,
                                     read_delivery, write_delivery, reclaim_memory)
from mesh_runner import path_guard  # noqa: E402
from mesh_runner import limit_hold  # noqa: E402
from mesh_runner.lane_write_policy import LaneWritePolicy  # noqa: E402

ENV_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# markers of a parent Claude Code session: inherited, they make the child think it is a
# nested session (no transcript); never part of a lane's own configuration
SCRUB_ENV = re.compile(r"^(CLAUDECODE|CLAUDE_CODE_(ENTRYPOINT|CHILD_SESSION\w*|SSE_PORT|SESSION_ID|PARENT\w*))$")
# Codex exits with status 1 when its own account check times out during start-up
# ("account/read failed during TUI bootstrap: ... workspace routing discovery timed out").
# This can happen with or without a proxy.
BOOTSTRAP_RE = re.compile(r"^Error: .*failed during TUI bootstrap", re.I)
PANE_DEAD_RE = re.compile(r"^Pane is dead\b")
BOOTSTRAP_RETRIES = 2
# seconds between a start-up exit and the next start, doubled per retry: the account check that timed out
# can be a host-load symptom, and an immediate restart meets the
# same load
BOOTSTRAP_BACKOFF = 15.0


def load_average() -> str:
    """The host's 1-minute load average with the CPU count, for an error message ("?" when unknown)."""
    try:
        return "%.1f on %d CPUs" % (os.getloadavg()[0], os.cpu_count() or 0)
    except (OSError, AttributeError):
        return "?"


class DriverError(Exception):
    def __init__(self, message: str, close: bool = False):
        super().__init__(message)
        self.close = close                     # the window is unusable: close it


class HostBusy(DriverError):
    """The window was not started: the host had no room for it (every slot of the cap busy, or the memory floor)
    for the whole wait. Nothing was started or pasted, so the same turn can be driven again."""


class Cancelled(Exception):
    pass


class Driver:
    def __init__(self, harness: str, agent: str, state: Path, tmux: Tmux, max_sessions: int, cwd: Path,
                 session_id: str, mode: str, key: str, argv: list[str], out=None, env: dict | None = None,
                 python: str | None = None, clock=time.time, sleep=time.sleep, timeouts: dict | None = None,
                 memory_floor: tuple[float, float] = (0.0, 0.0), memory_reader=None,
                 memory_evict_at: tuple[float, float] = (0.0, 0.0),
                 pane_policy: LaneWritePolicy | None = None, fresh_pane: bool = False,
                 fast_reserve: int = 0, work_class: str = "standard"):
        self.harness, self.agent, self.dir = harness, agent, Path(state)
        _ = self.dialect
        # (hold free %, hold swap MB) of the runner's memory gate: no window starts while the host is under it
        self.memory_floor = (float(memory_floor[0]), float(memory_floor[1]))
        self.memory_evict_at = memory_evict_at
        self.memory_reader = memory_reader
        self.tmux, self.max_sessions, self.cwd = tmux, max_sessions, Path(cwd)
        self.fast_reserve, self.work_class = fast_reserve, work_class
        self.pane_policy = pane_policy
        if fresh_pane and pane_policy is None:
            raise ValueError("a fresh admission pane requires a verified write policy")
        self.fresh_pane = fresh_pane
        self.fresh_pane_started = False
        self.sid, self.mode, self.key, self.argv = session_id, mode, key, list(argv)
        self.out = out or sys.stdout
        self.env = {k: v for k, v in dict(os.environ if env is None else env).items() if not SCRUB_ENV.match(k)}
        self.prompt_intent = self.env.pop("_MESH_RUNNER_PROMPT_INTENT", "")
        # ensure_session started a new window on a resumed session: until our paste its screen is the
        # session's drawn history, not this account's state (see live_limit_notice)
        self.resumed_history = False
        self.codex_send_started = False
        self.prompt_sha256 = self.env.pop("_MESH_RUNNER_PROMPT_SHA256", "")
        # The session's working copies moved: the runner kept it only because this launch installs the
        # path guard. Read the map now, before a window rebuild's forget() drops the file; it is written
        # back when the window starts. None: named but unreadable, so the window must not start.
        self.moves_file = self.env.pop(PATH_GUARD_ENV, "")
        self.moves = self.read_moves()
        self.python = python or sys.executable
        self.clock, self.sleep = clock, sleep
        self.wall = lambda: datetime.now().astimezone()   # the host's local time, the zone a notice speaks
        self.t = {"ready": 180, "accept": 30, "poll": 1.0, "scan": 15, "interrupt": 6, "settle": 1.5,
                  # Codex: how long a queued prompt may wait for the harness to finish starting
                  "startup_wait": 300, "bootstrap_backoff": BOOTSTRAP_BACKOFF,
                  "idle": 30, "stop_wait": 45, "beat": 5,
                  "cap_wait": 300, "cap_poll": 5, "busy_wait": 1800, "paste": 5,
                  # before a prompt goes into a session whose background agents still run (0 = do not wait)
                  "background_wait": BACKGROUND_WAIT_MINUTES * 60, "background_poll": 2.0, "background_settle": 10,
                  **(timeouts or {})}
        # a chat answers a person who waits: its first idle re-sample comes soon, not after a full settle
        self.t.setdefault("first_settle", 0.3 if str(key).startswith("chat-") else self.t["settle"])
        self.session = session_name(agent)
        self.target = f"={self.session}:={key}"
        self.events = self.dir / f"{key}.events.jsonl"
        self.cancelled = False
        self.prompt = ""
        self.prompt_id = ""
        self.turn_offset = 0
        self.meta: dict = {}
        # where the turn stands, for the runner's watchdog (see interactive.PHASES)
        self.progress = {"pid": os.getpid(), "phase": "launcher", "started": self.clock(), "progress_at": self.clock(),
                         "updated": 0.0, "size": 0, "external_wait": False,
                         # the prompt is held while the session's background agents run (wait_background);
                         # released_at: when that hold ended (0 = never held)
                         "held": False, "released_at": 0.0}
        self.beat_at = 0.0
        self.sent_size = -1            # the transcript's size when the prompt was accepted; -1 = not accepted yet
        self.scan_from = 0             # first transcript byte not yet searched for a reply
        self.skipping = False          # scan_from is inside a line longer than one read
        self.rollout = ""
        self.native_bound = False
        self.replied = False           # Codex: a model record was seen since the prompt was accepted
        self.turn_end: dict | None = None   # Codex: the task_complete of our turn, read from the rollout
        self.turn_id = ""              # Codex: the turn our prompt started, from the rollout's task_started
        self.said: list[str] = []      # Codex: the assistant messages of our turn already written out
        self.said_last = False         # Codex: the last message record read was written out, none skipped since
        # Claude: transcript records written out while the turn runs (stream_claude), by uuid
        self.streamed: set[str] = set()
        self.live_from = 0             # first transcript byte stream_claude has not read
        self.live_turn: list[dict] | None = None   # records from our prompt on, None until it is found
        self.init_sent = False

    @property
    def dialect(self) -> InteractiveDialect:
        dialect = adapters_registry.interactive_dialect(self.harness)
        if dialect is None:
            raise ValueError(f"unsupported interactive harness: {self.harness!r}")
        return dialect

    # ------------------------------------------------------------------ helpers
    def emit(self, event: dict) -> None:
        self.out.write(json.dumps(event, ensure_ascii=False) + "\n")
        self.out.flush()

    def save(self) -> None:
        write_meta(self.dir, self.key, self.meta)

    def delivery_phase(self, phase: str, **facts) -> None:
        if not self.prompt_intent:
            return
        journal = read_delivery(self.dir, self.key)
        if journal.get("token") != self.prompt_intent or journal.get("sha256") != self.prompt_sha256:
            raise DriverError("interactive delivery journal identity mismatch")
        if phase == "send-intent" and self.require_pane_policy() is not None:
            facts["pane_policy_identity"] = self.meta["pane_policy_identity"]
            if self.fresh_pane:
                if not self.fresh_pane_started:
                    raise DriverError("fresh admission pane unconfirmed", close=True)
                facts["fresh_pane"] = True
        write_delivery(self.dir, self.key, {**journal, **facts, "phase": phase})

    def native_binding(self) -> dict:
        """Facts a fresh Codex session only has once its prompt is taken: the thread id and rollout
        bind the journal, so a crash before our own ACK can still be proven from native evidence.
        The rollout may appear after acceptance; the turn loop asks again until both are bound."""
        if not self.dialect.supports_late_native_binding or not self.prompt_intent or self.native_bound:
            return {}
        journal = read_delivery(self.dir, self.key)
        facts = {}
        thread = self.rollout_thread() or self.meta.get("session_id") or self.sid
        if thread and not journal.get("session_id"):
            facts["session_id"] = thread
        if self.rollout and not journal.get("rollout"):
            with open(self.rollout, "rb") as fh:
                facts.update(rollout=self.rollout, rollout_cursor=self.scan_from,
                             rollout_prefix=hashlib.sha256(fh.read(self.scan_from)).hexdigest())
        bound = {**journal, **facts}
        self.native_bound = bool(bound.get("session_id") and bound.get("rollout"))
        return facts

    def bind_native_late(self) -> None:
        if not self.dialect.supports_late_native_binding or self.native_bound or not self.prompt_intent:
            return
        self.progress_size()                    # finds a fresh session's rollout once its prompt is in it
        facts = self.native_binding()
        if facts:
            self.delivery_phase(read_delivery(self.dir, self.key).get("phase", "accepted"), **facts)

    def check_cancel(self) -> None:
        if self.cancelled:
            raise Cancelled()

    def read_events(self) -> list[dict]:
        out = []
        try:
            with open(self.events, "rb") as fh:
                for raw in fh:
                    try:
                        out.append(json.loads(raw))
                    except ValueError:
                        continue
        except FileNotFoundError:
            pass
        return out

    def pane(self, lines: int = 60) -> str:
        res = self.tmux.run("capture-pane", "-p", "-t", self.target, "-S", f"-{lines}")
        return res.stdout if res.returncode == 0 else ""

    def screen(self) -> str:
        res = self.tmux.run("capture-pane", "-p", "-t", self.target)
        return res.stdout if res.returncode == 0 else ""

    def busy(self) -> bool:
        return is_busy(self.screen())

    def starting(self, screen: str | None = None) -> bool:
        """Codex has not finished starting: "Resuming session…" or "Waiting for startup" in the last
        lines of the screen. Never true for Claude, whose readiness is the SessionStart hook."""
        return self.dialect.is_starting(self.screen() if screen is None else screen)

    def background(self, screen: str | None = None) -> list[str]:
        """Background agents the session shows as running (Claude Code only)."""
        if not self.dialect.supports_background_agents:
            return []
        return self.dialect.background_agents(self.screen() if screen is None else screen)

    def window_state(self) -> str:
        """absent / dead / alive"""
        res = self.tmux.run("list-panes", "-t", self.target, "-F", "#{pane_dead}")
        if res.returncode != 0:
            return "absent"
        return "dead" if "1" in res.stdout.split() else "alive"

    def digest(self) -> str:
        """What decides that a live window cannot take this turn: the whole environment
        (account, tokens, home) and the harness command line (model, effort, flags),
        never the session id. Values are hashed, never stored."""
        argv = self.dialect.strip_session_argv(self.argv)
        env = [f"{k}={self.env[k]}" for k in sorted(self.env)]
        # a window started without this map's guard (or with another map) cannot take the turn
        guard = ["--path-guard", str(self.moves)] if self.moves_file else []
        boundary = [self.pane_policy.profile, str(self.pane_policy.witness)] if self.pane_policy else []
        return hashlib.sha256("\0".join(env + ["--"] + argv + guard + boundary).encode()).hexdigest()[:16]

    def died_in_bootstrap(self) -> str:
        """The harness's start-up error line when the window died before taking our prompt
        ("" otherwise). Only then is a new window safe: the prompt was never accepted, the
        process exited non-zero and its LAST output line is the start-up error, so the
        phrase inside a prompt or in later output does not count."""
        # A bootstrap diagnostic can arrive after the frame has entered the PTY.
        # From that point even a dead pane cannot prove that the input was lost.
        if self.prompt_taken or self.codex_send_started:
            return ""
        res = self.tmux.run("list-panes", "-t", self.target, "-F", "#{pane_dead} #{pane_dead_status}")
        dead, _, status = (res.stdout.split("\n")[0] if res.returncode == 0 else "").partition(" ")
        if dead != "1" or status.strip() in ("", "0"):
            return ""
        lines = [x.strip() for x in self.pane(200).splitlines() if x.strip()]
        lines = [x for x in lines if not PANE_DEAD_RE.match(x)]
        return lines[-1] if lines and BOOTSTRAP_RE.search(lines[-1]) else ""

    def tail(self, lines: int = 8) -> str:
        text = [x for x in self.pane(40).splitlines() if x.strip()]
        return " | ".join(x.strip() for x in text[-lines:])[:400]

    def rollout_open(self) -> bool:
        """Codex: the rollout's last task event is a task_started with no task_complete after it, i.e. a
        turn is running whatever the screen shows. Read backwards in ROLLOUT_TAIL blocks until a task
        event turns up, so a long task whose start is far behind its output is still found."""
        if not self.rollout:
            return False
        try:
            with open(self.rollout, "rb") as fh:
                pos = fh.seek(0, os.SEEK_END)
                rest = b""
                while pos > 0:
                    step = min(ROLLOUT_TAIL, pos)
                    pos -= step
                    fh.seek(pos)
                    lines = (fh.read(step) + rest).split(b"\n")
                    rest = lines[0] if pos > 0 else b""     # the first line of a block may be cut
                    for line in reversed(lines[1:] if pos > 0 else lines):
                        if self.codex_task_end(line) is not None:
                            return False
                        if self.codex_task_start(line) is not None:
                            return not self.task_predates_pane(line)
        except OSError:
            return False
        return False

    def pane_started(self) -> float:
        """Epoch seconds at which the process in our pane started; 0 when it cannot be read (no pane,
        dead pane, a platform without a precise start time)."""
        res = self.tmux.run("display-message", "-p", "-t", self.target, "#{pane_pid}")
        pid = res.stdout.split("\n")[0].strip() if res.returncode == 0 else ""
        stamp = precise_stamp(int(pid)) if pid.isdigit() else ""
        try:
            return float(stamp[len(STAMP_V2):]) if stamp.startswith(STAMP_V2) else 0.0
        except ValueError:
            return 0.0

    def task_predates_pane(self, line: bytes) -> bool:
        """The open task_started was written before the Codex process in our pane started. A resumed
        Codex never continues the task of an earlier process, so that task_started is the leftover of a
        process that died mid-turn: nothing will ever end it, and counting it as a running turn would keep
        later turns on the thread waiting busy_wait and failing ("the session stayed busy").
        A task younger than the process, or either time unknown, stays a running turn (fail-safe)."""
        try:
            at = datetime.fromisoformat(str(json.loads(line).get("timestamp"))).timestamp()
        except (ValueError, TypeError, AttributeError, OverflowError):
            return False
        started = self.pane_started()
        return bool(started) and at < started - PROCESS_START_SLACK

    def wait_idle(self, seconds: float) -> bool:
        """The session shows no running turn and its transcript stopped growing. Codex: the file it
        appends to is the rollout (``transcript_size`` is 0 for it, which settles at once), and an
        open task in it is a running turn even when the screen shows no spinner."""
        deadline = self.clock() + seconds
        last = None
        dialect = self.dialect
        check_post_start_ready = (
            (self.resumed_history and dialect is CODEX_DIALECT)
            or dialect.needs_post_start_ready_check(self.mode, bool(self.meta.get("session_id") or self.sid))
        )
        while self.clock() < deadline:
            self.check_cancel()
            self.beat()
            if check_post_start_ready:
                screen = self.screen()
                # The composer can be drawn before Codex opens its startup trust menu.
                if dialect.startup_menu_open(screen) or self.starting(screen):
                    self.wait_ready()
                    last = None
                    continue
            size = dialect.idle_progress_size(
                progress_size=self.progress_size,
                transcript_size=self.transcript_size,
            )
            if not self.busy() and size == last and not (dialect.tracks_rollout and self.rollout_open()):
                return True
            first = last is None
            last = size
            self.sleep(min(self.t["first_settle"], self.t["settle"]) if first else self.t["settle"])
        return False

    # ------------------------------------------------------------------ progress
    def progress_size(self) -> int:
        """Size of the file the harness appends to while it works: Claude's transcript, Codex's rollout."""
        if not self.dialect.tracks_rollout:
            return self.transcript_size()
        if not self.rollout or not os.path.exists(self.rollout):
            thread = self.meta.get("session_id") or self.sid
            self.rollout = self.codex_rollout(thread) if thread else self.fresh_rollout()
        try:
            return os.path.getsize(self.rollout) if self.rollout else 0
        except OSError:
            return 0

    def reply_started(self, size: int) -> bool:
        """The harness wrote a reply after it accepted our prompt: Claude, an assistant record in
        the transcript (``claude_reply``); Codex, a model-written record in the rollout
        (``codex_reply``). The echo of our prompt, session and context records never count.
        Only complete lines appended since the last look are parsed, at most SCAN_CHUNK bytes per
        call; a line longer than that counts as output and is skipped through, never parsed."""
        dialect = self.dialect
        path = dialect.progress_path(self.meta, self.rollout)
        if not path or size <= self.scan_from:
            return False
        try:
            with open(path, "rb") as fh:
                while True:
                    fh.seek(self.scan_from)
                    chunk = fh.read(min(SCAN_CHUNK, size - self.scan_from))
                    if not self.skipping:
                        break
                    nl = chunk.find(b"\n")        # inside an over-long line: find where it ends
                    if nl < 0:
                        self.scan_from += len(chunk)
                        if self.scan_from >= size or not chunk:
                            return False
                        continue
                    self.scan_from += nl + 1
                    self.skipping = False
                    chunk = chunk[nl + 1:]
                    break
        except OSError:
            return False
        if not chunk:
            return False
        end = chunk.rfind(b"\n") + 1                    # a trailing partial line waits for its newline
        if end == 0 and len(chunk) >= SCAN_CHUNK:
            # A record longer than one read. Its fragment is not parsed, and parsing does not resume in
            # the middle of it (self.skipping carries on to its newline). It counts as output: only model
            # text or tool results that follow a model reply grow that large, our prompt echo is small, and
            # a false "no first output" would cut a working turn, the dangerous direction for a watchdog.
            self.scan_from += len(chunk)
            self.skipping = True
            self.said_last = False      # the skipped record may be a message: the last one said is not the last one
            return True
        self.scan_from += end
        lines = chunk[:end].splitlines()
        scan = dialect.scan_reply_lines(
            lines,
            reply_fn=self.codex_reply if dialect.tracks_rollout else self.claude_reply,
            turn_id=self.turn_id,
            prev_replied=self.replied,
            on_tool=lambda tool: self.emit({"type": "item.completed", "item": {"type": "tool_call", **tool}}),
            on_text=self.emit_codex_text,
            on_empty_message=lambda: setattr(self, "said_last", False),
        )
        self.turn_id = scan.turn_id
        if scan.turn_end is not None:
            self.turn_end = scan.turn_end
        self.replied = self.replied or scan.replied
        return scan.replied

    @staticmethod
    def claude_reply(line: bytes) -> bool:
        """A transcript line whose top-level ``type`` is ``assistant``. The record is parsed, never
        searched for text: a user record may quote the marker."""
        return CLAUDE_DIALECT.is_reply_line(line)

    @staticmethod
    def codex_reply(line: bytes) -> bool:
        """A rollout line the model wrote: an assistant message, reasoning, or a tool call. The user and
        developer messages (our prompt and the harness context), session_meta, event_msg, turn_context
        and token records are not."""
        return CODEX_DIALECT.is_reply_line(line)

    @staticmethod
    def codex_text(line: bytes) -> str | None:
        """The text of a rollout line that is an assistant message (its output_text parts, '' when it has
        none). None for any other line."""
        return CODEX_DIALECT.rollout_text(line)

    @staticmethod
    def codex_tool(line: bytes) -> dict | None:
        """A rollout line that is a tool call of the model: its call id and tool name, never its input.
        None for any other line."""
        return CODEX_DIALECT.rollout_tool(line)

    @staticmethod
    def codex_task_start(line: bytes) -> str | None:
        """The rollout's ``task_started``: the id of the turn it opens ('' when it names none). None for
        any other line."""
        return CODEX_DIALECT.rollout_task_start(line)

    @staticmethod
    def codex_task_end(line: bytes) -> dict | None:
        """The rollout's ``task_complete``, which Codex writes when a task ends, however it ends: with
        ``message`` (its final agent message, may be empty) and ``error`` (a short description, or
        ''). None for any other line. The caller reads only lines after our prompt was accepted, so an
        earlier task's end is never seen here."""
        return CODEX_DIALECT.rollout_task_end(line)

    @staticmethod
    def codex_turn_aborted(line: bytes) -> dict | None:
        """An interrupted Codex turn (Escape) writes no ``task_complete``: its only trace is a developer
        message ``<turn_aborted>`` (or an ``event_msg`` of type ``turn_aborted`` in newer builds). It ends
        the turn like a task end, else ``rollout_open`` stays true for good and the chat's next message
        is held for a turn that never finishes."""
        return CODEX_DIALECT.rollout_turn_aborted(line)

    def beat(self, phase: str = "", force: bool = False, moved: bool = False) -> None:
        """Tell the runner where the turn stands (interactive.PHASES). ``progress_at`` moves when the
        phase changes, the harness's file grows or the caller says so (``moved``); ``external_wait``
        says the screen shows a running tool, a background task or agent, or a spinner, or the prompt
        is held for background agents, i.e. the silence is the agent waiting on something.
        Never raises: reporting must not end a turn."""
        now = self.clock()
        changed = bool(phase) and phase != self.progress["phase"]
        if changed:
            self.progress["phase"] = phase
        changed = changed or moved
        if not (force or changed) and now - self.beat_at < self.t["beat"]:
            return
        self.beat_at = now
        try:
            size = self.progress_size()
            if size != self.progress["size"]:
                changed = changed or size > self.progress["size"]
                self.progress["size"] = size
            if self.dialect.should_poll_reply(self.progress["phase"]):
                # Codex's rollout is read to the end of the turn too: its task_complete is the end signal
                if self.reply_started(size) and self.progress["phase"] == "sent":
                    self.progress["phase"], changed = "output", True
                if self.turn_end is not None:            # the turn is over: nothing left for the watchdog to judge
                    self.progress["phase"], changed = "done", True
            if changed:
                self.progress["progress_at"] = now
            self.progress["external_wait"] = self.progress["phase"] != "done" and (
                self.progress["held"] or self.busy() or bool(self.background()))
            self.progress["updated"] = now
            write_progress(self.dir, self.key, self.progress)
        except Exception:                                # noqa: BLE001 - see the docstring
            pass

    # ------------------------------------------------------------------ session
    def read_moves(self) -> str | None:
        """The raw map of moved working copies ("" when the runner named none, None when it named one that
        cannot be read). Kept raw: the guard, not the driver, judges its content."""
        if not self.moves_file:
            return ""
        try:
            return Path(self.moves_file).read_text()
        except (OSError, UnicodeDecodeError):
            return None

    def guard_hooks(self) -> dict:
        """The PreToolUse entry that refuses tool calls naming a moved-away working copy, for every tool;
        {} when the session has no moves. The map file is (re)written first: a window rebuild forgot it."""
        if not self.moves_file:
            return {}
        if self.moves is None:
            raise DriverError("the map of moved working copies is missing; the session is not started "
                              "without its path guard", close=True)
        path_guard.write_text(Path(self.moves_file), self.moves)
        guard = " ".join(shlex.quote(x) for x in (self.python, str(GUARD), self.moves_file))
        return {"PreToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": guard}]}]}

    def harness_argv(self) -> list[str]:
        return self.dialect.build_harness_argv(
            self.argv,
            python=self.python,
            hook_path=HOOK,
            events_path=self.events,
            settings_path=self.dir / f"{self.key}.settings.json",
            cwd=self.cwd,
            guard_hooks=self.guard_hooks,
        )

    @contextlib.contextmanager
    def host_lock(self):
        """One window start at a time on this host (all agents of this runner): the session
        cap is checked and the window created under it, so parallel starts cannot exceed it."""
        path = self.dir.parent / ".start.lock"
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def make_room(self, *, reuse: bool = False) -> bool:
        """At most max_sessions runner windows on this host, chats included: close the
        card window idle longest. A chat window counts against the cap but is never closed from here,
        it is the chat pool's (idle minutes, per-agent and host limits). Editor-job leases count against the cap too
        (see host_admission), so a window start and an editor admission cannot both take the last slot.

        The tmux server is shared by every runner instance on the host (the fleet runner, test runners),
        and each keeps its window metadata under its own state root. A window is a candidate only when
        its metadata exists and parses under THIS root: that proves the window is ours and tells whether
        it is busy. A window without readable metadata is unknown (another runner's, possibly mid-turn)
        and is never closed, it only counts against the cap. False when the cap is reached and no window
        of ours is provably idle."""
        from mesh_runner.host_admission import make_room
        return make_room(self.tmux, self.dir.parent, self.max_sessions, own_key=self.key, read_own_meta=read_own_meta,
                         pid_alive=pid_alive, forget=forget, chat_prefix=CHAT_PREFIX,
                         fast_reserve=getattr(self, "fast_reserve", 0),
                         work_class=getattr(self, "work_class", "standard"),
                         reuse_session=self.session if reuse else "")

    def memory_short(self) -> str:
        """The host reading under the memory floor right now ("" when there is room or no floor). A start into an
        exhausted swap is slower than the prompt's accept wait: resumed sessions could miss
        their prompt and leave their delivery unproven."""
        free_pct, swap_mb = self.memory_floor
        if free_pct <= 0 and not any(self.memory_evict_at):
            return ""
        from mesh_runner import hostmem
        read = self.memory_reader or hostmem.read_memory_sample
        try:
            reading = read()
        except Exception:
            return ""
        thresholds = hostmem.Thresholds(hold_free_pct=free_pct, hold_swap_mb=swap_mb)

        def under_pressure(sample):
            return hostmem.eviction_pressure(sample, thresholds, self.memory_evict_at)

        if under_pressure(reading):
            state = self.dir.parent.parent
            reading = reclaim_memory(self.tmux, state / "runner.sqlite", state, reading, read, under_pressure,
                                     own_key=self.key, locked=True,
                                     report=lambda msg, *args: print(msg % args, file=sys.stderr, flush=True))
        return hostmem.short_reading(reading[0], reading[1], thresholds)

    def new_window(self, command: list[str], *, event_file: Path | None = None) -> None:
        """Create the window; a session another driver creates or kills meanwhile is retried."""
        if self.pane_policy is not None:
            command = self.pane_policy.command(command, event_file=event_file)
        # remain-on-exit in the same tmux command: a harness that dies at once leaves its
        # last screen behind for the error, instead of a window that is simply gone
        keep = [";", "set-option", "-w", "-t", self.target, "remain-on-exit", "on"]
        err = ""
        for _ in range(6):
            if self.tmux.run("has-session", "-t", f"={self.session}").returncode == 0:
                res = self.tmux.run("new-window", "-d", "-t", f"={self.session}:", "-n", self.key,
                                    "-c", str(self.cwd), *command, *keep)
            else:
                res = self.tmux.run("new-session", "-d", "-s", self.session, "-n", self.key, "-x", "220",
                                    "-y", "60", "-c", str(self.cwd), *command, *keep)
            if res.returncode == 0:
                return
            err = res.stderr.strip()
            if not re.search(r"duplicate session|can't find session|no such session|session not found", err, re.I):
                break
            self.sleep(0.2)
        raise DriverError(f"interactive session does not start: {err[:200]}")

    def pane_policy_identity(self) -> list[str] | None:
        if self.pane_policy is None:
            return None
        panes = self.tmux.run("list-panes", "-t", self.target, "-F", "#{pane_dead} #{pane_id} #{pane_pid}")
        return self.pane_policy.pane_identity(panes)

    def require_pane_policy(self) -> int | None:
        if self.pane_policy is None:
            return None
        identity = self.pane_policy_identity()
        if identity and identity == self.meta.get("pane_policy_identity"):
            return int(identity[1])
        raise DriverError("pane write policy unconfirmed", close=True)

    def private_dir(self) -> None:
        """The state directory holds the session env file: 0700, also when it existed."""
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.dir, 0o700)

    def start_window(self) -> None:
        self.private_dir()
        self.events.unlink(missing_ok=True)
        if self.pane_policy is not None:
            os.close(os.open(self.events, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
        argv = self.harness_argv()
        env = {k: v for k, v in self.env.items() if ENV_KEY.fullmatch(k)}
        env.setdefault("TERM", "xterm-256color")
        env_file = self.dir / f"{self.key}.env"
        env_file.unlink(missing_ok=True)
        fd = os.open(env_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            for k, v in env.items():
                fh.write(f"export {k}={shlex.quote(v)}\n")
        f = shlex.quote(str(env_file))
        setup = f". {f}; rm -f {f}; " if self.pane_policy is None else f". {f} || exit; "
        inner = f"{setup}exec {' '.join(shlex.quote(x) for x in argv)}"
        try:
            deadline = self.clock() + self.t["cap_wait"]
            told = waited = False
            while True:
                with self.host_lock():                   # count, evict and create as one step
                    short = self.memory_short()          # read now, not the runner's cached reading
                    if not short and self.make_room():
                        command = ["/usr/bin/env", "-i", "/bin/sh", "-c", inner]
                        if self.pane_policy is None:
                            self.new_window(command)
                        else:
                            self.new_window(command, event_file=self.events)
                        # complete before the lock lets anyone count it: busy, and just started, so a rival's
                        # make_room never reads it as idle since the epoch (last_end=0) when no live claim protects it
                        self.meta.update({"harness": self.harness, "digest": self.digest(), "session_id": self.sid,
                                          "started": self.clock(), "last_end": self.clock(), "transcript": ""})
                        self.save()
                        break
                if short and not told:
                    print(f"interactive: host short of memory ({short}), the window waits", file=sys.stderr, flush=True)
                    told = True
                if not waited:                           # a chat delivery tells a wait for room from a turn
                    waited = True
                    self.emit({"type": HOST_WAIT_EVENT, "state": "waiting", "reason": "memory" if short else "cap"})
                if self.clock() > deadline:
                    # nothing was started or pasted: the runner retries a card's start, a chat waits on
                    self.emit({"type": HOST_WAIT_EVENT, "state": "timeout", "reason": "memory" if short else "cap"})
                    if short:
                        raise HostBusy(f"host short of memory ({short}); the session was not started")
                    # every live window runs a turn
                    raise HostBusy(f"host session cap reached ({self.max_sessions} live sessions, all busy)")
                self.check_cancel()
                self.beat()
                self.sleep(self.t["cap_poll"])
            if waited:
                self.emit({"type": HOST_WAIT_EVENT, "state": "room"})
        except (DriverError, Cancelled):
            env_file.unlink(missing_ok=True)
            raise
        try:
            self.wait_ready()
            self.require_pane_policy()
        finally:
            if self.pane_policy is not None:
                env_file.unlink(missing_ok=True)

    def wait_ready(self) -> None:
        deadline = self.clock() + self.t["ready"]
        # the limit counts menus, not keys: every untrusted --add-dir repository brings its own menu
        limit = self.t.get("startup_menus") or STARTUP_MENUS + self.argv.count("--add-dir")
        keys: dict[str, int] = {}                        # menu identity -> keys sent to it
        keyed, keyed_at = None, 0.0                      # the screen a key last went to, and when
        last_screen = None
        dialect = self.dialect
        while self.clock() < deadline:
            self.check_cancel()
            self.beat()
            if self.window_state() != "alive":
                raise DriverError("interactive session exited at start: " + self.tail(), close=True)
            if self.pane_policy is not None and "pane_policy_identity" not in self.meta:
                identity = self.pane_policy_identity()
                if identity is None:
                    self.sleep(self.t["poll"])
                    continue
                self.meta["pane_policy_identity"] = identity
                self.save()
            self.require_pane_policy()
            ready_ev, meta_updates = dialect.ready_from_events(self.read_events())
            if ready_ev:
                if meta_updates:
                    self.meta.update(meta_updates)
                    self.save()                  # a killed driver must not lose it
                return
            text = self.screen()                         # what is on screen now, not history
            menu = dialect.startup_menu_open(text)
            ready_screen, last_screen = dialect.screen_ready_step(text, last_screen)
            if ready_screen:
                return
            if menu:
                # startup questions: trust yes, update skip
                # a screen our key has not redrawn yet gets no second key: after Enter the next menu
                # opens on "No, exit", and an Enter meant for this one would land there; a key lost
                # before the TUI read it is sent again once the screen stood still for menu_settle
                if text == keyed and self.clock() - keyed_at < self.t.get("menu_settle", 5.0):
                    self.sleep(self.t["poll"])
                    continue
                ident = menu_identity(text)
                if ident not in keys and len(keys) >= limit:
                    raise DriverError(f"interactive session did not become ready: start-up menu {len(keys) + 1} "
                                      f"is past the limit of {limit}: " + describe_menu(text), close=True)
                if keys.get(ident, 0) >= STARTUP_MENU_KEYS:
                    raise DriverError("interactive session did not become ready: start-up menu still open after "
                                      f"{STARTUP_MENU_KEYS} keys: " + describe_menu(text), close=True)
                keys[ident] = keys.get(ident, 0) + 1
                self.answer_menu(text)
                keyed, keyed_at = text, self.clock()
            self.sleep(self.t["poll"])
        self.require_pane_policy()
        text = self.screen()
        if dialect.startup_menu_open(text):
            raise DriverError("interactive session did not become ready: start-up menu left open: "
                              + describe_menu(text), close=True)
        raise DriverError("interactive session did not become ready: " + self.tail(), close=True)

    def answer_menu(self, text: str) -> None:
        """Move the cursor to the wanted option, then confirm: trust the folder (Claude
        preselects "No, exit", Codex lists "Trust and continue" first); skip an update."""
        update = UPDATE_RE.search(text) and not TRUST_RE.search(text)
        want = re.compile(r"skip|later|not now", re.I) if update else re.compile(r"\btrust\b|\byes\b", re.I)
        selected = ""
        for line in text.splitlines():
            m = CURSOR_RE.match(line)
            if m:
                selected = m.group(1)
        if selected and want.search(selected) and not re.search(r"\bno,|update now", selected, re.I):
            self.tmux.run("send-keys", "-t", self.target, "Enter")
        else:
            self.tmux.run("send-keys", "-t", self.target, "Down")
        self.sleep(0.5)

    def ensure_session(self) -> None:
        state = self.window_state()
        self.fresh_pane_started = False
        reuse = (not self.fresh_pane and state == "alive" and self.mode == "resume"
                 and self.meta.get("harness") == self.harness
                 and self.meta.get("digest") == self.digest()
                 and (not self.sid or self.meta.get("session_id") in ("", self.sid)))
        why = ("reuse" if reuse else "start" if state == "absent" else "restart: " + ", ".join(
            r for r, bad in (("fresh admission pane", self.fresh_pane), ("mode start", self.mode != "resume"),
                             ("harness", self.meta.get("harness") != self.harness),
                             ("environment or command", self.meta.get("digest") != self.digest()),
                             ("session", bool(self.sid) and self.meta.get("session_id") not in ("", self.sid)),
                             ("window dead", state == "dead")) if bad))
        print(f"interactive: {why}", file=sys.stderr, flush=True)
        self.resumed_history = False
        if reuse:
            if self.fast_reserve:
                with self.host_lock():
                    if not self.make_room(reuse=True):
                        self.emit({"type": HOST_WAIT_EVENT, "state": "timeout", "reason": "cap"})
                        raise HostBusy("host session limit reached for this work class")
            self.require_pane_policy()
            # a busy session (it goes on after a background task, or a cut-off turn still
            # runs) is not interrupted: turn() waits for it to become idle before pasting
            return
        if state != "absent":
            self.tmux.run("kill-window", "-t", self.target)
            if self.fresh_pane and self.window_state() != "absent":
                raise DriverError("previous admission pane could not be retired", close=True)
        busy = self.meta.get("busy_pid")
        forget(self.dir, self.key)
        self.meta = {"busy_pid": busy}
        self.save()                                      # still claimed while the window is rebuilt
        self.beat(force=True)                            # forget() dropped the progress file too
        self.start_window()
        self.fresh_pane_started = self.fresh_pane
        self.resumed_history = self.mode == "resume"

    # ------------------------------------------------------------------ turn
    def paste(self, prompt: str) -> int | None:
        """Return the size of the Codex frame handed to tmux after a successful paste."""
        self.require_pane_policy()
        codex = self.dialect is CODEX_DIALECT
        text = prompt
        if codex:
            start, end = "\x1b[200~", "\x1b[201~"
            if start in prompt or end in prompt:
                raise DriverError("Codex prompt contains a bracketed paste delimiter")
            # tmux -p silently sends raw keys when the pane's bracketed-paste flag is
            # off. Codex recognizes explicit frames, and raw paste can absorb Enter.
            # In copy mode tmux forwards paste-buffer to the PTY but consumes
            # send-keys Enter itself. Send one CR outside the frame in the same write.
            text = start + prompt + end + "\r"
        buf = self.dir / f"{self.key}.prompt"
        fd = os.open(buf, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            frame_bytes = fh.tell()
        name = f"mr-{self.key}"
        try:
            for _ in range(1 if codex else 2):
                if self.tmux.run("load-buffer", "-b", name, str(buf)).returncode != 0:
                    raise DriverError("prompt could not be loaded into tmux")
                if codex:
                    self.codex_send_started = True
                if self.tmux.run("paste-buffer", "-r" if codex else "-p", "-d",
                                 "-b", name, "-t", self.target).returncode != 0:
                    raise DriverError("prompt could not be pasted into the session", close=True)
                if codex:
                    return frame_bytes
                if self.pasted(prompt):
                    break
        finally:
            buf.unlink(missing_ok=True)
        self.require_pane_policy()
        self.tmux.run("send-keys", "-t", self.target, "Enter")
        return None

    def codex_input_state(self, screen: str) -> str:
        """Classify the live composer only. Never return text from a pane or prompt."""
        if not screen.strip():
            return "missing"
        if self.dialect.queued_first_input(screen):
            return "queued"
        if self.starting(screen):
            return "startup"
        if is_busy(screen):
            return "busy"
        lines = screen.splitlines()
        live = "\n".join(lines[codex_live_start(lines):])
        if re.search(r"\[Pasted (?:Content|text)", live):
            return "chip"
        prompt = _squash(self.prompt)
        if len(prompt) >= 24:
            visible = _squash(live)
            if prompt[-24:] in visible:
                return "tail"
            if prompt[:24] in visible:
                return "head"
        return "idle" if CODEX_READY_RE.search(live) else "other"

    def codex_timeout_detail(self, frame_bytes: int, before: str, first: str,
                             bound_path: str, cursor: int | None, native_base: int) -> str:
        """Observations only. A successful tmux command cannot prove a PTY read or acceptance."""
        last = self.codex_input_state(self.screen())
        pane = self.tmux.run("display-message", "-p", "-t", self.target,
                             "#{pane_in_mode} #{pane_input_off}")
        flags = pane.stdout.strip() if pane.returncode == 0 else ""
        mode, off = flags.split() if re.fullmatch(r"[01] [01]", flags) else ("?", "?")
        delta = "unbound"
        if bound_path and cursor is not None:
            try:
                delta = str(os.path.getsize(bound_path) - cursor)
            except OSError:
                delta = "missing"
        return (f"frame_bytes={frame_bytes} cr_requested=1 paste_rc=0 "
                f"before={before} first={first} last={last} "
                f"pane_in_mode={mode} pane_input_off={off} "
                f"rollout_delta={delta} notify_delta={len(self.read_events()) - native_base}")

    def pasted(self, prompt: str) -> bool:
        """The paste shows in the input box: a collapsed "[Pasted …" chip or the prompt's start."""
        head = _squash(prompt)[:24]
        deadline = self.clock() + self.t["paste"]
        nap = 0.15                                       # the paste usually shows at once: look soon, then slower
        while True:
            self.sleep(nap)
            nap = 0.5
            screen = self.screen()
            if re.search(r"\[Pasted (Content|text)", screen) or (head and head in _squash(screen)):
                return True
            if self.clock() > deadline:
                return False

    def said_ours(self, text: str) -> bool:
        mine, said = _said(self.prompt), _said(text)
        # the record must hold our prompt's start: a short or unrelated record (a "y",
        # a side task's message) is not ours even if it occurs inside our text
        return bool(said) and bool(mine) and mine[:200] in said

    def opens_with_ours(self, text: str) -> bool:
        """The message IS our prompt: it starts with the whole of it (whitespace aside). A message that
        only quotes it, or shares its opening and then goes on differently, does not count. Codex
        lists each user message in full (a 17.5k-character prompt came back at its full length), so
        no shorter prefix is compared."""
        mine, said = _said(self.prompt), _said(text)
        return bool(said) and bool(mine) and said.startswith(mine)

    def ours(self, ev: dict) -> bool:
        """Codex also notifies for its own side tasks, e.g. the title it generates for a new thread,
        which runs in a thread and turn of its own and whose single input message quotes our prompt
        after its own instructions. A notify is ours when it names the turn our prompt started (once
        the rollout told us that turn's id) and its last input message is our prompt itself, not a
        quote of it. A notify without input messages carries no evidence of our prompt: it is ours
        only when it names our turn's id, its thread alone is not enough. Until that id is known such
        a notify waits (done() looks at it again on every poll), and the rollout's task_complete
        still ends the turn."""
        thread = self.meta.get("session_id") or self.sid or (self.rollout_thread() if self.turn_id else "")
        if thread and ev.get("thread-id") and ev["thread-id"] != thread:
            return False
        turn = str(ev.get("turn-id") or "")
        if self.turn_id and turn and turn != self.turn_id:
            return False
        said = [str(x) for x in ev.get("input-messages") or [] if str(x).strip()]
        if said:                                  # every user message of the thread so far
            return self.opens_with_ours(said[-1])
        return bool(self.turn_id) and turn == self.turn_id

    def accepted(self, base: int, busy_before: bool) -> bool:
        """Non-Codex uptake: Claude's UserPromptSubmit identifies its Stop.

        Codex acceptance requires a matched rollout prompt; notify and busy alone cannot bind a root/turn.
        """
        ok, prompt_id = self.dialect.check_hook_accepted(self.read_events()[base:], self.said_ours)
        if ok:
            self.prompt_id = prompt_id
        return ok

    @staticmethod
    def rollout_time(record: dict) -> float:
        return CODEX_DIALECT.rollout_time(record)

    def rollout_prompt(self, thread: str, bound_path: str, cursor: int | None,
                       prefix: str, sent_at: float, *,
                       allow_pending: bool) -> tuple[str, CodexPromptStart] | None:
        """Find a matched prompt or an open task awaiting input in the bound root."""
        return CODEX_DIALECT.rollout_prompt(
            self.env,
            self.cwd,
            thread,
            bound_path,
            cursor,
            prefix,
            sent_at,
            prompt=self.prompt,
            started_at=self.progress["started"],
            now=self.clock(),
            allow_pending=allow_pending,
            rollout_head=ROLLOUT_HEAD,
            scan_chunk=SCAN_CHUNK,
        )

    def rollout_prompt_start(self, chunk: bytes, offset: int, since: float | None, *,
                             allow_pending: bool) -> CodexPromptStart | None:
        """Bind exact input to its native start. A resumed root may show the start first."""
        return CODEX_DIALECT.rollout_prompt_start(
            chunk, offset, since, self.prompt, allow_pending=allow_pending
        )

    def done(self, base: int) -> dict | None:
        """The last end-of-turn event of OUR prompt. Claude: Stop/StopFailure carrying our
        prompt_id (an earlier, cut-off turn's Stop does not count), or the prompt_id of a turn
        Claude Code started by itself on a background task's notification after our prompt:
        that turn continues ours (``continuations``)."""
        return self.dialect.find_done_event(
            self.read_events()[base:],
            prompt_id=self.prompt_id,
            continuations=self.continuations,
            reply_in_turn=self.reply_in_turn,
            is_ours=self.ours,
        )

    def continuations(self, events: list[dict]) -> set[str]:
        """prompt_ids of the turns Claude Code started by itself on a background task's notification
        after our prompt was submitted. A notification turn before our UserPromptSubmit belongs to
        an earlier turn and never counts; without a known prompt_id of ours there are none."""
        return CLAUDE_DIALECT.continuations(events, self.prompt_id)

    def running_background(self, ev: dict) -> list[str]:
        """The background tasks a Claude Stop lists as still running, when the turn so far called no
        Mesh turn command: the session will go on by itself once one of them finishes, so its turn
        is not over. Empty for any other event, a turn that already called a turn command, or a
        Claude Code that reports no ``background_tasks``."""
        return self.dialect.running_background_tasks(ev, self.turn_command_called)

    def turn_command_called(self, path: str = "") -> bool:
        """The turn (our prompt and the notification turns after it) called a Mesh turn command that
        did not come back as an error."""
        try:
            with open(self.meta.get("transcript") or path, "rb") as fh:
                fh.seek(self.turn_offset)
                entries = [json.loads(x) for x in fh if x.strip().startswith(b"{")]
        except (OSError, ValueError):
            return False
        return CLAUDE_DIALECT.turn_command_called(self.slice_turn(entries))

    def reply_in_turn(self, ev: dict) -> bool:
        """A Stop that names no prompt (a harness without prompt ids) is ours only if its
        reply stands in the transcript after our prompt."""
        reply = _squash(str(ev.get("last_assistant_message") or ""))
        if not reply:
            return False
        try:
            with open(self.meta.get("transcript") or ev.get("transcript_path") or "", "rb") as fh:
                fh.seek(self.turn_offset)
                entries = [json.loads(x) for x in fh if x.strip().startswith(b"{")]
        except (OSError, ValueError):
            return False
        mine = self.slice_turn(entries)
        if mine is entries and not any(e.get("type") == "user" and self.said_ours(self._user_text(e))
                                       for e in entries):
            return False
        return any(e.get("type") == "assistant" and reply in _squash(" ".join(
            str(b.get("text") or "") for b in (e.get("message") or {}).get("content") or [] if isinstance(b, dict)))
            for e in mine)

    def interrupt(self, base: int) -> None:
        self.tmux.run("send-keys", "-t", self.target, "Escape")
        stop = self.clock() + self.t["interrupt"]
        while self.clock() < stop and self.done(base) is None:
            self.sleep(self.t["poll"])
        if self.dialect.streams_transcript_live and self.prompt_taken:
            self.stream_claude()                         # what was written before Escape stays the reply
        raise Cancelled()

    def wait_background(self) -> bool:
        """Hold the prompt while the session's background agents run. Its prompt box is free then,
        so a pasted prompt would go in at once and get a "still waiting" turn; when an agent
        finishes, Claude Code resumes the main thread by itself. Returns once no agent is listed,
        no turn runs and the transcript stayed unchanged for ``background_settle`` seconds (that
        resumed turn has ended too); False when ``background_wait`` ran out first (the prompt then
        goes in as before). The progress report marks the wait as external meanwhile."""
        limit = self.t["background_wait"]
        if limit <= 0:
            return True
        agents = self.background()
        if not agents:
            return True
        print("interactive: %d background agent(s) running (%s): the prompt waits up to %g min" % (
            len(agents), ", ".join(agents)[:120], limit / 60), file=sys.stderr, flush=True)
        deadline = self.clock() + limit
        quiet_since, last = None, None
        self.progress["held"] = True
        self.beat(force=True)
        try:
            while self.clock() < deadline:
                self.check_cancel()
                self.beat()
                screen, size = self.screen(), self.transcript_size()
                if self.background(screen) or is_busy(screen) or size != last:
                    quiet_since = None
                elif quiet_since is None:
                    quiet_since = self.clock()
                elif self.clock() - quiet_since >= self.t["background_settle"]:
                    return True
                last = size
                self.sleep(self.t["background_poll"])
            print("interactive: background agents still running after %g min, the prompt goes in anyway: %s" % (
                limit / 60, self.tail(4)), file=sys.stderr, flush=True)
            return False
        finally:
            # the session's own work is over (or no longer waited for): the turn's clocks start here
            self.progress["held"], self.progress["released_at"] = False, self.clock()
            self.beat(force=True, moved=True)

    def live_limit_notice(self) -> str:
        """The limit notice on the idle screen, unless the reset it states is already past: then it is the
        notice of a limit that has ended, which a resumed Claude session shows again ("Usage limit reached ·
        continuing automatically at 12am · esc to cancel" at 02:12, 21.11: a window that had reset at 00:00
        failed some fifty turns before a paste). Such an offer to continue is dismissed once with Escape;
        a past notice left in the history is not a limit. A live limit names a reset ahead, and one that
        meets the prompt after the paste still ends the turn as a limit.

        A window just started on a resumed session shows nothing but that session's history: a notice there,
        whatever reset it names, is the limit of the account the session last ran on, which may be another
        (22.11 09:17: a session carried over from an exhausted account failed four resumes in a row under a
        free one on the old account's weekly notice). This account's own limit meets the paste."""
        notice = limit_notice(self.screen())
        if not notice or not self.dialect.filters_presend_limit_notice:
            return notice
        history = self.resumed_history
        if not history and limit_hold.notice_reset(notice, self.wall())[1] != "notice_passed":
            return notice
        if "esc to cancel" in notice.lower():
            self.tmux.run("send-keys", "-t", self.target, "Escape")
            self.sleep(self.t["settle"])
            after = limit_notice(self.screen())
            if after and not history and limit_hold.notice_reset(after, self.wall())[1] != "notice_passed":
                return after
        print("interactive: a limit notice %s is not a limit: %s" % (
            "in the resumed session's history" if history else "past its reset", notice), file=sys.stderr, flush=True)
        return ""

    def turn(self, prompt: str) -> dict:
        dialect = self.dialect
        self.prompt, self.prompt_id = prompt, ""
        self.prompt_taken = False
        self.turn_end, self.replied, self.turn_id = None, False, ""
        # a prompt pasted while background agents run only gets a "still waiting" turn: wait for
        # them (and the turn Claude Code starts by itself when one finishes) before anything else
        self.wait_background()
        # a limit notice still on the idle screen: the provider limit, and a pane that cannot be reused
        # (its screen keeps the notice after the stated time, so every later turn would meet it again)
        notice = self.live_limit_notice()
        if notice:
            if self.prompt_intent and dialect.records_presend_quota_failure:
                # Quota is an operational failure, not proof the prompt was taken.
                # Preserve the outbox and give recovery a typed pre-paste result.
                journal = read_delivery(self.dir, self.key)
                if journal.get("phase") not in ("reserved", "received"):
                    raise DriverError("quota notice cannot prove this prompt was unsent")
                self.delivery_phase("pre-send-failed", harness=dialect.harness, failure_kind="quota")
            raise DriverError("usage limit reached: " + notice, close=True)
        base = len(self.read_events())
        offset = self.turn_offset = self.transcript_size()
        totals = self.codex_totals()
        # the session may still be working although its last turn ended (it continues on
        # its own when a background task finishes): paste into an idle session
        if not self.wait_idle(self.t["busy_wait"]):     # no busy marker AND a settled transcript
            if self.prompt_intent:
                journal = read_delivery(self.dir, self.key)
                if journal.get("phase") not in ("reserved", "received"):
                    raise DriverError("busy timeout cannot prove this prompt was unsent")
                self.delivery_phase("pre-send-failed", harness=self.harness, failure_kind="busy")
            raise DriverError("the session stayed busy: " + self.tail())
        screen = self.screen()
        busy_before = is_busy(screen)
        before = self.codex_input_state(screen) if dialect is CODEX_DIALECT else ""
        # Codex: read the rollout from where it stands before the prompt goes in, never from where it stands
        # once the prompt is accepted: a task that fails fast may already have written its end by then.
        # Records before our prompt belong to turns that ended (the session is idle). A known thread
        # without its pre-send rollout snapshot cannot supply a bound acceptance cursor.
        _, cursor, thread, bound_path, rollout_prefix = dialect.pre_send_snapshot(
            progress_size=self.progress_size,
            rollout=self.rollout,
            meta=self.meta,
            sid=self.sid,
        )
        native = self.read_events()
        # A pane can die during the idle settle or rollout snapshot. Detect a bootstrap
        # exit while the journal still proves that no paste was attempted.
        if dialect is CODEX_DIALECT and self.window_state() != "alive":
            raise DriverError("interactive session exited before sending the prompt", close=True)
        self.delivery_phase("send-intent", harness=self.harness,
                            session_id=self.meta.get("session_id") or self.sid or self.rollout_thread(),
                            cwd=str(self.cwd), codex_home=str(self.env.get("CODEX_HOME") or ""), native_base=len(native),
                            native_prefix=hashlib.sha256(json.dumps(native, sort_keys=True).encode()).hexdigest(),
                            offset=offset, meta=dict(self.meta), rollout=self.rollout, rollout_cursor=cursor,
                            rollout_prefix=rollout_prefix, totals=totals)
        sent_at = self.clock()
        frame_bytes = self.paste(prompt)
        first = "missing"
        saw_queue = False

        def unconfirmed_detail() -> str:
            if frame_bytes is None:
                return self.tail()
            detail = self.codex_timeout_detail(frame_bytes, before, first, bound_path, cursor, len(native))
            return (f"{detail} elapsed_s={self.clock() - sent_at:.1f} queued_seen={int(saw_queue)} "
                    f"new_resume={int(self.resumed_history)}")

        deadline = self.clock() + self.t["accept"]
        extra_wait = False
        starting_since = None                            # Codex: since when its start-up marker is on screen
        # A newly opened Codex pane can show an idle composer before its first input
        # reaches the rollout. A known thread identifies the file, not a ready process.
        starting_pane = self.resumed_history or (self.mode == "start" and not thread)
        native_deadline = sent_at + self.t["startup_wait"] if dialect.accepts_via_rollout and starting_pane else None
        native_started = False
        while True:
            if dialect.accepts_via_rollout:
                observation = self.rollout_prompt(
                    thread, bound_path, cursor, rollout_prefix, sent_at, allow_pending=native_deadline is None,
                )
                if observation:
                    path, start = observation
                    if start.matched:
                        self.rollout, cursor, self.turn_id = path, start.offset, start.turn_id
                        break
                    # Codex can compact a resumed thread after task_started and before recording
                    # the prompt. Give native preparation a bounded window without acknowledging it.
                    native_started = True
                    native_deadline = self.clock() + self.t["startup_wait"]
            if self.accepted(base, busy_before):
                break
            self.beat()
            if self.cancelled:
                self.interrupt(base)
            if self.window_state() != "alive":
                raise DriverError("interactive session exited: " + unconfirmed_detail(), close=True)
            screen = self.screen() if frame_bytes is not None else None
            if screen is not None and first == "missing":
                first = self.codex_input_state(screen)
            if screen is not None and dialect.detects_queued_first_input and not thread:
                saw_queue = saw_queue or dialect.queued_first_input(screen)
                if saw_queue and native_deadline is None:
                    native_deadline = self.clock() + self.t["startup_wait"]
            if native_deadline is not None:
                # Keep the deadline if a record is partially written or the screen goes quiet.
                if self.clock() > native_deadline:
                    reason = "after the native turn started" if native_started else "without a first native receipt"
                    raise DriverError(f"the session did not take the prompt {reason}: " + unconfirmed_detail(),
                                      close=True)
                self.sleep(self.t["poll"])
                continue
            busy = is_busy(screen) if screen is not None else self.busy()
            if busy:
                deadline = max(deadline, self.clock() + self.t["accept"])
            if self.starting(screen):
                # Codex queues the prompt until start-up ends: the full accept time counts from then, but
                # only for startup_wait. Stalled past it, the prompt is not taken (prompt_taken stays False,
                # native acceptance evidence decides that) and the window is kept: a start-up that is merely slow
                # (load) is not a broken session, and closing it would start the next attempt from zero.
                now = self.clock()
                starting_since = now if starting_since is None else starting_since
                if now - starting_since > self.t["startup_wait"]:
                    raise DriverError("%s start-up stalled for %.0fs, the prompt was not taken (host load average "
                                      "%s): %s" % (self.harness, now - starting_since, load_average(),
                                                   unconfirmed_detail()))
                deadline = max(deadline, now + self.t["accept"])
            else:
                starting_since = None
            if self.clock() > deadline:
                if extra_wait:
                    raise DriverError("the session did not take the prompt: " + unconfirmed_detail(), close=True)
                # A Codex rollout can lag behind the first Enter. Keep the existing
                # grace period, but wait for evidence instead of submitting twice.
                if dialect.resends_enter_on_accept_timeout:
                    self.tmux.run("send-keys", "-t", self.target, "Enter")
                extra_wait, deadline = True, self.clock() + self.t["accept"]
            self.sleep(self.t["poll"])
        self.prompt_taken = True                         # from here a retry could deliver it twice
        self.sent_size = self.progress_size()
        self.scan_from = self.sent_size if cursor is None else cursor
        if dialect.binds_fresh_rollout_on_accept and not thread and self.prompt_intent:
            with open(self.rollout, "rb") as fh:
                facts = dict(session_id=self.rollout_thread(), rollout=self.rollout, rollout_cursor=self.scan_from,
                             rollout_prefix=hashlib.sha256(fh.read(self.scan_from)).hexdigest())
            self.native_bound = True
        else:
            facts = self.native_binding()
        self.delivery_phase("accepted", prompt_id=self.prompt_id, turn_id=self.turn_id, **facts)
        self.marks["taken"] = self.clock()
        self.skipping = False
        self.beat("sent", force=True)
        scan_at, banner_seen, stop_seen = self.clock() + self.t["scan"], "", None
        end_seen = None
        held_on, held_until = None, 0.0               # the settled Stop held for its background tasks
        while True:
            self.beat()
            self.bind_native_late()
            if dialect.streams_transcript_live:
                self.stream_claude()
            if self.cancelled:
                self.interrupt(base)
            ev = self.done(base)
            if ev is not None and ev != held_on:
                # another Stop hook may block the stop and Claude goes on: the turn is over
                # when the session is idle, its transcript settled and no newer Stop came —
                # or, so a status line that never clears cannot hold the turn, after stop_wait
                stop_seen = stop_seen if stop_seen is not None else self.clock()
                if not dialect.requires_done_settle(ev) or \
                        (self.wait_idle(self.t["settle"] * 3) and self.done(base) == ev) or \
                        self.clock() - stop_seen > self.t["stop_wait"]:
                    final = self.done(base) or ev
                    running = self.running_background(final)
                    if running and self.t["background_wait"] > 0:
                        # The turn ended on text while its background check still runs: Claude Code
                        # goes on by itself when the check finishes, and that turn's Stop ends ours.
                        # Settling now reads "no outcome" and pastes a correction into a session that
                        # is about to resume on its own. The wait counts from the last such Stop: a
                        # session that runs its checks one after another is working, not stuck (the
                        # turn's own limits still bound it: turn_idle_minutes, max_turn_minutes).
                        held_until = self.clock() + self.t["background_wait"]
                        if held_on is None:
                            print("interactive: the turn ended with %d background task(s) running (%s) and "
                                  "no turn command: waiting up to %g min for the session to go on" % (
                                      len(running), ", ".join(running)[:120], self.t["background_wait"] / 60),
                                  file=sys.stderr, flush=True)
                            self.progress["held"] = True
                            self.beat(force=True)
                        else:
                            print("interactive: the session went on and stopped again with %d background task(s) "
                                  "running (%s): waiting up to %g min more" % (
                                      len(running), ", ".join(running)[:120], self.t["background_wait"] / 60),
                                  file=sys.stderr, flush=True)
                        held_on, stop_seen = final, None
                        continue
                    self.progress["held"] = False
                    return {"event": final, "offset": offset, "totals": totals}
                continue
            if held_on is not None:
                if self.clock() >= held_until:
                    self.progress["held"] = False
                    print("interactive: the session did not go on within %g min of its last stop with "
                          "background task(s) running, the turn ends" % (self.t["background_wait"] / 60),
                          file=sys.stderr, flush=True)
                    return {"event": self.done(base) or held_on, "offset": offset, "totals": totals}
                if self.window_state() != "alive":
                    raise DriverError("interactive session exited: " + self.tail(), close=True)
                self.sleep(self.t["background_poll"])
                continue
            if self.turn_end is not None:
                # The rollout says the task ended after our prompt. Codex calls its notify only for a task
                # that finished with a message, so a task that ended without one (an error, no model output)
                # would otherwise hang until the watchdog. With a message the notify is given a moment, to be
                # consumed here and not taken for the next turn's.
                end = self.turn_end
                end_seen = end_seen if end_seen is not None else self.clock()
                if not end["message"] or self.clock() - end_seen > self.t["settle"] * 2:
                    why = ""
                    if not end["message"]:
                        why = "%s%s" % ("after model output" if end["output"] else "no model output",
                                        "; " + end["error"] if end["error"] else "")
                        print("interactive: codex ended the turn with no final message (%s)" % why,
                              file=sys.stderr, flush=True)
                    thread = self.rollout_thread() or self.meta.get("session_id") or self.sid
                    event = {"type": "agent-turn-complete", "thread-id": thread,
                             "last-assistant-message": end["message"], **({"no-reply": why} if why else {})}
                    return {"event": event, "offset": offset, "totals": totals}
            if self.window_state() != "alive":
                raise DriverError("interactive session exited: " + self.tail(), close=True)
            if self.clock() >= scan_at:
                scan_at = self.clock() + self.t["scan"]
                text = self.screen()
                hit = "" if is_busy(text) else self.banner(text)
                if hit and hit == banner_seen:          # the same banner on an idle screen twice
                    raise DriverError(hit, close=True)
                banner_seen = hit
            self.sleep(self.t["poll"])

    @staticmethod
    def banner(text: str) -> str:
        return dialect_banner(text)

    # ------------------------------------------------------------------ transcripts
    def transcript_size(self) -> int:
        path = self.meta.get("transcript")
        try:
            return os.path.getsize(path) if path else 0
        except OSError:
            return 0

    def rollout_thread(self) -> str:
        """The thread id in the rollout's file name (rollout-<time>-<thread>.jsonl), or ''."""
        return CODEX_DIALECT.rollout_thread(self.rollout)

    def codex_rollout(self, thread: str) -> str:
        return CODEX_DIALECT.find_rollout(self.env, thread)

    def fresh_rollout(self) -> str:
        """A new Codex session's rollout, before its thread id is known: the newest file created since
        this driver started whose session_meta names our working directory."""
        return CODEX_DIALECT.find_fresh_rollout(
            self.env,
            self.cwd,
            started_at=self.progress["started"],
            prompt=self.prompt,
            opens_with_ours=self.opens_with_ours,
            rollout_head=ROLLOUT_HEAD,
            scan_chunk=SCAN_CHUNK,
        )

    def rollout_user_texts(self, path: str) -> list[str]:
        """The user prompts in the head of a rollout, at most ROLLOUT_HEAD bytes; the harness's own
        context messages (environment, AGENTS.md) are not prompts."""
        return CODEX_DIALECT.rollout_user_texts(path, rollout_head=ROLLOUT_HEAD)

    def codex_totals(self) -> dict:
        if not self.dialect.tracks_rollout:
            return {}
        return CODEX_DIALECT.read_totals(self.codex_rollout(self.meta.get("session_id") or self.sid))

    @staticmethod
    def _user_text(entry: dict) -> str:
        return CLAUDE_DIALECT.user_text(entry)

    def slice_turn(self, entries: list[dict]) -> list[dict]:
        """This turn's entries: from the last user entry that is our prompt (the offset
        only says where to start looking)."""
        for i in range(len(entries) - 1, -1, -1):
            e = entries[i]
            if e.get("type") == "user" and self.said_ours(self._user_text(e)):
                return entries[i:]
        return entries

    @staticmethod
    def _claude_record(e: dict) -> dict | None:
        """The output line of a transcript record, or None for a record the turn does not report."""
        return CLAUDE_DIALECT.format_record(e)

    def emit_init(self, sid: str, model: str) -> None:
        if not self.init_sent:
            self.init_sent = True
            self.emit({"type": "system", "subtype": "init", "session_id": sid, "model": model,
                       "launch_mode": "interactive"})

    def stream_claude(self) -> None:
        """Write out the turn's transcript records as Claude Code appends them, so a reader of the
        output sees each reply block (text, tool use) when it is written, not only after Stop. Claude
        Code writes a block once it is complete: a reply of one text block still arrives in one piece.
        Records go out in transcript order from our prompt on, starting with the first assistant
        record (the init line names its model); emit_claude writes the rest and skips these by uuid.
        Only complete lines are read; never raises."""
        path = self.meta.get("transcript")
        if not path:
            return
        if not self.live_from:
            self.live_from = self.turn_offset
        try:
            with open(path, "rb") as fh:
                fh.seek(self.live_from)
                chunk = fh.read(SCAN_CHUNK)
        except OSError:
            return
        end = chunk.rfind(b"\n")
        if end < 0:
            return
        self.live_from += end + 1
        for raw in chunk[:end].split(b"\n"):
            try:
                e = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(e, dict):
                continue
            if self.live_turn is None:
                if e.get("type") == "user" and self.said_ours(self._user_text(e)):
                    self.live_turn = []
                else:
                    continue
            self.live_turn.append(e)
        if not self.live_turn:
            return
        first = next((e for e in self.live_turn if e.get("type") == "assistant"), None)
        if first is None:
            return
        sid = str(first.get("sessionId") or self.meta.get("session_id") or self.sid or "")
        self.emit_init(sid, str((first.get("message") or {}).get("model") or ""))
        for e in self.live_turn:
            uid = str(e.get("uuid") or "")
            rec = self._claude_record(e)
            if not uid or uid in self.streamed or rec is None:
                continue
            self.streamed.add(uid)
            self.emit({**rec, "session_id": sid})
        self.live_turn = []

    def emit_claude(self, done: dict) -> bool:
        ev, offset = done["event"], done["offset"]
        sid = ev.get("session_id") or self.sid
        path = ev.get("transcript_path") or self.meta.get("transcript") or ""
        if path != self.meta.get("transcript"):
            offset = 0                                   # another file: search it from the start
            self.meta["transcript"] = path
        entries = []
        try:
            with open(path, "rb") as fh:
                fh.seek(offset)
                for raw in fh:
                    try:
                        entries.append(json.loads(raw))
                    except ValueError:
                        continue
        except (OSError, TypeError):
            pass
        entries = self.slice_turn(entries)
        failure = ev.get("hook_event_name") == "StopFailure"
        if not failure and not any(e.get("type") == "assistant" for e in entries):
            raise DriverError("the session ended the turn but its transcript has no reply ("
                              + ("transcript missing" if not entries else "no assistant message") + ")", close=True)
        model, total, error = CLAUDE_DIALECT.aggregate_usage(entries)
        if failure:
            error = str(ev.get("error") or ev.get("message") or ev.get("reason") or "") or error or "turn failed"
        self.emit_init(sid, model)
        for e in entries:
            rec = self._claude_record(e)
            if rec is not None and str(e.get("uuid") or "") not in self.streamed:
                self.emit({**rec, "session_id": sid})
        # Preserve the CLI hook's typed failure, independently of transcript prose.
        # A task or assistant quoting the same words must never quarantine a profile.
        runner_error = ({"source": "claude.StopFailure", "code": "authentication_failed"}
                        if failure and ev.get("error") == "authentication_failed" else None)
        self.emit({"type": "result", "subtype": "error_during_execution" if error else "success",
                   "is_error": bool(error), "result": error or ev.get("last_assistant_message") or "",
                   "session_id": sid, "usage": total, "total_cost_usd": None,
                   **({"runner_error": runner_error} if runner_error else {})})
        self.meta["session_id"] = sid
        return not error

    def codex_thread_started(self, thread: str) -> None:
        if not self.init_sent:
            self.init_sent = True
            self.emit({"type": "thread.started", "thread_id": thread, "launch_mode": "interactive"})

    def emit_codex_text(self, text: str) -> None:
        """One assistant message of the turn, written out when the rollout shows it: the chat gets each
        message as a delta while the turn runs. The text goes out as written: the last one stays the
        turn's final message for the task path (adapters.codex)."""
        if not text:
            return
        self.codex_thread_started(self.rollout_thread() or self.meta.get("session_id") or self.sid)
        self.emit({"type": "item.completed", "item": {"type": "agent_message", "text": text}})
        self.said.append(text)
        self.said_last = True

    def emit_codex(self, done: dict) -> bool:
        ev, before = done["event"], done["totals"] or {}
        # the notify can come before the watch read the rollout to the task's end: its tool calls go out first
        while self.turn_end is None and self.rollout:
            mark = self.scan_from
            self.reply_started(self.progress_size())
            if self.scan_from == mark:
                break
        thread = self.rollout_thread() or str(ev.get("thread-id") or self.meta.get("session_id") or self.sid)
        self.meta["session_id"] = thread
        after = self.codex_totals()
        usage = CODEX_DIALECT.compute_usage(before, after, self.mode)
        self.codex_thread_started(thread)
        final = str(ev.get("last-assistant-message") or "")
        end = self.turn_end or {}
        # A provider's terminal error before any model record (a policy refusal, an auth or API failure)
        # is a failed turn: nothing in it could have recorded an outcome. After model work the turn may
        # already have recorded one, and an interrupt is not the provider's verdict: both stay a turn
        # without a final message, so the runner reads Mesh first.
        error = end.get("error") if not end.get("output") and not end.get("aborted") else ""
        # The final message was streamed only when the rollout was read to the task's end and the last
        # message read from it (none skipped after it) is exactly that text (Codex writes the same string
        # to both); equal text of an earlier message proves nothing. Otherwise (a record longer than one
        # read, a notify ahead of the file) it goes out now: a repeated paragraph beats a lost answer.
        streamed = self.turn_end is not None and self.said_last and bool(self.said) and final == self.said[-1]
        if final and not streamed:
            self.emit_codex_text(final)
        elif not self.said and not error:
            # no text at all: the turn still carries its (empty) message item, as before streaming
            self.emit({"type": "item.completed", "item": {"type": "agent_message", "text": final}})
        # That error reaches the runner's failure handling, even without a notify or final message.
        # A genuinely empty successful turn still uses no_reply below.
        if error:
            self.emit({"type": "turn.failed", "error": {"message": error}, "usage": usage})
            return False
        why = "" if ev.get("last-assistant-message") else str(ev.get("no-reply") or "no final message")
        self.emit({"type": "turn.completed", "usage": usage, **({"no_reply": why[:300]} if why else {})})
        return True

    def emit_start(self) -> None:
        """Session id only, no result: the runner treats the turn as cut off."""
        sid = self.meta.get("session_id") or self.sid
        if not sid or self.init_sent:
            return
        self.emit(self.dialect.format_start_event(sid))

    def emit_error(self, message: str) -> None:
        sid = self.meta.get("session_id") or self.sid
        self.dialect.emit_error_events(sid, message, emit_init=self.emit_init, emit=self.emit)

    # ------------------------------------------------------------------ main
    def print_timing(self, marks: dict) -> None:
        """One stderr line of where a turn's seconds went (the chat delivery logs it)."""
        order = (("session", "start", "ready"), ("idle_paste", "ready", "taken"),
                 ("model_stop", "taken", "stop"), ("emit", "stop", "emit"))
        parts = ["%s=%.1f" % (n, marks[b] - marks[a]) for n, a, b in order if a in marks and b in marks]
        print("timing: " + " ".join(parts), file=sys.stderr, flush=True)

    def claim_window(self) -> None:
        """Claim the window first: the reaper and other drivers' make_room skip a busy one. Under the host start
        lock, the one make_room runs under: its read of "idle" and its close are one step, so a claim cannot land
        between them and the window of a turn that has begun is never closed as idle."""
        self.private_dir()
        with self.host_lock():
            self.meta = read_meta(self.dir, self.key)
            self.meta["busy_pid"] = os.getpid()
            self.save()

    def run(self, prompt: str) -> int:
        self.claim_window()
        self.prompt = prompt        # bound before the first beat: rollout discovery tells cards apart by it
        self.beat(force=True)
        ok, close = False, False
        self.prompt_taken = False
        marks = self.marks = {"start": self.clock()}
        try:
            for start in range(BOOTSTRAP_RETRIES + 1):
                try:
                    self.ensure_session()
                    self.beat("ready", force=True)
                    marks["ready"] = self.clock()
                    done = self.turn(prompt)
                    self.bind_native_late()      # the rollout exists by now, before any result is emitted
                    marks["stop"] = self.clock()
                    break
                except DriverError:
                    line = self.died_in_bootstrap()
                    if not line:
                        raise
                    # proven: the prompt was never taken and the process died while bootstrapping
                    self.delivery_phase("bootstrap-failed", bootstrap_error=line[:300])
                    if start == BOOTSTRAP_RETRIES:
                        raise DriverError(f"{self.harness} exited during start-up {start + 1} times: {line[:300]}",
                                          close=True) from None
                    pause = float(self.t["bootstrap_backoff"]) * (2 ** start)
                    print(f"interactive: {self.harness} exited during start-up, starting again "
                          f"({start + 1}/{BOOTSTRAP_RETRIES}) in {pause:.0f}s: {line[:200]}", file=sys.stderr, flush=True)
                    self.sleep(pause)
            ok = self.dialect.dispatch_emit(self.emit_claude, self.emit_codex, done)
            if self.prompt_intent:
                # A bound native end-of-turn is stronger than stdin write or a busy screen.
                self.emit({"type": "mesh_runner.prompt_ack", "token": self.prompt_intent,
                           "sha256": hashlib.sha256(prompt.encode()).hexdigest()})
                os.fsync(self.out.fileno())
            marks["emit"] = self.clock()
            self.print_timing(marks)
            # a failed turn (StopFailure, an API error) leaves the session in that state
            close = not ok
        except Cancelled:
            self.emit_start()
        except DriverError as e:
            close = e.close
            self.emit_error(str(e))
        except Exception as e:                           # never leave a turn without a result
            close = True
            self.emit_error(f"driver failed: {type(e).__name__}: {str(e)[:200]}")
        finally:
            self.beat("done", force=True)
            self.meta["busy_pid"] = 0
            self.meta["last_end"] = self.clock()
            if not close and self.window_state() == "alive":
                self.save()
            else:
                self.tmux.run("kill-window", "-t", self.target)
                if not self.prompt_intent:
                    forget(self.dir, self.key)
                # Pending outbox recovery needs the session/cursor/hook evidence even
                # when the native session closed with an error. The owner can archive it.
        return 0 if ok else 1


def parse_args(argv: list[str]) -> tuple[dict, list[str]]:
    if "--" not in argv:
        raise SystemExit("usage: tui_driver.py <options> -- <harness argv>")
    i = argv.index("--")
    opts, harness = argv[:i], argv[i + 1:]
    out = {}
    j = 0
    while j < len(opts):
        if not opts[j].startswith("--") or j + 1 >= len(opts):
            raise SystemExit(f"bad option {opts[j]}")
        out[opts[j][2:].replace("-", "_")] = opts[j + 1]
        j += 2
    return out, harness


def timeouts_from(opts: dict) -> dict:
    """Driver timeouts named on the command line; ``--poll`` / ``--settle`` (seconds) are the chat's."""
    return {"background_wait": 60 * float(opts.get("background_wait_minutes", BACKGROUND_WAIT_MINUTES)),
            **{k: float(opts[k]) for k in ("poll", "settle") if k in opts}}


def main(argv: list[str] | None = None) -> int:
    opts, harness = parse_args(list(sys.argv[1:] if argv is None else argv))
    policy_fields = [opts.get(key) for key in ("lane_write_profile", "lane_write_witness", "tmux_socket",
                                                "driver_env_fd")]
    if any(value is not None for value in policy_fields) and not all(policy_fields):
        raise SystemExit("the interactive write policy requires a profile, witness, tmux socket and private environment")
    profile, witness, tmux_socket, env_fd = policy_fields
    pane_policy = LaneWritePolicy(profile, Path(witness)) if profile else None
    env = None
    if env_fd is not None:
        if int(env_fd) <= 2 or not sys.flags.isolated or not sys.flags.no_site:
            raise SystemExit("the interactive driver requires an isolated startup")
        with os.fdopen(int(env_fd), "rb") as source:
            env = json.load(source)
    driver = Driver(harness=opts["harness"], agent=opts["agent"], state=Path(opts["state"]),
                    tmux=Tmux(opts.get("tmux", "tmux"), socket_path=Path(tmux_socket) if tmux_socket else None),
                    max_sessions=int(opts.get("max_sessions", 20)),
                    fast_reserve=int(opts.get("fast_reserve", 0)), work_class=opts.get("work_class", "standard"),
                    cwd=Path(opts["cwd"]), session_id=opts.get("session", ""), mode=opts.get("mode", "start"),
                    key=opts["key"], argv=harness,
                    timeouts=timeouts_from(opts),
                    env=env, pane_policy=pane_policy, fresh_pane=opts.get("fresh_pane") == "1",
                    memory_floor=(float(opts.get("memory_hold_free_pct", 0)), float(opts.get("memory_hold_swap_mb", 0))),
                    memory_evict_at=(float(opts.get("memory_evict_free_pct", 0)), float(opts.get("memory_evict_swap_mb", 0))))

    def interrupt(signum, frame):
        driver.cancelled = True
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    prompt = sys.stdin.read()
    if not prompt or (driver.prompt_sha256 and hashlib.sha256(prompt.encode()).hexdigest() != driver.prompt_sha256):
        # Controller died before a complete registered handoff: no native session or prompt work.
        return 0
    driver.delivery_phase("received")
    return driver.run(prompt)


if __name__ == "__main__":
    sys.exit(main())
