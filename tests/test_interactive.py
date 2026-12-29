"""Interactive launch mode: the driver feeds a live interactive session in tmux.

The harnesses here are fakes that behave like the interactive programs where it matters:
a raw terminal with bracketed paste, Claude Code's command hooks from --settings
(SessionStart, UserPromptSubmit, Stop) and transcript file, Codex's ``notify`` program.
Everything runs on a private tmux server (-S), never the host's sessions.
"""
import hashlib
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from unittest import mock
from pathlib import Path

from mesh_runner import interactive, tui_driver
from mesh_runner.adapters.base import Adapter, Launch
from mesh_runner.adapters.claude import ClaudeAdapter
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.config import ConfigError, load
from mesh_runner.store import ACTIVE, OPEN, Store
from mesh_runner.tui_driver import Driver
from tmux_support import TMUX, PrivateTmux, needs_tmux


FAKE_HARNESS = r'''
import glob, json, os, subprocess, sys, termios, tty, time, uuid
from datetime import datetime, timezone
args = sys.argv[1:]
kind = os.environ["FAKE_KIND"]
root = os.environ["FAKE_ROOT"]
with open(os.path.join(root, "starts"), "a") as fh:
    fh.write(json.dumps(args) + "\n")
with open(os.path.join(root, "envs"), "a") as fh:
    fh.write(json.dumps(sorted(k for k in os.environ if k.startswith("CLAUDE"))) + "\n")
if os.environ.get("FAKE_DIE"):
    print("fatal: cannot start"); sys.stdout.flush(); sys.exit(3)
hooks, notify, sid = {}, None, ""
for i, a in enumerate(args):
    if a == "--settings":
        hooks = json.load(open(args[i + 1])).get("hooks", {})
    if a in ("--session-id", "--resume"):
        sid = args[i + 1]
    if a == "-c" and args[i + 1].startswith("notify="):
        notify = json.loads(args[i + 1][len("notify="):])
    if a == "resume":
        sid = args[i + 1]
fresh = not sid                      # a new session has no earlier turn in its rollout
sid = sid or str(uuid.uuid4())
said = []
transcript = os.path.join(root, f"{sid}.jsonl")

def hook(name, **payload):
    for entry in hooks.get(name, []):
        for h in entry.get("hooks", []):
            subprocess.run(h["command"], shell=True, input=json.dumps(
                {"hook_event_name": name, "session_id": sid, "transcript_path": transcript, **payload}), text=True)

rollout = None
rollout_mode = os.environ.get("FAKE_ROLLOUT", "full")
if kind == "codex":                      # every native Codex turn has a root rollout
    day = os.path.join(os.environ["CODEX_HOME"], "sessions", datetime.now(timezone.utc).strftime("%Y/%m/%d"))
    os.makedirs(day, exist_ok=True)
    rollout = os.path.join(day, "rollout-%s-%s.jsonl" % (datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%S"), sid))
    existing = glob.glob(os.path.join(os.environ["CODEX_HOME"], "sessions", "*", "*", "*", "rollout-*-%s.jsonl" % sid))
    if not fresh and len(existing) == 1:   # resume the staged root, never create a second file for its SID
        rollout = existing[0]

def note(rec):
    rec.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    with open(rollout, "a") as fh:
        fh.write(json.dumps(rec) + "\n")

if rollout and not os.path.exists(rollout):
    note({"type": "session_meta", "payload": {"id": sid, "cwd": os.getcwd(), "source": "cli"}})
if rollout and not fresh:                                    # an earlier turn of this thread, already ended
    note({"type": "response_item", "payload": {"type": "message", "role": "assistant"}})
    note({"type": "event_msg", "payload": {"type": "task_complete", "last_agent_message": "old"}})

def say(prompt):
    reply = os.environ.get("FAKE_REPLY", "⏳ WAIT 2h: fake") + f" [{prompt}]"
    if kind == "claude":
        pid = "" if os.environ.get("FAKE_NO_IDS") else str(uuid.uuid4())
        recorded = '\n\n<pasted_content id="8d5d">\n' + prompt + '\n</pasted_content>'   # how Claude Code records a paste
        hook("UserPromptSubmit", prompt=recorded, prompt_id=pid)
        if os.environ.get("FAKE_FAIL"):          # an API failure ends the turn, without prompt_id
            sys.stdout.write("API Error: 429 rate_limit_error\r\n"); sys.stdout.flush()
            hook("StopFailure", error="rate_limit_error: usage limit reached")
            return
        if os.environ.get("FAKE_BANNER"):        # a limit banner and no hook at all
            sys.stdout.write("\x1b[2J\x1b[HYou've hit your usage limit · resets 5pm\r\n> \r\n"); sys.stdout.flush()
            return
        if os.environ.get("FAKE_BLOCKED"):       # a Stop hook blocks the stop: Claude goes on
            with open(transcript, "a") as fh:
                fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": prompt}}) + "\n")
            hook("Stop", last_assistant_message="partial", prompt_id=pid)
            sys.stdout.write("✻ Working… (esc to interrupt)\r\n"); sys.stdout.flush()
            time.sleep(3)
            with open(transcript, "a") as fh:
                fh.write(json.dumps({"type": "assistant", "message": {"id": "late", "model": "fake",
                    "content": [{"type": "text", "text": "final answer"}], "usage": {"output_tokens": 4}}}) + "\n")
            sys.stdout.write("\x1b[2J\x1b[H> \r\n"); sys.stdout.flush()
            hook("Stop", last_assistant_message="final answer", prompt_id=pid)
            return
        if os.environ.get("FAKE_BG_TASK"):       # the turn ends on text while its background check runs
            task = {"id": "bgtask1", "type": "shell", "status": "running", "description": "run the tests"}
            first = [{"type": "text", "text": "Tests still run in the background; I continue when they finish"}]
            if os.environ.get("FAKE_BG_CMD"):    # ... after the turn already called a Mesh turn command
                first = [{"type": "tool_use", "id": "tu-1", "name": "mcp__evc-mesh__wait_for", "input": {}}] + first
            with open(transcript, "a") as fh:
                fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": recorded}}) + "\n")
                fh.write(json.dumps({"type": "assistant", "message": {"id": "bg1-" + pid, "model": "fake",
                    "content": first, "usage": {"output_tokens": 3}}}) + "\n")
                if os.environ.get("FAKE_BG_CMD"):
                    fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": "tu-1",
                         "is_error": os.environ["FAKE_BG_CMD"] == "refused", "content": "ok"}]}}) + "\n")
            hook("Stop", last_assistant_message=first[-1]["text"], prompt_id=pid, background_tasks=[task])
            if os.environ["FAKE_BG_TASK"] == "never":
                return
            time.sleep(float(os.environ["FAKE_BG_TASK"]))
            note_text = ("<task-notification>\n<task-id>bgtask1</task-id>\n<status>completed</status>\n"
                         "<summary>Background command completed (exit code 0)</summary>\n</task-notification>")
            # FAKE_BG_CHAIN=n: n notification turns that start the next check and end on text again
            for step in range(int(os.environ.get("FAKE_BG_CHAIN") or 0)):
                pid_n = str(uuid.uuid4())
                hook("UserPromptSubmit", prompt=note_text, prompt_id=pid_n)
                chained = "check %d still runs in the background" % (step + 2)
                with open(transcript, "a") as fh:
                    fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": note_text}}) + "\n")
                    fh.write(json.dumps({"type": "assistant", "message": {"id": "bgc%d-%s" % (step, pid), "model": "fake",
                        "content": [{"type": "text", "text": chained}], "usage": {"output_tokens": 1}}}) + "\n")
                hook("Stop", last_assistant_message=chained, prompt_id=pid_n, background_tasks=[task])
                time.sleep(float(os.environ["FAKE_BG_TASK"]))
            pid2 = str(uuid.uuid4())
            hook("UserPromptSubmit", prompt=note_text, prompt_id=pid2)
            with open(transcript, "a") as fh:
                fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": note_text}}) + "\n")
                fh.write(json.dumps({"type": "assistant", "message": {"id": "bg2-" + pid, "model": "fake",
                    "content": [{"type": "tool_use", "id": "tu-2", "name": "mcp__evc-mesh__continue_next", "input": {}},
                                {"type": "text", "text": "tests passed, turn command sent"}],
                    "usage": {"output_tokens": 5}}}) + "\n")
            hook("Stop", last_assistant_message="tests passed, turn command sent", prompt_id=pid2, background_tasks=[])
            return
        if os.environ.get("FAKE_SLOW"):          # a long think / tool: the screen is busy, the transcript silent
            sys.stdout.write("\x1b[2J\x1b[H✻ Working… (esc to interrupt)\r\n"); sys.stdout.flush()
            time.sleep(float(os.environ["FAKE_SLOW"]))
            sys.stdout.write("\x1b[2J\x1b[H> \r\n"); sys.stdout.flush()
        with open(transcript, "a") as fh:
            fh.write(json.dumps({"type": "user", "message": {"role": "user", "content": recorded}}) + "\n")
            for n in (1, 2):
                fh.write(json.dumps({"type": "assistant", "message": {"id": "m%d-%s" % (n, len(prompt)), "model": "fake",
                    "content": [{"type": "text", "text": reply}],
                    "usage": {"input_tokens": 3, "cache_read_input_tokens": 100, "output_tokens": 7}}}) + "\n")
        if os.environ.get("FAKE_STALE_STOP"):     # a cut-off earlier turn reports late
            hook("Stop", last_assistant_message="OLD TURN", prompt_id="" if os.environ.get("FAKE_NO_IDS") else "old-prompt")
        hook("Stop", last_assistant_message=reply, prompt_id=pid)
        if os.environ.get("FAKE_BG"):            # a background task finishes: Claude goes on alone
            sys.stdout.write("\x1b[2J\x1b[H✽ Forging… (3s · ↓ 12 tokens)\r\n"); sys.stdout.flush()
            time.sleep(float(os.environ["FAKE_BG"]))
            with open(transcript, "a") as fh:
                fh.write(json.dumps({"type": "assistant", "message": {"id": "bg-%s" % pid, "model": "fake",
                    "content": [{"type": "text", "text": "background result read"}], "usage": {"output_tokens": 2}}}) + "\n")
            sys.stdout.write("\x1b[2J\x1b[H✻ Sautéed for 3s\r\n> \r\n"); sys.stdout.flush()
    else:
        print("Working (1s • esc to interrupt)"); sys.stdout.flush()
        if rollout and rollout_mode == "silent":   # busy, writes nothing (the test writes the native turn)
            time.sleep(1.5)
            sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
            return
        turn = "turn-%d" % (len(said) + 1)

        def quoted_title():
            # Codex titles the thread in a side task of its own thread and turn: its one input message
            # quotes our prompt, and it notifies within seconds, while our turn is still running
            if os.environ.get("FAKE_TITLE") != "quoted":
                return
            subprocess.run([*notify, json.dumps({"type": "agent-turn-complete", "thread-id": "title-thread",
                            "turn-id": "title-turn", "input-messages": [
                                "Generate a concise, single-line task title. Do not answer the request.\n\n"
                                "User prompt:\n" + prompt],
                            "last-assistant-message": '{"title":"Fix the lint"}'})])
            time.sleep(2.0)
        if not rollout:
            quoted_title()
        if rollout:
            time.sleep(1.0)
            note({"type": "event_msg", "payload": {"type": "task_started", "turn_id": turn}})
            note({"type": "response_item", "payload": {"type": "message", "role": "user",
                  "content": [{"type": "input_text", "text": prompt}]}})     # Codex records the prompt text
            note({"type": "event_msg", "payload": {"type": "token_count"}})
            if os.environ.get("FAKE_CODEX_TIP"):
                # External harness UI stays idle across several banner scans before its native end.
                sys.stdout.write("\x1b[2J\x1b[H" + os.environ["FAKE_CODEX_TIP"] +
                                 "\r\n› Ask Codex to do anything\r\n  ? for shortcuts\r\n")
                sys.stdout.flush()
                time.sleep(2.0)
            quoted_title()
            if rollout_mode in ("empty", "refused"):  # no model record or notify
                error = {
                    "refused": {"message": "This content was flagged for possible cybersecurity risk.",
                                "codex_error_info": "cyber_policy"},
                }.get(rollout_mode)
                note({"type": "event_msg", "payload": {"type": "task_complete", "last_agent_message": None,
                      **({"error": error} if error else {})}})
                sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
                return
            if rollout_mode == "aborted":     # interrupted (Escape) before any model record
                note({"type": "event_msg", "payload": {"type": "turn_aborted"}})
                sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
                return
            note({"type": "response_item", "payload": {"type": "reasoning"}})
            note({"type": "response_item", "payload": {"type": "message", "role": "assistant"}})
            if rollout_mode == "errored":     # model work, then the API fails: no final message, no notify
                note({"type": "event_msg", "payload": {"type": "task_complete", "last_agent_message": None,
                      "error": {"message": "at capacity", "codex_error_info": "server_overloaded"}}})
                sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
                return
            note({"type": "event_msg", "payload": {"type": "task_complete", "last_agent_message": reply}})
            if rollout_mode == "nonotify":    # the end is in the rollout only
                sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
                return
            time.sleep(1.0)
        if os.environ.get("FAKE_TITLE") == "1":  # a side task in its own thread notifies first
            subprocess.run([*notify, json.dumps({"type": "agent-turn-complete", "thread-id": "title-thread",
                            "input-messages": ["Generate a concise title"], "last-assistant-message": "{}"})])
        said.append(prompt)                      # Codex lists every user message of the thread
        subprocess.run([*notify, json.dumps({"type": "agent-turn-complete", "thread-id": sid, "turn-id": turn,
                        "input-messages": [] if os.environ.get("FAKE_BARE") else list(said),
                        "last-assistant-message": reply})])
        sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
    print("done:", reply); sys.stdout.flush()

fd = sys.stdin.fileno()
tty.setraw(fd)
if os.environ.get("FAKE_TRUST"):                # Claude's first-run question, "No" preselected
    choice = 0
    while True:
        opts = ["No, exit", "Yes, I trust this folder"]
        sys.stdout.write("\x1b[2J\x1b[HQuick safety check: Is this a project you created or one you trust?\r\n")
        for i, o in enumerate(opts):
            sys.stdout.write(("❯ " if i == choice else "  ") + o + "\r\n")
        sys.stdout.flush()
        key = os.read(fd, 8)
        if key in (b"\r", b"\n"):
            if choice == 0:
                sys.exit(1)
            break
        if key.endswith(b"B"):
            choice = 1
if kind == "claude" and os.environ.get("FAKE_ADD_DIR_MENU"):
    # Claude Code 2.1.330: one question per --add-dir of an untrusted repository, "No, exit" preselected,
    # the path wrapped mid-token at the pane width; FAKE_MENU_LAG: the next menu is drawn late
    dirs = [args[i + 1] for i, a in enumerate(args) if a == "--add-dir"]
    for n, d in enumerate(dirs):
        choice = 0
        while True:
            body = ["Adding a new directory:", d[:30], d[30:]]
            if n % 2 == 0:
                repo = d.rsplit("/", 1)[0] + ".git"
                body += ["This directory is part of the repository at " + repo[:20], repo[20:] +
                         ". Trusting it trusts that whole repository, including",
                         "its other worktrees and subdirectories."]
            body += ["This session hasn't worked here before. Is this a directory you created or one you trust?",
                     "Security guide"]
            sys.stdout.write("\x1b[2J\x1b[H" + "".join(" %s\r\n" % x for x in body))
            for i, o in enumerate(["No, exit", "Yes, add it"]):
                sys.stdout.write((" ❯ " if i == choice else "   ") + o + "\r\n")
            sys.stdout.write(" Enter to confirm · Esc to cancel\r\n")
            sys.stdout.flush()
            key = os.read(fd, 8)
            if key in (b"\r", b"\n"):
                if choice == 0:
                    sys.exit(1)
                time.sleep(float(os.environ.get("FAKE_MENU_LAG", "0")))
                break
            if key.endswith(b"B"):
                choice = 1
    sys.stdout.write("\x1b[2J\x1b[H"); sys.stdout.flush()   # the answered menu leaves the screen
if kind == "claude" and "--resume" in args and os.environ.get("FAKE_HISTORY"):
    # a resumed session draws its history: here it ends with the limit notice of the account it last ran on
    sys.stdout.write("\r\n> earlier prompt\r\n" + os.environ["FAKE_HISTORY"] + "\r\n")
require_frame = os.environ.get("FAKE_NO_BRACKET_MODE")
sys.stdout.write(("" if require_frame else "\x1b[?2004h") + "\r\n" +
                 ("› Ask Codex to do anything\r\n" if kind == "codex" else "> \r\n"))
sys.stdout.flush()
if kind == "codex" and os.environ.get("FAKE_UPDATE"):   # Codex's startup update menu
    choice = 0
    while True:
        opts = ["1. Update now", "2. Skip", "3. Skip until next version"]
        sys.stdout.write("\x1b[2J\x1b[HUpdate available! 0.159 -> 0.163\r\n")
        for i, o in enumerate(opts):
            sys.stdout.write(("› " if i == choice else "  ") + o + "\r\n")
        sys.stdout.flush()
        key = os.read(fd, 8)
        if key in (b"\r", b"\n"):
            if choice == 0:
                print("updating..."); sys.stdout.flush(); time.sleep(30); sys.exit(0)
            break
        if key.endswith(b"B"):
            choice = min(choice + 1, 2)
    sys.stdout.write("\x1b[2J\x1b[H› Ask Codex to do anything\r\n"); sys.stdout.flush()
if kind == "codex" and os.environ.get("FAKE_BOOTSTRAP_FAIL"):   # Codex's account check timing out
    if len(open(os.path.join(root, "starts")).read().splitlines()) <= int(os.environ["FAKE_BOOTSTRAP_FAIL"]):
        time.sleep(1.5)
        sys.stdout.write("\r\nError: account/read failed during TUI bootstrap: account/read failed: "
                         "workspace routing discovery timed out (code -32603)\r\n"); sys.stdout.flush()
        sys.exit(1)
if kind == "claude":
    hook("SessionStart", source="resume" if "--resume" in args else "startup")
buf, pasting, data = "", False, b""
while True:
    ch = os.read(fd, 1)
    if not ch:
        break
    data += ch
    if data.startswith(b"\x1b"):
        if data == b"\x1b[200~":
            pasting, data = True, b""
        elif data == b"\x1b[201~":
            pasting, data = False, b""
            sys.stdout.write("[Pasted text #1 +%d lines]\r\n" % buf.count("\r")); sys.stdout.flush()   # the TUI's paste chip
        elif len(data) >= 6 or (len(data) > 1 and data[1:2] != b"["):
            data = b""
        continue
    if pasting:
        buf += data.decode(errors="replace")
        data = b""
        continue
    if require_frame and not buf:   # raw paste has no staged input to submit
        data = b""
        continue
    if data in (b"\r", b"\n"):
        if buf and os.environ.get("FAKE_DIE_ON_PROMPT"):   # took the prompt, started, then died
            note({"type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn-1"}})
            note({"type": "response_item", "payload": {"type": "message", "role": "user",
                  "content": [{"type": "input_text", "text": buf}]}})
            print("Working (1s • esc to interrupt)"); sys.stdout.flush(); time.sleep(1.5)
            print(buf.strip().splitlines()[-1]); sys.stdout.flush(); sys.exit(1)
        if buf:
            say(buf)
        buf = ""
    else:
        buf += data.decode(errors="replace")
    data = b""
'''


class FakeStore:
    def __init__(self, attempts):
        self.attempts = attempts

    def get(self, key):
        return self.attempts.get(key)


class A:
    def __init__(self, state, wait=None):
        self.state, self.wait = state, wait or {}


@needs_tmux
class DriverTurns(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.sock = PrivateTmux(self).socket
        self.tmux = interactive.Tmux(TMUX, socket_path=self.sock)
        self.fake = self.root / "harness.py"
        self.fake.write_text(f"#!{sys.executable}\n" + FAKE_HARNESS)
        self.fake.chmod(0o755)
        self.state = self.root / "state" / "interactive" / "builder"
        self.cwd = self.root / "profile"
        self.cwd.mkdir()

    def driver(self, kind, key="att-1", sid="", mode="start", kw=None, extra=(), **env):
        kw = kw or {}
        argv = [str(self.fake), *extra]
        if kind == "claude":
            argv += ["--resume" if mode == "resume" else "--session-id", sid]
        elif mode == "resume" and sid:
            argv += ["resume", sid]
        out = io.StringIO()
        d = Driver(harness=kind, agent="builder", state=self.state, tmux=self.tmux, max_sessions=10, cwd=self.cwd,
                   session_id=sid, mode=mode, key=key, argv=argv, out=out,
                   env={"PATH": os.environ.get("PATH", ""), "FAKE_KIND": kind, "FAKE_ROOT": str(self.root),
                        "HOME": os.environ.get("HOME", ""), "CODEX_HOME": str(self.root / "codexhome"), **env},
                   timeouts={"ready": 15, "accept": 8, "poll": 0.1, "scan": 2, "interrupt": 2,
                             "bootstrap_backoff": 0.0}, **kw)
        return d, out

    def events(self, out):
        return [json.loads(x) for x in out.getvalue().splitlines() if x.strip()]

    def starts(self):
        p = self.root / "starts"
        return p.read_text().splitlines() if p.exists() else []

    def test_claude_turn_lands_in_a_live_session_and_parses_like_headless(self):
        d, out = self.driver("claude", sid="s-1")
        self.assertEqual(d.run("Investigate the failing build\nand report."), 0)
        evs = self.events(out)
        self.assertEqual(evs[0]["type"], "system")
        self.assertEqual(evs[-1]["type"], "result")
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        r = ClaudeAdapter().parse(log)
        self.assertTrue(r.finished)
        self.assertFalse(r.is_error)
        self.assertEqual(r.session_id, "s-1")
        self.assertIn("⏳ WAIT 2h", r.final_text)
        # the whole paste arrived as one prompt (tmux sends the line break as CR inside the paste)
        self.assertRegex(r.final_text, r"Investigate the failing build[\r\n]and report\.")
        self.assertIsNone(r.cost_usd)                                      # a subscription turn has no price
        self.assertEqual(r.usage["output_tokens"], 14)                     # both messages, once each
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {"att-1": True})
        # the next turn goes into the same live session: no second start
        d2, out2 = self.driver("claude", sid="s-1", mode="resume")
        self.assertEqual(d2.run("Second turn"), 0)
        self.assertEqual(len(self.starts()), 1)
        log.write_text(out2.getvalue())
        r2 = ClaudeAdapter().parse(log)
        self.assertIn("Second turn", r2.final_text)
        self.assertEqual(r2.usage["output_tokens"], 14)                    # only this turn's messages
        self.assertIn("--settings", json.loads(self.starts()[0]))

    def test_a_start_never_reuses_a_window_and_a_changed_command_restarts_it(self):
        d, _ = self.driver("claude", sid="s-1")
        self.assertEqual(d.run("one"), 0)
        d, _ = self.driver("claude", sid="s-2")                            # a new session for the attempt
        self.assertEqual(d.run("two"), 0)
        self.assertEqual(len(self.starts()), 2)
        d, _ = self.driver("claude", sid="s-2", mode="resume", CLAUDE_CONFIG_DIR="/other/account")
        self.assertEqual(d.run("three"), 0)                                # account switch: new process
        self.assertEqual(len(self.starts()), 3)
        self.assertIn("--resume", self.starts()[-1])

    def test_codex_turn_takes_the_thread_from_notify(self):
        d, out = self.driver("codex")
        self.assertEqual(d.run("Fix the lint"), 0)
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        r = CodexAdapter().parse(log)
        self.assertTrue(r.finished)
        self.assertFalse(r.is_error)
        self.assertTrue(r.session_id)
        self.assertIn("Fix the lint", r.final_text)
        start = json.loads(self.starts()[0])
        self.assertTrue(any(x.startswith("notify=") for x in start))
        self.assertTrue(any("trust_level" in x for x in start))
        d2, _ = self.driver("codex", sid=r.session_id, mode="resume")
        self.assertEqual(d2.run("again"), 0)
        self.assertEqual(len(self.starts()), 1)

    def test_codex_delivery_when_tmux_has_no_bracketed_paste_flag(self):
        thread = ""
        prompts = []
        for mode in ("start", "resume"):
            with self.subTest(mode=mode):
                d, _ = self.driver("codex", sid=thread, mode=mode, key=mode, FAKE_NO_BRACKET_MODE="1")
                d.t.update(paste=0.2, accept=2)
                prompt = f"Read the {mode} build report\nthen state the result."
                prompts.append(prompt)
                d.private_dir()
                d.prompt_intent = f"intent-{mode}"
                d.prompt_sha256 = hashlib.sha256(prompt.encode()).hexdigest()
                interactive.write_delivery(d.dir, d.key, {
                    "phase": "received", "token": d.prompt_intent, "sha256": d.prompt_sha256,
                })
                with tempfile.TemporaryFile(mode="w+") as out:
                    d.out = out
                    result = d.run(prompt)
                    out.seek(0)
                    events = [json.loads(line) for line in out]
                self.assertEqual(result, 0, events)
                journal = interactive.read_delivery(d.dir, d.key)
                self.assertEqual(journal["phase"], "accepted")
                self.assertEqual([e for e in events if e["type"] == "mesh_runner.prompt_ack"], [{
                    "type": "mesh_runner.prompt_ack", "token": d.prompt_intent, "sha256": d.prompt_sha256,
                }])
                self.assertEqual(d.rollout_user_texts(journal["rollout"]), prompts)
                if mode == "resume":
                    self.assertEqual(journal["session_id"], thread)
                thread = journal["session_id"]

    def test_codex_resume_submits_once_in_tmux_copy_mode(self):
        first, _ = self.driver("codex")
        self.assertEqual(first.run("First turn"), 0)
        self.assertEqual(self.tmux.run("copy-mode", "-t", first.target).returncode, 0)
        mode = self.tmux.run("display-message", "-p", "-t", first.target, "#{pane_in_mode}")
        self.assertEqual(mode.stdout.strip(), "1")

        d, _ = self.driver("codex", sid=first.meta["session_id"], mode="resume")
        d.t.update(paste=0.25, accept=1.5)
        prompt = "Continue the build\n/work/one\n/work/two\n".ljust(2356, "x") + "\n"
        d.prompt_intent = "resume-intent"
        d.prompt_sha256 = hashlib.sha256(prompt.encode()).hexdigest()
        interactive.write_delivery(d.dir, d.key, {
            "phase": "received", "token": d.prompt_intent, "sha256": d.prompt_sha256,
        })
        with tempfile.TemporaryFile(mode="w+") as out:
            d.out = out
            result = d.run(prompt)
            out.seek(0)
            events = [json.loads(line) for line in out]
        self.assertEqual(result, 0, events)
        self.assertEqual(len(self.starts()), 1)
        journal = interactive.read_delivery(d.dir, d.key)
        self.assertEqual(journal["phase"], "accepted")
        self.assertEqual(d.rollout_user_texts(journal["rollout"]), ["First turn", prompt])
        types = [e["type"] for e in events]
        self.assertEqual(types.count("mesh_runner.prompt_ack"), 1)
        self.assertEqual(types.count("turn.completed"), 1)

    def test_codex_usage_tip_does_not_fail_an_accepted_turn(self):
        tip = ("└ Tip: When signed in with ChatGPT, use /usage to check your account usage\r\n"
               "  and access available usage limit resets.")
        d, out = self.driver("codex", FAKE_CODEX_TIP=tip)
        d.t["scan"] = 0.2
        self.assertEqual(d.run("Continue once"), 0, out.getvalue())
        events = self.events(out)
        self.assertFalse(any(e.get("type") == "turn.failed" for e in events), events)
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        result = CodexAdapter().parse(log)
        self.assertTrue(result.finished)
        self.assertFalse(result.is_error)
        self.assertIn("Continue once", result.final_text)
        self.assertEqual(len(self.starts()), 1)
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {"att-1": True})

    def test_codex_start_up_exit_is_started_again_and_the_turn_lands(self):
        d, out = self.driver("codex", FAKE_BOOTSTRAP_FAIL="1")
        self.assertEqual(d.run("Fix the lint"), 0, out.getvalue()[-400:])
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        r = CodexAdapter().parse(log)
        self.assertTrue(r.finished)
        self.assertFalse(r.is_error)
        self.assertIn("Fix the lint", r.final_text)
        self.assertEqual(len(self.starts()), 2)                              # the dead start, then one that lives
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {"att-1": True})

    def test_codex_start_up_exits_give_up_after_the_retries(self):
        d, out = self.driver("codex", FAKE_BOOTSTRAP_FAIL="9")
        self.assertEqual(d.run("Fix the lint"), 1)
        self.assertEqual(len(self.starts()), 3)                              # first start + two retries
        last = self.events(out)[-1]
        self.assertEqual(last["type"], "turn.failed")
        self.assertIn("TUI bootstrap", last["error"]["message"])
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})

    def test_start_up_exit_is_logged_with_its_error_line_and_waits_between_starts(self):
        naps = []

        def nap(x):
            naps.append(x)
            # Only shorten backoff. The fake TUI exits 1.5 s after drawing the composer,
            # so the driver must get its real idle settle before deciding whether to paste.
            time.sleep(0.05 if x >= 7.0 else x)

        d, out = self.driver("codex", FAKE_BOOTSTRAP_FAIL="9", kw={"sleep": nap})
        d.t["bootstrap_backoff"] = 7.0
        err = io.StringIO()
        with mock.patch.object(sys, "stderr", err):
            self.assertEqual(d.run("Fix the lint"), 1)
        self.assertEqual([n for n in naps if n >= 7.0], [7.0, 14.0])          # doubled, none after the last start
        lines = [x for x in err.getvalue().splitlines() if "starting again" in x]
        self.assertEqual(len(lines), 2)
        self.assertTrue(all("TUI bootstrap" in x for x in lines), lines)

    def test_a_prompt_quoting_the_start_up_error_is_never_sent_twice(self):
        # the phrase is the prompt's last line and the process exits non-zero, but only after
        # it took the prompt: a new window could deliver it twice, so the turn fails instead
        d, out = self.driver("codex", FAKE_DIE_ON_PROMPT="1")
        prompt = "Investigate this log line:\nError: account/read failed during TUI bootstrap: timed out"
        self.assertEqual(d.run(prompt), 1)
        self.assertEqual(len(self.starts()), 1)
        self.assertEqual(self.events(out)[-1]["type"], "turn.failed")

    def test_a_harness_dying_for_another_reason_is_not_started_again(self):
        d, out = self.driver("codex", FAKE_DIE="1")
        self.assertEqual(d.run("x"), 1)
        self.assertEqual(len(self.starts()), 1)
        last = self.events(out)[-1]
        self.assertEqual(last["type"], "turn.failed")
        self.assertIn("fatal: cannot start", last["error"]["message"])

    def test_claude_folder_trust_question_is_answered_yes(self):
        d, out = self.driver("claude", sid="s-1", FAKE_TRUST="1")
        self.assertEqual(d.run("hello"), 0, out.getvalue()[-400:])
        self.assertFalse(self.events(out)[-1]["is_error"])

    def add_dirs(self, n):
        return [x for i in range(n) for x in ("--add-dir", f"/fleet/worktrees/Lane/repo-{i}/slot-{i}")]

    def test_claude_add_dir_trust_question_per_repository_is_answered_yes(self):
        # five untrusted repositories, each its own menu drawn late: the start-up limit counts menus,
        # not keys, and a stale screen never gets a second Enter that lands on the next menu's "No, exit"
        d, out = self.driver("claude", sid="s-1", extra=self.add_dirs(5), FAKE_ADD_DIR_MENU="1",
                             FAKE_MENU_LAG="0.8")
        self.assertEqual(d.run("hello"), 0, out.getvalue()[-400:])
        self.assertFalse(self.events(out)[-1]["is_error"])
        self.assertEqual(len(self.starts()), 1)

    def test_start_up_menus_past_the_limit_name_the_menu_left_open(self):
        d, out = self.driver("claude", sid="s-1", extra=self.add_dirs(4), FAKE_ADD_DIR_MENU="1")
        d.t["startup_menus"] = 2
        self.assertEqual(d.run("hello"), 1)
        msg = self.events(out)[-1]["result"]
        self.assertTrue(msg.startswith("interactive session did not become ready: "), msg)
        self.assertIn("Adding a new directory: /fleet/worktrees/Lane/repo-2/slot-2", msg)
        self.assertIn("No, exit", msg)
        self.assertIn("Yes, add it", msg)

    def test_codex_side_task_notification_is_not_the_turn(self):
        d, out = self.driver("codex", FAKE_TITLE="1")
        self.assertEqual(d.run("Fix the lint"), 0)
        texts = [e["item"]["text"] for e in self.events(out) if e.get("type") == "item.completed"]
        self.assertEqual(len(texts), 1)
        self.assertIn("Fix the lint", texts[0])
        thread = [e["thread_id"] for e in self.events(out) if e.get("type") == "thread.started"][0]
        self.assertNotEqual(thread, "title-thread")

    def assert_title_task_is_not_the_turn(self, out, thread=None):
        evs = self.events(out)
        texts = [e["item"]["text"] for e in evs if e.get("type") == "item.completed"]
        self.assertEqual(len(texts), 1, out.getvalue()[-400:])
        self.assertNotIn('"title"', texts[0])                     # never the side task's title as the reply
        self.assertIn("WAIT 2h: fake [Fix the lint", texts[0])
        threads = [e["thread_id"] for e in evs if e.get("type") == "thread.started"]
        self.assertNotIn("title-thread", threads)
        if thread:
            self.assertEqual(threads, [thread])

    def test_codex_title_task_quoting_the_prompt_does_not_end_a_new_sessions_turn(self):
        d, out = self.driver("codex", FAKE_TITLE="quoted")
        self.assertEqual(d.run("Fix the lint"), 0)
        self.assert_title_task_is_not_the_turn(out)
        self.assertNotEqual(d.meta.get("session_id"), "title-thread")   # the next turn resumes our thread

    def test_codex_title_task_quoting_the_prompt_does_not_end_a_resumed_turn(self):
        d, out = self.driver("codex", sid=self.THREAD, mode="resume", FAKE_ROLLOUT="full", FAKE_TITLE="quoted",
                             CODEX_HOME=str(self.root / "codexhome"))
        self.assertEqual(d.run("Fix the lint"), 0)
        self.assert_title_task_is_not_the_turn(out, thread=self.THREAD)
        self.assertEqual(d.meta.get("session_id"), self.THREAD)

    def test_codex_notify_of_another_turn_or_thread_is_not_ours(self):
        d, _ = self.driver("codex", sid=self.THREAD, mode="resume")
        d.prompt = "Fix the lint\nand report."
        mine = {"type": "agent-turn-complete", "thread-id": self.THREAD, "turn-id": "t-1",
                "input-messages": ["earlier", "Fix the lint\rand report."]}
        self.assertTrue(d.ours(mine))
        # the title side task quotes our prompt after its own instructions
        self.assertFalse(d.ours({**mine, "thread-id": "title-thread", "turn-id": "t-9",
                                 "input-messages": ["Generate a title.\n\nUser prompt:\nFix the lint\nand report."]}))
        d.turn_id = "t-1"                                        # the rollout named the turn our prompt started
        self.assertTrue(d.ours(mine))
        self.assertFalse(d.ours({**mine, "turn-id": "t-2"}))
        self.assertTrue(d.ours({k: v for k, v in mine.items() if k != "turn-id"}))

    def test_codex_notify_must_carry_the_whole_prompt_not_only_its_opening(self):
        d, _ = self.driver("codex", sid=self.THREAD, mode="resume")
        opening = "[fleet] shared preamble of every runner prompt. " * 8          # > 200 characters
        d.prompt = opening + "Task A: fix the lint\nand report."
        ev = {"type": "agent-turn-complete", "thread-id": self.THREAD, "turn-id": "t-1"}
        self.assertFalse(d.ours({**ev, "input-messages": [opening + "Task B: something else"]}))
        self.assertFalse(d.ours({**ev, "input-messages": [opening]}))                 # cut short
        self.assertTrue(d.ours({**ev, "input-messages": ["earlier", d.prompt]}))
        # whitespace as the TUI records a paste (CR for the line break, re-wrapped spaces) still matches
        self.assertTrue(d.ours({**ev, "input-messages": [d.prompt.replace("\n", "\r").replace(". ", ".  ")]}))

    def test_codex_notify_without_input_messages_ends_the_turn_it_names(self):
        d, out = self.driver("codex", sid=self.THREAD, mode="resume", FAKE_ROLLOUT="full", FAKE_BARE="1",
                             CODEX_HOME=str(self.root / "codexhome"))
        d.t["beat"] = 0.1
        self.assertEqual(d.run("Fix the lint"), 0)
        self.assertEqual(d.turn_id, "turn-1")                    # read from the rollout's task_started
        texts = [e["item"]["text"] for e in self.events(out) if e.get("type") == "item.completed"]
        self.assertEqual(len(texts), 1)
        self.assertIn("WAIT 2h: fake [Fix the lint", texts[0])

    def test_codex_notify_without_input_messages_needs_our_turn_id(self):
        d, _ = self.driver("codex", sid=self.THREAD, mode="resume")
        d.prompt = "Fix the lint"
        bare = {"type": "agent-turn-complete", "thread-id": self.THREAD, "last-assistant-message": '{"title":"x"}'}
        # our thread alone is no evidence of our prompt: not before the rollout named our turn
        self.assertFalse(d.ours(bare))
        self.assertFalse(d.ours({**bare, "turn-id": "t-1"}))
        self.assertFalse(d.ours({**bare, "input-messages": []}))
        d.turn_id = "t-1"
        self.assertFalse(d.ours(bare))                           # names no turn: still not ours
        self.assertFalse(d.ours({**bare, "turn-id": "title-turn"}))
        self.assertTrue(d.ours({**bare, "turn-id": "t-1"}))
        self.assertTrue(d.ours({**bare, "thread-id": "", "turn-id": "t-1", "input-messages": [" "]}))

    THREAD = "11111111-2222-3333-4444-555555555555"

    def codex_rollout_turn(self, how):
        d, out = self.driver("codex", sid=self.THREAD, mode="resume", FAKE_ROLLOUT=how,
                             CODEX_HOME=str(self.root / "codexhome"))
        d.t["beat"] = 0.1
        return d, out

    def assert_no_outcome_turn(self, d, out):
        start = time.time()
        self.assertEqual(d.run("Fix the lint"), 0, out.getvalue()[-300:])
        self.assertLess(time.time() - start, 12)                  # not the 40 min watchdog
        evs = self.events(out)
        self.assertEqual([e["thread_id"] for e in evs if e["type"] == "thread.started"], [self.THREAD])
        self.assertEqual([e["item"]["text"] for e in evs if e["type"] == "item.completed"], [""])
        self.assertEqual(evs[-1]["type"], "turn.completed")
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        self.assertEqual(CodexAdapter().parse(log).final_text, "")  # no outcome declared
        self.assertEqual(interactive.read_progress(self.state, "att-1")["phase"], "done")

    def test_codex_task_that_ends_with_no_model_record_ends_the_turn_as_no_output(self):
        self.assert_no_outcome_turn(*self.codex_rollout_turn("empty"))

    def assert_failed_codex_turn(self, d, out, error):
        start = time.time()
        self.assertEqual(d.run("Fix the lint"), 1, out.getvalue()[-300:])
        self.assertLess(time.time() - start, 12)
        evs = self.events(out)
        self.assertEqual(evs[-1]["type"], "turn.failed")
        self.assertIn(error, evs[-1]["error"]["message"])
        self.assertFalse(any(e["type"] == "turn.completed" for e in evs))
        log = self.root / "turn.jsonl"
        log.write_text(out.getvalue())
        result = CodexAdapter().parse(log)
        self.assertTrue(result.is_error)
        self.assertTrue(result.finished)
        self.assertEqual(result.session_id, self.THREAD)
        self.assertIn(error, result.error)
        # a failed turn closes its window and forgets it, as a Claude StopFailure does
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})
        self.assertEqual(interactive.read_progress(self.state, "att-1"), {})
        return result

    def test_codex_policy_refusal_reaches_the_adapter_as_a_failed_turn(self):
        d, out = self.codex_rollout_turn("refused")
        self.assert_failed_codex_turn(d, out, "cyber_policy")
        self.assertFalse(d.turn_end["output"])
        self.assertIn("flagged for possible cybersecurity risk", CodexAdapter().parse(self.root / "turn.jsonl").error)
        # no synthetic empty message before the failure: the adapter still sees a turn without model work
        self.assertEqual([e for e in self.events(out) if e["type"] == "item.completed"], [])

    def test_codex_task_that_ends_with_an_error_after_model_work_ends_the_turn_as_no_output(self):
        # model work may already have recorded the turn's outcome in Mesh: the runner reads it first
        d, out = self.codex_rollout_turn("errored")
        self.assert_no_outcome_turn(d, out)
        self.assertFalse(any(e["type"] == "turn.failed" for e in self.events(out)))
        self.assertTrue(d.turn_end["output"])
        self.assertIn("server_overloaded", d.turn_end["error"])

    def test_codex_turn_interrupted_before_model_work_ends_the_turn_as_no_output(self):
        d, out = self.codex_rollout_turn("aborted")
        self.assert_no_outcome_turn(d, out)
        self.assertFalse(any(e["type"] == "turn.failed" for e in self.events(out)))
        self.assertFalse(d.turn_end["output"])
        self.assertTrue(d.turn_end["aborted"])

    def test_codex_task_complete_with_a_message_ends_the_turn_even_without_a_notify(self):
        d, out = self.codex_rollout_turn("nonotify")
        self.assertEqual(d.run("Fix the lint"), 0, out.getvalue()[-300:])
        texts = [e["item"]["text"] for e in self.events(out) if e.get("type") == "item.completed"]
        self.assertEqual(len(texts), 1)
        self.assertIn("Fix the lint", texts[0])                    # the rollout's final message

    def test_codex_end_written_before_the_prompt_is_accepted_by_the_driver_is_not_missed(self):
        """A fast failure: the task's end is in the rollout by the time the driver has seen the prompt
        accepted, so a cursor taken at that moment would stand behind it."""
        d, out = self.codex_rollout_turn("silent")
        real, written = self.tmux.run, []

        # mock: external terminal capture; the native writer finishes before this busy frame arrives.
        def capture(*args, **kwargs):
            result = real(*args, **kwargs)
            if args[:1] == ("capture-pane",) and "Working (" in result.stdout and not written:
                written.append(1)
                with open(d.codex_rollout(self.THREAD), "a") as fh:
                    for rec in ({"type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn-1"}},
                                {"type": "response_item", "payload": {"type": "message", "role": "user",
                                 "content": [{"type": "input_text", "text": "Fix the lint"}]}},
                                {"type": "event_msg", "payload": {"type": "task_complete", "last_agent_message": None,
                                 "error": {"message": "at capacity", "codex_error_info": "server_overloaded"}}}):
                        rec["timestamp"] = datetime.now(timezone.utc).isoformat()
                        fh.write(json.dumps(rec) + "\n")
            return result
        with mock.patch.object(self.tmux, "run", side_effect=capture):
            self.assert_failed_codex_turn(d, out, "server_overloaded")
        self.assertEqual(written, [1])

    def test_codex_task_that_ends_after_model_records_is_the_normal_end(self):
        d, out = self.codex_rollout_turn("normal")
        self.assertEqual(d.run("Fix the lint"), 0, out.getvalue()[-300:])
        texts = [e["item"]["text"] for e in self.events(out) if e.get("type") == "item.completed"]
        self.assertEqual(len(texts), 1)
        self.assertIn("Fix the lint", texts[0])

    def test_a_late_stop_of_another_prompt_is_not_this_turn(self):
        d, out = self.driver("claude", sid="s-1", FAKE_STALE_STOP="1")
        self.assertEqual(d.run("the real question"), 0)
        last = self.events(out)[-1]
        self.assertIn("the real question", last["result"])
        self.assertNotIn("OLD TURN", last["result"])

    def test_codex_update_menu_is_skipped_not_taken(self):
        d, out = self.driver("codex", FAKE_UPDATE="1")
        self.assertEqual(d.run("Fix the lint"), 0, out.getvalue()[-300:])
        start = json.loads(self.starts()[0])
        self.assertIn("check_for_update_on_startup=false", start)

    def test_parent_session_markers_do_not_reach_the_harness(self):
        d, _ = self.driver("claude", sid="s-1", CLAUDECODE="1", CLAUDE_CODE_ENTRYPOINT="cli",
                           CLAUDE_CONFIG_DIR=str(self.root / "acct"))
        self.assertEqual(d.run("hi"), 0)
        seen = json.loads((self.root / "envs").read_text().splitlines()[0])
        self.assertEqual(seen, ["CLAUDE_CONFIG_DIR"])

    def test_parallel_first_starts_of_one_agent_all_get_a_window(self):
        import threading
        results = {}

        def go(key):
            d, _ = self.driver("claude", key=key, sid=key)
            results[key] = d.run("hi " + key)
        threads = [threading.Thread(target=go, args=(f"p{i}",)) for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, {f"p{i}": 0 for i in range(5)})
        self.assertEqual(len(self.tmux.windows(interactive.session_name("builder"))), 5)

    def test_parallel_starts_never_exceed_the_host_cap(self):
        # the cap closes idle windows (a window running a turn is never closed); parallel
        # starts evict under one host lock, so they cannot all count the same free room
        import threading
        for key in ("i1", "i2", "i3"):
            d, _ = self.driver("claude", key=key, sid=key)
            self.assertEqual(d.run("hi"), 0)
        results = {}

        def go(key):
            d, _ = self.driver("claude", key=key, sid=key)
            d.max_sessions = 3
            results[key] = d.run("hi " + key)
        import mesh_runner.tui_driver as drv
        orig = drv.pid_alive
        drv.pid_alive = lambda pid: False                  # threads share one pid: count windows as idle
        try:
            threads = [threading.Thread(target=go, args=(f"c{i}",)) for i in range(3)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        finally:
            drv.pid_alive = orig
        self.assertEqual(set(results.values()), {0})
        self.assertLessEqual(len(self.tmux.windows(interactive.session_name("builder"))), 3)

    def test_a_new_window_is_not_the_oldest_idle_one_once_its_start_lock_is_released(self):
        # Without a live busy claim only last_end orders the eviction. A rival start that takes the host lock right
        # after this window was created must see it as just started, not idle since the epoch (last_end=0): under CI
        # load a fresh window was closed that way and its own start failed.
        import contextlib
        for key in ("i1", "i2", "i3"):
            d, _ = self.driver("claude", key=key, sid=key)
            self.assertEqual(d.run("hi"), 0)
        a, _ = self.driver("claude", key="c0", sid="c0")
        b, _ = self.driver("claude", key="c1", sid="c1")
        a.max_sessions = b.max_sessions = 3
        session, lock, rival = interactive.session_name("builder"), a.host_lock, []

        @contextlib.contextmanager
        def lock_then_rival():
            with lock():
                yield
            if not rival and "c0" in self.tmux.windows(session):
                rival.append(b.run("hi c1"))               # the rival's make_room runs in the gap after the lock
        a.host_lock = lock_then_rival
        with mock.patch.object(tui_driver, "pid_alive", lambda pid: False):
            self.assertEqual(a.run("hi c0"), 0)
        self.assertEqual(rival, [0])
        windows = self.tmux.windows(session)
        self.assertIn("c0", windows)
        self.assertIn("c1", windows)
        self.assertNotIn("i2", windows)                     # the rival closed the window idle longest

    def test_stop_failure_without_prompt_id_ends_the_turn_as_an_error(self):
        d, out = self.driver("claude", sid="s-1", FAKE_FAIL="1")
        started = time.time()
        self.assertEqual(d.run("hello"), 1)
        self.assertLess(time.time() - started, 20)
        last = self.events(out)[-1]
        self.assertTrue(last["is_error"])
        self.assertIn("rate_limit_error", last["result"])
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})   # closed

    CARRIED = "  ⎿  You've hit your weekly limit · resets Nov 26 at 11pm (Europe/Moscow)"

    def test_a_resumed_history_ending_on_another_accounts_limit_is_no_limit(self):
        """22.11 09:17: a session carried over from an exhausted account to a free one failed four resumes in
        a row before the paste, on the old account's notice drawn in the resumed history."""
        d, out = self.driver("claude", sid="s-1", mode="resume", FAKE_HISTORY=self.CARRIED)
        self.assertEqual(d.run("hello"), 0)
        self.assertFalse(self.events(out)[-1]["is_error"])

    def test_this_accounts_own_limit_after_a_resumed_history_still_ends_the_turn_as_a_limit(self):
        from mesh_runner.runner_messages import QUOTA_HINT
        d, out = self.driver("claude", sid="s-1", mode="resume", FAKE_HISTORY=self.CARRIED, FAKE_FAIL="1")
        started = time.time()
        self.assertEqual(d.run("hello"), 1)
        self.assertLess(time.time() - started, 20)
        last = self.events(out)[-1]
        self.assertTrue(last["is_error"])
        self.assertRegex(last["result"], QUOTA_HINT)
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})   # closed

    def test_without_prompt_ids_a_named_stale_stop_is_still_not_this_turn(self):
        d, out = self.driver("claude", sid="s-1", FAKE_STALE_STOP="1", FAKE_NO_IDS="1")
        self.assertEqual(d.run("the real question"), 0)
        self.assertNotIn("OLD TURN", self.events(out)[-1]["result"])

    def test_at_the_cap_with_every_window_busy_a_start_waits_then_fails(self):
        d, _ = self.driver("claude", key="b1", sid="b1")
        self.assertEqual(d.run("hi"), 0)
        meta = interactive.read_meta(self.state, "b1")
        meta["busy_pid"] = os.getpid()                                    # running a turn
        interactive.write_meta(self.state, "b1", meta)
        d, out = self.driver("claude", key="b2", sid="b2")
        d.max_sessions = 1
        d.t.update(cap_wait=1, cap_poll=0.2)
        self.assertEqual(d.run("hi"), 1)
        evs = self.events(out)
        self.assertIn("host session cap reached", evs[-1]["result"])
        # the wait is marked for chat deliveries: one "waiting", one "timeout", nothing started or pasted
        waits = [e for e in evs if e.get("type") == interactive.HOST_WAIT_EVENT]
        self.assertEqual([(e["state"], e.get("reason")) for e in waits], [("waiting", "cap"), ("timeout", "cap")])
        self.assertEqual(set(self.tmux.windows(interactive.session_name("builder"))), {"b1"})

    def test_warm_resume_respects_host_reserve(self):
        for key in ("b1", "b2"):
            d, _ = self.driver("claude", key=key, sid=key)
            self.assertEqual(d.run("hi"), 0)
        meta = interactive.read_meta(self.state, "b1")
        meta["busy_pid"] = os.getpid()
        interactive.write_meta(self.state, "b1", meta)
        for kind, result in (("standard", 1), ("long", 1), ("fast", 0)):
            d, out = self.driver("claude", key="b2", sid="b2", mode="resume",
                                 kw={"fast_reserve": 1, "work_class": kind})
            d.max_sessions = 2
            self.assertEqual(d.run("resume"), result)
            if result:
                self.assertIn("timeout", [e.get("state") for e in self.events(out)
                                          if e.get("type") == interactive.HOST_WAIT_EVENT])

    def test_a_start_that_waited_for_the_cap_runs_once_a_slot_frees(self):
        d, _ = self.driver("claude", key="b1", sid="b1")
        self.assertEqual(d.run("hi"), 0)
        meta = interactive.read_meta(self.state, "b1")
        meta["busy_pid"] = os.getpid()
        interactive.write_meta(self.state, "b1", meta)
        d, out = self.driver("claude", key="b2", sid="b2")
        d.max_sessions = 1
        d.t.update(cap_wait=15, cap_poll=0.2)

        def free():                                               # the busy turn ends while b2 waits
            m = interactive.read_meta(self.state, "b1")
            m.pop("busy_pid", None)
            interactive.write_meta(self.state, "b1", m)
        threading.Timer(0.8, free).start()
        self.assertEqual(d.run("hi"), 0)
        evs = self.events(out)
        waits = [e["state"] for e in evs if e.get("type") == interactive.HOST_WAIT_EVENT]
        self.assertEqual(waits, ["waiting", "room"])
        self.assertEqual(evs[-1]["type"], "result")
        self.assertEqual(set(self.tmux.windows(interactive.session_name("builder"))), {"b2"})

    def test_a_window_is_claimed_busy_from_its_creation(self):
        d, _ = self.driver("claude", key="w1", sid="w1")
        seen = {}
        orig = d.new_window

        def new_window(command):
            orig(command)
            seen["after_create"] = interactive.read_meta(self.state, "w1").get("busy_pid")
        d.new_window = new_window
        orig_ready = d.wait_ready

        def wait_ready():
            seen["at_ready"] = interactive.read_meta(self.state, "w1").get("busy_pid")
            orig_ready()
        d.wait_ready = wait_ready
        self.assertEqual(d.run("hi"), 0)
        self.assertEqual(seen["at_ready"], os.getpid())               # saved under the lock already

    def test_the_state_directory_is_made_private_even_when_it_existed(self):
        self.state.mkdir(parents=True, mode=0o755)
        os.chmod(self.state, 0o755)
        d, _ = self.driver("claude", sid="s-1")
        self.assertEqual(d.run("hi"), 0)
        self.assertEqual(os.stat(self.state).st_mode & 0o777, 0o700)

    def test_a_limit_banner_without_hook_ends_the_turn_and_closes_the_window(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BANNER="1")
        self.assertEqual(d.run("hello"), 1)
        self.assertIn("hit your usage limit", self.events(out)[-1]["result"])
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})

    def test_a_notice_of_how_much_of_a_window_is_left_is_not_a_limit(self):
        """Codex keeps "N% left" of a usage window on screen once it runs low. It names a limit and a reset
        time, and it ended live turns as a limit banner (2026-11-11, Codex CLI 0.167). Only a real limit or
        an auth notice is a banner."""
        banner = tui_driver.Driver.banner
        left = "⚠ weekly limit: 25% left · resets at 14:10 on 15 Nov · /status"
        self.assertEqual(banner("some output\n" + left + "\n› Ask Codex to do anything"), "")
        self.assertEqual(banner("5h limit: 100% left · resets at 09:00"), "")
        for limit in ("⚠ weekly limit: 0% left · resets at 14:10 on 15 Nov · /status",
                      "You've hit your usage limit. Upgrade to Pro or try again at 3:05 PM.",
                      "Usage limit reached · resets at 12pm"):
            self.assertEqual(banner("x\n" + limit), limit, limit)
        self.assertEqual(banner(left + "\nNot logged in · Please run /login"), "Not logged in · Please run /login")

    def test_a_blocked_stop_waits_for_the_real_end_of_the_turn(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BLOCKED="1")
        self.assertEqual(d.run("hello"), 0)
        last = self.events(out)[-1]
        self.assertEqual(last["result"], "final answer")

    def test_a_turn_that_ends_on_a_running_background_task_ends_with_the_notification_turn(self):
        """The turn ended on text while its background check ran; Claude Code went on by itself
        3 s later on the task's notification and called the turn command there. The runner settled the
        first Stop and counted no outcome. The turn now ends with the notification turn's Stop."""
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="3")
        self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        evs = self.events(out)
        self.assertEqual(evs[-1]["result"], "tests passed, turn command sent")
        said = [b.get("name") or b.get("text") for e in evs if e.get("type") == "assistant"
                for b in e["message"]["content"]]
        self.assertIn("mcp__evc-mesh__continue_next", said)               # the continuation's records reach the log
        self.assertEqual(evs[-1]["usage"]["output_tokens"], 8)             # both sub-turns, once each
        self.assertFalse(d.progress["held"])

    def test_a_running_background_task_does_not_hold_a_turn_that_called_its_turn_command(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="3", FAKE_BG_CMD="ok")
        self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        self.assertIn("Tests still run in the background", self.events(out)[-1]["result"])

    def test_a_refused_turn_command_still_holds_for_the_background_task(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="3", FAKE_BG_CMD="refused")
        self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        self.assertEqual(self.events(out)[-1]["result"], "tests passed, turn command sent")

    def test_a_background_task_that_never_finishes_holds_the_turn_only_for_background_wait(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="never")
        d.t["background_wait"], d.t["background_poll"] = 4, 0.2
        started = time.monotonic()
        self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        self.assertGreaterEqual(time.monotonic() - started, 4)
        self.assertIn("Tests still run in the background", self.events(out)[-1]["result"])
        self.assertFalse(d.progress["held"])

    def test_a_session_that_goes_on_through_several_background_checks_is_held_past_background_wait(self):
        """Live: a session ran its checks one after another in the background; every notification
        turn started the next and ended on text again. The hold ran out 45 min after the first Stop
        while the session still worked, and the runner counted no outcome. ``background_wait`` now
        counts from the last Stop the session went on to."""
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="2", FAKE_BG_CHAIN="3")
        d.t["background_wait"], d.t["background_poll"] = 4, 0.2
        started, err = time.monotonic(), io.StringIO()
        with mock.patch.object(sys, "stderr", err):
            self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        self.assertGreater(time.monotonic() - started, 6)                  # past one background_wait
        self.assertEqual(self.events(out)[-1]["result"], "tests passed, turn command sent")
        self.assertEqual(err.getvalue().count("stopped again with 1 background task(s)"), 3)
        self.assertFalse(d.progress["held"])

    def test_no_background_wait_settles_the_first_stop_as_before(self):
        d, out = self.driver("claude", sid="s-1", FAKE_BG_TASK="3")
        d.t["background_wait"] = 0
        self.assertEqual(d.run("run the tests"), 0, out.getvalue()[-300:])
        self.assertIn("Tests still run in the background", self.events(out)[-1]["result"])

    def test_a_session_still_busy_after_its_turn_gets_the_next_prompt_when_idle(self):
        d, _ = self.driver("claude", sid="s-1", FAKE_BG="10")
        self.assertEqual(d.run("start the tests in the background"), 0)
        d2, out = self.driver("claude", sid="s-1", mode="resume", FAKE_BG="10")
        self.assertEqual(d2.run("read the result"), 0, out.getvalue()[-300:])   # accept is 8 s, busy 10 s
        self.assertIn("read the result", self.events(out)[-1]["result"])
        self.assertEqual(len(self.starts()), 1)                                 # same live session

    def test_a_busy_session_is_reused_and_waited_for_not_interrupted(self):
        d, _ = self.driver("claude", sid="s-1")
        self.assertEqual(d.run("first"), 0)
        d2, out = self.driver("claude", sid="s-1", mode="resume")
        calls, orig_busy = {"n": 0}, d2.busy

        def busy():                                   # still working for its first checks
            calls["n"] += 1
            return calls["n"] <= 5 or orig_busy()
        d2.busy = busy
        sent = []
        orig_run = d2.tmux.run

        def run(*args, **kw):
            if args[:1] == ("send-keys",) and "Escape" in args:
                sent.append(args)
            return orig_run(*args, **kw)
        d2.tmux.run = run
        self.assertEqual(d2.run("second"), 0, out.getvalue()[-300:])
        self.assertEqual(sent, [])                                           # never interrupted
        self.assertEqual(len(self.starts()), 1)                              # not rebuilt

    def test_a_harness_that_dies_is_a_turn_error_with_its_screen(self):
        d, out = self.driver("claude", sid="s-1", FAKE_DIE="1")
        self.assertEqual(d.run("x"), 1)
        last = self.events(out)[-1]
        self.assertTrue(last["is_error"])
        self.assertIn("fatal: cannot start", last["result"])
        self.assertEqual(self.tmux.windows(interactive.session_name("builder")), {})

    def test_cancel_interrupts_the_turn_without_a_result_and_keeps_the_session(self):
        d, out = self.driver("claude", sid="s-1", FAKE_REPLY="⏳ WAIT 1h: x")
        d.done = lambda base: None                                         # the hook never comes
        orig = d.accepted

        def accepted(base, busy_before):
            d.cancelled = True                                             # SIGTERM during the turn
            return orig(base, busy_before)
        d.accepted = accepted
        self.assertEqual(d.run("long job"), 1)
        evs = self.events(out)
        self.assertFalse(any(e.get("type") == "result" for e in evs))     # cut off: no result
        self.assertTrue(self.tmux.windows(interactive.session_name("builder")).get("att-1"))

    def test_sessions_on_the_host_are_capped_by_closing_the_longest_idle(self):
        for key in ("k1", "k2"):
            d, _ = self.driver("claude", key=key, sid=key)
            self.assertEqual(d.run("hi"), 0)
        meta = interactive.read_meta(self.state, "k1")
        meta["last_end"] = 1.0
        interactive.write_meta(self.state, "k1", meta)
        d, _ = self.driver("claude", key="k3", sid="k3")
        d.max_sessions = 2
        self.assertEqual(d.run("hi"), 0)
        self.assertEqual(set(self.tmux.windows(interactive.session_name("builder"))), {"k2", "k3"})

    def phases(self, d):
        """Every progress report the driver writes during one turn, in order."""
        import mesh_runner.tui_driver as td
        seen = []
        real = td.write_progress

        def record(directory, key, progress):
            seen.append(dict(progress))
            real(directory, key, progress)
        td.write_progress = record
        self.addCleanup(setattr, td, "write_progress", real)
        return seen

    def test_memory_eviction_keeps_claude_with_background_work_after_stop(self):
        state = self.state.parent.parent
        store = Store(state / "runner.sqlite")
        self.addCleanup(store.close)
        card = store.create("builder", "background-task", "claude")
        store.update(card, state="waiting", session_id="background-session", wait={"kind": "card"})
        background, _ = self.driver("claude", key=card.id, sid=card.session_id,
                                    FAKE_BG_TASK="never", FAKE_BG_CMD="accepted")
        self.assertEqual(background.run("start a background check and wait"), 0)
        self.assertEqual(interactive.read_meta(self.state, card.id)["busy_pid"], 0)
        self.assertEqual(background.read_events()[-1]["background_tasks"][0]["status"], "running")
        session = interactive.session_name("builder")
        idle, _ = self.driver("claude", key="idle", sid="idle-session")
        self.assertEqual(idle.run("idle card"), 0)

        def read():
            return (8, 100, 1800) if len(self.tmux.windows(session)) == 2 else (40, 1000, 100)

        interactive.reclaim_memory(self.tmux, store.path, state, read(), read, lambda sample: sample[0] < 20)
        self.assertEqual(set(self.tmux.windows(session)), {card.id})
        idle.max_sessions = 1
        with idle.host_lock():
            self.assertFalse(idle.make_room())
        interactive.close_waiting(self.tmux, store, state, "builder", card.id, ("card",))
        interactive.reap_orphans(self.tmux, store, state, [])
        self.assertEqual(set(self.tmux.windows(session)), {card.id})

        # The native hooks outlive the driver. Its next completed Stop makes the pane eligible again.
        with background.events.open("a") as events:
            events.write(json.dumps({"hook_event_name": "Stop", "background_tasks": []}) + "\n")
        interactive.reap_orphans(self.tmux, store, state, [])
        self.assertEqual(self.tmux.windows(session), {})

    def test_driver_reclaims_under_the_cap_and_the_evicted_session_resumes(self):
        state = self.state.parent.parent
        store = Store(state / "runner.sqlite")
        self.addCleanup(store.close)
        old = store.create("builder", "old-task", "claude")
        store.update(old, state="waiting", session_id="old-session")
        sleeper, _ = self.driver("claude", key=old.id, sid=old.session_id)
        self.assertEqual(sleeper.run("first turn"), 0)
        session = interactive.session_name("builder")

        def read():
            return (8, 100, 1800) if old.id in self.tmux.windows(session) else (40, 1000, 100)

        new, _ = self.driver("claude", key="new", sid="new-session",
                             kw={"memory_floor": (10, 200), "memory_evict_at": (20, 1000), "memory_reader": read})
        with mock.patch("sys.stderr", new_callable=io.StringIO) as stderr:
            self.assertEqual(new.run("new card"), 0)
        self.assertIn("reason=memory_pressure", stderr.getvalue())
        self.assertEqual(set(self.tmux.windows(session)), {"new"})
        self.assertFalse(interactive.meta_path(self.state, old.id).exists())
        kept = store.get(old.id)
        resumed, out = self.driver("claude", key=kept.id, sid=kept.session_id, mode="resume")
        self.assertEqual(resumed.run("second turn"), 0)
        args = json.loads(self.starts()[-1])
        self.assertEqual(args[args.index("--resume") + 1], "old-session")
        self.assertEqual(self.events(out)[-1]["session_id"], "old-session")

    def test_the_driver_reports_where_the_turn_stands(self):
        d, out = self.driver("claude", sid="s-1", FAKE_SLOW="2")
        d.t["beat"] = 0.2
        seen = self.phases(d)
        self.assertEqual(d.run("think hard"), 0)
        order = [p["phase"] for p in seen]
        self.assertEqual(order[0], "launcher")
        self.assertEqual(order[-1], "done")
        self.assertLess(order.index("ready"), order.index("sent"))
        self.assertLess(order.index("sent"), order.index("output"))
        self.assertTrue(all(p["pid"] == os.getpid() for p in seen))
        sent = [p for p in seen if p["phase"] == "sent"]
        self.assertTrue(any(p["external_wait"] for p in sent))             # the busy screen is the agent's own wait
        first_out = next(p for p in seen if p["phase"] == "output")
        self.assertGreater(first_out["progress_at"], sent[0]["progress_at"])   # first output is progress
        self.assertFalse(interactive.read_progress(self.state, "att-1")["external_wait"])
        self.assertEqual(interactive.read_progress(self.state, "att-1")["phase"], "done")
        # silence is not progress: while the reply is awaited progress_at stays where the prompt was accepted
        self.assertEqual({p["progress_at"] for p in sent}, {sent[0]["progress_at"]})

    def test_first_output_is_a_reply_not_the_echo_of_our_prompt(self):
        d, _ = self.driver("claude", sid="s-1")
        d.meta["transcript"] = str(self.root / "t.jsonl")
        t = Path(d.meta["transcript"])
        t.write_text("")
        d.sent_size = d.scan_from = 0

        def more(text):
            with open(t, "a") as fh:
                fh.write(text)
            return d.reply_started(t.stat().st_size)
        self.assertFalse(more(json.dumps({"type": "user", "message": {"content": "p"}}) + "\n"))
        self.assertFalse(more(json.dumps({"type": "attachment"}) + "\n"))
        # a user record that quotes the marker (compact or spaced) is still a user record
        quoted = {"type": "user", "message": {"content": 'see {"type":"assistant"} and {"type": "assistant"}'}}
        self.assertFalse(more(json.dumps(quoted) + "\n"))
        self.assertFalse(more(json.dumps({"type": "user", "message": {"content": [
            {"type": "tool_result", "content": '{"type":"assistant","message":{}}'}]}}) + "\n"))
        # a record cut in the middle waits for its newline, then counts
        line = '{"type":"assistant","message":{"content":[]}}\n'
        held = d.scan_from
        self.assertFalse(more(line[:15]))
        self.assertEqual(d.scan_from, held)                              # nothing consumed yet
        self.assertFalse(more(line[15:-1]))
        self.assertEqual(d.scan_from, held)
        self.assertTrue(more(line[-1:]))

    def reader(self, kind="claude", cap=64):
        """A driver with a tiny read cap over an empty transcript, and a spy on the lines it parses."""
        import mesh_runner.tui_driver as td
        old = td.SCAN_CHUNK
        td.SCAN_CHUNK = cap
        self.addCleanup(setattr, td, "SCAN_CHUNK", old)
        d, _ = self.driver(kind, sid="s-1")
        path = self.root / f"{kind}.jsonl"
        path.write_text("")
        if kind == "claude":
            d.meta["transcript"] = str(path)
        else:
            d.rollout = str(path)
        d.sent_size = d.scan_from = 0
        parsed = []
        real = d.claude_reply if kind == "claude" else d.codex_reply
        setattr(d, "claude_reply" if kind == "claude" else "codex_reply", lambda line: parsed.append(line) or real(line))

        def more(text):
            with open(path, "a") as fh:
                fh.write(text)
            return d.reply_started(path.stat().st_size)
        return d, more, parsed

    def test_an_over_long_line_is_output_and_its_fragments_are_never_parsed(self):
        d, more, parsed = self.reader()
        long_line = '{"type":"assistant","message":{"content":"' + "x" * 150 + '"}}\n'
        self.assertFalse(more(long_line[:40]))                           # under the cap: a partial line waits
        self.assertEqual(d.scan_from, 0)
        self.assertTrue(more(long_line[40:100]))                         # over the cap with no newline: output
        self.assertTrue(d.skipping)
        self.assertEqual(parsed, [])                                     # the fragment was not parsed
        self.assertFalse(more(long_line[100:-3]))                        # still inside the line: skipped
        self.assertEqual(parsed, [])
        self.assertTrue(d.skipping)
        self.assertFalse(more(long_line[-3:]))                           # the newline ends it
        self.assertFalse(d.skipping)
        self.assertEqual(parsed, [])
        self.assertEqual(d.scan_from, len(long_line))

    def test_reading_resumes_at_the_line_after_an_over_long_one(self):
        d, more, parsed = self.reader()
        user = json.dumps({"type": "user", "message": {"content": "q" * 150}}) + "\n"
        self.assertTrue(more(user))                                      # larger than the cap: counted as output
        self.assertTrue(d.skipping)
        nxt = json.dumps({"type": "user", "message": {"content": "hi"}}) + "\n"
        self.assertLess(len(nxt), 64)
        self.assertFalse(more(nxt))                                      # the rest of the long line is skipped
        self.assertFalse(d.skipping)
        self.assertEqual(parsed, [nxt.encode().strip()])                 # the next whole line is parsed, alone
        self.assertTrue(more('{"type":"assistant"}\n'))                 # and the one after it
        self.assertEqual(len(parsed), 2)

    def test_an_over_long_codex_line_is_skipped_the_same_way(self):
        d, more, parsed = self.reader("codex", cap=256)
        long_line = self.rollout_line("response_item", "message", "user", pad="x" * 600)
        self.assertTrue(more(long_line[:300]))
        self.assertTrue(d.skipping)
        self.assertFalse(more(long_line[300:]))
        self.assertFalse(d.skipping)
        self.assertEqual(parsed, [])
        self.assertFalse(more(self.rollout_line("response_item", "message", "user")))
        self.assertTrue(more(self.rollout_line("response_item", "reasoning")))

    def rollout_line(self, kind, sub=None, role=None, **extra):
        payload = {k: v for k, v in (("type", sub), ("role", role)) if v}
        return json.dumps({"timestamp": "t", "type": kind, **({"payload": payload} if payload or kind else {}), **extra}) + "\n"

    def test_codex_first_output_is_a_model_record_not_meta_or_the_echoed_prompt(self):
        d, _ = self.driver("codex")
        roll = self.root / "rollout.jsonl"
        roll.write_text("")
        d.rollout, d.sent_size, d.scan_from = str(roll), 0, 0

        def more(*lines):
            with open(roll, "a") as fh:
                fh.write("".join(lines))
            return d.reply_started(roll.stat().st_size)
        self.assertFalse(more(self.rollout_line("session_meta"), self.rollout_line("event_msg", "task_started"),
                              self.rollout_line("response_item", "message", "developer"),
                              self.rollout_line("response_item", "message", "user"),     # the echoed prompt
                              self.rollout_line("turn_context"), self.rollout_line("event_msg", "token_count"),
                              self.rollout_line("event_msg", "item_completed")))
        self.assertGreater(d.scan_from, 0)                              # read once, not again
        before = d.scan_from
        self.assertFalse(more(self.rollout_line("response_item", "message", "user")))
        self.assertGreater(d.scan_from, before)
        # a record cut in the middle waits for its newline, then counts
        part = self.rollout_line("response_item", "message", "assistant")
        with open(roll, "a") as fh:
            fh.write(part[:20])
        mark = d.scan_from
        self.assertFalse(d.reply_started(roll.stat().st_size))
        self.assertEqual(d.scan_from, mark)
        with open(roll, "a") as fh:
            fh.write(part[20:])
        self.assertTrue(d.reply_started(roll.stat().st_size))

    def codex_reader(self):
        d, _ = self.driver("codex")
        roll = self.root / "rollout.jsonl"
        roll.write_text("")
        d.rollout, d.sent_size, d.scan_from = str(roll), 0, 0

        def more(*lines):
            with open(roll, "a") as fh:
                fh.write("".join(lines))
            return d.reply_started(roll.stat().st_size)
        return d, roll, more

    def task_complete(self, message=None, error=None):
        return json.dumps({"timestamp": "t", "type": "event_msg", "payload": {
            "type": "task_complete", "last_agent_message": message, "error": error}}) + "\n"

    def test_codex_task_complete_right_after_our_prompt_is_an_empty_turn(self):
        d, roll, more = self.codex_reader()
        self.assertFalse(more(self.rollout_line("event_msg", "task_started"),
                              self.rollout_line("response_item", "message", "user"),
                              self.rollout_line("event_msg", "token_count")))
        self.assertIsNone(d.turn_end)                                   # not over yet
        self.assertFalse(more(self.task_complete()))
        self.assertEqual(d.turn_end, {"message": "", "error": "", "output": False})
        d2, _, more2 = self.codex_reader()
        more2(self.rollout_line("response_item", "message", "user"),
              self.task_complete(error={"message": "stream disconnected", "codex_error_info": "other"}))
        self.assertEqual(d2.turn_end, {"message": "", "error": "other: stream disconnected", "output": False})

    def test_codex_task_complete_after_model_records_ends_the_turn_with_or_without_a_message(self):
        for model in ("reasoning", "function_call"):
            d, roll, more = self.codex_reader()
            self.assertTrue(more(self.rollout_line("response_item", "message", "user"),
                                 self.rollout_line("response_item", model), self.task_complete("done")))
            self.assertEqual(d.turn_end, {"message": "done", "error": "", "output": True})
        # models in one read and the end (an API error, no final message) in a later one
        d, roll, more = self.codex_reader()
        self.assertTrue(more(self.rollout_line("response_item", "reasoning")))
        self.assertIsNone(d.turn_end)
        self.assertFalse(more(self.task_complete(error={"message": "at capacity",
                                                        "codex_error_info": "server_overloaded"})))
        self.assertEqual(d.turn_end, {"message": "", "error": "server_overloaded: at capacity", "output": True})

    def test_codex_task_complete_of_an_earlier_turn_is_ignored(self):
        d, roll, more = self.codex_reader()
        roll.write_text(self.rollout_line("response_item", "message", "user") + self.task_complete())
        d.sent_size = d.scan_from = roll.stat().st_size                 # as at acceptance of the prompt
        self.assertFalse(d.reply_started(roll.stat().st_size))
        self.assertIsNone(d.turn_end)
        self.assertFalse(more(self.rollout_line("response_item", "message", "user")))
        self.assertIsNone(d.turn_end)                                   # and our own turn is still running

    def test_the_end_of_a_codex_turn_moves_the_phase_to_done_for_the_watchdog(self):
        for phase, lines in (("sent", ""), ("output", self.rollout_line("response_item", "reasoning"))):
            d, roll, more = self.codex_reader()
            d.progress["phase"] = phase
            roll.write_text(lines + self.task_complete())
            d.beat(force=True)
            self.assertEqual(d.progress["phase"], "done", phase)
            self.assertIsNotNone(d.turn_end)

    def test_codex_reasoning_and_tool_records_are_first_output_too(self):
        for sub in ("reasoning", "function_call", "custom_tool_call", "agent_message"):
            d, _ = self.driver("codex")
            roll = self.root / f"r-{sub}.jsonl"
            roll.write_text(self.rollout_line("response_item", sub))
            d.rollout, d.scan_from = str(roll), 0
            self.assertTrue(d.reply_started(roll.stat().st_size), sub)

    def test_codex_records_before_the_prompt_was_accepted_never_count(self):
        d, _ = self.driver("codex")
        roll = self.root / "old.jsonl"
        roll.write_text(self.rollout_line("response_item", "message", "assistant") * 3)
        d.rollout = str(roll)
        d.sent_size = d.scan_from = roll.stat().st_size                 # as at acceptance of the prompt
        self.assertFalse(d.reply_started(roll.stat().st_size))

    def test_a_new_codex_session_is_found_by_its_directory(self):
        d, _ = self.driver("codex")
        home = self.root / "codexhome"
        day = home / "sessions" / "2026" / "10" / "23"
        day.mkdir(parents=True)
        d.env["CODEX_HOME"] = str(home)
        mine, other = day / "rollout-a-1.jsonl", day / "rollout-b-2.jsonl"
        other.write_text(json.dumps({"type": "session_meta", "payload": {"cwd": "/somewhere/else"}}) + "\n")
        self.assertEqual(d.fresh_rollout(), "")                         # not ours
        mine.write_text(json.dumps({"type": "session_meta", "payload": {"cwd": str(self.cwd)}}) + "\n")
        self.assertEqual(d.fresh_rollout(), str(mine))
        self.assertEqual(d.progress_size(), mine.stat().st_size)        # no thread id needed

    def test_a_progress_file_is_dropped_with_its_window(self):
        d, _ = self.driver("claude", sid="s-1")
        self.assertEqual(d.run("hi"), 0)
        self.assertTrue(interactive.progress_path(self.state, "att-1").exists())
        store = FakeStore({"att-1": A("completed")})
        interactive.write_progress(self.state, "orphan", {"pid": 0, "phase": "ready"})   # its driver is gone
        interactive.write_progress(self.state, "starting", {"pid": os.getpid(), "phase": "launcher"})  # no window yet
        interactive.reap(self.tmux, store, self.root / "state", "builder", 60, OPEN, ACTIVE)
        self.assertFalse(interactive.progress_path(self.state, "att-1").exists())
        self.assertFalse(interactive.progress_path(self.state, "orphan").exists())
        self.assertTrue(interactive.progress_path(self.state, "starting").exists())


    def test_reaper_closes_what_will_not_be_used_warm(self):
        for key in ("closed", "idle", "running", "longwait", "cimr"):
            d, _ = self.driver("claude", key=key, sid=key)
            self.assertEqual(d.run("hi"), 0)
        meta = interactive.read_meta(self.state, "idle")
        meta["last_end"] = time.time() - 7200
        interactive.write_meta(self.state, "idle", meta)
        later = (time.time() + 86400)
        store = FakeStore({"closed": A("completed"), "idle": A("waiting", {"kind": "card"}),
                           "running": A("running"),
                           "longwait": A("waiting", {"kind": "time",
                                                     "until": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(later))}),
                           "cimr": A("waiting", {"kind": "pipeline"})})
        closed = dict(interactive.reap(self.tmux, store, self.root / "state", "builder", 60, OPEN, ACTIVE))
        self.assertEqual(set(closed), {"closed", "idle", "longwait"})
        self.assertEqual(set(self.tmux.windows(interactive.session_name("builder"))), {"running", "cimr"})
        self.assertFalse(interactive.meta_path(self.state, "closed").exists())


class HostReaping(unittest.TestCase):
    def test_orphan_reap_returns_while_the_start_lock_is_held(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            removed = interactive.agent_dir(state, "removed")
            interactive.write_meta(removed, "idle", {"last_end": 1})
            tmux = mock.Mock()
            tmux.panes_strict.return_value = {("mr-removed", "idle"): True}
            store = FakeStore({})
            finished = threading.Event()

            def reap():
                interactive.reap_orphans(tmux, store, state, [])
                finished.set()

            with interactive.start_lock(interactive.state_root(state)):
                worker = threading.Thread(target=reap, daemon=True)
                worker.start()
                returned_while_locked = finished.wait(0.5)
                listed_while_locked = tmux.panes_strict.called
            worker.join(timeout=3)
            self.assertTrue(returned_while_locked)
            self.assertFalse(listed_while_locked)
            tmux.panes_strict.assert_not_called()
            interactive.reap_orphans(tmux, store, state, [])
            tmux.kill_window.assert_called_once_with("mr-removed", "idle")

    def test_close_waiting_defers_to_the_reaper_while_the_start_lock_is_held(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            directory = interactive.agent_dir(state, "builder")
            interactive.write_meta(directory, "idle", {"last_end": time.time()})
            tmux = mock.Mock()
            tmux.panes_strict.return_value = {("mr-builder", "idle"): True}
            store = FakeStore({"idle": A("waiting", {"kind": "card"})})
            finished = threading.Event()

            def close_waiting():
                interactive.close_waiting(tmux, store, state, "builder", "idle", ("card",))
                finished.set()

            with interactive.start_lock(interactive.state_root(state)):
                worker = threading.Thread(target=close_waiting, daemon=True)
                worker.start()
                returned_while_locked = finished.wait(0.5)
            worker.join(timeout=3)
            self.assertTrue(returned_while_locked)
            tmux.kill_window.assert_not_called()
            self.assertTrue(interactive.meta_path(directory, "idle").exists())

            interactive.reap(tmux, store, state, "builder", 60, OPEN, ACTIVE, close_on_wait_kinds=("card",))
            tmux.kill_window.assert_called_once_with("mr-builder", "idle")
            self.assertFalse(interactive.meta_path(directory, "idle").exists())

    def test_orphans_close_only_owned_idle_windows_without_delivery_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            removed = interactive.agent_dir(state, "removed")
            tmux = mock.Mock()
            tmux.panes_strict.return_value = {
                ("mr-removed", key): True for key in ("idle", "busy", "chat-keep", "intent", "journal", "foreign", "failed")
            } | {("mr-active_lane", "configured"): True}
            for key in ("idle", "busy", "chat-keep", "intent", "journal", "failed"):
                interactive.write_meta(removed, key, {"busy_pid": os.getpid() if key == "busy" else 0})
            interactive.write_meta(interactive.agent_dir(state, "active lane"), "configured", {"last_end": 1})
            interactive.delivery_path(removed, "journal").write_text('{"phase":"send-intent"}')
            store = FakeStore({"intent": A("archived-unknown", {"interactive_prompt_intent": True})})
            tmux.kill_window.side_effect = lambda session, window: window != "failed"

            with self.assertLogs("mesh_runner", "INFO") as logs:
                interactive.reap_orphans(tmux, store, state, ["active lane"])
            self.assertEqual(tmux.kill_window.call_args_list, [mock.call("mr-removed", "idle"),
                                                               mock.call("mr-removed", "failed")])
            self.assertFalse(interactive.meta_path(removed, "idle").exists())
            self.assertTrue(interactive.meta_path(removed, "failed").exists())
            self.assertIn("reason=orphaned_lane", logs.output[0])

    def test_reaper_closes_only_configured_wait_kinds(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            directory = interactive.agent_dir(state, "builder")
            tmux = mock.Mock()
            kinds = ("mr", "merge", "card", "pipeline", "decision")
            tmux.panes_strict.return_value = {("mr-builder", kind): True for kind in kinds}
            for kind in kinds:
                interactive.write_meta(directory, kind, {"last_end": 100})
            store = FakeStore({kind: A("waiting", {"kind": kind}) for kind in kinds})
            closed = interactive.reap(tmux, store, state, "builder", 60, OPEN, ACTIVE, now=101,
                                      close_on_wait_kinds=("mr", "merge", "card", "ci"))
            self.assertEqual(list(dict(closed)), ["mr", "merge", "card", "pipeline"])
            self.assertTrue(interactive.meta_path(directory, "decision").exists())

    def test_config_uses_safe_defaults_and_validates_operator_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "key"
            key.write_text("fixture")
            key.chmod(0o600)
            path = root / "runner.toml"
            base = (f'[runner]\nmesh_url = "http://m"\nstate_dir = "{root}"\n{{options}}'
                    f'[[agents]]\nname = "builder"\nkey_file = "{key}"\nprofile_dir = "{root}"\n')
            path.write_text(base.format(options=""))
            cfg = load(path)
            self.assertEqual(cfg.interactive_close_on_wait_kinds, ("decision", "blocking", "human", "gate"))
            self.assertEqual((cfg.interactive_evict_free_pct, cfg.interactive_evict_swap_mb), (0, 0))
            path.write_text(base.format(options='interactive_close_on_wait_kinds = []\n'
                                               'interactive_evict_free_pct = 25.5\n'
                                               'interactive_evict_swap_mb = 2048\n'))
            cfg = load(path)
            self.assertEqual(cfg.interactive_close_on_wait_kinds, ())
            self.assertEqual((cfg.interactive_evict_free_pct, cfg.interactive_evict_swap_mb), (25.5, 2048))
            for value in ('interactive_close_on_wait_kinds = "mr"', "interactive_evict_free_pct = 101",
                          "interactive_evict_swap_mb = nan"):
                with self.subTest(value=value), self.assertRaises(ConfigError):
                    path.write_text(base.format(options=value + "\n"))
                    load(path)


# Claude Code 2.1.330, captured 24.11 at 120 columns: --add-dir of a worktree of a bare repository
ADD_DIR_SCREEN = """\
────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────
 Adding a new directory:
 /Volumes/fleet/mesh-runner/worktrees/Lane/evc-mesh-runner/slot-22/a/very/long/path/that/wraps/at/the/pane/widt
 h/x
 This directory is part of the repository at /Volumes/fleet/mesh-runner/repos/evc-mesh-runner/a/very/long/path/that/wrap
 s/at/the/pane/width.git. Trusting it trusts that whole repository, including
 its other worktrees and subdirectories.
 This session hasn't worked here before. Is this a directory you created or one you trust?
 Claude Code'll be able to read, edit, and execute files here. Its skills, commands, and agents load and can run
 commands, and so can the git settings of its repository. Your answer holds for this session. Starting Claude Code in
 this directory and trusting it there lasts, and covers its whole repository or everything below it.
 Security guide
 ❯ No, exit
   Yes, add it
 Enter to confirm · Esc to cancel
"""


class StartupMenus(unittest.TestCase):
    def test_add_dir_menu_is_a_trust_question_named_by_its_directory(self):
        self.assertTrue(tui_driver.TRUST_RE.search(ADD_DIR_SCREEN))
        self.assertEqual(tui_driver.describe_menu(ADD_DIR_SCREEN),
                         "Adding a new directory: /Volumes/fleet/mesh-runner/worktrees/Lane/evc-mesh-runner/slot-22"
                         "/a/very/long/path/that/wraps/at/the/pane/width/x (repository /Volumes/fleet/mesh-runner/repos"
                         "/evc-mesh-runner/a/very/long/path/that/wraps/at/the/pane/width.git); "
                         "options: [No, exit] | Yes, add it")

    def test_a_cursor_move_keeps_the_menu_identity_another_directory_does_not(self):
        moved = ADD_DIR_SCREEN.replace(" ❯ No, exit\n   Yes, add it", "   No, exit\n ❯ Yes, add it")
        self.assertNotEqual(moved, ADD_DIR_SCREEN)
        self.assertEqual(tui_driver.menu_identity(moved), tui_driver.menu_identity(ADD_DIR_SCREEN))
        other = ADD_DIR_SCREEN.replace("slot-22", "slot-23")
        self.assertNotEqual(tui_driver.menu_identity(other), tui_driver.menu_identity(ADD_DIR_SCREEN))

    def test_answer_picks_yes_add_it_like_yes_trust_this_folder(self):
        sent = []
        d = Driver.__new__(Driver)
        d.tmux, d.target, d.sleep = mock.Mock(), "t", lambda s: None
        d.tmux.run.side_effect = lambda *a: sent.append(a[-1])
        d.answer_menu(ADD_DIR_SCREEN)
        d.answer_menu(ADD_DIR_SCREEN.replace(" ❯ No, exit\n   Yes, add it", "   No, exit\n ❯ Yes, add it"))
        self.assertEqual(sent, ["Down", "Enter"])


class AdapterAndConfig(unittest.TestCase):
    def test_interactive_argv_has_no_print_mode(self):
        c = ClaudeAdapter(extra_args=["--model", "sonnet"])
        argv = c.interactive_argv("sid", Path("/p"), [Path("/w")], resume=True)
        self.assertEqual(argv[:3], ["claude", "--resume", "sid"])
        self.assertNotIn("-p", argv)
        self.assertNotIn("stream-json", argv)
        x = CodexAdapter(profile="webmaster")
        argv = x.interactive_argv("t-1", Path("/p"), [], resume=True)
        self.assertNotIn("exec", argv)
        self.assertEqual(argv[-2:], ["resume", "t-1"])

    def test_wrapped_adapter_runs_the_driver_and_overrides_reach_the_harness(self):
        w = interactive.wrap(ClaudeAdapter(extra_args=["--model", "sonnet"]), "builder", "interactive",
                             Path("/state"), "tmux", 20)
        argv = w.resume_argv("sid", Path("/p"), [])
        self.assertTrue(argv[1].endswith("tui_driver.py"))
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[:3], ["claude", "--resume", "sid"])
        argv = w.with_effort(w.with_model(argv, "opus"), "high")
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[tail.index("--model") + 1], "opus")
        self.assertEqual(tail[tail.index("--effort") + 1], "high")
        self.assertIs(interactive.wrap(ClaudeAdapter(), "b", "headless", Path("/s"), "tmux", 20).__class__,
                      ClaudeAdapter)

    def test_a_recorded_prompt_must_hold_ours(self):
        d = Driver(harness="claude", agent="a", state=Path("/tmp/x"), tmux=interactive.Tmux("tmux"), max_sessions=1,
                   cwd=Path("/tmp"), session_id="s", mode="start", key="k", argv=["claude"])
        d.prompt = "[runner] Task #1 - fix the build\nand report the result."
        self.assertTrue(d.said_ours('\n\n<pasted_content id="8d5d">\n' + d.prompt + '\n</pasted_content>'))
        self.assertTrue(d.said_ours(d.prompt.replace("\n", "\r")))
        self.assertFalse(d.said_ours("y"))                                 # inside our text, but not ours
        self.assertFalse(d.said_ours("Generate a concise title"))

    def test_profile_routing_reaches_the_wrapped_codex_adapter(self):
        w = interactive.wrap(CodexAdapter(profile="base"), "builder", "interactive", Path("/state"), "tmux", 20)
        if not hasattr(w, "_base_profile"):
            w._base_profile = w.profile
        w.profile = "routed-acct2"
        argv = w.start_argv("", Path("/p"), [])
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[tail.index("--profile") + 1], "routed-acct2")
        w.profile = "" or w._base_profile
        tail = w.start_argv("", Path("/p"), [])
        self.assertIn("base", tail)

    def test_spawn_names_the_window_after_the_attempt(self):
        seen = {}
        w = interactive.wrap(ClaudeAdapter(), "builder", "interactive", Path("/state"), "tmux", 20)
        orig = Adapter.spawn
        Adapter.spawn = lambda self, launch, log_path: seen.setdefault("argv", launch.argv)
        try:
            w.spawn(Launch(w.start_argv("sid", Path("/p"), []), Path("/p"), {}, "x"),
                    Path("/logs/att-42.turn3.claude.jsonl"))
        finally:
            Adapter.spawn = orig
        argv = seen["argv"]
        self.assertEqual(argv[argv.index("--key") + 1], "att-42")
        self.assertLess(argv.index("--key"), argv.index("--"))

    def test_launch_mode_defaults_to_interactive_and_can_be_overridden(self):
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp) / "k"
            key.write_text("x")
            key.chmod(0o600)
            base = (f'[runner]\nmesh_url = "http://m"\nstate_dir = "{tmp}"\n{{runner}}'
                    f'[[agents]]\nname = "a"\nkey_file = "{key}"\nprofile_dir = "{tmp}"\n{{agent}}')
            path = Path(tmp) / "r.toml"
            path.write_text(base.format(runner="", agent=""))
            cfg = load(path)
            self.assertEqual(cfg.launch_mode, "interactive")
            self.assertEqual(cfg.agents[0].launch_mode, "")
            path.write_text(base.format(runner="", agent='launch_mode = "headless"\n'))
            cfg = load(path)
            self.assertEqual((cfg.launch_mode, cfg.agents[0].launch_mode), ("interactive", "headless"))
            path.write_text(base.format(runner="", agent='launch_mode = "tui"\n'))
            with self.assertRaises(ConfigError):
                load(path)
            # [runner] launch_mode is no longer an option: whatever a file says, the runner stays interactive
            for runner in ('launch_mode = "headless"\n', 'launch_mode = "tui"\n'):
                path.write_text(base.format(runner=runner, agent='launch_mode = "interactive"\n'))
                with self.subTest(runner=runner), self.assertLogs("mesh_runner", "WARNING") as logs:
                    cfg = load(path)
                self.assertEqual((cfg.launch_mode, cfg.agents[0].launch_mode), ("interactive", "interactive"))
                self.assertIn("launch_mode is no longer an option", "\n".join(logs.output))

    def test_load_gate_knobs_default_on_and_can_be_changed(self):
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp) / "k"
            key.write_text("x")
            key.chmod(0o600)
            base = (f'[runner]\nmesh_url = "http://m"\nstate_dir = "{tmp}"\n{{runner}}'
                    f'[[agents]]\nname = "a"\nkey_file = "{key}"\nprofile_dir = "{tmp}"\n')
            path = Path(tmp) / "r.toml"
            path.write_text(base.format(runner=""))
            cfg = load(path)
            self.assertEqual((cfg.load_hold_per_cpu, cfg.load_release_per_cpu), (4.0, 0.0))
            path.write_text(base.format(runner="load_hold_per_cpu = 2.5\nload_release_per_cpu = 1.5\n"))
            cfg = load(path)
            self.assertEqual((cfg.load_hold_per_cpu, cfg.load_release_per_cpu), (2.5, 1.5))
            path.write_text(base.format(runner="load_hold_per_cpu = 0\n"))
            self.assertEqual(load(path).load_hold_per_cpu, 0.0)
            path.write_text(base.format(runner="load_hold_per_cpu = -1\n"))
            with self.assertRaises(ConfigError):
                load(path)


if __name__ == "__main__":
    unittest.main()
