"""Delivers a chat turn into an interactive session through ``tui_driver`` and turns what the
driver wrote (the headless adapters' event format) into protocol events.

One driver process per turn; the session lives on in its tmux window, keyed by the chat
(``chat-<thread8>``), so the next message reuses it warm. Stop terminates the driver, which
presses Escape in the session and leaves the session alive. Tool activity leaves only as a
short label (never input or output).
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import select
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import closing, nullcontext
from pathlib import Path
from typing import Callable, Iterable, Iterator

from . import chat_diag, lane_write_policy
from .adapters.base import group_alive, interrupt_group
from .host_admission import AdmissionError, HostAdmission
from .interactive import CHAT_PREFIX, HOST_WAIT_EVENT, read_meta, write_meta
from .platform_boundary import SZOMB, darwin_proc_group_states

log = logging.getLogger(__name__)
LABEL_MAX = 120
# turn[HOST_WAIT]: where the turn's window start stands when the host had no room for it (see DriverDelivery)
HOST_WAIT = "_host_wait"
HOST_BUSY = "host_busy"          # the error code of a turn handed back unstarted (wait_for_room=False)
NATIVE_EXIT_GRACE = 1.0          # let agy close its database after reporting the result


def _native_child_exited(pid: int) -> bool:
    """Observe exit without reaping the child that owns the group id."""
    if sys.platform == "darwin":
        return darwin_proc_group_states(1, pid) == [(pid, SZOMB)]  # KERN_PROC_PID
    return os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None


def native_transcripts(meta: dict) -> list[str]:
    # Older metadata carries only the latest transcript. Keep it when appending a new one.
    history = meta.get("transcripts")
    history = history if isinstance(history, list) else []
    return list(dict.fromkeys(path for path in [*history, meta.get("transcript")] if isinstance(path, str) and path))


def window_key(thread_id: str) -> str:
    """tmux window / state key of a chat; the ``chat-`` prefix keeps it apart from attempt ids."""
    return CHAT_PREFIX + "".join(c for c in thread_id if c.isalnum())[:12]


NS = uuid.UUID("5d8e1d6e-7c1a-4c53-9a0e-6b1d2a1f0c11")


def session_id_for(thread_id: str) -> str:
    """Stable per chat, so a Claude session resumes after a restart without any stored state."""
    return str(uuid.uuid5(NS, "mesh-chat:" + thread_id))


def _no_reply(why: str) -> dict:
    """A turn that ended without any text: the user would get an empty answer marked done."""
    msg = "the agent ended the turn without a reply" + (f" ({why})" if why else "")
    return {"type": "error", "code": "empty_reply", "retryable": False, "message": msg[:200]}


def _tool_event(cid, name, status: str) -> dict:
    label = ("Using " + str(name or "a tool"))[:LABEL_MAX]
    return {"type": "tool_status", "tool_call_id": str(cid), "label": label, "status": status}


def _tool_status(cid, name) -> Iterator[dict]:
    """One tool call as a started/finished pair: a short label, never the input or the output."""
    for status in ("started", "finished"):
        yield _tool_event(cid, name, status)


def _no_result() -> dict:
    return {"type": "error", "code": "no_result", "retryable": False,
            "message": "the session ended the turn without a result"}


def _translate_agy(lines: Iterable[dict]) -> Iterator[dict]:
    from .adapters import agy

    sid = ""
    texted = False
    usage: dict = {}
    tool_states = {"ACTIVE": "started", "DONE": "finished"}
    for event in lines:
        kind, payload = agy.stream_payload(event)
        if not sid and payload.get("conversation_id"):
            sid = str(payload["conversation_id"])
            yield {"type": "session", "session_id": sid, "harness": "agy"}
        if kind == "step_update":
            state = str(payload.get("state") or "")
            if state == "DONE":
                agy.add_usage(usage, payload.get("usage"))
            delta = payload.get("text_delta")
            if payload.get("step_type") == "agent_response" and isinstance(delta, str) and delta:
                texted = True
                yield {"type": "text_delta", "text": delta}
            elif payload.get("step_type") == "tool" and state in tool_states and "step_index" in payload:
                yield _tool_event(payload["step_index"], payload.get("tool_name"), tool_states[state])
        elif kind == "result":
            error = agy.result_error(payload)
            response = payload.get("response")
            if not error and not texted and isinstance(response, str) and response:
                yield {"type": "text_delta", "text": response}
            # Agy reports conversation totals. Avoid counting earlier turns when it identifies a resumed turn.
            if not usage and payload.get("num_turns") in (None, 1):
                agy.add_usage(usage, payload.get("usage"))
            yield {"type": "usage", "tokens_in": usage.get("input_tokens", 0) + usage.get("cache_read_input_tokens", 0),
                   "tokens_out": usage.get("output_tokens", 0)}
            if error:
                yield {"type": "error", "code": "harness_error", "retryable": False, "message": error[:200]}
            else:
                yield {"type": "final", "stop_reason": "end_turn"}
            return
    yield _no_result()


def translate(lines: Iterable[dict], harness: str) -> Iterator[dict]:
    """Driver output events → protocol events (no ``seq``). Always ends with final or error;
    Claude and Codex require a text reply, while an agy result can complete a tool-only turn."""
    if harness == "agy":
        yield from _translate_agy(lines)
        return
    sid, calls, texted = "", 0, False
    for ev in lines:
        t = ev.get("type")
        if t == "system" and ev.get("subtype") == "init" and ev.get("session_id"):
            sid = ev["session_id"]
            yield {"type": "session", "session_id": sid, "harness": harness, "resumed": False}
        elif t == "thread.started":
            sid = ev.get("thread_id") or sid
            yield {"type": "session", "session_id": sid, "harness": harness}
        elif t == "assistant":
            for b in (ev.get("message") or {}).get("content") or []:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "text" and b.get("text"):
                    texted = True
                    yield {"type": "text_delta", "text": b["text"]}
                elif b.get("type") == "tool_use":
                    calls += 1
                    yield from _tool_status(b.get("id") or f"t{calls}", b.get("name"))
        elif t == "item.completed" and (ev.get("item") or {}).get("type") == "tool_call":
            calls += 1
            yield from _tool_status(ev["item"].get("id") or f"t{calls}", ev["item"].get("name"))
        elif t == "item.completed" and (ev.get("item") or {}).get("type") == "agent_message":
            text = ev["item"].get("text") or ""
            if text:
                # each Codex message is whole; the chat joins deltas as they come, so the next one
                # starts a new paragraph
                yield {"type": "text_delta", "text": ("\n\n" + text) if texted else text}
                texted = True
        elif t == "result":
            u = ev.get("usage") or {}
            tin = sum(int(u.get(k) or 0) for k in ("input_tokens", "cache_read_input_tokens",
                                                   "cache_creation_input_tokens"))
            yield {"type": "usage", "tokens_in": tin, "tokens_out": int(u.get("output_tokens") or 0)}
            if ev.get("is_error"):
                yield {"type": "error", "code": "harness_error", "retryable": False,
                       "message": str(ev.get("result") or "turn failed")[:200]}
            elif not texted:
                yield _no_reply("")
            else:
                yield {"type": "final", "stop_reason": "end_turn"}
            return
        elif t == "turn.completed":
            u = ev.get("usage") or {}
            yield {"type": "usage", "tokens_in": int(u.get("input_tokens") or 0),
                   "tokens_out": int(u.get("output_tokens") or 0)}
            yield {"type": "final", "stop_reason": "end_turn"} if texted else _no_reply(str(ev.get("no_reply") or ""))
            return
        elif t == "turn.failed":
            yield {"type": "error", "code": "harness_error", "retryable": False,
                   "message": str((ev.get("error") or {}).get("message") or "turn failed")[:200]}
            return
    yield _no_result()


def read_log(path: Path) -> list[dict]:
    out = []
    try:
        with open(path, "rb") as fh:
            for raw in fh:
                try:
                    out.append(json.loads(raw))
                except ValueError:
                    continue
    except OSError:
        pass
    return out


# the fixed lead-in of the driver's own errors; whatever follows the colon can be the screen
_DRIVER_LEADIN = re.compile(
    r"(interactive session [a-z ]+|the session [a-z ]+|prompt could not be [a-z ]+|driver failed"
    r"|host session cap reached|\w+ start-up stalled)(?=:|$| \(| for )")
_LOGIN_EXPIRED = re.compile(r"Login expired\s*[·.—-]?\s*Please run /login[.!]?", re.I)


def _withheld(msg: str) -> str:
    """What a failed turn's log may say about text that can carry the screen: the driver's fixed
    lead-in and a fingerprint, so the cause is classifiable and the turn log can be matched."""
    m = _DRIVER_LEADIN.match(msg)
    kind = m.group(1) if m else "unclassified"
    if _LOGIN_EXPIRED.fullmatch(msg.strip()):
        kind = "authentication_failed: Login expired; run /login"
    return "(text withheld: may carry the screen; kind=%s sha256=%s)" % (
        kind, hashlib.sha256(msg.encode()).hexdigest()[:12])


class DriverDelivery:
    """``plan(turn)`` returns ``(argv, cwd, env, prompt)`` for the driver (the service builds it
    from the agent's adapter, routing environment and the chat's session id).

    No room on the host: the driver waits for a slot of the host cap (or the memory floor) and gives up
    after its own wait, having started and pasted nothing. With ``wait_for_room`` (a chat: Mesh holds the
    turn, started, and a started turn cannot be handed back) the same turn is driven again, once at a time,
    until a slot frees or the turn is cancelled; the lease goes on meanwhile. Without it (the answer desk,
    which keeps its own queue) the turn ends with the error ``host_busy`` and the caller queues it again.
    ``turn[HOST_WAIT]`` says where the window start stands: ``waiting`` (no room yet), ``room`` (the window
    started) or ``cancelled`` (cancelled before any window started: the chat holds no session)."""

    def __init__(self, harness: str, plan: Callable[[dict], tuple[list[str], Path, dict, str]],
                 log_dir: Path, poll: float = 0.2, term_wait: float = 20.0, wait_for_room: bool = True,
                 *, isolate_driver: bool = False, native_admission: HostAdmission | None = None):
        self.harness, self.plan, self.log_dir = harness, plan, Path(log_dir)
        self.poll, self.term_wait = poll, term_wait
        self.wait_for_room = wait_for_room
        self.isolate_driver = isolate_driver
        self.native_admission = native_admission
        self.diag_dir = self.log_dir.parent

    def run(self, turn: dict, cancelled: Callable[[], bool]) -> Iterator[dict]:
        diag_dir, tid = self.log_dir.parent, str(turn.get("turn_id") or "")
        t_plan = time.monotonic()
        try:
            argv, cwd, env, prompt, *rest = self.plan(turn)
        except Exception as e:                            # the cause must outlive the process and the logs
            chat_diag.record("plan", e, tid, diag_dir)
            raise
        finally:                                          # a slow or failing plan is the one worth seeing
            logging.getLogger(__name__).info("chat turn %s plan=%.1f", tid[:8], time.monotonic() - t_plan)
        harness = rest[0] if rest else self.harness       # a plan may name the harness it routed to
        if harness == "agy" and self.native_admission is not None:
            yield from self._run_native_chat(turn, cancelled, argv, cwd, env, prompt)
            return
        # one directory per chat: deleting the chat removes whatever a crash left in it
        logs = self.log_dir / window_key(str(turn.get("thread_id") or "none"))
        waits = 0
        t_wait = time.monotonic()
        try:
            while True:
                try:
                    logs.mkdir(parents=True, exist_ok=True, mode=0o700)
                    fd, name = tempfile.mkstemp(dir=logs, prefix=turn["turn_id"][:8] + ".", suffix=".jsonl")
                except Exception as e:
                    chat_diag.record("prepare", e, tid, diag_dir)
                    raise
                log = Path(name)
                errlog = log.with_suffix(".stderr")
                try:
                    busy = yield from self._drive(argv, cwd, env, prompt, cancelled, fd, log, errlog, turn, harness)
                finally:                                # the answer text must not outlive the turn on disk
                    for f in (log, errlog):
                        try:
                            f.unlink()
                        except OSError:
                            pass
                if not busy:
                    if waits and turn.get(HOST_WAIT) == "room":
                        logging.getLogger(__name__).info("chat turn %s: host room after %.0fs", tid[:8],
                                                         time.monotonic() - t_wait)
                    return
                waits += 1
                if not self.wait_for_room:
                    yield {"type": "error", "code": HOST_BUSY, "retryable": True,
                           "message": "no free session slot on the host; the message was not delivered"}
                    return
                if waits == 1:                          # one line per waiting turn, not one per driver run
                    logging.getLogger(__name__).warning(
                        "chat turn %s: %s; the turn waits for a free slot", tid[:8], busy)
                if cancelled():
                    turn[HOST_WAIT] = "cancelled"
                    yield {"type": "final", "stop_reason": "cancelled"}
                    return
                time.sleep(self.poll)
        finally:
            try:
                logs.rmdir()
            except OSError:
                pass

    def _run_native_chat(self, turn, cancelled, argv, cwd, env, prompt):
        from .adapters.agy import transcript_path

        while not cancelled():
            try:
                lease = self.native_admission.acquire(time.monotonic() + self.poll)
            except AdmissionError:
                turn[HOST_WAIT] = "waiting"
                continue
            with lease:
                if cancelled():
                    break
                if not (cwd.parent / "session-token").is_file():
                    yield {"type": "error", "code": "chat_token_unavailable", "retryable": False,
                           "message": "the token for this chat is no longer available"}
                    return
                turn[HOST_WAIT] = "room"
                key = window_key(turn["thread_id"])
                with closing(self._drive(argv, cwd, env, prompt, cancelled, None, None, None, turn, "agy")) as events:
                    for ev in events:
                        if ev["type"] == "session":
                            sid = ev["session_id"]
                            transcript = transcript_path(sid, env)
                            if transcript is not None:
                                paths = native_transcripts(read_meta(cwd, key))
                                if str(transcript) not in paths:
                                    paths.append(str(transcript))
                                # Keep ownership even when the CLI never returns a result.
                                write_meta(cwd, key, {"harness": "agy", "session_id": sid, "transcripts": paths})
                        yield ev
                return
        turn[HOST_WAIT] = "cancelled"
        yield {"type": "final", "stop_reason": "cancelled"}

    # the driver's report lines that carry no session text: per-phase seconds, how the session was
    # started, why a turn ended without a reply. Other ``interactive:`` lines can quote the pane.
    _DRIVER_REPORT = re.compile(r"timing: |interactive: (reuse$|start$|restart: |codex ended the turn with no "
                                r"final message |\w+ exited during start-up, starting again )")

    @classmethod
    def _log_driver(cls, errlog: Path) -> None:
        """The driver's report lines go to the runner log; nothing else of its stderr, which may carry
        harness output or the screen."""
        try:
            for line in errlog.read_text(errors="replace").splitlines():
                if cls._DRIVER_REPORT.match(line):
                    log.info("chat turn %s", line[:300])
        except OSError:
            pass

    def _drive(self, argv, cwd, env, prompt, cancelled, fd, log, errlog, turn, harness):
        """One driver run. Returns '' when the turn ended (its events yielded), or why the host had no room
        when the driver gave up its wait for a window (nothing was started or pasted; that run's own
        error events are not yielded)."""
        turn = {} if turn is None else turn
        scoped_agy = harness == "agy" and self.native_admission is not None
        with (nullcontext(subprocess.PIPE) if scoped_agy else os.fdopen(fd, "ab")) as out:
            if scoped_agy:
                proc = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=out,
                                        stderr=subprocess.DEVNULL, start_new_session=True)
            elif self.isolate_driver:
                with lane_write_policy.open_lane_output(errlog) as err:
                    proc = lane_write_policy.spawn_driver(argv, cwd, env, stdout=out, stderr=err)
            else:
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
                with os.fdopen(os.open(errlog, flags, 0o600), "ab") as err:
                    proc = subprocess.Popen(argv, cwd=str(cwd), env=env, stdin=subprocess.PIPE, stdout=out,
                                            stderr=err, start_new_session=True)
        try:
            proc.stdin.write(prompt.encode())
            proc.stdin.close()
        except BrokenPipeError:
            pass
        state = {"interrupted": False}

        def running() -> bool:
            return not _native_child_exited(proc.pid) if scoped_agy else proc.poll() is None

        def signal_group(sig: int) -> None:
            try:
                interrupt_group(proc.pid, sig)
            except PermissionError:
                if not scoped_agy or group_alive(proc.pid):  # Darwin reports EPERM for zombies
                    raise

        def interrupt() -> None:
            state["interrupted"] = True
            signal_group(signal.SIGTERM)                  # the interactive driver presses Escape
            deadline = time.monotonic() + self.term_wait
            while running() and time.monotonic() < deadline:
                time.sleep(self.poll)
            if running():
                signal_group(signal.SIGKILL)

        def follow() -> Iterator[dict]:
            """The driver's events as it writes them (it streams reply blocks during the turn)."""
            rest = b""
            with (nullcontext(proc.stdout) if scoped_agy else open(log, "rb")) as fh:
                while True:
                    active = running()
                    if active and not state["interrupted"] and cancelled():
                        interrupt()
                        active = False
                    if scoped_agy:
                        if not select.select([fh], [], [], self.poll)[0]:
                            if active:
                                continue
                            break
                        chunk = os.read(fh.fileno(), 65536)
                    else:
                        chunk = fh.read()
                    if chunk:
                        *lines, rest = (rest + chunk).split(b"\n")
                        for raw in lines:
                            try:
                                yield json.loads(raw)
                            except ValueError:
                                continue
                    elif scoped_agy or not active:
                        break
                    else:
                        time.sleep(self.poll)
            if rest.strip():
                try:
                    yield json.loads(rest)
                except ValueError:
                    pass

        def kill_native() -> None:
            if proc.returncode is not None:
                return
            # Keep the leader unreaped so the group id cannot be reused and the
            # group check can recognise an exited leader and zombie descendants.
            signal_group(signal.SIGKILL)
            while group_alive(proc.pid):
                time.sleep(self.poll)
            proc.wait()

        def finish_native() -> None:
            # The result is authoritative. Drain trailing stdout during a bounded grace period, then
            # retire the whole process group before returning the chat's host lease.
            deadline = time.monotonic() + NATIVE_EXIT_GRACE
            while (remaining := deadline - time.monotonic()) > 0:
                if not select.select([proc.stdout], [], [], remaining)[0]:
                    break
                if not os.read(proc.stdout.fileno(), 65536):
                    while running() and (remaining := deadline - time.monotonic()) > 0:
                        time.sleep(min(self.poll, remaining))
                    break
            kill_native()

        def finish() -> None:
            # the turn is reported over only once the driver has exited: until then it still owns
            # the window (its meta, busy marker), and the next turn of the chat must not take it
            while proc.poll() is None:
                if not state["interrupted"] and cancelled():
                    interrupt()
                time.sleep(self.poll)
            proc.wait()
            if not scoped_agy:
                self._log_driver(errlog)

        def watch(lines: Iterable[dict]) -> Iterator[dict]:
            """The driver's own record of a window start without room on the host, kept on the turn."""
            for ev in lines:
                if ev.get("type") == HOST_WAIT_EVENT:
                    turn[HOST_WAIT] = str(ev.get("state") or "")
                    if ev.get("state") == "timeout":
                        state["busy"] = ("host short of memory" if ev.get("reason") == "memory"
                                         else "host session cap reached")
                    continue
                yield ev

        events = follow()
        try:
            for ev in translate(watch(events), harness):
                if state.get("busy"):
                    # the driver gave up waiting for room: what follows is its own error, nothing reached
                    # the session; the caller drives the turn again or hands it back
                    if ev["type"] in ("final", "error"):
                        finish()
                        return state["busy"]
                    continue
                if ev["type"] in ("final", "error"):
                    if state["interrupted"]:
                        break
                    if scoped_agy:
                        finish_native()
                    else:
                        finish()
                    if ev["type"] == "error" and scoped_agy:
                        ev = {**ev, "message": "native agy did not complete the turn"}
                    elif ev["type"] == "error":      # Mesh keeps only the code: the reason stays in this log
                        # only the start-up line is quoted: other driver errors can carry the screen
                        msg = str(ev.get("message") or "")
                        logging.getLogger(__name__).warning(
                            "chat turn failed: %s: %s", ev.get("code"),
                            msg[:300] if re.match(r"\w+ exited during start-up \d+ times: ", msg) else _withheld(msg))
                    if state["interrupted"]:
                        break
                    yield ev
                    return ""
                yield ev
        finally:
            events.close()
            if scoped_agy:
                proc.stdout.close()
                kill_native()
        finish()
        if state.get("busy") and not state["interrupted"]:
            return state["busy"]                         # gave up waiting and wrote no result after the marker
        if turn.get(HOST_WAIT) in ("waiting", "timeout"):   # stopped before any window started: no session exists
            turn[HOST_WAIT] = "cancelled"
        yield {"type": "final", "stop_reason": "cancelled"}
        return ""
