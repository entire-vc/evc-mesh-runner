"""Harness adapter contract.

An adapter turns "run this prompt for this task, in this directory" into a
detached process whose structured event stream is written to a file. The
runner never parses a terminal screen: everything it needs (native session id,
final message, cost) comes from that stream.

Processes run in their own process group. A turn is over only when the whole
group is gone, so a background command the agent left running keeps the slot
occupied instead of racing the next writer.
"""
from __future__ import annotations

import errno
import functools
import json
import os
import re
import selectors
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from mesh_runner.lane_write_policy import LaneWritePolicy

from mesh_runner.headless_enrollment import WRAPPER_HANDOFF


@dataclass
class TurnResult:
    session_id: str = ""
    final_text: str = ""
    is_error: bool = False
    error: str = ""
    cost_usd: float | None = None
    usage: dict = field(default_factory=dict)
    # Claude ``modelUsage``: per-model totals of the whole session (subagents included), like
    # ``cost_usd`` on a resumed session; ``usage`` is this turn only. See ``spend``.
    model_usage: dict = field(default_factory=dict)
    finished: bool = False          # the stream contains a terminal event
    model: str = ""
    compactions: int = 0            # context compactions the harness reported in this turn
    # The largest context one model call of this turn carried (fresh input + cache read), as the harness
    # reported it per call; 0 = not reported. ``usage`` sums every call of the turn, this does not.
    peak_context: int = 0
    error_details: str = field(default="", repr=False)  # full local-only cause, never a display summary
    auth_failed: bool = False       # an adapter-verified terminal authentication banner
    auth_only: bool = False         # no assistant/tool work preceded that banner
    verification_required: bool = False  # the exact terminal provider envelope `verification_required`
    upgrade_required: bool = False  # the provider refused this harness version (harness_hold)
    # The provider refused the turn's content: the turn's last assistant message carries the typed
    # ``stop_reason: refusal``. The value is the refusal category (``stop_details.category``, a
    # short identifier or ``unspecified``), never the provider's text or the prompt.
    provider_refusal: str = ""
    # Claude stream-json ``rate_limit_event``: the provider's own account-window verdict for this turn.
    # ``rate_limit`` is the last event (numbers and enums only), ``rate_limit_rejected`` = any event of
    # the turn said ``rejected``: the account cannot run, whatever text the turn ended with.
    rate_limit: dict = field(default_factory=dict)
    rate_limit_rejected: bool = False
    # Claude stream-json ``system/init`` ``apiKeySource``: "none" = the subscription login, else the key's origin
    api_key_source: str = ""
    cost_is_turn: bool = False     # the provider reported this turn, rather than a cumulative session cost
    provider_status: str = ""      # terminal status reported by a structured print-mode bridge
    retry_after_seconds: int | None = None
    quota_limited: bool = False
    quota_reason: str = ""
    # Validated native events keyed by execution id; local evidence, never sent as wire fields.
    usage_receipts: dict = field(default_factory=dict, repr=False)
    # When native receipts are present, keep old-format usage separate from their exact counters.
    unreceipted_usage: dict = field(default_factory=dict, repr=False)


STATUS_HANDOFF_TIMEOUT = 30.0
MAX_EVENT_LINE_BYTES = 4 * 1024 * 1024
_QUOTA_HINT_RE = re.compile(r"quota|rate.?limit", re.I)


def classify_quota(detail: str, *, pattern: re.Pattern | None = None,
                   matched: bool = False, reason: str = "") -> tuple[bool, str]:
    """Structured quota classification across adapters without mutating error strings."""
    text = (detail or "").strip()
    is_quota = bool(matched or (pattern is not None and pattern.search(text)) or _QUOTA_HINT_RE.search(text))
    if not is_quota:
        return False, ""
    return True, (reason or text or "quota").strip()


def _read_status_line(fd: int, timeout: float = STATUS_HANDOFF_TIMEOUT, max_bytes: int = 4096) -> bytes:
    """Read one JSON status line from ``fd`` with a bounded wall-clock timeout."""
    deadline = time.monotonic() + timeout
    buf = bytearray()
    with selectors.DefaultSelector() as sel:
        sel.register(fd, selectors.EVENT_READ)
        while len(buf) < max_bytes:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("native-exec-handoff-timeout")
            events = sel.select(remaining)
            if not events:
                raise TimeoutError("native-exec-handoff-timeout")
            chunk = os.read(fd, max_bytes - len(buf))
            if not chunk:
                break
            nl = chunk.find(b"\n")
            if nl >= 0:
                buf.extend(chunk[:nl + 1])
                break
            buf.extend(chunk)
    return bytes(buf)


@dataclass
class Launch:
    argv: list[str]
    cwd: Path
    env: dict[str, str]
    prompt: str
    on_created: Callable[[subprocess.Popen], None] | None = None
    gate_path: Path | None = None
    rendezvous: dict | None = None
    wrapper_pin: tuple[int, dict[str, str]] | None = None
    write_policy: LaneWritePolicy | None = None
    isolate_driver: bool = False


# Native loader failures differ by host (Darwin has distinct Mach-O errors).
_EXEC_ERRNOS = {getattr(errno, name) for name in (
    "ENOEXEC", "EACCES", "EPERM", "ENOENT", "ENOTDIR", "ELOOP",
    "EBADARCH", "EBADEXEC", "EBADMACHO", "ELIBBAD") if hasattr(errno, name)}


class LaunchProbeDenied(Exception):
    """The final launch observation refused native exec; no native child was started."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class LaunchExecError(Exception):
    """The intended native exec failed before the program could accept input."""

    def __init__(self, error: OSError):
        self.errno = error.errno
        super().__init__(f"intended-exec-failed:{error.errno}")


class Adapter:
    name = "base"

    def __init__(self, binary: str, extra_args: list[str] | None = None):
        self.binary = binary
        self.extra_args = list(extra_args or [])

    @property
    def wrapper_prefix(self) -> list[str]:
        return [self.binary]

    def headless_wrapper_pin(self, harness, routes, argv, interactive) -> tuple[int, dict] | None:
        if routes is None:
            return None
        pin = routes.get(harness)
        prefix = self.wrapper_prefix
        if (interactive or pin is None or self.name != harness
                or self.binary != pin["path"] or argv[:len(prefix)] != prefix):
            raise LaunchProbeDenied("headless-route-mismatch")
        return len(prefix) - 1, pin

    # -- to implement ----------------------------------------------------------------
    def start_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        raise NotImplementedError

    def prepare_resume(self, session_id: str, cwd: Path, env: dict) -> str:
        """Make the session resumable under ``env`` before a resume. Returns a note
        when it had to do something, '' otherwise."""
        return ""

    def session_known(self, session_id: str, cwd: Path, env: dict) -> bool:
        """False only when the harness certainly cannot resume ``session_id`` under ``env``
        (checked after ``prepare_resume``); a harness that cannot tell says True."""
        return True

    def session_verified(self, session_id: str, cwd: Path, env: dict) -> bool:
        """Positive local-file evidence for an identity-pinned resume. Unknown is false.

        This checks native inventory, not transcript validity or provider acceptance.
        """
        return False

    @staticmethod
    def _confined_session_file(root: Path, pattern: str) -> bool:
        """One regular file confined to the selected native home, without reading bytes."""
        root = root.resolve()
        matches = list(root.glob(pattern))
        return (len(matches) == 1 and matches[0].is_file()
                and matches[0].resolve().is_relative_to(root))

    def resume_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        raise NotImplementedError

    def parse(self, log_path: Path) -> TurnResult:
        raise NotImplementedError

    def parse_turn(self, log_path: Path, env: dict, started_at: str = "") -> TurnResult:
        """Parse a settled turn, with its launch home for harnesses whose per-call usage is native-only."""
        return self.parse(log_path)

    def stream_opened(self, events: list[dict]) -> bool:
        """Whether a headless turn's stream shows the CLI got past its own start: opened a conversation,
        named a session, worked or printed anything else. Only a stream that proves the opposite reads
        False. By default any event counts as opened; a harness whose CLI writes a typed record of a
        refusal before any conversation (``AgyAdapter``) narrows it to exactly that record."""
        return bool(events)

    def observed_context(self, session_id: str, env: dict) -> dict:
        """What the harness itself recorded for its latest turn: ``{"model", "effort", "at"}`` (any may
        be missing). Only evidence the harness wrote counts; a configured or default value never does.
        A harness without such a record returns {} and stays unknown."""
        return {}

    def with_effort(self, argv: list[str], effort: str) -> list[str]:
        """argv with the reasoning effort set for this session; a harness without
        one returns argv unchanged."""
        return argv

    def with_model(self, argv: list[str], model: str) -> list[str]:
        """argv running ``model`` instead of the configured one. Harnesses whose
        model comes from elsewhere (a Codex profile) ignore it."""
        return argv

    def with_read_only(self, argv: list[str]) -> list[str]:
        """argv for an attempt that must not change files or run commands (a
        metadata-only decision). The harness enforces it, not the prompt."""
        raise NotImplementedError

    def read_only_argv(self, argv: list[str], env: dict[str, str]) -> list[str]:
        """Enforce read-only using the final routed environment when session proof is needed."""
        return self.with_read_only(argv)

    def metadata_rendezvous_argv(self, argv: list[str], env: dict[str, str],
                                 spec: dict) -> list[str]:
        """Confine a continuation to the exact supervisor handshake.

        Filesystem read-only alone is insufficient: shell, MCP, apps and other
        tools can still write to business APIs. An implementation must enforce
        the single handshake independently of the prompt, against the final
        routed argv/environment/configuration. Unsupported means no launch;
        never fall back to ordinary writable or read-only capabilities.
        """
        raise NotImplementedError

    def with_slot_confined(self, argv: list[str]) -> list[str]:
        """argv for a session that may write, but only inside its cwd: enforced by the harness."""
        raise NotImplementedError

    def without_local_memory(self, env: dict) -> dict:
        """env for a session that must not keep the harness's own memory files (a chat: read-only and
        shared by several people, so its memory is Mesh). A harness without such memory returns env."""
        return env

    def with_instructions(self, argv: list[str], text: str) -> list[str]:
        """argv with ``text`` added to the session's standing instructions. A harness without
        such a channel returns argv unchanged."""
        return argv

    def with_mcp(self, argv: list[str], name: str, command: list[str], env: dict) -> list[str]:
        """argv whose MCP server ``name`` is the stdio ``command`` with ``env``, in place of
        whatever the profile configures under that name. A harness without MCP returns argv."""
        return argv

    def with_runner_env(self, argv: list[str], env: dict) -> list[str]:
        """argv under which the session's Mesh MCP child sees this turn's runner carrier
        (``MESH_RUNNER_TASK`` / ``MESH_RUNNER_CHECKOUT_*``) from ``env``, the exact launch env.
        A harness whose MCP children inherit its environment returns argv."""
        return argv

    @property
    def session_id_known_upfront(self) -> bool:
        """True when the runner chooses the session id before starting (Claude)."""
        return False

    # -- shared process handling -----------------------------------------------------------
    def spawn(self, launch: Launch, log_path: Path) -> subprocess.Popen:
        if launch.isolate_driver and launch.gate_path is not None:
            raise ValueError('interactive-driver-cannot-use-headless-gate')
        if launch.rendezvous is not None and launch.gate_path is None:
            raise ValueError('rendezvous-requires-supervisor')
        if launch.wrapper_pin is not None and launch.gate_path is None:
            raise ValueError('wrapper-pin-requires-supervisor')
        if launch.write_policy is not None:
            if launch.gate_path is None:
                raise LaunchProbeDenied('lane_write_policy_requires_supervisor')
            if launch.rendezvous is not None:
                raise LaunchProbeDenied('lane_write_policy_rendezvous_unavailable')
        rendezvous_spec = None
        if launch.rendezvous is not None:
            from mesh_runner.rendezvous import validate
            spec = launch.rendezvous
            if (not isinstance(spec, dict) or set(spec) != {'endpoint', 'binding'}
                    or not isinstance(spec['endpoint'], str)):
                raise ValueError('invalid-rendezvous')
            validate(spec['binding'])
            # Validate serialization before opening logs or pipes.
            rendezvous_spec = json.dumps(spec, separators=(',', ':'))
        protected_output = launch.write_policy is not None or launch.isolate_driver
        out = None
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            error_path = log_path.with_suffix(".stderr")
            if protected_output:
                from mesh_runner.lane_write_policy import open_lane_output
                out = open_lane_output(log_path)
                err = open_lane_output(error_path)
            else:
                out = open(log_path, "ab")
                err = open(error_path, "ab")
        except (OSError, ValueError) as exc:
            if out is not None:
                out.close()
            if protected_output:
                raise LaunchProbeDenied("lane_write_policy_output_unverified") from exc
            raise
        status_read = status_write = None
        parent_read = parent_write = None
        native_env_file = None
        parent_lock = threading.Lock()
        env = dict(launch.env)
        env.pop('_MESH_RUNNER_RENDEZVOUS', None)
        env.pop(WRAPPER_HANDOFF, None)
        if launch.wrapper_pin is not None:
            env[WRAPPER_HANDOFF] = json.dumps(launch.wrapper_pin)

        def cancel_rendezvous():
            nonlocal parent_write
            with parent_lock:
                if parent_write is not None:
                    os.close(parent_write)
                    parent_write = None

        argv = launch.argv
        if launch.gate_path is not None:
            status_read, status_write = os.pipe()
            gate = Path(__file__).resolve().parent.parent / 'spawn_gate.py'
            gate_args = [str(gate), str(launch.gate_path), launch.env['_MESH_RUNNER_PROMPT_INTENT'],
                         launch.env['_MESH_RUNNER_PROMPT_SHA256'], str(status_write)]
        if rendezvous_spec is not None:
            parent_read, parent_write = os.pipe()
            env = dict(env, _MESH_RUNNER_RENDEZVOUS=json.dumps(
                dict(json.loads(rendezvous_spec), parent_fd=parent_read), separators=(',', ':')))
        try:
            try:
                env_fd = None
                if launch.gate_path is not None:
                    policy = launch.write_policy
                    if policy is None:
                        argv = [sys.executable, *gate_args, '--', *argv]
                    else:
                        native_env_file = tempfile.TemporaryFile()
                        native_env_file.write(json.dumps(env).encode())
                        native_env_file.seek(0)
                        env_fd = native_env_file.fileno()
                        # The trusted gate starts isolated. Only the confined native exec gets the lane env.
                        argv = [sys.executable, '-I', '-S', *gate_args,
                                '--lane-write-policy', policy.profile, str(policy.witness),
                                str(env_fd), '--', *argv]
                        env = {}
                if launch.isolate_driver:
                    from mesh_runner.lane_write_policy import spawn_driver
                    proc = spawn_driver(argv, launch.cwd, env, stdout=out, stderr=err)
                else:
                    proc = subprocess.Popen(argv, cwd=str(launch.cwd), env=env,
                                            stdin=subprocess.PIPE, stdout=out, stderr=err,
                                            start_new_session=True,
                                            pass_fds=tuple(fd for fd in (status_write, parent_read, env_fd)
                                                           if fd is not None))
            except BaseException as exc:
                cancel_rendezvous()
                if status_read is not None:
                    os.close(status_read)
                    status_read = None
                if isinstance(exc, OSError) and exc.errno in _EXEC_ERRNOS:
                    raise LaunchExecError(exc) from exc
                raise
        finally:
            if native_env_file is not None:
                native_env_file.close()
            out.close()
            err.close()
            if status_write is not None:
                os.close(status_write)
            if parent_read is not None:
                os.close(parent_read)
        if launch.rendezvous is not None:
            # Only the original Runner retains the write end. Its crash/restart is
            # EOF in the supervisor, never an authority to keep the child admitted.
            proc.rendezvous_cancel = cancel_rendezvous

            def close_after_exit():
                proc.wait()
                cancel_rendezvous()

            threading.Thread(target=close_after_exit, daemon=True).start()
        assert proc.stdin is not None
        feeder = None
        try:
            prompt_bytes = launch.prompt.encode()
            if launch.on_created is not None:
                launch.on_created(proc)  # no native work before registration and complete input
            stdin_pipe = proc.stdin

            def _feed_stdin() -> None:
                try:
                    view = memoryview(prompt_bytes)
                    while view:
                        written = stdin_pipe.write(view)
                        if not written:
                            break
                        view = view[written:]
                    stdin_pipe.flush()
                except (BrokenPipeError, OSError, ValueError):
                    pass
                finally:
                    try:
                        stdin_pipe.close()
                    except (BrokenPipeError, OSError, ValueError):
                        pass

            feeder = threading.Thread(target=_feed_stdin, name="adapter-stdin", daemon=True)
            feeder.start()
            if status_read is not None:
                try:
                    result = _read_status_line(status_read)
                except TimeoutError:
                    raise RuntimeError('native-exec-handoff-timeout') from None
                finally:
                    try:
                        os.close(status_read)
                    except OSError:
                        pass
                    status_read = None
                try:
                    result = json.loads(result)
                except ValueError:
                    raise RuntimeError('native-exec-handoff-unconfirmed') from None
                if isinstance(result.get('launch_denied'), str):
                    proc.wait(timeout=10)
                    raise LaunchProbeDenied(result['launch_denied'][:48])
                if result.get('errno') in _EXEC_ERRNOS:
                    proc.wait(timeout=10)
                    raise LaunchExecError(OSError(result['errno'], 'native-exec-denied'))
                if result != {'exec_confirmed': True}:
                    raise RuntimeError('native-exec-handoff-unconfirmed')
                feeder.join(timeout=1.0)
            else:
                feeder.join(timeout=0.05)
        except BaseException:
            cancel_rendezvous()
            raise
        finally:
            if status_read is not None:
                os.close(status_read)
        return proc


def read_events(log_path: Path, *, decoder=json.loads,
                max_line_bytes: int = MAX_EVENT_LINE_BYTES) -> list[dict]:
    events = []
    try:
        with open(log_path, "rb") as fh:
            while True:
                raw = fh.readline(max_line_bytes + 1)
                if not raw:
                    break
                if len(raw) > max_line_bytes:
                    if not raw.endswith(b"\n"):
                        while True:
                            tail = fh.readline(65536)
                            if not tail or tail.endswith(b"\n"):
                                break
                    continue
                raw = raw.strip()
                if not raw.startswith(b"{"):
                    continue
                try:
                    events.append(decoder(raw))
                except ValueError:
                    continue
    except FileNotFoundError:
        pass
    return events


STAMP_V2 = "v2:"


def legacy_stamp(pid: int) -> str:
    """Start time as `ps` prints it (one-second precision); the pre-v2 stamp format."""
    if pid <= 0:
        return ""
    res = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True)
    return res.stdout.strip()


def _format_v2(seconds: int, micros: int) -> str:
    return f"{STAMP_V2}{seconds}.{micros:06d}"


def _darwin_start(pid: int) -> str:
    """kinfo_proc.kp_proc.p_starttime via sysctl kern.proc.pid.

    Layout (<sys/sysctl.h>, <sys/proc.h>): `struct kinfo_proc` starts with `struct extern_proc
    kp_proc`, whose first member is `union p_un { struct { proc *__p_forw, *__p_back } p_st1;
    struct timeval __p_starttime; }` (p_starttime is `#define`d to p_un.__p_starttime). So the
    start time is the timeval at offset 0: int64 tv_sec, then int32 tv_usec (suseconds_t) on
    64-bit Darwin. tests/test_pid_reuse.py checks it against the moment a child was spawned."""
    import ctypes
    import ctypes.util
    libc = ctypes.CDLL(ctypes.util.find_library("c") or "libc.dylib", use_errno=True)
    mib = (ctypes.c_int * 4)(1, 14, 1, pid)          # CTL_KERN, KERN_PROC, KERN_PROC_PID, pid
    size = ctypes.c_size_t(0)
    if libc.sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0 or size.value < 16:
        return ""
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value < 16:
        return ""
    seconds = int.from_bytes(buf.raw[0:8], "little", signed=True)
    micros = int.from_bytes(buf.raw[8:12], "little", signed=True)
    if seconds <= 0 or not 0 <= micros < 1_000_000:
        return ""
    return _format_v2(seconds, micros)


def _linux_start(pid: int, proc_root: str = "/proc") -> str:
    """starttime (clock ticks since boot, field 22 of stat) plus the boot time."""
    with open(f"{proc_root}/{pid}/stat") as fh:
        rest = fh.read().rsplit(")", 1)[1].split()
    ticks = int(rest[19])                            # fields after the command start at field 3
    boot = 0
    with open(f"{proc_root}/stat") as fh:
        for line in fh:
            if line.startswith("btime "):
                boot = int(line.split()[1])
                break
    if boot <= 0:
        return ""
    hz = os.sysconf("SC_CLK_TCK")
    total_micros = boot * 1_000_000 + ticks * 1_000_000 // hz
    return _format_v2(total_micros // 1_000_000, total_micros % 1_000_000)


def precise_stamp(pid: int) -> str:
    """Sub-second start time as `v2:<seconds>.<microseconds>`, or "" when it cannot be read."""
    if pid <= 0:
        return ""
    try:
        if sys.platform == "darwin":
            return _darwin_start(pid)
        if sys.platform.startswith("linux"):
            return _linux_start(pid)
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    return ""


def proc_stamp(pid: int) -> str:
    """Start time of a process, to tell our process from a reused pid. Sub-second when the
    platform allows it (a pid reused within the same second still differs); otherwise the
    legacy `ps` string."""
    if pid <= 0:
        return ""
    return precise_stamp(pid) or legacy_stamp(pid)


def stamp_differs(pid: int, stamp: str) -> bool:
    """True when a stamp is stored and a live process now holds this pid with another start
    time. A legacy stamp (no `v2:` prefix) is compared at the old precision against the
    current legacy string, so attempts stored before the format changed stay recognised. A
    v2 stamp whose precise read fails now is treated as the same process (conservative)."""
    if pid <= 0 or not stamp:
        return False
    if stamp.startswith(STAMP_V2):
        current = precise_stamp(pid)
    else:
        current = legacy_stamp(pid)
    return bool(current) and current != stamp


def pid_reused(pid: int, stamp: str) -> bool:
    """True when the stored stamp proves the pid now belongs to another process. POSIX never
    reuses a pid while a process group with that id exists, so the group that stamp belonged
    to is gone."""
    return stamp_differs(pid, stamp)


def group_alive(pgid: int, stamp: str = "") -> bool:
    """True while any process of the attempt's process group can still run. With a
    stamp, a live leader whose start time differs is a reused pid: not ours.

    ``killpg(pgid, 0)`` does not tell a group whose only members are zombies (a leader that
    exited and that its parent, the runner, has not reaped yet) from a live one: Linux answers
    success, Darwin answers EPERM, the same error as for a live group of another user. Such a
    group runs nothing and writes nothing, so it is gone. Only a kernel read that lists every
    member of the group as a zombie says so; an unreadable state, a leader that is not a
    zombie, or one other member that is not a zombie keeps the group alive (fail-closed: a
    writer check, a checkpoint and the straggler grace rely on it)."""
    if pgid <= 0:
        return False
    if pid_reused(pgid, stamp):
        return False
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass                    # another user's live group, or (Darwin) a group of zombies only
    return not only_zombies(pgid)


SZOMB = 5                       # <sys/proc.h>: p_stat of a zombie
_KINFO_PROC_SIZE = 648          # sizeof(struct kinfo_proc) on 64-bit Darwin
_P_STAT = 36                    # extern_proc: p_un (16), p_vmspace (8), p_sigacts (8), p_flag (4), p_stat
_P_PID = 40                     # ... then 3 bytes of padding and p_pid


@functools.lru_cache(maxsize=1)
def _libc():
    import ctypes
    import ctypes.util
    return ctypes.CDLL(ctypes.util.find_library("c") or "libc.dylib", use_errno=True)


def _darwin_procs(mib3: int, arg: int) -> list[tuple[int, int]] | None:
    """(pid, p_stat) of every kinfo_proc that sysctl kern.proc.<mib3>.<arg> returns; None when
    the read fails or its size is not a whole number of records."""
    import ctypes
    libc = _libc()
    mib = (ctypes.c_int * 4)(1, 14, mib3, arg)       # CTL_KERN, KERN_PROC, KERN_PROC_PID|PGRP, arg
    size = ctypes.c_size_t(0)
    if libc.sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0:
        return None
    size = ctypes.c_size_t(size.value + 8 * _KINFO_PROC_SIZE)   # room for members that join meanwhile
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value % _KINFO_PROC_SIZE:
        return None
    raw = buf.raw[:size.value]
    return [(int.from_bytes(raw[i + _P_PID:i + _P_PID + 4], "little", signed=True), raw[i + _P_STAT])
            for i in range(0, len(raw), _KINFO_PROC_SIZE)]


def _linux_state(pid: str, proc_root: str) -> tuple[str, int] | None:
    """(state, pgrp) from /proc/<pid>/stat; None when the process is gone or the line unreadable."""
    try:
        with open(f"{proc_root}/{pid}/stat") as fh:
            rest = fh.read().rsplit(")", 1)[1].split()
        return rest[0], int(rest[2])
    except (OSError, IndexError, ValueError):
        return None


def only_zombies(pgid: int, proc_root: str = "/proc") -> bool:
    """True only when the kernel lists the group's leader and every other member as a zombie.
    The leader is read first, without listing the group, so a running turn costs one read."""
    try:
        if sys.platform == "darwin":
            leader = _darwin_procs(1, pgid)                   # KERN_PROC_PID
            if not leader or leader[0] != (pgid, SZOMB):
                return False
            members = _darwin_procs(2, pgid)                  # KERN_PROC_PGRP
            return bool(members) and all(state == SZOMB for _, state in members)
        if sys.platform.startswith("linux"):
            leader = _linux_state(str(pgid), proc_root)
            if leader is None or leader != ("Z", pgid):
                return False
            for name in os.listdir(proc_root):
                if not name.isdigit():
                    continue
                row = _linux_state(name, proc_root)
                if row is not None and row[1] == pgid and row[0] != "Z":
                    return False
            return True
    except (OSError, ValueError, AttributeError):
        pass
    return False


def interrupt_group(pgid: int, sig: int = signal.SIGINT) -> None:
    if pgid > 0:
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            pass
