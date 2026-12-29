"""Interactive launch mode: every turn goes into a live interactive harness session.

Both modes run on the same subscription windows: a headless turn (``claude -p``,
``codex exec``) logged in with a subscription draws on the account's 5-hour and weekly
windows like an interactive one, without overage. Interactive is the default. In
the interactive mode the runner keeps the model it always had: one native session per
task, resumed by id, several tasks of an agent in parallel. Only the process changes:

- the harness runs as its interactive program in a tmux window, one window per
  attempt, in a tmux session per agent (``mr-<agent>``);
- the turn's process is a small driver (``tui_driver.py``): it finds or starts the
  window, pastes the prompt, waits for the harness's end-of-turn hook (Claude Code
  ``Stop``, Codex ``notify``), writes the turn's events to the turn log in the same
  format the headless adapters produce, and exits;
- the window outlives the turn, so the next turn of the task goes into a warm session.
  ``reap`` closes windows whose attempt is gone, idle too long, or waiting long.

The headless mode is a full launch mode of its own: a per-agent ``launch_mode`` chooses it.
It needs no terminal, and its stream carries the provider's ``rate_limit_event``: the account
switch reads the limit from that typed verdict, not from a screen.
"""
from __future__ import annotations

import fcntl
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING

from .adapters.base import Adapter, Launch, LaunchProbeDenied, TurnResult
from .host_admission import AdmissionTimeout, start_lock
from .platform_boundary import PlatformBoundary, default_platform

if TYPE_CHECKING:
    from .lane_write_policy import LaneWritePolicy

log = logging.getLogger("mesh_runner")

LAUNCH_MODES = ("interactive", "headless")
SESSION_PREFIX = "mr-"
DRIVER = Path(__file__).with_name("tui_driver.py")
HOOK = Path(__file__).with_name("tui_hook.py")
# PreToolUse hook of a Claude session whose working copies moved (see path_guard). The runner names the
# window's map file in this variable of the driver's environment; the driver then installs the hook.
GUARD = Path(__file__).with_name("path_guard.py")
PATH_GUARD_ENV = "_MESH_RUNNER_PATH_GUARD"
REAP_EVERY_SECONDS = 60
CHAT_PREFIX = "chat-"                  # windows of chat sessions (see chat_delivery.window_key)
# the driver's record of a window start that found no room on the host (the cap or the memory floor):
# ``state`` waiting (the first refusal), room (the window started after waiting) or timeout (it gave up;
# nothing was started or pasted). Readers of the driver output that do not know it skip it.
HOST_WAIT_EVENT = "mesh_runner.host_wait"
# how long a turn's prompt waits for the session's running background agents (see tui_driver)
BACKGROUND_WAIT_MINUTES = 45.0
# waits a warm session is not kept for: someone else's decision, a human, a timer
DEFAULT_CLOSE_ON_WAIT_KINDS = ("decision", "blocking", "human", "gate")


def session_name(agent: str) -> str:
    return SESSION_PREFIX + re.sub(r"[^A-Za-z0-9_-]", "_", agent)


def state_root(state_dir: Path) -> Path:
    return Path(state_dir) / "interactive"


def agent_dir(state_dir: Path, agent: str) -> Path:
    return state_root(state_dir) / re.sub(r"[^A-Za-z0-9_-]", "_", agent)


# ---------------------------------------------------------------------- window metadata
def meta_path(directory: Path, key: str) -> Path:
    return directory / f"{key}.json"


def read_own_meta(directory: Path, key: str) -> dict | None:
    """A readable record under this runner's state root proves window ownership."""
    try:
        data = json.loads(meta_path(directory, key).read_text())
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def read_meta(directory: Path, key: str) -> dict:
    return read_own_meta(directory, key) or {}


def write_meta(directory: Path, key: str, meta: dict) -> None:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = meta_path(directory, key).with_suffix(".json.tmp")
    tmp.write_text(json.dumps(meta))
    tmp.replace(meta_path(directory, key))


def delivery_path(directory: Path, key: str) -> Path:
    return directory / f"{key}.delivery.json"


def read_delivery(directory: Path, key: str) -> dict:
    data = json.loads(delivery_path(directory, key).read_text())
    if not isinstance(data, dict):
        raise ValueError("invalid interactive delivery journal")
    return data


def delivery_unresolved(directory: Path, key: str) -> bool:
    try:
        return read_delivery(directory, key).get("phase") == "send-intent"
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        return True


def native_work(tmux: Tmux, session: str, directory: Path, key: str, meta: dict) -> bool:
    """Claude may keep running work after the driver releases its busy claim."""
    if meta.get("harness") != "claude":
        return False
    from .adapters.interactive_dialect import CLAUDE_DIALECT, background_agents, is_busy

    try:
        with (directory / f"{key}.events.jsonl").open("rb") as events:
            size = os.fstat(events.fileno()).st_size
            events.seek(max(0, size - 64 * 1024))
            lines = events.read(min(size, 64 * 1024)).splitlines()
        if lines:
            event = json.loads(lines[-1])
            if not isinstance(event, dict) or event.get("hook_event_name") == "UserPromptSubmit":
                return True
            if CLAUDE_DIALECT.running_background_tasks(event, lambda _: False):
                return True
    except FileNotFoundError:
        pass
    except (OSError, ValueError):
        return True
    # Older hooks don't report background tasks. The live UI can also show autonomous work.
    pane = tmux.run("capture-pane", "-p", "-t", f"={session}:={key}", timeout=1)
    return pane.returncode != 0 or bool(background_agents(pane.stdout)) or is_busy(pane.stdout)


def _full_fsync(fd: int, *, platform: PlatformBoundary | None = None) -> None:
    """Flush file or directory data and metadata to stable storage; use F_FULLFSYNC on macOS when supported."""
    (platform or default_platform(sys.platform)).full_fsync(fd, fcntl_mod=fcntl, os_mod=os)


def write_delivery(directory: Path, key: str, data: dict) -> None:
    """Durable before native send: a later phase can never roll back to 'unsent'."""
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = delivery_path(directory, key)
    tmp = path.with_suffix(f".tmp-{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump(data, fh)
        fh.flush()
        _full_fsync(fh.fileno())
    os.replace(tmp, path)
    fd = os.open(directory, os.O_RDONLY)
    try:
        _full_fsync(fd)
    finally:
        os.close(fd)


def forget(directory: Path, key: str) -> None:
    """Drop everything the runner kept for one window."""
    for suffix in (".json", ".events.jsonl", ".settings.json", ".env", ".prompt", ".progress.json", ".moves.json"):
        (directory / f"{key}{suffix}").unlink(missing_ok=True)


# ---------------------------------------------------------------------- turn progress
# The driver is the only process that sees an interactive turn: its own turn log stays empty
# until the turn ends, so the log's size says nothing about a live turn. It reports where the
# turn stands in <key>.progress.json (same directory as the window metadata), rewritten at
# least every few seconds while it polls. Phases, in order:
#   launcher  the driver runs; the harness window is not ready yet
#   ready     the harness is up and takes input; our prompt is not accepted yet
#   sent      the harness accepted the prompt; it has written nothing in reply yet
#   output    the harness wrote a reply: first output seen (progress follows)
#   done      the driver finished the turn (or gave up)
PHASES = ("launcher", "ready", "sent", "output", "done")


def progress_path(directory: Path, key: str) -> Path:
    return directory / f"{key}.progress.json"


def read_progress(directory: Path, key: str) -> dict:
    try:
        data = json.loads(progress_path(directory, key).read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def write_progress(directory: Path, key: str, progress: dict) -> None:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = progress_path(directory, key).with_suffix(".json.tmp")
    tmp.write_text(json.dumps(progress))
    tmp.replace(progress_path(directory, key))


def pid_alive(pid: int) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


# ---------------------------------------------------------------------- tmux
class Tmux:
    def __init__(self, binary: str | list[str] = "tmux", *, socket_path: Path | None = None):
        self.cmd = list(binary) if isinstance(binary, (list, tuple)) else [binary]
        if socket_path is not None:
            self.cmd += ["-S", str(socket_path), "-f", "/dev/null"]

    def run(self, *args: str, timeout: float = 15) -> subprocess.CompletedProcess:
        try:
            return subprocess.run([*self.cmd, *args], capture_output=True, text=True, timeout=timeout,
                                  stdin=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError) as e:
            return subprocess.CompletedProcess([*self.cmd, *args], 1, "", f"{type(e).__name__}: {e}")

    def windows(self, session: str) -> dict[str, bool]:
        """window name -> pane alive, for one session ({} when the session is absent)."""
        res = self.run("list-windows", "-t", f"={session}:", "-F", "#{window_name}\t#{pane_dead}")
        if res.returncode != 0:
            return {}
        out = {}
        for line in res.stdout.splitlines():
            name, _, dead = line.partition("\t")
            if name:
                out[name] = dead.strip() != "1"
        return out

    def all_windows(self) -> list[tuple[str, str]]:
        """(session, window) of every runner window on this server."""
        res = self.run("list-windows", "-a", "-F", "#{session_name}\t#{window_name}")
        if res.returncode != 0:
            return []
        out = []
        for line in res.stdout.splitlines():
            s, _, w = line.partition("\t")
            if s.startswith(SESSION_PREFIX) and w:
                out.append((s, w))
        return out

    def panes_strict(self) -> dict[tuple[str, str], bool] | None:
        """(session, window) -> pane alive of every runner window; None when tmux could not be read
        (as in ``windows_strict``: an unreadable list is not an empty one)."""
        res = self.run("list-windows", "-a", "-F", "#{session_name}\t#{window_name}\t#{pane_dead}")
        if res.returncode != 0:
            gone = "no server running" in res.stderr or (
                "error connecting to" in res.stderr and "No such file or directory" in res.stderr)
            return {} if gone else None
        out = {}
        for line in res.stdout.splitlines():
            s, w, dead = (line.split("\t") + ["", ""])[:3]
            if s.startswith(SESSION_PREFIX) and w:
                out[(s, w)] = dead.strip() != "1"
        return out

    def windows_strict(self) -> list[tuple[str, str]] | None:
        """``all_windows`` that tells a failed listing (None) from an empty one: tmux answered, or says there is
        no server (so no windows). A failed ``list-windows`` must not read as "no window is alive"."""
        res = self.run("list-windows", "-a", "-F", "#{session_name}\t#{window_name}")
        if res.returncode != 0:
            # only "there is no server" is an empty list; a socket that exists but cannot be used (permission,
            # refused) is an unreadable one
            gone = "no server running" in res.stderr or (
                "error connecting to" in res.stderr and "No such file or directory" in res.stderr)
            return [] if gone else None
        return [(s, w) for line in res.stdout.splitlines()
                for s, _, w in [line.partition("\t")] if s.startswith(SESSION_PREFIX) and w]

    def kill_window(self, session: str, window: str) -> bool:
        return self.run("kill-window", "-t", f"={session}:={window}").returncode == 0


def native_tail(argv: list[str]) -> list[str]:
    """The native harness argv a driver command carries after its ``--`` (what runs in tmux)."""
    try:
        return argv[argv.index("--") + 1:]
    except ValueError:
        raise ValueError("driver argv has no native tail") from None


# ---------------------------------------------------------------------- adapter
class InteractiveAdapter(Adapter):
    """Wraps a headless adapter: same session ids and turn-log format, but the turn's
    process is the driver and the harness runs interactively."""

    def __init__(self, base: Adapter, agent: str, state_dir: Path, tmux: str = "tmux",
                 max_sessions: int = 20, python: str | None = None,
                 background_wait_minutes: float = BACKGROUND_WAIT_MINUTES,
                 memory_floor: tuple[float, float] = (0.0, 0.0), *,
                 memory_evict_at: tuple[float, float] = (0.0, 0.0),
                 write_policy: LaneWritePolicy | None = None, tmux_socket: Path | None = None,
                 fresh_pane: bool = False):
        super().__init__(base.binary, base.extra_args)
        if (write_policy is None) != (tmux_socket is None):
            raise ValueError("the interactive write policy requires its own tmux socket")
        if fresh_pane and write_policy is None:
            raise ValueError("a fresh admission pane requires a verified write policy")
        self.base = base
        self.name = base.name
        self.agent = agent
        self.dir = agent_dir(state_dir, agent)
        self.tmux = shutil.which(tmux) or tmux
        self.max_sessions = max_sessions
        self.python = python or sys.executable
        self.background_wait_minutes = background_wait_minutes
        self.memory_floor = memory_floor
        self.memory_evict_at = memory_evict_at
        self.write_policy = write_policy
        self.tmux_socket = tmux_socket
        self.fresh_pane = fresh_pane

    # the runner routes a Codex lane to another profile by setting `profile` on its adapter:
    # it must reach the wrapped adapter, which builds the command line and names the model
    @property
    def profile(self) -> str:
        return getattr(self.base, "profile", "")

    @profile.setter
    def profile(self, value: str) -> None:
        if hasattr(self.base, "profile"):
            self.base.profile = value

    def __getattr__(self, name):
        # attributes the runner keeps on an adapter (e.g. _base_profile) live on the wrapped one
        if name.startswith("__") or name == "base":
            raise AttributeError(name)
        return getattr(self.base, name)

    def __setattr__(self, name, value):
        if name == "_base_profile":
            setattr(self.base, name, value)
        else:
            super().__setattr__(name, value)

    @property
    def session_id_known_upfront(self) -> bool:
        return self.base.session_id_known_upfront

    def _argv(self, session_id: str, cwd: Path, add_dirs: list[Path], resume: bool) -> list[str]:
        harness = self.base.interactive_argv(session_id, cwd, add_dirs, resume)
        return [self.python, str(DRIVER), "--harness", self.name, "--agent", self.agent,
                "--state", str(self.dir), "--tmux", self.tmux, "--max-sessions", str(self.max_sessions),
                "--cwd", str(cwd), "--session", session_id or "", "--mode", "resume" if resume else "start",
                "--background-wait-minutes", "%g" % self.background_wait_minutes,
                *(("--memory-hold-free-pct", "%g" % self.memory_floor[0],
                   "--memory-hold-swap-mb", "%g" % self.memory_floor[1]) if self.memory_floor[0] > 0 else ()),
                *(("--memory-evict-free-pct", "%g" % self.memory_evict_at[0],
                   "--memory-evict-swap-mb", "%g" % self.memory_evict_at[1]) if any(self.memory_evict_at) else ()),
                *(("--lane-write-profile", self.write_policy.profile, "--lane-write-witness",
                   str(self.write_policy.witness), "--tmux-socket", str(self.tmux_socket))
                  if self.write_policy is not None else ()),
                *(("--fresh-pane", "1") if self.fresh_pane else ()),
                "--", *harness]

    def start_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv(session_id, cwd, add_dirs, False)

    def resume_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv(session_id, cwd, add_dirs, True)

    @staticmethod
    def _split(argv: list[str]) -> tuple[list[str], list[str]]:
        i = argv.index("--")
        return argv[:i + 1], argv[i + 1:]

    def with_model(self, argv: list[str], model: str) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_model(tail, model)

    def with_read_only(self, argv: list[str]) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_read_only(tail)

    def with_slot_confined(self, argv: list[str]) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_slot_confined(tail)

    def with_effort(self, argv: list[str], effort: str) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_effort(tail, effort)

    def without_local_memory(self, env: dict) -> dict:
        return self.base.without_local_memory(env)

    def with_instructions(self, argv: list[str], text: str) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_instructions(tail, text)

    def with_mcp(self, argv: list[str], name: str, command: list[str], env: dict, *,
                 launch_env: dict | None = None) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_mcp(tail, name, command, env, launch_env=launch_env)

    def with_runner_env(self, argv: list[str], env: dict) -> list[str]:
        head, tail = self._split(argv)
        return head + self.base.with_runner_env(tail, env)

    def prepare_resume(self, session_id: str, cwd: Path, env: dict) -> str:
        return self.base.prepare_resume(session_id, cwd, env)

    def session_known(self, session_id: str, cwd: Path, env: dict) -> bool:
        return self.base.session_known(session_id, cwd, env)

    def session_verified(self, session_id: str, cwd: Path, env: dict) -> bool:
        return self.base.session_verified(session_id, cwd, env)

    def parse(self, log_path: Path) -> TurnResult:
        return self.base.parse(log_path)

    def parse_turn(self, log_path: Path, env: dict, started_at: str = "") -> TurnResult:
        return self.base.parse_turn(log_path, env, started_at)

    def spawn(self, launch: Launch, log_path: Path):
        if launch.write_policy is not None:
            raise LaunchProbeDenied("interactive_lane_write_policy_requires_adapter")
        # the attempt id names the window: the turn log is <attempt>.turn<n>.<harness>.jsonl
        key = log_path.name.split(".")[0]
        head, tail = self._split(launch.argv)
        argv = head[:-1] + ["--key", key, "--"] + tail
        return super().spawn(Launch(argv, launch.cwd, launch.env, launch.prompt, launch.on_created,
                                    isolate_driver=self.write_policy is not None,
                                    before_input=launch.before_input), log_path)


def with_host_reserve(argv: list[str], reserve: int, work_class: str = "standard") -> list[str]:
    """Keep admission options on the driver side of the separator, outside the harness command."""
    if not reserve:
        return argv
    i = argv.index("--")
    return argv[:i] + ["--fast-reserve", str(reserve), "--work-class", work_class] + argv[i:]


def wrap(base: Adapter, agent: str, mode: str, state_dir: Path, tmux: str, max_sessions: int,
         background_wait_minutes: float = BACKGROUND_WAIT_MINUTES,
         memory_floor: tuple[float, float] = (0.0, 0.0), *,
         memory_evict_at: tuple[float, float] = (0.0, 0.0),
         write_policy: LaneWritePolicy | None = None, tmux_socket: Path | None = None,
         fresh_pane: bool = False) -> Adapter:
    if mode == "headless" or not hasattr(base, "interactive_argv"):
        return base
    return InteractiveAdapter(base, agent, state_dir, tmux, max_sessions,
                              background_wait_minutes=background_wait_minutes, memory_floor=memory_floor,
                              memory_evict_at=memory_evict_at,
                              write_policy=write_policy, tmux_socket=tmux_socket, fresh_pane=fresh_pane)


# ---------------------------------------------------------------------- reaper
def closes_on_wait(wait: dict, kinds: tuple[str, ...]) -> bool:
    kind = wait.get("kind")
    # Mesh stores a CI pipeline wait as "pipeline".
    return kind in kinds or (kind == "pipeline" and "ci" in kinds)


def _wait_is_long(wait: dict, now: float, idle_seconds: float, kinds: tuple[str, ...]) -> bool:
    kind = str(wait.get("kind") or "")
    if closes_on_wait(wait, kinds):
        return True
    if kind == "time":
        until = wait.get("until") or ""
        try:
            from datetime import datetime
            at = datetime.fromisoformat(str(until).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return True
        return at - now > idle_seconds
    return False


def _attempt_wait(attempt) -> dict:
    wait = attempt.wait if attempt is not None else None
    if isinstance(wait, str):
        try:
            wait = json.loads(wait)
        except ValueError:
            return {}
    return wait if isinstance(wait, dict) else {}


def _can_close(directory: Path, window: str, meta: dict | None, attempt) -> bool:
    return (meta is not None and not window.startswith(CHAT_PREFIX)
            and not pid_alive(int(meta.get("busy_pid") or 0))
            and "interactive_prompt_intent" not in _attempt_wait(attempt)
            and not delivery_unresolved(directory, window))


def _close_owned(tmux: Tmux, session: str, directory: Path, window: str, reason: str, meta: dict, *,
                 alive: bool = True, report=log.info) -> bool:
    if alive and native_work(tmux, session, directory, window, meta):
        return False
    if not tmux.kill_window(session, window):
        return False
    forget(directory, window)
    report("interactive session closed agent=%s window=%s reason=%s",
           session.removeprefix(SESSION_PREFIX), window[:8], reason)
    return True


def close_waiting(tmux: Tmux, store, state_dir: Path, agent: str, window: str,
                  kinds: tuple[str, ...]) -> None:
    """Close a configured wait at settlement, retaining its native ID in the attempt store."""
    directory = agent_dir(state_dir, agent)
    try:
        with start_lock(state_root(state_dir), give_up=lambda: True):
            a = store.get(window)
            wait = _attempt_wait(a)
            if a is None or a.state != "waiting" or not closes_on_wait(wait, kinds):
                return
            meta = read_own_meta(directory, window)
            if _can_close(directory, window, meta, a):
                _close_owned(tmux, session_name(agent), directory, window, f"long wait ({wait['kind']})", meta)
    except AdmissionTimeout:
        # The next lane reap handles a configured wait once the lock is free.
        return


def reap_orphans(tmux: Tmux, store, state_dir: Path, agents) -> None:
    """Close owned windows of lanes absent from the current host inventory."""
    root = state_root(state_dir)
    if not root.is_dir():
        return
    configured = {session_name(agent) for agent in agents}
    try:
        # A driver holding the start lock can retry startup. Leave the host tick free to publish status.
        with start_lock(root, give_up=lambda: True):
            for (session, window), alive in (tmux.panes_strict() or {}).items():
                if session in configured or window.startswith(CHAT_PREFIX):
                    continue
                directory = root / session.removeprefix(SESSION_PREFIX)
                meta = read_own_meta(directory, window)
                if meta is not None and _can_close(directory, window, meta, store.get(window)):
                    _close_owned(tmux, session, directory, window, "orphaned_lane", meta, alive=alive)
    except AdmissionTimeout:
        return


def reclaim_memory(tmux: Tmux, registry_path: Path, state_dir: Path, reading, read, under_pressure, *,
                   own_key: str = "", locked: bool = False, report=log.info):
    """Close sleeping cards in ascending last_end order and read memory after each close.

    The start lock serializes eviction with driver claims and window creation. The
    attempt store is only read here, so a warm eviction leaves the native session resumable.
    Return None if the lock is occupied and the caller must retry on its next check.
    """
    from .store import ACTIVE, Store

    root = state_root(state_dir)
    if not root.is_dir() or not registry_path.is_file():
        return reading
    try:
        # A fresh connection sees committed prompt intents from every lane.
        with (nullcontext() if locked else start_lock(root, give_up=lambda: True),
              closing(Store(registry_path, initialize=False, readonly=True)) as registry):
            if not locked:
                # A driver may have relieved the pressure since the first sample.
                try:
                    sample = read()
                except Exception:
                    return reading
                if all(value is None for value in sample):
                    return reading
                reading = sample
                if not under_pressure(reading):
                    return reading
            idle = []
            for session, window in tmux.windows_strict() or ():
                if window == own_key or window.startswith(CHAT_PREFIX):
                    continue
                directory = root / session.removeprefix(SESSION_PREFIX)
                meta = read_own_meta(directory, window)
                if meta is not None:
                    idle.append((float(meta.get("last_end") or 0), session, window, directory, meta))
            for _, session, window, directory, meta in sorted(idle):
                # The controller may have reserved a new attempt while the driver waits for the start lock.
                a = registry.get(window)
                if a is not None and a.state in ACTIVE:
                    continue
                if not _can_close(directory, window, meta, a):
                    continue
                if not _close_owned(tmux, session, directory, window, "memory_pressure", meta, report=report):
                    continue
                try:
                    sample = read()
                except Exception:
                    break
                if all(value is None for value in sample):
                    break
                reading = sample
                if not under_pressure(reading):
                    break
    except AdmissionTimeout:
        return None
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError) as e:
        log.warning("interactive memory reclaim: %s", e)
    return reading


def reap(tmux: Tmux, store, state_dir: Path, agent: str, idle_minutes: float,
         open_states: tuple[str, ...], active_states: tuple[str, ...], now: float | None = None, *,
         close_on_wait_kinds: tuple[str, ...] = DEFAULT_CLOSE_ON_WAIT_KINDS) -> list[tuple[str, str]]:
    if not agent_dir(state_dir, agent).is_dir():
        return []
    try:
        with start_lock(state_root(state_dir), give_up=lambda: True):
            return _reap_lane(tmux, store, state_dir, agent, idle_minutes, open_states, active_states, now,
                              close_on_wait_kinds)
    except AdmissionTimeout:
        return []


def _reap_lane(tmux, store, state_dir, agent, idle_minutes, open_states, active_states, now, close_on_wait_kinds):
    """Close the agent's windows nobody will use warm: the attempt is gone or closed,
    the window sat idle longer than ``idle_minutes``, or the attempt waits on something
    slow (a person, a decision, a timer beyond the idle limit). A window whose driver is
    delivering a turn, or whose attempt is about to run, is never closed."""
    now = time.time() if now is None else now
    directory = agent_dir(state_dir, agent)
    session = session_name(agent)
    idle_seconds = idle_minutes * 60
    closed = []
    panes = tmux.panes_strict()
    if panes is None:
        return closed
    live = {window for owner, window in panes if owner == session}
    for (owner, window), alive in panes.items():
        if owner != session:
            continue
        if window.startswith(CHAT_PREFIX):              # a chat's window: the chat pool ends it, not a card
            continue
        meta = read_own_meta(directory, window)
        if meta is None:
            continue
        a = store.get(window)
        if not _can_close(directory, window, meta, a):
            continue
        if not alive:
            reason = "session exited"
        elif a is None or a.state not in open_states:
            reason = "attempt closed"
        elif a.state in active_states:
            continue
        else:
            last = float(meta.get("last_end") or meta.get("started") or 0)
            wait = _attempt_wait(a)
            if now - last > idle_seconds:
                reason = f"idle {int((now - last) // 60)} min"
            elif a.state == "waiting" and _wait_is_long(wait, now, idle_seconds, close_on_wait_kinds):
                reason = f"long wait ({wait.get('kind', '?')})"
            else:
                continue
        if _close_owned(tmux, session, directory, window, reason, meta, alive=alive):
            live.discard(window)
            closed.append((window, reason))
    # metadata of windows that no longer exist (a killed tmux server, a reboot)
    if directory.is_dir():
        for f in directory.glob("*.json"):
            key = f.name[:-len(".json")]
            if "." in key or key.startswith(CHAT_PREFIX):   # settings files; a chat keeps its session id to resume
                continue
            if key not in live and _can_close(directory, key, read_own_meta(directory, key), store.get(key)):
                forget(directory, key)
        for f in directory.glob("*.progress.json"):          # a driver that died without cleaning up
            key = f.name[:-len(".progress.json")]
            if key not in live and not pid_alive(int(read_progress(directory, key).get("pid") or 0)):
                f.unlink(missing_ok=True)
    return closed
