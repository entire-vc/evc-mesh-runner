"""File-locked service supervisor for out-of-process runner side services."""
from __future__ import annotations

import fcntl
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import launch_guard

log = logging.getLogger("mesh_runner")

EXIT_OK, EXIT_CONFIG, EXIT_RUNNING = 0, 2, 3
BACKOFF_FIRST, BACKOFF_CAP = 1.0, 300.0
HEALTHY_AFTER = 60.0           # a process that ran this long restarts at once, not after the backoff it had
STOP_GRACE = 15.0              # SIGTERM to SIGKILL
LOG_ROTATE_BYTES = 10 * 1024 * 1024


def service_dir(state_dir: Path) -> Path:
    path = Path(state_dir) / "services"
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path


class InstanceLock:
    """The one-instance lock of a service: an flock the kernel drops when the holder dies, plus a pid file
    for whoever wants to watch the holder. The lock, not the pid, says whether the service runs: a pid can be
    reused, a dead process holds no flock."""

    def __init__(self, state_dir: Path, name: str):
        self.dir, self.name = service_dir(state_dir), name
        self.fd: int | None = None

    @property
    def pid_file(self) -> Path:
        return self.dir / f"{self.name}.pid"

    def acquire(self) -> bool:
        fd = os.open(self.dir / f"{self.name}.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return False
        self.fd = fd
        return True

    def held_elsewhere(self) -> bool:
        """True while another process holds the lock (a probe: taken and given back at once when free)."""
        if self.fd is not None:
            return False
        if not self.acquire():
            return True
        self.release()
        return False

    def write_pid(self) -> None:
        tmp = self.pid_file.with_name(f"{self.name}.pid.{os.getpid()}.tmp")
        tmp.write_text(json.dumps({"pid": os.getpid(), "started_at": time.time()}))
        os.replace(tmp, self.pid_file)

    def read_pid(self) -> dict:
        try:
            got = json.loads(self.pid_file.read_text())
            return got if isinstance(got, dict) else {}
        except (OSError, ValueError):
            return {}

    def release(self) -> None:
        if self.fd is None:
            return
        try:
            if self.read_pid().get("pid") == os.getpid():
                self.pid_file.unlink(missing_ok=True)
        finally:
            fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
            self.fd = None


def _iso(unix: float | None) -> str | None:
    if unix is None:
        return None
    import datetime as dt
    return dt.datetime.fromtimestamp(unix, dt.timezone.utc).isoformat(timespec="seconds")


class _Service:
    def __init__(self, name: str):
        self.name = name
        self.proc: subprocess.Popen | None = None      # ours
        self.adopted_pid: int | None = None            # alive before us: watched, never stopped
        self.started_at: float | None = None
        self.restarts = 0
        self.last_exit: dict | None = None
        self.next_start = 0.0                           # monotonic
        self.backoff = BACKOFF_FIRST


class Supervisor:
    """Runs every service of ``cfg.service_processes`` as ``mesh-runner service <name>`` in a process session
    of its own, from one thread: a dead one is started again after a backoff (1 s doubling to 300 s, back to
    1 s once a run lasted 60 s), ``stop()`` ends the ones it started (SIGTERM to the session, SIGKILL after
    15 s). A service already running when the supervisor starts (a previous runner crashed and left it, or the
    operator runs it under its own job) is watched, not started again and not stopped: it outlives runner
    restarts by design. ``snapshot()`` is what ``status.json`` shows; nothing here is ever waited on by a tick."""

    def __init__(self, cfg, *, argv=None, poll: float = 1.0, clock=time.monotonic, startup_lock=None):
        self.cfg, self.poll, self.clock = cfg, poll, clock
        self.startup_lock = startup_lock
        self.argv = argv or (lambda name: [sys.executable, "-m", "mesh_runner.cli", "service", name,
                                           "--config", str(cfg.config_path)])
        self.services = {name: _Service(name) for name in getattr(cfg, "service_processes", ())}
        self.lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # -- lifecycle
    def start(self) -> None:
        if not self.services:
            return
        self._thread = threading.Thread(target=self._loop, name="service-supervisor", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self.terminate()
        self.wait()

    def terminate(self) -> None:
        """Stop supervising and ask every process this supervisor started to stop (SIGTERM, no wait): the runner
        does this first in its shutdown, so the services drain while its lanes finish their ticks."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        with self.lock:
            procs = [s.proc for s in self.services.values() if s.proc is not None and s.proc.poll() is None]
        for proc in procs:
            _signal_group(proc.pid, signal.SIGTERM)

    def wait(self) -> None:
        """Wait for the terminated processes, SIGKILL whatever is left after STOP_GRACE, record their exits."""
        with self.lock:
            procs = [(s, s.proc) for s in self.services.values() if s.proc is not None]
        deadline = time.monotonic() + STOP_GRACE
        for svc, proc in procs:
            try:
                proc.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                log.warning("service %s did not stop in %.0fs; killed", svc.name, STOP_GRACE)
                _signal_group(proc.pid, signal.SIGKILL)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
            with self.lock:
                self._exited(svc, proc.returncode, restart=False)

    # -- the loop
    def _loop(self) -> None:
        while not self._stop.is_set():
            for svc in list(self.services.values()):
                try:
                    self._check(svc)
                except Exception as e:                 # one service's trouble must not end the supervision
                    log.warning("service %s: supervisor: %s", svc.name, type(e).__name__)
            self._stop.wait(self.poll)

    def _check(self, svc: _Service) -> None:
        with self.lock:
            if svc.proc is not None:
                rc = svc.proc.poll()
                if rc is None:
                    return
                if rc == EXIT_RUNNING:                 # another instance won the lock: watch that one
                    svc.proc = None
                    self._adopt(svc)
                    return
                self._exited(svc, rc)
                return
            if svc.adopted_pid is not None:
                if InstanceLock(self.cfg.state_dir, svc.name).held_elsewhere():
                    return
                log.warning("service %s: watched process %d is gone", svc.name, svc.adopted_pid)
                svc.adopted_pid = None
                self._exited(svc, None)
                return
            if self.clock() < svc.next_start:
                return
            if InstanceLock(self.cfg.state_dir, svc.name).held_elsewhere():
                self._adopt(svc)
                return
            self._spawn(svc)

    def _adopt(self, svc: _Service) -> None:
        if self._guarded_chat(svc):
            log.warning('service chat: existing process has no admission from this supervisor')
            self._exited(svc, EXIT_CONFIG)
            return
        got = InstanceLock(self.cfg.state_dir, svc.name).read_pid()
        pid = int(got.get("pid") or 0)
        if pid <= 0:
            # The holder can acquire its lock before publishing its pid. Keep checking
            # the lock on the next tick, without spawning or pinning a missing pid.
            return
        svc.adopted_pid = pid
        svc.started_at = float(got.get("started_at") or 0) or None
        log.info("service %s already runs (pid %s): watched, not started", svc.name, got.get("pid", "?"))

    def _guarded_chat(self, svc: _Service) -> bool:
        return svc.name == 'chat' and getattr(self.cfg, 'lane_write_boundary', None) is not None

    def _spawn(self, svc: _Service) -> None:
        path = service_dir(self.cfg.state_dir) / f"{svc.name}.log"
        try:
            if path.exists() and path.stat().st_size > LOG_ROTATE_BYTES:
                path.replace(path.with_suffix(".log.1"))
        except OSError:
            pass
        env = dict(os.environ)
        env.pop(launch_guard.HANDOFF, None)
        # the child imports this very release, whatever the runner was started with
        src = str(Path(__file__).resolve().parents[1])
        env["PYTHONPATH"] = src + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        argv = self.argv(svc.name)
        pass_fds = ()
        if self._guarded_chat(svc):
            fd, env[launch_guard.HANDOFF] = launch_guard.service_handoff(self.cfg, self.startup_lock)
            pass_fds = (fd,)
            # Use only the admitted release source, including for imports before command dispatch.
            entry = "import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module('mesh_runner.cli',run_name='__main__')"
            argv = [sys.executable, '-I', '-S', '-B', '-X', 'pycache_prefix=/dev/null',
                    '-c', entry, src, 'service', svc.name, '--config', str(self.cfg.config_path)]
        with open(path, "ab") as out:
            svc.proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                                        env=env, start_new_session=True, pass_fds=pass_fds)
        svc.started_at = time.time()
        svc.spawned_mono = self.clock()
        log.info("service %s started (pid %d)", svc.name, svc.proc.pid)

    def _exited(self, svc: _Service, rc: int | None, restart: bool = True) -> None:
        """Record an exit (rc None: a watched process, code unknown) and, while supervising, schedule the next
        start. Called with the lock held."""
        ran = self.clock() - getattr(svc, "spawned_mono", self.clock()) if svc.proc is not None else 0.0
        svc.last_exit = {"code": rc if rc is None or rc >= 0 else None,
                         "signal": -rc if rc is not None and rc < 0 else None, "at": _iso(time.time())}
        svc.proc = None
        if not restart:
            return
        if ran >= HEALTHY_AFTER:
            svc.backoff = BACKOFF_FIRST
        svc.next_start = self.clock() + svc.backoff
        svc.restarts += 1
        log.warning("service %s exited (%s); next start in %.0fs", svc.name,
                    f"signal {-rc}" if rc is not None and rc < 0 else f"code {rc}", svc.backoff)
        svc.backoff = min(BACKOFF_CAP, svc.backoff * 2)

    # -- status
    def snapshot(self) -> dict:
        """``{name: {mode, state, pid, started_at, restarts, last_exit, next_start_in}}`` for status.json."""
        out = {}
        with self.lock:
            for name, svc in self.services.items():
                if svc.proc is not None:
                    state, pid = "running", svc.proc.pid
                elif svc.adopted_pid is not None:
                    state, pid = "watched", svc.adopted_pid
                else:
                    state, pid = ("stopped" if self._stop.is_set() else "waiting"), None
                out[name] = {"mode": "process", "state": state, "pid": pid,
                             "started_at": _iso(svc.started_at) if pid else None, "restarts": svc.restarts,
                             "last_exit": svc.last_exit,
                             "next_start_in": (round(max(0.0, svc.next_start - self.clock()), 1)
                                               if state == "waiting" else None)}
        return out


def _signal_group(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)                    # the service's own session: its reader or harness children too
    except (ProcessLookupError, PermissionError):
        pass
