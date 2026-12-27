"""A lane's sign of life while its tick is still running.

A lane's row in status.json used to be computed only when its whole tick returned, so its
``tick_at`` aged with the tick. A lane whose tick checkpoints and restores many worktrees, or
starts several sessions in a row, published a row ten or fifteen minutes old although it was
working all along, and every reader that requires a fresh row took it for an unknown state.

The lane thread binds a callback for the duration of its tick (``bind``/``unbind``). Long
operations call ``beat()`` between their units of work: a git command, a repository, an
attempt, a slice of a subprocess or lock wait. The callback recomputes and republishes the
lane's row at most once per ``interval`` seconds. ``step(name)`` also marks a phase boundary of
the tick, so a slow tick can name the phases that took its time. While holding checkpoint IO a
beat only updates an in-memory marker, which the status writer uses to refresh the cached row.

Everything here is per thread. A beat on any other thread (cleanup workers, gate workers, the
status writer) is a no-op: the callback reads the lane's own database connection, which belongs
to the lane's thread. A beat never raises: a failing callback is logged and the work it reports
on goes on.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import logging
import os
import selectors
import signal
import subprocess
import threading
import time
from typing import Callable

log = logging.getLogger("mesh_runner")

_local = threading.local()
_clock = time.monotonic          # replaced in tests
_wait_clock = time.monotonic     # real waits keep real deadlines, whatever a test does to the clock
SLICE_SECONDS = 10.0             # longest single wait of a sliced subprocess wait between two beats


@dataclass
class CheckpointBeat:
    """A lane writes one in-memory heartbeat that the status writer can read."""
    started: float
    latest: tuple[float, str] | None = None


@contextmanager
def defer_publication():
    """While holding checkpoint-io, record progress without calling the lane's status reader."""
    previous = getattr(_local, "defer_publication", False)
    _local.defer_publication = True
    try:
        yield
    finally:
        _local.defer_publication = previous


def bind(callback: Callable[[], None] | None, interval: float, *, eager: bool = False,
         checkpoint_beat: CheckpointBeat | None = None) -> None:
    """Start a tick on this thread. The callback republishes the lane's row. An eager tick
    with no row of its own calls it on ``ready()`` instead of waiting for ``interval``."""
    _local.callback = callback
    _local.checkpoint_beat = checkpoint_beat
    _local.interval = max(0.0, float(interval))
    _local.last = _local.started = _local.step_at = _clock()
    _local.step = "start"
    _local.steps = {}
    _local.busy = False
    _local.eager = bool(eager)


def ready() -> None:
    """The lane has read what its row needs (its Mesh identity, which carries the cap). A tick
    bound ``eager`` publishes the row now: the first beat would come only ``interval`` seconds
    after the bind, and until then every reader of a just-started runner finds the lane without
    cap, pause state and attempts, an unknown state. Once per bind; a no-op otherwise."""
    if not bound() or not getattr(_local, "eager", False):
        return
    _local.eager = False
    _local.last = float("-inf")
    beat()


def unbind() -> dict[str, float]:
    """End this thread's tick: the seconds spent in each named step (empty when none was bound)."""
    if getattr(_local, "steps", None) is None:
        return {}
    _close_step()
    steps = dict(_local.steps)
    _local.callback = _local.checkpoint_beat = _local.steps = None
    return steps


def bound() -> bool:
    return getattr(_local, "steps", None) is not None


def current_step() -> str:
    return getattr(_local, "step", "") if bound() else ""


def _close_step() -> None:
    now = _clock()
    _local.steps[_local.step] = _local.steps.get(_local.step, 0.0) + (now - _local.step_at)
    _local.step_at = now


def step(name: str) -> None:
    """Mark the start of the tick phase ``name`` and beat."""
    if not bound():
        return
    _close_step()
    _local.step = name
    beat()


def beat() -> None:
    """Republish the lane's row if ``interval`` seconds passed since the last publication."""
    callback = getattr(_local, "callback", None)
    if callback is None or _local.busy:
        return
    now = _clock()
    if now - _local.last < _local.interval:
        return
    if getattr(_local, "defer_publication", False):
        marker = _local.checkpoint_beat
        if marker is not None:
            marker.latest = (time.time(), _local.step)
            _local.last = now
        return
    _local.last = now           # before the call: a failing callback is not retried in a loop
    _local.busy = True          # the callback's own reads never beat into themselves
    try:
        callback()
    except Exception as e:      # a sign of life must never break the work it reports on
        log.warning("progress beat failed: %s: %s", type(e).__name__, str(e)[:200])
    finally:
        _local.busy = False


def slices(total: float, size: float | None = None):
    """Wait budgets of at most ``size`` (SLICE_SECONDS) seconds that add up to ``total``; beats between them.
    A wait split this way keeps its total deadline and lets a bound lane publish meanwhile."""
    deadline = _wait_clock() + total
    while True:
        remaining = deadline - _wait_clock()
        if remaining <= 0:
            return
        yield min(SLICE_SECONDS if size is None else size, remaining)
        if _wait_clock() < deadline:
            beat()


def communicate(proc: subprocess.Popen, input=None, timeout: float | None = None):
    """Pump POSIX pipes without blocking, with one deadline for I/O and child exit.

    Repeating Popen.communicate(None) after a partial write stops monitoring stdin. A blocking
    pipe write can also strand the caller after readiness was reported. Own the input offset
    and put all the pipes in nonblocking mode so the next deadline check is always reachable.
    The caller owns cleanup if the operation fails.
    """
    if timeout is None:
        return proc.communicate(input)
    deadline = _wait_clock() + timeout
    chunks = {stream: bytearray() for stream in (proc.stdout, proc.stderr) if stream is not None}
    if isinstance(input, str) and proc.stdin is not None and proc.text_mode:
        input = input.encode(proc.stdin.encoding, proc.stdin.errors)
    pending = memoryview(b"" if input is None else input)
    with selectors.PollSelector() as selector:
        for stream in chunks:
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ)
        if proc.stdin is not None:
            if pending:
                os.set_blocking(proc.stdin.fileno(), False)
                selector.register(proc.stdin, selectors.EVENT_WRITE)
            else:
                proc.stdin.close()
        for budget in slices(deadline - _wait_clock()):
            if not selector.get_map():
                break
            for key, event in selector.select(budget):
                stream = key.fileobj
                try:
                    if event & selectors.EVENT_WRITE:
                        try:
                            pending = pending[os.write(key.fd, pending[:65536]):]
                        except BrokenPipeError:
                            pending = pending[:0]
                        if pending:
                            continue
                    else:
                        data = os.read(key.fd, 65536)
                        if data:
                            chunks[stream].extend(data)
                            continue
                except BlockingIOError:
                    continue
                selector.unregister(stream)
                stream.close()
        if selector.get_map():
            raise subprocess.TimeoutExpired(proc.args, timeout)

    for budget in slices(deadline - _wait_clock()):
        try:
            proc.wait(timeout=budget)
            break
        except subprocess.TimeoutExpired:
            pass
    else:
        raise subprocess.TimeoutExpired(proc.args, timeout)

    def output(stream):
        if stream is None:
            return None
        data = bytes(chunks[stream])
        if not proc.text_mode:
            return data
        return data.decode(stream.encoding, stream.errors).replace("\r\n", "\n").replace("\r", "\n")

    return output(proc.stdout), output(proc.stderr)


def kill_process(proc: subprocess.Popen, *, group: bool) -> bool:
    """Signal the child (or its new session's process group) and give it a bounded reap window."""
    try:
        if group:
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=0.25)
    except subprocess.TimeoutExpired:
        return False
    return True


def close_pipes(proc: subprocess.Popen) -> None:
    """Close only the pipe ends opened by Popen, with no drain or implicit wait."""
    for stream in (proc.stdin, proc.stdout, proc.stderr):
        if stream is not None:
            stream.close()


def run(argv, *, timeout: float, input=None, **kwargs) -> subprocess.CompletedProcess:
    """``subprocess.run(argv, capture_output=True, timeout=timeout, input=input, **kwargs)`` with the
    wait cut into slices, so a lane whose tick runs a slow command keeps publishing its row. On timeout,
    signal the child and bound the reap separately before raising ``TimeoutExpired``."""
    beat()
    if input is not None:
        kwargs["stdin"] = subprocess.PIPE
    deadline = _wait_clock() + timeout
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)
    try:
        out, err = communicate(proc, input, deadline - _wait_clock())
    except BaseException:
        kill_process(proc, group=kwargs.get("start_new_session", False))
        raise
    finally:
        close_pipes(proc)
    return subprocess.CompletedProcess(argv, proc.returncode, out, err)
