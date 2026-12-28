"""tmux for the tests that drive a real terminal on a private server.

Without tmux these tests are skipped, so a machine without it still runs the rest of the suite.
With MESH_RUNNER_REQUIRE_TMUX=1 (CI sets it) a missing tmux fails every such test instead, so the
interactive driver tests cannot pass as silent skips.

Use `needs_tmux` on a TestCase class or a test method, or `check_tmux(self)` in setUp. The check
runs when the test runs, not at import, so the requirement follows the environment of that run.
"""
import functools
import inspect
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REQUIRE_ENV = "MESH_RUNNER_REQUIRE_TMUX"
SKIP_REASON = "tmux not installed"
TMUX = shutil.which("tmux")


def tmux_required(environ=None):
    value = (os.environ if environ is None else environ).get(REQUIRE_ENV, "")
    return value.strip() not in ("", "0")


def check_tmux(testcase):
    """The tmux binary; otherwise skip the test, or fail it when tmux is required."""
    if TMUX:
        return TMUX
    if tmux_required():
        testcase.fail(f"{SKIP_REASON} but {REQUIRE_ENV}=1: install tmux before the suite runs")
    testcase.skipTest(SKIP_REASON)


class PrivateTmux:
    """Keep cleanup outside the test process so a timeout or SIGKILL cannot strand a server."""
    def __init__(self, case):
        # A long TMPDIR can exceed sockaddr_un on macOS.
        self.tmp = tempfile.TemporaryDirectory(dir="/tmp")
        case.addCleanup(self.tmp.cleanup)
        self.socket = Path(self.tmp.name) / "tmux.sock"
        self.guard = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), str(os.getpid()), TMUX, str(self.socket)],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, start_new_session=True)
        case.addCleanup(self.close)

    def close(self):
        if not self.guard.stdin.closed:
            self.guard.stdin.close()
            if self.guard.wait(timeout=10):
                raise RuntimeError("private tmux cleanup failed")

    def track(self, pid, *, group=True):
        """Record actual children at creation, including those spawned by a forked controller."""
        from mesh_runner.proc_stamp import proc_stamp

        stamp = proc_stamp(pid)
        if stamp:
            kind = "group" if group else "controller"
            (self.socket.parent / f"{kind}-{pid}").write_text(stamp)


def _guard(owner, tmux, socket):
    from mesh_runner.adapters.base import group_alive, interrupt_group, proc_stamp

    # A forked crash fixture may still have the pipe open when its parent dies.
    while os.getppid() == owner and not select.select([sys.stdin], [], [], 0.25)[0]:
        pass
    try:
        for path in socket.parent.glob("controller-*"):
            pid = int(path.name.split("-")[1])
            if proc_stamp(pid) == path.read_text():
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for path in socket.parent.glob("group-*"):
            pid = int(path.name.split("-")[1])
            if group_alive(pid, path.read_text()):
                interrupt_group(pid, signal.SIGKILL)
    finally:
        subprocess.run([tmux, "-S", str(socket), "kill-server"], capture_output=True, timeout=5)
        shutil.rmtree(socket.parent, ignore_errors=True)


def needs_tmux(obj):
    """Decorate a TestCase class (its setUp checks first) or one test method."""
    if inspect.isclass(obj):
        if not issubclass(obj, unittest.TestCase):
            raise TypeError(f"needs_tmux: {obj!r} is not a TestCase")
        original = obj.setUp

        @functools.wraps(original)
        def setUp(self, *args, **kwargs):
            check_tmux(self)
            return original(self, *args, **kwargs)

        obj.setUp = setUp
        return obj

    @functools.wraps(obj)
    def test(self, *args, **kwargs):
        check_tmux(self)
        return obj(self, *args, **kwargs)

    return test


if __name__ == "__main__":
    _guard(int(sys.argv[1]), sys.argv[2], Path(sys.argv[3]))
