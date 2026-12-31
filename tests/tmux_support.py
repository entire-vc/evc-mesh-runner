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
    def __init__(self, case, *, socket=None):
        # A long TMPDIR can exceed sockaddr_un on macOS.
        self.tmp = tempfile.TemporaryDirectory(dir="/tmp")
        case.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.socket = self.directory / "tmux.sock" if socket is None else Path(socket)
        self.guard = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), str(os.getpid()), check_tmux(case),
             str(self.socket), str(self.directory)],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, start_new_session=True)
        case.addCleanup(self.close)

    def close(self):
        if not self.guard.stdin.closed:
            self.guard.stdin.close()
            if self.guard.wait(timeout=15):
                raise RuntimeError("private tmux cleanup failed")

    def track(self, pid, *, group=True):
        """Record actual children at creation, including those spawned by a forked controller."""
        from mesh_runner.proc_stamp import proc_stamp

        stamp = proc_stamp(pid)
        if stamp:
            kind = "group" if group else "controller"
            (self.directory / f"{kind}-{pid}").write_text(stamp)


def _guard(owner, tmux, socket, directory):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    from mesh_runner.adapters.base import group_alive, interrupt_group, proc_stamp

    # A forked crash fixture may still have the pipe open when its parent dies.
    while os.getppid() == owner and not select.select([sys.stdin], [], [], 0.25)[0]:
        pass
    command = [tmux, "-S", str(socket)]
    try:
        for path in directory.glob("controller-*"):
            pid = int(path.name.split("-")[1])
            stamp = path.read_text()
            if stamp and proc_stamp(pid) == stamp:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        groups = {int(path.name.split("-")[1]): path.read_text()
                  for path in directory.glob("group-*")}
        # A pane can ignore the hangup sent by kill-server. Collect its group while
        # the socket still resolves, and terminate it along with standalone drivers.
        panes = subprocess.run([*command, "list-panes", "-a", "-F", "#{pane_pid}"],
                               capture_output=True, text=True, timeout=5)
        for pid in map(int, panes.stdout.split()):
            groups.setdefault(pid, proc_stamp(pid))
        for pid, stamp in groups.items():
            if stamp and group_alive(pid, stamp):
                interrupt_group(pid, signal.SIGKILL)
    finally:
        try:
            subprocess.run([*command, "kill-server"], capture_output=True, timeout=5)
        finally:
            shutil.rmtree(directory, ignore_errors=True)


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
    _guard(int(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), Path(sys.argv[4]))
