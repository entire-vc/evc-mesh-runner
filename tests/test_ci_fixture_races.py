"""Force the schedules behind two CI failures while running their exact protocol tests.

Only external process, thread and filesystem boundaries are controlled. Runner,
Store, the native harness and the merge gate command all execute normally.
"""
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock


def wait_for(path):
    deadline = time.monotonic() + 15
    while not path.exists():
        if time.monotonic() >= deadline:
            raise AssertionError(f"external gate did not reach {path.name}")
        time.sleep(0.01)


class ControlledFixtureSchedules(unittest.TestCase):
    def check_result(self, test):
        result = unittest.TestResult()
        test.run(result)
        self.assertTrue(result.wasSuccessful(), "\n".join(
            detail for _, detail in result.failures + result.errors))

    def test_gate_owner_admission_when_the_child_finishes_before_spawn_returns(self):
        from fakes import FakeAdapter
        from test_foreign_start_after_hold import ForeignScheduleHold
        test = ForeignScheduleHold("test_the_gate_owners_answer_still_runs_on_a_scheduled_card")
        spawn = FakeAdapter.spawn

        def parent_descheduled(adapter, *args, **kwargs):
            proc = spawn(adapter, *args, **kwargs)
            try:
                self.assertEqual(proc.wait(timeout=15), 0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                raise
            return proc

        # mock: external process boundary — let the real child finish before the parent continues.
        with mock.patch.object(FakeAdapter, "spawn", parent_descheduled):
            self.check_result(test)

    def test_review_verdict_cleanup_waits_for_the_owned_merge_gate_writer(self):
        from test_ship_merge_wait import HandOffVerdictLine
        test = HandOffVerdictLine("test_the_verdict_below_a_blank_line_in_review_declares_the_merge_wait")
        setup = test.setUp
        start, join = threading.Thread.start, threading.Thread.join
        cleanup, rmdir = tempfile.TemporaryDirectory.cleanup, os.rmdir
        workers = []
        with tempfile.TemporaryDirectory() as control:
            ready, release = Path(control) / "ready", Path(control) / "release"

            def gated_setup():
                setup()
                command = test.gate.read_text()
                test.gate.write_text(
                    "import time\nfrom pathlib import Path\n"
                    f"Path({str(ready)!r}).touch()\n"
                    "deadline = time.monotonic() + 20\n"
                    f"while not Path({str(release)!r}).exists():\n"
                    "    if time.monotonic() >= deadline: raise RuntimeError('gate barrier timed out')\n"
                    "    time.sleep(0.01)\n" + command)

            def remember_worker(thread, *args, **kwargs):
                if thread.name.startswith("merge-") and thread.name != "merge-output":
                    workers.append(thread)
                return start(thread, *args, **kwargs)

            def release_on_join(thread, *args, **kwargs):
                if thread in workers:
                    release.touch()
                return join(thread, *args, **kwargs)

            def cleanup_after_gate_started(tmp):
                if tmp.name == str(test.root):
                    # The gate has opened its script before rmtree can delete it.
                    self.assertEqual(len(workers), 1)
                    wait_for(ready)
                return cleanup(tmp)

            def remove_gate_directory(path, *args, **kwargs):
                if os.fspath(path) in (str(test.gate_dir), test.gate_dir.name):
                    # Without a teardown join, release the writer only AFTER rmtree
                    # enumerates and deletes old files. The real rmdir then reports
                    # ENOTEMPTY. A proper join has already finished the writer.
                    release.touch()
                    for worker in workers:
                        join(worker, 15)
                        self.assertFalse(worker.is_alive())
                return rmdir(path, *args, **kwargs)

            test.setUp = gated_setup
            # mock: external thread/filesystem boundaries — force the late gate write;
            # the cleanup and OS rmdir still run, including their real errors.
            with mock.patch.object(threading.Thread, "start", remember_worker), \
                    mock.patch.object(threading.Thread, "join", release_on_join), \
                    mock.patch.object(tempfile.TemporaryDirectory, "cleanup", cleanup_after_gate_started), \
                    mock.patch.object(os, "rmdir", remove_gate_directory):
                self.check_result(test)
            self.assertEqual(len(workers), 1)
            self.assertFalse(workers[0].is_alive())
