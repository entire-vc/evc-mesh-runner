"""Real Git controls for the supervisor's fixed metadata subprocess boundary."""

import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from mesh_runner.source_transform import Refused
from test_workspace import make_repo


def pinned_git():
    """Resolve and pin the real fixture executable, never production authority."""
    from mesh_runner.source_git import MetadataGit
    binary = Path(shutil.which("git")).resolve()
    if sys.platform == "darwin":
        # /usr/bin/git is an xcrun launcher, not the queried Git executable.
        binary = Path(subprocess.check_output(
            ["/usr/bin/xcrun", "--find", "git"], timeout=2).decode().strip()).resolve()
    return MetadataGit(binary, hashlib.sha256(binary.read_bytes()).hexdigest())


class SourceGitTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="source-git-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.base = make_repo(self.root)
        fixture = pinned_git()
        self.binary = fixture.executable
        self.digest = fixture.sha256

    def observer(self, binary=None, digest=None):
        from mesh_runner.source_git import MetadataGit
        return MetadataGit(binary or self.binary, digest or self.digest)

    def test_real_queries_ignore_ambient_git_and_execution_config(self):
        sentinel = self.root / "unexpected-execution"
        helper = self.root / "helper"
        helper.write_text("#!/bin/sh\ntouch '" + str(sentinel) + "'\nexit 1\n")
        helper.chmod(0o755)
        for key, value in (("core.fsmonitor", str(helper)),
                           ("core.hooksPath", str(self.root)),
                           ("credential.helper", "!" + str(helper)),
                           ("alias.rev-parse", "!" + str(helper)),
                           ("core.pager", str(helper))):
            subprocess.run([str(self.binary), "-C", str(self.base), "config", key, value],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        expected = subprocess.check_output(
            [str(self.binary), "-C", str(self.base), "rev-parse", "HEAD"]).decode().strip()
        with mock.patch.dict(os.environ, {
                "PATH": str(self.root), "GIT_DIR": str(self.root / "foreign"),
                "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "alias.rev-parse",
                "GIT_CONFIG_VALUE_0": "!" + str(helper),
                "SYNTHETIC_LANE_SECRET": "must-not-be-inherited"}):
            observer = self.observer()
            self.assertEqual(observer(self.base, "head"), expected)
            self.assertEqual(observer(self.base, "toplevel"), str(self.base))
            common = observer(self.base, "common-dir")
            self.assertEqual((self.base / common).resolve(), (self.base / ".git").resolve())
        self.assertFalse(sentinel.exists())
        # Positive control: the poisoned executable would create the sentinel.
        subprocess.run([str(helper)], check=False)
        self.assertTrue(sentinel.exists())

    def test_unpinned_executable_and_arbitrary_queries_refuse_before_spawn(self):
        with mock.patch("subprocess.Popen") as spawn:
            with self.assertRaises(Refused):
                self.observer(digest="0" * 64)(self.base, "head")
            for operation in ("fetch", "config", "HEAD", "head\n", ["head"]):
                with self.subTest(operation=operation), self.assertRaises(Refused):
                    self.observer()(self.base, operation)
            spawn.assert_not_called()
        self.assertEqual(len(self.observer()(self.base, "head")), 40)

    @unittest.skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_metadata_child_uses_workspace_write_boundary(self):
        from mesh_runner.lane_write_policy import LaneWritePolicy, profile
        from mesh_runner.workspace import workspace_execution_policy

        witness = self.root / "private"
        witness.write_text("supervisor")
        executable = self.root / "fixture-git"
        executable.write_text(
            "#!/bin/sh\n"
            "[ \"$(pwd -P)\" = '" + str(self.base) + "' ] || exit 1\n"
            "if echo fixture > '" + str(witness) + "'; then echo allowed; else echo denied; fi\n"
        )
        executable.chmod(0o755)
        fixture = self.observer(executable, hashlib.sha256(executable.read_bytes()).hexdigest())
        self.assertEqual(fixture(self.base, "common-dir"), "allowed")
        witness.write_text("supervisor")
        policy = LaneWritePolicy(profile([witness]), witness)
        with workspace_execution_policy(policy):
            self.assertEqual(fixture(self.base, "common-dir"), "denied")
            self.assertEqual(len(self.observer()(self.base, "head")), 40)
        self.assertEqual(witness.read_text(), "supervisor")
        self.assertEqual(fixture(self.base, "common-dir"), "allowed")

    def test_executable_drift_timeout_and_oversized_output_are_generic(self):
        executable = self.root / "fixture-git"
        for body in ("exec /bin/sleep 5", "printf '%05000d' 0",
                     "echo private-synthetic-detail >&2; exit 1"):
            executable.write_text("#!/bin/sh\n" + body + "\n")
            executable.chmod(0o755)
            digest = hashlib.sha256(executable.read_bytes()).hexdigest()
            with self.subTest(body=body), self.assertRaisesRegex(Refused, "^Source metadata refused$"):
                self.observer(executable, digest)(self.base, "head")
        executable.write_text("#!/bin/sh\nexit 0\n")
        with self.assertRaisesRegex(Refused, "^Source metadata refused$"):
            self.observer(executable, digest)(self.base, "head")
        self.assertEqual(len(self.observer()(self.base, "head")), 40)
