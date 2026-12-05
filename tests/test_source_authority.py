"""Private activation channel using real files, CLI, kernel identity and registry."""

import copy
import hashlib
import json
import os
import subprocess
import sys
import unittest

from mesh_runner import source_authority as authority, source_requests as requests
import test_source_requests as request_fixtures


class SourceAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.fixture = request_fixtures.SourceRequestTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.grant, _ = self.fixture.authorize(self.fixture.request())
        self.state = self.fixture.runner.cfg.state_dir
        self.directory = self.state / authority.DIRECTORY
        self.path = self.directory / authority.FILE

    def assert_closed(self):
        self.assertEqual(authority.load(self.state), [])
        statements = []
        self.fixture.checkout.store.db.set_trace_callback(statements.append)
        self.assertIsNone(self.fixture.consume())
        self.assertEqual(statements, [])
        self.fixture.checkout.store.db.set_trace_callback(None)
        self.fixture.checkout.source.assert_outputs_unchanged()

    def test_cli_activation_and_withdrawal_are_effective_without_restart(self):
        self.fixture.submit(self.fixture.request())
        command = [sys.executable, "-m", "mesh_runner.source_authority",
                   "--state-dir", str(self.state)]
        raw = requests.encode({"version": 1, "permits": [self.grant]})
        for operation, stdin, count in (("activate", raw, 1), ("withdraw", b"", 0)):
            with self.subTest(operation=operation):
                result = subprocess.run(command + [operation], input=stdin,
                                        capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
                receipt = json.loads(result.stdout)
                self.assertEqual(set(receipt), {"result", "permits", "writes", "sha256"})
                self.assertEqual(receipt["permits"], count)
                self.assertTrue(receipt["writes"])
                self.assertEqual(receipt["sha256"], hashlib.sha256(self.path.read_bytes()).hexdigest())
                self.assertEqual(result.stderr, b"")
                self.assertEqual(len(authority.load(self.state)), count)
        self.assert_closed()
        authority.provision(self.state, [self.grant])
        self.assertEqual(self.fixture.consume()["result"], "prepared")
        self.assertEqual(sorted(p.name for p in self.directory.iterdir()), [authority.FILE])
        self.assertEqual(self.directory.stat().st_mode & 0o777, 0o700)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_missing_and_insecure_modes_fail_closed_with_positive_control(self):
        self.fixture.submit(self.fixture.request())
        for mode in (0o644, 0o660, 0o700):
            with self.subTest(file_mode=mode):
                self.path.chmod(mode)
                self.assert_closed()
                self.path.chmod(0o600)
        self.directory.chmod(0o750)
        self.assert_closed()
        self.directory.chmod(0o700)
        self.path.unlink()
        self.assert_closed()
        authority.provision(self.state, [self.grant])
        self.assertEqual(self.fixture.consume()["result"], "prepared")

    def test_links_cannot_be_loaded(self):
        self.fixture.submit(self.fixture.request())
        original = self.path.read_bytes()
        other = self.state / "other.json"
        self.path.rename(other)
        self.path.symlink_to(other)
        self.assert_closed()
        self.path.unlink()
        os.link(other, self.path)
        self.assert_closed()
        self.path.unlink()
        other.unlink()
        self.directory.rmdir()
        outside = self.state / "outside"
        outside.mkdir(mode=0o700)
        (outside / authority.FILE).write_bytes(original)
        (outside / authority.FILE).chmod(0o600)
        self.directory.symlink_to(outside, target_is_directory=True)
        self.assert_closed()
        with self.assertRaisesRegex(ValueError, "Source authority refused"):
            authority.provision(self.state, [])
        self.directory.unlink()
        authority.provision(self.state, [self.grant])
        self.assertEqual(self.fixture.consume()["result"], "prepared")

    def test_bounded_canonical_envelope_is_required(self):
        self.fixture.submit(self.fixture.request())
        good = self.path.read_bytes()
        invalid = [good + b"\n", b'{"version": 1, "version": 1, "permits": []}',
                   requests.encode({"version": True, "permits": []}),
                   requests.encode({"version": 1, "permits": [self.grant] * 9}),
                   requests.encode({"version": 1, "permits": [], "shell": "foreign"}),
                   b"x" * (authority.MAX_BYTES + 1), b"[]", b""]
        for raw in invalid:
            with self.subTest(raw_length=len(raw)):
                self.path.write_bytes(raw)
                self.assert_closed()
        self.path.write_bytes(good)
        self.assertEqual(self.fixture.consume()["result"], "prepared")

    def test_invalid_activation_preserves_previous_file(self):
        before = self.path.read_bytes()
        invalid = []
        for process in ({"pid": os.getpid(), "start": "v2:1.000000"},
                        {"pid": os.getpid(), "start": "legacy-start"},
                        {"pid": True, "start": self.grant["runtime"]["process"]["start"]}):
            value = copy.deepcopy(self.grant)
            value["runtime"]["process"] = process
            invalid.append(value)
        for key in ("agent", "admission", "expires"):
            value = copy.deepcopy(self.grant)
            value[key] = None
            invalid.append(value)
        for value in invalid:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "Source authority refused"):
                authority.provision(self.state, [value])
            self.assertEqual(self.path.read_bytes(), before)
        result = subprocess.run(
            [sys.executable, "-m", "mesh_runner.source_authority", "--state-dir", str(self.state), "activate"],
            input=before + b"\n", capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout),
                         {"result": "refused", "reason": "Source authority refused"})
        self.assertEqual(result.stderr, b"")
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(authority.load(self.state), [self.grant])
