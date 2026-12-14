"""The release archive carries the reviewer merge-only files; versions agree; new files stay public-safe."""
import json
import os
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

REQUIRED = [
    "src/mesh_runner/reviewer_merge.py",
    "src/mesh_runner/cli.py",
    "src/mesh_runner/config.py",
    "src/mesh_runner/runner.py",
    "src/mesh_runner/delivery_resolution.py",
    "src/mesh_runner/extension_service.py",
    "scripts/select-reviewer.py",
    "scripts/reviewer-canary.py",
    "docs/reviewer-merge.md",
    "docs/release-package.md",
    "src/mesh_runner/cmux_transport.py",
    "contrib/cmux/0001-surface-exact-input.patch",
    "contrib/cmux/0002-ghostty-text-bracketed-only.patch",
    "contrib/cmux/README.md",
]
PRIVATE = re.compile(r"#[0-9a-f]{8}\b|Mesh Doc [0-9a-f]{8}|/Users/|/Volumes/|~/ClaudeCowork|~/\.fiddler|\bbob's\b")


class ReleasePackage(unittest.TestCase):
    def test_source_files_fit_catalog_loader(self):
        # The catalog loader rejects a source file above 1 MiB before publication.
        # Check the package tree directly so newly extracted modules are included.
        oversized = [(str(path.relative_to(ROOT)), path.stat().st_size)
                     for path in sorted((ROOT / "src").rglob("*.py"))
                     if path.stat().st_size > 1024 * 1024]
        self.assertEqual(oversized, [], "source files exceed the catalog loader's per-file limit")

    def test_versions_agree(self):
        import mesh_runner
        py = re.search(r'^version = "([^"]+)"', (ROOT / "pyproject.toml").read_text(), re.M).group(1)
        ext = json.loads((ROOT / "mesh-extension.json").read_text())["version"]
        self.assertEqual((py, ext), (mesh_runner.__version__, mesh_runner.__version__))

    def test_required_files_are_in_the_archive(self):
        res = subprocess.run(["git", "-C", str(ROOT), "ls-files", "--", *REQUIRED], capture_output=True, text=True)
        if res.returncode != 0:
            self.skipTest("not a git checkout")
        self.assertEqual(sorted(res.stdout.split()), sorted(REQUIRED))

    def test_reviewer_files_are_public_safe(self):
        for rel in REQUIRED:
            for n, line in enumerate((ROOT / rel).read_text().splitlines(), 1):
                self.assertIsNone(PRIVATE.search(line), f"{rel}:{n}: {line[:80]}")

    def test_check_detects_a_private_line(self):                       # red control: the pattern fires
        for bad in ("see #0123abcd", "~/ClaudeCowork/x", "/Users/x/y"):
            self.assertIsNotNone(PRIVATE.search(bad))


class SelectReviewerFailsClosed(unittest.TestCase):
    """Missing/unreadable policy -> `unknown: inputs`, lane null, exit 1; flags and env select a cross-family reviewer."""

    def run_adapter(self, *args, **env):
        base = {k: v for k, v in os.environ.items() if not k.startswith(("MESH_ROUTER_", "MESH_RUNNER_REVIEWER_"))}
        res = subprocess.run([sys.executable, str(ROOT / "scripts" / "select-reviewer.py"), *args],
                             capture_output=True, text=True, env={**base, **env})
        return res.returncode, json.loads(res.stdout)

    def test_missing_locations_refuse(self):
        rc, out = self.run_adapter("proj", "lane")
        self.assertEqual((rc, out["lane"]), (1, None))
        self.assertTrue(out["reason"].startswith("unknown: inputs"))

    def test_only_one_location_refuses(self):
        rc, out = self.run_adapter("proj", "lane", "--router-home", "/nonexistent")
        self.assertEqual((rc, out["lane"]), (1, None))
        rc, out = self.run_adapter("proj", "lane", MESH_ROUTER_STATE_DIR="/nonexistent")
        self.assertEqual((rc, out["lane"]), (1, None))

    def test_flags_and_env_reach_the_policy_loader(self):
        for args, env in ((("--router-home", "/nonexistent", "--state-dir=/nonexistent"), {}),
                          ((), {"MESH_ROUTER_HOME": "/nonexistent", "MESH_ROUTER_STATE_DIR": "/nonexistent"}),
                          ((), {"MESH_RUNNER_REVIEWER_POLICY": "/nonexistent/reviewers.json"})):
            rc, out = self.run_adapter("proj", "lane", *args, **env)
            self.assertEqual((rc, out["reason"]), (1, "unknown: inputs (FileNotFoundError)"))

    def test_selects_cross_family_reviewer_from_json_policy(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            policy = Path(d) / "reviewers.json"
            policy.write_text(json.dumps({
                "lanes": {"alice": "codex", "bob": "claude"},
                "projects": {"proj-1": {"reviewers": ["alice", "bob"]}},
            }))
            rc, out = self.run_adapter("proj-1", "alice", "--config", str(policy))
            self.assertEqual((rc, out), (0, {"lane": "bob", "reason": "cross-family", "author_family": "codex"}))
            rc, out = self.run_adapter("proj-1", "alice", MESH_ROUTER_STATE_DIR=d)
            self.assertEqual((rc, out), (0, {"lane": "bob", "reason": "cross-family", "author_family": "codex"}))

    def test_usage(self):
        rc, out = self.run_adapter("only-one")
        self.assertEqual((rc, out["reason"]), (2, "unknown: usage"))


if __name__ == "__main__":
    unittest.main()


class ReceiptDependencyContract(unittest.TestCase):
    """cryptography is an explicit optional extra, documented with a preflight; absence stays fail-closed."""

    def test_extra_declared_and_core_stays_stdlib(self):
        text = (ROOT / "pyproject.toml").read_text()
        self.assertIn("dependencies = []", text)
        self.assertRegex(text, r'(?m)^receipt = \["cryptography[^"]*"\]')

    def test_docs_carry_preflight(self):
        doc = (ROOT / "docs" / "release-package.md").read_text()
        self.assertIn("cryptography.hazmat.primitives.asymmetric.ed25519", doc)
        self.assertIn("fail closed", doc)

    def test_missing_dependency_refuses(self):                         # red control: import blocked -> Refused
        import builtins
        from unittest import mock
        from mesh_runner.native_result_ledger import Refused
        from mesh_runner import native_result_receipt as nrr
        real = builtins.__import__

        def blocked(name, *a, **k):
            if name.startswith("cryptography"):
                raise ImportError(name)
            return real(name, *a, **k)
        with mock.patch("builtins.__import__", blocked):
            with self.assertRaisesRegex(Refused, "cryptography required"):
                nrr.verify_issuer({"issuer_signature": "x", "receipt_sha256": "0" * 64}, {})
