"""Real registry and Git integration for the source-only checkout boundary."""

import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest import mock

from mesh_runner import source_transform as transform
from mesh_runner.store import Store
from mesh_runner.workspace import RepoSpec, WorkspacePool, git
import test_source_transform as source_fixtures
from test_workspace import make_repo
from test_source_git import pinned_git


class SourceCheckoutTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="source-checkout-")
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        base = make_repo(root)
        self.store = Store(root / "registry.sqlite")
        self.addCleanup(self.store.db.close)
        self.pool = WorkspacePool(
            self.store, root / "pool", [RepoSpec("app", base, max_slots=2)],
            identity=("Fixture", "fixture@example.com"), owner="fixture")
        self.attempt = self.store.create("fixture", "test-task", "fixture")
        self.slot = self.pool.lease(self.attempt.id, "app").resolve()
        self.store.update(self.attempt, state="running", workspaces=[str(self.slot)])
        self.peer = sqlite3.connect(root / "registry.sqlite", timeout=0, isolation_level=None)
        self.addCleanup(self.peer.close)
        # Reuse the public-source data builder, not its synthetic lease observer.
        self.source = source_fixtures.SourceTransformTests()
        self.source.setUp()
        self.addCleanup(self.source.doCleanups)
        names = [transform.ARCHIVE, transform.PATCH, transform.LOCK]
        names += [transform.CANDIDATE + name for name in transform.FILES]
        for name in names:
            target = self.slot / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((self.source.root / name).read_bytes())
        self.source.root = self.slot
        self.metadata = pinned_git()

    def hold(self):
        from mesh_runner.source_checkout import hold
        return hold(self.pool, self.attempt.id, str(self.slot), metadata=self.metadata)

    def manifest(self, held):
        value = self.source.manifest.copy()
        value["checkout"] = {"root": str(held.root), "head": held.head,
                             "generation": held.generation}
        value["operation"] = "codex-request-patch-apply-v1"
        return json.dumps(value).encode()

    def test_missing_metadata_executor_refuses_before_registry_reservation(self):
        from mesh_runner.source_checkout import hold
        statements = []
        self.store.db.set_trace_callback(statements.append)
        try:
            with self.assertRaises(transform.Refused):
                with hold(self.pool, self.attempt.id, str(self.slot)):
                    self.fail("missing supervisor executor was accepted")
        finally:
            self.store.db.set_trace_callback(None)
        self.assertEqual(statements, [])
        self.assertFalse(self.store.db.in_transaction)
        self.source.assert_outputs_unchanged()

    def test_executable_replacement_invalidates_held_observation(self):
        from mesh_runner.source_git import MetadataGit
        binary = self.slot.parent / "fixture-git"
        contents = self.metadata.executable.read_bytes()
        binary.write_bytes(contents)
        binary.chmod(0o755)
        self.metadata = MetadataGit(binary, self.metadata.sha256)
        with self.hold() as held:
            old_generation = held.generation
            replacement = binary.with_suffix(".replacement")
            replacement.write_bytes(contents)
            replacement.chmod(0o755)
            replacement.replace(binary)
            with self.assertRaises(transform.Refused):
                held()
        self.assertFalse(self.store.db.in_transaction)
        self.source.assert_outputs_unchanged()
        with self.hold() as fresh:
            self.assertNotEqual(fresh.generation, old_generation)
            self.assertEqual(fresh(), (fresh.head, fresh.generation))

    def test_real_lease_observation_applies_exact_outputs(self):
        with self.hold() as held:
            self.assertEqual(held.root, self.slot)
            self.assertEqual(held.head, git(self.slot, "rev-parse", "HEAD"))
            self.assertEqual(held(), (held.head, held.generation))
            result = transform.apply(held.root, self.manifest(held), observe=held)
            self.assertEqual(result["result"], "applied")
        self.assertEqual((self.slot / transform.PATCH).read_bytes(), self.source.expected_patch)
        self.assertEqual((self.slot / transform.LOCK).read_bytes(), self.source.expected_lock)
        self.assertFalse(self.store.db.in_transaction)
        with self.assertRaises(transform.Refused):
            held()

    def test_pool_environment_cannot_redirect_metadata_executable_or_checkout(self):
        expected = git(self.slot, "rev-parse", "HEAD")
        self.pool.env = {"PATH": str(self.slot / "absent-bin"),
                         "GIT_DIR": str(self.slot / "foreign-admin")}
        # Positive control: an ambient executable lookup would fail here.
        with self.assertRaises(FileNotFoundError):
            subprocess.run(["git", "rev-parse", "HEAD"], env=self.pool.env,
                           cwd=self.slot, check=True)
        with self.hold() as held:
            self.assertEqual(held.head, expected)
            self.assertEqual(held(), (held.head, held.generation))

    def test_peer_cannot_reassign_lease_until_observation_closes(self):
        with self.hold() as held:
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                self.peer.execute("UPDATE slots SET attempt='foreign' WHERE path=?",
                                  (str(self.slot),))
            self.assertEqual(held(), (held.head, held.generation))
        self.peer.execute("UPDATE slots SET attempt='foreign' WHERE path=?", (str(self.slot),))
        with self.assertRaises(transform.Refused):
            with self.hold():
                self.fail("foreign lease was accepted")
        self.source.assert_outputs_unchanged()

    def test_generation_change_rejects_old_manifest_before_writing(self):
        with self.hold() as held:
            old = self.manifest(held)
        self.peer.execute("UPDATE slots SET updated_at='new-generation' WHERE path=?",
                          (str(self.slot),))
        with self.hold() as held:
            with self.assertRaises(transform.Refused):
                transform.apply(held.root, old, observe=held)
        self.source.assert_outputs_unchanged()

    def test_head_drift_refuses_without_exposing_git_diagnostics(self):
        with self.hold() as held:
            git(self.slot, "commit", "--allow-empty", "-q", "-m", "new head")
            with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
                held()
        self.source.assert_outputs_unchanged()

    def test_metadata_timeout_preserves_git_lock_and_releases_reservation(self):
        # mock: external boundary — Git process timeout. Real lock recovery must
        # not move a new file when a metadata observation times out.
        admin = Path(git(self.slot, "rev-parse", "--absolute-git-dir"))
        common = Path(git(self.slot, "rev-parse", "--git-common-dir")).resolve()
        for target, directory in (("--git-common-dir", common), ("HEAD", admin)):
            with self.subTest(target=target):
                lock = directory / "HEAD.lock"
                native_spawn = subprocess.Popen

                def timed_out(argv, **kwargs):
                    if ((target == "HEAD" and argv[-2:] == ["--verify", "HEAD"])
                            or (target != "HEAD" and argv[-1] == target)):
                        lock.write_bytes(b"metadata-timeout-sentinel\n")
                        raise subprocess.TimeoutExpired("git", 2)
                    return native_spawn(argv, **kwargs)

                try:
                    with mock.patch("subprocess.Popen", side_effect=timed_out):
                        with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
                            with self.hold():
                                self.fail("timed-out metadata was accepted")
                    self.assertTrue(lock.is_file())
                    self.assertEqual(lock.read_bytes(), b"metadata-timeout-sentinel\n")
                    self.assertEqual(list(directory.glob("HEAD.lock.killed-*")), [])
                    self.assertFalse(self.store.db.in_transaction)
                    self.source.assert_outputs_unchanged()
                finally:
                    lock.unlink(missing_ok=True)
                    for parked in directory.glob("HEAD.lock.killed-*"):
                        parked.unlink()
        # A fresh real observation still succeeds after both timeout refusals.
        with self.hold() as held:
            self.assertEqual(held(), (held.head, held.generation))

    def test_expired_observation_cannot_authorize_writes(self):
        with self.hold() as held:
            manifest = self.manifest(held)
            # Time is an external boundary; registry, Git and writer stay real.
            with mock.patch("time.monotonic", return_value=held._deadline + 1):
                with self.assertRaises(transform.Refused):
                    transform.apply(held.root, manifest, observe=held)
        self.source.assert_outputs_unchanged()

    def test_held_or_foreign_pool_is_not_a_writable_lease(self):
        for column, value in (("state", "held"), ("pool", "foreign/app")):
            with self.subTest(column=column):
                before = self.store.db.execute(
                    f"SELECT {column} FROM slots WHERE path=?", (str(self.slot),)).fetchone()[0]
                self.store.db.execute(f"UPDATE slots SET {column}=? WHERE path=?",
                                      (value, str(self.slot)))
                with self.assertRaises(transform.Refused):
                    with self.hold():
                        self.fail("non-writable lease was accepted")
                self.assertFalse(self.store.db.in_transaction)
                self.store.db.execute(f"UPDATE slots SET {column}=? WHERE path=?",
                                      (before, str(self.slot)))
        self.source.assert_outputs_unchanged()

    def test_symlinked_git_pointer_is_not_checkout_authority(self):
        pointer = self.slot / ".git"
        saved = self.slot / "saved-git-pointer"
        pointer.rename(saved)
        pointer.symlink_to(saved)
        try:
            with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
                with self.hold():
                    self.fail("symlinked admin pointer was accepted")
            self.assertFalse(self.store.db.in_transaction)
        finally:
            pointer.unlink()
            saved.rename(pointer)
        self.source.assert_outputs_unchanged()

    def test_attempt_owner_mode_state_and_workspace_are_authority(self):
        for column, value in (("agent", "foreign"), ("mode", "review"),
                              ("state", "waiting"), ("workspaces", "[]")):
            with self.subTest(column=column):
                before = self.store.db.execute(
                    f"SELECT {column} FROM attempts WHERE id=?", (self.attempt.id,)).fetchone()[0]
                self.store.db.execute(f"UPDATE attempts SET {column}=? WHERE id=?",
                                      (value, self.attempt.id))
                with self.assertRaises(transform.Refused):
                    with self.hold():
                        self.fail("foreign attempt authority was accepted")
                self.store.db.execute(f"UPDATE attempts SET {column}=? WHERE id=?",
                                      (before, self.attempt.id))
        self.source.assert_outputs_unchanged()

    def test_does_not_borrow_or_rollback_callers_transaction(self):
        self.store.db.execute("BEGIN IMMEDIATE")
        try:
            with self.assertRaises(transform.Refused):
                with self.hold():
                    self.fail("borrowed caller transaction")
            self.assertTrue(self.store.db.in_transaction)
        finally:
            self.store.db.execute("ROLLBACK")

    def test_exception_releases_registry_without_committing_changes(self):
        with self.assertRaisesRegex(RuntimeError, "fixture interruption"):
            with self.hold():
                self.store.db.execute("UPDATE slots SET note='must rollback' WHERE path=?",
                                      (str(self.slot),))
                raise RuntimeError("fixture interruption")
        self.assertFalse(self.store.db.in_transaction)
        self.assertNotEqual(self.peer.execute("SELECT note FROM slots WHERE path=?",
                                             (str(self.slot),)).fetchone()[0], "must rollback")


if __name__ == "__main__":
    unittest.main()
