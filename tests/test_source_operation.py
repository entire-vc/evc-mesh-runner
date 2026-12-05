"""Public-source operations through the real checkout authority boundary."""

import copy
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

from mesh_runner import source_transform as transform
import test_source_checkout as checkout_fixtures
from test_source_transform import pin


class SourceOperationTests(unittest.TestCase):
    def setUp(self):
        self.checkout = checkout_fixtures.SourceCheckoutTests()
        self.checkout.setUp()
        self.addCleanup(self.checkout.doCleanups)
        self.pool = self.checkout.pool
        self.attempt = self.checkout.attempt
        self.slot = self.checkout.slot
        self.source = self.checkout.source
        with self.checkout.hold() as held:
            self.manifest = json.loads(self.checkout.manifest(held))

    def run_operation(self, manifest=None):
        from mesh_runner.source_operation import run
        return run(self.pool, self.attempt.id, str(self.slot), json.dumps(
            self.manifest if manifest is None else manifest).encode(), metadata=self.checkout.metadata)

    def derivation_request(self):
        request = copy.deepcopy(self.manifest)
        request["operation"] = "codex-request-patch-derive-v1"
        for value in request["outputs"].values():
            del value["after"]
        return request

    def run_derivation(self, request=None):
        from mesh_runner.source_operation import derive
        return derive(self.pool, self.attempt.id, str(self.slot), json.dumps(
            self.derivation_request() if request is None else request).encode(),
            metadata=self.checkout.metadata)

    def test_complete_plan_then_apply_uses_registry_authority(self):
        plan = copy.deepcopy(self.manifest)
        plan["operation"] = "codex-request-patch-plan-v1"
        receipt = self.run_operation(plan)
        self.assertEqual(receipt, {
            "result": "prepared", "writes": False, "outputs": [
                {"path": name, **self.manifest["outputs"][name]["after"]}
                for name in (transform.PATCH, transform.LOCK)]})
        self.source.assert_outputs_unchanged()
        self.assertEqual(self.run_operation()["result"], "applied")
        self.assertEqual((self.slot / transform.PATCH).read_bytes(), self.source.expected_patch)
        self.assertEqual((self.slot / transform.LOCK).read_bytes(), self.source.expected_lock)
        self.assertFalse(self.pool.store.db.in_transaction)
        with self.assertRaises(transform.Refused):
            self.run_operation()

    def test_pinned_derivation_returns_complete_plan_without_writing(self):
        receipt = self.run_derivation()
        expected = copy.deepcopy(self.manifest)
        expected["operation"] = "codex-request-patch-plan-v1"
        self.assertEqual(receipt, {
            "result": "derived", "writes": False, "manifest": expected})
        self.source.assert_outputs_unchanged()
        self.assertFalse(self.pool.store.db.in_transaction)
        self.assertEqual(transform.validate(json.dumps(receipt["manifest"]).encode()),
                         "codex-request-patch-plan-v1")
        self.assertEqual(self.run_operation(receipt["manifest"])["result"], "prepared")

    def test_derived_patch_applies_with_git_for_non_lf_separators(self):
        # Only LF delimits Git patch lines. Other text separators must remain
        # part of a line, including when a changed string contains them.
        separators = ("ascii", "\r", "\v", "\f", "\x1c", "\x1d", "\x1e",
                      "\x85", "\u2028", "\u2029", "\r\n")
        for separator in separators:
            with self.subTest(separator=ascii(separator)):
                old = ('fn example(){let s = "a' + separator + 'b";}\n').encode()
                new = old.replace(b'b";', b'c";')
                members = [(name, old, kind) for name, _, kind in self.source.members]
                archive = self.source.archive(members)
                self.source.write(transform.ARCHIVE, archive)
                lock = json.loads(self.source.outputs_before[transform.LOCK])
                lock["source_archive_sha256"] = pin(archive)["sha256"]
                for entry in lock["patches"][1]["files"]:
                    entry["base_sha256"] = pin(old)["sha256"]
                before = {transform.PATCH: self.source.outputs_before[transform.PATCH],
                          transform.LOCK: (json.dumps(lock, indent=2) + "\n").encode()}
                for name, raw in before.items():
                    self.source.write(name, raw)
                request = self.derivation_request()
                request["archive"] = pin(archive)
                for item in request["files"]:
                    item["base"], item["candidate"] = pin(old), pin(new)
                    self.source.write(transform.CANDIDATE + item["path"], new)
                for name, raw in before.items():
                    request["outputs"][name]["before"] = pin(raw)
                derived = self.run_derivation(request)
                self.assertEqual(derived["result"], "derived")
                for name, raw in before.items():
                    self.assertEqual((self.slot / name).read_bytes(), raw)
                plan = derived["manifest"]
                self.assertEqual(self.run_operation(plan)["result"], "prepared")
                apply = copy.deepcopy(plan)
                apply["operation"] = "codex-request-patch-apply-v1"
                self.assertEqual(self.run_operation(apply)["result"], "applied")
                patch = (self.slot / transform.PATCH).read_bytes()
                self.assertEqual(pin(patch), plan["outputs"][transform.PATCH]["after"])
                with tempfile.TemporaryDirectory(prefix="source-git-apply-") as temporary:
                    root = Path(temporary).resolve()
                    for name in transform.FILES:
                        target = root / name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(old)
                    for arguments in (("--check", "-"), ("-",)):
                        result = subprocess.run(
                            ["git", "apply", *arguments], input=patch, cwd=root,
                            capture_output=True, timeout=5, check=False)
                        self.assertEqual(result.returncode, 0, result.stderr.decode())
                    for name in transform.FILES:
                        self.assertEqual((root / name).read_bytes(), new)

    def test_derivation_closed_schema_refuses_before_registry_access(self):
        from mesh_runner.source_operation import derive
        statements = []
        self.pool.store.db.set_trace_callback(statements.append)
        self.addCleanup(self.pool.store.db.set_trace_callback, None)
        cases = []
        request = self.derivation_request()
        for key in request:
            case = copy.deepcopy(request)
            del case[key]
            cases.append(case)
        for key in ("carrier", "headers", "shell", "code", "url", "task_id"):
            case = copy.deepcopy(request)
            case[key] = "synthetic forbidden input"
            cases.append(case)
        for operation in ("codex-request-patch-plan-v1", "codex-request-patch-apply-v1",
                          "unknown"):
            case = copy.deepcopy(request)
            case["operation"] = operation
            cases.append(case)
        pin_paths = [("archive",)]
        pin_paths.extend(("files", i, kind) for i in range(len(transform.FILES))
                         for kind in ("base", "candidate"))
        pin_paths.extend(("outputs", name, "before")
                         for name in (transform.PATCH, transform.LOCK))
        for path in pin_paths:
            for field in ("bytes", "sha256"):
                case = copy.deepcopy(request)
                target = case
                for part in path:
                    target = target[part]
                del target[field]
                cases.append(case)
        for name in (transform.PATCH, transform.LOCK):
            case = copy.deepcopy(request)
            case["outputs"][name]["after"] = self.manifest["outputs"][name]["after"]
            cases.append(case)
        for case in cases:
            with self.subTest(case=case):
                with self.assertRaisesRegex(transform.Refused, "^Source derivation refused$"):
                    self.run_derivation(case)
        for raw in (b"\xff", b"{", b"[]", b'{"version":1,"version":1}',
                    b'{"version":NaN}', b" " * (16 * 1024 + 1), "not bytes"):
            with self.subTest(raw_type=type(raw), size=len(raw)):
                with self.assertRaisesRegex(transform.Refused, "^Source derivation refused$"):
                    derive(self.pool, self.attempt.id, str(self.slot), raw)
        self.assertEqual(statements, [])
        self.source.assert_outputs_unchanged()

    def test_derivation_checks_every_input_pin_and_checkout_identity(self):
        request = self.derivation_request()
        pin_paths = [("archive",)]
        pin_paths.extend(("files", i, kind) for i in range(len(transform.FILES))
                         for kind in ("base", "candidate"))
        pin_paths.extend(("outputs", name, "before")
                         for name in (transform.PATCH, transform.LOCK))
        for path in pin_paths:
            case = copy.deepcopy(request)
            pin = case
            for part in path:
                pin = pin[part]
            pin["sha256"] = "f" * 64
            with self.subTest(pin=path):
                with self.assertRaisesRegex(transform.Refused, "^Source derivation refused$"):
                    self.run_derivation(case)
                self.assertFalse(self.pool.store.db.in_transaction)
        for field, value in (("root", str(self.source.temporary.name)),
                              ("head", "f" * 40), ("generation", "foreign")):
            case = copy.deepcopy(request)
            case["checkout"][field] = value
            with self.subTest(field=field):
                with self.assertRaisesRegex(transform.Refused, "^Source derivation refused$"):
                    self.run_derivation(case)
                self.assertFalse(self.pool.store.db.in_transaction)
        self.source.assert_outputs_unchanged()
        self.assertEqual(self.run_derivation()["result"], "derived")

    def test_reassigned_slot_cannot_authorize_derivation(self):
        self.checkout.peer.execute("UPDATE slots SET attempt='foreign' WHERE path=?",
                                   (str(self.slot),))
        with self.assertRaisesRegex(transform.Refused, "^Source derivation refused$"):
            self.run_derivation()
        self.source.assert_outputs_unchanged()
        self.assertFalse(self.pool.store.db.in_transaction)
        self.checkout.peer.execute("UPDATE slots SET attempt=? WHERE path=?",
                                   (self.attempt.id, str(self.slot)))
        self.assertEqual(self.run_derivation()["result"], "derived")

    def test_complete_schema_is_checked_before_registry_access(self):
        # Observe the real SQLite connection: invalid schemas must not reserve
        # or query registry authority, even when a valid checkout is available.
        statements = []
        self.pool.store.db.set_trace_callback(statements.append)
        self.addCleanup(self.pool.store.db.set_trace_callback, None)
        cases = []
        for key in self.manifest:
            case = copy.deepcopy(self.manifest)
            del case[key]
            cases.append(case)
        for key in ("carrier", "headers", "shell", "code", "url", "task_id"):
            case = copy.deepcopy(self.manifest)
            case[key] = "synthetic forbidden input"
            cases.append(case)
        for operation in ("unknown", "codex-request-patch-inventory-v1"):
            case = copy.deepcopy(self.manifest)
            case["operation"] = operation
            cases.append(case)
        case = copy.deepcopy(self.manifest)
        del case["outputs"][transform.PATCH]["after"]
        cases.append(case)
        pin_paths = [("archive",)]
        pin_paths.extend(("files", i, kind)
                         for i in range(len(transform.FILES))
                         for kind in ("base", "candidate"))
        pin_paths.extend(("outputs", name, kind)
                         for name in (transform.PATCH, transform.LOCK)
                         for kind in ("before", "after"))
        for path in pin_paths:
            for field in ("bytes", "sha256"):
                case = copy.deepcopy(self.manifest)
                target = case
                for part in path:
                    target = target[part]
                del target[field]
                cases.append(case)
        for field, value in (("root", "relative"), ("root", "/tmp/../other"),
                              ("root", None), ("head", "bad"),
                              ("generation", ""), ("generation", 1)):
            case = copy.deepcopy(self.manifest)
            case["checkout"][field] = value
            cases.append(case)
        for case in cases:
            with self.subTest(case=case):
                with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
                    self.run_operation(case)
        self.assertEqual(statements, [])
        self.source.assert_outputs_unchanged()

    def test_malformed_wire_inputs_refuse_before_registry_access(self):
        from mesh_runner.source_operation import run
        statements = []
        self.pool.store.db.set_trace_callback(statements.append)
        self.addCleanup(self.pool.store.db.set_trace_callback, None)
        for raw in (b"\xff", b"{", b"[]", b'{"version":1,"version":1}',
                    b'{"version":NaN}', b" " * (16 * 1024 + 1), "not bytes"):
            with self.subTest(raw_type=type(raw), size=len(raw)):
                with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
                    run(self.pool, self.attempt.id, str(self.slot), raw)
        self.assertEqual(statements, [])
        self.source.assert_outputs_unchanged()

    def test_unavailable_registry_returns_fixed_refusal(self):
        self.pool.store.db.close()
        with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
            self.run_operation()
        self.source.assert_outputs_unchanged()

    def test_failed_reservation_cleanup_after_write_is_incomplete(self):
        # A real SQLite authority failure occurs after both outputs are written.
        # It must not be reported as a refusal with no write outcome.
        db = self.pool.store.db

        def authorize(action, first, second, database, trigger):
            if action == sqlite3.SQLITE_TRANSACTION and first == "ROLLBACK":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        def recover_registry():
            db.set_authorizer(None)
            db.rollback()

        self.addCleanup(recover_registry)
        db.set_authorizer(authorize)
        receipt = self.run_operation()
        self.assertEqual(receipt, {
            "result": "incomplete", "writes": True, "outputs": [],
            "reason": "Source transform incomplete"})
        self.assertEqual((self.slot / transform.PATCH).read_bytes(), self.source.expected_patch)
        self.assertEqual((self.slot / transform.LOCK).read_bytes(), self.source.expected_lock)
        self.assertTrue(db.in_transaction)

    def test_manifest_cannot_select_another_checkout_or_generation(self):
        for field, value in (("root", str(self.source.temporary.name)),
                              ("head", "f" * 40), ("generation", "foreign")):
            case = copy.deepcopy(self.manifest)
            case["checkout"][field] = value
            with self.subTest(field=field):
                with self.assertRaises(transform.Refused):
                    self.run_operation(case)
                self.assertFalse(self.pool.store.db.in_transaction)
        self.source.assert_outputs_unchanged()

    def test_reassigned_slot_cannot_authorize_existing_manifest(self):
        self.checkout.peer.execute("UPDATE slots SET attempt='foreign' WHERE path=?",
                                   (str(self.slot),))
        with self.assertRaises(transform.Refused):
            self.run_operation()
        self.source.assert_outputs_unchanged()
        self.assertFalse(self.pool.store.db.in_transaction)


if __name__ == "__main__":
    unittest.main()
