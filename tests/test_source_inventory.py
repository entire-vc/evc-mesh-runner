"""Value-only public-source inventory through real checkout authority."""

import copy
import json
import os
import tarfile
import unittest

from mesh_runner import source_transform as transform
import test_source_checkout as fixtures


class SourceInventoryTests(unittest.TestCase):
    def setUp(self):
        self.checkout = fixtures.SourceCheckoutTests()
        self.checkout.setUp()
        self.addCleanup(self.checkout.doCleanups)
        with self.checkout.hold() as held:
            self.request = {
                "version": 1, "operation": "codex-request-source-inventory-v1",
                "checkout": {"root": str(held.root), "head": held.head,
                             "generation": held.generation}}
        self.source = self.checkout.source

    def inspect(self, request=None):
        return self.inspect_raw(json.dumps(
            self.request if request is None else request).encode())

    def inspect_raw(self, request):
        from mesh_runner.source_inventory import inspect
        return inspect(self.checkout.pool, self.checkout.attempt.id,
                       str(self.checkout.slot), request, metadata=self.checkout.metadata)

    def test_inventory_returns_only_fixed_public_pins_and_missing_postimages(self):
        receipt = self.inspect()
        self.assertEqual(receipt, {
            "result": "inventoried", "writes": False,
            "checkout": self.request["checkout"],
            "archive": self.source.manifest["archive"],
            "files": self.source.manifest["files"],
            "outputs": {name: {"before": value["before"]}
                        for name, value in self.source.manifest["outputs"].items()},
            "missing": ["outputs." + name + ".after"
                        for name in (transform.PATCH, transform.LOCK)]})
        self.source.assert_outputs_unchanged()
        self.assertFalse(self.checkout.store.db.in_transaction)
        # An inventory receipt cannot authorize a plan or write.
        with self.assertRaises(transform.Refused):
            transform.validate(json.dumps(receipt).encode())

    def test_invalid_requests_refuse_before_sql_and_leave_outputs_unchanged(self):
        statements = []
        self.checkout.store.db.set_trace_callback(statements.append)
        self.addCleanup(self.checkout.store.db.set_trace_callback, None)
        cases = []
        for field in ("path", "carrier", "headers", "shell", "code", "url", "files"):
            request = copy.deepcopy(self.request)
            request[field] = "synthetic forbidden input"
            cases.append(request)
        for field in self.request:
            request = copy.deepcopy(self.request)
            del request[field]
            cases.append(request)
        for field, value in (("root", "relative"), ("head", "bad"),
                             ("generation", None)):
            request = copy.deepcopy(self.request)
            request["checkout"][field] = value
            cases.append(request)
        for operation in ("unknown", "codex-request-patch-apply-v1"):
            request = copy.deepcopy(self.request)
            request["operation"] = operation
            cases.append(request)
        for request in cases:
            with self.subTest(request=request), self.assertRaisesRegex(
                    transform.Refused, "^Source inventory refused$"):
                self.inspect(request)
        self.assertEqual(statements, [])
        self.source.assert_outputs_unchanged()

    def test_wire_errors_refuse_before_sql_and_do_not_echo_input(self):
        statements = []
        self.checkout.store.db.set_trace_callback(statements.append)
        self.addCleanup(self.checkout.store.db.set_trace_callback, None)
        for raw in (b"\xff", b"{", b"[]", b'{"version":1,"version":1}',
                    b'{"value":NaN}', b" " * 4097, "synthetic-private-sentinel"):
            with self.subTest(kind=type(raw).__name__), self.assertRaisesRegex(
                    transform.Refused, "^Source inventory refused$"):
                self.inspect_raw(raw)
        self.assertEqual(statements, [])
        self.source.assert_outputs_unchanged()

    def test_reassigned_slot_cannot_authorize_inventory(self):
        self.checkout.peer.execute("UPDATE slots SET attempt='foreign' WHERE path=?",
                                   (str(self.checkout.slot),))
        with self.assertRaisesRegex(transform.Refused, "^Source inventory refused$"):
            self.inspect()
        self.assertFalse(self.checkout.store.db.in_transaction)
        self.source.assert_outputs_unchanged()

    def test_foreign_identity_refuses_without_returning_pins(self):
        for field, value in (("root", "/foreign"), ("head", "b" * 40),
                             ("generation", "foreign")):
            request = copy.deepcopy(self.request)
            request["checkout"][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(
                    transform.Refused, "^Source inventory refused$"):
                self.inspect(request)
        self.source.assert_outputs_unchanged()

    def test_symlink_or_hardlink_cannot_inventory_an_unlisted_file(self):
        target = self.checkout.slot / transform.CANDIDATE / transform.FILES[0]
        original = target.read_bytes()
        sentinel = self.checkout.slot / "unlisted"
        sentinel.write_bytes(b"synthetic-private-sentinel")
        for link in (os.symlink, os.link):
            target.unlink()
            link(sentinel, target)
            with self.subTest(link=link.__name__), self.assertRaisesRegex(
                    transform.Refused, "^Source inventory refused$"):
                self.inspect()
            target.unlink()
            target.write_bytes(original)
        self.assertEqual(sentinel.read_bytes(), b"synthetic-private-sentinel")
        self.assertEqual(self.inspect()["result"], "inventoried")

    def test_archive_members_must_be_unique_regular_and_complete(self):
        name = transform.PREFIX + transform.FILES[0]
        valid = self.source.members
        for members in (valid + [valid[0]], valid[:1],
                        [(name, b"link", tarfile.SYMTYPE), valid[1]]):
            self.source.write(transform.ARCHIVE, self.source.archive(members))
            with self.subTest(members=members), self.assertRaisesRegex(
                    transform.Refused, "^Source inventory refused$"):
                self.inspect()
        self.source.write(transform.ARCHIVE, self.source.archive(valid))
        self.assertEqual(self.inspect()["result"], "inventoried")


if __name__ == "__main__":
    unittest.main()
