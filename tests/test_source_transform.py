"""Real filesystem controls for the public-source planning boundary."""

import copy
import fcntl
import gzip
import hashlib
import io
import json
import os
import resource
import signal
from pathlib import Path
import tarfile
import tempfile
import unittest

from mesh_runner import source_transform as transform


def pin(raw):
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


class SourceTransformTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="source-plan-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.head = "a" * 40
        self.generation = "synthetic-generation-1"
        self.old = b"public old\n"
        self.new = b"public new\n"
        self.members = [(transform.PREFIX + name, self.old, tarfile.REGTYPE)
                        for name in transform.FILES]
        archive = self.archive(self.members)
        self.write(transform.ARCHIVE, archive)
        for name in transform.FILES:
            self.write(transform.CANDIDATE + name, self.new)
        previous_patch = b"previous public patch\n"
        self.write(transform.PATCH, previous_patch)
        lock = {"commit": transform.COMMIT, "source_archive_sha256": pin(archive)["sha256"],
                "production_ready": False, "patches": [
                    {"preserved": "dispatch entry"},
                    {"path": Path(transform.PATCH).name,
                     "sha256": pin(previous_patch)["sha256"], "files": [
                         {"path": name, "base_sha256": pin(self.old)["sha256"],
                          "patched_sha256": "0" * 64} for name in transform.FILES]}]}
        previous_lock = (json.dumps(lock, indent=2) + "\n").encode()
        self.write(transform.LOCK, previous_lock)
        self.expected_patch = "".join(
            f"--- a/{name}\n+++ b/{name}\n@@ -1 +1 @@\n-public old\n+public new\n"
            for name in transform.FILES).encode()
        lock["patches"][1]["sha256"] = pin(self.expected_patch)["sha256"]
        for item in lock["patches"][1]["files"]:
            item["patched_sha256"] = pin(self.new)["sha256"]
        self.expected_lock = (json.dumps(lock, indent=2) + "\n").encode()
        self.manifest = {
            "version": 1, "operation": "codex-request-patch-plan-v1",
            "checkout": {"root": str(self.root), "head": self.head,
                         "generation": self.generation},
            "archive": pin(archive),
            "files": [{"path": name, "base": pin(self.old), "candidate": pin(self.new)}
                      for name in transform.FILES],
            "outputs": {
                transform.PATCH: {"before": pin(previous_patch), "after": pin(self.expected_patch)},
                transform.LOCK: {"before": pin(previous_lock), "after": pin(self.expected_lock)}}}
        self.outputs_before = {name: (self.root / name).read_bytes()
                               for name in (transform.PATCH, transform.LOCK)}

    def write(self, name, raw):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)

    def archive(self, members):
        raw = io.BytesIO()
        with tarfile.open(fileobj=raw, mode="w") as archive:
            for name, body, kind in members:
                member = tarfile.TarInfo(name)
                member.type = kind
                member.size = len(body) if kind == tarfile.REGTYPE else 0
                member.linkname = "outside-public-sentinel" if kind != tarfile.REGTYPE else ""
                archive.addfile(member, io.BytesIO(body) if member.size else None)
        return gzip.compress(raw.getvalue(), mtime=0)

    def prepare(self, manifest=None):
        return transform.prepare(self.root, json.dumps(
            self.manifest if manifest is None else manifest).encode(),
            observed_head=self.head, observed_generation=self.generation)

    def assert_refused(self, manifest=None):
        with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
            self.prepare(manifest)
        self.assert_outputs_unchanged()

    def assert_outputs_unchanged(self):
        for name, before in self.outputs_before.items():
            self.assertEqual((self.root / name).read_bytes(), before)

    def test_prepares_exact_diff_and_lock_without_writes(self):
        planned = self.prepare()
        self.assertEqual(planned.patch, self.expected_patch)
        self.assertEqual(planned.lock, self.expected_lock)
        self.assertEqual(json.loads(planned.lock)["patches"][0],
                         {"preserved": "dispatch entry"})
        self.assertEqual(planned.receipt(), {
            "result": "prepared", "writes": False, "outputs": [
                {"path": name, **pin(raw)} for name, raw in (
                    (transform.PATCH, self.expected_patch), (transform.LOCK, self.expected_lock))]})
        self.assert_outputs_unchanged()

    def test_missing_unknown_and_foreign_manifest_fields_refuse(self):
        cases = []
        for key in self.manifest:
            case = copy.deepcopy(self.manifest)
            del case[key]
            cases.append(case)
        for field in ("shell", "carrier", "url", "headers", "code", "secret_field"):
            case = copy.deepcopy(self.manifest)
            case[field] = "synthetic-forbidden"
            cases.append(case)
        case = copy.deepcopy(self.manifest)
        case["files"][0]["path"] = "../foreign"
        cases.append(case)
        for case in cases:
            with self.subTest(case=case.keys()):
                self.assert_refused(case)

    def test_all_pin_types_and_stale_identity_refuse(self):
        for value in (None, {}, {"bytes": True, "sha256": "a" * 64},
                      {"bytes": -1, "sha256": "a" * 64},
                      {"bytes": 1, "sha256": "A" * 64}):
            case = copy.deepcopy(self.manifest)
            case["files"][0]["candidate"] = value
            self.assert_refused(case)
        for key in ("root", "head", "generation"):
            case = copy.deepcopy(self.manifest)
            case["checkout"][key] += "stale"
            self.assert_refused(case)

    def test_archive_duplicate_link_missing_and_noncanonical_member_refuse(self):
        for members in (self.members + self.members[:1], self.members[1:],
                        [(self.members[0][0], b"", tarfile.SYMTYPE), self.members[1]],
                        [(self.members[0][0], b"", tarfile.LNKTYPE), self.members[1]],
                        [("./" + self.members[0][0], self.old, tarfile.REGTYPE), self.members[1]]):
            raw = self.archive(members)
            self.write(transform.ARCHIVE, raw)
            case = copy.deepcopy(self.manifest)
            case["archive"] = pin(raw)
            self.assert_refused(case)

    def test_changed_candidate_or_preimage_or_expected_postimage_refuses(self):
        for name in (transform.CANDIDATE + transform.FILES[0], transform.ARCHIVE):
            previous = (self.root / name).read_bytes()
            self.write(name, previous + b"drift")
            self.assert_refused()
            self.write(name, previous)
        for name in (transform.PATCH, transform.LOCK):
            for phase in ("before", "after"):
                case = copy.deepcopy(self.manifest)
                case["outputs"][name][phase]["sha256"] = "f" * 64
                self.assert_refused(case)

    def test_symlink_candidate_and_intermediate_directory_refuse(self):
        name = transform.CANDIDATE + transform.FILES[0]
        candidate = self.root / name
        source = self.root / "public-sentinel"
        source.write_bytes(self.new)
        candidate.unlink()
        candidate.symlink_to(source)
        self.assert_refused()
        candidate.unlink()
        candidate.write_bytes(self.new)
        directory = candidate.parent
        relocated = directory.with_name("relocated")
        directory.rename(relocated)
        directory.symlink_to(relocated, target_is_directory=True)
        self.assert_refused()

    def test_hardlinked_candidate_refuses_even_when_pin_matches(self):
        candidate = self.root / (transform.CANDIDATE + transform.FILES[0])
        candidate.unlink()
        sentinel = self.root / "public-sentinel"
        sentinel.write_bytes(self.new)
        os.link(sentinel, candidate)
        self.assert_refused()
        self.assertEqual(sentinel.read_bytes(), self.new)

    def test_duplicate_json_and_raw_errors_are_not_returned(self):
        raw = json.dumps(self.manifest).encode()
        duplicate = raw[:-1] + b', "version": 1}'
        with self.assertRaisesRegex(transform.Refused, "^Source transform refused$"):
            transform.prepare(self.root, duplicate, observed_head=self.head,
                              observed_generation=self.generation)
        (self.root / transform.ARCHIVE).unlink()
        self.assert_refused()

    def apply_manifest(self):
        value = copy.deepcopy(self.manifest)
        value["operation"] = "codex-request-patch-apply-v1"
        return json.dumps(value).encode()

    def observe(self):
        # Synthetic lease fixture, not evidence of installed supervisor authority.
        return self.head, self.generation

    def test_apply_exact_outputs_preserves_modes_and_refuses_replay(self):
        paths = (transform.PATCH, transform.LOCK)
        modes = {name: (self.root / name).stat().st_mode for name in paths}
        result = transform.apply(self.root, self.apply_manifest(), observe=self.observe)
        self.assertEqual(result["result"], "applied")
        for name, raw in ((transform.PATCH, self.expected_patch),
                          (transform.LOCK, self.expected_lock)):
            self.assertEqual((self.root / name).read_bytes(), raw)
            self.assertEqual((self.root / name).stat().st_mode, modes[name])
        self.assertEqual(result["outputs"], [
            {"path": name, **pin(raw)} for name, raw in (
                (transform.PATCH, self.expected_patch), (transform.LOCK, self.expected_lock))])
        with self.assertRaises(transform.Refused):
            transform.apply(self.root, self.apply_manifest(), observe=self.observe)

    def test_lease_change_after_initial_observation_refuses_without_writes(self):
        def observe_then_advance_lease():
            observed = self.observe()
            self.generation = "synthetic-generation-2"
            return observed

        with self.assertRaises(transform.Refused):
            transform.apply(self.root, self.apply_manifest(),
                            observe=observe_then_advance_lease)
        self.assert_outputs_unchanged()

    def test_apply_refuses_locked_output_and_wrong_operation(self):
        with (self.root / transform.LOCK).open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(transform.Refused):
                transform.apply(self.root, self.apply_manifest(), observe=self.observe)
        with self.assertRaises(transform.Refused):
            transform.apply(self.root, json.dumps(self.manifest).encode(), observe=self.observe)
        self.assert_outputs_unchanged()

    def test_replaced_output_inode_refuses_before_writes(self):
        observations = 0

        def observe_then_replace_path():
            nonlocal observations
            observations += 1
            if observations == 2:
                path = self.root / transform.PATCH
                path.rename(path.with_suffix(".held"))
                path.write_bytes(self.outputs_before[transform.PATCH])
            return self.observe()

        with self.assertRaises(transform.Refused):
            transform.apply(self.root, self.apply_manifest(),
                            observe=observe_then_replace_path)
        self.assert_outputs_unchanged()
        self.assertEqual((self.root / transform.PATCH).with_suffix(".held").read_bytes(),
                         self.outputs_before[transform.PATCH])

    def test_input_drift_during_write_restores_outputs(self):
        def observe_and_change_input_after_first_write():
            if (self.root / transform.PATCH).read_bytes() == self.expected_patch:
                self.write(transform.CANDIDATE + transform.FILES[0], b"public drift\n")
            return self.observe()

        result = transform.apply(self.root, self.apply_manifest(),
                                 observe=observe_and_change_input_after_first_write)
        self.assertEqual(result["result"], "restored")
        self.assert_outputs_unchanged()

    def test_lease_change_after_first_write_restores_outputs(self):
        def observe_then_expire_lease():
            if (self.root / transform.PATCH).read_bytes() == self.expected_patch:
                self.generation = "synthetic-generation-2"
            return self.observe()

        result = transform.apply(self.root, self.apply_manifest(),
                                 observe=observe_then_expire_lease)
        self.assertEqual(result["result"], "restored")
        self.assert_outputs_unchanged()

    def test_path_replacement_during_write_is_incomplete_and_preserves_new_inode(self):
        sentinel = b"public replacement must not be overwritten\n"

        def observe_then_replace_path_after_first_write():
            path = self.root / transform.PATCH
            if path.read_bytes() == self.expected_patch:
                path.rename(path.with_suffix(".held"))
                path.write_bytes(sentinel)
            return self.observe()

        result = transform.apply(self.root, self.apply_manifest(),
                                 observe=observe_then_replace_path_after_first_write)
        self.assertEqual(result["result"], "incomplete")
        self.assertEqual(result["outputs"], [])
        self.assertEqual((self.root / transform.PATCH).read_bytes(), sentinel)
        self.assertEqual((self.root / transform.LOCK).read_bytes(),
                         self.outputs_before[transform.LOCK])

    def test_in_place_drift_during_write_is_not_overwritten_by_restore(self):
        sentinel = b"public in-place drift must not be overwritten\n"

        def observe_then_change_written_bytes():
            path = self.root / transform.PATCH
            if path.read_bytes() == self.expected_patch:
                path.write_bytes(sentinel)
            return self.observe()

        result = transform.apply(self.root, self.apply_manifest(),
                                 observe=observe_then_change_written_bytes)
        self.assertEqual(result["result"], "incomplete")
        self.assertEqual(result["outputs"], [])
        self.assertEqual((self.root / transform.PATCH).read_bytes(), sentinel)

    def apply_with_file_limit(self, limit):
        # Real kernel write failure in an isolated child; no transform mocks.
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
            resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
            try:
                result = transform.apply(self.root, self.apply_manifest(), observe=self.observe)
                os.write(write_fd, json.dumps(result).encode())
            finally:
                os._exit(0)
        os.close(write_fd)
        try:
            with os.fdopen(read_fd, "rb") as stream:
                raw = stream.read(64 * 1024)
        finally:
            _, status = os.waitpid(pid, 0)
        self.assertEqual(status, 0)
        return json.loads(raw)

    def test_partial_first_write_restores_both_preimages(self):
        result = self.apply_with_file_limit(len(self.expected_patch) - 1)
        self.assertEqual(result["result"], "restored")
        self.assert_outputs_unchanged()

    def test_unconfirmed_restore_returns_incomplete_without_success_fields(self):
        result = self.apply_with_file_limit(len(self.expected_lock) - 1)
        self.assertEqual(result, {"result": "incomplete", "writes": True,
                                 "outputs": [], "reason": "Source transform incomplete"})


if __name__ == "__main__":
    unittest.main()
