"""Real Git and SQLite tests for the owner-preserving request boundary."""
import copy
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import uuid4

from mesh_runner import ops_prechange as review
from mesh_runner import ops_prechange_gate as admission
from mesh_runner import ops_prechange_worker as worker
from mesh_runner.adapters.base import Launch
from mesh_runner.config import load


OWNER = "11111111-1111-4111-8111-111111111111"
REVIEWER = "22222222-2222-4222-8222-222222222222"
PROJECT = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
WORKSPACE = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
TASK = "00000001-1111-4111-8111-111111111111"
STATUS = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
SESSION = "00000002-1111-4111-8111-111111111111"
COMMENT = "00000003-1111-4111-8111-111111111111"
EVIDENCE_TASK = "00000004-1111-4111-8111-111111111111"
EVIDENCE_PROJECT = "00000005-1111-4111-8111-111111111111"
LEAD = "00000006-1111-4111-8111-111111111111"
UNCONFIGURED_AGENT = "00000007-1111-4111-8111-111111111111"
CODEX_STARTUP = (f'{{"type":"thread.started","thread_id":"{SESSION}"}}\n'
                 '{"type":"turn.started"}\n').encode()


def card():
    return dict(id=TASK, project_id=PROJECT, workspace_id=WORKSPACE,
                assignee_id=OWNER, assignee_type="agent", status_id=STATUS,
                title="Install a pinned source", description="Review before executing.",
                labels=["kind:ops"], created_by=OWNER, created_by_type="agent")


def statuses(category="in_progress"):
    return [dict(id=STATUS, category=category)]


def assignment():
    return dict(lane="reviewer", agent_id=REVIEWER, family="claude",
                profile_id="claude/subscription", author_family="codex", reason="cross-family")


class Repository(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.repo = self.root / "repository"
        self.repo.mkdir()
        self.git("init", "-b", "main")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        (self.repo / "install.py").write_text("raise SystemExit('disabled')\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: disabled installer")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.files = {"install.py": hashlib.sha256((self.repo / "install.py").read_bytes()).hexdigest()}

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args],
                                       stderr=subprocess.DEVNULL, text=True)

    def unit(self):
        pins, _, _ = review.subject(self.repo, self.commit, self.files)
        return dict(version=1, type=review.MODE, source=review.source(card(), statuses()),
                    subject=pins, criteria="Disabled by default; no execution during review.")

    def merge_candidate(self, content="raise SystemExit('still disabled')\n"):
        base = self.commit
        self.git("switch", "-c", "candidate")
        (self.repo / "install.py").write_text(content)
        (self.repo / "side.txt").write_text("outside the review scope\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: candidate changes")
        self.git("switch", "main")
        self.git("merge", "--no-ff", "candidate", "-m", "test: merge candidate")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.files["install.py"] = hashlib.sha256((self.repo / "install.py").read_bytes()).hexdigest()
        return base


class SourceTests(unittest.TestCase):
    def test_only_active_agent_owned_operations(self):
        original = card()
        baseline = review.source(original, statuses())
        self.assertEqual(baseline["assignee_id"], OWNER)
        for category in ("review", "done", "cancelled", "backlog"):
            with self.subTest(category=category), self.assertRaises(review.Refused):
                review.source(original, statuses(category))
        for change in (dict(assignee_type="user"), dict(labels=[]), dict(completion_signal=True),
                       dict(completed_at="2026-01-01"), dict(status_id=str(uuid4()))):
            with self.subTest(change=change), self.assertRaises(review.Refused):
                review.source(dict(original, **change), statuses())

    def test_source_pins_allow_comments_but_reject_owner_stage_author_or_scope_change(self):
        original = card()
        baseline = review.source(original, statuses())
        review.same_source(baseline, dict(original, version=123, checkout_generation=42), statuses())
        for key, value in (("assignee_id", REVIEWER), ("description", "changed"),
                           ("created_by", REVIEWER), ("input_revision", 2),
                           ("labels", ["kind:ops", "scope:extra"])):
            with self.subTest(key=key), self.assertRaisesRegex(review.Refused, "source-changed"):
                review.same_source(baseline, dict(original, **{key: value}), statuses())
        with self.assertRaises(review.Refused):
            review.same_source(baseline, original, statuses("review"))

    def test_label_order_and_api_representation_do_not_stale_the_source(self):
        original = dict(card(), labels=["kind:ops", "fleet"])
        baseline = review.source(original, statuses())
        review.same_source(baseline, dict(original, labels=[{"name": "fleet"},
                           {"name": "kind:ops"}]), statuses())

    def test_selector_independence_family_and_profile_are_not_operator_overrides(self):
        plan = dict(lane="reviewer", reason="cross-family", author_family="codex",
                    reviewer_runtime=dict(family="claude", profile_id="claude/subscription"))
        who = dict(id=REVIEWER, name="reviewer")
        self.assertEqual(review.selection(plan, OWNER, who, "reviewer"), assignment())
        for bad in (dict(who, id=OWNER), dict(who, name="other")):
            with self.assertRaises(review.Refused):
                review.selection(plan, OWNER, bad, "reviewer")
        for change in (dict(reason="manual"), dict(lane="other"), dict(author_family=""),
                       dict(reviewer_runtime=dict(family="codex", profile_id="codex/subscription")),
                       dict(reviewer_runtime=dict(family="claude", profile_id=""))):
            with self.subTest(change=change), self.assertRaises(review.Refused):
                review.selection(dict(plan, **change), OWNER, who, "reviewer")
        same = dict(plan, reason="same-family: other-unavailable",
                    reviewer_runtime=dict(family="codex", profile_id="codex/subscription"))
        self.assertEqual(review.selection(same, OWNER, who, "reviewer")["reason"], same["reason"])


class SubjectTests(Repository):
    def test_explicit_base_reads_complete_merge_diff_for_literal_files(self):
        base = self.merge_candidate()
        legacy, _, legacy_diff = review.subject(self.repo, self.commit, self.files)
        self.assertNotIn("base_commit", legacy)
        self.assertNotIn("still disabled", legacy_diff)
        expected = self.git("diff", "--full-index", base, self.commit, "--", "install.py")
        pins, contents, diff = review.subject(self.repo, self.commit, self.files, base_commit=base)
        self.assertEqual(diff, expected)
        self.assertIn("+raise SystemExit('still disabled')", diff)
        self.assertNotIn("side.txt", diff)
        self.assertEqual(contents, {"install.py": "raise SystemExit('still disabled')\n"})
        self.assertEqual(pins, dict(legacy, base_commit=base,
                                    diff_sha256=hashlib.sha256(expected.encode()).hexdigest()))

    def test_explicit_base_must_be_a_full_strict_ancestor_commit(self):
        self.merge_candidate()
        tree = self.git("rev-parse", "HEAD^{tree}").strip()
        unrelated = self.git("commit-tree", tree, "-m", "test: disconnected commit").strip()
        for base in ("HEAD", self.commit[:12], self.commit, tree, unrelated, "0" * 40):
            with self.subTest(base=base), self.assertRaisesRegex(review.Refused, "base"):
                review.subject(self.repo, self.commit, self.files, base_commit=base)

    def test_legacy_allows_larger_subject_with_the_original_commit_show(self):
        self.merge_candidate("#" * (272 * 1024) + "\n")
        side_commit = self.git("rev-parse", "candidate").strip()
        expected = self.git("show", "--format=fuller", "--no-ext-diff", "--no-textconv",
                            side_commit, "--", "install.py")
        pins, files, diff = review.subject(self.repo, side_commit, self.files)
        total = len(files["install.py"].encode()) + len(diff.encode())
        self.assertGreater(total, 512 * 1024)
        self.assertLessEqual(total, 576 * 1024)
        self.assertEqual(diff, expected)
        self.assertEqual(pins, dict(repository=str(self.repo), commit=side_commit, files=self.files,
                                    diff_sha256=hashlib.sha256(expected.encode()).hexdigest()))

    def test_explicit_base_accepts_all_ten_files_above_the_legacy_limit(self):
        expected = {}
        for i in range(9):
            name = f"module_{i}.py"
            expected[name] = f"# source {i}\n" * 10_000
            (self.repo / name).write_text(expected[name])
            self.files[name] = hashlib.sha256(expected[name].encode()).hexdigest()
        self.git("add", ".")
        self.git("commit", "-m", "test: pre-existing review sources")
        self.commit = self.git("rev-parse", "HEAD").strip()
        expected["install.py"] = "raise SystemExit('still disabled')\n"
        base = self.merge_candidate(expected["install.py"])

        pins, contents, diff = review.subject(self.repo, self.commit, self.files, base_commit=base)
        expected_diff = self.git("diff", "--full-index", base, self.commit, "--", *self.files)
        self.assertEqual(diff, expected_diff)
        self.assertEqual(contents, expected)
        self.assertEqual(pins, dict(repository=str(self.repo), commit=self.commit, base_commit=base,
                                    files=self.files, diff_sha256=hashlib.sha256(expected_diff.encode()).hexdigest()))
        with self.assertRaisesRegex(review.Refused, "subject-too-large"):
            review.subject(self.repo, self.commit, self.files)

    def test_both_diff_modes_refuse_subjects_above_the_combined_limit(self):
        base = self.merge_candidate("#" * (272 * 1024) + "\n")
        _, files, diff = review.subject(self.repo, self.commit, self.files, base_commit=base)
        self.assertGreater(len(files["install.py"].encode()) + len(diff.encode()), 512 * 1024)
        overflow_base = self.commit
        (self.repo / "install.py").write_text("#" * (480 * 1024) + "\n")
        self.git("commit", "-am", "test: exceeds explicit subject budget")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.files["install.py"] = hashlib.sha256((self.repo / "install.py").read_bytes()).hexdigest()
        for diff_base in (None, overflow_base):
            with self.subTest(base=diff_base), self.assertRaisesRegex(review.Refused, "subject-too-large"):
                review.subject(self.repo, self.commit, self.files, base_commit=diff_base)

    def test_larger_subject_budget_does_not_raise_per_file_limit(self):
        base = self.merge_candidate("#" * (512 * 1024) + "\n")
        for diff_base in (None, base):
            with self.subTest(base=diff_base), self.assertRaisesRegex(review.Refused, "git-input-unavailable"):
                review.subject(self.repo, self.commit, self.files, base_commit=diff_base)

    def test_unrelated_commits_can_advance_but_all_relevant_bytes_must_match(self):
        before = self.unit()["subject"]
        (self.repo / "other.txt").write_text("unrelated\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: unrelated advancement")
        self.assertNotEqual(self.commit, self.git("rev-parse", "HEAD").strip())
        self.assertEqual(self.unit()["subject"], before)
        (self.repo / "install.py").write_text("print('changed')\n")
        with self.assertRaisesRegex(review.Refused, "subject-stale"):
            self.unit()
        self.git("add", "install.py")
        (self.repo / "install.py").write_text("raise SystemExit('disabled')\n")
        with self.assertRaisesRegex(review.Refused, "subject-stale"):
            self.unit()
        self.git("restore", "--staged", "install.py")
        self.assertEqual(self.unit()["subject"], before)
        (self.repo / "install.py").write_text("print('changed')\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: changed current head")
        self.git("show", f"{self.commit}:install.py")  # The old commit still exists.
        with self.assertRaisesRegex(review.Refused, "subject-stale"):
            self.unit()

    def test_bad_pins_symlinks_paths_non_commit_and_non_ancestor_refuse(self):
        for commit, files in (("HEAD", self.files), (None, self.files),
                              (self.git("rev-parse", "HEAD:install.py").strip(), self.files),
                              (self.commit, {"../install.py": "a" * 64}),
                              (self.commit, {"install.py": "a" * 64})):
            with self.subTest(commit=commit, files=files), self.assertRaises(review.Refused):
                review.subject(self.repo, commit, files)
        (self.repo / "install.py").unlink()
        (self.repo / "install.py").symlink_to(self.repo / "other.txt")
        (self.repo / "other.txt").write_text("raise SystemExit('disabled')\n")
        with self.assertRaisesRegex(review.Refused, "unsafe-subject"):
            self.unit()

    def test_literal_pathspec_not_a_pattern(self):
        name = "[source]*.py"
        (self.repo / name).write_text("# literal file\n")
        (self.repo / "source-other.py").write_text("# must not be included\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: literal paths")
        head = self.git("rev-parse", "HEAD").strip()
        sha = hashlib.sha256((self.repo / name).read_bytes()).hexdigest()
        pins, contents, diff = review.subject(self.repo, head, {name: sha})
        self.assertEqual(list(contents), [name])
        self.assertNotIn("must not be included", diff)
        self.assertEqual(pins["files"], {name: sha})


class LedgerTests(Repository):
    def ledger(self):
        ledger = review.Ledger(self.root / "requests.sqlite3")
        self.addCleanup(ledger.close)
        return ledger

    def native_receipt(self, ledger, rid):
        native = ledger.gate_intent(rid, "reserve", "f" * 64)
        ledger.gate_receipt(rid, "reserve", dict(RES_ID="reservation", RES_PROFILE=assignment()["profile_id"],
                           RES_BACKEND="local", ACCOUNT_CAPACITY_READY="1"), True)
        ledger.gate_intent(rid, "admit", "f" * 64)
        ledger.gate_receipt(rid, "admit", dict(RES_CONSUMED="1", RES_GENERATION=native["lease_id"]), True)
        ledger.bind_runtime(rid, dict(family=assignment()["family"], profile_id=assignment()["profile_id"]))
        ledger.spawned(rid, 10)
        ledger.gate_intent(rid, "end", "f" * 64)
        ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)

    def test_replay_survives_reopen_and_never_reselects_or_relaunches(self):
        unit = self.unit()
        first = self.ledger().assign(unit, assignment())
        second = self.ledger()
        self.assertEqual(second.assign(unit, dict(assignment(), lane="other")), first)
        second.claim(first["id"])
        with self.assertRaisesRegex(review.Refused, "already-consumed"):
            self.ledger().claim(first["id"])
        self.assertEqual(second.existing(unit)["state"], "launch-intent")

    def test_changed_source_cannot_create_second_concurrent_request(self):
        ledger = self.ledger()
        unit = self.unit()
        ledger.assign(unit, assignment())
        for changed in (dict(unit, criteria="Different review."),
                        dict(unit, source=dict(unit["source"], context_sha256="f" * 64))):
            with self.assertRaisesRegex(review.Refused, "already-active"):
                self.ledger().assign(changed, assignment())

    def test_native_result_needs_claim_and_selected_identity_and_one_exact_comment(self):
        ledger = self.ledger()
        row = ledger.assign(self.unit(), assignment())
        rid = row["id"]
        with self.assertRaisesRegex(review.Refused, "without-launch"):
            ledger.save_result(rid, REVIEWER, SESSION, "SHIP\nChecked the disabled path.")
        ledger.claim(rid)
        with self.assertRaisesRegex(review.Refused, "reviewer-mismatch"):
            ledger.save_result(rid, OWNER, SESSION, "SHIP")
        with self.assertRaisesRegex(review.Refused, "without-native-receipt"):
            ledger.save_result(rid, REVIEWER, SESSION, "SHIP")
        self.native_receipt(ledger, rid)
        row = ledger.save_result(rid, REVIEWER, SESSION, "SHIP\nChecked the disabled path.")
        self.assertEqual(self.ledger().save_result(rid, REVIEWER, SESSION, row["verdict"]), row)
        with self.assertRaisesRegex(review.Refused, "already-recorded"):
            ledger.save_result(rid, REVIEWER, SESSION, "DO-NOT-SHIP\nChanged verdict.")
        comment = dict(id=COMMENT, body=review.result_body(row), author_id=REVIEWER)
        for changed in (dict(comment, author_id=OWNER), dict(comment, body="Verify: SHIP")):
            with self.assertRaisesRegex(review.Refused, "comment-mismatch"):
                ledger.delivered(rid, changed)
        completed = ledger.delivered(rid, comment)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(ledger.delivered(rid, comment), completed)
        with self.assertRaisesRegex(review.Refused, "comment-mismatch"):
            ledger.delivered(rid, dict(comment, id=str(uuid4())))

    def test_no_operator_verdict_or_corrupt_request(self):
        ledger = self.ledger()
        row = ledger.assign(self.unit(), assignment())
        ledger.claim(row["id"])
        for session, verdict in (("fake", "SHIP"), (SESSION, "looks good"), (SESSION, "\nSHIP")):
            with self.assertRaises(review.Refused):
                ledger.save_result(row["id"], REVIEWER, session, verdict)
        changed = copy.deepcopy(row["unit"])
        changed["subject"]["commit"] = "f" * 40
        ledger.db.execute("UPDATE requests SET unit=? WHERE id=?", (review.canonical(changed), row["id"]))
        with self.assertRaisesRegex(review.Refused, "request-corrupt"):
            ledger.get(row["id"])

    def test_ledger_requires_private_regular_file(self):
        path = self.root / "public.sqlite3"
        path.touch(mode=0o644)
        path.chmod(0o644)
        with self.assertRaisesRegex(review.Refused, "unsafe-ledger"):
            review.Ledger(path)

    def test_native_lease_survives_reopen_without_a_mesh_checkout(self):
        ledger = self.ledger()
        row = ledger.assign(self.unit(), assignment())
        ledger.claim(row["id"])
        native = ledger.native(row["id"])
        self.assertNotEqual(native["lease_id"], SESSION)
        self.assertEqual(self.ledger().native(row["id"]), native)
        self.assertNotIn("checkout", review.canonical(native))
        with self.assertRaisesRegex(review.Refused, "without-admission"):
            ledger.spawned(row["id"], 10)

    def test_account_phases_are_durable_and_uncertain_admit_is_not_retried(self):
        ledger = self.ledger()
        rid = ledger.assign(self.unit(), assignment())["id"]
        ledger.claim(rid)
        ledger.gate_intent(rid, "reserve", "f" * 64)
        with self.assertRaisesRegex(review.Refused, "already-consumed"):
            self.ledger().gate_intent(rid, "reserve", "f" * 64)
        pointer = dict(RES_ID="reservation", RES_PROFILE=assignment()["profile_id"],
                       RES_BACKEND="local", ACCOUNT_CAPACITY_READY="1")
        ledger.gate_receipt(rid, "reserve", pointer, True)
        with self.assertRaisesRegex(review.Refused, "gate-changed"):
            ledger.gate_intent(rid, "admit", "e" * 64)
        ledger.gate_intent(rid, "admit", "f" * 64)
        ledger.gate_receipt(rid, "admit", {}, False)
        with self.assertRaisesRegex(review.Refused, "already-consumed"):
            ledger.gate_intent(rid, "admit", "f" * 64)
        # A failed/uncertain admission must still be able to release its pointer.
        ledger.fail(rid, "native-account-gate-refused")
        ledger.gate_intent(rid, "end", "f" * 64)
        ledger.gate_receipt(rid, "end", {}, False)
        self.assertFalse(ledger.native(rid)["released"])
        ledger.gate_intent(rid, "end", "f" * 64)
        ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.assertTrue(ledger.native(rid)["released"])
        with self.assertRaisesRegex(review.Refused, "lease-released"):
            ledger.gate_intent(rid, "reserve", "f" * 64)

    def test_changed_admit_pointer_cannot_replace_the_reservation_to_release(self):
        ledger = self.ledger()
        rid = ledger.assign(self.unit(), assignment())["id"]
        ledger.claim(rid)
        native = ledger.gate_intent(rid, "reserve", "f" * 64)
        ledger.gate_receipt(rid, "reserve", dict(RES_ID="original", RES_BACKEND="local",
                            RES_PROFILE=assignment()["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        ledger.gate_intent(rid, "admit", "f" * 64)
        result = ledger.gate_receipt(rid, "admit", dict(RES_ID="different", RES_CONSUMED="1",
                                     RES_GENERATION=native["lease_id"]), True)
        self.assertEqual(result["phase"], "admit-uncertain")
        self.assertEqual(result["gate"]["RES_ID"], "original")
        with self.assertRaisesRegex(review.Refused, "without-admission"):
            ledger.spawned(rid, 10)
        ledger.gate_intent(rid, "end", "f" * 64)
        for output in ({}, {"RES_ID": "different", "RELEASE_CONFIRMED": "1"}):
            result = ledger.gate_receipt(rid, "end", output, True)
            self.assertEqual(result["phase"], "end-uncertain")
            self.assertEqual(result["gate"]["RES_ID"], "original")
            self.assertNotIn("RELEASE_CONFIRMED", result["gate"])
            self.assertFalse(result["released"])
            ledger.gate_intent(rid, "end", "f" * 64)
        result = ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.assertEqual(result["phase"], "end-done")
        self.assertTrue(result["released"])

    def test_only_exact_local_profile_and_native_lease_can_launch(self):
        ledger = self.ledger()
        for backend, profile in (("server", assignment()["profile_id"]),
                                 ("local", "other/subscription"), ("local", assignment()["profile_id"])):
            unit = dict(self.unit(), criteria=backend + profile)
            rid = ledger.assign(unit, assignment())["id"]
            ledger.claim(rid)
            native = ledger.gate_intent(rid, "reserve", "f" * 64)
            ledger.gate_receipt(rid, "reserve", dict(RES_ID="reservation", RES_PROFILE=profile,
                                 RES_BACKEND=backend, ACCOUNT_CAPACITY_READY="1"), True)
            if backend == "server" or profile != assignment()["profile_id"]:
                with self.assertRaisesRegex(review.Refused, "binding-mismatch"):
                    ledger.gate_intent(rid, "admit", "f" * 64)
                ledger.fail(rid, "refused")
                # A refusal does not discard an unresolved capacity pointer.
                with self.assertRaisesRegex(review.Refused, "already-active"):
                    ledger.assign(dict(unit, criteria="changed"), assignment())
                ledger.gate_intent(rid, "end", "f" * 64)
                ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)
                continue
            ledger.gate_intent(rid, "admit", "f" * 64)
            ledger.gate_receipt(rid, "admit", dict(RES_CONSUMED="1", RES_GENERATION=SESSION), True)
            with self.assertRaisesRegex(review.Refused, "without-admission"):
                ledger.spawned(rid, 10)
            ledger.db.execute("UPDATE native_leases SET gate=json_set(gate,'$.RES_GENERATION',?) "
                              "WHERE request_id=?", (native["lease_id"], rid))
            ledger.spawned(rid, 10)
            with self.assertRaisesRegex(review.Refused, "without-admission"):
                ledger.spawned(rid, 11)

    def test_concurrent_claim_has_exactly_one_native_lease(self):
        ledger = self.ledger()
        rid = ledger.assign(self.unit(), assignment())["id"]
        barrier = threading.Barrier(3)
        results = []

        def claim():
            other = review.Ledger(ledger.path)
            try:
                barrier.wait(timeout=10)
                other.claim(rid)
                results.append("claimed")
            except review.Refused:
                results.append("refused")
            finally:
                other.close()

        threads = [threading.Thread(target=claim) for _ in range(2)]
        for thread in threads:
            thread.start()
        barrier.wait(timeout=10)
        for thread in threads:
            thread.join(timeout=15)
            self.assertFalse(thread.is_alive())
        self.assertCountEqual(results, ["claimed", "refused"])
        self.assertEqual(ledger.db.execute("SELECT count(*) FROM native_leases").fetchone()[0], 1)

    def test_unknown_reserve_blocks_new_intent_even_without_pointer(self):
        ledger, unit = self.ledger(), self.unit()
        rid = ledger.assign(unit, assignment())["id"]
        ledger.claim(rid)
        ledger.gate_intent(rid, "reserve", "f" * 64)
        ledger.fail(rid, "worker-interrupted")
        with self.assertRaisesRegex(review.Refused, "already-active"):
            ledger.assign(dict(unit, criteria="New criteria cannot bypass uncertainty."), assignment())

    def test_request_lock_prevents_recovery_racing_a_worker(self):
        ledger = self.ledger()
        rid = ledger.assign(self.unit(), assignment())["id"]
        other = self.ledger()
        with ledger.worker_lock(rid):
            with self.assertRaisesRegex(review.Refused, "worker-active"):
                with other.worker_lock(rid):
                    self.fail("second worker entered")
        with other.worker_lock(rid):
            self.assertEqual(other.get(rid)["state"], "assigned")

    def complete(self, ledger, row, verdict):
        rid = row["id"]
        ledger.claim(rid)
        self.native_receipt(ledger, rid)
        row = ledger.save_result(rid, REVIEWER, SESSION, verdict)
        return ledger.delivered(rid, dict(id=COMMENT, body=review.result_body(row), author_id=REVIEWER))

    def test_one_new_evidence_request_after_delivered_blocked_even_in_parallel(self):
        ledger, unit = self.ledger(), self.unit()
        first = self.complete(ledger, ledger.assign(unit, assignment()), "BLOCKED")
        self.assertEqual(self.ledger().assign(unit, assignment()), first)
        with self.assertRaisesRegex(review.Refused, "already-reviewed"):
            ledger.assign(dict(unit, criteria="Different criteria."), assignment())

        barrier = threading.Barrier(3)
        def submit(value):
            item = dict(kind="comment", id=str(uuid4()), author_id=REVIEWER, author_name="reviewer",
                        created_at="2026-01-01T00:00:00Z", sha256=hashlib.sha256(value.encode()).hexdigest())
            candidate = dict(unit, evidence=[dict(item, content=value)],
                             evidence_sha256=review.digest([item]))
            other = review.Ledger(ledger.path)
            try:
                barrier.wait(timeout=10)
                row = other.assign(candidate, assignment())
                self.assertEqual(other.assign(candidate, assignment()), row)
                return row
            except review.Refused as exc:
                return str(exc)
            finally:
                other.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = [pool.submit(submit, value) for value in ("one", "two")]
            barrier.wait(timeout=10)
            results = [attempt.result(timeout=10) for attempt in attempts]
        winner, = [result for result in results if isinstance(result, dict)]
        self.assertTrue(any("already" in result for result in results if isinstance(result, str)))
        completed = self.complete(ledger, winner, "BLOCKED")
        self.assertEqual(ledger.assign(winner["unit"], assignment()), completed)
        changed = dict(winner["unit"], criteria="Different again.",
                       subject=dict(unit["subject"], repository="/another/checkout"))
        with self.assertRaisesRegex(review.Refused, "already-reviewed"):
            ledger.assign(changed, assignment())

    def test_completed_subject_cannot_get_second_verdict_by_changing_criteria(self):
        ledger, unit = self.ledger(), self.unit()
        rid = ledger.assign(unit, assignment())["id"]
        ledger.claim(rid)
        self.native_receipt(ledger, rid)
        row = ledger.save_result(rid, REVIEWER, SESSION, "SHIP")
        ledger.delivered(rid, dict(id=COMMENT, body=review.result_body(row), author_id=REVIEWER))
        with self.assertRaisesRegex(review.Refused, "already-reviewed"):
            ledger.assign(dict(unit, criteria="Different criteria."), assignment())


class GateProtocolTests(unittest.TestCase):
    def test_gate_output_never_exports_arbitrary_values(self):
        self.assertEqual(admission.outputs("private log\nUNRELATED=value\nRES_ID=1\nRES_ID=1\n"),
                         {"RES_ID": "1"})
        self.assertEqual(admission.outputs('{"RES_ID": "2", "UNRELATED": "ignored"}'),
                         {"RES_ID": "2"})
        self.assertEqual(admission.outputs('{"values": {"RES_ID": "3"}}'),
                         {"RES_ID": "3"})
        with self.assertRaisesRegex(review.Refused, "invalid-native-gate-output"):
            admission.outputs("RES_PROFILE=one\nRES_PROFILE=two\n")
        with self.assertRaisesRegex(review.Refused, "invalid-native-gate-output"):
            admission.outputs('{"RES_ID": 123}')

    def test_only_configured_regular_python_gate_pair_is_supported(self):
        with tempfile.TemporaryDirectory() as temp:
            script = Path(temp).resolve() / "gate.py"
            script.write_text("# configured executable boundary\n")
            command = [sys.executable, str(script)]
            lane = SimpleNamespace(start_gate_command=command, turn_end_command=command)
            path, code, sha = admission.configured_gate(lane)
            self.assertEqual(path, script)
            self.assertEqual(hashlib.sha256(code).hexdigest(), sha)
            lane.turn_end_command = [*command, "extra"]
            with self.assertRaisesRegex(review.Refused, "protocol-unsupported"):
                admission.configured_gate(lane)
            lane.turn_end_command = command
            script.chmod(0o666)
            with self.assertRaisesRegex(review.Refused, "unsafe-native-gate"):
                admission.configured_gate(lane)


class HTTPRepository(Repository):
    """Only the HTTP service and selector executable are external fixtures."""

    def setUp(self):
        super().setUp()
        self.source = card()
        self.source.pop("workspace_id")  # The real task endpoint omits this field.
        self.calls = []
        self.workspace = WORKSPACE
        self.reviewer_id = REVIEWER
        self.comments = []
        self.other_comments = []
        self.other_workspace = WORKSPACE
        self.extra_tasks = {}
        self.extra_comments = {}
        self.reservations = {}
        self.comment_keys = set()
        self.post_stamps = None
        self.artifact = None
        self.artifact_bytes = b""
        self.permits = []
        self.permit_override = {}
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                fixture.calls.append(("GET", self.path))
                path = urlsplit(self.path).path
                task_read = next((task for tid, task in fixture.extra_tasks.items()
                                  if path == f"/api/v1/tasks/{tid}"), None)
                comments = next((rows for tid, rows in fixture.extra_comments.items()
                                 if path == f"/api/v1/tasks/{tid}/comments"), None)
                reservation = fixture.reservations.get(path)
                if path != "/storage" and self.headers.get("X-Agent-Key") not in {
                    "fixture-owner-key", "fixture-reviewer-key",
                }:
                    self.send_error(401)
                    return
                if self.path == "/api/v1/agents/me":
                    owner = self.headers.get("X-Agent-Key") == "fixture-owner-key"
                    data = dict(id=OWNER if owner else fixture.reviewer_id,
                                name="owner" if owner else "reviewer", workspace_id=WORKSPACE)
                elif self.path == f"/api/v1/tasks/{TASK}":
                    data = fixture.source
                elif path == f"/api/v1/tasks/{EVIDENCE_TASK}":
                    data = dict(id=EVIDENCE_TASK, project_id=EVIDENCE_PROJECT)
                elif self.path == f"/api/v1/projects/{PROJECT}":
                    data = dict(id=PROJECT, workspace_id=fixture.workspace)
                elif path == f"/api/v1/projects/{EVIDENCE_PROJECT}":
                    data = dict(id=EVIDENCE_PROJECT, workspace_id=fixture.other_workspace)
                elif self.path == f"/api/v1/projects/{PROJECT}/statuses":
                    data = dict(items=statuses())
                elif path == f"/api/v1/tasks/{TASK}/comments":
                    data = dict(items=fixture.comments, total_pages=1)
                elif path == f"/api/v1/tasks/{EVIDENCE_TASK}/comments":
                    data = dict(items=fixture.other_comments, total_pages=1)
                elif task_read is not None:
                    data = task_read
                elif comments is not None:
                    data = dict(items=comments, total_pages=1)
                elif reservation is not None:
                    if (self.headers["X-Agent-Key"] != "fixture-reviewer-key"
                            or urlsplit(self.path).query != f"resource_owner_workspace_id={WORKSPACE}"):
                        self.send_error(403)
                        return
                    data = reservation
                elif fixture.artifact and path == f"/api/v1/artifacts/{fixture.artifact['id']}":
                    data = dict(artifact=fixture.artifact)
                elif fixture.artifact and path == f"/api/v1/artifacts/{fixture.artifact['id']}/download":
                    data = dict(url=f"{fixture.cfg.mesh_url}/storage")
                elif path == f"/api/v1/workspaces/{WORKSPACE}/team":
                    data = dict(agents=[dict(id=REVIEWER, name="reviewer")], humans=[])
                elif path == f"/api/v1/workspaces/{WORKSPACE}/agents":
                    data = dict(items=[dict(id=LEAD, name="lead"), dict(id=OWNER, name="owner"),
                                       dict(id=REVIEWER, name="reviewer"),
                                       dict(id=UNCONFIGURED_AGENT, name="unconfigured")])
                elif path == "/storage":
                    if self.headers.get("X-Agent-Key") or self.headers.get("Authorization"):
                        self.send_error(400)
                        return
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(fixture.artifact_bytes)
                    return
                else:
                    self.send_error(404)
                    return
                payload = json.dumps(data).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self):
                fixture.calls.append(("POST", self.path))
                permit_path = (f"/api/v1/workspaces/{WORKSPACE}/runtime/bindings/reviewer/"
                               f"ops-prechange-assignments?resource_owner_workspace_id={WORKSPACE}")
                if self.path == permit_path:
                    if self.headers.get("X-Agent-Key") != "fixture-owner-key":
                        self.send_error(403)
                        return
                    data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    fixture.permits.append(data)
                    expiry = (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()
                    result = dict(data, owner_id=OWNER, generation=5, expires_at=expiry)
                    result.update(fixture.permit_override)
                    payload = json.dumps(result).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                task_id = self.path.removeprefix("/api/v1/tasks/").removesuffix("/comments")
                if self.path != f"/api/v1/tasks/{task_id}/comments" or (
                        task_id != TASK and task_id not in fixture.extra_comments):
                    self.send_error(405)
                    return
                rows = fixture.comments if task_id == TASK else fixture.extra_comments[task_id]
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                key = self.headers.get("Idempotency-Key")
                if key not in fixture.comment_keys:
                    fixture.comment_keys.add(key)
                    owner = self.headers.get("X-Agent-Key") == "fixture-owner-key"
                    stamp = next(fixture.post_stamps) if fixture.post_stamps else "2026-01-01T00:01:00Z"
                    rows.append(dict(id=str(uuid4()), task_id=task_id, body=data["body"],
                        created_at=stamp, updated_at=stamp, metadata=data.get("metadata", {}),
                        author_type="agent", author_name="owner" if owner else "reviewer",
                        author_id=OWNER if owner else fixture.reviewer_id))
                payload = json.dumps(rows[-1] if rows else {"idempotent_reused": True}).encode()
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_PATCH = do_POST
            do_DELETE = do_POST

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        selector = self.root / "selector.py"
        selector.write_text("import json,sys\n"
                            f"assert sys.argv[1:] == [{PROJECT!r}, 'owner', '--task-id', {TASK!r}]\n"
                            f"print(json.dumps({dict(lane='reviewer', reason='cross-family', author_family='codex', reviewer_runtime=dict(family='claude', profile_id='claude/subscription'))!r}))\n")
        self.selector = selector
        self.owner = SimpleNamespace(name="owner", paused=False, key="fixture-owner-key")
        self.reviewer = SimpleNamespace(name="reviewer", paused=False, key="fixture-reviewer-key")
        self.cfg = SimpleNamespace(mesh_url=f"http://127.0.0.1:{server.server_port}",
                                   mesh_basic_auth="", extension_token="", state_dir=self.root,
                                   agents=[self.owner, self.reviewer],
                                   project_leads={PROJECT: LEAD},
                                   reviewer_select_command=[sys.executable, str(selector), "{project_id}", "{author}"])
        self.mesh = review.client(self.cfg, self.owner)
        self.ledger = review.Ledger(self.root / "requests.sqlite3")
        self.addCleanup(self.ledger.close)

    def set_evidence(self):
        stamp = "2026-01-01T00:00:00.123Z"
        self.comments.append(dict(id=COMMENT, task_id=TASK, author_id=REVIEWER,
                                  author_name="original reviewer", created_at=stamp, body="Протокол"))
        self.artifact_bytes = "Фикстура\n".encode()
        checksum = hashlib.sha256(self.artifact_bytes).hexdigest()
        self.artifact = dict(id=SESSION, task_id=TASK, uploaded_by=REVIEWER, uploaded_by_type="agent",
                             created_at=stamp, size_bytes=len(self.artifact_bytes), checksum_sha256=checksum)
        return ["comment:" + COMMENT, "artifact:" + SESSION]

    def approve_retry(self, row):
        decision_request = str(uuid4())
        stamp = "2026-01-01T00:03:00Z"
        pins = row["unit"]["subject"]
        self.comments.append(dict(id=str(uuid4()), task_id=TASK, author_id=OWNER, author_type="agent",
                                  body=f"❔ **Question to lead** · request `{decision_request}`\n\n"
                                       f"Approve the retry of request {row['id']}?",
                                  metadata=dict(command="ask_agent", decision_request_id=decision_request),
                                  created_at="2026-01-01T00:02:00Z"))
        base = f"\nBase: {pins['base_commit']}" if "base_commit" in pins else ""
        decision = dict(id=str(uuid4()), task_id=TASK, author_id=LEAD, author_name="lead",
                        author_type="agent", created_at=stamp, updated_at=stamp,
                        metadata=dict(command="answer_decision", answers=decision_request),
                        body=f"💬 **Answer to question** `{decision_request}`\n\n> Retry?\n\n"
                             f"Approve ops-prechange BLOCKED retry @{pins['commit']}{base}\n"
                             f"Diff SHA256: {pins['diff_sha256']}")
        self.comments.append(decision)
        return decision

    def comment(self, body, author_id, author_name, minute, **metadata):
        created = f"2026-01-01T00:{minute:02}:00Z"
        row = dict(id=str(uuid4()), task_id=TASK, body=body, author_id=author_id,
                   author_type="agent", author_name=author_name, created_at=created,
                   updated_at=created, metadata=metadata)
        self.comments.append(row)
        return row

    def approve_final(self, previous, criteria, **changes):
        request = str(uuid4())
        binding = dict(task_id=TASK, preliminary_request_id=previous["id"],
                       preliminary_criteria_sha256=review.digest(previous["unit"]["criteria"]),
                       final_criteria_sha256=review.digest(criteria),
                       subject_sha256=review.digest(review.review_subject(previous["unit"])))
        binding.update(changes)
        payload = review.canonical(binding)
        question = self.comment(
            f"❔ **Question to lead** · request `{request}`\n\nFinalize ops-prechange {payload}",
            OWNER, "owner", 3, command="ask_agent", decision_request_id=request)
        answer = self.comment(
            f"💬 **Answer to question** `{request}`\n\n> Finalize ops-prechange …\n\n"
            f"Approve ops-prechange FINAL {payload}",
            LEAD, "lead", 4, command="answer_decision", answers=request)
        return question, answer

    def dispatch(self, **kwargs):
        return review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, TASK,
                               self.repo, self.commit, self.files, "Check disabled behavior.", **kwargs)


class PrimaryEvidenceTests(HTTPRepository):
    def test_reads_cross_task_originals_and_streams_binary_digest(self):
        comment, artifact = self.set_evidence()
        self.other_comments.append(dict(self.comments.pop(), task_id=EVIDENCE_TASK, body="界" * 23000))
        comment = f"comment:{EVIDENCE_TASK}:{COMMENT}"
        self.artifact_bytes = b"\xff\x00archive" * 330000
        sha = hashlib.sha256(self.artifact_bytes).hexdigest()
        self.artifact.update(task_id=EVIDENCE_TASK, size_bytes=len(self.artifact_bytes), checksum_sha256="")
        row = self.dispatch(evidence=[comment], evidence_digest=[f"{artifact}={sha}"])
        archive, text = row["unit"]["evidence"]
        self.assertEqual((archive["task_id"], text["task_id"]), (EVIDENCE_TASK, EVIDENCE_TASK))
        self.assertEqual((archive["sha256"], archive["size_bytes"]), (sha, len(self.artifact_bytes)))
        self.assertEqual(archive["content_mode"], "digest-only")
        self.assertNotIn("content", archive)
        self.assertEqual(text["content"], "界" * 23000)
        prompt = json.loads(worker.prompt(row, {}, "").split("\n", 1)[1])
        self.assertEqual(prompt["evidence"], [archive, text])
        self.other_workspace = STATUS
        for kwargs in ({"evidence": [comment]}, {"evidence_digest": [f"{artifact}={sha}"]}):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(review.Refused, "workspace-mismatch"):
                self.dispatch(**kwargs)

    def test_digest_integrity_and_bound_before_assignment(self):
        _, artifact = self.set_evidence()
        expected = hashlib.sha256(self.artifact_bytes).hexdigest()
        size = len(self.artifact_bytes)
        self.artifact["checksum_sha256"] = ""
        for observed_size, checksum, reason in (
            (size, "0" * 64, "evidence-integrity"),
            (size - 1, expected, "evidence-integrity"),
            (size + 1, expected, "evidence-integrity"),
            (16 * 1024 * 1024 + 1, expected, "evidence-too-large"),
        ):
            with self.subTest(size=observed_size, checksum=checksum):
                self.artifact["size_bytes"] = observed_size
                with self.assertRaisesRegex(review.Refused, reason):
                    self.dispatch(evidence_digest=[f"{artifact}={checksum}"])
        self.assertEqual(self.ledger.db.execute("SELECT COUNT(*) FROM requests").fetchone()[0], 0)

    def test_inline_budget_counts_the_combined_utf8_bytes(self):
        comment, artifact = self.set_evidence()
        self.comments[0]["body"] = "界" * 43000
        self.artifact_bytes = b"a" * (256 * 1024 - len(self.comments[0]["body"].encode()))
        self.artifact.update(size_bytes=len(self.artifact_bytes),
                             checksum_sha256=hashlib.sha256(self.artifact_bytes).hexdigest())
        self.assertEqual(self.dispatch(evidence=[comment, artifact])["state"], "assigned")
        self.artifact_bytes += b"x"
        self.artifact.update(size_bytes=len(self.artifact_bytes),
                             checksum_sha256=hashlib.sha256(self.artifact_bytes).hexdigest())
        with self.assertRaisesRegex(review.Refused, "evidence-too-large"):
            self.dispatch(evidence=[comment, artifact])


class BlockedDecisionTests(HTTPRepository):
    def complete(self, row, verdict):
        rid = row["id"]
        self.ledger.claim(rid)
        LedgerTests.native_receipt(self, self.ledger, rid)
        row = self.ledger.save_result(rid, REVIEWER, SESSION, verdict)
        comment = dict(id=str(uuid4()), task_id=TASK, author_id=REVIEWER, body=review.result_body(row),
                       created_at="2026-01-01T00:01:00Z")
        self.comments.append(comment)
        return self.ledger.delivered(rid, comment)

    def test_explicit_decision_admits_one_retry_after_the_legacy_retry(self):
        self.complete(self.dispatch(), "BLOCKED")
        references = self.set_evidence()
        previous = self.complete(self.dispatch(evidence=references), "BLOCKED")
        decision = self.approve_retry(previous)
        kwargs = dict(evidence=references, retry_blocked_decision=f"comment:{decision['id']}")
        with self.assertRaisesRegex(review.Refused, "blocked-retry-evidence-unchanged"):
            self.dispatch(**kwargs)
        self.comments[1]["body"] += "\n"  # Changed original evidence, same subject pins.
        retry = self.dispatch(**kwargs)
        self.assertEqual(retry["unit"]["subject"], previous["unit"]["subject"])
        self.assertEqual(retry["unit"]["blocked_retry"]["id"], decision["id"])
        self.assertEqual(retry["unit"]["blocked_retry"]["previous_request_id"], previous["id"])
        self.assertEqual(retry["id"], review.digest(retry["unit"]))
        with self.assertRaisesRegex(review.Refused, "blocked-retry-decision-used"):
            self.dispatch(**kwargs)

    def test_foreign_unconfirmed_and_negative_decisions_are_refused(self):
        previous = self.complete(self.dispatch(), "BLOCKED")
        refs = self.set_evidence()
        decision = self.approve_retry(previous)
        for changed in (dict(author_id=REVIEWER), dict(metadata={}),
                        dict(body=decision["body"].replace("Approve", "Reject")),
                        dict(task_id=EVIDENCE_TASK), dict(updated_at="2026-01-01T00:04:00Z")):
            with self.subTest(changed=changed):
                original = decision.copy()
                decision.update(changed)
                with self.assertRaisesRegex(review.Refused, "blocked-retry-decision-unverified"):
                    self.dispatch(evidence=refs, retry_blocked_decision=f"comment:{decision['id']}")
                decision.update(original)

    def test_delegated_lead_requires_the_source_leads_authenticated_question(self):
        self.cfg.project_leads = {PROJECT: OWNER, EVIDENCE_PROJECT: "lead"}
        previous = self.complete(self.dispatch(), "BLOCKED")
        refs = self.set_evidence()
        decision = self.approve_retry(previous)
        question = self.comments[-2]
        decision["body"] = decision["body"].replace(
            "Approve ops-prechange BLOCKED retry @",
            "Утверждаю следующий штатный порядок для нативного PRE-CHANGE по ")
        decision["body"] += "\nПрименить `--retry-blocked-decision`. Этот ответ служит `COMMENT_UUID`."
        question["author_id"] = REVIEWER
        kwargs = dict(evidence=refs, retry_blocked_decision=f"comment:{decision['id']}")
        with self.assertRaisesRegex(review.Refused, "blocked-retry-decision-unverified"):
            self.dispatch(**kwargs)
        question["author_id"] = OWNER
        self.assertEqual(self.dispatch(**kwargs)["state"], "assigned")

    def test_decision_accepts_flag_and_comment_argument_in_one_code_span(self):
        self.cfg.project_leads = {PROJECT: OWNER, EVIDENCE_PROJECT: "lead"}
        base = self.merge_candidate()
        previous = self.complete(self.dispatch(base_commit=base), "BLOCKED")
        refs = self.set_evidence()
        decision = self.approve_retry(previous)
        request = decision["metadata"]["answers"]
        pins = previous["unit"]["subject"]
        decision["body"] = (
            f"💬 **Answer to question** `{request}`\n\n"
            "> Какой штатный порядок нативного PRE-CHANGE утверждаешь?\n\n"
            f"Утверждаю следующий штатный порядок для нативного PRE-CHANGE Stage 1 по `{self.commit}`.\n\n"
            f"Предмет: HEAD `{self.commit}`, база `{base}`, SHA-256 diff `{pins['diff_sha256']}`.\n"
            "Флаг `--retry-blocked-decision comment:COMMENT_UUID` разрешает один повтор после BLOCKED. "
            "Этот ответ служит `COMMENT_UUID` после реализации флага."
        )
        retry = self.dispatch(base_commit=base, evidence=refs, retry_blocked_decision=f"comment:{decision['id']}")
        self.assertEqual(retry["unit"]["subject"], pins)
        self.assertEqual(retry["unit"]["blocked_retry"]["id"], decision["id"])

    def test_two_distinct_decisions_cannot_admit_concurrent_retries(self):
        previous = self.complete(self.dispatch(), "BLOCKED")
        refs = self.set_evidence()
        decisions = [self.approve_retry(previous) for _ in range(2)]
        barrier = threading.Barrier(2)

        def submit(decision):
            ledger = review.Ledger(self.ledger.path)
            try:
                barrier.wait(timeout=10)
                return review.dispatch(self.cfg, self.owner, self.mesh, ledger, TASK, self.repo,
                                       self.commit, self.files, "Check disabled behavior.", evidence=refs,
                                       retry_blocked_decision=f"comment:{decision['id']}")["state"]
            except review.Refused as exc:
                return str(exc)
            finally:
                ledger.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(submit, decisions))
        self.assertCountEqual(results, ["assigned", "blocked-retry-already-used"])

    def test_ship_and_do_not_ship_cannot_be_retried(self):
        for verdict in ("SHIP", "DO-NOT-SHIP"):
            with self.subTest(verdict=verdict):
                self.ledger = review.Ledger(self.root / f"{verdict}.sqlite3")
                self.addCleanup(self.ledger.close)
                self.comments.clear()
                self.complete(self.dispatch(), verdict)
                refs = self.set_evidence()
                with self.assertRaisesRegex(review.Refused, "subject-already-reviewed"):
                    self.dispatch(evidence=refs, retry_blocked_decision=f"comment:{COMMENT}")


class FinalReviewTests(HTTPRepository):
    def test_final_recovery_flag_reaches_dispatch_validation(self):
        from contextlib import redirect_stdout
        from io import StringIO

        with patch("mesh_runner.config.load", return_value=self.cfg), redirect_stdout(StringIO()) as out:
            status = review.command([
                "dispatch", "--config", "config.toml", "--agent", "owner", "--task", TASK,
                "--repository", str(self.repo), "--commit", self.commit,
                "--criteria", "Check final controls.", "--file", f"install.py={self.files['install.py']}",
                "--final-recovery-decision", "invalid",
            ])
        self.assertEqual(status, 3)
        self.assertEqual(json.loads(out.getvalue())["reason"], "invalid-final-recovery-decision")

    final_criteria = "Review the complete package before installation."

    def preliminary(self, verdict="SHIP", **kwargs):
        row = self.dispatch(**kwargs)
        rid = row["id"]
        self.ledger.claim(rid)
        self.ledger.gate_intent(rid, "reserve", "f" * 64)
        self.ledger.gate_receipt(rid, "reserve", dict(
            RES_BACKEND="server", RES_ID="fixture", RES_PROFILE=assignment()["profile_id"],
            RES_OPS_PRECHANGE_BINDING="reviewer", RES_OPS_PRECHANGE_RESOURCE_WORKSPACE=WORKSPACE,
            ACCOUNT_CAPACITY_READY="1"), True)
        self.ledger.bind_server_permit(rid, self.ledger.native(rid), "5")
        self.ledger.gate_intent(rid, "admit", "f" * 64)
        self.ledger.gate_receipt(rid, "admit", dict(
            RES_CONSUMED="1", RES_GENERATION="5", RES_ADMITTED="1"), True)
        self.ledger.bind_runtime(rid, dict(family="claude", profile_id="claude/subscription"))
        self.ledger.spawned(rid, 10)
        self.ledger.gate_intent(rid, "end", "f" * 64)
        self.ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)
        row = self.ledger.save_result(rid, REVIEWER, SESSION, verdict)
        assigned = self.comment("[runner] PRE-CHANGE assignment " + review.canonical(dict(
            request_id=rid, reviewer=row["assignment"], subject=row["unit"]["subject"],
            criteria_sha256=review.digest(row["unit"]["criteria"]))), REVIEWER, "reviewer", 1,
            source="mesh-runner")
        shipped = self.comment(review.result_body(row), REVIEWER, "reviewer", 2)
        return self.ledger.delivered(rid, shipped), assigned, shipped

    def final(self, decision=None, *, ledger=None, files=None, **changes):
        if decision:
            changes["final_review_decision"] = "comment:" + decision["id"]
        return review.dispatch(self.cfg, self.owner, self.mesh, ledger or self.ledger,
                               TASK, self.repo, self.commit, self.files if files is None else files, self.final_criteria,
                               **changes)

    def assign_final_codex(self, **dispatch_args):
        previous, _, _ = self.preliminary(base_commit=dispatch_args.get("base_commit"))
        _, decision = self.approve_final(previous, self.final_criteria)
        self.selector.write_text(self.selector.read_text().replace(
            "'author_family': 'codex'", "'author_family': 'claude'").replace(
            "'family': 'claude', 'profile_id': 'claude/subscription'",
            "'family': 'codex', 'profile_id': 'codex/subscription'"))
        return self.final(decision, **dispatch_args), decision

    def interrupt_final(self, final, *, backend="server", released=True):
        rid = final["id"]
        self.ledger.claim(rid)
        self.ledger.gate_intent(rid, "reserve", "f" * 64)
        self.ledger.gate_receipt(rid, "reserve", dict(
            RES_BACKEND=backend, RES_ID="fixture", RES_PROFILE=final["assignment"]["profile_id"],
            RES_OPS_PRECHANGE_BINDING="reviewer", RES_OPS_PRECHANGE_RESOURCE_WORKSPACE=WORKSPACE,
            ACCOUNT_CAPACITY_READY="1"), True)
        if backend == "server":
            self.ledger.bind_server_permit(rid, self.ledger.native(rid), "5")
        self.ledger.gate_intent(rid, "admit", "f" * 64)
        self.ledger.gate_receipt(rid, "admit", dict(
            RES_CONSUMED="1", RES_GENERATION=review.native_generation(self.ledger.native(rid)),
            RES_ADMITTED="1"), True)
        self.ledger.bind_runtime(rid, dict(family="codex", profile_id="codex/subscription"))
        log = self.root / "logs" / ("ops-prechange-" + rid + ".jsonl")
        log.parent.mkdir(exist_ok=True)
        for path in (log, log.with_suffix(".stderr")):
            path.touch(mode=0o600)
        # mock: external Codex boundary producing only startup events before refusing.
        with log.open("wb") as out:
            proc = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdout.buffer.write("
                                     + repr(CODEX_STARTUP) + "); sys.exit(1)"],
                                    stdout=out, start_new_session=True)
            self.ledger.spawned(rid, proc.pid)
            self.assertEqual(proc.wait(timeout=10), 1)
        self.ledger.gate_intent(rid, "end", "f" * 64)
        if released:
            self.ledger.gate_receipt(rid, "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.ledger.fail(rid, "native-execution-refused")
        return self.ledger.get(rid)

    def retry_final(self, row, **changes):
        return self.final(retry_request=row["id"], retry_interrupted_native=True, **changes)

    def test_interrupted_final_reuses_authenticated_proof_and_gets_a_new_lease(self):
        base = self.merge_candidate()
        kwargs = dict(base_commit=base, evidence=self.set_evidence())
        assigned, decision = self.assign_final_codex(**kwargs)
        original = self.interrupt_final(assigned)
        native_before = self.ledger.native(original["id"])

        retry = self.retry_final(original, **kwargs)
        self.assertNotEqual(retry["id"], original["id"])
        self.assertEqual(retry["id"], review.digest(retry["unit"]))
        self.assertEqual(retry["unit"]["retry_of"], original["id"])
        self.assertEqual(retry["unit"]["interrupted_native"]["classification"], "codex-startup-only-v1")
        self.assertEqual({key: value for key, value in retry["unit"].items()
                          if key not in {"retry_of", "interrupted_native"}}, original["unit"])
        self.ledger.claim(retry["id"])
        self.assertNotEqual(self.ledger.native(retry["id"])["lease_id"], native_before["lease_id"])
        self.selector.unlink()
        self.assertEqual(self.retry_final(original, **kwargs), self.ledger.get(retry["id"]))
        self.assertEqual(self.ledger.get(original["id"]), original)
        self.assertEqual(self.ledger.native(original["id"]), native_before)
        with self.assertRaisesRegex(review.Refused, "final-review-already-used"):
            self.final(decision, **kwargs)

    def test_interrupted_final_refuses_unsettled_reservation_and_saved_results(self):
        assigned, _ = self.assign_final_codex()
        original = self.interrupt_final(assigned, released=False)
        with self.assertRaisesRegex(review.Refused, "retry-requires-settled-codex-interruption"):
            self.retry_final(original)
        self.ledger.gate_receipt(original["id"], "end", {"RELEASE_CONFIRMED": "1"}, True)
        for field in ("session_id", "verdict", "comment_id"):
            with self.subTest(field=field):
                self.ledger.db.execute(f"UPDATE requests SET {field}=? WHERE id=?", (SESSION, original["id"]))
                with self.assertRaisesRegex(review.Refused, "retry-requires-settled-codex-interruption"):
                    self.retry_final(original)
                self.ledger.db.execute(f"UPDATE requests SET {field}=NULL WHERE id=?", (original["id"],))
        self.assertEqual(len(self.ledger.history(TASK)), 2)

    def test_interrupted_final_refuses_local_reservation(self):
        assigned, _ = self.assign_final_codex()
        original = self.interrupt_final(assigned, backend="local")
        with self.assertRaisesRegex(review.Refused, "final-review-retry-requires-original-server-interruption"):
            self.retry_final(original)

    def test_interrupted_final_refuses_changed_proof_pins_and_evidence(self):
        base = self.merge_candidate()
        refs = self.set_evidence()
        kwargs = dict(base_commit=base, evidence=refs)
        assigned, decision = self.assign_final_codex(**kwargs)
        original = self.interrupt_final(assigned)
        extra_pin = hashlib.sha256((self.repo / "side.txt").read_bytes()).hexdigest()
        for changed in (dict(files=self.files | {"side.txt": extra_pin}),
                        dict(base_commit=None), dict(evidence=refs[:1])):
            with self.subTest(changed=changed), self.assertRaisesRegex(review.Refused, "released-unlaunched"):
                self.retry_final(original, **(kwargs | changed))
        decision["body"] += "\nChanged scope."
        with self.assertRaisesRegex(review.Refused, "final-review-proof-unverified"):
            self.retry_final(original, **kwargs)
        self.assertEqual(len(self.ledger.history(TASK)), 2)

    def test_interrupted_final_race_assigns_once_and_retry_cannot_be_retried(self):
        assigned, _ = self.assign_final_codex()
        original = self.interrupt_final(assigned)
        unit = dict(original["unit"], retry_of=original["id"], interrupted_native=
                    self.ledger.launched_refusal_evidence(original, "interrupted_native"))
        barrier = threading.Barrier(2)

        def assign():
            ledger = review.Ledger(self.ledger.path)
            try:
                barrier.wait(timeout=10)
                return ledger.assign(unit, original["assignment"])
            finally:
                ledger.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = list(pool.map(lambda _: assign(), range(2)))
        self.assertEqual(first, second)
        self.assertEqual(len(self.ledger.history(TASK)), 3)
        self.assertEqual(self.retry_final(original), first)
        interrupted_retry = self.interrupt_final(first)
        with self.assertRaisesRegex(review.Refused, "final-review-retry-requires-original-server-interruption"):
            self.retry_final(interrupted_retry)
        self.assertEqual(self.retry_final(original), interrupted_retry)
        self.assertEqual(len(self.ledger.history(TASK)), 3)

    def test_final_review_binds_verified_predecessor_and_refuses_reuse(self):
        previous, assigned, shipped = self.preliminary()
        with self.assertRaisesRegex(review.Refused, "subject-already-reviewed"):
            self.final()
        _, decision = self.approve_final(previous, self.final_criteria)
        final = self.final(decision)
        self.assertEqual(final["state"], "assigned")
        self.assertEqual(final["source"], previous["source"])
        self.assertEqual(final["unit"]["subject"], previous["unit"]["subject"])
        binding = final["unit"]["final_review"]
        self.assertEqual(binding["preliminary_request_id"], previous["id"])
        self.assertEqual(binding["preliminary_criteria_sha256"], review.digest(previous["unit"]["criteria"]))
        self.assertEqual(binding["final_criteria_sha256"], review.digest(self.final_criteria))
        self.assertEqual(binding["assignment_comment_id"], assigned["id"])
        self.assertEqual(binding["ship_comment_id"], shipped["id"])
        self.assertEqual(binding["decision_comment_id"], decision["id"])
        self.assertEqual(final["id"], review.digest(final["unit"]))
        with self.assertRaisesRegex(review.Refused, "final-review-already-used"):
            self.final(decision)

    def test_altered_mesh_proof_cannot_authorize_final_review(self):
        previous, assigned, shipped = self.preliminary()
        question, decision = self.approve_final(previous, self.final_criteria)
        for item, changes in (
            (assigned, {"author_id": OWNER}), (assigned, {"body": assigned["body"] + " "}),
            (shipped, {"author_id": OWNER}), (shipped, {"body": shipped["body"] + " "}),
            (shipped, {"task_id": EVIDENCE_TASK}), (question, {"author_id": REVIEWER}),
            (decision, {"author_type": "user"}), (decision, {"author_id": REVIEWER}),
            (decision, {"task_id": EVIDENCE_TASK}), (decision, {"metadata": {}}),
            (decision, {"updated_at": "2026-01-01T00:05:00Z"}),
            (decision, {"body": decision["body"].replace(" FINAL ", " BLOCKED retry ")}),
        ):
            with self.subTest(item=item["id"], changes=changes), patch.dict(item, changes):
                with self.assertRaisesRegex(review.Refused, "final-review-proof-unverified"):
                    self.final(decision)
        self.assertEqual(len(self.ledger.history(TASK)), 1)
        self.assertEqual(self.final(decision)["state"], "assigned")

    def test_decision_must_pin_the_source_request_both_criteria_and_whole_subject(self):
        base = self.merge_candidate()
        self.files["side.txt"] = hashlib.sha256((self.repo / "side.txt").read_bytes()).hexdigest()
        previous, _, _ = self.preliminary(base_commit=base)
        head, base, diff, files = review.review_subject(previous["unit"])
        cases = [
            {"task_id": EVIDENCE_TASK}, {"preliminary_request_id": "0" * 64},
            {"preliminary_criteria_sha256": "0" * 64}, {"final_criteria_sha256": "0" * 64},
        ]
        for pins in [(head, "0" * 40, diff, files), (head, base, "0" * 64, files),
                     *((head, base, diff, dict(files, **{path: "0" * 64})) for path in files)]:
            cases.append({"subject_sha256": review.digest(pins)})
        for changed in cases:
            with self.subTest(changed=changed):
                _, decision = self.approve_final(previous, self.final_criteria, **changed)
                with self.assertRaisesRegex(review.Refused, "final-review-proof-unverified"):
                    self.final(decision, base_commit=base)
        _, decision = self.approve_final(previous, self.final_criteria)
        with self.assertRaisesRegex(review.Refused, "final-review-preliminary-required"):
            self.final(decision)
        with patch.dict(self.source, id=EVIDENCE_TASK):
            with self.assertRaisesRegex(review.Refused, "source-task-mismatch"):
                self.final(decision, base_commit=base)
        self.assertEqual(self.final(decision, base_commit=base)["state"], "assigned")

    def test_final_review_requires_ship_even_with_exact_lead_decision(self):
        previous, _, _ = self.preliminary(verdict="BLOCKED")
        _, decision = self.approve_final(previous, self.final_criteria)
        with self.assertRaisesRegex(review.Refused, "final-review-preliminary-required"):
            self.final(decision)

    def test_concurrent_distinct_approvals_consume_one_final_slot(self):
        self.cfg.project_leads = {PROJECT: OWNER, EVIDENCE_PROJECT: "lead"}
        previous, _, _ = self.preliminary()
        decisions = [self.approve_final(previous, self.final_criteria)[1] for _ in range(2)]
        barrier = threading.Barrier(2)

        def submit(decision):
            ledger = review.Ledger(self.ledger.path)
            try:
                barrier.wait(timeout=10)
                return self.final(decision, ledger=ledger)["state"]
            except review.Refused as exc:
                return str(exc)
            finally:
                ledger.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(list(pool.map(submit, decisions)), ["assigned", "final-review-already-used"])
        self.assertEqual(len(self.ledger.history(TASK)), 2)


class ConfigRefusalRecoveryTests(HTTPRepository):
    ERROR = b'Error loading config.toml: invalid transport\nin `mcp_servers."cua_repl"`\n\n'
    STARTUP = CODEX_STARTUP

    def failed_native(self):
        unit = self.unit()
        selected = dict(assignment(), family="codex", profile_id="codex/subscription",
                        reason="same-family: other-unavailable")
        row = self.ledger.assign(unit, selected)
        self.ledger.claim(row["id"])
        native = self.ledger.gate_intent(row["id"], "reserve", "f" * 64)
        self.ledger.gate_receipt(row["id"], "reserve", dict(RES_ID="fixture", RES_BACKEND="local",
            RES_PROFILE=selected["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        self.ledger.gate_intent(row["id"], "admit", "f" * 64)
        self.ledger.gate_receipt(row["id"], "admit", dict(RES_CONSUMED="1",
            RES_GENERATION=native["lease_id"]), True)
        self.ledger.bind_runtime(row["id"], dict(family="codex", profile_id=selected["profile_id"],
            argv_sha256="a" * 64, environment_sha256="e" * 64))
        self.log = self.root / "logs" / ("ops-prechange-" + row["id"] + ".jsonl")
        self.log.parent.mkdir()
        self.error_log = self.log.with_suffix(".stderr")
        # mock: external native CLI boundary only. The actual config loader is
        # covered separately; HTTP, Git, process identity and SQLite stay real.
        for path in (self.log, self.error_log):
            path.touch(mode=0o600)
        with self.log.open("wb") as out, self.error_log.open("wb") as err:
            proc = subprocess.Popen([sys.executable, "-c",
                "import sys; sys.stderr.buffer.write(" + repr(self.ERROR) + "); sys.exit(1)"],
                stdout=out, stderr=err, start_new_session=True)
            self.ledger.spawned(row["id"], proc.pid)
            self.assertEqual(proc.wait(timeout=10), 1)
        self.ledger.gate_intent(row["id"], "end", "f" * 64)
        self.ledger.gate_receipt(row["id"], "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.ledger.fail(row["id"], "native-execution-refused")
        return self.ledger.get(row["id"])

    def retry(self, row, **changes):
        args = dict(criteria=row["unit"]["criteria"], retry_request=row["id"], retry_config_refusal=True)
        args.update(changes)
        return review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, TASK,
                               self.repo, self.commit, self.files, **args)

    def test_interrupted_codex_recovery_requires_exact_startup_only_evidence(self):
        previous = self.failed_native()
        native_before = self.ledger.native(previous["id"])
        self.error_log.write_bytes(b"")
        for output in (b"", self.STARTUP.splitlines(keepends=True)[0], self.STARTUP[:-1],
                       self.STARTUP + b'{"type":"item.completed"}\n',
                       self.STARTUP + b'{"type":"turn.completed"}\n',
                       self.STARTUP.replace(b'"type":"turn.started"',
                                            b'"type":"turn.completed","type":"turn.started"')):
            self.log.write_bytes(output)
            with self.subTest(output=output), self.assertRaisesRegex(review.Refused, "interruption-not-proven"):
                self.retry(previous, retry_config_refusal=False, retry_interrupted_native=True)

        self.log.write_bytes(self.STARTUP)
        with self.assertRaisesRegex(review.Refused, "released-unlaunched"):
            self.retry(previous, retry_config_refusal=False)
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            self.retry(previous, retry_config_refusal=False, retry_interrupted_native=True,
                       criteria="Changed scope.")
        new = self.retry(previous, retry_config_refusal=False, retry_interrupted_native=True)
        self.assertEqual(new["unit"]["retry_of"], previous["id"])
        proof = new["unit"]["interrupted_native"]
        self.assertEqual(proof["stdout_sha256"], hashlib.sha256(self.STARTUP).hexdigest())
        self.assertEqual(proof["stderr_sha256"], hashlib.sha256(b"").hexdigest())
        self.assertEqual(proof["pid"], native_before["pid"])
        self.selector.unlink()
        self.assertEqual(self.retry(previous, retry_config_refusal=False, retry_interrupted_native=True), new)
        self.assertEqual(self.ledger.get(previous["id"]), previous)
        self.assertEqual(self.ledger.native(previous["id"]), native_before)

    def test_explicit_config_recovery_retains_old_receipt_and_reselects_idempotently(self):
        previous = self.failed_native()
        native_before = self.ledger.native(previous["id"])
        source_before = copy.deepcopy(self.source)
        with self.assertRaisesRegex(review.Refused, "released-unlaunched"):
            self.retry(previous, retry_config_refusal=False)
        new = self.retry(previous)
        self.assertNotEqual(new["id"], previous["id"])
        self.assertEqual(new["unit"]["retry_of"], previous["id"])
        proof = new["unit"]["config_refusal"]
        self.assertEqual(proof["stderr_sha256"], hashlib.sha256(self.ERROR).hexdigest())
        self.assertEqual(proof["stdout_sha256"], hashlib.sha256(b"").hexdigest())
        self.assertEqual(proof["pid"], native_before["pid"])
        self.assertEqual(new["assignment"], assignment())  # normal selector, not prior reviewer override
        self.selector.unlink()
        self.assertEqual(self.retry(previous), new)
        self.assertEqual(self.ledger.get(previous["id"]), previous)
        self.assertEqual(self.ledger.native(previous["id"]), native_before)
        self.assertEqual(self.source, source_before)
        self.assertEqual(self.error_log.read_bytes(), self.ERROR)
        self.ledger.claim(new["id"])
        self.assertNotEqual(self.ledger.native(new["id"])["lease_id"], native_before["lease_id"])

    def test_uncertain_output_unsafe_logs_and_changed_unit_cannot_authorize_recovery(self):
        previous = self.failed_native()
        for output, error in ((b'{"type":"thread.started"}\n', self.ERROR),
                              (b"", b"network failure\n" + self.ERROR),
                              (b"", self.ERROR + b"provider started\n"),
                              (b"", b"private diagnostic"), (b"", b"x" * 2049)):
            self.log.write_bytes(output)
            self.error_log.write_bytes(error)
            with self.subTest(output=bool(output), error_length=len(error)), self.assertRaises(review.Refused):
                self.retry(previous)
        self.log.write_bytes(b"")
        self.error_log.write_bytes(self.ERROR)
        self.error_log.chmod(0o644)
        with self.assertRaisesRegex(review.Refused, "evidence-unsafe"):
            self.retry(previous)
        self.error_log.chmod(0o600)
        target = self.error_log.with_suffix(".target")
        self.error_log.rename(target)
        self.error_log.symlink_to(target)
        with self.assertRaisesRegex(review.Refused, "evidence-unsafe"):
            self.retry(previous)
        self.error_log.unlink()
        os.link(target, self.error_log)
        with self.assertRaisesRegex(review.Refused, "evidence-unsafe"):
            self.retry(previous)
        target.unlink()
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            self.retry(previous, criteria="Changed review scope")
        self.source["description"] = "Changed after refusal"
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            self.retry(previous)
        self.assertEqual(self.ledger.db.execute("SELECT count(*) FROM requests").fetchone()[0], 1)

    def test_live_process_and_existing_session_block_config_recovery(self):
        previous = self.failed_native()
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        try:
            # Corrupt persisted PID to represent a still-live native group;
            # this is a real process and database, not an internal mock.
            self.ledger.db.execute("UPDATE native_leases SET pid=? WHERE request_id=?", (proc.pid, previous["id"]))
            with self.assertRaisesRegex(review.Refused, "settled-codex"):
                self.retry(previous)
        finally:
            proc.terminate()
            proc.wait(timeout=5)
        self.ledger.db.execute("UPDATE requests SET session_id=? WHERE id=?", (SESSION, previous["id"]))
        with self.assertRaisesRegex(review.Refused, "settled-codex"):
            self.retry(self.ledger.get(previous["id"]))


class ReserveRefusalRecoveryTests(HTTPRepository):
    def setUp(self):
        super().setUp()
        logs = self.root / ".mesh-runner"
        journals = self.root / ".mesh-writer-leases"
        logs.mkdir()
        journals.mkdir()
        self.log = logs / "gate.log"
        self.log.touch(mode=0o600)
        self.journals = [journals / name for name in ("reservations.sqlite", "server-reservations.sqlite")]
        for path in self.journals:
            path.touch(mode=0o600)
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE reservations(task_id TEXT, state TEXT, created REAL, updated REAL, "
                           "writer_generation TEXT, lane TEXT)")
                if path == self.journals[1]:
                    for column in ("binding_id TEXT", "checkout_generation INTEGER", "checkout_request_id TEXT",
                                   "server_id TEXT", "fence INTEGER", "worker_ref TEXT", "profile_id TEXT",
                                   "acquire TEXT"):
                        db.execute("ALTER TABLE reservations ADD COLUMN " + column)
                past = time.time() - 60
                db.execute("INSERT INTO reservations(task_id, state, created, updated, writer_generation, lane) "
                           "VALUES (?, 'released', ?, ?, NULL, 'reviewer')", (TASK, past, past))
        # External host boundary: scope gate logs and reservation journals to the fixture.
        scope = patch.dict(os.environ, HOME=str(self.root))
        scope.start()
        self.addCleanup(scope.stop)
        path = self.root / "mesh-runner-gate.py"
        path.write_text("# configured account gate fixture\n")
        self.reviewer.start_gate_command = self.reviewer.turn_end_command = [sys.executable, str(path)]
        self.first = self.dispatch()
        rid = self.first["id"]
        self.ledger.claim(rid)
        self.ledger.gate_intent(rid, "reserve", hashlib.sha256(path.read_bytes()).hexdigest())
        self.ledger.gate_receipt(rid, "reserve", {}, False)
        self.ledger.fail(rid, "native-execution-refused")

    def no_route(self):
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(self.first["created"]))
        prefix = f"{stamp} [reviewer] #{TASK[:8]} reserve: runtime.route_execution: #{TASK[:8]}"
        self.log.write_text(f"{prefix} passthrough no_selection:no_available_route\n"
                            f"{prefix} hold fresh_capacity_required:no_selection:no_available_route\n")

    def release(self):
        return worker.collect(self.cfg, self.root / "config.toml", self.ledger, self.first, release_only=True)

    def retry(self, criteria="Check disabled behavior."):
        return review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, TASK, self.repo,
                               self.commit, self.files, criteria, retry_request=self.first["id"])

    def test_release_records_no_reservation_and_enables_exact_retry(self):
        self.no_route()
        rid = self.first["id"]
        original = self.ledger.get(rid)
        self.assertEqual(self.release(), original)
        settled = self.ledger.native(rid)
        self.assertEqual(settled["phase"], "reserve-refused")
        self.assertRegex(settled["gate"]["RESERVE_REFUSAL_PROOF"], r"^[0-9a-f]{64}$")
        self.assertFalse(settled["released"])
        self.assertEqual(self.release(), original)
        self.assertEqual(self.ledger.native(rid), settled)
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            self.retry("Changed criteria.")
        second = self.retry()
        self.assertEqual(second["unit"], dict(original["unit"], retry_of=rid))
        self.assertEqual(self.retry(), second)
        self.assertEqual(self.dispatch(), original)
        self.ledger.claim(second["id"])
        self.assertNotEqual(self.ledger.native(second["id"])["lease_id"], settled["lease_id"])

    def test_pointerless_ambiguity_stays_closed_with_or_without_route_message(self):
        rid = self.first["id"]
        before = self.ledger.native(rid)
        for path in (None, *self.journals):
            with self.subTest(path=path):
                if path is not None:
                    self.no_route()
                    with sqlite3.connect(path) as db:
                        db.execute("INSERT INTO reservations(task_id, state, created, updated, writer_generation, lane) "
                                   "VALUES (?, 'released', ?, ?, NULL, 'reviewer')",
                                   (TASK, self.first["created"], self.first["created"]))
                with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                    self.release()
                with self.assertRaisesRegex(review.Refused, "retry-requires"):
                    self.retry()
                self.assertEqual(self.ledger.native(rid), before)
                if path is not None:
                    with sqlite3.connect(path) as db:
                        db.execute("DELETE FROM reservations WHERE created>=?", (self.first["created"],))

    def test_account_switch_refusal_needs_exact_log_pair_and_clean_journals(self):
        rid = self.first["id"]
        row, before = self.ledger.get(rid), self.ledger.native(rid)
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(row["created"]))
        prefix = f"{stamp} [reviewer] #{TASK[:8]} reserve: runtime.route_execution: #{TASK[:8]}"
        original_log = (f"{prefix} passthrough account_switch_not_wired"
                        " profile=codex/alternate/subscription trace=codex/alternate/subscription:available\n"
                        f"{prefix} hold fresh_capacity_required:account_switch_not_wired\n")
        for content in (
            original_log.replace("hold fresh_capacity_required:account_switch_not_wired",
                                 "hold fresh_capacity_required:no_selection:no_available_route"),
            original_log.replace(" profile=codex/alternate/subscription", ""),
            original_log.replace(" trace=", " status=unexpected trace="),
            original_log + original_log,
        ):
            self.log.write_text(content)
            with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                self.release()
            self.assertEqual(self.ledger.native(rid), before)
        self.log.write_text(original_log)
        for path in self.journals:
            with self.subTest(path=path), sqlite3.connect(path) as db:
                db.execute("INSERT INTO reservations(task_id, state, created, updated, writer_generation, lane) "
                           "VALUES (?, 'released', ?, ?, ?, 'reviewer')",
                           (TASK, row["created"], row["created"], before["lease_id"]))
                db.commit()
                with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                    self.release()
                with self.assertRaisesRegex(review.Refused, "retry-requires"):
                    self.retry()
                self.assertEqual(self.ledger.native(rid), before)
                db.execute("DELETE FROM reservations WHERE writer_generation=?", (before["lease_id"],))
        self.assertEqual(self.release(), row)
        settled = self.ledger.native(rid)
        self.assertEqual(settled["phase"], "reserve-refused")
        self.assertFalse(settled["released"])
        self.assertRegex(settled["gate"]["RESERVE_REFUSAL_PROOF"], r"^[0-9a-f]{64}$")
        self.assertEqual(self.retry()["unit"], dict(row["unit"], retry_of=rid))

    def test_release_recovers_paired_primary_without_sole_quota_trigger(self):
        rid = self.first["id"]
        row = self.ledger.get(rid)
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(row["created"]))
        prefix = f"{stamp} [reviewer] #{TASK[:8]} reserve: runtime.route_execution: #{TASK[:8]}"
        reason = "no_selection:primary_has_no_sole_quota_trigger"
        selected = f"{prefix} passthrough {reason} trace=codex/primary/subscription:pool_evidence_unavailable\n"
        held = f"{prefix} hold fresh_capacity_required:{reason}\n"
        before = self.ledger.native(rid)
        for content in (
            selected,
            held + selected,
            selected + held.replace(reason, "no_selection:no_available_route"),
            (selected + held).replace(reason, "no_selection:unknown_reason"),
        ):
            self.log.write_text(content)
            with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                self.release()
            self.assertEqual(self.ledger.native(rid), before)
        self.log.write_text(selected + held)
        self.assertEqual(self.release(), row)
        settled = self.ledger.native(rid)
        self.assertEqual(settled["phase"], "reserve-refused")
        self.assertFalse(settled["released"])
        self.assertRegex(settled["gate"]["RESERVE_REFUSAL_PROOF"], r"^[0-9a-f]{64}$")
        self.assertEqual(self.retry()["unit"], dict(row["unit"], retry_of=rid))

    def test_release_uses_only_historical_gate_bytes_pinned_in_the_request(self):
        self.no_route()
        configured = Path(self.reviewer.start_gate_command[1])
        original = self.root / "archive" / configured.name
        original.parent.mkdir()
        original.write_bytes(configured.read_bytes())
        configured.write_text("# newer configured gate\n")
        before = self.ledger.native(self.first["id"])
        with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
            self.release()
        wrong = self.root / "wrong" / configured.name
        wrong.parent.mkdir()
        wrong.write_bytes(configured.read_bytes())
        with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
            worker.collect(self.cfg, self.root / "config.toml", self.ledger, self.first,
                           release_only=True, historical_gate=wrong)
        self.assertEqual(self.ledger.native(self.first["id"]), before)
        worker.collect(self.cfg, self.root / "config.toml", self.ledger, self.first,
                       release_only=True, historical_gate=original)
        self.assertEqual(self.ledger.native(self.first["id"])["phase"], "reserve-refused")

    def test_release_refuses_recently_touched_older_reservation(self):
        self.no_route()
        for path in self.journals:
            with self.subTest(path=path), sqlite3.connect(path) as db:
                db.execute("UPDATE reservations SET updated=?", (self.first["created"],))
                db.commit()
                with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                    self.release()
                db.execute("UPDATE reservations SET updated=created")

    def test_release_ignores_only_settled_server_reservations_from_other_lanes(self):
        self.no_route()
        rid = self.first["id"]
        before = self.ledger.native(rid)
        now = self.first["created"]
        with sqlite3.connect(self.journals[1]) as db:
            db.execute("INSERT INTO reservations(task_id, state, created, updated, writer_generation, lane) "
                       "VALUES (?, 'released', ?, ?, ?, 'owner')",
                       (TASK, now, now, "42"))
            db.commit()
            for lane, state, generation in (
                ("reviewer", "released", "42"),
                (None, "released", "42"),
                ("", "released", "42"),
                ("owner", "intent", "42"),
                ("owner", "released", before["lease_id"]),
            ):
                with self.subTest(lane=lane, state=state, generation=generation):
                    db.execute("UPDATE reservations SET lane=?, state=?, writer_generation=? WHERE created=?",
                               (lane, state, generation, now))
                    db.commit()
                    with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                        self.release()
                    self.assertEqual(self.ledger.native(rid), before)
            db.execute("UPDATE reservations SET lane='owner', state='released', writer_generation='42' "
                       "WHERE created=?", (now,))
            db.commit()
            self.release()
        self.assertEqual(self.ledger.native(rid)["phase"], "reserve-refused")
        self.assertEqual(self.retry()["unit"]["retry_of"], rid)

    def test_release_distinguishes_an_older_consumed_checkout_in_another_binding(self):
        self.no_route()
        rid = self.first["id"]
        row, before = self.ledger.get(rid), self.ledger.native(rid)
        now = row["created"]
        checkout = str(uuid4())
        worker_ref = f"Owner/{checkout}"
        server_id = str(uuid4())
        profile_id = "codex/owner/subscription"
        acquire = review.canonical({"task_id": TASK, "checkout_generation": 42, "checkout_request_id": checkout,
                                    "worker_ref": worker_ref, "profile_id": profile_id})
        with sqlite3.connect(self.journals[1]) as db:
            db.execute("INSERT INTO reservations VALUES "
                       "(?, 'consumed', ?, ?, '42', 'owner', 'owner', 42, ?, ?, 1, ?, ?, ?)",
                       (TASK, int(now) - 1, now, checkout, server_id, worker_ref, profile_id, acquire))
            db.commit()
            for column, ambiguous, good in (("binding_id", "reviewer", "owner"),
                                             ("writer_generation", before["lease_id"], "42"),
                                             ("checkout_request_id", None, checkout),
                                             ("checkout_request_id", "not-a-uuid", checkout),
                                             ("checkout_request_id", str(uuid4()), checkout),
                                             ("worker_ref", f"Reviewer/{checkout}", worker_ref),
                                             ("worker_ref", f"Owner/{uuid4()}", worker_ref),
                                             ("acquire", acquire.replace(TASK, str(uuid4())), acquire),
                                             ("acquire", "{", acquire),
                                             ("server_id", "not-a-uuid", server_id),
                                             ("created", now, int(now) - 1)):
                with self.subTest(column=column):
                    db.execute(f"UPDATE reservations SET {column}=? WHERE state='consumed'", (ambiguous,))
                    db.commit()
                    with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                        self.release()
                    self.assertEqual(self.ledger.native(rid), before)
                    db.execute(f"UPDATE reservations SET {column}=? WHERE state='consumed'", (good,))
                    db.commit()
            self.release()
            self.assertEqual(db.execute("SELECT state FROM reservations WHERE state='consumed'").fetchall(),
                             [("consumed",)])
        self.assertEqual(self.ledger.native(rid)["phase"], "reserve-refused")

    def test_release_distinguishes_a_later_consumed_checkout_in_another_binding(self):
        self.no_route()
        rid = self.first["id"]
        before = self.ledger.native(rid)
        refused_second = int(self.first["created"]) + 10
        initial_stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(self.first["created"]))
        refusal_stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(refused_second))
        self.log.write_text(self.log.read_text().replace(initial_stamp, refusal_stamp))
        checkout = str(uuid4())
        worker_ref = f"Owner/{checkout}"
        profile_id = "codex/owner/subscription"
        acquire = review.canonical({"task_id": TASK, "checkout_generation": 42, "checkout_request_id": checkout,
                                    "worker_ref": worker_ref, "profile_id": profile_id})
        with sqlite3.connect(self.journals[1]) as db:
            db.execute("INSERT INTO reservations VALUES "
                       "(?, 'consumed', ?, ?, '42', 'owner', 'owner', 42, ?, ?, 1, ?, ?, ?)",
                       (TASK, refused_second + 0.9, refused_second + 2, checkout, str(uuid4()),
                        worker_ref, profile_id, acquire))
            db.commit()
            with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                self.release()
            self.assertEqual(self.ledger.native(rid), before)
            db.execute("UPDATE reservations SET created=? WHERE state='consumed'", (refused_second + 1,))
            db.execute("UPDATE reservations SET worker_ref=? WHERE state='consumed'", (f"Owner/{uuid4()}",))
            db.commit()
            with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                self.release()
            self.assertEqual(self.ledger.native(rid), before)
            db.execute("UPDATE reservations SET worker_ref=? WHERE state='consumed'", (worker_ref,))
            db.commit()
            self.release()
            self.assertEqual(db.execute("SELECT state FROM reservations WHERE state='consumed'").fetchall(),
                             [("consumed",)])
        self.assertEqual(self.ledger.native(rid)["phase"], "reserve-refused")
        self.assertEqual(self.retry()["unit"]["retry_of"], rid)

    def test_release_refuses_mismatched_or_duplicate_gate_history(self):
        self.no_route()
        original = self.log.read_text()
        for content in (original + original, original.replace("[reviewer]", "[other-lane]")):
            self.log.write_text(content)
            with self.assertRaisesRegex(review.Refused, "native-reservation-pointer-unknown"):
                self.release()



class DispatchTests(HTTPRepository):
    def test_explicit_base_and_diff_are_rechecked_and_bound_to_request(self):
        base = self.merge_candidate()
        row = self.dispatch(base_commit=base)
        pins = row["unit"]["subject"]
        _, diff = review.check(self.cfg, self.mesh, row)
        self.assertEqual(pins["base_commit"], base)
        self.assertEqual(pins["diff_sha256"], hashlib.sha256(diff.encode()).hexdigest())
        self.assertEqual(review.digest(row["unit"]), row["id"])
        self.assertEqual(self.dispatch(base_commit=base), row)
        for field in ("base_commit", "diff_sha256"):
            with self.subTest(field=field):
                tampered = dict(row["unit"], subject={**pins, field: "0" * len(pins[field])})
                self.ledger.db.execute("UPDATE requests SET unit=? WHERE id=?",
                                       (review.canonical(tampered), row["id"]))
                with self.assertRaisesRegex(review.Refused, "request-corrupt"):
                    self.ledger.get(row["id"])
        wrong_diff = dict(row["unit"], subject=dict(pins, diff_sha256="0" * 64))
        with self.assertRaisesRegex(review.Refused, "subject-changed"):
            review.check(self.cfg, self.mesh, dict(row, unit=wrong_diff))

    def test_evidence_from_mesh_is_separate_and_canonical(self):
        references = self.set_evidence()
        row = self.dispatch(evidence=references)
        unit = row["unit"]
        self.assertEqual(row, self.dispatch(evidence=list(reversed(references))))
        artifact, comment = unit["evidence"]
        self.assertEqual(artifact["content"].encode(), self.artifact_bytes)
        self.assertEqual(artifact["author_id"], REVIEWER)
        self.assertEqual(artifact["author_name"], "reviewer")
        self.assertEqual(comment["author_name"], "original reviewer")
        self.assertEqual(comment["created_at"], self.comments[0]["created_at"])
        self.assertEqual(comment["sha256"], hashlib.sha256("Протокол".encode()).hexdigest())
        self.assertEqual(unit["criteria_sha256"], review.digest(unit["criteria"]))
        self.assertEqual(unit["evidence_sha256"],
                         review.digest([{k: v for k, v in obj.items() if k != "content"}
                                        for obj in unit["evidence"]]))
        self.assertEqual(row["id"], review.digest(unit))

    def test_refuses_untrusted_missing_corrupt_or_unbounded_evidence_before_assigning(self):
        references = self.set_evidence()
        original_artifact, original_bytes = self.artifact.copy(), self.artifact_bytes
        cases = [
            (["Some caller text"], {}, None, "invalid-evidence-reference"),
            (["comment:" + str(uuid4())], {}, None, "evidence-unavailable"),
            (["artifact:" + str(uuid4())], {}, None, "evidence-unavailable"),
            (references, {"task_id": PROJECT}, None, "evidence-unavailable"),
            (references, {"checksum_sha256": "0" * 64}, None, "evidence-integrity"),
            (references, {"checksum_sha256": "", "size_bytes": 1}, b"\xff", "evidence-checksum-required"),
            (references, {"checksum_sha256": hashlib.sha256(b"\xff").hexdigest(),
                          "size_bytes": 1}, b"\xff", "evidence-invalid-utf8"),
            (references, {"size_bytes": 1024 * 1024}, None, "evidence-too-large"),
            (references, {}, b"", "evidence-integrity"),
        ]
        for refs, change, content, reason in cases:
            with self.subTest(reason=reason):
                self.artifact = dict(original_artifact, **change)
                self.artifact_bytes = original_bytes if content is None else content
                with self.assertRaisesRegex(review.Refused, reason):
                    self.dispatch(evidence=refs)
        self.assertEqual(self.ledger.db.execute("SELECT COUNT(*) FROM requests").fetchone()[0], 0)
        self.comments[0]["task_id"] = PROJECT
        with self.assertRaisesRegex(review.Refused, "evidence-task-mismatch"):
            self.dispatch(evidence=references[:1])
        self.comments[0]["task_id"] = TASK
        self.comments[0]["body"] = "界" * 88000
        with self.assertRaisesRegex(review.Refused, "evidence-too-large"):
            self.dispatch(evidence=references[:1])
        self.comments[0]["body"] = "Протокол"
        self.artifact = dict(original_artifact, checksum_sha256="")
        self.artifact_bytes = original_bytes
        refs = [references[0], references[1] + "=" + original_artifact["checksum_sha256"]]
        self.assertEqual(self.dispatch(evidence=refs)["state"], "assigned")

    def test_explicit_retry_preserves_refusal_and_reselects_once_without_changing_review_unit(self):
        first = self.dispatch()
        self.ledger.claim(first["id"])
        self.ledger.gate_intent(first["id"], "reserve", "f" * 64)
        self.ledger.gate_receipt(first["id"], "reserve", dict(RES_ID="fixture", RES_BACKEND="local",
            RES_PROFILE=assignment()["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        self.ledger.gate_intent(first["id"], "end", "f" * 64)
        self.ledger.gate_receipt(first["id"], "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.ledger.fail(first["id"], "native-execution-refused")
        before, native_before = self.ledger.get(first["id"]), self.ledger.native(first["id"])

        def retry(criteria="Check disabled behavior."):
            return review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, TASK,
                self.repo, self.commit, self.files, criteria, retry_request=first["id"])

        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            retry("A different review.")
        second = retry()
        self.assertNotEqual(second["id"], first["id"])
        self.assertEqual(second["unit"], dict(first["unit"], retry_of=first["id"]))
        self.assertEqual(second["assignment"], assignment())
        self.selector.unlink()  # A repeated explicit retry observes its durable new assignment.
        self.assertEqual(retry(), second)
        self.assertEqual(self.dispatch(), before)  # Ordinary replay still never relaunches a refusal.
        self.assertEqual(self.ledger.get(first["id"]), before)
        self.assertEqual(self.ledger.native(first["id"]), native_before)
        self.ledger.claim(second["id"])
        self.assertNotEqual(self.ledger.native(second["id"])["lease_id"], native_before["lease_id"])
        with self.assertRaisesRegex(review.Refused, "already-consumed"):
            self.ledger.claim(second["id"])

    def test_explicit_retry_refuses_uncertain_or_prepared_process_and_changed_source(self):
        first = self.dispatch()
        unit = dict(first["unit"], retry_of=first["id"])
        self.ledger.claim(first["id"])
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            self.ledger.assign(unit, assignment())
        self.ledger.gate_intent(first["id"], "reserve", "f" * 64)
        self.ledger.gate_receipt(first["id"], "reserve", dict(RES_ID="fixture", RES_BACKEND="local",
            RES_PROFILE=assignment()["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        self.ledger.gate_intent(first["id"], "end", "f" * 64)
        self.ledger.gate_receipt(first["id"], "end", {"RELEASE_CONFIRMED": "1"}, True)
        self.ledger.fail(first["id"], "native-execution-refused")
        for field, value in (("runtime", "{}"), ("pid", 12345), ("released", 0)):
            original = self.ledger.db.execute("SELECT " + field + " FROM native_leases").fetchone()[0]
            self.ledger.db.execute("UPDATE native_leases SET " + field + "=?", (value,))
            with self.subTest(field=field), self.assertRaisesRegex(review.Refused, "retry-requires"):
                self.ledger.assign(unit, assignment())
            self.ledger.db.execute("UPDATE native_leases SET " + field + "=?", (original,))
        self.source["description"] = "Changed after the refusal."
        with self.assertRaisesRegex(review.Refused, "retry-requires"):
            review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, TASK,
                self.repo, self.commit, self.files, "Check disabled behavior.", retry_request=first["id"])
        self.assertEqual(self.ledger.db.execute("SELECT count(*) FROM requests").fetchone()[0], 1)

    def test_existing_hold_refuses_before_assignment_and_unheld_control_succeeds(self):
        unheld = copy.deepcopy(self.source)
        for labels in (["kind:ops", "hold"], [{"name": "hold"}, {"name": "kind:ops"}]):
            self.source["labels"] = labels
            before = copy.deepcopy(self.source)
            with self.subTest(labels=labels), self.assertRaisesRegex(review.Refused, "source-held"):
                self.dispatch()
            self.assertEqual(self.source, before)
            self.assertEqual(self.ledger.db.execute("SELECT count(*) FROM requests").fetchone()[0], 0)
            self.assertEqual(self.ledger.db.execute("SELECT count(*) FROM native_leases").fetchone()[0], 0)
            self.assertTrue(all(method == "GET" for method, _ in self.calls))
            self.assertEqual(self.comments, [])
        self.source = unheld
        row = self.dispatch()
        self.assertEqual(row["state"], "assigned")
        self.assertEqual(self.source, unheld)

    def test_assignment_uses_authenticated_selector_and_never_mutates_source(self):
        before = copy.deepcopy(self.source)
        row = self.dispatch()
        self.assertEqual(row["assignment"], assignment())
        self.assertEqual(row["source"]["workspace_id"], WORKSPACE)
        self.selector.unlink()  # Replays must use the durable assignment.
        self.assertEqual(self.dispatch(), row)
        self.assertEqual(self.source, before)
        self.assertTrue(self.calls)
        self.assertTrue(all(method == "GET" for method, _ in self.calls))

    def test_wrong_owner_workspace_paused_or_self_selection_never_assigns(self):
        for field, value in (("assignee_id", REVIEWER), ("completion_signal", True)):
            before = self.source.copy()
            self.source[field] = value
            with self.subTest(field=field), self.assertRaises(review.Refused):
                self.dispatch()
            self.source = before
        self.workspace = str(uuid4())
        with self.assertRaisesRegex(review.Refused, "workspace-mismatch"):
            self.dispatch()
        self.workspace = WORKSPACE
        self.reviewer.paused = True
        with self.assertRaisesRegex(review.Refused, "paused"):
            self.dispatch()
        self.reviewer.paused = False
        self.reviewer_id = OWNER
        with self.assertRaisesRegex(review.Refused, "independent-reviewer"):
            self.dispatch()
        self.assertEqual(self.ledger.db.execute("SELECT count(*) FROM requests").fetchone()[0], 0)
        self.assertTrue(all(method == "GET" for method, _ in self.calls))


class FullCodexInputTests(HTTPRepository):
    LIMIT = 1_048_576
    CRITERIA = "Check the complete disabled package."

    def setUp(self):
        super().setUp()
        from mesh_runner.store import Store

        for index in range(9):
            name = f"component-{index}.py"
            (self.repo / name).write_text(f"# component {index}\n" + "# disabled module\n" * 6720)
            self.files[name] = ""
        self.git("add", ".")
        self.git("commit", "-m", "test: add full package")
        self.older_base = self.git("rev-parse", "HEAD").strip()
        self.git("commit", "--allow-empty", "-m", "test: pin explicit base")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.base = self.commit
        self.markers = {name: f"candidate-{index:02}" for index, name in enumerate(self.files)}
        for name, marker in self.markers.items():
            with (self.repo / name).open("a") as source:
                source.write(f"# {marker}\n")
        self.git("add", ".")
        self.git("commit", "-m", "test: update every pinned file")
        self.commit = self.git("rev-parse", "HEAD").strip()
        self.files = {name: hashlib.sha256((self.repo / name).read_bytes()).hexdigest() for name in self.files}
        self.diff = self.git("diff", "--full-index", "--binary", self.base, self.commit, "--", *self.files)
        total = sum(len((self.repo / name).read_text()) for name in self.files) + len(self.diff)
        self.assertGreater(total, self.LIMIT)
        self.assertLess(total, 1152 * 1024)
        self.subject = dict(repository=str(self.repo), commit=self.commit, base_commit=self.base,
                            files=self.files, diff_sha256=hashlib.sha256(self.diff.encode()).hexdigest())

        self.selector.write_text(self.selector.read_text().replace("'codex'", "'claude'", 1)
                                 .replace("'family': 'claude'", "'family': 'codex'")
                                 .replace("claude/subscription", "codex/subscription"))
        provider = self.root / "provider"
        provider.write_text(f"#!{sys.executable}\n" + r'''
import hashlib, json, os, sys, tomllib
from pathlib import Path

root = Path(__file__).parent
with (root / "launches").open("a") as out:
    out.write("native\n")
assert not any(k.startswith("MESH_") for k in os.environ)
assert "SSH_AUTH_SOCK" not in os.environ
assert "--sandbox" in sys.argv and sys.argv[sys.argv.index("--sandbox") + 1] == "read-only"
for restriction in ('approval_policy="never"', 'web_search="disabled"', 'features.shell_tool=false',
                    'features.apps=false', 'features.multi_agent=false'):
    assert restriction in sys.argv
session = "00000002-1111-4111-8111-111111111111"
if "exec" in sys.argv:
    assert sys.argv[sys.argv.index("--profile") + 1] == "reviewer"
    disabled = tomllib.loads(next(arg for arg in sys.argv if arg.startswith("mcp_servers=")))["mcp_servers"]
    assert disabled == {name: {"enabled": False} for name in ("base-server", "base.http", "profile-only")}
    prompt = sys.stdin.read()
    assert len(prompt) > 1048576
    print(json.dumps({"type": "thread.started", "thread_id": session}, separators=(",", ":")))
    print('Error: turn/start: turn/start failed: Input exceeds the maximum length of 1048576 characters. '
          '(code -32602), data: {"input_error_code":"input_too_large","max_chars":1048576,'
          '"actual_chars":%d}' % len(prompt), file=sys.stderr)
    sys.exit(1)

assert "app-server" in sys.argv and "stdio://" in sys.argv
assert "--profile" not in sys.argv and "-p" not in sys.argv
disabled = tomllib.loads(next(arg for arg in sys.argv if arg.startswith("mcp_servers=")))["mcp_servers"]
assert disabled == {"base-server": {"enabled": False, "command": "false"},
                   "base.http": {"enabled": False, "url": "http://127.0.0.1:0"}}
assert all("reviewer-private" not in arg for arg in sys.argv)
assert 'plugins={"_default"={enabled=false},"base-plugin"={enabled=false}}' in sys.argv
assert 'model="test-review-model"' in sys.argv
assert 'model_reasoning_effort="high"' in sys.argv
assert "model_auto_compact_token_limit=120000" in sys.argv
assert "features.hooks=false" in sys.argv and "notify=[]" in sys.argv
def request(method):
    msg = json.loads(sys.stdin.readline())
    assert msg["method"] == method
    return msg
def emit(msg):
    print(json.dumps(msg), flush=True)
def reply(msg, result):
    emit({"id": msg["id"], "result": result})

reply(request("initialize"), {})
request("initialized")
msg = request("thread/start")
assert msg["params"]["sandbox"] == "read-only"
assert msg["params"]["approvalPolicy"] == "never"
reply(msg, {"thread": {"id": session}})
msg = request("thread/inject_items")
if (root / "interrupt").exists():
    sys.stdin.buffer.read()
    sys.exit(1)
assert msg["params"]["threadId"] == session
parts = []
for item in msg["params"]["items"]:
    assert item["type"] == "message" and item["role"] == "user"
    for content in item["content"]:
        assert content["type"] == "input_text"
        parts.append(content["text"])
history = "".join(parts)
reply(msg, {})
msg = request("turn/start")
assert msg["params"]["threadId"] == session
current = "".join(item["text"] for item in msg["params"]["input"])
assert 0 < len(current) <= 1048576
# External boundary: reproduce the observed Codex 0.177.4 pre-turn compaction.
if len(history.encode()) > 120000 * 4:
    history = history[:40000] + "…tokens truncated…" + history[-40000:]
data = history + current
assert len(data) > 1048576
preamble, body = data.split("\n", 1)
payload, end = json.JSONDecoder().raw_decode(body)
assert body[end:].strip()
prompt = preamble + "\n" + body[:end]
subject = dict(payload["subject"])
subject.update(files={name: hashlib.sha256(source.encode()).hexdigest()
                      for name, source in payload["files"].items()},
               diff_sha256=hashlib.sha256(payload["diff"].encode()).hexdigest())
(root / "at-native.json").write_text(json.dumps(dict(
    subject=subject, request_id=payload["request_id"], criteria=payload["criteria"],
    prompt_sha256=hashlib.sha256(prompt.encode()).hexdigest())))
markers = [source.splitlines()[-1] for source in payload["files"].values()]
added = [line[1:] for line in payload["diff"].splitlines() if line.startswith("+# candidate-")]
assert sorted(added) == sorted(markers)
turn = {"id": "test-turn", "status": "inProgress"}
reply(msg, {"turn": turn})
emit({"method": "item/completed", "params": {"threadId": session, "turnId": "test-turn",
      "item": {"type": "agentMessage", "text": "SHIP\n" + "\n".join(markers + added)}}})
emit({"method": "turn/completed", "params": {"threadId": session, "turn": dict(turn, status="completed")}})
assert not sys.stdin.read()
''')
        provider.chmod(0o700)
        gate = self.root / "account-gate.py"
        gate.write_text(r'''
import os
from pathlib import Path
phase = os.environ["MESH_RUNNER_PHASE"]
lease = os.environ["MESH_RUNNER_ATTEMPT"]
if phase == "reserve":
    print("RES_ID=" + lease)
    print("RES_BACKEND=local\nRES_PROFILE=codex/subscription\nACCOUNT_CAPACITY_READY=1")
elif phase == "admit":
    print("RES_CONSUMED=1\nRES_GENERATION=" + lease)
elif phase == "renew" and Path(__file__).with_name("interrupt").exists():
    raise SystemExit(3)
elif phase == "end":
    if not Path(__file__).with_suffix(".held").exists():
        print("RELEASE_CONFIRMED=1")
''')
        self.held = gate.with_suffix(".held")
        for name in ("owner", "reviewer"):
            key = self.root / (name + ".key")
            key.write_text(f"fixture-{name}-key")
            key.chmod(0o600)
        codex_home = self.root / ".codex"
        codex_home.mkdir()
        (codex_home / "config.toml").write_text(
            '[mcp_servers.base-server]\ncommand = "/reviewer-private/bin/tool"\n'
            '[mcp_servers."base.http"]\nurl = "https://example.invalid/reviewer-private"\n'
            '[plugins.base-plugin]\nenabled = true\n')
        (codex_home / "reviewer.config.toml").write_text(
            'model = "test-review-model"\nmodel_reasoning_effort = "high"\n'
            'model_auto_compact_token_limit = 120000\n'
            '[mcp_servers.profile-only]\ncommand = "/usr/bin/false"\n'
            '[plugins.profile-plugin]\nenabled = true\n')
        cfg = self.root / "runner.toml"
        cfg.write_text(f'''
[runner]
mesh_url={json.dumps(self.cfg.mesh_url)}
state_dir={json.dumps(str(self.root))}
memory_hold_free_pct=0
memory_hold_swap_mb=0
load_hold_per_cpu=1000000
reviewer_select_command={json.dumps(self.cfg.reviewer_select_command)}
[[agents]]
name="owner"
harness="claude"
key_file={json.dumps(str(self.root / "owner.key"))}
profile_dir={json.dumps(str(self.root))}
[[agents]]
name="reviewer"
harness="codex"
max_parallel=1
key_file={json.dumps(str(self.root / "reviewer.key"))}
profile_dir={json.dumps(str(self.root))}
binary={json.dumps(str(provider))}
codex_profile="reviewer"
start_gate_command={json.dumps([sys.executable, str(gate)])}
turn_end_command={json.dumps([sys.executable, str(gate)])}
[agents.env]
HOME={json.dumps(str(self.root))}
''')
        (self.root / "status.json").write_text(json.dumps({"unix": time.time(),
            "agents": [{"agent": "reviewer", "cap": 1}]}))
        store = Store(self.root / "runner.sqlite")
        store.close()
        self.cli = [sys.executable, "-m", "mesh_runner.cli", "ops-prechange"]
        self.config_path = cfg
        self.native_ledger = review.Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(self.native_ledger.close)
        self.auth = ["--config", str(cfg), "--agent", "owner"]
        self.pins = ["--task", TASK, "--repository", str(self.repo), "--commit", self.commit,
                     "--base-commit", self.base, "--criteria", self.CRITERIA]
        for path, checksum in self.files.items():
            self.pins.extend(("--file", f"{path}={checksum}"))

    def call(self, action, *options, expected=0):
        result = subprocess.run([*self.cli, action, *self.auth, *options], text=True,
                                capture_output=True, timeout=30)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def assert_delivery(self, row):
        contents = {name: (self.repo / name).read_text() for name in self.files}
        prompt = worker.prompt(row, contents, self.diff)
        self.assertEqual(json.loads((self.root / "at-native.json").read_text()),
                         dict(subject=self.subject, request_id=row["id"], criteria=self.CRITERIA,
                              prompt_sha256=hashlib.sha256(prompt.encode()).hexdigest()))
        self.assertEqual(row["unit"]["subject"], self.subject)
        self.assertEqual(row["unit"]["criteria"], self.CRITERIA)
        self.assertEqual(row["assignment"]["agent_id"], REVIEWER)
        self.assertNotEqual(row["assignment"]["agent_id"], OWNER)
        self.assertTrue(review.native_consumed(row["native"]))
        self.assertTrue(row["native"]["released"])
        self.assertEqual(row["native"]["phase"], "end-done")
        self.assertEqual(row["native"]["runtime"]["input_transport"], "codex-split-turn-v2")
        assignment = self.comments[-2]
        self.assertEqual(assignment["author_id"], REVIEWER)
        self.assertEqual(json.loads(assignment["body"].split(" ", 3)[-1])["subject"], self.subject)
        verdict = self.comments[-1]
        self.assertEqual(verdict["id"], row["comment_id"])
        self.assertEqual(verdict["author_id"], REVIEWER)
        self.assertIn(f"Verify: SHIP @{self.commit}\n", verdict["body"])
        self.assertIn(f"Base: {self.base}; Diff SHA256: {self.subject['diff_sha256']}\n", verdict["body"])
        self.assertIn(f"Files: {review.canonical(self.files)}\n", verdict["body"])
        self.assertIn(f"Criteria SHA256: {review.digest(self.CRITERIA)}; reviewer: reviewer\n", verdict["body"])
        for marker in self.markers.values():
            self.assertEqual(verdict["body"].count(marker), 2)
        self.assertEqual(self.call("receipt", "--request", row["id"]), row)

    def test_cli_dispatches_full_package_to_native_codex(self):
        proc = subprocess.run([*self.cli, "dispatch", *self.auth, *self.pins],
                              text=True, capture_output=True, timeout=30)
        if proc.returncode:
            logs = list((self.root / "logs").glob("ops-prechange-*.stderr"))
            self.fail(proc.stdout + proc.stderr + "\n".join(log.read_text() for log in logs))
        result = json.loads(proc.stdout)
        self.assert_delivery(result)
        self.assertEqual(self.call("dispatch", *self.pins), result)
        self.assertEqual((self.root / "launches").read_text().splitlines(), ["native"])

    def test_cli_retries_interrupted_split_transport_once(self):
        interrupt = self.root / "interrupt"
        interrupt.touch()
        self.held.touch()
        cfg = load(self.config_path)
        ledger = self.native_ledger
        row = review.dispatch(cfg, cfg.agents[0], self.mesh, ledger, TASK, self.repo, self.commit,
                              self.files, self.CRITERIA, base_commit=self.base)
        rid = row["id"]
        with patch.object(worker, "HEARTBEAT_SECONDS", 1):
            with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
                worker.run(cfg, self.config_path, ledger, row)
        interrupt.unlink()
        log = self.root / "logs" / ("ops-prechange-" + rid + ".jsonl")
        stderr = log.with_suffix(".stderr")
        startup = log.read_bytes()
        self.assertEqual(len(startup), 77)
        self.assertEqual(stderr.read_bytes(), b"")
        retry = ["--retry-interrupted-native", rid]

        def refused(reason, *extra):
            result = self.call("dispatch", *self.pins, *retry, *extra, expected=3)
            self.assertEqual(result["reason"], reason)
            self.assertEqual([r["id"] for r in ledger.history(TASK)], [rid])
            self.assertEqual((self.root / "launches").read_text().splitlines(), ["native"])

        refused("retry-requires-settled-codex-interruption")
        self.held.unlink()
        admission.execute(cfg, ledger, rid, "end")
        original = self.call("receipt", "--request", rid)
        self.assertEqual(original["error"], "native-execution-refused")
        # Exercise the actual process-group check with a live fixture PID.
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        try:
            ledger.db.execute("UPDATE native_leases SET pid=? WHERE request_id=?", (proc.pid, rid))
            refused("retry-requires-settled-codex-interruption")
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            ledger.db.execute("UPDATE native_leases SET pid=? WHERE request_id=?", (original["native"]["pid"], rid))
        for output in (startup[:-1], startup + startup, startup + b'{"type":"turn.started"}\n',
                       startup + b'{"type":"item.completed"}\n'):
            log.write_bytes(output)
            refused("retry-native-interruption-not-proven")
        log.write_bytes(startup)
        stderr.write_bytes(b"ambiguous")
        refused("retry-native-interruption-not-proven")
        stderr.write_bytes(b"")
        refused("retry-requires-released-unlaunched-request", "--base-commit", self.older_base)
        refused("retry-requires-released-unlaunched-request", "--criteria", "Changed scope.")
        continued = self.call("dispatch", *self.pins, *retry)
        self.assertEqual(continued["unit"]["retry_of"], rid)
        proof = continued["unit"]["interrupted_native"]
        self.assertEqual(proof["classification"], "codex-split-thread-only-v1")
        self.assertEqual(proof["stdout_sha256"], hashlib.sha256(startup).hexdigest())
        self.assertEqual(proof["stderr_sha256"], hashlib.sha256(b"").hexdigest())
        self.assertEqual(proof["runtime_sha256"], review.digest(original["native"]["runtime"]))
        self.assertEqual({k: v for k, v in continued["unit"].items() if k not in {"retry_of", "interrupted_native"}},
                         original["unit"])
        self.assertNotEqual(continued["native"]["lease_id"], original["native"]["lease_id"])
        self.assertNotEqual(continued["native"]["gate"]["RES_ID"], original["native"]["gate"]["RES_ID"])
        self.assertEqual(self.call("dispatch", *self.pins, *retry), continued)
        self.assertEqual(self.call("receipt", "--request", rid), original)
        self.assertEqual(log.read_bytes(), startup)
        self.assertEqual((self.root / "launches").read_text().splitlines(), ["native", "native"])
        self.assert_delivery(continued)
        # A different valid thread record must not mint another retry.
        log.write_bytes(startup.replace(b"00000002", b"00000003"))
        result = self.call("dispatch", *self.pins, *retry, expected=3)
        self.assertEqual(result["reason"], "retry-native-interruption-already-used")
        self.assertEqual([r["id"] for r in ledger.history(TASK)], [rid, continued["id"]])

    def legacy_refusal(self):
        cfg = load(self.config_path)
        owner, reviewer = cfg.agents
        ledger = self.native_ledger
        row = review.dispatch(cfg, owner, self.mesh, ledger, TASK, self.repo, self.commit, self.files,
                              self.CRITERIA, base_commit=self.base)
        rid = row["id"]
        ledger.claim(rid)
        review.client(cfg, reviewer).add_comment(TASK, review.assignment_body(row),
                                                 key="ops-prechange-assignment:" + rid)
        for phase in ("reserve", "admit"):
            admission.execute(cfg, ledger, rid, phase)
        lease_id = ledger.native(rid)["lease_id"]
        env = worker.fresh_env(reviewer, TASK)
        adapter = worker.native_adapter(reviewer, row["assignment"], env)
        argv, child_env, _, binding = worker.prepared_runtime(adapter, row, lease_id, self.root, env, None)
        ledger.bind_runtime(rid, binding)
        log = self.root / "logs" / ("ops-prechange-" + rid + ".jsonl")
        log.parent.mkdir()
        for path in (log, log.with_suffix(".stderr")):
            path.touch(mode=0o600)
        source = {name: (self.repo / name).read_text() for name in self.files}
        launch = Launch(argv, self.root, child_env, worker.prompt(row, source, self.diff))
        proc = worker.spawn(adapter, launch, log, ledger, rid)
        self.assertEqual(proc.wait(timeout=10), 1)
        with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
            admission.execute(cfg, ledger, rid, "end")
        ledger.fail(rid, "native-execution-refused")
        return rid, log

    def test_cli_recovers_proven_input_limit_once(self):
        self.held.touch()
        original_id, log = self.legacy_refusal()
        stderr = log.with_suffix(".stderr").read_bytes()
        self.assertIn(b'"input_error_code":"input_too_large"', stderr)
        stdout = log.read_bytes()
        retry = ["--retry-input-too-large", original_id]
        launches = self.root / "launches"

        def refused(reason, *extra):
            self.assertEqual(self.call("dispatch", *self.pins, *retry, *extra, expected=3)["reason"], reason)
            self.assertEqual(launches.read_text().splitlines(), ["native"])
            self.assertEqual([row["id"] for row in self.native_ledger.history(TASK)], [original_id])

        unreleased = self.call("receipt", "--request", original_id)
        self.assertFalse(unreleased["native"]["released"])
        refused("retry-requires-settled-codex-input-limit")
        self.held.unlink()
        admission.execute(load(self.config_path), self.native_ledger, original_id, "end")
        original = self.call("receipt", "--request", original_id)
        self.assertTrue(original["native"]["released"])
        self.assertIsNone(original["verdict"])
        refused("retry-input-limit-pins-mismatch", "--base-commit", self.older_base)
        refused("retry-input-limit-pins-mismatch", "--criteria", "Changed criteria.")

        log.write_bytes(stdout + b'{"type":"turn.started"}\n')
        refused("retry-input-limit-not-proven")
        log.write_bytes(stdout)
        with log.with_suffix(".stderr").open("ab") as error:
            error.write(b"Ambiguous additional failure.\n")
        refused("retry-input-limit-not-proven")
        log.with_suffix(".stderr").write_bytes(stderr)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.call, "dispatch", *self.pins, *retry)
            second = pool.submit(self.call, "dispatch", *self.pins, *retry)
            continued = first.result()
            self.assertEqual(second.result(), continued)
        self.assertEqual(self.call("dispatch", *self.pins, *retry), continued)
        self.assertEqual(self.call("receipt", "--request", original_id), original)
        self.assertEqual(continued["unit"]["retry_of"], original_id)
        self.assertEqual({k: v for k, v in continued["unit"].items() if k not in {"retry_of", "input_limit"}},
                         original["unit"])
        self.assertNotEqual(continued["native"]["lease_id"], original["native"]["lease_id"])
        self.assertEqual(continued["unit"]["input_limit"]["stdout_sha256"], hashlib.sha256(stdout).hexdigest())
        self.assertEqual(continued["unit"]["input_limit"]["stderr_sha256"], hashlib.sha256(stderr).hexdigest())
        proof = continued["unit"]["input_limit"]
        self.assertEqual(proof["classification"], "codex-turn-start-input-too-large-v1")
        self.assertEqual(proof["max_chars"], self.LIMIT)
        self.assertGreater(proof["actual_chars"], self.LIMIT)
        self.assertEqual(proof["pid"], original["native"]["pid"])
        self.assertEqual(proof["lease_id"], original["native"]["lease_id"])
        self.assertEqual(proof["reservation_id"], original["native"]["gate"]["RES_ID"])
        self.assertEqual(continued["unit"]["input_limit"]["runtime_sha256"], review.digest(original["native"]["runtime"]))
        self.assertEqual(launches.read_text().splitlines(), ["native", "native"])
        self.assert_delivery(continued)


class NativeGateSubprocessTests(HTTPRepository):
    def test_execute_runs_gate_subprocess_with_session_env_and_json_or_kv(self):
        gate_script = self.root / "native_gate.py"
        gate_script.write_text(
            "import json, os, sys\n"
            "phase = os.environ['MESH_RUNNER_PHASE']\n"
            "lease = os.environ['MESH_RUNNER_ATTEMPT']\n"
            "assert os.environ['MESH_RUNNER_CHECKOUT_SESSION'] == lease\n"
            "assert 'MESH_RUNNER_CHECKOUT_GENERATION' not in os.environ\n"
            f"assert os.environ['MESH_RUNNER_EXPECTED_API'] == {self.cfg.mesh_url!r}\n"
            f"assert os.environ['MESH_RUNNER_EXPECTED_KEY_SHA256'] == "
            f"{hashlib.sha256(self.reviewer.key.encode('utf-8')).hexdigest()!r}\n"
            "if os.environ.get('FORCE_FAIL_GATE') == '1':\n"
            "    print('RES_ID=partial-1')\n"
            "    sys.exit(1)\n"
            "if phase == 'reserve':\n"
            "    print('RES_ID=res-1')\n"
            "    print('RES_PROFILE=claude/subscription')\n"
            "    print('RES_BACKEND=local')\n"
            "    print('ACCOUNT_CAPACITY_READY=1')\n"
            "elif phase == 'admit':\n"
            "    print(json.dumps({'RES_CONSUMED': '1', 'RES_GENERATION': lease}))\n"
            "elif phase == 'renew':\n"
            "    print(json.dumps({'values': {'RES_RENEW_FAILS': '0'}}))\n"
            "elif phase == 'end':\n"
            "    print(json.dumps({'RELEASE_CONFIRMED': '1'}))\n"
        )
        gate_script.chmod(0o700)
        cmd = [sys.executable, str(gate_script)]
        self.reviewer.start_gate_command = cmd
        self.reviewer.turn_end_command = cmd
        row = self.dispatch()
        self.ledger.claim(row["id"])
        for phase in ("reserve", "admit", "renew", "end"):
            admission.execute(self.cfg, self.ledger, row["id"], phase)
        native = self.ledger.native(row["id"])
        self.assertEqual(native["phase"], "end-done")
        self.assertEqual(native["gate"]["RES_ID"], "res-1")
        self.assertEqual(native["gate"]["RES_CONSUMED"], "1")
        self.assertTrue(native["released"])

    def test_server_permit_and_capacity_receipts_are_bound_to_the_native_review(self):
        gate_script = self.root / "server_gate.py"
        gate_script.write_text(f"""
import json, os
phase = os.environ["MESH_RUNNER_PHASE"]
lease = os.environ["MESH_RUNNER_ATTEMPT"]
assert "MESH_RUNNER_CHECKOUT_GENERATION" not in os.environ
assert "MESH_RUNNER_CHECKOUT_REQUEST" not in os.environ
if phase == "reserve":
    assert "MESH_RUNNER_OPS_PRECHANGE_REQUEST" not in os.environ
    output = dict(RES_ID="server-intent", RES_PROFILE="claude/subscription",
                  RES_BACKEND="server", ACCOUNT_CAPACITY_READY="1",
                  RES_OPS_PRECHANGE_BINDING="reviewer", RES_OPS_PRECHANGE_RESOURCE_WORKSPACE={WORKSPACE!r})
else:
    assert os.environ["MESH_RUNNER_OPS_PRECHANGE_REQUEST"] == lease
    assert os.environ["MESH_RUNNER_OPS_PRECHANGE_GENERATION"] == "5"
    assert os.environ["MESH_RUNNER_OPS_PRECHANGE_OWNER"] == {OWNER!r}
    assert os.environ["MESH_RUNNER_GATE_RES_ID"] == "server-intent"
    if phase == "admit":
        output = dict(RES_ADMITTED="1", RES_CONSUMED="1", RES_GENERATION="5")
    elif phase == "renew":
        output = {{}} if os.environ.get("TEST_NO_RENEW_RECEIPT") else dict(RES_OPS_PRECHANGE_RENEWED="1")
    elif phase == "end":
        output = {{}} if os.environ.get("TEST_NO_RELEASE_RECEIPT") else dict(RELEASE_CONFIRMED="1")
print(json.dumps(output))
""")
        gate_script.chmod(0o700)
        command = [sys.executable, str(gate_script)]
        self.reviewer.start_gate_command = self.reviewer.turn_end_command = command
        row = self.dispatch()
        rid = row["id"]
        self.ledger.claim(rid)
        native = self.ledger.native(rid)
        with patch.dict(os.environ, {"MESH_RUNNER_OPS_PRECHANGE_REQUEST": SESSION,
                                     "MESH_RUNNER_CHECKOUT_REQUEST": SESSION,
                                     "MESH_RUNNER_CHECKOUT_GENERATION": "999"}):
            admission.execute(self.cfg, self.ledger, rid, "reserve")
            with self.assertRaisesRegex(review.Refused, "native-capacity-binding-mismatch"):
                admission.execute(self.cfg, self.ledger, rid, "admit")
            with self.assertRaisesRegex(review.Refused, "source-owner-required"):
                review.authorize_server_capacity(self.ledger, row, review.client(self.cfg, self.reviewer))
            self.assertEqual(self.permits, [])
            for wrong in ({"reviewer_id": OWNER}, {"profile_id": "foreign"}, {"request_id": SESSION},
                          {"generation": True}, {"owner_id": REVIEWER}):
                with self.subTest(wrong=wrong):
                    self.permit_override = wrong
                    with self.assertRaisesRegex(review.Refused, "native-server-permit-mismatch"):
                        review.authorize_server_capacity(self.ledger, row, self.mesh)
            self.permit_override = {}
            review.authorize_server_capacity(self.ledger, row, self.mesh)
            self.assertEqual(self.permits[-1], dict(task_id=TASK, reviewer_id=REVIEWER,
                             profile_id="claude/subscription", request_id=native["lease_id"]))
            admission.execute(self.cfg, self.ledger, rid, "admit")
            self.ledger.bind_runtime(rid, dict(family="claude", profile_id="claude/subscription"))
            self.ledger.spawned(rid, 10)
            admission.execute(self.cfg, self.ledger, rid, "renew")
            with patch.dict(os.environ, {"TEST_NO_RENEW_RECEIPT": "1"}):
                with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
                    admission.execute(self.cfg, self.ledger, rid, "renew")
            self.assertEqual(self.ledger.native(rid)["phase"], "renew-uncertain")
            with patch.dict(os.environ, {"TEST_NO_RELEASE_RECEIPT": "1"}):
                with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
                    admission.execute(self.cfg, self.ledger, rid, "end")
            self.assertFalse(self.ledger.native(rid)["released"])
            admission.execute(self.cfg, self.ledger, rid, "end")
            self.assertTrue(self.ledger.native(rid)["released"])
            self.ledger.save_result(rid, REVIEWER, SESSION, "SHIP")

    def test_execute_records_partial_output_when_subprocess_fails(self):
        gate_script = self.root / "native_gate_fail.py"
        gate_script.write_text("import sys\nprint('RES_ID=partial-1')\nsys.exit(1)\n")
        gate_script.chmod(0o700)
        cmd = [sys.executable, str(gate_script)]
        self.reviewer.start_gate_command = cmd
        self.reviewer.turn_end_command = cmd
        row = self.dispatch()
        self.ledger.claim(row["id"])
        with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
            admission.execute(self.cfg, self.ledger, row["id"], "reserve")
        failed_native = self.ledger.native(row["id"])
        self.assertEqual(failed_native["phase"], "reserve-uncertain")
        self.assertEqual(failed_native["gate"]["RES_ID"], "partial-1")


if __name__ == "__main__":
    unittest.main()
