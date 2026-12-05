"""Exact source requests through a supervisor and real checkout registry."""

import copy
from dataclasses import replace
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from mesh_runner import source_transform as source
import test_source_checkout as checkout_fixtures


def _fork_runtime_check(channel, runtime):
    from mesh_runner import source_requests as requests
    from mesh_runner.adapters.base import precise_stamp
    try:
        try:
            requests._runtime(runtime)
            old_refused = False
        except Exception:
            old_refused = True
        # A real fork retains argv, cwd, executable and source hashes. Only the
        # newly observed process identity changes for the positive control.
        runtime["process"] = {"pid": os.getpid(), "start": precise_stamp(os.getpid())}
        requests._runtime(runtime)
        channel.send((old_refused, True, runtime["process"]))
    finally:
        channel.close()


class SourceRequestTests(unittest.TestCase):
    def setUp(self):
        self.checkout = checkout_fixtures.SourceCheckoutTests()
        self.checkout.setUp()
        self.addCleanup(self.checkout.doCleanups)
        self.runner = SimpleNamespace(
            pool=self.checkout.pool, store=self.checkout.store,
            agent=SimpleNamespace(name="fixture"),
            cfg=SimpleNamespace(state_dir=self.checkout.slot.parent / "requests",
                                source_preparation_enabled=False))
        with self.checkout.hold() as held:
            self.manifest = json.loads(self.checkout.manifest(held))

    def request(self, operation="plan"):
        value = copy.deepcopy(self.manifest)
        value["operation"] = "codex-request-patch-" + operation + "-v1"
        if operation == "derive":
            for output in value["outputs"].values():
                del output["after"]
        if operation == "inventory":
            value = {"version": 1, "operation": "codex-request-source-inventory-v1",
                     "checkout": value["checkout"]}
        return value

    def authorize(self, request, *, write=False):
        from mesh_runner import source_authority, source_requests as requests
        from mesh_runner.adapters.base import precise_stamp
        raw = requests.encode(request)
        interpreter = Path(sys.executable).resolve()
        runtime = {
            "process": {"pid": os.getpid(), "start": precise_stamp(os.getpid())},
            "interpreter": {"path": str(interpreter),
                            "sha256": hashlib.sha256(interpreter.read_bytes()).hexdigest()},
            "argv_sha256": hashlib.sha256(requests.encode(sys.orig_argv)).hexdigest(),
            "cwd": str(Path.cwd().resolve()),
            "modules": {name: hashlib.sha256(
                (Path(requests.__file__).parent / (name + ".py")).read_bytes()).hexdigest()
                        for name in requests.MODULES},
            "git": {"path": str(self.checkout.metadata.executable),
                    "sha256": self.checkout.metadata.sha256}}
        now = int(time.time())
        grant = {"version": 1, "agent": "fixture", "task": self.checkout.attempt.task_id,
                 "attempt": self.checkout.attempt.id, "recorded_path": str(self.checkout.slot),
                 "request_sha256": hashlib.sha256(raw).hexdigest(),
                 "operation": request["operation"], "created": now, "expires": now + 60,
                 "admission": "https://example.test/independent-admission",
                 "runtime": runtime}
        if write:
            grant["write_admission"] = "https://example.test/write-admission"
        self.runner.cfg.source_preparation_enabled = True
        self.runner.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        source_authority.provision(self.runner.cfg.state_dir, [grant])
        return grant, raw

    def set_permits(self, *permits):
        """Adversarial operator file: test runtime validation independently."""
        from mesh_runner import source_authority, source_requests as requests
        path = self.runner.cfg.state_dir / source_authority.DIRECTORY / source_authority.FILE
        path.write_bytes(requests.encode({"version": 1, "permits": list(permits)}))

    def consume(self):
        from mesh_runner.source_requests import consume
        return consume(self.runner)

    def submit(self, request):
        from mesh_runner.source_requests import submit
        return submit(self.runner.cfg.state_dir, "fixture", request)

    def test_disabled_tick_does_not_open_registry_or_spool(self):
        statements = []
        self.checkout.store.db.set_trace_callback(statements.append)
        self.assertIsNone(self.consume())
        self.assertEqual(statements, [])
        self.assertFalse(self.runner.cfg.state_dir.exists())

    def test_static_permit_cannot_activate_a_live_supervisor(self):
        request = self.request()
        self.authorize(request)
        self.submit(request)
        self.runner.cfg.source_preparation_enabled = False
        statements = []
        self.checkout.store.db.set_trace_callback(statements.append)
        self.assertIsNone(self.consume())
        self.assertEqual(statements, [])
        self.checkout.source.assert_outputs_unchanged()

    @unittest.skipUnless("fork" in multiprocessing.get_all_start_methods(), "requires fork")
    def test_same_files_and_argv_do_not_transfer_permit_to_new_process(self):
        grant, _ = self.authorize(self.request())
        context = multiprocessing.get_context("fork")
        reader, writer = context.Pipe(duplex=False)
        child = context.Process(target=_fork_runtime_check,
                                args=(writer, copy.deepcopy(grant["runtime"])))
        try:
            child.start()
            writer.close()
            self.assertTrue(reader.poll(5), "child runtime check did not complete")
            old_refused, fresh_accepted, child_identity = reader.recv()
            self.assertEqual((old_refused, fresh_accepted), (True, True))
            child.join(5)
            self.assertEqual(child.exitcode, 0)
            from mesh_runner.source_requests import _process, _runtime
            dead_runtime = dict(grant["runtime"], process=child_identity)
            with self.assertRaises(ValueError):
                _process(dead_runtime, current=False)
            _runtime(grant["runtime"])
        finally:
            reader.close()
            writer.close()
            if child.pid is not None:
                if child.is_alive():
                    child.kill()
                child.join(5)

    def test_activation_and_withdrawal_are_observed_without_config_reload(self):
        from mesh_runner import source_authority
        request = self.request()
        grant, _ = self.authorize(request)
        self.submit(request)
        self.runner.cfg.source_preparation_enabled = True
        source_authority.provision(self.runner.cfg.state_dir, [])
        self.assertIsNone(self.consume())
        source_authority.provision(self.runner.cfg.state_dir, [grant])
        self.assertEqual(self.consume()["result"], "prepared")
        request = self.request("inventory")
        grant, _ = self.authorize(request)
        self.submit(request)
        source_authority.provision(self.runner.cfg.state_dir, [])
        self.assertIsNone(self.consume())
        self.checkout.source.assert_outputs_unchanged()

    def test_ordinary_runner_tick_consumes_exact_request_once(self):
        import test_runner as runner_fixtures
        from mesh_runner.runner import AgentRunner
        from fakes import FakeMesh

        bench = runner_fixtures.Bench()
        bench.setUp()
        self.addCleanup(bench.doCleanups)
        self.addCleanup(bench.tearDown)
        bench.agent = replace(bench.agent, name="fixture")
        bench.cfg.agents = [bench.agent]
        self.runner = AgentRunner(bench.cfg, bench.agent, self.checkout.store,
                                  mesh=FakeMesh([]), adapter=bench.adapter)
        self.runner.pool = self.checkout.pool
        bench._runners = [self.runner]
        request = self.request()
        self.authorize(request)
        published = self.submit(request)
        receipt_path = Path(published["path"]).with_suffix(".receipt")
        self.runner.tick()
        self.assertEqual(json.loads(receipt_path.read_bytes())["result"], "prepared")
        self.assertFalse(self.checkout.store.db.in_transaction)
        self.assertEqual(self.checkout.store.get(self.checkout.attempt.id).state, "running")
        self.checkout.source.assert_outputs_unchanged()
        receipt = receipt_path.read_bytes()
        self.runner.tick()
        self.assertEqual(receipt_path.read_bytes(), receipt)

    def test_read_operations_are_distinct_and_leave_registry_and_outputs_unchanged(self):
        for operation, result in (("inventory", "inventoried"), ("derive", "derived"),
                                  ("plan", "prepared")):
            with self.subTest(operation=operation):
                request = self.request(operation)
                grant, raw = self.authorize(request)
                published = self.submit(request)
                self.assertEqual(published["sha256"], hashlib.sha256(raw).hexdigest())
                before = self.checkout.store.get(self.checkout.attempt.id)
                receipt = self.consume()
                self.assertEqual(receipt["result"], result)
                self.assertFalse(receipt["writes"])
                self.assertEqual(self.checkout.store.get(before.id), before)
                self.assertFalse(self.checkout.store.db.in_transaction)
                self.checkout.source.assert_outputs_unchanged()
                self.assertIsNone(self.consume())

    def test_apply_requires_separate_exact_write_admission(self):
        request = self.request("apply")
        grant, _ = self.authorize(request, write=True)
        del grant["write_admission"]
        self.set_permits(grant)
        self.submit(request)
        self.assertIsNone(self.consume())
        self.checkout.source.assert_outputs_unchanged()
        grant["write_admission"] = "https://example.test/write-admission"
        self.set_permits(grant)
        self.assertEqual(self.consume()["result"], "applied")
        self.assertEqual((self.checkout.slot / source.PATCH).read_bytes(),
                         self.checkout.source.expected_patch)
        self.assertIsNone(self.consume())

    def test_wrong_runtime_or_authority_refuses_before_registry(self):
        request = self.request()
        original, _ = self.authorize(request)
        self.submit(request)
        variants = []
        for key in ("agent", "recorded_path", "operation", "admission"):
            value = copy.deepcopy(original)
            value[key] = "foreign"
            variants.append(value)
        for key in ("created", "expires"):
            value = copy.deepcopy(original)
            value[key] = 0
            variants.append(value)
        for key in ("argv_sha256", "cwd"):
            value = copy.deepcopy(original)
            value["runtime"][key] = "foreign"
            variants.append(value)
        value = copy.deepcopy(original)
        value["runtime"]["interpreter"]["sha256"] = "0" * 64
        variants.append(value)
        value = copy.deepcopy(original)
        value["runtime"]["modules"]["source_transform"] = "0" * 64
        variants.append(value)
        for process in ({"pid": os.getpid() + 1, "start": original["runtime"]["process"]["start"]},
                        {"pid": os.getpid(), "start": "v2:1.000000"},
                        {"pid": True, "start": original["runtime"]["process"]["start"]},
                        {"pid": os.getpid(), "start": "legacy-start"}):
            value = copy.deepcopy(original)
            value["runtime"]["process"] = process
            variants.append(value)
        for grant in variants:
            with self.subTest(grant=grant):
                self.set_permits(grant)
                statements = []
                self.checkout.store.db.set_trace_callback(statements.append)
                self.assertIsNone(self.consume())
                self.assertEqual(statements, [])
                self.checkout.source.assert_outputs_unchanged()
        self.checkout.store.db.set_trace_callback(None)
        self.set_permits(original)
        self.assertEqual(self.consume()["result"], "prepared")

    def test_request_schema_and_raw_digest_cannot_expand_authority(self):
        from mesh_runner import source_requests as requests
        request = self.request()
        grant, raw = self.authorize(request)
        for field in ("runtime", "shell", "carrier", "headers", "url", "secret_fields"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.submit(dict(request, **{field: "foreign"}))
        path = self.submit(request)["path"]
        # A changed raw input never inherits a canonical permit.
        Path(path).write_bytes(raw + b"\n")
        self.assertEqual(self.consume()["result"], "refused")
        self.checkout.source.assert_outputs_unchanged()

    def test_duplicate_keys_are_rejected_even_with_matching_raw_digest(self):
        request = self.request()
        grant, raw = self.authorize(request)
        path = Path(self.submit(request)["path"])
        changed = raw[:-1] + b', "version": 1}'
        grant["request_sha256"] = hashlib.sha256(changed).hexdigest()
        self.set_permits(grant)
        target = path.with_name(grant["request_sha256"] + ".json")
        target.write_bytes(changed)
        target.chmod(0o600)
        self.assertEqual(self.consume()["result"], "refused")
        self.checkout.source.assert_outputs_unchanged()

    def test_foreign_task_refuses_inside_registry_reservation(self):
        request = self.request()
        grant, _ = self.authorize(request)
        grant["task"] = "foreign-task"
        self.set_permits(grant)
        self.submit(request)
        self.assertEqual(self.consume()["result"], "refused")
        self.checkout.source.assert_outputs_unchanged()
        self.assertFalse(self.checkout.store.db.in_transaction)
        self.checkout.peer.execute("BEGIN IMMEDIATE")
        self.checkout.peer.execute("ROLLBACK")

    def test_foreign_attempt_refuses_inside_registry_reservation(self):
        request = self.request()
        grant, _ = self.authorize(request)
        grant["attempt"] = "foreign-attempt"
        self.set_permits(grant)
        self.submit(request)
        self.assertEqual(self.consume()["result"], "refused")
        self.checkout.source.assert_outputs_unchanged()
        self.assertFalse(self.checkout.store.db.in_transaction)

    def test_durable_claim_blocks_replay_without_receipt(self):
        from mesh_runner import source_requests as requests
        request = self.request("apply")
        grant, _ = self.authorize(request, write=True)
        path = Path(self.submit(request)["path"])
        requests.spool._publish(path.with_suffix(".claim"), {"request": grant["request_sha256"]})
        result = self.consume()
        self.assertEqual(result["result"], "incomplete")
        self.assertTrue(result["writes"])
        self.checkout.source.assert_outputs_unchanged()
        self.assertIsNone(self.consume())

    def test_expiry_during_observation_prevents_write_and_frees_sqlite(self):
        request = self.request("apply")
        grant, _ = self.authorize(request, write=True)
        self.submit(request)
        initial = grant["created"]
        count = 0

        def clock():
            nonlocal count
            count += 1
            return initial if count < 4 else grant["expires"] + 1

        # mock: external system clock; registry, Git and transform remain real.
        with mock.patch("mesh_runner.source_requests.time.time", side_effect=clock):
            self.assertIn(self.consume()["result"], ("refused", "incomplete"))
        self.checkout.source.assert_outputs_unchanged()
        self.assertFalse(self.checkout.store.db.in_transaction)
        self.checkout.peer.execute("BEGIN IMMEDIATE")
        self.checkout.peer.execute("ROLLBACK")

    def test_operator_withdrawal_after_reservation_prevents_apply(self):
        request = self.request("apply")
        self.authorize(request, write=True)
        self.submit(request)
        statements = []

        def observe(statement):
            statements.append(statement)
            if statement == "BEGIN IMMEDIATE":
                from mesh_runner import source_authority
                source_authority.provision(self.runner.cfg.state_dir, [])

        self.checkout.store.db.set_trace_callback(observe)
        try:
            self.assertEqual(self.consume()["result"], "incomplete")
        finally:
            self.checkout.store.db.set_trace_callback(None)
        self.assertIn("BEGIN IMMEDIATE", statements)
        self.assertIn("ROLLBACK", statements)
        self.checkout.source.assert_outputs_unchanged()
        self.assertFalse(self.checkout.store.db.in_transaction)


if __name__ == "__main__":
    unittest.main()
