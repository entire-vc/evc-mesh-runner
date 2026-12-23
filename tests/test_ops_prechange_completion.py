"""Contract checks for the protected server receipt consumed by the launcher."""
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO, StringIO, TextIOWrapper
import json
import stat
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import patch
from urllib.error import HTTPError

from mesh_runner import observation_budget
from mesh_runner.lane_write_policy import LaneWritePolicy
from mesh_runner.mesh import MeshClient, MeshError
from mesh_runner.ops_prechange import Ledger, Refused, artifact_evidence, check, client, command, digest, result_body
from mesh_runner.ops_prechange_completion import https_client, verify
from mesh_runner.ops_prechange_gate import execute
from mesh_runner.ops_prechange_supervisor import Supervisor, enrolled
from mesh_runner.ops_prechange_worker import collect, deliver, fresh_env, native_adapter, runtime_binding
from mesh_runner.reviewer_merge import run_selector
from test_ops_prechange import (COMMENT, OWNER, REVIEWER, SESSION, TASK, WORKSPACE, HTTPRepository,
                                assignment)

RESERVATION = "00000004-0000-4000-8000-000000000001"
PERMIT = "00000004-0000-4000-8000-000000000002"
RELEASE = "00000004-0000-4000-8000-000000000003"
CONSUME = "00000004-0000-4000-8000-000000000004"


def response(payload, status=200):
    stream = BytesIO(json.dumps(payload).encode())
    stream.status = status
    return stream


class ReceiptHTTP:
    def __init__(self):
        self.calls = []
        self.failure = None
        self.status = 200

    def open(self, request, timeout):
        self.calls.append(request)
        if self.failure:
            status, details = self.failure
            raw = json.dumps({"details": details, "message": "untrusted diagnostic"}).encode()
            raise HTTPError(request.full_url, status, "refused", {}, BytesIO(raw))
        return response(self.receipt, self.status)


class CompletionReadback(TestCase):
    def test_atomic_ship_validates_status_receipt_and_scope(self):
        from mesh_runner import ops_prechange_completion as completion

        ship = dict(schema="ops-prechange-ship/v1", reservation_id=RESERVATION,
                    ship_comment_id=COMMENT, replayed=False)
        request = dict(task_id=TASK, body="SHIP\nPinned review.")
        publication = dict(self.pins, request=request)
        expected = (f"https://mesh.invalid/api/v1/workspaces/{WORKSPACE}/runtime/bindings/"
                    f"runtime%2Freviewer/reservations/{RESERVATION}/ops-prechange-ship"
                    f"?resource_owner_workspace_id={OWNER}")

        def open_ship(http, timeout):
            self.assertEqual(http.method, "POST")
            self.assertEqual(http.full_url, expected)
            self.assertEqual(http.get_header("X-agent-key"), "synthetic-reviewer")
            self.assertIsNone(http.get_header("Idempotency-key"))
            self.assertEqual(json.loads(http.data), request)
            stream = BytesIO(raw)
            stream.status = status
            return stream

        mesh = MeshClient("https://mesh.invalid", "synthetic-reviewer", opener=open_ship)
        for status, replayed in ((201, False), (200, True)):
            raw = json.dumps(dict(ship, replayed=replayed)).encode()
            self.assertEqual(completion.publish_ship(mesh, publication), COMMENT)

        failures = [
            (202, json.dumps(ship).encode()),
            (200, json.dumps(ship).encode()),
            (201, json.dumps(dict(ship, replayed=True)).encode()),
            (201, b'{"ship_comment_id":"first","ship_comment_id":"second"}'),
            (201, b'{"replayed":NaN}'),
            (201, json.dumps(dict(ship, reservation_id=OWNER)).encode()),
            (201, json.dumps(dict(ship, replayed=1)).encode()),
            (201, json.dumps(dict(ship, ship_comment_id="missing")).encode()),
            (201, json.dumps(dict(ship, ship_comment_id="00000000-0000-0000-0000-000000000000")).encode()),
            (201, json.dumps(dict(ship, schema="unknown")).encode()),
        ]
        for status, raw in failures:
            with self.subTest(status=status, raw=raw), self.assertRaises(Refused):
                completion.publish_ship(mesh, publication)

    def test_protected_actor_uses_the_agent_key_even_with_extension_auth_configured(self):
        cfg = SimpleNamespace(mesh_url="https://mesh.invalid", mesh_basic_auth="Basic test",
                              extension_token=lambda: "synthetic-extension")
        agent = SimpleNamespace(key="synthetic-reviewer")

        def open_read(request, timeout):
            self.assertEqual(request.get_header("X-agent-key"), agent.key)
            self.assertIsNone(request.get_header("Authorization"))
            return response({"id": REVIEWER})

        with patch("mesh_runner.ops_prechange_completion.build_opener",
                   return_value=SimpleNamespace(open=open_read)):
            self.assertEqual(client(cfg, agent, protected=True).me(), {"id": REVIEWER})

    def test_protected_mesh_reads_reject_ambiguous_responses(self):
        duplicate = b'{"result":{"id":"first","id":"second"}}'
        nonstandard = b'{"result":{"id":"first","extra":Infinity}}'
        valid = b'{"result":{"id":"first"}}'

        def open_read(request, timeout):
            stream = BytesIO(next(bodies))
            stream.status = 200
            return stream

        bodies = iter([duplicate, nonstandard, valid, duplicate])
        with patch("mesh_runner.ops_prechange_completion.build_opener",
                   return_value=SimpleNamespace(open=open_read)):
            protected = https_client("https://mesh.invalid", "synthetic-reader")
        for path in ("/tasks/fixture/comments", "/workspaces/fixture/reservations/fixture"):
            with self.subTest(path=path), self.assertRaisesRegex(MeshError, "response is not JSON"):
                protected.request("GET", path, retry=False)
        self.assertEqual(protected.request("POST", "/fixture/verify", {}), {"result": {"id": "first"}})
        ordinary = MeshClient("https://mesh.invalid", "synthetic-reader", opener=open_read)
        self.assertEqual(ordinary.request("GET", "/tasks/fixture/comments"), {"result": {"id": "second"}})

    def test_protected_comment_history_requires_a_response(self):
        empty_page = b'{"items":[],"total_pages":0,"total_count":0,"page":1,"page_size":100,"has_more":false}'
        bodies = iter([b"", b"null", b"{}", empty_page, b""])

        def open_comments(request, timeout):
            stream = BytesIO(next(bodies))
            stream.status = 200
            return stream

        with patch("mesh_runner.ops_prechange_completion.build_opener",
                   return_value=SimpleNamespace(open=open_comments)):
            protected = https_client("https://mesh.invalid", "synthetic-reader")
        with patch("mesh_runner.mesh.GET_RETRY_DELAYS", ()):
            for _ in range(3):
                with self.assertRaises(MeshError):
                    protected.comments_all(TASK)
        self.assertEqual(protected.comments_all(TASK), [])
        ordinary = MeshClient("https://mesh.invalid", "synthetic-reader", opener=open_comments)
        self.assertEqual(ordinary.comments_all(TASK), [])

    def test_protected_history_rejects_malformed_comments_and_incomplete_pages(self):
        comment = dict(id=COMMENT, task_id=TASK, author_id=REVIEWER, body="review",
                       created_at="2026-01-01T00:00:00Z")
        second = dict(comment, id=OWNER)
        first_page = dict(items=[comment], page=1, page_size=1, total_pages=2, total_count=2, has_more=True)
        final_page = dict(first_page, items=[second], page=2, has_more=False)
        invalid_histories = [
            [dict(first_page, items=[{}]), final_page],
            [dict(first_page, items=[dict(comment, task_id=OWNER)]), final_page],
            [dict(first_page, items=[dict(comment, author_id=None)]), final_page],
            [dict(first_page, total_pages="2"), final_page],
            [dict(first_page, total_count=True, has_more=False), final_page],
            [dict(first_page, total_pages=1, has_more=False)],
            [first_page, dict(final_page, total_pages=1)],
            [first_page, dict(final_page, items=[])],
            [first_page, dict(final_page, items=[comment])],
            [first_page, dict(final_page, page=1)],
        ]
        for history in invalid_histories:
            with self.subTest(history=history):
                pages = iter(history)
                mesh = MeshClient("https://mesh.invalid", "synthetic-reader", strict_json=True,
                                  opener=lambda _request, timeout: response(next(pages)))
                with self.assertRaisesRegex(MeshError, "invalid comment history"):
                    mesh.comments_all(TASK, page_size=1)
        pages = iter([first_page, final_page])
        mesh = MeshClient("https://mesh.invalid", "synthetic-reader", strict_json=True,
                          opener=lambda _request, timeout: response(next(pages)))
        self.assertEqual(mesh.comments_all(TASK, page_size=1), [comment, second])

    def test_stock_reviewer_imports_must_use_the_verified_script_bundle(self):
        supervisor = Supervisor(Path("/private/supervisor"), Path("/private/native"))
        executable = "/opt/homebrew/bin/python3.12"
        bundle = "/private/trusted"
        selector = f"{bundle}/scripts/select-card-reviewer.py"
        argv = [executable, selector, "project", "author", "--state-dir", "/private/supervisor/.fiddler"]
        allowed = [*argv, "--router-home", bundle]
        with patch.object(Supervisor, "env_command", return_value=(["sandbox"], "digest")) as wrap:
            self.assertEqual(supervisor.reviewer_command(allowed), ["sandbox"])
            wrap.assert_called_once_with(allowed)
            for arguments in ([*argv, "--router-home", "/private/lane"],
                              [*allowed, "--router-home=/private/lane"],
                              [*allowed, "--router-h=/private/lane"],
                              [executable, f"{bundle}/scripts/custom.py", *allowed[2:]]):
                with self.subTest(arguments=arguments), self.assertRaisesRegex(Refused, "reviewer"):
                    supervisor.reviewer_command(arguments)
            wrap.assert_called_once()

    def test_native_tmpdirs_are_bound_to_the_enrolled_working_directory(self):
        with TemporaryDirectory() as work:
            root = Path(work).resolve()
            native = root / "native"
            native.mkdir(mode=0o700)
            supervisor = Supervisor(root / "state", native)
            stock = {"HOME": str(native), "TMPDIR": "/Volumes/fleet/mesh-runner-tmp/fixture",
                     "CLAUDE_CODE_TMPDIR": "/Volumes/fleet/mesh-runner-tmp/fixture"}
            native_env = supervisor.native_environment(stock)
            self.assertEqual(native_env["TMPDIR"], str(native))
            self.assertEqual(native_env["CLAUDE_CODE_TMPDIR"], str(native))
            self.assertNotEqual(stock["TMPDIR"], str(native))
            with self.assertRaises(Refused):
                supervisor.native_environment(dict(stock, CLAUDE_CONFIG_DIR=str(root)))

    def test_protected_artifact_download_refuses_plain_http(self):
        source = SimpleNamespace(timeout=1, request=lambda *args, **kwargs: {"url": "http://objects.invalid/receipt"})
        with self.assertRaisesRegex(Refused, "evidence-unavailable"):
            artifact_evidence(source, "/artifacts/fixture", {"size_bytes": 1}, "f" * 64, 10, False,
                              protected=True)

    def setUp(self):
        self.pins = dict(workspace_id=WORKSPACE, binding_id="runtime/reviewer",
                         reservation_id=RESERVATION, resource_owner_workspace_id=OWNER,
                         request=dict(task_id=TASK, request_id="1" * 64, permit_request_id=PERMIT,
                                      subject=dict(commit="2" * 40, base_commit="3" * 40,
                                                   diff_sha256="4" * 64, files={"install.py": "5" * 64}),
                                      criteria_sha256="6" * 64, reviewer_id=REVIEWER,
                                      native_session_id=SESSION, ship_comment_id=COMMENT))
        now = datetime.now(timezone.utc).isoformat()
        self.http = ReceiptHTTP()
        self.http.receipt = dict(deepcopy(self.pins["request"]), schema="ops-prechange-completion/v1",
                                 reservation_id=RESERVATION, gate_end_succeeded=True, release_id=RELEASE,
                                 ship_body_sha256="7" * 64, checkout_generation=1, consume_receipt_id=CONSUME,
                                 released_at=now, recorded_at=now)
        self.mesh = MeshClient("https://mesh.invalid", "synthetic-reader", opener=self.http.open)

    def test_exact_pins_sent_and_verified(self):
        self.assertEqual(verify(self.mesh, self.pins), self.http.receipt)
        request, = self.http.calls
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.full_url, f"https://mesh.invalid/api/v1/workspaces/{WORKSPACE}/runtime/"
                         f"bindings/runtime%2Freviewer/reservations/{RESERVATION}/ops-prechange-completion/"
                         f"verify?resource_owner_workspace_id={OWNER}")
        self.assertEqual(request.get_header("X-agent-key"), "synthetic-reader")
        self.assertEqual(request.get_header("Content-type"), "application/json")
        self.assertEqual(json.loads(request.data), self.pins["request"])

    def test_200_with_mismatched_receipt_or_no_terminal_release_is_refused(self):
        changes = dict(request_id="0" * 64, permit_request_id=OWNER,
                       subject={**self.pins["request"]["subject"], "diff_sha256": "0" * 64},
                       criteria_sha256="0" * 64, reviewer_id=OWNER, native_session_id=OWNER,
                       task_id=OWNER, ship_comment_id=OWNER, reservation_id=OWNER,
                       gate_end_succeeded=1, release_id=None, schema="unknown")
        for field, value in changes.items():
            with self.subTest(field=field):
                original = self.http.receipt[field]
                self.http.receipt[field] = value
                with self.assertRaises(Refused):
                    verify(self.mesh, self.pins)
                self.http.receipt[field] = original

    def test_receipt_requires_http_200(self):
        for status in (201, 202, 204):
            with self.subTest(status=status):
                self.http.status = status
                with self.assertRaisesRegex(Refused, "^protected-completion-read-refused$"):
                    verify(self.mesh, self.pins)

    def test_server_refusals_are_explicit_and_untrusted_diagnostics_are_hidden(self):
        for suffix in ("request_mismatch", "subject_mismatch", "criteria_mismatch", "reviewer_mismatch",
                       "session_mismatch", "terminal_release_required", "task_mismatch", "ship_unlinked"):
            with self.subTest(suffix=suffix):
                reason = "ops_prechange_completion_" + suffix
                self.http.failure = (409, reason)
                with self.assertRaisesRegex(Refused, f"^{reason}$"):
                    verify(self.mesh, self.pins)
        self.http.failure = (403, "untrusted diagnostic")
        with self.assertRaisesRegex(Refused, "^protected-completion-read-refused$"):
            verify(self.mesh, self.pins)

    def test_cli_uses_explicit_pins_without_opening_the_runner_ledger(self):
        output = StringIO()
        # mock: external boundary — use the fixture HTTP transport for the launcher's TLS request.
        with patch("mesh_runner.ops_prechange_completion.credential_client", return_value=self.mesh), \
                patch("sys.stdin", TextIOWrapper(BytesIO(json.dumps(self.pins).encode()))), patch("sys.stdout", output):
            self.assertEqual(command(["verify-completion", "--mesh-url", "https://mesh.invalid",
                                      "--read-key-file", "/operator/read-key"]), 0)
        self.assertEqual(json.loads(output.getvalue()), self.http.receipt)

    def test_record_sends_exact_release_and_ship_pins(self):
        from mesh_runner.ops_prechange_completion import record, ship_publication

        request = self.pins["request"]
        criteria = "Verify protective boundary"
        self.http.receipt["criteria_sha256"] = request["criteria_sha256"] = digest(criteria)
        row = dict(id=request["request_id"], source=dict(id=TASK, workspace_id=WORKSPACE),
                   unit=dict(subject=dict(request["subject"], repository="/private/repo"), criteria=criteria),
                   assignment=dict(agent_id=REVIEWER, lane="reviewer"), session_id=SESSION,
                   verdict="SHIP\nPinned review.")
        self.http.receipt["ship_body_sha256"] = sha256(result_body(row).encode()).hexdigest()
        gate = dict(RES_BACKEND="server", RES_ID=RESERVATION, RES_OPS_PRECHANGE_BINDING="runtime/reviewer",
                    RES_OPS_PRECHANGE_RESOURCE_WORKSPACE=OWNER, RES_CONSUMED="1", RES_ADMITTED="1",
                    RES_GENERATION="1", OPS_PRECHANGE_GENERATION="1", RELEASE_CONFIRMED="1")
        native = dict(lease_id=PERMIT, released=True, phase="end-done", gate=gate)
        released = dict(release_receipt=dict(release_id=RELEASE), consume_receipt=dict(receipt_id=CONSUME),
                        checkout_generation=1)
        for incomplete in (dict(native, released=False), dict(native, phase="end-uncertain"),
                           dict(native, gate=dict(gate, RELEASE_CONFIRMED="0"))):
            with self.assertRaises(Refused):
                ship_publication(row, incomplete, released)
        self.assertEqual(self.http.calls, [])
        publication = ship_publication(row, native, released)
        self.assertEqual(record(self.mesh, publication, released, COMMENT), self.http.receipt)
        http_request, = self.http.calls
        self.assertEqual(http_request.method, "PUT")
        self.assertTrue(http_request.full_url.endswith(
            "/ops-prechange-completion?resource_owner_workspace_id=" + OWNER))
        self.assertEqual(json.loads(http_request.data), dict(request, gate_end_succeeded=True, release_id=RELEASE,
                         ship_body_sha256=self.http.receipt["ship_body_sha256"]))

    def test_writer_enrollment_is_refused_to_the_lane_uid(self):
        # mock: installer projection and kernel caller identity.
        plan = dict(schema="ops-prechange-supervisor/v1", supervisor_uid=501, lane_uid=501,
                    config="/private/config", state_dir="/private/state", native_cwd="/private/native")
        with patch("mesh_runner.ops_prechange_supervisor.read_root_projection",
                   return_value=json.dumps(plan)) as projection, \
                patch("mesh_runner.ops_prechange_supervisor.os.getuid", return_value=501), \
                patch("mesh_runner.ops_prechange_supervisor.os.geteuid", return_value=501), \
                patch("mesh_runner.ops_prechange_supervisor.sys.platform", "darwin"):
            with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                enrolled(plan["config"])
        self.assertEqual(projection.call_count, 1)


class ProtectedInputs(TestCase):
    def test_reviewer_arguments_are_resolved_before_applying_the_policy(self):
        profile = '(deny file-write* (literal "/fixture/{author}/config.toml"))'
        with patch("mesh_runner.reviewer_merge.subprocess.run",
                   return_value=SimpleNamespace(stdout='{"lane":"reviewer"}', returncode=0)) as run:
            run_selector(["/fixture/selector", "--project", "{project_id}", "--author", "{author}"],
                         project_id="project", author="source-owner",
                         wrap=lambda argv: ["/fixture/sandbox", "-p", profile, *argv])
        self.assertEqual(run.call_args.args[0], ["/fixture/sandbox", "-p", profile, "/fixture/selector",
                                                 "--project", "project", "--author", "source-owner"])

    def test_control_launch_refuses_an_import_directory_in_its_home(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            (root / "bin").mkdir()
            supervisor = Supervisor(root, root / "native")
            with self.assertRaisesRegex(Refused, "protected-completion-supervisor-unverified"):
                supervisor.control_policy()

    def test_native_policy_is_shared_across_enrolled_codex_profiles(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            state, work = root / "state", root / "native"
            first = work / "one" / "codex" / "config.toml"
            second = work / "two" / "codex" / "reviewer.config.toml"
            first.parent.mkdir(parents=True)
            second.parent.mkdir(parents=True)
            supervisor = Supervisor(state, work, codex_configs=(first, second))
            # mock: DNS detection, unrelated to the protected paths in this policy.
            with patch("mesh_runner.ops_prechange_supervisor.lane_write_policy.profile", return_value=""):
                first_policy = supervisor.policy((first,))
                self.assertEqual(first_policy.digest, supervisor.policy((second,)).digest)
                self.assertEqual(first_policy.digest, supervisor.policy().digest)
                for path in (first, second, first.parent, second.parent, first.parent.parent, second.parent.parent):
                    self.assertIn(f'(deny file-write* (literal "{path}"))', first_policy.profile)
                with self.assertRaisesRegex(Refused, "native-tool-config-not-enrolled"):
                    supervisor.policy((work / "other" / "config.toml",))

    @skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_native_launch_policy_checks_all_enrolled_configs_including_missing_files(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            state, work = root / "state", root / "native"
            state.mkdir()
            first = work / "one" / "codex" / "config.toml"
            second = work / "two" / "codex" / "reviewer.config.toml"
            first.parent.mkdir(parents=True)
            second.parent.mkdir(parents=True)
            config = root / "runner.toml"
            config.touch()
            supervisor = Supervisor(state, work, config, codex_configs=(first, second))
            supervisor.key_path.touch()
            first.write_text("fixture = true\n")

            policy = supervisor.policy((first,))
            supervisor.confirm_native_boundary(policy)
            self.assertFalse(second.exists())
            rule = f'(deny file-write* (literal "{second}"))\n'
            weaker = LaneWritePolicy(policy.profile.replace(rule, ""), policy.witness)
            with self.assertRaisesRegex(Refused, "protected-completion-native-boundary-unverified"):
                supervisor.confirm_native_boundary(weaker)
            self.assertFalse(second.exists())
            second.write_text("fixture = true\n")
            second.chmod(0o444)
            supervisor.confirm_native_boundary(policy)
            with self.assertRaisesRegex(Refused, "protected-completion-native-boundary-unverified"):
                supervisor.confirm_native_boundary(weaker)
            unlink_rule = f'(deny file-write-data (literal "{second}"))\n'
            weaker = LaneWritePolicy(policy.profile.replace(rule, unlink_rule), policy.witness)
            with self.assertRaisesRegex(Refused, "protected-completion-native-boundary-unverified"):
                supervisor.confirm_native_boundary(weaker)

            output = first.parent / "session.json"
            subprocess.run(policy.command([
                sys.executable, "-I", "-S", "-B", "-c",
                "import pathlib, sys; pathlib.Path(sys.argv[1]).touch()", str(output),
            ]), cwd=work, env={}, check=True, timeout=10)
            self.assertTrue(output.is_file())
            self.assertTrue(first.is_file())
            self.assertTrue(second.is_file())

    def test_gate_projection_and_private_paths_are_bound(self):
        state = Path("/private/protected-state")
        config = Path("/private/runner.toml")
        supervisor = Supervisor(state, Path("/private/native"), config)
        # mock: DNS detection, unrelated to the protected paths in this policy.
        with patch("mesh_runner.ops_prechange_supervisor.lane_write_policy.profile", return_value=""):
            profile = supervisor.policy().profile
        self.assertIn(f'(deny file-read-data (literal "{config}"))', profile)
        self.assertIn(f'(deny file-read-data (subpath "{state}"))', profile)
        env = supervisor.native_environment({})
        self.assertEqual(env["HOME"], str(supervisor.native_cwd))
        with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
            supervisor.native_environment(dict(CODEX_HOME=str(state)))

    @skipUnless(sys.platform == "darwin", "requires Darwin Seatbelt")
    def test_selectors_can_import_the_runner_and_cannot_write_enrolled_config(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            work = root / "native"
            work.mkdir()
            config = work / "config.toml"
            selector = root / "selector.py"
            selector.write_text(
                "import os, sys\n"
                "import mesh_runner.config\n"
                "try:\n"
                "    os.mkdir('bin')\n"
                "except PermissionError:\n"
                "    pass\n"
                "else:\n"
                "    raise SystemExit(2)\n"
                "try:\n"
                "    os.close(os.open(sys.argv[1], os.O_WRONLY))\n"
                "except PermissionError:\n"
                "    print('confined')\n"
                "else:\n"
                "    raise SystemExit(1)\n"
            )
            config.write_text("fixture = true\n")
            supervisor = Supervisor(root, work, codex_configs=(config,))
            with patch("mesh_runner.ops_prechange_supervisor.executable_digest", return_value="python"), \
                    patch("mesh_runner.ops_prechange_supervisor.gate_bundle_digest", return_value="selector"):
                argv, _ = supervisor.env_command([sys.executable, str(selector), str(config)])
            self.assertEqual(subprocess.check_output(argv, cwd=root, env={}, text=True), "confined\n")

    def test_gate_bundle_rejects_writeable_dependencies(self):
        from mesh_runner.ops_prechange_supervisor import gate_bundle_digest, isolated_python
        with TemporaryDirectory() as temporary:
            scripts = Path(temporary).resolve() / "gate"
            scripts.mkdir()
            hook = scripts / "gate.py"
            helper = scripts / "helper.py"
            hook.write_text("import helper, sys\nassert sys.flags.no_site\nprint(helper.VERSION)\n")
            helper.write_text("VERSION = 1\n")
            # mock: administrator owns the fixture tree. Verify permissions, ACLs and content.
            with patch("mesh_runner.ops_prechange_supervisor.root_parents"):
                checksum = gate_bundle_digest(hook, owner=hook.stat().st_uid)
                self.assertEqual(subprocess.check_output(
                    isolated_python(Path(sys.executable), hook, []), text=True), "1\n")
                helper.write_text("VERSION = 2\n")
                self.assertNotEqual(gate_bundle_digest(hook, owner=hook.stat().st_uid), checksum)
                helper.chmod(0o666)
                with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                    gate_bundle_digest(hook, owner=hook.stat().st_uid)

    def test_protected_native_profile_must_be_reported_by_the_selector(self):
        selected = assignment()
        agent = SimpleNamespace(harness=selected["family"], env_command=[])
        with patch("mesh_runner.ops_prechange_worker.make_adapter", return_value=object()) as adapter:
            with self.assertRaisesRegex(Refused, "native-runtime-drift"):
                native_adapter(agent, selected, {}, protected=True)
            adapter.assert_not_called()
            native_adapter(agent, selected, {"MESH_RUNNER_TASK_PROFILE": selected["profile_id"]}, protected=True)

    def test_protected_account_identity_cannot_be_overridden_by_inline_env(self):
        helper = ["/fixture/python3", "/fixture/account.py"]
        agent = SimpleNamespace(name="reviewer", env_file=None, env_command=helper,
                                inline_env={"MESH_RUNNER_PROFILE": "other"})
        supervisor = SimpleNamespace(state=Path("/fixture/state"), gate_environment=lambda _: {},
                                     env_command=lambda _: (helper, ""), native_environment=lambda env: env)
        reported = "MESH_RUNNER_TASK_PROFILE=codex/reviewer/subscription\nMESH_RUNNER_PROFILE=reviewer\n"
        # mock: stdout from the protected account selector for this fixture.
        with patch("mesh_runner.ops_prechange_worker.subprocess.run",
                   return_value=SimpleNamespace(stdout=reported, returncode=0)):
            with self.assertRaisesRegex(Refused, "native-profile-unavailable"):
                fresh_env(agent, TASK, supervisor=supervisor)
            self.assertEqual(fresh_env(agent, TASK)["MESH_RUNNER_PROFILE"], "other")
            agent.inline_env = {}
            self.assertEqual(fresh_env(agent, TASK, supervisor=supervisor)["MESH_RUNNER_PROFILE"], "reviewer")

    def test_native_binding_records_the_executable_and_confinement_profile(self):
        row = {"assignment": assignment()}
        adapter = SimpleNamespace(profile="reviewer")
        # A supplied profile exercises digest binding without relying on the host's Darwin DNS socket.
        profile = '(version 1)\n(deny file-write*)\n'
        policy = LaneWritePolicy(profile, Path("/fixture/witness"))
        argv = ["/usr/bin/true", "--review"]
        binding = runtime_binding(adapter, row, argv, {}, policy=policy)
        self.assertEqual(binding["native_executable_sha256"], sha256(Path(argv[0]).read_bytes()).hexdigest())
        self.assertEqual(binding["lane_policy_sha256"], sha256(profile.encode()).hexdigest())
        self.assertNotIn("lane_policy_sha256", runtime_binding(adapter, row, argv, {}))

    def test_native_binding_detects_codex_settings_that_do_not_change_argv(self):
        row = {"assignment": {"family": "codex", "profile_id": "codex/subscription"}}
        adapter = SimpleNamespace(profile="reviewer")
        policy = LaneWritePolicy('(version 1)\n(deny file-write*)\n', Path("/fixture/witness"))
        with TemporaryDirectory() as temporary:
            config = Path(temporary).resolve() / "reviewer.config.toml"
            env = {"CODEX_HOME": str(config.parent)}
            argv = ["/usr/bin/true", "--review"]
            config.write_text('model_reasoning_effort = "high"\n')
            original = runtime_binding(adapter, row, argv, env, policy=policy)
            config.write_text('model_reasoning_effort = "low"\n')
            self.assertNotEqual(original, runtime_binding(adapter, row, argv, env, policy=policy))

    def test_git_indirection_is_refused(self):
        with TemporaryDirectory() as temporary:
            state = Path(temporary).resolve()
            supervisor = Supervisor(state, state / "native")
            repo = state / "repositories" / "subject"
            git = repo / ".git"
            objects = git / "objects" / "info"
            objects.mkdir(parents=True)
            (git / "config").write_text("[core]\n\trepositoryformatversion = 0\n")
            supervisor.repository(repo)
            external_object = state / "external-object"
            external_object.touch()
            packed_object = git / "objects" / "pack-1.pack"
            packed_object.hardlink_to(external_object)
            with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                supervisor.repository(repo)
            packed_object.unlink()
            mode = stat.S_IMODE(git.stat().st_mode)
            git.chmod(mode | 0o002)
            try:
                with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                    supervisor.repository(repo)
            finally:
                git.chmod(mode)
            (git / "info").mkdir()
            for pointer, content in ((objects / "alternates", "/external/objects\n"),
                                     (git / "commondir", "/external/.git\n"),
                                     (git / "info" / "grafts", "0" * 40 + "\n"),
                                     (git / "shallow", "0" * 40 + "\n")):
                pointer.write_text(content)
                with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                    supervisor.repository(repo)
                pointer.unlink()
            (git / "config").write_text("[include]\n\tpath = /external/config\n")
            with self.assertRaisesRegex(Refused, "^protected-completion-supervisor-unverified$"):
                supervisor.repository(repo)


class ProtectedDelivery(HTTPRepository):
    def test_protected_actor_client_requires_https(self):
        agent = SimpleNamespace(key="fixture-reviewer-key")
        with self.assertRaisesRegex(Refused, "protected-completion-https-origin-required"):
            client(self.cfg, agent, protected=True)
        self.assertTrue(client(self.cfg, agent).base.startswith("http://"))

    def test_each_protected_subject_check_revalidates_git_metadata(self):
        unit = dict(self.unit(), protected_completion=True)
        supervisor = Supervisor(self.repo.parent.parent, self.root / "native")
        # mock: this fixture's checkout is outside the enrollment repositories/ tree.
        with patch.object(Supervisor, "repository", side_effect=[None, Refused("unsafe Git metadata")]) as validate:
            mesh = client(self.cfg, SimpleNamespace(key="fixture-reviewer-key"))
            check(self.cfg, mesh, {"source": unit["source"], "unit": unit}, supervisor=supervisor)
            with self.assertRaisesRegex(Refused, "unsafe Git metadata"):
                check(self.cfg, mesh, {"source": unit["source"], "unit": unit}, supervisor=supervisor)
        self.assertEqual(validate.call_count, 2)

    def test_gate_end_requires_the_admitted_protected_bundle(self):
        ledger = Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(ledger.close)
        selected = dict(assignment(), lane="reviewer")
        row = ledger.assign(dict(self.unit(), protected_completion=True), selected)
        rid = row["id"]
        ledger.claim(rid)
        ledger.gate_intent(rid, "reserve", "a" * 64)
        ledger.gate_receipt(rid, "reserve", {"RES_ID": RESERVATION}, True)
        hook = self.root / "gate.py"
        hook.write_text("pass\n")
        command = ["/fixture/python3", str(hook)]
        reviewer = SimpleNamespace(name="reviewer", key="synthetic-reviewer-key",
                                   start_gate_command=command, turn_end_command=command)
        self.cfg.agents = [reviewer]
        supervisor = Supervisor(self.root, self.root / "native")
        # mock: the trusted gate executable, bundle digest and sandbox launcher from host enrollment.
        with patch.object(Supervisor, "gate_digest", return_value="b" * 64) as pinned, \
                patch.object(LaneWritePolicy, "command", side_effect=lambda argv: ["fixture-sandbox", *argv]), \
                patch("mesh_runner.ops_prechange_gate.subprocess.run") as run:
            with self.assertRaisesRegex(Refused, "native-gate-changed"):
                execute(self.cfg, ledger, rid, "end", supervisor=supervisor)
            run.assert_not_called()
            pinned.return_value = "a" * 64
            run.return_value = SimpleNamespace(stdout="RELEASE_CONFIRMED=1\n", returncode=0)
            execute(self.cfg, ledger, rid, "end", supervisor=supervisor)
            self.assertEqual(run.call_args.args[0][:6], ["fixture-sandbox", command[0], "-I", "-S", "-B", "-c"])
            self.assertEqual(run.call_args.args[0][-1], str(hook))
            self.assertEqual(run.call_args.kwargs["env"]["HOME"], str(self.root))
        self.assertTrue(ledger.native(rid)["released"])

    def test_owner_can_release_after_protected_checkout_disappears(self):
        ledger = Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(ledger.close)
        row = ledger.assign(dict(self.unit(), protected_completion=True), assignment())
        rid = row["id"]
        ledger.claim(rid)
        ledger.gate_intent(rid, "reserve", "a" * 64)
        ledger.gate_receipt(rid, "reserve", {"RES_ID": RESERVATION}, True)

        def missing_repo(_):
            raise Refused("protected-completion-repository-missing")

        supervisor = SimpleNamespace(repository=missing_repo)

        # mock: external gate end. Keep the durable gate transition in the real ledger.
        def end_gate(_, journal, request, phase, *, supervisor):
            self.assertEqual(phase, "end")
            journal.gate_intent(request["id"], phase, "a" * 64)
            journal.gate_receipt(request["id"], phase, {"RELEASE_CONFIRMED": "1"}, True)

        with patch("mesh_runner.ops_prechange_worker.gate", side_effect=end_gate) as gate:
            released = collect(self.cfg, None, ledger, row, release_only=True, supervisor=supervisor)
        gate.assert_called_once()
        self.assertEqual(released["state"], "refused")
        self.assertEqual(released["error"], "native-released-by-owner")
        self.assertTrue(ledger.native(rid)["released"])

    def test_completion_replays_lost_ship_and_put_without_another_verdict(self):
        self._completion_delivery()

    def test_completion_refuses_an_existing_unbound_ship(self):
        self._completion_delivery(existing_ship=True)

    def test_completion_stops_after_a_conflict_with_an_unreadable_body(self):
        self._stop_after_conflict(observation_budget.Exhausted)

    def test_completion_stops_after_a_conflict_body_times_out(self):
        self._stop_after_conflict(TimeoutError)

    def _stop_after_conflict(self, error):
        read = observation_budget.read

        def read_response(response, max_bytes=None):
            if isinstance(response, HTTPError) and response.code == 409:
                raise error
            return read(response, max_bytes)

        with patch.object(observation_budget, "read", side_effect=read_response):
            self._completion_delivery(existing_ship=True, conflict="protected-ship-conflict")

    def test_completion_refuses_a_terminal_result_without_a_confirmed_native_exit(self):
        self._completion_delivery(confirm_native=False)

    def _completion_delivery(self, *, existing_ship=False, confirm_native=True,
                             conflict="ops_prechange_ship_duplicate"):
        # mock: replace TLS only for this local HTTP journal and recovery fixture.
        transport = patch("mesh_runner.ops_prechange_completion.https_client", side_effect=MeshClient)
        transport.start()
        self.addCleanup(transport.stop)
        selected = dict(assignment(), lane="reviewer")
        ledger = Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(ledger.close)
        row = ledger.assign(dict(self.unit(), protected_completion=True), selected)
        rid = row["id"]
        ledger.claim(rid)
        native = ledger.native(rid)
        policy = LaneWritePolicy('(version 1)\n(deny file-write*)\n', self.root / "writer.key")
        argv = ["/usr/bin/true", "--review"]
        binding = runtime_binding(SimpleNamespace(profile=""), row, argv, {}, policy=policy)
        verdict = "SHIP\nPinned review."
        gate = dict(RES_ID=RESERVATION, RES_BACKEND="server", RES_PROFILE=selected["profile_id"],
                    RES_OPS_PRECHANGE_BINDING="reviewer", RES_OPS_PRECHANGE_RESOURCE_WORKSPACE=WORKSPACE,
                    ACCOUNT_CAPACITY_READY="1")
        for phase, values in (
                ("reserve", gate),
                ("admit", dict(RES_CONSUMED="1", RES_ADMITTED="1", RES_GENERATION="5")),
                ("end", dict(RELEASE_CONFIRMED="1"))):
            if phase == "admit":
                native = ledger.native(rid)
                ledger.bind_server_permit(rid, native, "5")
            ledger.gate_intent(rid, phase, "a" * 64)
            ledger.gate_receipt(rid, phase, values, True)
            if phase == "admit":
                ledger.bind_runtime(rid, binding)
                ledger.spawned(rid, 99999)
                if confirm_native:
                    ledger.confirm_protected_native_result(rid, SESSION, verdict)
        if not confirm_native:
            with self.assertRaisesRegex(Refused, "protected-native-result-unconfirmed"):
                ledger.save_result(rid, REVIEWER, SESSION, verdict)
            self.assertEqual(ledger.get(rid)["state"], "launch-intent")
            return
        with self.assertRaisesRegex(Refused, "protected-native-result-unconfirmed"):
            ledger.save_result(rid, REVIEWER, SESSION, "SHIP\nDifferent terminal log.")
        row = ledger.save_result(rid, REVIEWER, SESSION, verdict)
        hook = self.root / "gate.py"
        hook.write_text("pass\n")
        hook_command = ["/fixture/python3", str(hook)]
        reviewer = SimpleNamespace(name="reviewer", key="fixture-reviewer-key", paused=False,
                                   start_gate_command=hook_command, turn_end_command=hook_command)
        self.cfg.agents = [reviewer]
        self.cfg.state_dir = self.root
        reservation_path = (f"/api/v1/workspaces/{WORKSPACE}/runtime/bindings/reviewer/"
                            f"reservations/{RESERVATION}")
        self.reservations[reservation_path] = dict(
            reservation_id=RESERVATION, state="released", binding_ref="reviewer", workspace_id=WORKSPACE,
            resource_owner_workspace_id=WORKSPACE, agent_id=REVIEWER, task_id=TASK, ops_prechange_owner_id=OWNER,
            profile_id=selected["profile_id"], checkout_request_id=native["lease_id"], checkout_generation=5,
            fence=1, release_receipt=dict(release_id=RELEASE), consume_receipt=dict(receipt_id=CONSUME))
        writes = []
        posts = []
        recorded = []
        ship_body = result_body(row)
        ship_request = dict(task_id=TASK, permit_request_id=native["lease_id"], reviewer_id=REVIEWER,
                            native_session_id=SESSION, release_id=RELEASE, request_id=rid,
                            criteria_sha256=digest(row["unit"]["criteria"]),
                            subject={name: value for name, value in row["unit"]["subject"].items()
                                     if name != "repository"},
                            body=ship_body)

        def refuse(request, status, detail):
            raw = json.dumps({"details": detail}).encode()
            raise HTTPError(request.full_url, status, "refused", {}, BytesIO(raw))

        def open_write(request, timeout):
            self.assertEqual(request.method, "PUT")
            self.assertEqual(request.full_url,
                             "https://mesh.invalid" + reservation_path + "/ops-prechange-completion"
                             f"?resource_owner_workspace_id={WORKSPACE}")
            self.assertEqual(request.get_header("X-agent-key"), "synthetic-writer")
            body = json.loads(request.data)
            writes.append(body)
            expected = {key: value for key, value in ship_request.items() if key != "body"}
            self.assertEqual(body, dict(expected, ship_comment_id=COMMENT, gate_end_succeeded=True,
                                        ship_body_sha256=sha256(ship_body.encode()).hexdigest()))
            if not any((c["id"], c["body"], c["author_id"], c["task_id"]) ==
                       (COMMENT, ship_body, REVIEWER, TASK) for c in self.comments):
                refuse(request, 409, "ops_prechange_completion_ship_unlinked")
            if not recorded:
                now = datetime.now(timezone.utc).isoformat()
                recorded.append(dict(body, schema="ops-prechange-completion/v1", reservation_id=RESERVATION,
                                     consume_receipt_id=CONSUME, checkout_generation=5, released_at=now,
                                     recorded_at=now))
                raise TimeoutError("lost PUT response")
            return response(recorded[0])

        writer = MeshClient("https://mesh.invalid", "synthetic-writer", opener=open_write)
        supervisor = SimpleNamespace(writer=lambda _: writer, repository=lambda _: None,
                                     gate_digest=lambda *_: "b" * 64, policy=lambda: policy)
        with self.assertRaisesRegex(Refused, "mode-mismatch"):
            deliver(self.cfg, reviewer, ledger, row)
        self.assertEqual(self.comments, [])

        with self.assertRaisesRegex(Refused, "native-gate-changed"):
            deliver(self.cfg, reviewer, ledger, row, supervisor=supervisor)
        supervisor.gate_digest = lambda *_: "a" * 64
        supervisor.policy = lambda: LaneWritePolicy('(version 1)\n', self.root / "writer.key")
        with self.assertRaisesRegex(Refused, "native-runtime-binding-mismatch"):
            deliver(self.cfg, reviewer, ledger, row, supervisor=supervisor)
        supervisor.policy = lambda: policy

        from mesh_runner import coalesced_http
        open_http = coalesced_http.urlopen

        def open_ship(request, timeout):
            if request.method != "POST":
                self.assertNotIn(f"/tasks/{TASK}/comments", request.full_url)
                return open_http(request, timeout=timeout)
            self.assertEqual(request.full_url, self.cfg.mesh_url + reservation_path + "/ops-prechange-ship"
                             f"?resource_owner_workspace_id={WORKSPACE}")
            self.assertEqual(request.get_header("X-agent-key"), "fixture-reviewer-key")
            self.assertIsNone(request.get_header("Idempotency-key"))
            self.assertEqual(json.loads(request.data), ship_request)
            posts.append(request.data)
            if existing_ship:
                refuse(request, 409, "ops_prechange_ship_duplicate")
            if len(posts) == 1:
                self.comments.append(dict(id=COMMENT, task_id=TASK, body=ship_body, author_id=REVIEWER))
                raise TimeoutError("lost POST response")
            return response(dict(schema="ops-prechange-ship/v1", ship_comment_id=COMMENT,
                                 reservation_id=RESERVATION, replayed=True))

        with patch.object(coalesced_http, "urlopen", open_ship), \
                patch("mesh_runner.ops_prechange_worker.group_alive", return_value=False):
            if existing_ship:
                self.comments.append(dict(id=COMMENT, task_id=TASK, body=ship_body, author_id=REVIEWER))
                with self.assertRaisesRegex(Refused, f"^{conflict}$"):
                    deliver(self.cfg, reviewer, ledger, row, supervisor=supervisor)
                with self.assertRaisesRegex(Refused, "^native-verdict-publication-rejected$"):
                    collect(self.cfg, None, ledger, row, supervisor=supervisor)
                self.assertIsNone(ledger.get(rid)["comment_id"])
                self.assertEqual(len(posts), 1)
                self.assertEqual(writes, [])
                self.assertEqual(len(self.comments), 1)
                return

            with self.assertRaisesRegex(Refused, "^protected-ship-publication-refused$"):
                deliver(self.cfg, reviewer, ledger, row, supervisor=supervisor)
            self.assertIsNone(ledger.get(rid)["comment_id"])
            self.assertEqual(writes, [])
            from mesh_runner.ops_prechange_completion import ship_publication
            changed = ship_publication(row, ledger.native(rid), self.reservations[reservation_path])
            changed["request"]["criteria_sha256"] = "0" * 64
            with self.assertRaisesRegex(Refused, "^native-verdict-publication-changed$"):
                ledger.begin_protected_ship_publication(rid, changed)
            ship, = self.comments
            self.comments[:] = [dict(ship, body="edited")]
            with self.assertRaisesRegex(Refused, "^ops_prechange_completion_ship_unlinked$"):
                collect(self.cfg, None, ledger, row, supervisor=supervisor)
            self.assertEqual(ledger.get(rid)["comment_id"], COMMENT)
            self.comments[:] = [ship]
            with self.assertRaisesRegex(Refused, "^protected-completion-write-refused$"):
                collect(self.cfg, None, ledger, row, supervisor=supervisor)
            completed = collect(self.cfg, None, ledger, row, supervisor=supervisor)
            self.assertEqual(collect(self.cfg, None, ledger, row, supervisor=supervisor), completed)
            self.comments.clear()
            with self.assertRaisesRegex(Refused, "^ops_prechange_completion_ship_unlinked$"):
                collect(self.cfg, None, ledger, row, supervisor=supervisor)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(len(recorded), 1)
        self.assertEqual(writes, [writes[0]] * 5)
        self.assertEqual(posts, [posts[0]] * 2)
