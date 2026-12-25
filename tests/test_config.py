"""Unit tests for env_file permissions and env_command environment isolation."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from acp_config_fixture import GIT_IDENTITY, load_acp_lane
from mesh_runner import chat_diag, config, runner


class TestACPCheckpointIdentity(unittest.TestCase):
    def test_fenced_lane_requires_git_identity(self):
        for extra in (
            "",
            'identity = []',
            'identity = ["Agent"]',
            'identity = ["", "agent@example.test"]',
            'identity = ["Agent", "  "]',
            'identity = ["Agent", 42]',
            'identity = "ab"',
            'identity = ["Agent", "agent@example.test", "extra"]',
        ):
            with self.subTest(extra=extra), self.assertRaisesRegex(config.ConfigError, "ACP lane.*identity"):
                load_acp_lane(mesh_fence="true", extra=extra)

    def test_fenced_lane_keeps_git_identity(self):
        lane = load_acp_lane(mesh_fence="true", extra=GIT_IDENTITY)
        self.assertEqual(lane.identity, ("Agent", "agent@example.test"))

    def test_unfenced_acp_does_not_require_identity(self):
        self.assertIsNone(load_acp_lane().identity)

    def test_ordinary_lane_does_not_require_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "key"
            key.write_text("fixture")
            key.chmod(0o600)
            path = root / "runner.toml"
            path.write_text(f"""
[runner]
mesh_url = "https://mesh.test"
state_dir = "{root}"
checkout_fence = true
[[agents]]
name = "Ordinary lane"
key_file = "{key}"
profile_dir = "{root}"
harness = "codex"
""")
            self.assertIsNone(config.load(path).agents[0].identity)


class TestReadEnvFilePermissions(unittest.TestCase):
    def test_0600_file_passes_and_parses_values(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "agent.env"
            p.write_text("# comment\nexport FOO='bar'\nBAZ=\"qux\"\nPLAIN=123\n")
            p.chmod(0o600)
            self.assertEqual(
                config.read_env_file(p),
                {"FOO": "bar", "BAZ": "qux", "PLAIN": "123"},
            )

    def test_group_or_world_readable_files_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            for mode in (0o644, 0o640, 0o604, 0o660):
                p = Path(d) / f"env_{mode:o}"
                p.write_text("FOO=bar\n")
                p.chmod(mode)
                with self.subTest(mode=oct(mode)):
                    with self.assertRaises(config.ConfigError):
                        config.read_env_file(p)

    def test_symlinks_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            target = Path(d) / "real.env"
            target.write_text("FOO=bar\n")
            target.chmod(0o600)
            link = Path(d) / "link.env"
            link.symlink_to(target)
            with self.assertRaises(config.ConfigError):
                config.read_env_file(link)

            dangling = Path(d) / "dangling.env"
            dangling.symlink_to(Path(d) / "missing.env")
            with self.assertRaises(config.ConfigError):
                config.read_env_file(dangling)

    def test_non_regular_file_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            subdir = Path(d) / "dir.env"
            subdir.mkdir(mode=0o700)
            with self.assertRaises(config.ConfigError):
                config.read_env_file(subdir)


    def test_fifo_is_refused_without_waiting_for_a_writer(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            fifo = Path(d) / "env.fifo"
            os.mkfifo(fifo, 0o600)
            with self.assertRaises(config.ConfigError):
                config.read_env_file(fifo)


class TestReadEnvIsolation(unittest.TestCase):
    def _agent_runner(self, env_command: list[str] | None = None, env_file: Path | None = None):
        ar = runner.AgentRunner.__new__(runner.AgentRunner)
        ar.agent = SimpleNamespace(
            name="builder",
            env_file=env_file,
            env_command=env_command or [],
            inline_env={},
        )
        ar._neurohub_rule_eligible = lambda task_id: False
        return ar

    def test_env_command_receives_only_passthrough_and_explicit_routing_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            dump = Path(d) / "captured.json"
            script = Path(d) / "capture.py"
            script.write_text(
                "import json, os\n"
                f"open({str(dump)!r}, 'w').write(json.dumps(dict(os.environ)))\n"
                "print('ROUTE_VAL=ok')\n"
            )
            ar = self._agent_runner(env_command=[sys.executable, str(script)])
            fake_env = {
                "PATH": os.environ.get("PATH", "/usr/bin"),
                "HOME": d,
                "LANG": "C.UTF-8",
                "HTTPS_PROXY": "http://proxy.invalid:3128",
                "NO_PROXY": "localhost",
                "GITLAB_TOKEN": "glpat-leak",
                "OPENAI_API_KEY": "sk-leak",
                "ANTHROPIC_API_KEY": "sk-ant-leak",
                "AWS_SECRET_ACCESS_KEY": "aws-leak",
                "SSH_AUTH_SOCK": "/tmp/agent.sock",
                "MESH_RUNNER_ALLOWED_FLAG": "yes",
                "MESH_RUNNER_AUTH_PROFILE": "profile-a",
                "MESH_RUNNER_AGENT_KEY": "mesh-key-leak",
                "MESH_RUNNER_API_TOKEN": "mesh-tok-leak",
                "MESH_RUNNER_SIGNING_SECRET": "mesh-sec-leak",
                "MESH_RUNNER_TEST_PASSWORD": "mesh-pw-leak",
                "MESH_RUNNER_TEST_PASS": "mesh-pass-leak",
                "MESH_RUNNER_TEST_CREDENTIAL": "mesh-cred-leak",
                "MESH_RUNNER_TEST_CREDENTIALS": "mesh-creds-leak",
                "MESH_RUNNER_TEST_AUTH": "mesh-auth-leak",
                "MESH_RUNNER_AUTH": "mesh-raw-auth-leak",
                "MESH_RUNNER_TASK": "stale-task",
                "UNRELATED_SECRET": "nope",
            }
            with mock.patch.dict(os.environ, fake_env, clear=True):
                got = ar._read_env(task_id="task-uuid-1", task_harness="codex", reason="tick")

            seen = json.loads(dump.read_text())
            self.assertEqual(got, {"ROUTE_VAL": "ok"})
            self.assertEqual(seen["HOME"], d)
            self.assertEqual(seen["HTTPS_PROXY"], "http://proxy.invalid:3128")
            self.assertEqual(seen["NO_PROXY"], "localhost")
            self.assertEqual(seen["MESH_RUNNER_AUTH_PROFILE"], "profile-a")
            self.assertEqual(seen["MESH_RUNNER_TASK"], "task-uuid-1")
            self.assertEqual(seen["MESH_RUNNER_LANE"], "builder")
            self.assertEqual(seen[runner.TASK_HARNESS_VAR], "codex")
            self.assertEqual(seen[runner.ENV_REASON_VAR], "tick")
            for forbidden in (
                "GITLAB_TOKEN",
                "OPENAI_API_KEY",
                "ANTHROPIC_API_KEY",
                "AWS_SECRET_ACCESS_KEY",
                "SSH_AUTH_SOCK",
                "MESH_RUNNER_ALLOWED_FLAG",
                "MESH_RUNNER_AGENT_KEY",
                "MESH_RUNNER_API_TOKEN",
                "MESH_RUNNER_SIGNING_SECRET",
                "MESH_RUNNER_TEST_PASSWORD",
                "MESH_RUNNER_TEST_PASS",
                "MESH_RUNNER_TEST_CREDENTIAL",
                "MESH_RUNNER_TEST_CREDENTIALS",
                "MESH_RUNNER_TEST_AUTH",
                "MESH_RUNNER_AUTH",
                "UNRELATED_SECRET",
            ):
                self.assertNotIn(forbidden, seen)

            # Without task_id, stale inherited MESH_RUNNER_TASK is still absent.
            with mock.patch.dict(os.environ, fake_env, clear=True):
                ar._read_env()
            seen_no_task = json.loads(dump.read_text())
            self.assertNotIn("MESH_RUNNER_TASK", seen_no_task)
            self.assertNotIn("MESH_RUNNER_LANE", seen_no_task)

    def test_env_command_failure_does_not_leak_stderr(self) -> None:
        script = "import sys; sys.stderr.write('SUPER_SECRET_TOKEN=leaked\\n'); sys.exit(2)"
        ar = self._agent_runner(env_command=[sys.executable, "-c", script])
        with self.assertRaises(chat_diag.EnvDenied) as ctx:
            ar._read_env(task_id="t1")
        self.assertEqual(ctx.exception.diag_reason, "env_command_failed")
        self.assertEqual(str(ctx.exception), "env command failed (rc 2)")
        self.assertNotIn("SUPER_SECRET_TOKEN", str(ctx.exception))
        self.assertNotIn("leaked", str(ctx.exception))

    def test_read_env_turns_bad_env_file_mode_into_env_denied(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "bad.env"
            p.write_text("TOKEN=super-secret-value\n")
            p.chmod(0o644)
            ar = self._agent_runner(env_file=p)
            with self.assertRaises(chat_diag.EnvDenied) as ctx:
                ar._read_env()
            self.assertEqual(ctx.exception.diag_reason, "env_file_unreadable")
            self.assertNotIn("super-secret-value", str(ctx.exception))


class TestRetiredEditorSections(unittest.TestCase):
    def test_retired_tgpeek_editor_sections_warn_and_are_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            cfg_path = Path(d) / "runner.toml"
            cfg_path.write_text(
                f'[runner]\nmesh_url = "http://mesh"\nstate_dir = "{d}/st"\n'
                '[tgpeek_editor]\nenabled = true\n'
                '[tgpeek_editor_control]\nsecret_file = "relative"\n',
                encoding="utf-8",
            )
            with self.assertLogs("mesh_runner", "WARNING") as logs:
                cfg = config.load(cfg_path)
            self.assertFalse(hasattr(cfg, "tgpeek_editor"))
            self.assertFalse(hasattr(cfg, "tgpeek_editor_control_secret_file"))
            joined = "\n".join(logs.output)
            self.assertIn("[tgpeek_editor] has been retired", joined)
            self.assertIn("[tgpeek_editor_control] has been retired", joined)


if __name__ == "__main__":
    unittest.main()
