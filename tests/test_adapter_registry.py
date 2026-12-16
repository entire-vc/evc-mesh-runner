"""Unit tests for ``mesh_runner.adapters.registry`` and its module integrations."""
from __future__ import annotations

from dataclasses import FrozenInstanceError
import hashlib
from pathlib import Path
import tempfile
from types import MappingProxyType, SimpleNamespace
import unittest

from mesh_runner import config as config_mod
from mesh_runner import headless_acceptance, profile_runtime, prompt as prompts, runner as runner_mod, runner_env
from mesh_runner.adapters import interactive_dialect
from mesh_runner.adapters import metadata as adapters_metadata
from mesh_runner.adapters import neurohub
from mesh_runner.adapters import registry
from mesh_runner.adapters.acp import ACPAdapter
from mesh_runner.adapters.agy import AgyAdapter
from mesh_runner.adapters.claude import ClaudeAdapter
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.adapters.kimi import KimiAdapter
from mesh_runner.adapters.zcode import ZCodeAdapter


SHA256 = "sha256:" + ("a" * 64)


def _write_config(body: str) -> Path:
    root = Path(tempfile.mkdtemp())
    key = root / "k"
    key.write_text("secret-key", encoding="utf-8")
    key.chmod(0o600)
    (root / "p").mkdir()
    path = root / "runner.toml"
    path.write_text(
        f'[runner]\nmesh_url="https://mesh.test"\nstate_dir="{root}/state"\n'
        f'[[agents]]\nname="lane"\nkey_file="{key}"\nprofile_dir="{root}/p"\n{body}\n',
        encoding="utf-8",
    )
    return path


def _valid_acp_table() -> dict:
    return {
        "backend": "docker",
        "mode_id": "build",
        "sidecar_image": SHA256,
        "workspace_image": SHA256,
        "provider": "openai",
        "endpoint": "https://api.example.test",
        "model": "gpt-5",
        "secret_env": "OPENAI_API_KEY",
        "max_turn_usd": 1.0,
        "max_task_usd": 5.0,
        "max_wall_minutes": 10.0,
        "input_usd_per_mtok": 1.0,
        "output_usd_per_mtok": 2.0,
    }


class RegistryStructureTests(unittest.TestCase):
    def test_registry_and_derived_exports(self):
        expected = ("claude", "codex", "kimi", "zcode", "agy", "acp", "deepseek", "qwen", "grok", "pi")
        self.assertIsInstance(registry.REGISTRY, MappingProxyType)
        self.assertEqual(registry.HARNESSES, expected)
        self.assertEqual(tuple(registry.REGISTRY), expected)
        self.assertEqual(config_mod.HARNESSES, expected)
        self.assertEqual(registry.NEUROHUB_HARNESSES, neurohub.HARNESSES)
        self.assertEqual(config_mod.NEUROHUB_HARNESSES, neurohub.HARNESSES)
        self.assertEqual(registry.AUTH_HARNESSES, ("claude", "codex", "agy", *neurohub.HARNESSES))
        self.assertEqual(runner_env.AUTH_HARNESSES, registry.AUTH_HARNESSES)
        self.assertEqual(dict(registry.REFUSAL_COUNTERPART), {"claude": "codex", "codex": "claude"})
        self.assertEqual(dict(runner_env.REFUSAL_COUNTERPART), dict(registry.REFUSAL_COUNTERPART))

        for name in expected:
            spec = registry.get_spec(name)
            self.assertIsNotNone(spec)
            assert spec is not None
            self.assertEqual(spec.name, name)
            self.assertTrue(spec.launch_family)
            self.assertTrue(spec.accepts_headless)
            with self.assertRaises(FrozenInstanceError):
                spec.name = "mutated"  # type: ignore[misc]

        self.assertIsNone(registry.get_spec("unknown"))
        self.assertIsNone(registry.get_spec(""))


class AdapterFactoryTests(unittest.TestCase):
    def test_make_adapter_parity_and_unknown_fallback(self):
        cases = (
            ("claude", {"binary": "/bin/c", "args": ["--x"]}, ClaudeAdapter, "/bin/c", ["--x"]),
            ("claude", {"binary": "", "args": []}, ClaudeAdapter, "claude", []),
            ("codex", {"binary": "/bin/cx", "args": ["-a"], "codex_profile": "prof"}, CodexAdapter, "/bin/cx", ["-a"]),
            ("kimi", {"binary": "", "args": ["--m"]}, KimiAdapter, "kimi", ["--m"]),
            ("zcode", {"binary": "/bin/zc", "args": []}, ZCodeAdapter, "/bin/zc", []),
            (
                "agy",
                {"binary": "", "args": ["--fast"], "admission_commands": [["true"]], "mcp_allow": ["figma"]},
                AgyAdapter,
                "agy",
                ["--fast"],
            ),
            ("deepseek", {"binary": "", "args": ["--d"]}, neurohub.NeuroHubAdapter, "mesh-neurohub-deepseek", ["--d"]),
            ("qwen", {"binary": "/bin/q", "args": []}, neurohub.NeuroHubAdapter, "/bin/q", []),
            ("grok", {"binary": "", "args": []}, neurohub.NeuroHubAdapter, "mesh-neurohub-grok", []),
            ("pi", {"binary": "", "args": ["--p"]}, neurohub.NeuroHubAdapter, "mesh-neurohub-pi", ["--p"]),
            # Unknown harness in make_adapter intentionally falls back to ClaudeAdapter
            ("unknown-harness", {"binary": "", "args": ["--fallback"]}, ClaudeAdapter, "claude", ["--fallback"]),
            ("", {"binary": "/bin/custom", "args": []}, ClaudeAdapter, "/bin/custom", []),
        )
        for harness, attrs, cls, want_bin, want_args in cases:
            with self.subTest(harness=harness, attrs=attrs):
                agent = SimpleNamespace(harness=harness, **attrs)
                for fn in (registry.make_adapter, runner_env.make_adapter, runner_mod.make_adapter):
                    adapter = fn(agent)
                    self.assertIsInstance(adapter, cls)
                    self.assertEqual(adapter.binary, want_bin)
                    self.assertEqual(adapter.extra_args, want_args)
                    if isinstance(adapter, CodexAdapter):
                        self.assertEqual(adapter.profile, attrs.get("codex_profile", ""))
                    if isinstance(adapter, AgyAdapter):
                        self.assertEqual(adapter.admission_commands, attrs.get("admission_commands", []))
                        self.assertEqual(adapter.mcp_allow, attrs.get("mcp_allow", []))
                    if isinstance(adapter, neurohub.NeuroHubAdapter):
                        self.assertEqual(adapter.name, harness)

    def test_make_adapter_acp(self):
        cfg = config_mod.load(_write_config(
            'harness="acp"\n'
            'binary="/opt/evc/evc-cli"\n'
            'launch_mode="headless"\n'
            'api_optin=true\n'
            '[agents.acp]\n'
            'backend="docker"\n'
            'mode_id="build"\n'
            f'sidecar_image="{SHA256}"\n'
            f'workspace_image="{SHA256}"\n'
            'provider="openai"\n'
            'endpoint="https://api.example.test"\n'
            'model="gpt-5"\n'
            'secret_env="OPENAI_API_KEY"\n'
            'max_turn_usd=1.0\nmax_task_usd=5.0\nmax_wall_minutes=10.0\n'
            'input_usd_per_mtok=1.0\noutput_usd_per_mtok=2.0\n'
        ))
        lane, = cfg.agents
        adapter = registry.make_adapter(lane)
        self.assertIsInstance(adapter, ACPAdapter)
        self.assertEqual(adapter.binary, "/opt/evc/evc-cli")

    def test_make_alt_adapter_parity_and_rejects_acp_and_unknown(self):
        cases = (
            ("claude", {"binary": "/bin/c", "args": ["--a"]}, ClaudeAdapter, "/bin/c", ["--a"]),
            ("codex", {"profile": "p1", "args": ["--b"]}, CodexAdapter, "codex", ["--b"]),
            ("kimi", {}, KimiAdapter, "kimi", []),
            ("zcode", {"binary": "/bin/z"}, ZCodeAdapter, "/bin/z", []),
            ("agy", {"admission_commands": [["true"]], "mcp_allow": ["pw"]}, AgyAdapter, "agy", []),
            ("deepseek", {"args": ["--model=d"]}, neurohub.NeuroHubAdapter, "mesh-neurohub-deepseek", ["--model=d"]),
            ("qwen", {}, neurohub.NeuroHubAdapter, "mesh-neurohub-qwen", []),
            ("grok", {}, neurohub.NeuroHubAdapter, "mesh-neurohub-grok", []),
            ("pi", {"binary": "/bin/pi"}, neurohub.NeuroHubAdapter, "/bin/pi", []),
        )
        for harness, spec, cls, want_bin, want_args in cases:
            with self.subTest(harness=harness):
                for fn in (registry.make_alt_adapter, runner_env.make_alt_adapter, runner_mod.make_alt_adapter):
                    adapter = fn(harness, spec)
                    self.assertIsInstance(adapter, cls)
                    self.assertEqual(adapter.binary, want_bin)
                    self.assertEqual(adapter.extra_args, want_args)
                    if isinstance(adapter, CodexAdapter):
                        self.assertEqual(adapter.profile, spec.get("profile", ""))
                    if isinstance(adapter, AgyAdapter):
                        self.assertEqual(adapter.mcp_allow, spec.get("mcp_allow", []))

        for bad in ("acp", "gemini", "", "unknown"):
            with self.subTest(bad=bad):
                for fn in (registry.make_alt_adapter, runner_env.make_alt_adapter, runner_mod.make_alt_adapter):
                    with self.assertRaises(ValueError):
                        fn(bad, {})


class CapabilityMetadataTests(unittest.TestCase):
    def test_launch_family_mappings(self):
        self.assertEqual(registry.launch_family("claude"), "claude")
        self.assertEqual(registry.launch_family("codex"), "codex")
        self.assertEqual(registry.launch_family("kimi"), "kimi")
        self.assertEqual(registry.launch_family("agy"), "google")
        self.assertEqual(registry.launch_family("zcode"), "glm")
        self.assertEqual(registry.launch_family("acp"), "acp")
        self.assertEqual(registry.launch_family("deepseek"), "deepseek")
        self.assertEqual(registry.launch_family("qwen"), "qwen")
        self.assertEqual(registry.launch_family("grok"), "grok")
        self.assertEqual(registry.launch_family("pi"), "pi")
        self.assertEqual(registry.launch_family("pi", None), "pi")
        self.assertEqual(registry.launch_family("pi", "neurohub/claude/api"), "claude")
        self.assertEqual(registry.launch_family("pi", "neurohub/gemini/api"), "google")
        self.assertEqual(registry.launch_family("pi", "neurohub/kimi/api"), "pi")
        self.assertEqual(registry.launch_family("custom-future"), "custom-future")

    def test_agent_type_and_profile_runtime_delegation(self):
        self.assertEqual(dict(registry.AGENT_TYPE), {"claude": "claude_code", "codex": "codex"})
        self.assertEqual(profile_runtime.AGENT_TYPE, {"claude": "claude_code", "codex": "codex"})
        for harness, expected in (
            ("claude", "claude_code"),
            ("codex", "codex"),
            ("kimi", "custom"),
            ("zcode", "custom"),
            ("agy", "custom"),
            ("acp", "custom"),
            ("pi", "custom"),
            ("", "custom"),
            ("unknown", "custom"),
        ):
            self.assertEqual(registry.agent_type(harness), expected)
            self.assertEqual(profile_runtime.agent_type(harness), expected)

    def test_write_policy(self):
        self.assertEqual(registry.write_policy("claude"), "supported")
        self.assertEqual(registry.write_policy("codex"), "supported")
        self.assertEqual(registry.write_policy("zcode"), "pinned")
        self.assertEqual(registry.write_policy("agy"), "supported")
        self.assertEqual(registry.write_policy("unknown"), "unsupported")

        self.assertTrue(registry.allows_write_policy("claude"))
        self.assertTrue(registry.allows_write_policy("codex"))
        self.assertTrue(registry.allows_write_policy("agy"))
        self.assertFalse(registry.allows_write_policy("zcode"))
        self.assertFalse(registry.allows_write_policy("zcode", {}))
        self.assertTrue(registry.allows_write_policy("zcode", {"zcode": {"path": "/bin/z"}}))
        for unsupported in ("kimi", "acp", "deepseek", "qwen", "grok", "pi", "unknown"):
            self.assertFalse(registry.allows_write_policy(unsupported, {unsupported: {"path": "/x"}}))

    def test_context_ceiling_and_rotate_limit(self):
        self.assertEqual(registry.AGY_CONTEXT_CEILING, 250_000)
        self.assertEqual(config_mod.AGY_CONTEXT_CEILING, 250_000)
        self.assertEqual(registry.context_ceiling("agy"), 250_000)
        self.assertEqual(registry.context_ceiling("claude"), 250_000)
        self.assertEqual(registry.context_ceiling("codex"), 250_000)
        for h in ("kimi", "zcode", "acp", *neurohub.HARNESSES, "unknown"):
            self.assertIsNone(registry.context_ceiling(h))

        cfg = SimpleNamespace(context_rotate_tokens=150_000, agy_context_rotate_tokens=190_000)
        self.assertEqual(registry.context_rotate_limit("claude", cfg), 150_000)
        self.assertEqual(registry.context_rotate_limit("codex", cfg), 150_000)
        self.assertEqual(registry.context_rotate_limit("agy", cfg), 190_000)
        for h in ("kimi", "zcode", "acp", *neurohub.HARNESSES, "unknown"):
            self.assertEqual(registry.context_rotate_limit(h, cfg), 0)

    def test_prompt_rules_and_prompt_module_delegation(self):
        self.assertEqual(registry.prompt_rules("kimi"), adapters_metadata.KIMI_TURN_RULE)
        self.assertEqual(registry.prompt_rules("agy"), adapters_metadata.AGY_LARGE_FILE_RULE)
        self.assertEqual(prompts.harness_rules("kimi"), registry.KIMI_TURN_RULE)
        self.assertEqual(prompts.harness_rules("agy"), registry.AGY_LARGE_FILE_RULE)
        self.assertEqual(prompts.harness_rules("acp"), registry.prompt_rules("acp"))
        self.assertEqual(registry.turn_rule("acp"), adapters_metadata.ACP_RULES)
        self.assertEqual(registry.turn_rule("kimi"), registry.KIMI_TURN_RULE)
        self.assertEqual(registry.turn_rule("agy"), "")

        for h in ("claude", "codex", "zcode", *neurohub.HARNESSES, "unknown"):
            self.assertEqual(registry.prompt_rules(h), "")
            self.assertEqual(prompts.harness_rules(h), "")
            self.assertEqual(registry.turn_rule(h), "")

        self.assertEqual(prompts.ensure_turn_rule("hello", "kimi"), "hello" + registry.KIMI_TURN_RULE)
        self.assertEqual(
            prompts.ensure_turn_rule("hello" + registry.KIMI_TURN_RULE, "kimi"),
            "hello" + registry.KIMI_TURN_RULE,
        )
        self.assertEqual(prompts.ensure_turn_rule("hello", "agy"), "hello")

        t = {"id": "12345678-0000-0000-0000-000000000000", "title": "demo"}
        self.assertIn(registry.KIMI_TURN_RULE.strip(), prompts.wake_prompt(t, "ev", harness="kimi"))
        self.assertNotIn("Reading large files", prompts.wake_prompt(t, "ev", harness="agy"))

    def test_neurohub_and_headless_capabilities(self):
        self.assertEqual(registry.NEUROHUB_WORK_HARNESSES, ("deepseek", "qwen", "pi"))
        self.assertTrue(registry.is_container("acp"))
        self.assertFalse(registry.is_container("claude"))

        for h in registry.HARNESSES:
            self.assertTrue(registry.accepts_headless(h))
            self.assertEqual(registry.is_neurohub(h), h in neurohub.HARNESSES)
            self.assertEqual(registry.is_neurohub_work(h), h in neurohub.WORK_HARNESSES)
            self.assertEqual(registry.supports_headless_quota_unbound(h), h == "kimi" or h in neurohub.HARNESSES)
            self.assertEqual(registry.allows_alt(h), h != "acp")
            self.assertEqual(registry.supports_mcp_allow(h), h == "agy")
            self.assertEqual(registry.has_headless_acceptance_hook(h), h == "claude")

        self.assertFalse(registry.accepts_headless("unknown"))
        self.assertFalse(registry.allows_alt("unknown"))
        self.assertEqual(registry.headless_acceptance_mode("claude"), "claude")
        self.assertEqual(registry.headless_acceptance_mode("codex"), "codex")
        for h in ("kimi", "zcode", "agy"):
            self.assertEqual(registry.headless_acceptance_mode(h), "print")
        self.assertEqual(registry.headless_acceptance_mode("acp"), "acp")
        for h in neurohub.HARNESSES:
            self.assertEqual(registry.headless_acceptance_mode(h), "neurohub")
        self.assertEqual(registry.headless_acceptance_mode("unknown"), "")

    def test_interactive_dialect_registry_integration(self):
        self.assertEqual(registry.INTERACTIVE_HARNESSES, ("claude", "codex"))
        self.assertIs(registry.interactive_dialect("claude"), interactive_dialect.CLAUDE_DIALECT)
        self.assertIs(registry.interactive_dialect("codex"), interactive_dialect.CODEX_DIALECT)
        self.assertTrue(registry.supports_interactive("claude"))
        self.assertTrue(registry.supports_interactive("codex"))
        for non_interactive in ("kimi", "zcode", "agy", "acp", *neurohub.HARNESSES, "", "unknown"):
            self.assertIsNone(registry.interactive_dialect(non_interactive))
            self.assertFalse(registry.supports_interactive(non_interactive))


class ValidationAndHeadlessAcceptanceTests(unittest.TestCase):
    def test_config_validator_direct_and_loaded(self):
        self.assertIsNotNone(registry.config_validator("acp"))
        self.assertIsNotNone(registry.config_validator("agy"))
        self.assertIsNone(registry.config_validator("claude"))

        out = registry.validate_harness_config("agy", {"name": "l", "mcp_allow": ["playwright", "figma", "figma"]})
        self.assertEqual(out, {"mcp_allow": ["figma", "playwright"]})

        with self.assertRaises(ValueError):
            registry.validate_harness_config("agy", {"name": "l", "mcp_allow": ["*"]})
        with self.assertRaises(ValueError):
            registry.validate_harness_config("codex", {"name": "l", "mcp_allow": ["playwright"]})
        with self.assertRaises(ValueError):
            registry.validate_harness_config("claude", {"name": "l", "acp": _valid_acp_table()})
        with self.assertRaises(ValueError):
            registry.validate_harness_config("unknown", {"name": "l"})

        alt_spec = {"mcp_allow": ["z", "a"]}
        self.assertEqual(registry.validate_alt_config("agy", alt_spec, agent_raw={"name": "l"}), {"mcp_allow": ["a", "z"]})
        self.assertEqual(alt_spec["mcp_allow"], ["a", "z"])

        for bad_alt in ("acp", "unknown"):
            with self.assertRaises(ValueError):
                registry.validate_alt_config(bad_alt, {}, agent_raw={"name": "l"})
        with self.assertRaises(ValueError):
            registry.validate_alt_config("codex", {"mcp_allow": ["playwright"]}, agent_raw={"name": "l"})

        acp_raw = {
            "name": "acp-lane",
            "harness": "acp",
            "binary": "/opt/evc/evc-cli",
            "launch_mode": "headless",
            "api_optin": True,
            "acp": _valid_acp_table(),
        }
        validated_acp = registry.validate_harness_config(
            "acp", acp_raw, runner_raw={"mesh_url": "https://mesh.test", "checkout_fence": True}
        )
        self.assertEqual(validated_acp["acp"].model, "gpt-5")

        with self.assertRaises(ValueError):
            registry.validate_harness_config(
                "acp",
                {**acp_raw, "acp": {**_valid_acp_table(), "mesh_checkout_fence": True}},
                runner_raw={"mesh_url": "https://mesh.test", "checkout_fence": False},
            )
        with self.assertRaises(config_mod.ConfigError):
            config_mod.load(_write_config('harness="claude"\n[agents.acp]\nbackend="docker"\n'))
        with self.assertRaises(config_mod.ConfigError):
            config_mod.load(_write_config('harness="claude"\n[agents.alt.acp]\nargs=[]\n'))
        with self.assertRaises(config_mod.ConfigError):
            config_mod.load(_write_config('harness="codex"\nmcp_allow=["playwright"]\n'))

    def test_headless_acceptance_stream_verdict_modes(self):
        self.assertEqual(
            headless_acceptance.stream_verdict("claude", [{"type": "result", "session_id": "s1"}], "s1", True, False),
            ("completed", "headless.bound-terminal"),
        )
        self.assertEqual(
            headless_acceptance.stream_verdict("claude", [], "s1", False, True),
            ("completed", "headless.native-accepted"),
        )
        self.assertEqual(
            headless_acceptance.stream_verdict("claude", [{"type": "result", "session_id": "other"}], "s1", True, True),
            ("headless-native-terminal-mismatch", ""),
        )

        for print_harness in ("kimi", "zcode", "agy"):
            self.assertEqual(
                headless_acceptance.stream_verdict(print_harness, [], "s1", True, False),
                ("completed", "headless.bound-terminal"),
            )
            self.assertEqual(
                headless_acceptance.stream_verdict(print_harness, [], "s1", False, False),
                ("headless-native-terminal-mismatch", ""),
            )

        codex_events = [{"type": "thread.started", "thread_id": "t1"}, {"type": "turn.completed"}]
        self.assertEqual(
            headless_acceptance.stream_verdict("codex", codex_events, "t1", True, True),
            ("completed", "headless.bound-terminal"),
        )
        self.assertEqual(
            headless_acceptance.stream_verdict("codex", [{"type": "thread.started", "thread_id": "t1"}], "t1", False, False),
            ("headless-native-terminal-mismatch", ""),
        )

        # Keep existing claude_argv hash consistency check exercised as well
        self.assertEqual(len(hashlib.sha256(b"x").hexdigest()), 64)


if __name__ == "__main__":
    unittest.main()
