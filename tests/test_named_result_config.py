"""Consumer-first rollout keeps unavailable MCP commands out of ordinary prompts."""
from pathlib import Path
import tempfile
import unittest

from mesh_runner.config import ConfigError, load


class NamedResultConfig(unittest.TestCase):
    def config(self, option=""):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "fixture-key"
            key.write_text("fixture")
            key.chmod(0o600)
            path = root / "runner.toml"
            path.write_text(f'[runner]\nmesh_url="http://mesh.test"\nstate_dir="{tmp}"\n'
                            + option + f'[[agents]]\nname="Lane"\nkey_file="{key}"\nprofile_dir="{tmp}"\n')
            return load(path)

    def test_explicit_boolean_and_default_off(self):
        self.assertFalse(self.config().named_result_wait_prompts)
        self.assertTrue(self.config("named_result_wait_prompts=true\n").named_result_wait_prompts)
        self.assertFalse(self.config("named_result_wait_prompts=false\n").named_result_wait_prompts)
        for value in ('"true"', '1', '[]'):
            with self.assertRaisesRegex(ConfigError, "named_result_wait_prompts"):
                self.config("named_result_wait_prompts=" + value + "\n")

    def test_shared_consumer_and_advertisement_require_separate_boolean_opt_ins(self):
        for option in ("shared_result_waits", "shared_result_wait_prompts",
                       "shared_result_native_readback", "shared_result_native_readback_prompts"):
            self.assertFalse(getattr(self.config(), option))
            self.assertTrue(getattr(self.config(option + "=true\n"), option))
            self.assertFalse(getattr(self.config(option + "=false\n"), option))
            for value in ('"true"', '1', '[]'):
                with self.subTest(option=option, value=value), self.assertRaisesRegex(ConfigError, option):
                    self.config(option + "=" + value + "\n")
