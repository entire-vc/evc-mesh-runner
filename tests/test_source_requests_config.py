"""Source preparation requires startup opt-in and separate live operator permits."""

from pathlib import Path
import tempfile
import unittest

from mesh_runner.config import ConfigError, load


class SourceRequestsConfigTests(unittest.TestCase):
    def config(self, option=""):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "fixture-key"
            key.write_text("fixture")
            key.chmod(0o600)
            path = root / "runner.toml"
            path.write_text(f'[runner]\nmesh_url="http://mesh.test"\nstate_dir="{tmp}"\n'
                            + option + f'\n[[agents]]\nname="fixture"\nkey_file="{key}"\n'
                            + f'profile_dir="{tmp}"\n')
            return load(path)

    def test_default_is_disabled_and_records_are_not_admitted_by_loading(self):
        self.assertFalse(self.config().source_preparation_enabled)
        self.assertTrue(self.config('source_preparation_enabled=true').source_preparation_enabled)
        with self.assertRaisesRegex(ConfigError, "private operator channel"):
            self.config('source_preparation=[{version=1, expires=0}]')

    def test_malformed_or_unbounded_permit_container_is_refused(self):
        for value in ('1', '"true"', '{}', '[]'):
            with self.subTest(value=value), self.assertRaisesRegex(ConfigError, "source_preparation"):
                self.config('source_preparation_enabled=' + value)
