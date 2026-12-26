"""Load an ACP lane from a temporary Runner configuration."""

import tempfile
from pathlib import Path

from mesh_runner.config import load


GIT_IDENTITY = 'identity = ["Agent", "agent@example.test"]'


def load_acp_lane(**options):
    with tempfile.TemporaryDirectory() as tmp:
        return load(write_acp_config(Path(tmp), **options)).agents[0]


def write_acp_config(root, *, backend="docker", mode="build", launch="headless", extra="", harness="acp",
                     provider="neurohub", pilot_files=False, submodules="[]", mesh_fence="false",
                     checkout_fence="true", gitlab_publish="false", reviewers="[]", cached_rate="",
                     verifier_job='"verify:app"'):
    key = root / "key"
    key.write_text("fixture")
    key.chmod(0o600)
    for name in ("routing_policy.json", "SKILL.md"):
        (root / name).write_text("fixture")
    pilot = ('routing_policy_file = "routing_policy.json"\nskill_file = "SKILL.md"\n'
             f'routing_verifier_job = {verifier_job}'
             if pilot_files else "")
    path = root / "runner.toml"
    path.write_text(f"""
[runner]
mesh_url = "https://mesh.test"
state_dir = "{root}"
checkout_fence = {checkout_fence}
[[agents]]
name = "ACP lane"
key_file = "{key}"
profile_dir = "{root}"
harness = "{harness}"
launch_mode = "{launch}"
binary = "/opt/evc/evc-cli"
api_optin = true
{extra}
[agents.acp]
backend = "{backend}"
mode_id = "{mode}"
sidecar_image = "sha256:{'a' * 64}"
workspace_image = "sha256:{'b' * 64}"
provider = "{provider}"
endpoint = "https://provider.test"
model = "fixture"
secret_env = "TEST_ACP_KEY"
max_turn_usd = 1.0
max_task_usd = 2.0
max_wall_minutes = 2.0
input_usd_per_mtok = 1.0
{cached_rate}
output_usd_per_mtok = 1.0
submodule_paths = {submodules}
routing_reviewer_ids = {reviewers}
mesh_checkout_fence = {mesh_fence}
gitlab_publish = {gitlab_publish}
{pilot}
""")
    return path
