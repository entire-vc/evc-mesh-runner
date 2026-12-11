"""The Runner-side command contract for the containerized ACP bridge."""

import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


_IMAGE = re.compile(r"sha256:[a-f0-9]{64}")
_ENV = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
MESH_KEY_ENV = "EVC_ACP_MESH_KEY"
_TEXT_FIELDS = {
    "sidecar_image": "--sidecar-image", "workspace_image": "--agent-image",
    "provider": "--provider", "endpoint": "--endpoint", "model": "--model",
    "secret_env": "--secret-ref", "tokenledger_url": "--tokenledger-url",
    "tokenledger_token_env": "--tokenledger-token-env",
}
_LIMITS = {
    "max_turn_usd": "--max-turn-usd", "max_task_usd": "--max-task-usd",
    "max_wall_minutes": "--max-wall-minutes", "input_usd_per_mtok": "--input-usd-per-mtok",
    "output_usd_per_mtok": "--output-usd-per-mtok",
}


def _https(url: str) -> bool:
    try:
        parts = urlsplit(url)
        return bool(parts.scheme == "https" and parts.hostname and not
                    (parts.username or parts.password or parts.query or parts.fragment))
    except ValueError:
        return False


def mesh_mcp_url(mesh_url: str) -> str:
    if not isinstance(mesh_url, str) or not _https(mesh_url):
        raise ValueError("ACP requires an HTTPS Runner Mesh URL")
    return mesh_url.rstrip("/") + "/mcp"


@dataclass(frozen=True)
class Config:
    backend: str
    mode_id: str
    sidecar_image: str
    workspace_image: str
    provider: str
    endpoint: str
    model: str
    secret_env: str
    max_turn_usd: float
    max_task_usd: float
    max_wall_minutes: float
    input_usd_per_mtok: float
    output_usd_per_mtok: float
    tokenledger_url: str = ""
    tokenledger_token_env: str = ""

    def __post_init__(self):
        if (self.backend, self.mode_id) != ("docker", "build"):
            raise ValueError("ACP requires the verified Docker build mode")
        if any(not isinstance(value, str) or not _IMAGE.fullmatch(value)
               for value in (self.sidecar_image, self.workspace_image)):
            raise ValueError("ACP requires local images pinned by SHA-256")
        if (self.provider not in ("openai", "neurohub") or not isinstance(self.model, str)
                or not self.model or not isinstance(self.endpoint, str) or not _https(self.endpoint)):
            raise ValueError("ACP requires a Chat Completions model and HTTPS provider endpoint")
        if (not isinstance(self.secret_env, str) or not _ENV.fullmatch(self.secret_env)
                or not isinstance(self.tokenledger_url, str) or not isinstance(self.tokenledger_token_env, str)
                or (self.tokenledger_url and not _https(self.tokenledger_url))
                or (self.tokenledger_token_env and
                    (not self.tokenledger_url or not _ENV.fullmatch(self.tokenledger_token_env)))):
            raise ValueError("ACP requires named environment credentials and an HTTPS ingest endpoint if used")
        for field in _LIMITS:
            maximum = 1440 if field == "max_wall_minutes" else 1e6
            value = getattr(self, field)
            if type(value) not in (int, float) or not 0 < value <= maximum:
                raise ValueError(f"ACP {field} must be a positive number within the sidecar limit")

    def argv(self, binary: str, workdir: Path, session_id: str) -> list[str]:
        argv = [binary, "headless", "--harness", "acp", "--workdir", str(workdir),
                "--acp-session", session_id, "--acp-result-json"]
        for field, flag in (_TEXT_FIELDS | _LIMITS).items():
            if value := getattr(self, field):
                argv.extend((flag, str(value)))
        return argv


def require_lane(config, binary, launch_mode, args, chat, alt, api_optin) -> None:
    if not isinstance(config, Config):
        raise ValueError("ACP requires an explicit [agents.acp] container configuration")
    if (launch_mode != "headless" or args or chat or alt or api_optin is not True
            or not isinstance(binary, str) or not Path(binary).is_absolute() or Path(binary).name != "evc-cli"):
        raise ValueError("ACP requires headless evc-cli, explicit API use and no chat, alternate harness or native args")
