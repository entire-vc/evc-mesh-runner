"""The Runner-side command contract for the containerized ACP bridge."""

import re
import stat
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from .selection import parse_time


_IMAGE = re.compile(r"sha256:[a-f0-9]{64}")
_ENV = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_JOB = re.compile(r"[A-Za-z0-9._:/ -]{1,128}")
_SHA = re.compile(r"[a-f0-9]{40}(?:[a-f0-9]{24})?")
_UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
_REVIEW = re.compile(r"Verify: (SHIP|DO-NOT-SHIP) @([a-f0-9]{40}(?:[a-f0-9]{24})?)")
_SUBMODULE_PATH = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*")
MESH_KEY_ENV = "EVC_ACP_MESH_KEY"
_TEXT_FIELDS = {
    "sidecar_image": "--sidecar-image", "workspace_image": "--agent-image",
    "provider": "--provider", "endpoint": "--endpoint", "model": "--model",
    "secret_env": "--secret-ref", "tokenledger_url": "--tokenledger-url",
    "tokenledger_token_env": "--tokenledger-token-env",
    "routing_policy_file": "--routing-policy", "skill_file": "--skill-file",
}
_LIMITS = {
    "max_turn_usd": "--max-turn-usd", "max_task_usd": "--max-task-usd",
    "max_wall_minutes": "--max-wall-minutes", "input_usd_per_mtok": "--input-usd-per-mtok",
    "output_usd_per_mtok": "--output-usd-per-mtok",
    "cached_input_usd_per_mtok": "--cached-input-usd-per-mtok",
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


def lane_config(fields: dict, directory: Path) -> "Config":
    options = dict(fields)
    for field in ("submodule_paths", "routing_reviewer_ids", "routing_verifier_job"):
        if isinstance(options.get(field), list):
            options[field] = tuple(options[field])
    for field in ("routing_policy_file", "skill_file"):
        if field in options and isinstance(value := options[field], str) and value:
            options[field] = str(directory / Path(value).expanduser())
    return Config(**options)


def is_mr_head(sha: object) -> bool:
    return isinstance(sha, str) and _SHA.fullmatch(sha) is not None


def verifier_failed(job: str, result: dict) -> bool:
    """Use the GitLab observer's named job receipt, never the wake prompt."""
    mr, pipeline = result.get("row", {}), result.get("pipeline", {})
    sha = mr.get("sha") or ""
    if not job or mr.get("state") != "opened" or not is_mr_head(sha) or pipeline.get("sha") != sha:
        return False
    jobs = [row for row in result.get("jobs", []) if row.get("name") == job]
    return (len(jobs) == 1 and jobs[0].get("status") == "failed" and not jobs[0].get("allow_failure")
            and jobs[0].get("failure_reason") == "script_failure")


def rejecting_reviewer(reviewers: tuple[str, ...], comments: list[dict], since: str, head: str,
                       recipient: str = "") -> str:
    """Return the author of the latest allowlisted canonical verdict if it rejects this head."""
    after = parse_time(since)
    if after is None or not is_mr_head(head):
        return ""
    latest = after
    rejected_by = ""
    for comment in comments:
        author = comment.get("author_id") or (comment.get("author") or {}).get("id")
        if author not in reviewers or comment.get("author_type") != "agent" or comment.get("auto_summary"):
            continue
        at = parse_time(comment.get("created_at"))
        if at is None or at <= after or at < latest:
            continue
        body = (comment.get("body") or "").strip().splitlines()
        # Mesh wraps a handoff's first line in a recipient header and a blank line.
        if recipient and len(body) >= 3 and body[0].casefold() == f"handed over to {recipient}.".casefold():
            metadata = comment.get("metadata")
            outcome = metadata.get("typed_outcome") if isinstance(metadata, dict) else None
            if (isinstance(outcome, dict) and outcome.get("kind") == "handoff"
                    and outcome.get("outcome_id") and not body[1].strip()):
                body = body[2:]
        verdict = _REVIEW.fullmatch(body[0].rstrip()) if body else None
        if not verdict or verdict[2] != head:
            continue
        # A same-time SHIP supersedes a rejection regardless of comment ordering.
        if at == latest and verdict[1] == "DO-NOT-SHIP":
            continue
        latest = at
        rejected_by = author if verdict[1] == "DO-NOT-SHIP" else ""
    return rejected_by


@dataclass(frozen=True)
class GitLabPublishTarget:
    host: str
    project: str
    remote: str
    branch: str
    username: str

    def argv(self) -> list[str]:
        return ["--acp-gitlab-host", self.host, "--acp-gitlab-project", self.project,
                "--acp-gitlab-remote", self.remote, "--acp-gitlab-target-branch", self.branch,
                "--acp-gitlab-user", self.username]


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
    routing_policy_file: str = ""
    skill_file: str = ""
    routing_verifier_job: str | tuple[str, ...] = ""
    routing_reviewer_ids: tuple[str, ...] = ()
    submodule_paths: tuple[str, ...] = ()
    mesh_checkout_fence: bool = False
    gitlab_publish: bool = False
    cached_input_usd_per_mtok: float | None = None

    @property
    def verifier_jobs(self) -> tuple[str, ...]:
        value = self.routing_verifier_job
        if isinstance(value, str):
            return (value,) if value else ()
        return value

    def __post_init__(self):
        if type(self.mesh_checkout_fence) is not bool:
            raise ValueError("ACP mesh_checkout_fence must be a boolean")
        if type(self.gitlab_publish) is not bool or self.gitlab_publish and not self.mesh_checkout_fence:
            raise ValueError("ACP gitlab_publish must be a boolean and requires mesh_checkout_fence")
        if (self.backend, self.mode_id) != ("docker", "build"):
            raise ValueError("ACP requires the verified Docker build mode")
        if any(not isinstance(value, str) or not _IMAGE.fullmatch(value)
               for value in (self.sidecar_image, self.workspace_image)):
            raise ValueError("ACP requires local images pinned by SHA-256")
        if (self.provider not in ("openai", "neurohub", "anthropic") or not isinstance(self.model, str)
                or not self.model or not isinstance(self.endpoint, str) or not _https(self.endpoint)):
            raise ValueError("ACP requires a supported provider, model and HTTPS provider endpoint")
        for field in ("routing_policy_file", "skill_file"):
            value = getattr(self, field)
            if not isinstance(value, str) or "\0" in value:
                raise ValueError(f"ACP {field} must name a regular file")
            if value:
                path = Path(value)
                try:
                    valid = path.is_absolute() and stat.S_ISREG(path.lstat().st_mode)
                except OSError:
                    valid = False
                if not valid or (field == "skill_file" and path.name != "SKILL.md"):
                    raise ValueError(f"ACP {field} must name a regular file")
        jobs = self.verifier_jobs
        if (not isinstance(jobs, tuple) or (jobs and not self.routing_policy_file)
                or any(not isinstance(job, str) or job != job.strip() or not _JOB.fullmatch(job) for job in jobs)
                or len(set(jobs)) != len(jobs)):
            raise ValueError("ACP routing_verifier_job requires a routing policy and distinct exact GitLab job names")
        reviewers = self.routing_reviewer_ids
        if (not isinstance(reviewers, tuple) or (reviewers and not self.routing_policy_file)
                or len(reviewers) > 16 or any(not isinstance(reviewer, str) or not _UUID.fullmatch(reviewer)
                                              for reviewer in reviewers)
                or len(set(reviewers)) != len(reviewers)):
            raise ValueError("ACP routing_reviewer_ids requires a routing policy and distinct Mesh agent UUIDs")
        paths = self.submodule_paths
        if (not isinstance(paths, tuple) or len(paths) > 16 or
                any(not isinstance(path, str) or len(path) > 240 or not _SUBMODULE_PATH.fullmatch(path)
                    or any(part.lower() in (".", "..", ".git") for part in path.split("/")) for path in paths)
                or len(set(paths)) != len(paths)):
            raise ValueError("ACP submodule_paths must list up to 16 distinct relative Git submodule paths")
        if (not isinstance(self.secret_env, str) or not _ENV.fullmatch(self.secret_env)
                or not isinstance(self.tokenledger_url, str) or not isinstance(self.tokenledger_token_env, str)
                or (self.tokenledger_url and not _https(self.tokenledger_url))
                or (self.tokenledger_token_env and
                    (not self.tokenledger_url or not _ENV.fullmatch(self.tokenledger_token_env)))):
            raise ValueError("ACP requires named environment credentials and an HTTPS ingest endpoint if used")
        for field in _LIMITS:
            maximum = 1440 if field == "max_wall_minutes" else 1e6
            value = getattr(self, field)
            if field == "cached_input_usd_per_mtok":
                if value is not None and (type(value) not in (int, float)
                                          or not 0 <= value <= self.input_usd_per_mtok):
                    raise ValueError(f"ACP {field} must be between zero and input_usd_per_mtok")
                continue
            if type(value) not in (int, float) or not 0 < value <= maximum:
                raise ValueError(f"ACP {field} must be a positive number within the sidecar limit")

    def argv(self, binary: str, workdir: Path, session_id: str) -> list[str]:
        argv = [binary, "headless", "--harness", "acp", "--workdir", str(workdir),
                "--acp-session", session_id, "--acp-result-json"]
        for field, flag in _TEXT_FIELDS.items():
            if value := getattr(self, field):
                argv.extend((flag, str(value)))
        for field, flag in _LIMITS.items():
            if (value := getattr(self, field)) is not None:
                argv.extend((flag, str(value)))
        for path in self.submodule_paths:
            argv.extend(("--acp-submodule", path))
        return argv


def require_lane(config, binary, launch_mode, args, chat, alt, api_optin) -> None:
    if not isinstance(config, Config):
        raise ValueError("ACP requires an explicit [agents.acp] container configuration")
    if (launch_mode != "headless" or args or chat or alt or api_optin is not True
            or not isinstance(binary, str) or not Path(binary).is_absolute() or Path(binary).name != "evc-cli"):
        raise ValueError("ACP requires headless evc-cli, explicit API use and no chat, alternate harness or native args")
