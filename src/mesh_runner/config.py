"""Runner configuration (TOML).

Secrets are referenced by file path or environment variable name, never
written inline: ``key_file`` / ``key_env`` for the Mesh agent key and
``token_file`` / ``token_env`` for the GitLab token.

    # service_processes = ["chat", "gmail"]   # top-level (above [runner]): these side services run as
    #                                         # processes of their own, supervised by `run` (README)
    [runner]
    mesh_url = "https://mesh.example.com"
    state_dir = "~/.local/state/mesh-runner"
    review_own_hold_hours = 1     # the agent's own work in review waits this long for someone else
    # merge_command = ["merge-gate", "{iid}", "{project}", "--expected-sha", "{sha}"]   # enables `WAIT merge:`
    # reviewer_select_command = ["python3", "select-reviewer.py", "{project_id}", "{author}"]   # enables `reviewer-merge`
    # merge_command_cwd = "~/tools"    # working directory of merge_command
    # merge_rerun_minutes = 5          # re-run a queued merge at least this often even if nothing changed
    # gmail_watch_v1 = false           # enables `WAIT gmail:<id>` on an operator-registered read-only Gmail observation (docs/gmail-watch.md)
    # gmail_watch_reader = ["ssh", "-o", "BatchMode=yes", "<host>", "<readonly-wrapper>"]   # fixed argv; JSON request on stdin
    # context_rotate_tokens = 200000       # Claude/Codex: per-call context rotation (< 250k, 0 = off)
    # agy_context_rotate_tokens = 200000   # independent agy limit, compatible with existing configs

    # The [runner] table has 50 operator options (README "[runner] options") plus native_result_dir /
    # native_result_channels_dir, which the native-result adoption protocol reads from this file
    # (docs/native-result-config.md). Keys that used to be options are listed in RETIRED_RUNNER_OPTIONS
    # below: a file that still sets one loads with a warning, and the value stays fixed.

    [catalog]                     # optional: apply the runtime catalog and report on it (off by default)
    enabled = false
    manifest = "~/runtime/accounts.json"   # what this host can execute: controllers, accounts, modes, pools
    # interval_seconds = 120
    # observations = "~/runtime/quota-observations.json"    # quota-observations/v1; absent = pools unknown
    # execution_observations = false   # true: publish what each attempt really runs (execution view)
    # harness_limits = "~/runtime/harness-limits.json"      # harness-limits/v1: usage limits lanes printed
    # thresholds = "~/runtime/thresholds.json"
    # launch_bindings / launch_cache = actual-launch evidence files (built-in host defaults; one path for every workspace)

      [[catalog.workspace]]
      id = "<workspace uuid>"
      reporter_key_file = "~/.config/mesh-runner/reporter.key"   # an agent with the reporter grant here
      # home = "..."              # state.json, pools.json, desired-etag.json (default state_dir/catalog/<id>)
      # catalog_dir = "..."       # applied.json, desired.json (default: home)
      # manifest = "..."          # this workspace's own manifest (default [catalog] manifest)

    [gitlab]                      # optional: enables pipeline/mr waits
    base_url = "https://gitlab.example.com"
    token_file = "~/.config/mesh-runner/gitlab.token"

    [[agents]]
    name = "builder"
    key_file = "~/.config/mesh-runner/builder.key"
    harness = "claude"            # claude | codex | kimi | zcode | agy | deepseek | qwen | grok
    profile_dir = "~/agents/builder"   # session cwd: the agent's rules, skills, MCP config
    args = ["--model", "sonnet"]
    max_parallel = 0              # 0: use the agent's max_concurrent_tasks in Mesh
    # review_own_hold_hours = 2   # per agent; overrides [runner]
    # pool = "dev"                # agents with the same pool take each other's capped tasks

      [[agents.repos]]
      name = "app"
      base = "~/src/app"          # an existing clone; worktrees are added next to the pool root
"""
from __future__ import annotations

import errno
import logging
import math
import os
import re
import socket
import stat
import tomllib
from urllib.parse import urlsplit
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from . import artifact_peer, asks, catalog_launch, effort_policy, lane_write_policy
from . import isolated_operation as isolated_operation_ipc
from . import runtime_identity
from . import work_slots
from .interactive import DEFAULT_CLOSE_ON_WAIT_KINDS
from .limit_router_activation import VerifiedAdapter
from . import acp_bridge
from . import api_mode as _api_mode
from . import pricing as _pricing
from .adapters import registry as adapters_registry
from .adapters.registry import (
    AGY_CONTEXT_CEILING as AGY_CONTEXT_CEILING,
    HARNESSES as HARNESSES,
    NEUROHUB_HARNESSES as NEUROHUB_HARNESSES,
)
from .selection import Policy
from .workspace import RepoSpec

if TYPE_CHECKING:
    from .guarded_config_reload import GuardedConfig

log = logging.getLogger("mesh_runner")


def _default_state_dir() -> str:
    """An install that already keeps state in the legacy home directory keeps using it."""
    legacy = Path("~/.mesh-runner").expanduser()
    return str(legacy) if legacy.is_dir() else "~/.local/state/mesh-runner"


def _idle_hours(value, name: str = "ignored_cleanup_idle_hours") -> float:
    """Idle threshold in hours: a real number (not a string or bool), finite and >= 0 (a negative
    one would put the cutoff in the future)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number, got {value!r}")
    hours = float(value)
    if not math.isfinite(hours) or hours < 0:
        raise ConfigError(f"{name} must be >= 0, got {value!r}")
    return hours


class ConfigError(Exception):
    pass


def _agy_context_rotate_tokens(value) -> int:
    """Tokens of context one agy model call may carry before its session is rotated: an integer below
    ``AGY_CONTEXT_CEILING``; 0 = no rotation."""
    return _context_rotate_tokens(value, "agy_context_rotate_tokens")


def _context_rotate_tokens(value, name="context_rotate_tokens") -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{name} must be an integer, got {value!r}")
    if not 0 <= value < AGY_CONTEXT_CEILING:
        raise ConfigError(f"{name} must be 0 (off) or below {AGY_CONTEXT_CEILING}, got {value!r}")
    return value


# "Verify: SHIP @1a2b3c4", "Verdict: DO-NOT-SHIP on 1a2b3c4d", "review: SHIP". The verdict
# token is case-sensitive ("do not ship before CI" is prose, not a verdict); a line naming
# both verdicts ("reply SHIP or DO-NOT-SHIP") is a request and never counts.
_SHA = r"(?:[^\n]*?(?:@|\bon\s+)\s*(?P<sha>[0-9a-f]{7,40})\b)?"
DEFAULT_VERDICT_PATTERN = (r"^\W*(?:verify|verdict|review)\b[^\n]*?\b(?P<verdict>(?-i:SHIP|DO-NOT-SHIP))\b"
                           + _SHA)
# The author's own comment counts only as a plain verdict line: the author also writes
# requests and plans that mention a verdict.
DEFAULT_OWN_VERDICT_PATTERN = r"^\W*(?:verify|verdict)\b\W*(?P<verdict>(?-i:SHIP|DO-NOT-SHIP))\b" + _SHA


# [runner] keys that are no longer options. The loader ignores their values; retained runtime fields
# keep their dataclass defaults, and removed observers have no fields. Older files load with one
# warning per key. Name -> retirement reason / fixed value. The loader and tests read this single list.
RETIRED_RUNNER_OPTIONS: dict[str, str] = {
    "abort_backoff_minutes": "its value is fixed at 15",
    "background_wait_minutes": "its value is fixed at 45.0",
    "basic_auth_env": "set basic_auth_file instead",
    "checkout_ttl_minutes": "its value is fixed at 120",
    "checkpoint_budget_gb": "its value is fixed at 4.0",
    "checkpoint_exclude_names": "its value is fixed at the built-in build-cache names",
    "checkpoint_gc_grace_hours": "its value is fixed at 6.0",
    "dead_slot_hours": "its value is fixed at 24.0",
    "decision_default_proceeds": "its value is fixed at true",
    "decision_identical_no_reopen": "its value is fixed at true",
    "decision_live_task_card_wait": "its value is fixed at true",
    "decision_reuse_hours": "its value is fixed at 24.0",
    "decision_wake": 'its value is fixed at "any"; the per-agent decision_wake still applies',
    "failed_cooldown_hours": "its value is fixed at 0.5",
    "gmail_watch_interval_seconds": "its value is fixed at 120.0",
    "gmail_watch_timeout_seconds": "its value is fixed at 60.0",
    "hard_ask_labels": "its value is fixed at the built-in list in asks.py",
    "hard_ask_patterns": "its value is fixed at the built-in list in asks.py",
    "heartbeat_seconds": "its value is fixed at 300",
    "ignored_cleanup": "its value is fixed at false",
    "ignored_cleanup_idle_hours": "its value is fixed at 24.0",
    "ignored_cleanup_interval_minutes": "its value is fixed at 30.0",
    "launch_mode": 'its value is fixed at "interactive"; the per-agent launch_mode still applies',
    "loop_streak_limit": "its value is fixed at 6",
    "max_failures": "its value is fixed at 3",
    "max_no_outcome": "its value is fixed at 1",
    "max_startup_failures": "its value is fixed at 2",
    "max_turn_minutes": "its value is fixed at 180",
    "max_turns": "its value is fixed at 30",
    "max_wait_hours": "its value is fixed at 6.0",
    "merge_max_runs": "its value is fixed at 30",
    "merge_queue_hours": "its value is fixed at 24.0",
    "merge_timeout_minutes": "its value is fixed at 15.0",
    "mesh_effects": "its value is fixed at true",
    "metrics_file": "its value is fixed at none (no metrics file)",
    "no_outcome_route_after": "its value is fixed at 3",
    "ops_review_wait_notifier_id": "the separate ops-review route has been retired",
    "ops_review_wait_registry": "the separate ops-review route has been retired",
    "provider_outage_backoff_cap_seconds": "its value is fixed at 7200",
    "provider_outage_backoff_seconds": "its value is fixed at 120",
    "provider_outage_giveup_minutes": "its value is fixed at 360",
    "provider_outage_lanes": "its value is fixed at 3",
    "receipt_wait_v1": "its value is fixed at false",
    "recovery_supersede_authors": "its value is fixed at an empty list",
    "review_gate_hold_minutes": "its value is fixed at 30.0",
    "review_gate_hold_pattern": "its value is fixed at the built-in pattern",
    "review_own_verdict_pattern": "its value is fixed at the built-in pattern; the per-agent "
                                  "review_own_verdict_pattern still applies",
    "review_refeed_hours": "its value is fixed at 4.0",
    "review_starts_per_tick": "its value is fixed at 1",
    "review_unstartable_retry_minutes": "its value is fixed at 60.0",
    "session_reports": "its value is fixed at true",
    "straggler_grace_minutes": "its value is fixed at 30",
    "turn_cap_progress_min": "its value is fixed at 3",
    "turn_external_wait_minutes": "its value is fixed at 0.0 (off)",
    "unanswerable_ask_to_lead": "its value is fixed at true",
    "unanswerable_users": "its value is fixed at an empty list",
    "wait_first_recheck_hours": "its value is fixed at 2.0",
    "wake_budget_seconds": "its value is fixed at 45.0",
    "wake_poll_seconds": "its value is fixed at 120",
    "workspace_readiness_v1": "its value is fixed at false",
}


def _warn_retired(r: dict) -> None:
    for key in sorted(RETIRED_RUNNER_OPTIONS.keys() & r.keys()):
        log.warning("[runner] %s is no longer an option and is ignored (%s)", key, RETIRED_RUNNER_OPTIONS[key])


def _pattern(value, where: str) -> str:
    if value is None:
        return value
    try:
        re.compile(str(value), re.I | re.M)
    except re.error as e:
        raise ConfigError(f"{where}: verdict pattern: {e}") from None
    return str(value)


def _path(value: str | None) -> Path | None:
    return Path(os.path.expandvars(os.path.expanduser(value))) if value else None


def _explicit_absolute_path(value, key: str) -> Path | None:
    if value is None:
        return None
    if not isinstance(value, (str, Path)):
        raise ConfigError(f"{key} must be an explicit absolute path")
    raw = str(value)
    if (not raw or "\0" in raw or not Path(raw).is_absolute()
            or raw.startswith("//") or os.path.normpath(raw) != raw):
        raise ConfigError(f"{key} must be an explicit normalized absolute path")
    # Keep the configured path without inspecting the filesystem or expanding environment variables.
    return Path(raw)


def _bob_checkout_scope(value) -> tuple[Path | None, str]:
    if value is None:
        return None, ""
    key = "[runner.bob_checkout_scope].policy_file"
    if (not isinstance(value, dict) or not (set(value) <= {"policy_file", "pool"})
            or not isinstance(value.get("policy_file"), str)):
        raise ConfigError(f"{key} is required in the installation table (optional: pool)")
    pool = value.get("pool", "")
    if not isinstance(pool, str) or ("pool" in value and not pool.strip()):
        raise ConfigError("[runner.bob_checkout_scope].pool must be a non-empty string")
    return _explicit_absolute_path(value["policy_file"], key), pool.strip()


def _alert_resolved_key_file(value) -> Path | None:
    if value is None:
        return None
    key = "[runner.alert_resolved].key_file"
    if (not isinstance(value, dict) or set(value) != {"key_file"}
            or not isinstance(value["key_file"], str)):
        raise ConfigError(f"{key} is required and is the only supported field")
    return _explicit_absolute_path(value["key_file"], key)


def _human_gate_return(value) -> tuple[str, str]:
    if value is None:
        return "", ""
    key = "[runner.human_gate_return]"
    if not isinstance(value, dict) or set(value) != {"author_id", "prefix"}:
        raise ConfigError(f"{key} requires author_id and prefix")
    author, prefix = value["author_id"], value["prefix"]
    if not isinstance(author, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", author):
        raise ConfigError(f"{key}.author_id must be a canonical agent UUID")
    if not isinstance(prefix, str) or not prefix or prefix != prefix.strip() or "\n" in prefix or "\r" in prefix:
        raise ConfigError(f"{key}.prefix must be a non-empty single-line comment prefix")
    return author, prefix


def _label_prefix(value) -> str:
    if value is None:
        return "verified-by:"
    if not isinstance(value, str):
        raise ConfigError("[runner] review_label_prefix must be a string")
    return value


def _writer_lock(value) -> Path | None:
    try:
        return _explicit_absolute_path(value, "workspace_pool_root")
    except ConfigError:
        raise ConfigError("writer_lock must be an explicit normalized absolute path") from None


def _gate_implementation_files(value) -> list[Path]:
    if not isinstance(value, list) or len(value) > 64 or any(
            not isinstance(v, str) or not v or "\0" in v or not _path(v).is_absolute() for v in value):
        raise ConfigError("start_gate_implementation_files must be a list of at most 64 absolute file paths")
    return [_path(v) for v in value]


def _basic_auth(r: dict) -> str:
    if not r.get("basic_auth_file"):
        return ""
    value = read_secret(r.get("basic_auth_file"), None, "mesh basic auth")
    if ":" not in value:
        raise ConfigError("mesh basic auth: expected user:password")
    return value


def read_secret(file: str | None, env: str | None, what: str) -> str:
    if file:
        p = _path(file)
        mode = p.stat().st_mode & 0o077
        if mode:
            raise ConfigError(f"{what}: {p} is readable by group/others; chmod 600")
        value = p.read_text().strip()
    elif env:
        value = os.environ.get(env, "").strip()
    else:
        raise ConfigError(f"{what}: set *_file or *_env")
    if not value:
        raise ConfigError(f"{what}: empty")
    return value


def _private_text(path: Path, limit: int = -1) -> str:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except OSError as e:
        if e.errno == errno.ELOOP:
            raise ConfigError(f"env_file {path} must not be a symlink") from None
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ConfigError(f"env_file {path} must be a regular file")
        if st.st_mode & 0o077:
            raise ConfigError(f"env_file {path} is readable by group/others; chmod 600")
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "r", encoding="utf-8") as fh:
        return fh.read(limit)


def read_env_file(path: Path | None) -> dict[str, str]:
    """KEY=VALUE lines (optionally prefixed by ``export``); comments ignored."""
    return _env_lines(_private_text(path)) if path else {}


def _env_lines(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:]
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip("'\"")
    return out


@dataclass(frozen=True)
class TokenLedger:
    url: str
    host: str
    token_file: Path | None
    token_env: str
    send_calls: bool = True
    send_diagnostics: bool = True
    timeout_seconds: float = 3.0
    spool_max_rows: int = 1024
    spool_max_bytes: int = 4 * 1024 * 1024

    def credential(self) -> str:
        # Resolve at delivery time so rotation needs no restart. Never serialize the token.
        if self.token_file:
            text = _private_text(self.token_file, 65537).strip()
            if len(text) > 65536:
                raise ValueError("oversized credential")
            token = _env_lines(text).get("TOKENLEDGER_INGEST_TOKEN", text)
        else:
            token = os.environ.get(self.token_env, "").strip()
        if not re.fullmatch(r"[A-Za-z0-9._~+/-]{1,4096}=*", token) or len(token) > 4096:
            raise ValueError("invalid credential")
        return token


def _tokenledger(section) -> TokenLedger | None:
    if section is None:
        return None
    if not isinstance(section, dict) or section.keys() - TokenLedger.__dataclass_fields__.keys():
        raise ConfigError("invalid [tokenledger] options")
    url = section.get("url")
    try:
        parts = urlsplit(url) if isinstance(url, str) else None
        valid = (parts and parts.scheme == "https" and parts.hostname and not parts.username
                 and "@" not in parts.netloc and not re.search(r"[\s?#\\\x00-\x1f\x7f]", url)
                 and parts.port != 0)
    except ValueError:
        valid = False
    if not valid:
        raise ConfigError("[tokenledger] url must be an HTTPS base URL")
    host = section.get("host", socket.gethostname())
    if not isinstance(host, str) or not re.fullmatch(r"[A-Za-z0-9.-]{1,128}", host):
        raise ConfigError("invalid [tokenledger] host")
    source = section.keys() & {"token_file", "token_env"}
    filename = section.get("token_file", "")
    env = section.get("token_env", "")
    if (len(source) != 1 or not isinstance(filename, str) or not isinstance(env, str) or "\0" in filename
            or not (filename.strip() or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", env))):
        raise ConfigError("[tokenledger] set exactly one of token_file or token_env")
    for key in ("send_calls", "send_diagnostics"):
        if type(section.get(key, True)) is not bool:
            raise ConfigError(f"[tokenledger] {key} must be a boolean")
    for key, maximum in (("spool_max_rows", 10000), ("spool_max_bytes", 64 * 1024 * 1024)):
        if key in section and (type(section[key]) is not int or not 1 <= section[key] <= maximum):
            raise ConfigError(f"[tokenledger] {key} must be an integer in 1..{maximum}")
    timeout = section.get("timeout_seconds", 3)
    if type(timeout) not in (int, float) or not 0.1 <= timeout <= 30:
        raise ConfigError("[tokenledger] timeout_seconds must be in 0.1..30")
    return TokenLedger(**{**section, "url": url.rstrip("/"), "host": host,
                          "token_file": _path(filename), "token_env": env})


@dataclass
class AgentConfig:
    name: str
    key: str = field(repr=False)
    harness: str
    profile_dir: Path
    repos: list[RepoSpec]
    args: list[str] = field(default_factory=list)
    codex_profile: str = ""
    binary: str = ""
    max_parallel: int = 0
    work_class_rules: tuple[work_slots.Rule, ...] | None = None
    fast_reserve_slots: int | None = None
    long_max_slots: int | None = None
    workspace_wait_release_minutes: float | None = None  # per-agent canary; None inherits runner
    env: dict[str, str] = field(default_factory=dict, repr=False)
    env_file: Path | None = None      # re-read before every spawn: account switches apply at once
    inline_env: dict[str, str] = field(default_factory=dict, repr=False)
    env_command: list[str] = field(default_factory=list)   # prints KEY=VALUE lines; run before every spawn
    on_limit_command: list[str] = field(default_factory=list)  # run on a provider limit; exit 0 = switched
    on_auth_command: list[str] = field(default_factory=list)  # exact auth hold; exit 0 = routed, never clears hold
    start_gate_command: list[str] = field(default_factory=list)  # before a start/resume: 0 go, 75 hold
    quota_observations_file: Path | None = None  # this lane's local controller pools.json
    gate_owner_admission: dict | None = None  # SHA256-bound exact existing owner turn
    start_gate_implementation_files: list[Path] = field(default_factory=list)
    turn_end_command: list[str] = field(default_factory=list)    # after every turn, with the gate's output
    launch_probe_command: list[str] = field(default_factory=list)  # Codex launch-context probe helper (stdin protocol)
    launch_probe_version: int = 1                                  # 2 = opt-in: reply also carries used percents
    admission_commands: list[list[str]] = field(default_factory=list)  # agy: argvs run before every start, all 0 = go
    mcp_allow: list[str] = field(default_factory=list)  # agy: non-Mesh MCP servers of .mcp.json, by exact name; [] = Mesh only
    queue_order_command: list[str] = field(default_factory=list)   # ordinary-work start order helper; empty = off
    source_review_command: list[str] = field(default_factory=list)  # pinned external review units; empty = off
    source_review_timeout_seconds: float = 60.0
    manifest_review_enabled: bool = False  # native immutable manifest units; delivery never grants approval
    next_action_prep: bool = False             # opt-in: start the prep stage past typed blockers (next_action.py)
    queue_order_timeout_seconds: float = 3.0
    queue_order_cache_seconds: float = 60.0
    # two-step reasoning effort (effort_policy.py): both '' = off, the args decide as before
    default_effort: str = ""
    escalate_effort: str = ""
    alt: dict = field(default_factory=dict)    # other harnesses the agent may be routed to: {"codex": {"profile", "args", "binary"}}
    task_route_harnesses: list[str] = field(default_factory=list)  # alt harnesses a card may select by label runner-harness:<h>; empty = none
    chat: dict = field(default_factory=dict)   # standing interactive session: session, command, idle_command, max_age_hours
    launch_mode: str = ""              # "" inherits RunnerConfig.launch_mode; "interactive" or "headless"
    # API mode (api_mode.py): consent, the explicit primary <account>/api profile, and the providers whose
    # API profile the lane's route may use as a reserve. Without consent no turn runs under a key.
    api_optin: bool = False
    neurohub_text_tasks: bool = False   # explicit text-only admission; default preserves pilot routes
    neurohub_work_tasks: bool = False   # native tools confined to the card's issued workspace
    api_primary_profile: str = ""
    api_reserve_providers: list[str] = field(default_factory=list)
    decision_wake: str = ""            # "" inherits RunnerConfig.decision_wake; "any" or "answer"
    preamble_file: str = ""
    reload_preamble: str | None = field(default=None, init=False, compare=False, repr=False)
    paused: bool = False
    lead: str = ""                     # agent name that gets the task when a turn budget runs out
    # agents with the same non-empty ``pool`` are interchangeable for a task that hit a cap
    # Unset: another agent with the same repos and the same lead is a peer.
    pool: str = ""
    review_prompt_file: str = ""       # replaces the default review protocol text
    feed_review: bool = True           # feed the agent's own tasks in review
    review_own_hold_hours: float | None = None   # overrides RunnerConfig.review_own_hold_hours
    review_verdict_pattern: str | None = None    # overrides RunnerConfig.review_verdict_pattern
    review_own_verdict_pattern: str | None = None   # overrides RunnerConfig.review_own_verdict_pattern
    identity: tuple[str, str] | None = None
    # The lane's GitLab username: an MR it authored counts as the task's own MR in wait checks.
    # None = the agent name lower-cased; '' = off (only links and the task id decide).
    gitlab_username: str | None = None
    policy: Policy = field(default_factory=Policy)
    # ``env`` as declared at load, before any session env is applied to it; repo admission compares
    # this one, so a normal turn (``_apply_env`` rewrites ``env``) is not config drift.
    declared_env: dict[str, str] | None = field(default=None, repr=False)
    writer_lock: Path | None = None  # optional shared, pre-provisioned supervisor exclusion anchor
    acp: acp_bridge.Config | None = None

    def __post_init__(self) -> None:
        if self.declared_env is None:
            self.declared_env = dict(self.env)
        if self.gitlab_username is None:
            self.gitlab_username = self.name.lower()
        # Built in code with only `env`: those values are the inline ones.
        if self.env and not self.inline_env and not self.env_file and not self.env_command:
            self.inline_env = dict(self.env)


@dataclass
class CatalogWorkspace:
    workspace_id: str
    reporter_key: str = field(repr=False)
    home: Path = Path()
    catalog_dir: Path = Path()
    manifest: Path | None = None


@dataclass
class CatalogConfig:
    """`[catalog]`: the runner is the catalog controller of these workspaces (catalog.py)."""
    enabled: bool = False
    controller_ref: str = "mesh-runner"
    interval_seconds: float = 120.0
    manifest: Path | None = None
    observations: Path | None = None
    harness_limits: Path | None = None
    thresholds: Path | None = None
    launch_bindings: Path | None = None
    launch_cache: Path | None = None
    workspaces: tuple = ()
    execution_observations: bool = False   # publish attempt-scoped executions (execution_observations.py)


def _catalog(raw, state_dir: Path) -> CatalogConfig:
    from . import RUNNER_NAME
    c = raw or {}
    if not isinstance(c, dict):
        raise ConfigError("[catalog] must be a table")
    observe = c.get("execution_observations", False)
    if not isinstance(observe, bool):
        raise ConfigError(f"[catalog] execution_observations must be true or false, got {observe!r}")
    if observe and c.get("enabled", False) is not True:
        raise ConfigError("[catalog] execution_observations = true needs [catalog] enabled: the publisher reports "
                          "under the catalog controller of each workspace")
    if c.get("enabled", False) is not True:
        return CatalogConfig()
    if c.get("controller_ref", RUNNER_NAME) != RUNNER_NAME:
        raise ConfigError(f"[catalog] reports under the runner's own name {RUNNER_NAME!r}; controller_ref cannot differ")
    if not c.get("manifest"):
        raise ConfigError("[catalog] manifest (the host manifest path) is required")
    spaces, seen = [], set()
    for w in c.get("workspace") or []:
        ws = str(w.get("id") or "")
        if not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", ws) or ws in seen:
            raise ConfigError(f"[[catalog.workspace]] id must be a unique workspace UUID, got {ws!r}")
        seen.add(ws)
        home = _path(w.get("home")) or state_dir / "catalog" / ws
        spaces.append(CatalogWorkspace(
            workspace_id=ws,
            reporter_key=read_secret(w.get("reporter_key_file"), w.get("reporter_key_env"),
                                     f"catalog workspace {ws[:8]} reporter key"),
            home=home, catalog_dir=_path(w.get("catalog_dir")) or home, manifest=_path(w.get("manifest"))))
    if not spaces:
        raise ConfigError("[catalog] enabled needs at least one [[catalog.workspace]]")
    return CatalogConfig(
        enabled=True, controller_ref=RUNNER_NAME,
        interval_seconds=_positive(c.get("interval_seconds", 120), "[catalog] interval_seconds"),
        manifest=_path(c["manifest"]), observations=_path(c.get("observations")),
        harness_limits=_path(c.get("harness_limits")), thresholds=_path(c.get("thresholds")),
        launch_bindings=_path(c.get("launch_bindings")) or _path(catalog_launch.DEFAULT_BINDINGS),
        launch_cache=_path(c.get("launch_cache")) or _path(catalog_launch.DEFAULT_CACHE),
        workspaces=tuple(spaces), execution_observations=observe)


@dataclass
class RunnerConfig:
    mesh_url: str
    state_dir: Path
    agents: list[AgentConfig]
    # Host clone inventory (top-level [[repositories]], not a [runner] option): base clones on this host
    # with their explicit canonical project. Lanes lease from it only what Mesh repository_access allows.
    host_repositories: list = field(default_factory=list)
    # Operator-registered local sources. These grant no lane-wide repository access.
    local_canon_repositories: list = field(default_factory=list)
    # Startup opt-in only. Live permits use the private operator channel; editing
    # this config file after startup does not activate the running supervisor.
    source_preparation_enabled: bool = False
    poll_seconds: int = 20
    wake_poll_seconds: int = 120
    cold_wait_poll_seconds: int = 300
    time_wait_hot_lead_seconds: int = 60
    alert_resolved_key_file: Path | None = None
    # one shared deadline for every read and backoff of a single WAIT observation (docs/wait-observation-budget.md)
    wake_budget_seconds: float = 45.0
    heartbeat_seconds: int = 300
    checkout_ttl_minutes: int = 120
    # The checkout fence (checkout_fence.py, docs/checkout-fence.md): the lane's result writes carry the
    # lock of the running attempt, and a turn whose lock is gone is stopped. false = today's behaviour
    # (no fence file, no headers, a lost lock only drops the token): the rollback without a release.
    checkout_fence: bool = True
    max_no_outcome: int = 1            # immediate corrections (same session) after an unreadable outcome
    # Consecutive turns without a readable outcome on one task (any lane; a readable outcome resets the
    # count) after which it is routed to the lead. The second miss in a row puts the task back in todo
    # with the same lane until new input arrives (no timer). A task already routed up for this reason is
    # only held by the receiving lead, never handed further, until a readable outcome.
    no_outcome_route_after: int = 3
    daily_start_cap: int = 0           # starts of one task by one agent per UTC day; past it -> lead (0 = off).
                                       # A start an event woke does not count (docs/requeue-on-event.md)
    max_compactions: int = 0           # context compactions in one attempt; past it -> lead (0 = off)
    context_rotate_tokens: int = 200_000  # Claude/Codex per-call context; 0 disables pending rotations too
    # agy context control: a turn one of whose model calls carried at least this much context
    # (fresh input + cache read) ends its session; the next turn starts a fresh one from the card. Below
    # AGY_CONTEXT_CEILING (250k); 0 = off, the rollback without a release.
    agy_context_rotate_tokens: int = 200_000
    max_failures: int = 3
    provider_outage_giveup_minutes: int = 360   # continuous provider outage before a task goes up (0 = never)
    provider_outage_backoff_seconds: int = 120  # first retry delay; doubles per failed turn
    provider_outage_backoff_cap_seconds: int = 7200
    provider_outage_lanes: int = 3     # lanes failing within 15 min that pause every start (0 = off)
    max_startup_failures: int = 2      # failed turns that never created a session before the task goes up
    failed_cooldown_hours: float = 0.5   # a failed task is retried this soon even without a new comment
    max_turns: int = 30
    # At max_turns a work attempt that still made progress (>= turn_cap_progress_min of its last 10 turn
    # outcomes were step/next) ends and the same agent starts the task again in a fresh session instead
    # of handing it to the lead. Needs daily_start_cap > 0: the restart counts as a start, so the loop
    # is bounded by it. Without progress, or without a start cap: RUNNER GAVE UP -> lead.
    turn_cap_progress_min: int = 3
    max_turn_minutes: int = 180
    straggler_grace_minutes: int = 30
    # Turn progress watchdog (docs/turn-watchdog.md); minutes, 0 = off. A turn is ended early when
    # the harness shows no first output / no progress for this long, instead of at max_turn_minutes.
    turn_first_output_minutes: float = 0.0       # from the turn's start until the harness has replied
    turn_idle_minutes: float = 0.0               # no progress while nothing is running
    # every wait is re-checked by its agent: first after wait_first_recheck_hours (a wrong or
    # unexplained deferral is caught fast), then every max_wait_hours while it stands. These
    # re-checks do not count against daily_wait_budget.
    wait_first_recheck_hours: float = 2.0
    min_free_gb: float = 0.0           # worktree admission floor in GiB; 0 = off
    # Where untracked slot files are archived before a slot is freed. None = <state_dir>/slot-archive
    # (legacy). archive_require_mount: the archive must live on that mounted volume and not on the
    # state_dir device, else the slot is held (no fallback, nothing deleted).
    archive_root: Path | None = None
    archive_require_mount: Path | None = None
    # a held slot of a finished attempt is freed (its uncommitted work saved on a never-pushed ref)
    # when the task is closed or no longer the agent's, or after this many hours without a newer
    # attempt on the task; 0 = only the first two reasons
    dead_slot_hours: float = 24.0
    workspace_wait_release_minutes: float = 0.0  # 0 disables durable WAIT suspension
    workspace_readiness_v1: bool = False  # signed private observations, existing owner tick only
    ignored_cleanup_idle_hours: float = 24.0     # idle = since the slot became free (slots.updated_at)
    ignored_cleanup_interval_minutes: float = 30.0
    checkpoint_gc_grace_hours: float = 6.0       # since the attempt ended / the generation was replaced
    checkpoint_budget_gb: float = 4.0            # total size of all WAIT snapshots; over it = warning + gauge, never a deletion
    # Directory names a WAIT snapshot leaves out (when nothing under them is tracked): build caches.
    checkpoint_exclude_names: tuple = (".gocache", "node_modules", "target", ".venv", "__pycache__", "var")
    gmail_watch_v1: bool = False       # `WAIT gmail:<id>` on an operator-registered read-only Gmail observation (docs/gmail-watch.md)
    gmail_watch_reader: tuple = ()     # fixed argv of the read-only wrapper (JSON on stdin/stdout); never a shell string
    gmail_watch_interval_seconds: float = 120.0
    gmail_watch_timeout_seconds: float = 60.0
    max_wait_hours: float = 6.0
    # Which comments by other agents end a pipeline/MR/time/decision/card/merge wait early. "all":
    # every foreign comment. "addressed": only an @-mention of the waiting agent, a person's comment,
    # the addressee (or an explicit answer) of a decision wait, or an author listed in
    # comment_wake_always_from (unless the comment opens with an FYI marker, which asks nothing);
    # the rest is read when the wait ends for its own reason (the awaited card closing, the MR
    # merging or closing, the pipeline finishing, the deadline).
    comment_wake: str = "all"
    comment_wake_always_from: list[str] = field(default_factory=list)
    # A specific agent may return a live blocking ask to its owner without answering it.
    human_gate_return_author_id: str = ""
    human_gate_return_prefix: str = ""
    # What ends a decision wait that has a request card for its addressee. "any": every comment the
    # comment_wake mode lets through, so the addressee's progress notes on the waiting card wake it
    # (each one a full model turn). "answer": only an answer: the request card got a comment from
    # its addressee or a person or was closed, or a comment on the waiting card is a person's, an
    # @-mention of the waiting agent, an answer marker, quotes the request card id, or comes from
    # comment_wake_always_from. The rest stays in the thread, read at the next wake.
    decision_wake: str = "any"
    # A decision wait asked of the same agent from the same source task within this many hours of
    # the request's filing reuses that request (the question is added as a comment, a closed one
    # reopened) instead of filing another; a verbatim repeat of a question the agent already
    # answered is sent back. 0 = every new question files a new request.
    decision_reuse_hours: float = 24.0
    # The same question (case, whitespace, trailing punctuation and trailing references to the
    # asking task ignored) from the same asker and source to the same agent is attached to the
    # request it already has: no new card, no reopen, no repeat comment. A changed question is
    # asked on that request as before. False: only a byte-identical question is attached.
    decision_identical_no_reopen: bool = True
    time_wait_ignore_names: list[str] = field(default_factory=list)
    # The deploy inventory (JSON, see deploy_inventory.py): a card wait `until=deployed` on a card whose
    # merge requests are in a repository it lists without a live-commit source (`type: none`) is told
    # once that Mesh will never record the deploy. None = no check.
    deploy_inventory: Path | None = None
    abort_backoff_minutes: int = 15
    gitlab_url: str = ""
    gitlab_token: str = field(default="", repr=False)
    github_orgs: tuple = ()                 # `org` or `org/repo` prefixes whose mr:/merge:/pipeline: targets are on GitHub
    github_token: str = field(default="", repr=False)
    github_api_url: str = "https://api.github.com"
    # Agent Chat (protocol v1): off unless `[chat] enabled = true`. Interactive sessions only.
    announce_controllers: bool = False      # lead every configured agent in Mesh (agent_controllers), chat or not
    chat_enabled: bool = False
    chat_agents: tuple = ()                 # runner agent names whose chats this runner serves
    chat_credential: str = field(default="", repr=False)   # runner credential for the Agent Chat protocol
    chat_max_per_agent: int = 3             # max_chat_sessions per agent
    chat_host_cap: int = 6                  # live sessions on this host, chats and cards together
    chat_idle_minutes: float = 10.0
    chat_workspace: str = "none"            # none | read | write (a slot of the card pool) | lane (the lane's own tools)
    # Mesh MCP of a chat session: stdio command (binary + args) run with the chat's session token
    # (MESH_CHAT_TOKEN_FILE), never the agent key; empty = the session gets no Mesh MCP from the runner
    chat_mcp_command: tuple = ()
    chat_mcp_url: str = ""                  # MESH_API_URL for it; empty = [runner] mesh_url
    chat_agy_guard_sha256: str = ""          # optional pin of the sole PreToolUse guard in config/hooks.json
    # side services run as their own processes (`mesh-runner service <name>`), supervised by `run`; empty =
    # every service is a thread of the runner, as before (top-level key, see service_process.py)
    service_processes: tuple = ()
    named_result_wait_prompts: bool = False  # enable after API and MCP support result waits
    shared_result_waits: bool = False        # separate opt-in receiver protocol; never v12 fallback
    shared_result_wait_prompts: bool = False # additionally requires negotiated API capability
    shared_result_native_readback: bool = False  # separate consent and live-checkout capability
    shared_result_native_readback_prompts: bool = False  # expose only after separate negotiation
    mesh_effects: bool = True          # runtime state, schedules, edges, decision requests
    decision_request_metadata_only_recipients: list[str] = field(default_factory=list)  # resolved agent UUIDs; new requests only
    # lanes whose questions from other lanes of this runner are answered without a request card
    # (answer_desk.py); ["*"] = every lane, [] = off
    cardless_question_lanes: list[str] = field(default_factory=list)
    # labels that, like no-runner, rescue-exhausted and park:*, keep a card from an automatic
    # continuation (starvation or queue wake): the deployment's human-hold label(s)
    hold_labels: tuple = ("awaiting-owner",)
    session_reports: bool = True      # spend of every turn reported to Mesh (agents/me/sessions/report)
    # Idempotency-Key on the runner's own writes (comments, spend report) and the same key on a repeat
    # after a lost answer; false = no key and no repeat of a write (rollback without a release)
    idempotency_keys: bool = True
    # time, turns and cost on the task when an attempt completes; false = no such line (a board that
    # people outside the team read: the line names the harness, the session and the token counts)
    completion_comment: bool = True
    review_starts_per_tick: int = 1    # a backlog of old review tasks must not crowd out work
    # a review card the agent itself just worked on is not fed back to it for this long, unless
    # something it has not seen happens (a comment, its MR or pipeline changed, its wait is over);
    # then it is fed once to route it on, never to accept it (0 = at once)
    review_own_hold_hours: float = 1.0
    # a review feed the start gate keeps refusing (no reviewer can take it) for this long gets one
    # notice on the card and is not retried until someone writes on it (0 = retry forever)
    review_gate_hold_minutes: float = 30.0
    review_unstartable_retry_minutes: float = 60.0   # a review no reviewer could start is tried again this soon, if the card changed
    review_refeed_hours: float = 4.0   # an already reviewed card without news is fed again after this
    review_gate_hold_pattern: str = r"qa_(refused|no_selection)"   # gate reasons that mean "no reviewer can take it"
    # a review verdict on the task (by anyone, the author included: it may run the reviewer
    # itself) also feeds the author's own work back to it; groups `verdict` and optional `sha`
    review_verdict_pattern: str = DEFAULT_VERDICT_PATTERN
    review_own_verdict_pattern: str = DEFAULT_OWN_VERDICT_PATTERN   # the same, in the agent's own comment
    # a merge request label starting with this records a review verdict. A wait on the task's own
    # open MR with a green or manual head and no such label is sent back: nobody will merge it
    # ('' = off)
    review_label_prefix: str = "verified-by:"
    project_leads: dict[str, str] = field(default_factory=dict)   # project id -> lead (name or agent id)
    # Loop guard: a task is handed up (banner LOOP) after this many consecutive turns without
    # progress. A turn has no progress when it is a NEXT that left the worktree as it was and wrote
    # nothing new, a WAIT the runner sent back and the agent declared again, a wait the agent
    # already declared in the current window (alternating between two waits), or the same WAIT
    # declared again in a turn the agent started with its own NEXT. An accepted standing wait
    # re-declared after a wake (a runner re-check included) leaves the streak as it is. A change in
    # the worktree or the card status, a met wake, a wait not yet seen in the window, or a comment
    # of the agent's own that is news (40+ characters once numbers, times and ids are removed, and
    # not seen in the window) resets it. 0 = off.
    loop_streak_limit: int = 6
    # The per-task, per-UTC-day turn counters below stop a task by count, whether or not it
    # progresses (a release QA card with 12 waits stopped at 8). With loop_streak_limit on they are a
    # backstop only: a rollback path and a bound against a loop the streak cannot see (an agent that
    # alternates between two waits, or writes a different comment each turn). Set them high
    # (e.g. 100000) to leave the streak as the only loop guard. (loop_streak_limit itself is no longer
    # a [runner] option: RETIRED_RUNNER_OPTIONS.)
    daily_next_budget: int = 6
    daily_wait_budget: int = 8
    # waits declared right after the previous wait was met (CI finished, a card closed, the
    # answer came): normal progress, bounded only against an endless CI retry loop
    daily_step_budget: int = 24
    memory_hold_free_pct: float = 0.0       # host memory gate; 0 = off
    memory_release_free_pct: float = 0.0
    memory_hold_swap_mb: float = 0.0
    memory_release_swap_mb: float = 0.0
    # host load gate: no new or resumed sessions while the 5-minute load average per CPU is over
    # this (0 = off); released below load_release_per_cpu (0 = three quarters of the hold value)
    load_hold_per_cpu: float = 4.0
    load_release_per_cpu: float = 0.0
    # a memory or load hold lifts only after its release condition held this long (0 = at once) ...
    host_release_settle_seconds: float = 120.0
    # ... and then, for host_ramp_seconds, the host starts at most one session per interval (0 = no ramp)
    host_ramp_seconds: float = 300.0
    host_ramp_start_interval_seconds: float = 20.0
    tmux_binary: str = "tmux"               # standing chat sessions and interactive turns
    # strict existing-session readonly_metadata receiver (meta_delivery.Settings); None = off
    session_metadata: object = field(default=None, repr=False)
    # $/MTok list tariffs by model (pricing.py): the spend report prices a turn whose harness gave no
    # cost; a model without a tariff stays unknown. ``[prices]`` adds or replaces tariffs.
    prices: dict = field(default_factory=lambda: _pricing.parse_config(None), repr=False)
    # ``[spend_report] turn_fields``: the spend report also carries the turn's id, times, provider,
    # account, billing mode and cache split (turn_usage.py). Off by default: a Mesh that does not know
    # the fields refuses the report (a cache name in ``unknown``), and with it the turn's tokens and cost.
    spend_report_turn_fields: bool = False
    tokenledger: TokenLedger | None = None
    # ``[spend_report.account_refs]``: {absolute login directory: account_ref} for a login directory
    # whose name is not its account (the harness's default directory, a hidden directory)
    account_refs: dict = field(default_factory=dict)
    # how turns run: "interactive" (the harness's interactive program in tmux, fed by a driver)
    # or "headless" (claude -p / codex exec, one process per turn); both draw on the same
    # subscription windows
    launch_mode: str = "interactive"
    interactive_idle_minutes: float = 60.0  # a warm session idle this long is closed
    interactive_max_sessions: int = 20      # live interactive sessions on this host, all agents
    interactive_fast_reserve_sessions: int = 0
    interactive_close_on_wait_kinds: tuple[str, ...] = DEFAULT_CLOSE_ON_WAIT_KINDS
    interactive_evict_free_pct: float = 0.0
    interactive_evict_swap_mb: float = 0.0
    work_class_rules: tuple[work_slots.Rule, ...] = work_slots.DEFAULT_RULES
    fast_reserve_slots: int = 0
    long_max_slots: int = 0
    # an interactive turn's prompt waits this long while the session's background agents run
    # (Claude Code resumes the main thread itself when one finishes); 0 = paste at once
    background_wait_minutes: float = 45.0
    catalog: CatalogConfig = field(default_factory=CatalogConfig)
    api: object = None                  # api_mode.ApiConfig: [api] spend pools and key carriers
    mesh_basic_auth: str = field(default="", repr=False)   # "user:pass" for a Mesh behind HTTP basic auth
    # Mesh extension: the service endpoint (/healthz, /mesh/install, /mesh/events) and the extension
    # actor token that replaces basic auth + agent key. Off unless `[extension]` says so.
    extension_enabled: bool = False
    extension_host: str = "127.0.0.1"
    extension_port: int = 8787
    extension_workspace_id: str = ""            # the one workspace whose install is accepted
    extension_secret: str = field(default="", repr=False)   # pre-shared install secret (file or env)
    extension_trust_first_install: bool = False
    extension_allow_rekey: bool = False
    extension_tolerance_seconds: int = 300
    extension_token: object = field(default=None, repr=False)   # ExtensionToken: file or env name, never a value
    extension_rotate_days: float = 0.0          # self-rotate the token this often; 0 = never
    config_path: str = ""                       # the file this config was read from (the source of an operator reconfigure)
    # Not options (always so): a task that hits START CAP, TURN CAP, LOOP or COMPACTION CAP goes back to
    # todo with the same assignee (or to a free peer of its pool) and restarts on new input, never on a
    # clock (RUNNER GAVE UP is not a cap and always goes to the lead); a capped task of an agent with no
    # lead restarts in the first tick of the next UTC day (a start, so daily_start_cap bounds the loop);
    # a question to a person that no hard rule (asks.py) matches is put to the project lead as an agent
    # decision request instead of raising a human gate.
    # A `WAIT decision:@x` whose addressee cannot answer (not run by this runner, paused, not resolvable,
    # a configured test or service user) goes to the project lead instead of waiting for ever.
    unanswerable_ask_to_lead: bool = True
    # argv (no shell) that reads a question on stdin: exit 10 = the account registry already answers it
    # (a login ask about a live session), stdout = the reason shown to the lane; anything else lets the
    # question through. Runs on the final text of every lane, Codex included. () = off.
    login_ask_check: tuple = ()
    # Mesh agent names, in order, that grant repository access and create host clones. A durable access
    # refusal (undeclared_repo, no_membership, missing_approved_clone) opens its handoff comment with
    # `@<first that is not the refused lane itself>`, so that agent's runner files a request card
    # (docs/repository-access.md). () = no addressee: the plain `next_actor=operator` comment.
    repo_access_contacts: tuple = ()
    hard_ask_patterns: tuple = asks.DEFAULT_HARD_PATTERNS     # keyword fragments of a hard question
    hard_ask_labels: tuple = asks.DEFAULT_HARD_LABELS         # task labels that make a question hard
    # `⏳ WAIT merge:<group>/<project>!<iid> after=<sha>`: the runner runs this argv (no shell) with the
    # lane's session environment until the merge request is merged or something needs the agent.
    # Placeholders: {target} {project} {iid} {sha}. Empty = merge waits are rejected.
    merge_command: tuple = ()
    merge_command_cwd: Path | None = None
    native_result_adoption: dict | None = field(default=None, repr=False)
    # Receipt/CAS metadata, not semantic config: byte-only changes and the
    # explicitly admitted repo delta must not become repo-admission drift.
    native_config_preimage: str = field(default="", compare=False, repr=False)
    native_config_unrelated: str = field(default="", compare=False, repr=False)
    native_result_dir: Path | None = None  # opt-in; private enrolled outbox
    native_result_channels_dir: Path | None = None  # authenticated observer channels
    reviewer_select_command: tuple = ()      # router adapter for `reviewer-merge`: JSON {lane, reason, username}
    merge_timeout_minutes: float = 15.0
    merge_rerun_minutes: float = 5.0
    merge_queue_hours: float = 24.0
    source: Path | None = field(default=None, compare=False, repr=False)   # file this was loaded from
    runtime_identity: runtime_identity.RuntimeIdentity | None = None
    workspace_pool_root: Path | None = None
    artifact_peer_admission: artifact_peer.Settings | None = None
    isolated_operation: isolated_operation_ipc.Settings | None = None
    lane_write_boundary: lane_write_policy.BoundarySettings | None = None
    headless_route_pins: dict[str, dict[str, dict[str, str]]] = field(
        default_factory=dict, init=False, compare=False, repr=False)   # from the guarded singleton handoff
    guarded_limit_router: VerifiedAdapter | None = field(
        default=None, init=False, compare=False, repr=False)   # from the guarded singleton handoff
    guarded_reload: GuardedConfig | None = field(
        default=None, init=False, compare=False, repr=False)   # from the guarded singleton handoff
    bob_checkout_scope: Path | None = None
    bob_checkout_scope_pool: str = ""

    @property
    def pool_root(self) -> Path:
        return _explicit_absolute_path(self.workspace_pool_root, "workspace_pool_root") or self.state_dir / "worktrees"

    @property
    def pool_owners(self) -> dict[str, bool]:
        """Configured lanes and whether each has worktree repositories."""
        return {agent.name: bool(agent.repos) for agent in self.agents}


LAUNCH_MODES = ("interactive", "headless")


def _probe_version(value, name: str) -> int:
    if type(value) is not int or value not in (1, 2):
        raise ValueError(f"agent {name}: launch_probe_version must be 1 or 2")
    return value


def _flag(value, key: str, name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"agent {name}: {key} must be true or false")
    return value


def _api_profile(value, name: str) -> str:
    from .api_mode import _PROFILE
    if value in (None, ""):
        return ""
    if not isinstance(value, str) or not _PROFILE.fullmatch(value):
        raise ConfigError(f"agent {name}: api_primary_profile must be an '<account>/api' profile ref")
    return value


def _str_list(value, key: str, name: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(v, str) or not v.strip() for v in value):
        raise ConfigError(f"agent {name}: {key} must be a list of names")
    return [v.strip() for v in value]


def _agent_argv(value, key: str, name: str) -> None:
    if (not isinstance(value, list) or any(not isinstance(arg, str) or "\0" in arg for arg in value)
            or (key == "env_command" and value and not value[0].strip())):
        raise ConfigError(f"agent {name}: {key} must be an argument list")


def _argv_list(value, key: str, name: str) -> list[list[str]]:
    """A list of commands, each a non-empty list of strings."""
    if not isinstance(value, list) or any(
            not isinstance(c, list) or not c or any(not isinstance(x, str) or not x for x in c) for c in value):
        raise ConfigError(f"agent {name}: {key} must be a list of commands (lists of strings)")
    return [list(c) for c in value]


def _mcp_allow(value, key: str, name) -> list[str]:
    """Exact MCP server names of the lane's ``.mcp.json`` (no pattern): letters, digits, ``_.-``."""
    try:
        return adapters_registry.validate_mcp_allow(value, key, name)
    except ValueError as exc:
        raise ConfigError(str(exc)) from None


def _qo_argv(value, name: str, key: str = "queue_order_command") -> list[str]:
    if value in (None, []):
        return []
    if not isinstance(value, list) or not all(isinstance(x, str) and x for x in value):
        raise ValueError(f"agent {name}: {key} must be a list of non-empty strings")
    return list(value)


def _qo_seconds(value, key: str, name: str, zero: bool = False) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
            or value < 0 or (value == 0 and not zero)):
        raise ValueError(f"agent {name}: {key} must be a positive number")
    return float(value)


def _launch_mode(value, where: str, allow_empty: bool = False) -> str:
    v = str(value or "").strip()
    if (allow_empty and not v) or v in LAUNCH_MODES:
        return v
    raise ConfigError(f"{where}: launch_mode must be one of {', '.join(LAUNCH_MODES)}")


def _decision_wake(value, where: str, allow_empty: bool = False) -> str:
    # only an absent value inherits; any other non-string or unknown string is a config error
    if allow_empty and (value is None or (isinstance(value, str) and not value.strip())):
        return ""
    v = value.strip() if isinstance(value, str) else None
    if v in ("any", "answer"):
        return v
    raise ConfigError(f'{where}: decision_wake must be "any" or "answer"')


def _string_list(value, name: str, default: tuple) -> tuple:
    if value is None:
        return default
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ConfigError(f"{name} must be a list of strings")
    return tuple(value)


def _repo_access_contacts(value) -> tuple:
    names = _string_list(value, "repo_access_contacts", ())
    for name in names:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", name):
            raise ConfigError(f"repo_access_contacts: {name!r} must be a bare Mesh agent name (no @)")
    return names


def _github_hosted(section: dict) -> tuple:
    """`[github] orgs` (whole orgs, or `org/repo`) plus `repos` (exactly `org/repo`, for an org that
    also lives on GitLab): the prefixes whose mr:/merge:/pipeline: targets are read from GitHub."""
    repos = _string_list(section.get("repos"), "[github] repos", ())
    for repo in repos:
        if not re.fullmatch(r"[^/\s]+/[^/\s]+", repo):
            raise ConfigError(f"[github] repos: {repo!r} must be org/repo")
    return tuple(_string_list(section.get("orgs"), "[github] orgs", ())) + repos


MERGE_PLACEHOLDERS = ("target", "project", "iid", "sha")


def _merge_command(value) -> tuple:
    if value is None:
        return ()
    if (not isinstance(value, list) or any(not isinstance(v, str) or not v for v in value)):
        raise ConfigError("merge_command must be a list of non-empty strings")
    for part in value:
        for name in re.findall(r"\{([^{}]*)\}", part):
            if name not in MERGE_PLACEHOLDERS:
                raise ConfigError(f"merge_command: unknown placeholder {{{name}}}; "
                                  f"use {', '.join('{' + n + '}' for n in MERGE_PLACEHOLDERS)}")
    return tuple(value)


def _reviewer_select_command(value) -> tuple:
    if value is None:
        return ()
    if not isinstance(value, list) or any(not isinstance(v, str) or not v for v in value):
        raise ConfigError("reviewer_select_command must be a list of non-empty strings")
    for part in value:
        for name in re.findall(r"\{([^{}]*)\}", part):
            if name not in ("project_id", "author"):
                raise ConfigError(f"reviewer_select_command: unknown placeholder {{{name}}}; use {{project_id}}, {{author}}")
    return tuple(value)


def _bool(value, name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{name} must be true or false, got {value!r}")
    return value


def _source_preparation_enabled(r) -> bool:
    if "source_preparation" in r:
        raise ConfigError("source_preparation records moved to the private operator channel")
    return _bool(r.get("source_preparation_enabled", False), "source_preparation_enabled")


def _loop_streak_limit(value) -> int:
    """Consecutive turns without progress before a task is handed up as a loop: an integer >= 0
    (0 = off)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"loop_streak_limit must be an integer, got {value!r}")
    if value < 0:
        raise ConfigError(f"loop_streak_limit must be >= 0, got {value!r}")
    return value


def _slot_count(value: int | None, name: str) -> int | None:
    if value is not None and (type(value) is not int or value < 0):
        raise ConfigError(f"{name} must be a nonnegative integer")
    return value


def _work_rules(rules: list | None, default=None):
    if rules is None:
        return default
    if not isinstance(rules, list):
        raise ConfigError("work_class_rules must be an array of tables")
    parsed = []
    for i, rule in enumerate(rules):
        where = f"work_class_rules[{i}]"
        if not isinstance(rule, dict) or set(rule) - {"work_class", "labels", "priority", "mode"}:
            raise ConfigError(f"{where}: expected work_class and selectors labels, priority, mode")
        if rule.get("work_class") not in work_slots.CLASSES:
            raise ConfigError(f"{where}: work_class must be fast, standard or long")
        labels = rule.get("labels", [])
        if "labels" in rule and (not isinstance(labels, list) or not labels or
                                 any(not isinstance(v, str) or not v.strip() or v != v.strip() for v in labels)):
            raise ConfigError(f"{where}: labels must be a nonempty array of labels")
        if "priority" in rule and rule["priority"] not in ("urgent", "high", "medium", "low", "none"):
            raise ConfigError(f"{where}: invalid priority")
        if "mode" in rule and rule["mode"] not in ("work", "review", "source-review"):
            raise ConfigError(f"{where}: invalid mode")
        parsed.append(work_slots.Rule(rule["work_class"], tuple(labels), rule.get("priority", ""),
                                      rule.get("mode", "")))
    return tuple(parsed)


def _positive(value, name: str, integer: bool = False):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number, got {value!r}")
    if not math.isfinite(value) or value <= 0 or (integer and int(value) != value):
        raise ConfigError(f"{name} must be a positive {'integer' if integer else 'number'}, got {value!r}")
    return int(value) if integer else float(value)


def _argv(value, name: str) -> tuple:
    """A fixed argv list (never a shell string); absent means not configured."""
    if value is None:
        return ()
    if not isinstance(value, list) or not value or not all(isinstance(v, str) and v for v in value):
        raise ConfigError(f"{name} must be a non-empty list of strings (an argv, not a shell string)")
    return tuple(value)


def _exclude_names(value) -> tuple:
    if value is None:
        return (".gocache", "node_modules", "target", ".venv", "__pycache__", "var")
    if not isinstance(value, list) or not all(isinstance(v, str) and v and "/" not in v and v not in (".", "..", ".git")
                                              for v in value):
        raise ConfigError("checkpoint_exclude_names must be a list of plain directory names")
    return tuple(value)


def _prices(section):
    try:
        return _pricing.parse_config(section)
    except _pricing.PriceError as e:
        raise ConfigError(str(e)) from None


def _spend_report(section) -> tuple[bool, dict]:
    """``[spend_report]``: (turn_fields, {absolute login directory: account_ref})."""
    from .auth import ACCOUNT_REF
    if section is None:
        return False, {}
    if not isinstance(section, dict):
        raise ConfigError("[spend_report] must be a table")
    unknown = set(section) - {"turn_fields", "account_refs"}
    if unknown:
        raise ConfigError(f"[spend_report] unknown keys: {', '.join(sorted(unknown))}")
    on = section.get("turn_fields", False)
    if not isinstance(on, bool):
        raise ConfigError(f"[spend_report] turn_fields must be true or false, got {on!r}")
    refs = section.get("account_refs", {})
    if not isinstance(refs, dict):
        raise ConfigError("[spend_report.account_refs] must be a table of login directory = account_ref")
    out = {}
    for directory, ref in refs.items():
        path = Path(str(directory)).expanduser()
        if not path.is_absolute():
            raise ConfigError(f"[spend_report.account_refs] {directory!r}: the login directory must be absolute")
        if not isinstance(ref, str) or not ACCOUNT_REF.fullmatch(ref):
            raise ConfigError(f"[spend_report.account_refs] {directory!r}: the account must look like "
                              f"<harness>/<account> (no email, no spaces)")
        out[str(path)] = ref
    return on, out


def _session_metadata(section):
    from .meta_delivery import parse_settings
    try:
        return parse_settings(section or {}, read_secret)
    except ValueError as e:
        raise ConfigError(str(e)) from None


def _chat_agy_guard_sha256(value) -> str:
    if value is None:
        return ""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ConfigError("[chat] agy_guard_sha256 must be a lowercase SHA-256 digest")
    return value


def _chat_workspace(value) -> str:
    if value not in ("none", "read", "write", "lane"):
        raise ConfigError('[chat] chat_workspace must be "none", "read", "write" or "lane"')
    return value


def _gitlab_username(value, agent: str) -> str | None:
    """``gitlab_username`` of an agent: absent = None (the name lower-cased), a string as given."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ConfigError(f"agent {agent}: gitlab_username must be a string")
    return value.strip()


SERVICE_NAMES = ("chat", "gmail")


def _service_processes(raw: dict) -> tuple:
    """Top-level ``service_processes``: which side services run as processes of their own. It sits above
    ``[runner]`` because it chooses how the whole runner is laid out, not how the task loop behaves; written
    inside ``[runner]`` it would be silently ignored, so it is refused there."""
    if "service_processes" in (raw.get("runner") or {}):
        raise ConfigError("service_processes is a top-level key: put it above [runner]")
    value = raw.get("service_processes", [])
    if (not isinstance(value, list) or any(v not in SERVICE_NAMES for v in value)
            or len(set(value)) != len(value)):
        raise ConfigError(f"service_processes must be a list of distinct names from {list(SERVICE_NAMES)}")
    return tuple(value)


def check_service_processes(cfg: "RunnerConfig") -> None:
    """A service listed as a process must be one that is on and that can run apart from the task loop."""
    names = cfg.service_processes
    if "chat" in names:
        if not cfg.chat_enabled:
            raise ConfigError('service_processes: "chat" needs [chat] enabled = true')
        if cfg.chat_workspace == "write":
            # a write chat leases slots of the card worktree pools; the lock that serialises the pool's git
            # operations and slot rows (workspace.base_lock) is per process, so a chat process would race the
            # task loop for the same slots
            raise ConfigError('service_processes: "chat" with [chat] chat_workspace = "write" is not supported: '
                              'worktree slot leases are serialised only inside one process. Use "none" or "read", '
                              'or leave chat out of service_processes')
    if "gmail" in names and not (cfg.gmail_watch_v1 and cfg.gmail_watch_reader):
        raise ConfigError('service_processes: "gmail" needs [runner] gmail_watch_v1 = true and gmail_watch_reader')


def _repo_spec(x: dict, where: str, project: tuple = ()) -> RepoSpec:
    if (not isinstance(x, dict) or not isinstance(x.get("name"), str)
            or x["name"].strip() in {"", ".", ".."} or "/" in x["name"] or "\0" in x["name"]
            or not isinstance(x.get("base"), str) or not x["base"].strip()):
        raise ConfigError(f"{where}: each repository needs a name without '/' and a base")
    max_slots = x.get("max_slots", 4)
    if type(max_slots) is not int or max_slots < 0:
        raise ConfigError(f"{where}: max_slots must be a nonnegative integer")
    for key in ("remote", "branch"):
        if key in x and (not isinstance(x[key], str) or not x[key].strip()):
            raise ConfigError(f"{where}: {key} must be a nonempty string")
    overrides = x.get("fetch_url_overrides", {})
    if not isinstance(overrides, dict) or any(not isinstance(k, str) or not isinstance(v, str)
                                              for k, v in overrides.items()):
        raise ConfigError("fetch_url_overrides must be a table of URL strings")
    return RepoSpec(name=x["name"], base=_path(x["base"]), remote=x.get("remote", "origin"),
                    branch=x.get("branch", "main"), max_slots=max_slots,
                    fetch_url_overrides=tuple(overrides.items()), project=project,
                    pool_alias_of=x.get("pool_alias_of", "") if project else "")


def _host_repositories(raw) -> list:
    """``[[repositories]]``: the host clone inventory. Every entry states its canonical project
    explicitly (``provider``, ``host``, ``project_path``). Only explicit pool aliases share a project."""
    from .repo_access import identity
    if raw is None:
        return []
    if not isinstance(raw, list) or any(not isinstance(x, dict) for x in raw):
        raise ConfigError("[[repositories]] must be an array of tables")
    out, names, projects = [], set(), set()
    for x in raw:
        if not isinstance(x.get("name"), str) or not x["name"].strip() or "/" in x["name"] or not x.get("base"):
            raise ConfigError("[[repositories]]: every entry needs a name without '/' and a base")
        try:
            ident = identity(x.get("provider", "gitlab"), x.get("host"), x.get("project_path"))
        except ValueError as e:
            raise ConfigError(f"[[repositories]] {x.get('name')!r}: {e}") from None
        spec = _repo_spec(x, "[[repositories]]", ident)
        if "pool_alias_of" in x and (not isinstance(spec.pool_alias_of, str) or not spec.pool_alias_of.strip()):
            raise ConfigError("[[repositories]]: pool_alias_of must name a primary repository")
        if spec.name in names or (not spec.pool_alias_of and ident in projects):
            raise ConfigError(f"[[repositories]]: duplicate name or project for {spec.name!r}")
        names.add(spec.name)
        if not spec.pool_alias_of:
            projects.add(ident)
        out.append(spec)
    by_name = {spec.name: spec for spec in out}
    for spec in out:
        if not spec.pool_alias_of:
            continue
        primary = by_name.get(spec.pool_alias_of)
        if (primary is None or primary.pool_alias_of or primary.project != spec.project
                or primary.name == spec.name):
            raise ConfigError("[[repositories]]: pool_alias_of must name a primary of the same project")
        if any(other.name != spec.name and other.base.resolve() == spec.base.resolve() for other in out):
            raise ConfigError("[[repositories]]: pool aliases require distinct base clones")
    return out


def _local_canon_repositories(raw) -> list:
    from .local_canon import registry
    try:
        return registry(raw)
    except (ValueError, TypeError, KeyError) as exc:
        raise ConfigError(f"[[local_canon_repositories]]: {exc}") from None


def _bool_option(value, key: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"[runner] {key} must be true or false, got {value!r}")
    return value


def bind_lane_write_policy(cfg: RunnerConfig, lane: str) -> lane_write_policy.LaneWritePolicy | None:
    boundary = cfg.lane_write_boundary
    if boundary is None:
        return None
    return boundary.bind(Path(__file__).resolve().parents[2], Path(cfg.config_path),
                         cfg.state_dir, cfg.pool_root, pool_owners=cfg.pool_owners, lane=lane)


def load(path: str | Path, *, source_raw: bytes | None = None) -> RunnerConfig:
    from .native_result_config import sha, unrelated
    from .gate_owner import admission_pin
    if source_raw is None:
        source_raw = Path(path).read_bytes()
    raw = tomllib.loads(source_raw.decode())
    native_pin = raw.get("native_result_adoption")
    if native_pin is not None:
        if (not isinstance(native_pin, dict) or set(native_pin) != {"policy", "policy_sha256", "revocations"}
                or any(not isinstance(native_pin[k], str) for k in native_pin)
                or not re.fullmatch(r"[0-9a-f]{64}", native_pin["policy_sha256"])
                or any(not Path(native_pin[k]).is_absolute() for k in ("policy", "revocations"))):
            raise ConfigError("invalid [native_result_adoption] policy pin")
    r = raw.get("runner") or {}
    fast_reserve = _slot_count(r.get("fast_reserve_slots", 0), "fast_reserve_slots")
    host_reserve = _slot_count(r.get("interactive_fast_reserve_sessions", 0), "interactive_fast_reserve_sessions")
    host_cap = int(r.get("interactive_max_sessions", 20))
    if host_reserve and host_reserve >= host_cap:
        raise ConfigError("interactive_fast_reserve_sessions must be less than interactive_max_sessions")
    try:
        identity_pin = runtime_identity.parse(r.get("runtime_identity"))
        runtime_identity.check(identity_pin, os.environ)
        lane_boundary = lane_write_policy.parse_settings(r.get("lane_write_boundary"))
    except ValueError as exc:
        raise ConfigError(str(exc)) from None
    _warn_retired(r)
    import math
    close_on_wait = r.get("interactive_close_on_wait_kinds", list(DEFAULT_CLOSE_ON_WAIT_KINDS))
    if not isinstance(close_on_wait, list) or not all(isinstance(kind, str) and kind.strip() for kind in close_on_wait):
        raise ConfigError("interactive_close_on_wait_kinds must be an array of nonempty strings")
    evict_free = r.get("interactive_evict_free_pct", 0.0)
    if type(evict_free) not in (int, float) or not 0 <= evict_free <= 100:
        raise ConfigError("interactive_evict_free_pct must be between 0 and 100")
    evict_swap = r.get("interactive_evict_swap_mb", 0.0)
    if type(evict_swap) not in (int, float) or not 0 <= evict_swap < math.inf:
        raise ConfigError("interactive_evict_swap_mb must be finite and nonnegative")
    floor = float(r.get("min_free_gb", 0.0))
    if not math.isfinite(floor) or floor < 0:
        raise ConfigError("min_free_gb must be finite and nonnegative")
    if r.get("archive_require_mount") and not r.get("archive_root"):
        raise ConfigError("archive_require_mount needs archive_root")
    if not r.get("mesh_url"):
        raise ConfigError("[runner] mesh_url is required")
    recipients = r.get("decision_request_metadata_only_recipients", [])
    if (not isinstance(recipients, list) or any(not isinstance(v, str) or not re.fullmatch(
            r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", v) for v in recipients)):
        raise ConfigError("decision_request_metadata_only_recipients must be a list of canonical agent UUIDs")
    cardless = r.get("cardless_question_lanes", [])
    if not isinstance(cardless, list) or any(not isinstance(v, str) or not v.strip() for v in cardless):
        raise ConfigError('cardless_question_lanes must be a list of lane names (or ["*"])')
    hold = r.get("hold_labels", ["awaiting-owner"])
    if not isinstance(hold, list) or any(not isinstance(v, str) or not v.strip() or v != v.strip() for v in hold):
        raise ConfigError("hold_labels must be a list of label names")
    comment_wake = r.get("comment_wake", "all")
    if comment_wake not in ("all", "addressed"):
        raise ConfigError('comment_wake must be "all" or "addressed"')
    always_from = r.get("comment_wake_always_from", [])
    if not isinstance(always_from, list) or any(not isinstance(v, str) or not v.strip() for v in always_from):
        raise ConfigError("comment_wake_always_from must be a list of author names")
    return_author, return_prefix = _human_gate_return(r.get("human_gate_return"))
    gl = raw.get("gitlab") or {}
    chat = raw.get("chat") or {}
    ext = raw.get("extension") or {}
    ext_token = None
    if ext.get("token_file") or ext.get("token_env"):
        if r.get("basic_auth_file"):
            raise ConfigError("[extension] token replaces basic auth: set only one of them")
        from .extension_service import ExtensionToken
        ext_token = ExtensionToken(_path(ext.get("token_file")), str(ext.get("token_env") or ""))
        if ext_token.file:
            mode = ext_token.file.stat().st_mode & 0o077
            if mode:
                raise ConfigError(f"extension token: {ext_token.file} is readable by group/others; chmod 600")
    for retired_section in ("tgpeek_editor", "tgpeek_editor_control"):
        if retired_section in raw:
            log.warning("[%s] has been retired and is ignored", retired_section)
    ext_ws = str(ext.get("workspace_id") or "")
    if ext.get("enabled", False) is True and not re.fullmatch(
            r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", ext_ws):
        raise ConfigError("[extension] workspace_id (the workspace UUID this runner serves) is required")
    ext_secret = ""
    if ext.get("enabled", False) is True:
        if ext.get("signing_secret_file") or ext.get("signing_secret_env"):
            ext_secret = read_secret(ext.get("signing_secret_file"), ext.get("signing_secret_env"),
                                     "extension signing secret")
        elif ext.get("trust_first_install", False) is not True:
            raise ConfigError("[extension] needs signing_secret_file/signing_secret_env "
                              "(or trust_first_install = true on a private link)")
    agents = []
    for a in raw.get("agents") or []:
        writer_lock = _writer_lock(a.get("writer_lock"))
        harness = a.get("harness", "claude")
        if harness not in HARNESSES:
            raise ConfigError(f"agent {a.get('name')}: harness must be one of {', '.join(HARNESSES)}")
        acp = None
        if adapters_registry.is_container(harness) or "acp" in a:
            try:
                acp = adapters_registry.validate_harness_config(
                    harness, a, runner_raw=r, config_dir=Path(path).absolute().parent
                ).get("acp")
            except ValueError as exc:
                raise ConfigError(str(exc)) from exc
        for name in ("args", "env_command"):
            _agent_argv(a.get(name, []), name, a["name"])
        for alt, spec in (a.get("alt") or {}).items():
            if not isinstance(spec, dict):
                raise ConfigError("alternate harness configuration must be a table")
            _agent_argv(spec.get("args", []), f"alt.{alt}.args", a["name"])
            if alt not in HARNESSES:
                raise ConfigError(f"agent {a.get('name')}: alt harness must be one of {', '.join(HARNESSES)}")
            if not adapters_registry.allows_alt(alt):
                try:
                    adapters_registry.validate_alt_config(alt, spec, agent_raw=a)
                except ValueError as exc:
                    raise ConfigError(str(exc)) from exc
            if isinstance(spec, dict) and "admission_commands" in spec:
                _argv_list(spec["admission_commands"], f"alt.{alt}.admission_commands", a.get("name"))
            try:
                adapters_registry.validate_alt_config(alt, spec, agent_raw=a)
            except ValueError as exc:
                raise ConfigError(str(exc)) from exc
        try:
            harness_fields = (
                adapters_registry.validate_harness_config(
                    harness, a, runner_raw=r, config_dir=Path(path).absolute().parent
                )
                if not adapters_registry.is_container(harness) else {}
            )
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc
        repos = [_repo_spec(x, f"agent {a['name']} repos") for x in a.get("repos") or []]
        if len({repo.name for repo in repos}) != len(repos):
            raise ConfigError(f"agent {a['name']}: repository names must be unique")
        ident = a.get("identity")
        if "project_ids" in a:
            # removed lane option: Mesh membership decides which projects a lane serves
            log.warning("agent %s: project_ids is no longer read and is ignored; Mesh project membership "
                        "decides which cards this lane serves", a.get("name"))
        try:
            owner_pin = admission_pin(a.get("gate_owner_admission"))
        except ValueError as exc:
            raise ConfigError(f"agent {a['name']}: {exc}") from exc
        if owner_pin and a.get("human_gate_flag_holds", True) is not False:
            raise ConfigError(f"agent {a['name']}: gate_owner_admission requires human_gate_flag_holds=false")
        quota_file = a.get("quota_observations_file")
        if quota_file is not None:
            quota_file = _path(quota_file) if isinstance(quota_file, str) else None
            if quota_file is None or not quota_file.is_absolute():
                raise ConfigError(f"agent {a['name']}: quota_observations_file requires an absolute path")
        lane_reserve = _slot_count(a.get("fast_reserve_slots"), "fast_reserve_slots")
        effective_reserve = fast_reserve if lane_reserve is None else lane_reserve
        max_parallel = int(a.get("max_parallel", 0))
        if max_parallel > 0 and effective_reserve >= max_parallel:
            raise ConfigError(f"agent {a['name']}: fast_reserve_slots must be less than max_parallel")
        agents.append(AgentConfig(
            name=a["name"],
            key=("" if ext_token is not None and not (a.get("key_file") or a.get("key_env"))
                 else read_secret(a.get("key_file"), a.get("key_env"), f"agent {a['name']} key")),
            harness=harness,
            profile_dir=_path(a["profile_dir"]),
            repos=repos,
            args=list(a.get("args") or []),
            codex_profile=a.get("codex_profile", ""),
            binary=a.get("binary", ""),
            acp=acp,
            writer_lock=writer_lock,
            max_parallel=max_parallel,
            work_class_rules=_work_rules(a.get("work_class_rules")),
            fast_reserve_slots=lane_reserve,
            long_max_slots=_slot_count(a.get("long_max_slots"), "long_max_slots"),
            workspace_wait_release_minutes=(float(a["workspace_wait_release_minutes"])
                if a.get("workspace_wait_release_minutes") is not None else None),
            env={**read_env_file(_path(a.get("env_file"))), **{k: str(v) for k, v in (a.get("env") or {}).items()}},
            inline_env={k: str(v) for k, v in (a.get("env") or {}).items()},
            env_command=list(a.get("env_command") or []),
            on_limit_command=list(a.get("on_limit_command") or []),
            on_auth_command=list(a.get("on_auth_command") or []),
            start_gate_command=list(a.get("start_gate_command") or []),
            quota_observations_file=quota_file,
            gate_owner_admission=owner_pin,
            start_gate_implementation_files=_gate_implementation_files(a.get("start_gate_implementation_files", [])),
            turn_end_command=list(a.get("turn_end_command") or []),
            launch_probe_command=list(a.get("launch_probe_command") or []),
            launch_probe_version=_probe_version(a.get("launch_probe_version", 1), a["name"]),
            admission_commands=_argv_list(a.get("admission_commands", []), "admission_commands", a["name"]),
            mcp_allow=harness_fields.get("mcp_allow", []),
            queue_order_command=_qo_argv(a.get("queue_order_command"), a["name"]),
            source_review_command=_qo_argv(a.get("source_review_command"), a["name"], "source_review_command"),
            source_review_timeout_seconds=_qo_seconds(a.get("source_review_timeout_seconds", 60), "source_review_timeout_seconds", a["name"]),
            manifest_review_enabled=_flag(a.get("manifest_review_enabled", False), "manifest_review_enabled", a["name"]),
            next_action_prep=_flag(a.get("next_action_prep", False), "next_action_prep", a["name"]),
            queue_order_timeout_seconds=_qo_seconds(a.get("queue_order_timeout_seconds", 3), "queue_order_timeout_seconds", a["name"]),
            queue_order_cache_seconds=_qo_seconds(a.get("queue_order_cache_seconds", 60), "queue_order_cache_seconds", a["name"], zero=True),
            chat=dict(a.get("chat") or {}),
            launch_mode=_launch_mode(a.get("launch_mode", ""), f"agent {a['name']}", allow_empty=True),
            api_optin=_flag(a.get("api_optin", False), "api_optin", a["name"]),
            neurohub_text_tasks=_flag(a.get("neurohub_text_tasks", False), "neurohub_text_tasks", a["name"]),
            neurohub_work_tasks=_flag(a.get("neurohub_work_tasks", False), "neurohub_work_tasks", a["name"]),
            api_primary_profile=_api_profile(a.get("api_primary_profile", ""), a["name"]),
            api_reserve_providers=_str_list(a.get("api_reserve_providers", []), "api_reserve_providers", a["name"]),
            decision_wake=_decision_wake(a.get("decision_wake", ""), f"agent {a['name']}", allow_empty=True),
            **dict(zip(("default_effort", "escalate_effort"),
                       effort_policy.fields(a.get("default_effort"), a.get("escalate_effort"),
                                            f"agent {a['name']}"))),
            alt={str(k): dict(v) for k, v in (a.get("alt") or {}).items()},
            task_route_harnesses=[str(h) for h in (a.get("task_route_harnesses") or [])],
            env_file=_path(a.get("env_file")),
            preamble_file=a.get("preamble_file", ""),
            paused=_flag(a.get("paused", False), "paused", a["name"]),
            lead=a.get("lead", ""),
            pool=str(a.get("pool", "")),
            review_prompt_file=a.get("review_prompt_file", ""),
            feed_review=bool(a.get("feed_review", True)),
            review_own_hold_hours=(float(a["review_own_hold_hours"]) if a.get("review_own_hold_hours") is not None
                                   else None),
            review_verdict_pattern=_pattern(a.get("review_verdict_pattern"), f"agent {a['name']}"),
            review_own_verdict_pattern=_pattern(a.get("review_own_verdict_pattern"), f"agent {a['name']}"),
            identity=tuple(ident) if ident else None,
            gitlab_username=_gitlab_username(a.get("gitlab_username"), a["name"]),
            policy=Policy(
                skip_labels=tuple(a.get("skip_labels", ("no-runner",))),
                skip_label_prefixes=tuple(a.get("skip_label_prefixes", ("park:",))),
                require_label=a.get("require_label", ""),
                human_gate=bool(a.get("human_gate_flag_holds", True)),
            ),
        ))
    names = [a.name for a in agents]
    if len(set(names)) != len(names):
        raise ConfigError("agent names must be unique")
    state_dir = _path(r.get("state_dir") or _default_state_dir())
    physical_state = state_dir.resolve() if lane_boundary is not None else None
    try:
        peer_admission = artifact_peer.parse_settings(
            r.get("artifact_peer_admission"),
            raw.get("agents", []),
            boundary=lane_boundary,
            state=physical_state,
        )
        isolated = isolated_operation_ipc.parse_settings(r.get("isolated_operation"), raw.get("agents", []),
                                                         lane_boundary, artifact=peer_admission, state=physical_state)
        if isolated is not None:
            lane_boundary = isolated.protect(lane_boundary)
    except ValueError as exc:
        raise ConfigError(str(exc)) from None
    spend_turn_fields, spend_account_refs = _spend_report(raw.get("spend_report"))
    scope_policy_file, scope_pool = _bob_checkout_scope(r.get("bob_checkout_scope"))
    cold_poll = _positive(r.get("cold_wait_poll_seconds", 300), "cold_wait_poll_seconds", integer=True)
    if not 60 <= cold_poll <= 900:
        raise ConfigError("cold_wait_poll_seconds must be between 60 and 900")
    hot_lead = r.get("time_wait_hot_lead_seconds", 60)
    if type(hot_lead) is not int or hot_lead < 0:
        raise ConfigError("time_wait_hot_lead_seconds must be a nonnegative integer")
    cfg = RunnerConfig(
        mesh_url=r["mesh_url"],
        runtime_identity=identity_pin,
        bob_checkout_scope=scope_policy_file,
        bob_checkout_scope_pool=scope_pool,
        state_dir=state_dir,
        workspace_pool_root=_explicit_absolute_path(r.get("workspace_pool_root"), "workspace_pool_root"),
        agents=agents,
        artifact_peer_admission=peer_admission,
        isolated_operation=isolated,
        lane_write_boundary=lane_boundary,
        host_repositories=_host_repositories(raw.get("repositories")),
        local_canon_repositories=_local_canon_repositories(raw.get("local_canon_repositories")),
        source_preparation_enabled=_source_preparation_enabled(r),
        alert_resolved_key_file=_alert_resolved_key_file(r.get("alert_resolved")),
        poll_seconds=int(r.get("poll_seconds", 20)),
        cold_wait_poll_seconds=cold_poll,
        time_wait_hot_lead_seconds=hot_lead,
        daily_start_cap=int(r.get("daily_start_cap", 0)),
        comment_wake=comment_wake,
        comment_wake_always_from=[v.strip() for v in always_from],
        human_gate_return_author_id=return_author,
        human_gate_return_prefix=return_prefix,
        max_compactions=int(r.get("max_compactions", 0)),
        agy_context_rotate_tokens=_agy_context_rotate_tokens(r.get("agy_context_rotate_tokens", 200_000)),
        context_rotate_tokens=_context_rotate_tokens(r.get("context_rotate_tokens", 200_000)),
        turn_first_output_minutes=_idle_hours(r.get("turn_first_output_minutes", 0.0), "turn_first_output_minutes"),
        turn_idle_minutes=_idle_hours(r.get("turn_idle_minutes", 0.0), "turn_idle_minutes"),
        min_free_gb=float(r.get("min_free_gb", 0.0)),
        archive_root=_path(r.get("archive_root")),
        archive_require_mount=_path(r.get("archive_require_mount")),
        workspace_wait_release_minutes=float(r.get("workspace_wait_release_minutes", 0.0)),
        gmail_watch_v1=r.get("gmail_watch_v1") is True,
        named_result_wait_prompts=_bool(r.get("named_result_wait_prompts", False), "named_result_wait_prompts"),
        shared_result_waits=_bool(r.get("shared_result_waits", False), "shared_result_waits"),
        shared_result_wait_prompts=_bool(r.get("shared_result_wait_prompts", False), "shared_result_wait_prompts"),
        shared_result_native_readback=_bool(r.get("shared_result_native_readback", False), "shared_result_native_readback"),
        shared_result_native_readback_prompts=_bool(r.get("shared_result_native_readback_prompts", False), "shared_result_native_readback_prompts"),
        checkout_fence=_bool(r.get("checkout_fence", True), "checkout_fence"),
        gmail_watch_reader=_argv(r.get("gmail_watch_reader"), "gmail_watch_reader"),
        time_wait_ignore_names=[str(n) for n in (r.get("time_wait_ignore_names") or [])],
        deploy_inventory=_path(r.get("deploy_inventory")),
        decision_request_metadata_only_recipients=list(recipients),
        cardless_question_lanes=[v.strip() for v in cardless],
        hold_labels=tuple(hold),
        review_own_hold_hours=float(r.get("review_own_hold_hours", 1.0)),
        review_verdict_pattern=_pattern(r.get("review_verdict_pattern", DEFAULT_VERDICT_PATTERN), "[runner]"),
        review_label_prefix=_label_prefix(r.get("review_label_prefix")),
        daily_next_budget=int(r.get("daily_next_budget", 6)),
        project_leads={str(k): str(v) for k, v in (raw.get("project_leads") or {}).items()},
        daily_wait_budget=int(r.get("daily_wait_budget", 8)),
        daily_step_budget=int(r.get("daily_step_budget", 24)),
        memory_hold_free_pct=float(r.get("memory_hold_free_pct", 0)),
        tmux_binary=str(r.get("tmux_binary", "tmux")),
        interactive_idle_minutes=float(r.get("interactive_idle_minutes", 60.0)),
        interactive_max_sessions=host_cap,
        interactive_fast_reserve_sessions=host_reserve,
        interactive_close_on_wait_kinds=tuple(close_on_wait),
        interactive_evict_free_pct=float(evict_free),
        interactive_evict_swap_mb=float(evict_swap),
        work_class_rules=_work_rules(r.get("work_class_rules"), work_slots.DEFAULT_RULES),
        fast_reserve_slots=fast_reserve,
        long_max_slots=_slot_count(r.get("long_max_slots", 0), "long_max_slots"),
        mesh_basic_auth=_basic_auth(r),
        catalog=_catalog(raw.get("catalog"), _path(r.get("state_dir") or _default_state_dir())),
        api=_api_mode.parse_config(raw.get("api"), _path(r.get("state_dir") or _default_state_dir()),
                                   _path((raw.get("catalog") or {}).get("manifest")), ConfigError),
        extension_enabled=ext.get("enabled", False) is True,
        extension_host=str(ext.get("host", "127.0.0.1")),
        extension_port=_positive(ext.get("port", 8787), "[extension] port", integer=True),
        extension_workspace_id=ext_ws,
        extension_secret=ext_secret,
        extension_trust_first_install=ext.get("trust_first_install", False) is True,
        extension_allow_rekey=ext.get("allow_rekey", False) is True,
        extension_tolerance_seconds=_positive(ext.get("tolerance_seconds", 300), "tolerance_seconds", integer=True),
        extension_token=ext_token,
        extension_rotate_days=float(ext.get("rotate_days", 0.0)),
        config_path=str(Path(path).resolve()),
        login_ask_check=tuple(_string_list(r.get("login_ask_check"), "login_ask_check", ())),
        repo_access_contacts=_repo_access_contacts(r.get("repo_access_contacts")),
        merge_command=_merge_command(r.get("merge_command")),
        merge_command_cwd=_path(r.get("merge_command_cwd")),
        native_result_adoption=native_pin,
        native_config_preimage=sha(source_raw),
        native_config_unrelated=unrelated(source_raw),
        native_result_dir=_path(r.get("native_result_dir")),
        native_result_channels_dir=_path(r.get("native_result_channels_dir")),
        reviewer_select_command=_reviewer_select_command(r.get("reviewer_select_command")),
        merge_rerun_minutes=_positive(r.get("merge_rerun_minutes", 5.0), "merge_rerun_minutes"),
        memory_release_free_pct=float(r.get("memory_release_free_pct", 0)),
        memory_hold_swap_mb=float(r.get("memory_hold_swap_mb", 0)),
        memory_release_swap_mb=float(r.get("memory_release_swap_mb", 0)),
        load_hold_per_cpu=_idle_hours(r.get("load_hold_per_cpu", 4.0), "load_hold_per_cpu"),
        load_release_per_cpu=_idle_hours(r.get("load_release_per_cpu", 0.0), "load_release_per_cpu"),
        host_release_settle_seconds=_idle_hours(r.get("host_release_settle_seconds", 120.0),
                                                "host_release_settle_seconds"),
        host_ramp_seconds=_idle_hours(r.get("host_ramp_seconds", 300.0), "host_ramp_seconds"),
        host_ramp_start_interval_seconds=_idle_hours(r.get("host_ramp_start_interval_seconds", 20.0),
                                                     "host_ramp_start_interval_seconds"),
        announce_controllers=r.get("announce_controllers", False) is True,
        idempotency_keys=_bool_option(r.get("idempotency_keys", True), "idempotency_keys"),
        completion_comment=_bool_option(r.get("completion_comment", True), "completion_comment"),
        session_metadata=_session_metadata(raw.get("session_metadata")),
        prices=_prices(raw.get("prices")),
        spend_report_turn_fields=spend_turn_fields,
        tokenledger=_tokenledger(raw.get("tokenledger")),
        account_refs=spend_account_refs,
        chat_enabled=chat.get("enabled", False) is True,
        chat_agents=tuple(_string_list(chat.get("agents"), "[chat] agents", ())),
        chat_credential=read_secret(chat.get("credential_file"), chat.get("credential_env"), "chat credential")
        if chat.get("enabled", False) is True else "",
        chat_max_per_agent=_positive(chat.get("max_chat_sessions", 3), "max_chat_sessions", integer=True),
        chat_host_cap=_positive(chat.get("host_cap", 6), "[chat] host_cap", integer=True),
        chat_idle_minutes=_positive(chat.get("session_idle_minutes", 10.0), "session_idle_minutes"),
        chat_workspace=_chat_workspace(chat.get("chat_workspace", "none")),
        chat_mcp_command=_string_list(chat.get("mcp_command"), "[chat] mcp_command", ()),
        chat_mcp_url=str(chat.get("mcp_url") or ""),
        chat_agy_guard_sha256=_chat_agy_guard_sha256(chat.get("agy_guard_sha256")),
        gitlab_url=gl.get("base_url", ""),
        gitlab_token=read_secret(gl.get("token_file"), gl.get("token_env"), "gitlab token")
        if gl.get("base_url") else "",
        github_orgs=_github_hosted(raw.get("github") or {}),
        github_token=read_secret((raw.get("github") or {}).get("token_file"),
                                 (raw.get("github") or {}).get("token_env"), "github token")
        if (raw.get("github") or {}).get("token_file") or (raw.get("github") or {}).get("token_env") else "",
        github_api_url=str((raw.get("github") or {}).get("api_url") or "https://api.github.com"),
        source=Path(path).resolve(),
        service_processes=_service_processes(raw),
    )
    check_service_processes(cfg)
    return cfg
