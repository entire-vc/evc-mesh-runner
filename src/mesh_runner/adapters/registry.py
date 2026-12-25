"""Central registry of harness adapters, capabilities, factories, and config validators."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .. import acp_bridge
from . import neurohub
from .acp import ACPAdapter
from .agy import MCP_NAME_RE, AgyAdapter
from .base import Adapter
from .claude import ClaudeAdapter
from .codex import CodexAdapter
from .interactive_dialect import CLAUDE_DIALECT, CODEX_DIALECT, InteractiveDialect
from .kimi import KimiAdapter
from .metadata import (
    AGY_LARGE_FILE_RULE as AGY_LARGE_FILE_RULE,
    KIMI_TURN_RULE as KIMI_TURN_RULE,
    prompt_rules as _metadata_prompt_rules,
    turn_rule as _metadata_turn_rule,
)
from .zcode import ZCodeAdapter

AGY_CONTEXT_CEILING = 250_000

_PI_PROFILE_FAMILIES = MappingProxyType({
    "neurohub/claude/api": "claude",
    "neurohub/gemini/api": "google",
})


@dataclass(frozen=True)
class AdapterSpec:
    """Declarative specification for one runner harness adapter."""

    name: str
    adapter_cls: type[Adapter]
    default_binary: str
    make_adapter: Callable[[Any], Adapter]
    make_alt_adapter: Callable[[dict[str, Any]], Adapter] | None = None
    launch_family: str = ""
    profile_launch_families: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    agent_type: str = "custom"
    write_policy: str = "unsupported"           # "supported" | "pinned" | "unsupported"
    context_ceiling: int | None = None
    context_rotate_field: str = ""
    prompt_rules: str = ""
    turn_rule: str = ""
    config_validator: Callable[..., dict[str, Any]] | None = None
    accepts_headless: bool = True
    headless_acceptance: str = "codex"          # "claude" | "codex" | "print" | "acp" | "neurohub"
    supports_auth: bool = False
    supports_headless_quota_unbound: bool = False
    is_neurohub: bool = False
    neurohub_work: bool = False
    supports_mcp_allow: bool = False
    is_container: bool = False
    refusal_counterpart: str = ""
    interactive_dialect: InteractiveDialect | None = None

    def __post_init__(self) -> None:
        if not self.launch_family:
            object.__setattr__(self, "launch_family", self.name)
        if not isinstance(self.profile_launch_families, MappingProxyType):
            object.__setattr__(
                self,
                "profile_launch_families",
                MappingProxyType(dict(self.profile_launch_families)),
            )

    @property
    def allows_alt(self) -> bool:
        return self.make_alt_adapter is not None


def _simple_adapter_factory(cls: type[Adapter], default_binary: str) -> Callable[[Any], Adapter]:
    def build(agent: Any) -> Adapter:
        return cls(agent.binary or default_binary, agent.args)

    return build


def _simple_alt_factory(cls: type[Adapter], default_binary: str) -> Callable[[dict[str, Any]], Adapter]:
    def build(spec: dict[str, Any]) -> Adapter:
        return cls(spec.get("binary") or default_binary, list(spec.get("args") or []))

    return build


def _make_codex_adapter(agent: Any) -> Adapter:
    return CodexAdapter(agent.binary or "codex", agent.args, agent.codex_profile)


def _make_codex_alt(spec: dict[str, Any]) -> Adapter:
    return CodexAdapter(spec.get("binary") or "codex", list(spec.get("args") or []), spec.get("profile", ""))


def _make_agy_adapter(agent: Any) -> Adapter:
    return AgyAdapter(
        agent.binary or "agy",
        agent.args,
        admission_commands=agent.admission_commands,
        mcp_allow=agent.mcp_allow,
    )


def _make_agy_alt(spec: dict[str, Any]) -> Adapter:
    return AgyAdapter(
        spec.get("binary") or "agy",
        list(spec.get("args") or []),
        admission_commands=list(spec.get("admission_commands") or []),
        mcp_allow=list(spec.get("mcp_allow") or []),
    )


def _make_acp_adapter(agent: Any) -> Adapter:
    return ACPAdapter(agent)


def _neurohub_adapter_factory(harness: str) -> Callable[[Any], Adapter]:
    default_binary = f"mesh-neurohub-{harness}"

    def build(agent: Any) -> Adapter:
        return neurohub.NeuroHubAdapter(harness, agent.binary or default_binary, agent.args)

    return build


def _neurohub_alt_factory(harness: str) -> Callable[[dict[str, Any]], Adapter]:
    default_binary = f"mesh-neurohub-{harness}"

    def build(spec: dict[str, Any]) -> Adapter:
        return neurohub.NeuroHubAdapter(harness, spec.get("binary") or default_binary, list(spec.get("args") or []))

    return build


def validate_mcp_allow(value: Any, key: str, agent_name: Any) -> list[str]:
    """Validate and canonicalize exact MCP server names allowed for ``agy``."""
    if not isinstance(value, list) or any(
        not isinstance(v, str) or not MCP_NAME_RE.fullmatch(v) for v in value
    ):
        raise ValueError(f"agent {agent_name}: {key} must be a list of exact MCP server names")
    return sorted(set(value))


def _validate_acp_config(
    agent_raw: Mapping[str, Any],
    *,
    runner_raw: Mapping[str, Any] | None = None,
    config_dir: Path | None = None,
    alt_spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if alt_spec is not None:
        raise ValueError("ACP requires a dedicated headless lane")
    harness = agent_raw.get("harness", "claude")
    if harness != "acp" or not isinstance(agent_raw.get("acp"), dict):
        raise ValueError("ACP requires harness = 'acp' with an explicit [agents.acp] table")
    runner = runner_raw or {}
    base_dir = (config_dir or Path(".")).absolute()
    try:
        acp = acp_bridge.lane_config(agent_raw["acp"], base_dir)
        if acp.mesh_checkout_fence and runner.get("checkout_fence", True) is not True:
            raise ValueError("ACP mesh_checkout_fence requires [runner] checkout_fence")
        if acp.mesh_checkout_fence:
            identity = agent_raw.get("identity")
            if not isinstance(identity, list) or len(identity) != 2 or not all(
                isinstance(value, str) and value.strip() for value in identity
            ):
                raise ValueError(f"agent {agent_raw.get('name')}: identity must contain a non-empty "
                                 "Git name and email for ACP host checkpoints")
        acp_bridge.mesh_mcp_url(runner.get("mesh_url", ""))
        acp_bridge.require_lane(
            acp,
            agent_raw.get("binary"),
            agent_raw.get("launch_mode"),
            agent_raw.get("args"),
            agent_raw.get("chat"),
            agent_raw.get("alt"),
            agent_raw.get("api_optin"),
        )
    except TypeError as exc:
        raise ValueError("ACP container configuration has missing or unknown fields") from exc
    return {"acp": acp}


def _validate_agy_config(
    agent_raw: Mapping[str, Any],
    *,
    runner_raw: Mapping[str, Any] | None = None,
    config_dir: Path | None = None,
    alt_spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    name = agent_raw.get("name")
    if alt_spec is not None:
        if "mcp_allow" in alt_spec:
            alt_spec["mcp_allow"] = validate_mcp_allow(alt_spec["mcp_allow"], "alt.agy.mcp_allow", name)
            return {"mcp_allow": alt_spec["mcp_allow"]}
        return {}
    if "mcp_allow" in agent_raw:
        return {"mcp_allow": validate_mcp_allow(agent_raw["mcp_allow"], "mcp_allow", name)}
    return {"mcp_allow": []}


_SPECS: dict[str, AdapterSpec] = {
    "claude": AdapterSpec(
        name="claude",
        adapter_cls=ClaudeAdapter,
        default_binary="claude",
        make_adapter=_simple_adapter_factory(ClaudeAdapter, "claude"),
        make_alt_adapter=_simple_alt_factory(ClaudeAdapter, "claude"),
        launch_family="claude",
        agent_type="claude_code",
        write_policy="supported",
        context_ceiling=AGY_CONTEXT_CEILING,
        context_rotate_field="context_rotate_tokens",
        accepts_headless=True,
        headless_acceptance="claude",
        supports_auth=True,
        refusal_counterpart="codex",
        interactive_dialect=CLAUDE_DIALECT,
    ),
    "codex": AdapterSpec(
        name="codex",
        adapter_cls=CodexAdapter,
        default_binary="codex",
        make_adapter=_make_codex_adapter,
        make_alt_adapter=_make_codex_alt,
        launch_family="codex",
        agent_type="codex",
        write_policy="supported",
        context_ceiling=AGY_CONTEXT_CEILING,
        context_rotate_field="context_rotate_tokens",
        accepts_headless=True,
        headless_acceptance="codex",
        supports_auth=True,
        refusal_counterpart="claude",
        interactive_dialect=CODEX_DIALECT,
    ),
    "kimi": AdapterSpec(
        name="kimi",
        adapter_cls=KimiAdapter,
        default_binary="kimi",
        make_adapter=_simple_adapter_factory(KimiAdapter, "kimi"),
        make_alt_adapter=_simple_alt_factory(KimiAdapter, "kimi"),
        launch_family="kimi",
        agent_type="custom",
        write_policy="unsupported",
        prompt_rules=_metadata_prompt_rules("kimi"),
        turn_rule=_metadata_turn_rule("kimi"),
        accepts_headless=True,
        headless_acceptance="print",
        supports_headless_quota_unbound=True,
    ),
    "zcode": AdapterSpec(
        name="zcode",
        adapter_cls=ZCodeAdapter,
        default_binary="zcode",
        make_adapter=_simple_adapter_factory(ZCodeAdapter, "zcode"),
        make_alt_adapter=_simple_alt_factory(ZCodeAdapter, "zcode"),
        launch_family="glm",
        agent_type="custom",
        write_policy="pinned",
        accepts_headless=True,
        headless_acceptance="print",
    ),
    "agy": AdapterSpec(
        name="agy",
        adapter_cls=AgyAdapter,
        default_binary="agy",
        make_adapter=_make_agy_adapter,
        make_alt_adapter=_make_agy_alt,
        launch_family="google",
        agent_type="custom",
        write_policy="supported",
        context_ceiling=AGY_CONTEXT_CEILING,
        context_rotate_field="agy_context_rotate_tokens",
        prompt_rules=_metadata_prompt_rules("agy"),
        config_validator=_validate_agy_config,
        accepts_headless=True,
        headless_acceptance="print",
        supports_auth=True,
        supports_mcp_allow=True,
    ),
    "acp": AdapterSpec(
        name="acp",
        adapter_cls=ACPAdapter,
        default_binary="",
        make_adapter=_make_acp_adapter,
        make_alt_adapter=None,
        launch_family="acp",
        agent_type="custom",
        write_policy="unsupported",
        prompt_rules=_metadata_prompt_rules("acp"),
        turn_rule=_metadata_turn_rule("acp"),
        config_validator=_validate_acp_config,
        accepts_headless=True,
        headless_acceptance="acp",
        is_container=True,
    ),
}

for _nh_harness in neurohub.HARNESSES:
    _SPECS[_nh_harness] = AdapterSpec(
        name=_nh_harness,
        adapter_cls=neurohub.NeuroHubAdapter,
        default_binary=f"mesh-neurohub-{_nh_harness}",
        make_adapter=_neurohub_adapter_factory(_nh_harness),
        make_alt_adapter=_neurohub_alt_factory(_nh_harness),
        launch_family=_nh_harness,
        profile_launch_families=_PI_PROFILE_FAMILIES if _nh_harness == "pi" else MappingProxyType({}),
        agent_type="custom",
        write_policy="unsupported",
        accepts_headless=True,
        headless_acceptance="neurohub",
        supports_auth=True,
        supports_headless_quota_unbound=True,
        is_neurohub=True,
        neurohub_work=_nh_harness in neurohub.WORK_HARNESSES,
    )

REGISTRY: Mapping[str, AdapterSpec] = MappingProxyType(_SPECS)
HARNESSES: tuple[str, ...] = tuple(REGISTRY)
NEUROHUB_HARNESSES: tuple[str, ...] = tuple(name for name, spec in REGISTRY.items() if spec.is_neurohub)
NEUROHUB_WORK_HARNESSES: tuple[str, ...] = tuple(name for name, spec in REGISTRY.items() if spec.neurohub_work)
AUTH_HARNESSES: tuple[str, ...] = tuple(name for name, spec in REGISTRY.items() if spec.supports_auth)
REFUSAL_COUNTERPART: Mapping[str, str] = MappingProxyType(
    {name: spec.refusal_counterpart for name, spec in REGISTRY.items() if spec.refusal_counterpart}
)
AGENT_TYPE: Mapping[str, str] = MappingProxyType(
    {name: spec.agent_type for name, spec in REGISTRY.items() if spec.agent_type != "custom"}
)
INTERACTIVE_HARNESSES: tuple[str, ...] = tuple(
    name for name, spec in REGISTRY.items() if spec.interactive_dialect is not None
)


def get_spec(harness: str) -> AdapterSpec | None:
    """Return the registered ``AdapterSpec`` for ``harness``, or ``None`` if unknown."""
    return REGISTRY.get(str(harness or ""))


def make_adapter(agent: Any) -> Adapter:
    """Instantiate the primary adapter for ``agent``, defaulting unknown harnesses to ``ClaudeAdapter``."""
    spec = get_spec(getattr(agent, "harness", "")) or REGISTRY["claude"]
    return spec.make_adapter(agent)


def make_alt_adapter(harness: str, spec: dict[str, Any]) -> Adapter:
    """Instantiate an alternate-route adapter, raising ``ValueError`` for unknown/disallowed harnesses."""
    entry = get_spec(harness)
    if entry is None or entry.make_alt_adapter is None:
        raise ValueError(f"unknown harness {harness}")
    return entry.make_alt_adapter(spec)


def launch_family(harness: str, res_profile: str | None = "") -> str:
    """Return the cross-family review identity for ``harness`` and optional paid ``res_profile``."""
    spec = get_spec(harness)
    if spec is None:
        return str(harness or "")
    if res_profile and res_profile in spec.profile_launch_families:
        return spec.profile_launch_families[res_profile]
    return spec.launch_family or spec.name


def agent_type(harness: str) -> str:
    """Return Mesh's ``agent_type`` enum value for ``harness`` (``custom`` when unmapped)."""
    spec = get_spec(harness)
    return spec.agent_type if spec is not None else "custom"


def write_policy(harness: str) -> str:
    """Return the lane write-boundary support policy for ``harness``."""
    spec = get_spec(harness)
    return spec.write_policy if spec is not None else "unsupported"


def allows_write_policy(harness: str, pinned_routes: Mapping[str, Any] | None = None) -> bool:
    """Return whether ``harness`` may run under an active lane write boundary."""
    policy = write_policy(harness)
    if policy == "supported":
        return True
    if policy == "pinned":
        return pinned_routes is not None and harness in pinned_routes
    return False


def context_ceiling(harness: str) -> int | None:
    """Return the per-call context ceiling for ``harness``, or ``None`` when unrotated."""
    spec = get_spec(harness)
    return spec.context_ceiling if spec is not None else None


def context_rotate_limit(harness: str, cfg: Any) -> int:
    """Return the configured per-call token rotation threshold for ``harness`` (0 = off)."""
    spec = get_spec(harness)
    if spec is None or not spec.context_rotate_field:
        return 0
    return int(getattr(cfg, spec.context_rotate_field, 0))


def prompt_rules(harness: str) -> str:
    """Return session prompt instructions specific to ``harness`` ('' if none)."""
    spec = get_spec(harness)
    return spec.prompt_rules if spec is not None else ""


def turn_rule(harness: str) -> str:
    """Return wake/replay turn-command reminder specific to ``harness`` ('' if none)."""
    spec = get_spec(harness)
    return spec.turn_rule if spec is not None else ""


def config_validator(harness: str) -> Callable[..., dict[str, Any]] | None:
    """Return the per-harness configuration validator callable, if any."""
    spec = get_spec(harness)
    return spec.config_validator if spec is not None else None


def accepts_headless(harness: str) -> bool:
    """Return whether ``harness`` supports headless execution."""
    spec = get_spec(harness)
    return bool(spec is not None and spec.accepts_headless)


def headless_acceptance_mode(harness: str) -> str:
    """Return the headless delivery acceptance mode for ``harness`` ('' if unknown)."""
    spec = get_spec(harness)
    return spec.headless_acceptance if spec is not None else ""


def has_headless_acceptance_hook(harness: str) -> bool:
    """Return whether headless runs install the native ``UserPromptSubmit`` hook."""
    return headless_acceptance_mode(harness) == "claude"


def supports_headless_quota_unbound(harness: str) -> bool:
    """Return whether a pre-session headless quota failure may retry as unbound."""
    spec = get_spec(harness)
    return bool(spec is not None and spec.supports_headless_quota_unbound)


def is_neurohub(harness: str) -> bool:
    spec = get_spec(harness)
    return bool(spec is not None and spec.is_neurohub)


def is_neurohub_work(harness: str) -> bool:
    spec = get_spec(harness)
    return bool(spec is not None and spec.neurohub_work)


def is_container(harness: str) -> bool:
    spec = get_spec(harness)
    return bool(spec is not None and spec.is_container)


def allows_alt(harness: str) -> bool:
    spec = get_spec(harness)
    return bool(spec is not None and spec.allows_alt)


def supports_mcp_allow(harness: str) -> bool:
    spec = get_spec(harness)
    return bool(spec is not None and spec.supports_mcp_allow)


def interactive_dialect(harness: str) -> InteractiveDialect | None:
    """Return the ``InteractiveDialect`` for ``harness``, or ``None`` when unsupported."""
    spec = get_spec(harness)
    return spec.interactive_dialect if spec is not None else None


def supports_interactive(harness: str) -> bool:
    """Return whether ``harness`` has an interactive TUI driver dialect."""
    return interactive_dialect(harness) is not None


def validate_harness_config(
    harness: str,
    agent_raw: Mapping[str, Any],
    *,
    runner_raw: Mapping[str, Any] | None = None,
    config_dir: Path | None = None,
) -> dict[str, Any]:
    """Validate harness-specific agent configuration; raises ``ValueError`` on mismatch."""
    spec = get_spec(harness)
    if spec is None:
        raise ValueError(f"agent {agent_raw.get('name')}: harness must be one of {', '.join(HARNESSES)}")
    if "acp" in agent_raw and not spec.is_container:
        raise ValueError("ACP requires harness = 'acp' with an explicit [agents.acp] table")
    if "mcp_allow" in agent_raw and not spec.supports_mcp_allow:
        raise ValueError(
            f"agent {agent_raw.get('name')}: mcp_allow is read by harness agy only "
            "(an agy route takes it under [agents.alt.agy])"
        )
    if spec.config_validator is not None:
        return spec.config_validator(agent_raw, runner_raw=runner_raw, config_dir=config_dir)
    return {}


def validate_alt_config(
    alt: str,
    alt_spec: dict[str, Any],
    *,
    agent_raw: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate one ``[agents.alt.<alt>]`` table; raises ``ValueError`` on invalid entries."""
    name = (agent_raw or {}).get("name")
    entry = get_spec(alt)
    if entry is None:
        raise ValueError(f"agent {name}: alt harness must be one of {', '.join(HARNESSES)}")
    if not entry.allows_alt:
        if alt == "acp":
            raise ValueError("ACP requires a dedicated headless lane")
        raise ValueError(f"agent {name}: {alt} cannot be used as an alt harness")
    if "mcp_allow" in alt_spec and not entry.supports_mcp_allow:
        raise ValueError(f"agent {name}: alt.{alt}.mcp_allow is read by harness agy only")
    if entry.config_validator is not None:
        return entry.config_validator(agent_raw or {}, alt_spec=alt_spec)
    return {}
