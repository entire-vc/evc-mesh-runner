"""Validate changed config bytes and classify changes before publishing a snapshot."""
from __future__ import annotations

import hashlib
import logging
import signal
from dataclasses import fields, replace

from . import config, headless_enrollment, interactive, lane_admission, native_result_config
from .workspace import WorkspaceError

log = logging.getLogger(__name__)

_AGENT_FIELDS = frozenset({
    "args", "repos", "max_parallel", "paused", "env_file", "env_command",
    "inline_env", "declared_env",
})


def _repo_changes_require_restart(active, candidate) -> bool:
    """A pool can gain a clone or change capacity. Existing slots pin its clone identity."""
    by_name = {repo.name: repo for repo in candidate}
    for old in active:
        new = by_name.get(old.name)
        if new is None or replace(old, max_slots=new.max_slots) != new:
            return True
    return False


def _alt_args_only(active: dict, candidate: dict) -> bool:
    def without_args(routes):
        return {name: {key: value for key, value in spec.items() if key != "args"}
                for name, spec in routes.items()}

    return without_args(active) == without_args(candidate)


def _token_source(token):
    return None if token is None else (token.file, token.env)


def same_agent_config(active: config.AgentConfig, candidate: config.AgentConfig) -> bool:
    # The current turn can route agent.env. declared_env keeps the file's inputs.
    return all(getattr(active, f.name) == getattr(candidate, f.name) for f in fields(active)
               if f.name != "env")


def restart_fields(active: config.RunnerConfig, candidate: config.RunnerConfig) -> list[str]:
    """Fail closed for new options until the owner of their runtime state supports reload."""
    pending = []
    for field in fields(active):
        name = field.name
        if not field.compare or name in {"agents", "host_repositories"}:
            continue
        old, new = getattr(active, name), getattr(candidate, name)
        if name == "extension_token":
            old, new = _token_source(old), _token_source(new)
        if old != new:
            pending.append(name)
    if _repo_changes_require_restart(active.host_repositories, candidate.host_repositories):
        pending.append("host_repositories")
    if [agent.name for agent in active.agents] != [agent.name for agent in candidate.agents]:
        pending.append("agents")

    by_name = {agent.name: agent for agent in candidate.agents}
    for old in active.agents:
        new = by_name.get(old.name)
        if new is None:
            continue
        for field in fields(old):
            name = field.name
            if name == "env" or getattr(old, name) == getattr(new, name):
                continue
            if name == "repos":
                needs_restart = _repo_changes_require_restart(old.repos, new.repos)
            elif name == "alt":
                needs_restart = not _alt_args_only(old.alt, new.alt)
            else:
                needs_restart = name not in _AGENT_FIELDS
            if needs_restart:
                pending.append(f"agents.{old.name}.{name}")
    return sorted(pending)


class Reload:
    def __init__(self, cfg: config.RunnerConfig):
        self.path = cfg.source
        self.observed_sha256 = cfg.native_config_preimage
        self.loaded_sha256 = cfg.native_config_preimage
        self.pending_restart_fields: list[str] = []
        self.error = ""
        self.requested = False
        self.signal_installed = False

    def install_signal_handler(self):
        previous = signal.signal(signal.SIGHUP, self._request)
        self.signal_installed = True
        return previous

    def _request(self, *_):
        # Python runs signal handlers on the main thread. Avoid lock acquisition here.
        self.requested = True

    def poll(self, active: config.RunnerConfig, store) -> config.RunnerConfig | None:
        if self.path is None or not self.requested:
            return None
        self.requested = False
        try:
            raw = self.path.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            if digest == self.loaded_sha256 and not (self.pending_restart_fields or self.error):
                return None
            self.observed_sha256 = digest
            candidate = config.load(self.path, source_raw=raw)
            pending = restart_fields(active, candidate)
            # Guarded activation admits exact TOML bytes, including otherwise reloadable fields.
            if active.lane_write_boundary is not None and digest != self.loaded_sha256:
                pending = sorted({*pending, "lane_write_boundary"})
            if not pending and candidate.artifact_peer_admission is not None:
                verified = headless_enrollment.verify_enrollment(raw, self.path)
                if verified is None or verified[1] != active.headless_route_pins:
                    pending.append("headless_route_pins")
            if not pending:
                for agent in candidate.agents:
                    lane_admission.preflight(store, candidate, agent)
        except Exception as exc:
            # TOML and validator exception text can carry paths, helper argv and values.
            error = type(exc).__name__
            if self.error != error:
                log.warning("Config reload rejected: %s", error)
            self.error = error
            self.pending_restart_fields = []
            return None

        self.error = ""
        self.pending_restart_fields = pending
        if pending:
            log.info("Config reload requires restart: %s", ", ".join(pending))
            return None
        self.loaded_sha256 = digest
        return candidate


def poll_runner(runner) -> None:
    reload = getattr(runner, "config_reload", None)
    if reload is None:
        return
    previous = runner.cfg
    candidate = reload.poll(previous, runner.store)
    if candidate is None:
        return
    # Keep state owned by the process and per-turn routing on unchanged lane objects.
    candidate._native_paths = native_result_config.state(previous)
    candidate.headless_route_pins = previous.headless_route_pins
    candidate.native_config_preimage = previous.native_config_preimage
    candidate.native_config_unrelated = previous.native_config_unrelated
    candidate.extension_token = previous.extension_token
    candidate.agents = [old if same_agent_config(old, new) else new
                        for old, new in zip(previous.agents, candidate.agents)]
    runner.cfg = candidate
    runner.wake([old.name for old, new in zip(previous.agents, candidate.agents)
                 if old is not new or previous.host_repositories != candidate.host_repositories])


def _update_adapter_args(adapter, args: list[str]) -> None:
    adapter.extra_args = list(args)
    if isinstance(adapter, interactive.InteractiveAdapter):
        adapter.base.extra_args = list(args)


def _apply_lane(lane, cfg: config.RunnerConfig, agent: config.AgentConfig) -> None:
    old = lane.agent
    if agent is not old or lane.cfg.host_repositories != cfg.host_repositories:
        pool_repos = lane.pool.repos.copy()
        old_repos = {spec.name: spec for spec in lane.lane_repos}
        for spec in lane.access.lane_repos(agent.repos, cfg.host_repositories):
            if spec == old_repos.get(spec.name):
                continue
            registered = pool_repos.get(spec.name)
            if registered is not None and replace(registered, max_slots=spec.max_slots) != spec:
                # An attempt-local clone can own this pool name. Keep its registry binding.
                raise WorkspaceError("config reload conflicts with a registered repository")
            pool_repos[spec.name] = spec

        if old.args != agent.args:
            _update_adapter_args(lane.adapter, agent.args)
            if lane.chat is not None and not agent.chat.get("command"):
                lane._chat_commands[lane._chat_harness] = [agent.binary or "claude", *agent.args]
        for harness, adapter in lane.alt_adapters.items():
            args = agent.alt[harness].get("args", [])
            if old.alt[harness].get("args", []) != args:
                _update_adapter_args(adapter, args)
        lane.pool.repos = pool_repos
        lane._repo_hold_checked.clear()
    lane.cfg, lane.agent = cfg, agent


def sync_lane(runner, lane) -> None:
    reload = getattr(runner, "config_reload", None)
    if reload is None or reload.path is None:
        return
    from .runner import AgentRunner
    cfg = runner.cfg
    if not isinstance(lane, AgentRunner) or lane.cfg is cfg:
        return
    agent = next(agent for agent in cfg.agents if agent.name == lane.agent.name)
    try:
        _apply_lane(lane, cfg, agent)
    except WorkspaceError:
        # Keep ticking on the current lane config, including any in-flight attempts.
        if getattr(lane, "_config_reload_conflict", None) is not cfg:
            log.warning("%s: config reload blocked by an existing repository binding", lane.agent.name)
        lane._config_reload_conflict = cfg
    else:
        lane._config_reload_conflict = None


def add_status(runner, status: dict) -> None:
    reload = getattr(runner, "config_reload", None)
    status["pending_restart_fields"] = reload.pending_restart_fields if reload else []
    if reload is None or reload.path is None:
        return
    cfg = runner.cfg
    by_name = {agent.name: agent for agent in cfg.agents}
    applying = set(by_name)
    conflicts = []
    for lane in runner.agents:
        name = lane.agent.name
        if lane.agent is by_name.get(name) and lane.cfg.host_repositories == cfg.host_repositories:
            applying.discard(name)
        elif getattr(lane, "_config_reload_conflict", None) is cfg:
            conflicts.append(name)
    details = status["config_reload"] = {
        "loaded_source_sha256": reload.loaded_sha256,
        "observed_source_sha256": reload.observed_sha256,
        "applying_lanes": sorted(applying),
    }
    if reload.signal_installed:
        details["trigger"] = "sighup"
    if reload.error:
        details["error"] = reload.error
    if conflicts:
        details["repository_conflict_lanes"] = sorted(conflicts)
