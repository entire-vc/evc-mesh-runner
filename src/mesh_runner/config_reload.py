"""Validate changed config bytes and classify changes before publishing a snapshot."""
from __future__ import annotations

import hashlib
import logging
import os
import selectors
import signal
import threading
import time
import weakref
from dataclasses import fields, replace

from . import (
    config, config_reload_admission, headless_enrollment, interactive, lane_admission,
    lane_write_policy, launch_guard, native_result_config, prompt, runner_env,
)
from .workspace import WorkspaceError
from .adapters.base import group_alive

log = logging.getLogger(__name__)

_SIGHUP_WAKE = b"\x01"
_STOP_WAKE = b"\x02"
RESTART_DRAIN_SECONDS = 600

_AGENT_FIELDS = frozenset({
    "args", "repos", "max_parallel", "paused", "env_file", "env_command",
    "inline_env", "declared_env",
    "workspace_wait_release_minutes", "review_own_hold_hours",
    "review_verdict_pattern", "review_own_verdict_pattern", "feed_review",
    "lead", "review_prompt_file", "gitlab_username", "default_effort",
    "escalate_effort", "queue_order_timeout_seconds",
    "queue_order_cache_seconds", "source_review_timeout_seconds",
    "policy", "quota_observations_file", "task_route_harnesses",
})


def _close_pipe(rfd: int, wfd: int) -> None:
    for fd in (rfd, wfd):
        try:
            os.close(fd)
        except OSError:
            pass


def _drain_pipe(rfd: int | None) -> bytes:
    if rfd is None:
        return b""
    chunks: list[bytes] = []
    while True:
        try:
            chunk = os.read(rfd, 4096)
        except OSError:
            break
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def _repo_changes_require_restart(active, candidate, *, allow_removal: bool) -> bool:
    """A pool can gain a clone or change capacity. Existing slots pin its clone identity."""
    by_name = {repo.name: repo for repo in candidate}
    for old in active:
        new = by_name.get(old.name)
        if new is None:
            if allow_removal:
                continue
            return True
        if replace(old, max_slots=new.max_slots) != new:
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
               if f.compare and f.name != "env")


def restart_fields(active: config.RunnerConfig, candidate: config.RunnerConfig, *,
                   rollback: bool = False,
                   profile_pair: config_reload_admission.ProfilePair | None = None,
                   loaded_sha256: str | None = None) -> list[str]:
    """Fail closed for new options until the owner of their runtime state supports reload.

    The isolated-operation listener and its one-time grant belong to the
    admitted startup snapshot. Any change to that field requires a restart.
    """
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
    if _repo_changes_require_restart(active.host_repositories, candidate.host_repositories,
                                     allow_removal=rollback):
        pending.append("host_repositories")
    if [agent.name for agent in active.agents] != [agent.name for agent in candidate.agents]:
        pending.append("agents")

    by_name = {agent.name: agent for agent in candidate.agents}
    pinned = (active.guarded_reload is None and active.lane_write_boundary is None
              and profile_pair is not None
              and sum(old.harness != new.harness for old, new in zip(active.agents, candidate.agents)) == 1
              and config_reload_admission.pinned_switch(
                  profile_pair, loaded_sha256 or active.native_config_preimage,
                  candidate.native_config_preimage, rollback))
    for old in active.agents:
        new = by_name.get(old.name)
        if new is None:
            continue
        mutable = _AGENT_FIELDS if active.guarded_reload is None else config_reload_admission.AGENT_MUTABLE
        if not (old.chat or new.chat or old.task_route_harnesses or new.task_route_harnesses):
            profile = config_reload_admission.harness_fields(old.harness, new.harness)
            if active.lane_write_boundary is not None and profile == config_reload_admission.HARNESS_SWITCH:
                profile = frozenset()
            if profile == config_reload_admission.HARNESS_SWITCH:
                # Only a pinned pair may also replace the environment helper and human gate.
                mutable = config_reload_admission.AGENT_MUTABLE | profile
                if pinned and new.harness == ("codex" if rollback else "acp"):
                    mutable |= {"env_command"}
                    if replace(old.policy, human_gate=new.policy.human_gate) == new.policy:
                        mutable |= {"policy"}
                if not new.alt or (rollback and not old.alt):
                    mutable |= {"alt"}
            elif not old.alt:
                mutable |= profile
        for field in fields(old):
            name = field.name
            if not field.compare or name == "env" or getattr(old, name) == getattr(new, name):
                continue
            if name == "repos":
                activating = "harness" in mutable and new.harness == "acp"
                needs_restart = _repo_changes_require_restart(old.repos, new.repos,
                                                               allow_removal=rollback or activating)
            elif name == "alt":
                needs_restart = name not in mutable and not _alt_args_only(old.alt, new.alt)
            else:
                needs_restart = name not in mutable
            if needs_restart:
                pending.append(f"agents.{old.name}.{name}")
    return sorted(pending)


class Reload:
    def __init__(self, cfg: config.RunnerConfig):
        self.path = cfg.source
        self.observed_sha256 = cfg.native_config_preimage
        self.loaded_sha256 = cfg.native_config_preimage
        # Typed configs discard unknown TOML options and resolve credential sources.
        # Keep the admitted bytes for the same protected comparison as the launcher.
        self._source = None
        self.profile_pair = None
        if self.path is not None and cfg.guarded_reload is None:
            try:
                raw = self.path.read_bytes()
            except OSError:
                pass
            else:
                if hashlib.sha256(raw).hexdigest() == self.loaded_sha256:
                    self._source = raw
                    if cfg.lane_write_boundary is None:
                        self.profile_pair = config_reload_admission.read_profile_pair(self.path, self.loaded_sha256)
        self.previous_sha256: str | None = None
        self.pending_restart_fields: list[str] = []
        self.restart_requested = False
        self.restart_deadline: float | None = None
        self.restart_state = ""
        self.error = ""
        self.requested = False
        rfd, wfd = os.pipe()
        try:
            os.set_blocking(rfd, False)
            os.set_blocking(wfd, False)
        except BaseException:
            _close_pipe(rfd, wfd)
            raise
        self._wake_rfd: int | None = rfd
        self._wake_wfd: int | None = wfd
        self._wake_finalizer = weakref.finalize(self, _close_pipe, rfd, wfd)
        self._relayed_stops: weakref.WeakSet[threading.Event] = weakref.WeakSet()
        self.signal_installed = False

    def close(self) -> None:
        self._wake_rfd = None
        self._wake_wfd = None
        self._wake_finalizer()

    def install_signal_handler(self):
        previous = signal.signal(signal.SIGHUP, self._request)
        self.signal_installed = True
        return previous

    def _request(self, *_):
        # Python runs signal handlers on the main thread. Never acquire locks here.
        self.requested = True
        wfd = self._wake_wfd
        if wfd is not None:
            try:
                os.write(wfd, _SIGHUP_WAKE)
            except OSError:
                pass

    def wait(self, stop: threading.Event, timeout: float) -> None:
        if stop not in self._relayed_stops:
            self._relayed_stops.add(stop)
            self_ref = weakref.ref(self)

            def _relay() -> None:
                stop.wait()
                reload = self_ref()
                wfd = None if reload is None else reload._wake_wfd
                if wfd is not None:
                    try:
                        os.write(wfd, _STOP_WAKE)
                    except OSError:
                        pass

            threading.Thread(target=_relay, name="config-reload-stop-relay", daemon=True).start()
        if stop.is_set() or self.requested:
            return
        rfd = self._wake_rfd
        if rfd is None:
            stop.wait(timeout)
            return
        deadline = time.monotonic() + max(0.0, timeout)
        with selectors.DefaultSelector() as selector:
            selector.register(rfd, selectors.EVENT_READ)
            while not stop.is_set() and not self.requested:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if selector.select(remaining) and _SIGHUP_WAKE in _drain_pipe(rfd):
                    # Preserve the signal for poll after consuming its byte. Stop bytes
                    # only prompt a recheck of the current event.
                    self.requested = True

    def _restart_required(self, fields) -> None:
        self.error = ""
        self.pending_restart_fields = sorted(fields)
        log.info("Config reload requires restart: %s", ", ".join(self.pending_restart_fields))

    def poll(self, active: config.RunnerConfig, store) -> config.RunnerConfig | None:
        self.restart_requested = False
        drained = _drain_pipe(self._wake_rfd)
        saw_sighup = _SIGHUP_WAKE in drained
        if self.path is None or not (self.requested or saw_sighup):
            return None
        self.requested = False
        try:
            raw = self.path.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            if digest == self.loaded_sha256 and not (self.pending_restart_fields or self.error):
                return None
            self.observed_sha256 = digest
            guarded = active.guarded_reload
            changed = digest != self.loaded_sha256
            previous = guarded.previous_sha256 if guarded is not None else self.previous_sha256
            rollback = digest == previous
            if guarded is not None and changed:
                protected = config_reload_admission.protected_changes(guarded.raw, raw, rollback=rollback)
                if protected:
                    return self._restart_required({"lane_write_boundary", *protected})
                try:
                    guarded.verify_delta(self.loaded_sha256, digest)
                except launch_guard.GuardRefused:
                    return self._restart_required({"lane_write_boundary"})

            candidate = config.load(self.path, source_raw=raw)
            # native_config_preimage stays bound to process startup across reloads.
            pending = restart_fields(active, candidate, rollback=rollback, profile_pair=self.profile_pair,
                                     loaded_sha256=self.loaded_sha256)
            switching = any(old.harness != new.harness for old, new in zip(active.agents, candidate.agents))
            if switching and not pending and guarded is None:
                if self._source is None:
                    return self._restart_required({"agents"})
                pending = sorted(config_reload_admission.protected_changes(
                    self._source, raw, rollback=rollback, profile_pair=self.profile_pair))
            if active.lane_write_boundary is not None and changed:
                if guarded is None or pending:
                    return self._restart_required({"lane_write_boundary", *pending})
                try:
                    protected = guarded.changed_profiles(candidate)
                except (OSError, ValueError, RuntimeError):
                    protected = {lane_write_policy.VERIFIED_PROFILE, lane_write_policy.VERIFIED_ROUTED_PROFILES}
                if not protected:
                    protected = guarded.unsafe_repos(guarded.raw, candidate)
                if protected:
                    return self._restart_required({"lane_write_boundary", *protected})
            admission = candidate.artifact_peer_admission
            if not pending and admission is not None and admission.headless_lanes:
                verified = headless_enrollment.verify_enrollment(raw, self.path)
                if verified is None or verified[1] != active.headless_route_pins:
                    pending.append("headless_route_pins")
            if not pending:
                for old, agent in zip(active.agents, candidate.agents):
                    lane_admission.preflight(store, candidate, agent)
                    agent.reload_preamble = old.reload_preamble
                    if old.harness != agent.harness:
                        agent.reload_preamble = prompt.load_preamble(agent.preamble_file)
                if guarded is not None and changed:
                    try:
                        guarded.verify_delta(self.loaded_sha256, digest)
                    except launch_guard.GuardRefused:
                        return self._restart_required({"lane_write_boundary"})
                    guarded.accept(digest)
                    guarded = replace(guarded, raw=raw, loaded_sha256=digest, previous_sha256=self.loaded_sha256)
        except Exception as exc:
            # TOML and validator exception text can carry paths, helper argv and values.
            error = type(exc).__name__
            if self.error != error:
                log.warning("Config reload rejected: %s", error)
            self.error = error
            self.pending_restart_fields = []
            return None

        if pending:
            # Only a successfully parsed, unguarded candidate may request a
            # supervisor restart. Admission refusals above remain operator-only.
            self.restart_requested = guarded is None and active.lane_write_boundary is None
            return self._restart_required(pending)
        self.error = ""
        self.pending_restart_fields = []
        if changed:
            self.previous_sha256 = self.loaded_sha256
        self.loaded_sha256 = digest
        if guarded is None:
            self._source = raw
        candidate.guarded_reload = guarded
        return candidate


def wait_runner(runner, stop: threading.Event, timeout: float) -> None:
    reload = getattr(runner, "config_reload", None)
    if reload is None:
        stop.wait(timeout)
        return
    if reload.restart_deadline is not None:
        timeout = min(timeout, max(0, reload.restart_deadline - time.monotonic()))
    reload.wait(stop, timeout)


def _needs_apply(lane, cfg: config.RunnerConfig, agent: config.AgentConfig) -> bool:
    if lane.agent is not agent:
        return True
    if lane.cfg.host_repositories == cfg.host_repositories:
        return False
    # A host inventory delta only affects lanes with a grant for the changed entries.
    # Every lane still picks up the new inventory on its next tick for future grants.
    return lane.lane_repos != lane.access.lane_repos(agent.repos, cfg.host_repositories)


def _set_drain(runner, deadline: float | None, state: str) -> None:
    reload = runner.config_reload
    reload.restart_deadline = deadline
    reload.restart_state = state
    for lane in runner.agents:
        lane._restart_drain = deadline
    runner.wake([lane.agent.name for lane in runner.agents])


def _restart_ready(runner) -> bool:
    reload = runner.config_reload
    deadline = reload.restart_deadline
    if deadline is None:
        return False
    if time.monotonic() >= deadline:
        log.warning("Config restart deferred after drain timeout; send SIGHUP to retry")
        _set_drain(runner, None, "timed_out")
        return False
    # Each lane must cross a tick boundary after admission closed. A tick already
    # inside a start could otherwise register its attempt after an empty snapshot.
    for lane in runner.agents:
        if lane._drain_seen != deadline:
            return False
        if runner.store.by_state(lane.agent.name, ("starting", "running")):
            return False
        for held in runner.store.by_state(lane.agent.name, ("unknown",)):
            if held.pid and group_alive(held.pid, held.stamp):
                return False
    # A staged replacement during the drain needs a fresh reload decision.
    try:
        unchanged = hashlib.sha256(reload.path.read_bytes()).hexdigest() == reload.observed_sha256
    except OSError:
        unchanged = False
    if not unchanged:
        _set_drain(runner, None, "superseded")
        return False
    reload.restart_state = "ready"
    log.info("Config restart drain complete; exiting for supervisor restart")
    return True


def poll_runner(runner) -> bool:
    reload = getattr(runner, "config_reload", None)
    if reload is None:
        return False
    previous = runner.cfg
    candidate = reload.poll(previous, runner.store)
    if reload.restart_requested and reload.restart_deadline is None:
        _set_drain(runner, time.monotonic() + RESTART_DRAIN_SECONDS, "draining")
    if (reload.pending_restart_fields and reload.restart_state
            and "lane_write_boundary" not in reload.pending_restart_fields):
        return _restart_ready(runner)
    if reload.restart_state:
        _set_drain(runner, None, "")
    if candidate is None:
        return False
    # Keep state owned by the process and per-turn routing on unchanged lane objects.
    candidate._native_paths = native_result_config.state(previous)
    candidate.headless_route_pins = previous.headless_route_pins
    candidate.guarded_limit_router = previous.guarded_limit_router
    candidate.native_config_preimage = previous.native_config_preimage
    candidate.native_config_unrelated = previous.native_config_unrelated
    candidate.extension_token = previous.extension_token
    candidate.agents = [old if same_agent_config(old, new) else new
                        for old, new in zip(previous.agents, candidate.agents)]
    runner.cfg = candidate
    runner.reconcile_lanes()
    by_name = {agent.name: agent for agent in candidate.agents}
    runner.wake([lane.agent.name for lane in runner.agents
                 if _needs_apply(lane, candidate, by_name[lane.agent.name])])
    return False


def _update_adapter_args(adapter, args: list[str]) -> None:
    adapter.extra_args = list(args)
    if isinstance(adapter, interactive.InteractiveAdapter):
        adapter.base.extra_args = list(args)


def _replace_profile(lane, cfg: config.RunnerConfig, agent: config.AgentConfig) -> None:
    # Prepare the complete launch state before replacing any part of the old profile.
    mode = agent.launch_mode or cfg.launch_mode
    adapter = lane._launch(runner_env.make_adapter(agent), mode=mode)
    alternates = lane._launch_alternates(agent, mode)
    env = runner_env.agent_env(agent)
    lane.launch_mode = mode
    lane.adapter = adapter
    lane.alt_adapters = alternates
    if agent.reload_preamble is not None:
        lane.preamble = agent.reload_preamble
    lane._routed_harness = lane._chat_harness = agent.harness
    lane._api_routed = ""
    lane._task_profile = lane._prechange_digest = lane._env_task_id = ""
    lane._card_routed = False
    lane.env = lane.pool.env = env
    if lane.agent.start_gate_command != agent.start_gate_command:
        # A refusal from the previous hook cannot decide admission under the new one.
        lane._gate_hold.clear()
        lane._gate_implementations.clear()
        lane._agent_gate_hold = None
        lane._pool_gate_hold.clear()
        lane._gate_failures.clear()


def _apply_lane(lane, cfg: config.RunnerConfig, agent: config.AgentConfig) -> None:
    old = lane.agent
    if _needs_apply(lane, cfg, agent):
        pool_repos = lane.pool.repos.copy()
        old_repos = {spec.name: spec for spec in lane.lane_repos}
        new_repos = {spec.name: spec for spec in lane.access.lane_repos(agent.repos, cfg.host_repositories)}
        with_rows = {row["pool"].split("/", 1)[1] for row in lane.pool.rows()}
        # A Mesh grant may have superseded the legacy list after activation.
        # Drop removed legacy entries too, but keep bindings with outstanding slots.
        declared = {spec.name for spec in agent.repos}
        removed = [spec for spec in old.repos if spec.name not in declared]
        for spec in (*removed, *old_repos.values()):
            if spec.name not in new_repos and spec.name not in with_rows and pool_repos.get(spec.name) == spec:
                del pool_repos[spec.name]
        for spec in new_repos.values():
            if spec == old_repos.get(spec.name):
                continue
            registered = lane.pool.registered_repo(spec.name)
            if (registered is not None and spec.name in with_rows
                    and replace(registered, max_slots=spec.max_slots) != spec):
                # Slots keep their registered clone through rollback and cleanup.
                raise WorkspaceError("config reload conflicts with a registered repository")
            pool_repos[spec.name] = spec

        if old.harness != agent.harness or old.acp != agent.acp:
            _replace_profile(lane, cfg, agent)
        else:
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
    lane._cap_sync_pending = agent.max_parallel > 0


def sync_lane(runner, lane) -> None:
    reload = getattr(runner, "config_reload", None)
    if reload is None or reload.path is None:
        return
    cfg = runner.cfg
    if not getattr(lane, "_is_agent_runner", False):
        return
    lane._drain_seen = lane._restart_drain
    if lane.cfg is cfg:
        return
    agent = next(agent for agent in cfg.agents if agent.name == lane.agent.name)
    changing_adapter = lane.agent.harness != agent.harness or lane.agent.acp != agent.acp
    lane._config_reload_draining = changing_adapter and bool(lane.store.active_count(agent.name))
    if lane._config_reload_draining:
        return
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
        if not _needs_apply(lane, cfg, by_name[name]):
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
    if reload.restart_state:
        details["restart_drain"] = reload.restart_state
    if reload.error:
        details["error"] = reload.error
    if conflicts:
        details["repository_conflict_lanes"] = sorted(conflicts)
