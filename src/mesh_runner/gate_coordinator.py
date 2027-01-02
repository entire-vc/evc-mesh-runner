"""Start-gate, admission, quota-cap, limit-hold, permission, and env routing coordination."""
from __future__ import annotations

import copy
import dataclasses
import datetime as dt
import hashlib
import json
import logging
import math
import os
import re
import shlex
import sqlite3
import tempfile
import uuid
from pathlib import Path
import subprocess
import sys
import time
from typing import TYPE_CHECKING, Any, Callable

from .config import ConfigError
from .mesh import MeshError
from .neurohub_work import TaskEnvHeld
from . import api_mode
from . import auth
from . import chat_diag
from . import config as config_mod
from . import delivery_resolution
from . import effects as effects_mod
from . import effort_policy
from . import first_start as first_start_mod
from . import gate_owner
from . import harness_hold
from . import inputs
from . import interactive
from . import lane_admission
from . import lane_transfer
from . import launch_probe
from . import launch_readiness
from . import limit_hold
from . import limit_routing as limit_routing_mod
from . import maintenance
from . import marks
from . import merge_order
from . import neurohub_work as neurohub_work_mod
from . import next_action
from . import operator_alert
from . import prechange_handoff, prechange_verdict
from . import progress
from . import prompt as prompts
from . import runner_env
from . import runner_messages
from . import runtime_identity
from . import selection as selection_mod
from . import single_start
from . import source_review
from . import start_gate as start_gate_mod
from . import start_hold
from . import store as store_mod
from . import task_env_hold
from . import turn_usage
from . import wake as wake_mod
from . import workspace as workspace_mod
from . import workspace_requests
from . import workspace_scope
from .adapters import agy as adapters_agy
from .adapters import base as adapters_base
from .adapters import codex as adapters_codex
from .adapters import neurohub


if TYPE_CHECKING:
    from . import api_mode, launch_probe
    from .adapters.base import TurnResult
    from .runner import AgentRunner
    from .runner_env import _LimitRelease
    from .store import Attempt

log = logging.getLogger("mesh_runner")

OUTAGE_PAUSE_UNTIL = marks.MarkKey(
    runner_env.OUTAGE_PAUSE_KEY, scope=marks.RUNTIME_OUTAGE_SCOPE, codec=marks.ISO, default=None
)
OUTAGE_SINCE = runner_env.OUTAGE_SINCE_MARK
OUTAGE_N = marks.MarkKey("outage_n", scope=marks.TASK_SCOPE, codec=marks.INT, default=0)
AUTH_HOLD = marks.MarkKey(auth.KEY, scope=marks.GlobalMark(auth.OWNER, task_prefix=auth.PREFIX), codec=marks.STR, default="")
AUTH_UNKNOWN = marks.MarkKey("auth_unknown", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
AUTH_LAUNCH = runner_env.AUTH_LAUNCH_MARK
AUTH_ROUTE_ATTEMPT = marks.MarkKey(
    "auth_route_attempt", scope=marks.AgentMark(task_prefix=auth.PREFIX), codec=marks.JSON_DICT, default=None
)
LIMIT_HOLD_N = marks.MarkKey("limit_hold_n", scope=marks.TASK_SCOPE, codec=marks.INT, default=0)
LIMIT_HOLD_UNTIL = marks.MarkKey("limit_hold_until", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
START_PAUSE = runner_env.START_PAUSE_MARK
API_SPEND = runner_env.API_SPEND_MARK
TURN_LAUNCH = runner_env.TURN_LAUNCH_MARK
PROVIDER_REFUSAL_ROUTE = marks.MarkKey(
    runner_env.PROVIDER_REFUSAL_ROUTE, scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
PRECHANGE_KNOWN = marks.MarkKey(
    runner_env.PRECHANGE_KNOWN_MARK, scope=marks.TASK_WIDE_SCOPE, codec=marks.BOOL, default=False
)
PRECHANGE_TASK = marks.MarkKey(runner_env.PRECHANGE_TASK_MARK, scope=marks.TASK_SCOPE, codec=marks.STR, default="")
PRECHANGE_TASK_WIDE = marks.MarkKey(
    runner_env.PRECHANGE_TASK_MARK, scope=marks.TASK_WIDE_SCOPE, codec=marks.STR, default=""
)
GATE = runner_env.GATE_MARK
GATE_RELEASE_PENDING = marks.MarkKey(
    runner_env.GATE_RELEASE_PENDING, scope=marks.TASK_SCOPE, codec=marks.JSON_LIST, default=None
)
CAP_WAIT = runner_env.CAP_WAIT_MARK
CAP_OBSERVATION = runner_env.CAP_OBSERVATION_MARK
CAP_REASSIGNED = runner_env.CAP_REASSIGNED_MARK
HANDBACK_WAIT = runner_env.HANDBACK_WAIT_MARK
GAVE_UP_REFED = runner_env.GAVE_UP_REFED_MARK
QUOTA_ADMISSION_REQUIRED = runner_env.QUOTA_ADMISSION_REQUIRED_MARK
ASSIGNMENT_PREFLIGHT = marks.MarkKey("assignment_preflight", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
CHILDREN = runner_env.CHILDREN_MARK
LAUNCH_READINESS_HOLD = runner_env.LAUNCH_READINESS_HOLD_MARK
NEUROHUB_TEXT_RULE = runner_env.NEUROHUB_TEXT_RULE_MARK
NEUROHUB_WORK_RULE = runner_env.NEUROHUB_WORK_RULE_MARK


class GateCoordinator:
    """Start-gate, admission, quota-cap, limit-hold, permission, and env routing coordination."""

    def __init__(self, runner: AgentRunner | Any) -> None:
        self.runner = runner

    def _marks(self, store: Any = None) -> marks.MarkStore:
        r = self.runner
        raw_store = store if store is not None else r.store
        return marks.MarkStore(raw_store, agent=getattr(getattr(r, "agent", None), "name", None))

    @classmethod
    def for_runner(cls, runner: AgentRunner | Any) -> GateCoordinator:
        coord = getattr(runner, "_gate_coordinator", None)
        if coord is not None and getattr(coord, "runner", runner) is runner:
            return coord
        return cls(runner)

    def _call(self, name: str, fallback: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self.runner, name, None)
        return fn(*args, **kwargs) if fn is not None else fallback(*args, **kwargs)

    def _const(self, name: str) -> Any:
        return getattr(self.runner, name, getattr(runner_env, name))

    def _ws_coord(self):
        return self.runner._coord("ws")

    def _life_coord(self):
        return self.runner._coord("life")

    def _merge_coord(self):
        return self.runner._coord("merge")

    def _review_coord(self):
        return self.runner._coord("review")

    def _wake_coord(self):
        return self.runner._coord("wake")

    def check_lane_admission(self) -> None:
        r = self.runner
        lane_admission.preflight(r.store, r.cfg, r.agent)
        lane_transfer.assert_admitted(r.store, r.agent.name, writer_lock=r._writer_lock,
                                      pool_root=r.cfg.pool_root)
        if r._writer_lock is not None:
            r._writer_lock.check()

    def check_runtime_identity(self, env) -> None:
        r = self.runner
        try:
            runtime_identity.check(r.cfg.runtime_identity, env)
            lane_admission.check_env(r.store, r.agent.name, env)
        except (ValueError, lane_transfer.Refused) as exc:
            raise TaskEnvHeld(str(exc)) from None

    def fresh_env(self, task_id: str = "", reason: str = "", *, scoped_harness: str = "") -> dict[str, str]:
        self._call("_check_runtime_identity", self.check_runtime_identity, os.environ)
        route = scoped_harness or (self._call("_task_route", self.task_route, task_id) if task_id else "")
        if task_id and not route:
            self._call("_start_route_back", self.start_route_back, task_id)     # before the read: account routing reads the lane's record
        env = self._call("_read_env", self.read_env, task_id, route, reason=reason or ("start" if task_id else "lane"))
        result = self._call("_apply_env", self.apply_env, env, route, task_id=task_id)
        self._call("_check_runtime_identity", self.check_runtime_identity, result)
        if task_id and not route and not self.runner._card_routed:
            self.release_mismatched_start_probes()
        return result

    def release_mismatched_start_probes(self) -> None:
        """Settle a proposed return once account routing has resolved the lane's actual harness."""
        r = self.runner
        for harness, (raw, record) in start_hold.routes(r.store, r.agent.name).items():
            if (harness == r._routed_harness or record.get("state") != start_hold.RETURNED
                    or not record.get("probe")):
                continue
            value = {**record, "cause": "harness-changed", "at": store_mod.iso()}
            value.pop("probe")
            if start_hold.set_route(r.store, r.agent.name, harness, raw, value):
                r.emit("start_route", None, harness=harness, state=start_hold.RETURNED,
                       cause=value["cause"], since=record.get("since", ""), routed_harness=r._routed_harness)

    def start_route_back(self, task_id: str) -> None:
        """A lane its routing moved off a held harness (``start_hold``: ``moved``) comes back to it once the
        hold no longer covers the lane's configuration of it: lifted by a probe elsewhere, cleared, dropped
        out as stale, reopened as another generation, or the lane's model/flags changed. A moved lane
        launches nothing there, so an available probe lets it try the original route again. Account
        routing reads ``returned``. The host-wide slot is claimed only at the launch gate."""
        r = self.runner
        for harness, (raw, record) in start_hold.routes(r.store, r.agent.name).items():
            if record.get("state") != start_hold.MOVED:
                continue
            hold = start_hold.active(r.store, harness)
            fp = self._call("_start_fingerprint", self.start_fingerprint, harness, str(record.get("task") or task_id))
            cause = ("lifted" if not hold or hold.get("since") != record.get("since")
                     or fp not in (hold.get("fps") or {}) else "")
            if not cause and start_hold.probe_available(r.store, harness, hold):
                cause = "probe"
            if not cause:
                continue
            value = {**record, "state": start_hold.RETURNED, "cause": cause, "at": store_mod.iso()}
            value.pop("probe", None)
            if cause == "probe":
                value["probe"] = True
            if start_hold.set_route(r.store, r.agent.name, harness, raw, value):
                r.emit("start_route", None, harness=harness, state=start_hold.RETURNED, cause=cause,
                          since=str(record.get("since") or ""))
                log.warning("%s: the %s start hold %s: requested return to %s", r.agent.name, harness,
                            "has a probe available" if cause == "probe" else "no longer covers this lane",
                            harness)

    def start_route_off(self, a: Attempt, harness: str, held: dict) -> bool:
        """A held launch on the lane's route asks the lane's routing to move it off ``harness``, as a provider
        limit does, once per lane and hold generation: ``MESH_RUNNER_LIMIT_SOURCE=start_hold``
        with the harness and the hold's ``since``, which account routing checks against this store before it
        follows the lane's quota_edges. True when the route moved (exit 0): the next read of the lane's env
        routes elsewhere and the card's unsent prompt goes there. Any other exit keeps the hold, with no
        provider-limit streak and no limit hold. A card on its own route (label, provider refusal) never moves
        the lane."""
        r = self.runner
        if getattr(r, "_card_routed", False) or not r.agent.on_limit_command:
            return False
        since, lane = str(held.get("since") or ""), r.agent.name
        raw, record = start_hold.route(r.store, lane, harness)
        if not since or not start_hold.may_move(record, since):
            return False
        if not start_hold.set_route(r.store, lane, harness, raw,
                                    {"since": since, "state": start_hold.CALLING, "task": a.task_id, "at": store_mod.iso()}):
            return False                        # another launch of the lane took this generation's call
        env = {k: v for k, v in os.environ.items()
               if k not in ("MESH_RUNNER_MODE", "MESH_RUNNER_LIMIT_WINDOW", "MESH_RUNNER_LIMIT_RESETS_AT",
                            "MESH_RUNNER_AUTH_PROFILE")}
        env.update(MESH_RUNNER_AGENT=lane, MESH_RUNNER_TASK=a.task_id, MESH_RUNNER_LIMIT_SOURCE="start_hold",
                   MESH_RUNNER_START_HOLD_HARNESS=harness, MESH_RUNNER_START_HOLD_SINCE=since)
        try:
            res = progress.run(r.agent.on_limit_command, text=True, timeout=120, env=env)
            rc, said = res.returncode, (res.stdout or "").strip()[:200]
        except (OSError, subprocess.TimeoutExpired) as exc:
            rc, said = None, type(exc).__name__
        state = start_hold.MOVED if rc == 0 else start_hold.REFUSED
        raw, _ = start_hold.route(r.store, lane, harness)
        start_hold.set_route(r.store, lane, harness, raw,
                             {"since": since, "state": state, "task": a.task_id, "rc": rc, "at": store_mod.iso()})
        r.store.event(a.id, "start_route", json.dumps({"harness": harness, "since": since, "rc": rc}))
        r.emit("start_route", a, harness=harness, state=state, rc=rc, since=since, detail=said)
        log.warning("%s: #%s %s start hold since %s: the lane's routing %s (rc=%s) %s", lane, a.task8, harness,
                    since, "moved the lane" if rc == 0 else "kept the lane", rc, said)
        return rc == 0

    def refusal_route(self, task_id: str) -> str:
        """The harness this card was moved to after a provider refused its content on another one
        (``_provider_refused``); '' when none, or when that harness is no longer configured here."""
        r = self.runner
        harness = self._marks().get(PROVIDER_REFUSAL_ROUTE, task_id)
        return harness if harness and (harness == r.agent.harness or harness in r.alt_adapters) else ""

    def task_route(self, task_id: str) -> str:
        """The harness one card runs on apart from the lane: after a provider refusal (``_refusal_route``,
        first), or the alt harness the card selects with the label ``runner-harness:<h>``. For the label,
        only a harness the agent lists in ``task_route_harnesses`` AND configures under ``alt`` is honoured;
        the lane's global route (env command, pins) is untouched for every other card. Unknown/unlisted -> ''."""
        r = self.runner
        if r.headless_task_route(task_id) is not None:
            return "codex"
        refused = self._call("_refusal_route", self.refusal_route, task_id)
        if refused:
            return refused
        allowed = set(r.agent.task_route_harnesses) & set(r.alt_adapters)
        if not allowed:
            return ""
        try:
            task = r._task(task_id)
        except MeshError:
            return ""
        for label in (task or {}).get("labels") or []:
            name = str(label.get("name") if isinstance(label, dict) else label)
            if name.startswith(runner_env.TASK_ROUTE_PREFIX):
                h = name[len(runner_env.TASK_ROUTE_PREFIX):].strip()
                if h in allowed:
                    return h
                log.warning("%s: #%s label %s ignored: harness not permitted for per-card routing",
                            r.agent.name, task_id[:8], name[:40])
        return ""

    def read_chat_env(self) -> dict[str, str]:
        """Ask the lane's env command for a route the API chat can launch."""
        r = self.runner
        adapters = {r.agent.harness: r.adapter, **r.alt_adapters}
        supported_types = (interactive.InteractiveAdapter,)
        if r.cfg.chat_mcp_command:
            supported_types += (adapters_agy.AgyAdapter,)
        supported = [harness for harness, adapter in adapters.items() if isinstance(adapter, supported_types)]
        return self._call("_read_env", self.read_env, chat_harnesses=supported, reason="chat-check")

    def read_env(self, task_id: str = "", task_harness: str = "",
                  chat_harnesses: list[str] | None = None, reason: str = "") -> dict[str, str]:
        """Read the session environment: env file, then the operator's env
        command (e.g. the account the lane is routed to now), then inline values.
        A failure stops the start: a session on the wrong identity is worse than none.
        For a card start/resume the command sees MESH_RUNNER_TASK / MESH_RUNNER_LANE, so an
        operator route may pin one card to its own account (per-card overflow); a chat or card-less
        read gets neither. Chat reads can pass ``chat_harnesses``: the command sees
        MESH_RUNNER_STANDING_CHAT_HARNESSES and may route the chat to one of them."""
        r = self.runner
        env: dict[str, str] = {}
        if r.agent.env_file:
            try:
                env.update(config_mod.read_env_file(r.agent.env_file))
            except (OSError, ValueError, ConfigError) as e:
                raise chat_diag.EnvDenied(f"env file unreadable: {type(e).__name__}", "env_file_unreadable") from None
        if r.agent.env_command:
            cmd_env = {k: v for k, v in os.environ.items() if k in runner_env.ENV_COMMAND_PASSTHROUGH}
            if reason:
                cmd_env[runner_env.ENV_REASON_VAR] = reason
            if chat_harnesses:
                cmd_env[runner_env.STANDING_CHAT_VAR] = ",".join(chat_harnesses)
            if task_id:
                cmd_env.update(MESH_RUNNER_TASK=task_id, MESH_RUNNER_LANE=r.agent.name)
                if self._call("_neurohub_rule_eligible", self.neurohub_rule_eligible, task_id):
                    cmd_env[neurohub.TEXT_ELIGIBLE_VAR] = "1"
                if task_harness:
                    # the card runs on its own harness (_task_route): the env command builds that harness's env
                    cmd_env[runner_env.TASK_HARNESS_VAR] = task_harness
            try:
                res = subprocess.run(r.agent.env_command, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     text=True, timeout=60, env=cmd_env)
            except subprocess.TimeoutExpired:
                raise chat_diag.EnvDenied("env command timed out", "env_command_timeout") from None
            except (OSError, ValueError) as e:
                raise chat_diag.EnvDenied(f"env command failed: {type(e).__name__}", "env_command_failed") from None
            if task_id and res.returncode == start_gate_mod.GATE_HOLD_TASK and res.stdout.strip() == runner_env.TASK_ENV_HOLD:
                raise TaskEnvHeld()
            if res.returncode != 0:
                raise chat_diag.EnvDenied(f"env command failed (rc {res.returncode})", "env_command_failed")
            for line in res.stdout.splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.removeprefix("export ").split("=", 1)
                    env[k.strip()] = v.strip().strip("'\"")
        env.update(r.agent.inline_env)
        env.pop(runner_env.STANDING_CHAT_VAR, None)        # a request to the command, never session env
        env.pop(runner_env.ENV_REASON_VAR, None)
        return env

    def route_env(self, env: dict[str, str]) -> tuple[dict[str, str], str, object]:
        """``(session env, harness, profile)`` a read env routes the lane to. Pure: nothing shared is
        written (a chat takes its routing from here; ``_apply_env`` is what a card turn applies)."""
        r = self.runner
        env = dict(env)
        # the API route marker is a decision of the turn (api_mode), never session env
        env.pop(api_mode.PROFILE_VAR, None)
        env.pop(neurohub.ACCOUNT_VAR, None)
        env.pop(neurohub.PILOT_VAR, None)
        env.pop(neurohub.ROUTE_GENERATION_VAR, None)
        env.pop(neurohub.TEXT_RULE_VAR, None)
        env.pop(neurohub.TEXT_ELIGIBLE_VAR, None)
        env.pop(neurohub.WORK_VAR, None)
        env.pop(neurohub.ROLE_CONTEXT_VAR, None)
        env.pop(neurohub.SCOPE_VAR, None)
        # the env command may route the lane to another harness profile (a Codex
        # profile on another account); it is an argument, not session env
        profile = env.pop(runner_env.PROFILE_VAR, "")
        routed = env.pop(runner_env.HARNESS_VAR, "") or r.agent.harness
        harness = routed if (routed == r.agent.harness or routed in r.alt_adapters) else r.agent.harness
        target = r.adapter_for(harness)
        if not hasattr(target, "profile"):
            return env, harness, None
        return env, harness, profile or getattr(target, "_base_profile", target.profile)

    def apply_env(self, env: dict[str, str], task_route: str = "", *, task_id: str = "") -> dict[str, str]:
        """Take a read env for the lane: the harness and profile it routes to are set on the shared adapter
        (quick; the slow part is ``_read_env``)."""
        r = self.runner
        r._api_routed = str(env.get(api_mode.PROFILE_VAR, "") or "")
        neurohub_vars = (neurohub.ACCOUNT_VAR, neurohub.PILOT_VAR, neurohub.ROUTE_GENERATION_VAR,
                         neurohub.TEXT_RULE_VAR, neurohub.WORK_VAR, neurohub.ROLE_CONTEXT_VAR)
        neurohub_env = {k: env[k] for k in neurohub_vars if k in env}
        env, harness, profile = self._call("_route_env", self.route_env, env)
        if task_route:
            # per-card route: the permitted alt harness with its configured base profile, never the env's
            harness = task_route
            target = r.adapter_for(harness)
            profile = getattr(target, "_base_profile", getattr(target, "profile", None))
        if neurohub.account_ref(harness, neurohub_env):
            env.update(neurohub_env)
        task_profile = str(env.get(runner_env.TASK_PROFILE_VAR, "") or "").strip()
        prechange_digest = str(env.get(runner_env.PRECHANGE_DIGEST_VAR, "") or "").strip()
        r._env_task_id = task_id
        if task_id and (task_profile or prechange_digest):
            self._call("_remember_prechange_task", self.remember_prechange_task, task_id, task_profile, prechange_digest, harness)
        r._task_profile = task_profile
        r._prechange_digest = prechange_digest
        r._routed_harness = harness
        r._card_routed = bool(task_route or task_profile)     # the card's own harness/profile, not the lane's
        target = r.adapter_for(harness)
        if hasattr(target, "profile"):
            if not hasattr(target, "_base_profile"):
                target._base_profile = target.profile
            target.profile = profile
        r.agent.env = env
        r.env = runner_env.agent_env(r.agent)
        r.pool.env = r.env
        return r.env

    @staticmethod
    def permission_signature(path: str) -> list:
        """Path metadata and ACLs can wake a hold; unrelated file activity cannot."""
        current = Path(path).absolute()
        paths = list((*reversed(current.parents), current))
        try:
            resolved = current.resolve(strict=False)
            paths.extend(part for part in (*reversed(resolved.parents), resolved) if part not in paths)
        except (OSError, RuntimeError):
            pass
        rows = []
        for part in paths:
            try:
                st = part.lstat()
                row = [str(part), st.st_dev, st.st_ino, st.st_uid, st.st_gid, st.st_mode]
                if sys.platform == "darwin":
                    acl = subprocess.run(["/bin/ls", "-lde", str(part)], capture_output=True,
                                         text=True, timeout=5)
                    # Ignore ls's timestamp/size header; only ACL entries are repair evidence.
                    row.append([line.strip() for line in acl.stdout.splitlines()
                                if re.match(r"^\s*\d+: ", line)])
                elif hasattr(os, "getxattr"):
                    try:
                        row.append(os.getxattr(part, "system.posix_acl_access").hex())
                    except OSError:
                        row.append("")
                rows.append(row)
            except OSError as exc:
                rows.append([str(part), exc.errno])
            except subprocess.SubprocessError as exc:
                rows.append([str(part), type(exc).__name__])
        return rows

    def permission_blocked(self, a: Attempt, what: str) -> bool:
        r = self.runner
        key = "permission_hold:" + what
        mark = r.store.mark(a.agent, a.task_id, key)
        if not mark or not mark[0]:
            return False
        try:
            held = json.loads(mark[0])
            if (not isinstance(held, dict) or not isinstance(held.get("path"), str)
                    or not held["path"] or "\x00" in held["path"]
                    or not isinstance(held.get("signature"), list)):
                raise ValueError("invalid permission hold")
        except (TypeError, ValueError):
            # Legacy/corrupt metadata must not break the per-attempt error boundary.
            r.store.mark(a.agent, a.task_id, key, "")
            return False
        if held.get("attempt") != a.id:
            return False
        if self._call("_permission_signature", self.permission_signature, held["path"]) == held["signature"]:
            return True
        # A changed path permits one normal retry, not a claim that recovery succeeded.
        r.store.mark(a.agent, a.task_id, key, "")
        r.store.event(a.id, "permission_path_changed", what)
        return False

    def guard(self, a: Attempt, what: str, fn) -> None:
        """Error boundary per attempt and step. Repeated failures quarantine the
        step for a growing while (15m, 30m, 1h ... 4h) instead of failing every
        tick (and starving the others); a success clears only its own step."""
        r = self.runner
        key = (a.id, what)
        if what in runner_env.PERMISSION_HOLD_STEPS and self._call("_permission_blocked", self.permission_blocked, a, what):
            return
        deadline = r._quarantine.get(key, 0)
        quarantined = time.monotonic() < deadline
        workspace_wake = what in ("wake", "merge-job-wake") and a.state == "waiting" and bool(a.workspaces)
        held = r._checkpoint_quarantine.get(key) if quarantined and workspace_wake else None
        if quarantined and (not held or held["deadline"] != deadline):
            return
        finished_window = ""
        try:
            if workspace_wake:
                # Sample the journal before the check, so a finish during a refused capture
                # is still visible on the next pass of either SQLite connection.
                generation = workspace_requests.generation(a)
                finished_window = maintenance.latest_finished(r.store, a.id, generation)
                if quarantined:
                    if (held["generation"] != generation or not finished_window
                            or finished_window == held["maintenance_finish"]):
                        return
                    del r._checkpoint_quarantine[key]
                    del r._quarantine[key]
            fn(a)
            r._errors.pop(key, None)
            r._strikes.pop(key, None)
            r._checkpoint_quarantine.pop(key, None)
        except runner_env.LockLost as e:
            # the attempt already ended failed for its lost lock; not a failure of this step
            log.info("%s: %s #%s stopped: %s", r.agent.name, what, a.task8, e)
            r._errors.pop(key, None)
        except Exception as e:
            if (what in runner_env.PERMISSION_HOLD_STEPS
                    and isinstance(e, PermissionError) and e.filename):
                path = str(Path(e.filename).absolute())
                held = {"attempt": a.id, "path": path, "signature": self._call("_permission_signature", self.permission_signature, path)}
                try:
                    r.store.mark(a.agent, a.task_id, "permission_hold:" + what, json.dumps(held))
                    r.store.update(a, note=f"workspace permission held ({what}): {path}"[:500])
                    r.store.event(a.id, "workspace_permission_hold", f"{what}: {path}"[:500])
                except sqlite3.Error as err:      # not held: counted below as an ordinary failure
                    log.warning("%s: %s #%s permission hold not recorded: %s", r.agent.name, what, a.task8, err)
                else:
                    log.warning("%s: %s #%s permission held; repair exact path %s",
                                r.agent.name, what, a.task8, path)
                    return
            n = r._errors.get(key, 0) + 1
            r._errors[key] = n
            log.warning("%s: %s #%s failed (%d): %s", r.agent.name, what, a.task8, n, e)
            r._step_event(a, f"error:{what}", str(e)[:500])
            if n >= 3:
                strikes = r._strikes.get(key, 0)
                r._strikes[key] = strikes + 1
                r._errors.pop(key, None)
                hold = min(900 * 2 ** strikes, 14400)
                r._quarantine[key] = time.monotonic() + hold
                r._checkpoint_quarantine.pop(key, None)
                if isinstance(e, workspace_mod.CheckpointSuspendError) and e.binding.get("generation"):
                    r._checkpoint_quarantine[key] = {**e.binding, "deadline": r._quarantine[key],
                                                        "resume_hold": r._resume_hold.get(a.id),
                                                        "maintenance_finish": finished_window,
                                                        "cause": str(e)[:300]}
                r._step_event(a, f"quarantine:{what}", f"{hold}s after repeated failure: {str(e)[:300]}")
                try:
                    self._call("_notice_retained_lease", self._ws_coord().notice_retained_lease, a, what, e)
                except sqlite3.Error as err:
                    log.warning("%s: %s #%s retained-lease notice skipped: %s", r.agent.name, what, a.task8, err)

    def gate_decision_for(self, task: dict | None, consume: bool = False, attempt_id: str = "") -> str:
        r = self.runner
        return gate_owner.claim_decision(r, task, consume, attempt_id)

    @staticmethod
    def park_label(task: dict | None) -> str:
        """The card's ``park:*`` label, or "". The start path holds such a card (static_skip_reason);
        the turn end and the resume path read the same label, so a parked card is never run again by
        an ``↻ NEXT``, a reprompt or a wake."""
        for label in (task or {}).get("labels") or []:
            if isinstance(label, str) and label.startswith(runner_env.PARK_PREFIX):
                return label
        return ""

    def park(self, a: Attempt, task: dict, label: str, where: str) -> None:
        """Close the attempt of a parked card and keep its session for the return: the loss note is the
        one a status roundtrip writes, so removing the label lets the ordinary start resume the same
        session once (``_ownership_return_verdict``). Not a missing outcome: parking is the outcome."""
        r = self.runner
        self._call("_note_ownership_loss", self._ws_coord().note_ownership_loss, a, task)
        r.store.event(a.id, "parked", json.dumps({"label": label, "at": where}))
        log.info("%s: #%s held: label %s (%s: attempt closed, session kept)", r.agent.name, a.task8, label, where)
        self._call("_finish", self._life_coord().finish, a, "completed", f"parked: label {label}")

    def schedule_hold_reason(self, a: Attempt, task: dict | None, owner_turn: bool = False) -> str:
        """``start_after <when>`` (the start path's own words, ``start_after_hold``) while the card carries
        a future start_after that no wait of this runner set, else "". The start path holds such a card;
        the turn end, the resume path and the start after checkout read the same date, so a card someone
        scheduled is not run before its date by an ``↻ NEXT``, a reprompt, a wake or a selection that read
        the card before the date was written. The runner's own time wait (this attempt's,
        another attempt's, or one whose clear is still being retried; the moment and, when known, the
        receipt of its write, ``same_schedule``) is no hold: its end takes it back.
        ``owner_turn``: the turn is a gate owner's answer (``_gate_decision``), which the start path admits
        past a schedule too."""
        r = self.runner
        if not task:
            return ""
        reason = selection_mod.start_after_hold(dict(task, _gate_decision="admitted" if owner_turn else None), store_mod.now())
        if not reason:
            return ""
        if effects_mod.own_schedule_of(task, a.wait) or r.effects.runner_schedule_of(a.task_id, task):
            return ""
        return reason

    def schedule_hold(self, a: Attempt, task: dict, reason: str, where: str) -> None:
        """Close the attempt of a card held by someone's future start_after and keep its session, as
        ``_park`` does for a label: the card keeps its status, nothing is cleared or counted, and after
        the date the ordinary start resumes the same session once (``_ownership_return_verdict``)."""
        r = self.runner
        self._call("_note_ownership_loss", self._ws_coord().note_ownership_loss, a, task)
        r.store.event(a.id, "schedule_held", json.dumps({"reason": reason, "at": where}))
        log.info("%s: #%s held: %s (%s: attempt closed, session kept)", r.agent.name, a.task8, reason, where)
        self._call("_finish", self._life_coord().finish, a, "completed", f"held: {reason}")

    def auth_profile_id(self, harness: str, env: dict[str, str]) -> str:
        r = self.runner
        if harness == "claude":
            return auth.profile_id(env, r.agent.profile_dir)
        if harness == "codex":
            adapter = r.adapter_for("codex")
            adapter = getattr(adapter, "base", adapter)     # the interactive wrapper keeps the real adapter here
            return auth.codex_profile_id(env, str(getattr(adapter, "profile", "") or ""))
        if harness == "agy":
            return auth.agy_profile_id(env)
        account = neurohub.account_ref(harness, env)
        return hashlib.sha256(f"neurohub:{account}".encode()).hexdigest()[:32] if account else ""

    def auth_blocked(self, a: Attempt, env: dict[str, str]) -> str:
        r = self.runner
        routed = r._routed_harness
        profile = self._call("_auth_profile_id", self.auth_profile_id, routed, env)
        unknown = self._marks().get(AUTH_UNKNOWN, a.task_id) or {}
        unrecorded = unknown.get("profile", "") if unknown.get("attempt") == a.id else ""
        return (unrecorded if routed in runner_env.AUTH_HARNESSES and unrecorded and auth.held(r.store, unrecorded) else
                profile if profile and auth.held(r.store, profile) else "")

    def launch_ready(self, a: Attempt, env: dict[str, str], expect: tuple[str, ...]) -> bool:
        """Filesystem observation only; no child, provider call or new attempt on a hold."""
        r = self.runner
        adapter = r.task_adapter(r._routed_harness, a.task_id)
        binary = adapter.binary
        additional_binaries = ()
        required_files = (Path(__file__).with_name("spawn_gate.py"),)
        additional_binaries = (sys.executable,)
        if isinstance(adapter, interactive.InteractiveAdapter):
            # argv[0] is the Python driver; it later execs tmux and the wrapped harness.
            binary = adapter.python
            additional_binaries = (adapter.base.binary, adapter.tmux)
            required_files = (interactive.DRIVER,)
        observation = launch_readiness.check(
            binary, r.agent.profile_dir, env,
            additional_binaries=additional_binaries, required_files=required_files)
        mark_store = self._marks()
        if observation.state in ("ready", "exec-required"):
            if mark_store.is_set(LAUNCH_READINESS_HOLD, a.task_id):
                held = mark_store.get(LAUNCH_READINESS_HOLD, a.task_id) or {}
                if held.get("state") == "exec-denied":
                    # Static success cannot erase an authoritative exec refusal.
                    # Only changed executable/cwd facts permit one ordinary retry.
                    if held.get("fingerprint") == observation.fingerprint:
                        self._call("_release_gate", self.release_gate, a, "launch-readiness-held")
                        self._call("_release_checkout", self._ws_coord().release_checkout, a)
                        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS,
                                              str(held.get("reason") or "launch readiness denied"))
                        return False
                    return True  # clear only after the actual Popen succeeds
                mark_store.clear(LAUNCH_READINESS_HOLD, a.task_id)
                r.store.event(a.id, "launch_readiness_restored", observation.fingerprint)
            return True
        return self._call("_hold_launch_readiness", self.hold_launch_readiness, a, observation, expect)

    def hold_launch_readiness(self, a, observation, expect):
        r = self.runner
        mark_store = self._marks()
        payload = dataclasses.asdict(observation)
        previous = mark_store.get(LAUNCH_READINESS_HOLD, a.task_id)
        note = "launch readiness " + observation.state + ": " + observation.reason
        # An unchanged local hold writes no repeated state/event on normal admission.
        if previous != payload or a.state != "ready" or a.note != note:
            if not r.life.to_ready(a, marks=LAUNCH_READINESS_HOLD.as_mark(payload), expect=expect,
                                     pid=0, stamp="", note=note):
                return False
            r.store.event(a.id, "launch_readiness_held", observation.state + ":" + observation.reason)
        self._call("_release_gate", self.release_gate, a, "launch-readiness-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, note)
        return False

    def neurohub_rule_eligible(self, task_id: str, mode: str = "work") -> bool:
        """Fresh, fail-closed scope evidence for the start gate; never paid admission."""
        r = self.runner
        if not r.agent.neurohub_text_tasks or not r.agent.api_optin or mode != "work":
            return False
        try:
            task = r._task(task_id)
            if not r._still_ours(task, mode) or task.get("human_gate"):
                return False
            labels = task.get("labels")
            if (not isinstance(labels, list) or not all(isinstance(x, str) for x in labels)
                    or neurohub.TEXT_LABEL not in labels or "runner:workspace-required" in labels
                    or "kind:code" in labels):
                return False
            links = r.mesh.vcs_links(task_id)
            if not isinstance(links, list) or links:
                return False
            receipt = self._marks().get(NEUROHUB_TEXT_RULE, task_id)
            for previous in r.store.on_task(task_id):
                if previous.agent != r.agent.name:
                    return False
                if (previous.mode != "work" or previous.workspaces
                        or r.pool.leased_to(previous.id) or r.pool._checkpoint_rows(previous.id)):
                    return False
                if (previous.turns or previous.log_path) and receipt != previous.id:
                    return False
            return True
        except (MeshError, OSError, ValueError, TypeError):
            return False

    def neurohub_work_rule_eligible(self, task_id: str, mode: str,
                                     attempt: Attempt | None = None) -> bool:
        """New intake, existing paid scope, or the exact turn routed after release."""
        r = self.runner
        if (not r.agent.neurohub_work_tasks or not r.agent.api_optin
                or mode not in ('work', 'review', 'source-review')):
            return False
        try:
            task = r._task(task_id)
            if not r._still_ours(task, mode) or task.get('human_gate'):
                return False
            neurohub.payment_context(task, r.mesh.vcs_links(task_id))
            receipt = self._marks().get(NEUROHUB_WORK_RULE, task_id)
            for previous in r.store.on_task(task_id):
                if previous.agent != r.agent.name:
                    if previous.state in store_mod.OPEN:
                        return False
                    continue
                if previous.mode != mode:
                    return False
                # Checkout paths can remain on an aborted row even when the agent never started.
                if (previous.turns or previous.log_path or previous.source_read_at
                        or previous.state in ('unknown', 'archived-unknown')
                        or (previous.workspaces and previous.state != 'aborted')
                        or r.pool.leased_to(previous.id) or r.pool._checkpoint_rows(previous.id)):
                    marked = (receipt == previous.id
                              or bool(r.store.mark(r.agent.name, task_id, f'neurohub_work_rule:{previous.id}')))
                    if not marked:
                        if (r._limit_router is None or mode != "work" or attempt is None
                                or attempt.id != previous.id or attempt.turns != previous.turns):
                            return False
                        routed = r.store.mark(r.agent.name, task_id,
                                                 f"limit_routed_work:{previous.id}")
                        if not routed:
                            return False
                        if routed[0] != str(previous.turns):
                            intent = previous.wait.get("interactive_prompt_intent")
                            if (previous.state != "ready" or not isinstance(intent, dict)
                                    or intent.get("retryable") is not True
                                    or attempt.wait.get("interactive_prompt_intent") != intent
                                    or routed[0] != self._call("_limit_prompt_retry_key", self.limit_prompt_retry_key, intent, previous.turns + 1)):
                                return False
            return True
        except (MeshError, OSError, ValueError, TypeError):
            return False

    def neurohub_work_scope(self, a: Attempt, env: dict) -> bool:
        r = self.runner
        return neurohub_work_mod.scope_allowed(r, a, env)

    def neurohub_text_scope(self, a: Attempt, task: dict, env: dict) -> bool:
        """The operator's fresh exact-card pilot grant permits only empty Git scope.

        The account hook validates the private grant's lane, card, harness and expiry.
        Labels alone never grant this scope. An unreadable intent holds this card,
        and existing repository evidence is retained for ordinary recovery.
        """
        r = self.runner
        harness = r._routed_harness
        if self._call("_neurohub_work_scope", self.neurohub_work_scope, a, env):
            return False
        if (harness not in neurohub.HARNESSES or not r.agent.api_optin
                or not neurohub.account_ref(harness, env) or env.get(neurohub.PILOT_VAR) != "1"):
            return False
        if env.get(neurohub.TEXT_RULE_VAR) == "1":
            if harness not in neurohub.WORK_HARNESSES or not self._call("_neurohub_rule_eligible", self.neurohub_rule_eligible, a.task_id, a.mode):
                raise TaskEnvHeld("NeuroHub text rule no longer admits this request")
        if (env.get("MESH_RUNNER_TASK") != a.task_id or task.get("id") != a.task_id
                or env.get("MESH_RUNNER_LANE") != r.agent.name
                or not neurohub.route_generation(env)):
            raise TaskEnvHeld("NeuroHub text scope requires a fresh exact-card pilot grant")
        labels = task.get("labels")
        if (a.mode != "work" or not isinstance(labels, list)
                or not all(isinstance(label, str) for label in labels)
                or "runner:workspace-required" in labels):
            raise TaskEnvHeld("NeuroHub text scope refuses a repository-required request")
        try:
            links = r.mesh.vcs_links(a.task_id)
        except (MeshError, OSError):
            raise TaskEnvHeld("NeuroHub text scope requires readable repository intent") from None
        if not isinstance(links, list) or links:
            raise TaskEnvHeld("NeuroHub text scope requires empty repository intent")
        if (a.workspaces or r.pool.leased_to(a.id) or r.pool._checkpoint_rows(a.id)
                or self._call("_previous_workspaces", self._ws_coord().previous_workspaces, a) or self._call("_turn_cap_carry", self._ws_coord().turn_cap_carry, a.task_id, a.id)[1]
                or any(previous.agent == r.agent.name and previous.id != a.id
                       and (r.pool.leased_to(previous.id) or r.pool._checkpoint_rows(previous.id))
                       for previous in r.store.on_task(a.task_id))):
            raise TaskEnvHeld("NeuroHub text scope refuses existing repository evidence")
        if env.get(neurohub.TEXT_RULE_VAR) == "1":
            self._marks().set(NEUROHUB_TEXT_RULE, a.id, a.task_id)
        return True

    def workspace_free_candidate(self, task: dict, mode: str) -> bool:
        """A full Git pool must not hide an exact-card text pilot from admission.

        This only admits a candidate to the normal start gates. The fresh scope
        check after reserve and checkout still decides whether any lease is allowed.
        """
        r = self.runner
        if workspace_scope.metadata_only(task, mode):
            return True
        if mode != "work" or not r.agent.api_optin:
            return False
        task_id = task.get("id", "")
        updated_at = str(task.get("updated_at") or "")
        cache_key = (task_id, updated_at, r._routed_harness)
        cache = getattr(r, "_workspace_free_cache", None)
        if cache is None:
            cache = {}
            r._workspace_free_cache = cache
        now_mono = time.monotonic()
        cached = cache.get(cache_key)
        if cached is not None and now_mono < cached[1]:
            return cached[0]
        try:
            env = self._call("_read_env", self.read_env, task_id, reason="workspace-probe")
        except TaskEnvHeld:
            if len(cache) > 512:
                cache.clear()
            cache[cache_key] = (False, now_mono + start_gate_mod.GATE_HOLD_SECONDS)
            return False
        except (RuntimeError, OSError, subprocess.SubprocessError):
            return False
        harness = env.get(runner_env.HARNESS_VAR) or r.agent.harness
        result = bool(neurohub.account_ref(harness, env) and env.get(neurohub.PILOT_VAR) == "1"
                      and neurohub.route_generation(env) and env.get("MESH_RUNNER_TASK") == task_id
                      and env.get("MESH_RUNNER_LANE") == r.agent.name)
        if len(cache) > 512:
            cache.clear()
        cache[cache_key] = (result, now_mono + start_gate_mod.GATE_HOLD_SECONDS)
        return result

    def neurohub_route_changed(self, a: Attempt, env: dict) -> bool:
        """Check the paid reservation and preserve existing Kimi attempt ownership."""
        r = self.runner
        gate = self._call("_gate_of", self.gate_of, a)
        account = neurohub.account_ref(r._routed_harness, env)
        if (account == neurohub.KIMI_ACCOUNT or a.harness == "pi") and (a.turns or a.session_id):
            previous = turn_usage.pi_launch_account(r.store, a)
            if account != previous and neurohub.KIMI_ACCOUNT in (account, previous):
                return True
        if (gate.get("RES_TASK_ROUTE") not in neurohub.PROFILE_REFS
                and gate.get("RES_PROFILE") not in neurohub.PROFILE_REFS
                and a.id not in r._neurohub_admits):
            return False
        generation = neurohub.route_generation(env)
        profile = f"{account}/api"
        return (not account or not generation or gate.get("RES_PROFILE") != profile
                or gate.get("RES_TASK_ROUTE") != profile or gate.get("RES_TASK_ROUTE_GENERATION") != generation)

    @staticmethod
    def is_prechange_gate(gate: dict | None) -> bool:
        """True when gate reservation carries any task-scoped PRE-CHANGE marker."""
        if not isinstance(gate, dict):
            return False
        return any(
            str(gate.get(k) or "").strip()
            for k in ("RES_PRECHANGE_PROFILE", "RES_PRECHANGE_HARNESS", "RES_PRECHANGE_DIGEST")
        )

    def remember_prechange_v2_known(self, task_id: str) -> None:
        r = self.runner
        if not task_id:
            return
        store = getattr(r, "store", None)
        if store is not None:
            mark_store = self._marks(store)
            if not mark_store.get(PRECHANGE_KNOWN, task_id):
                mark_store.set(PRECHANGE_KNOWN, True, task_id)

    def has_durable_prechange_mark(self, task_id: str) -> bool:
        """True when in-memory or SQLite marks classify ``task_id`` as typed PRE-CHANGE v2."""
        r = self.runner
        if not task_id:
            return False
        if task_id in (getattr(r, "_prechange_tasks", None) or {}):
            return True
        store = getattr(r, "store", None)
        if store is None:
            return False
        mark_store = self._marks(store)
        agent_name = getattr(getattr(r, "agent", None), "name", "")
        if agent_name:
            if mark_store.is_set(PRECHANGE_TASK, task_id, agent=agent_name):
                return True
            gate_doc = mark_store.get(GATE, task_id, agent=agent_name)
            if gate_doc and self._call("_is_prechange_gate", self.is_prechange_gate, gate_doc):
                return True
        if mark_store.get(PRECHANGE_KNOWN, task_id) or mark_store.is_set(PRECHANGE_TASK_WIDE, task_id):
            return True
        if hasattr(store, "mark_holders"):
            if mark_store.has_holders(PRECHANGE_TASK, task_id):
                return True
            for gate_doc in mark_store.holders(GATE, task_id).values():
                if self._call("_is_prechange_gate", self.is_prechange_gate, gate_doc):
                    return True
        return False

    def remember_prechange_task(self, task_id: str, profile: str = "", digest: str = "",
                                 harness: str = "", mode: str = "") -> None:
        r = self.runner
        if not task_id or mode == "work":
            return
        tasks = getattr(r, "_prechange_tasks", None)
        if tasks is None:
            tasks = {}
            r._prechange_tasks = tasks
        tasks[task_id] = digest or profile or harness or tasks.get(task_id) or "1"
        if getattr(r, "store", None) is not None and getattr(r, "agent", None) is not None:
            payload = json.dumps({"digest": digest, "profile": profile, "harness": harness}, sort_keys=True)
            mark_store = self._marks()
            if mark_store.get(PRECHANGE_TASK, task_id) != payload:
                mark_store.set(PRECHANGE_TASK, payload, task_id)
        self._call("_remember_prechange_v2_known", self.remember_prechange_v2_known, task_id)

    def prechange_task_status(self, task_id: str, mode: str = "", *,
                               task: dict | None = None,
                               comments: list[dict] | None = None) -> tuple[str, str]:
        """Classify ``task_id`` as ('yes' | 'no' | 'unknown', reason) for typed PRE-CHANGE."""
        r = self.runner
        if mode == "work" or not task_id:
            return "no", ""
        mesh = getattr(r, "mesh", None)
        route = prechange_verdict.RouteLookup()
        if mode == "review":
            home = prechange_verdict.resolve_home(getattr(r, "cfg", None), task=task)
            route = prechange_verdict.lookup_route(task_id, home, mesh)
            if route.error:
                return "unknown", route.error
            if route.inactive and route.closed_at is None:
                return "no", ""
            if comments is None:
                if mesh is None:
                    return "unknown", "prechange task state unavailable: Mesh client missing"
                try:
                    comments = mesh.comments(task_id)
                    if isinstance(comments, list) and len(comments) >= 20 and hasattr(mesh, "comments_all") and (
                        route.record is not None or not prechange_verdict.has_prechange_marker(comments)
                    ):
                        comments = mesh.comments_all(task_id)
                except MeshError:
                    return "unknown", "prechange task state unavailable: Mesh comments unreadable"
            if not isinstance(comments, list):
                return "unknown", "prechange task state unavailable: Mesh comments unreadable"
            if route.inactive:
                if prechange_verdict.has_prechange_marker(route.stage_comments(comments)):
                    return "unknown", "prechange route has not been published for the new stage"
                return "no", ""
            has_marker = prechange_verdict.has_prechange_marker(comments)
            durable_v2 = self._call("_has_durable_prechange_mark", self.has_durable_prechange_mark, task_id) or route.known
            if not has_marker and route.record is None and not durable_v2:
                return "no", ""
            if task is None and mesh is not None:
                try:
                    task = r._task(task_id)
                except MeshError:
                    return "unknown", "prechange task state unavailable: Mesh task unreadable"
            if mesh is not None and task and prechange_verdict.has_mr_review_result(task, comments, route):
                try:
                    links = mesh.vcs_links(task_id)
                except MeshError:
                    return "unknown", "prechange task state unavailable: Mesh MR links unreadable"
                if any(link.get("provider") == "gitlab"
                       and link.get("link_type") in merge_order.PR_TYPES
                       and link.get("status") in ("open", "opened")
                       and wake_mod.GITLAB_MR_URL.fullmatch(str(link.get("url") or ""))
                       for link in links if isinstance(link, dict)):
                    return "no", ""
        if task_id in (getattr(r, "_prechange_tasks", None) or {}):
            return "yes", ""
        if getattr(r, "store", None) is not None and getattr(r, "agent", None) is not None:
            mark_store = self._marks()
            if mark_store.is_set(PRECHANGE_TASK, task_id):
                return "yes", ""
            gate_doc = mark_store.get(GATE, task_id)
            if gate_doc and self._call("_is_prechange_gate", self.is_prechange_gate, gate_doc):
                return "yes", ""
        if mode != "review":
            return "no", ""
        route_record = route.record
        agent_name = getattr(getattr(r, "agent", None), "name", "")
        me_id = (getattr(r, "me", None) or {}).get("id", "")
        if isinstance(route_record, dict):
            if route_record.get("lane") == agent_name or (me_id and route_record.get("agent_id") == me_id):
                self._call("_remember_prechange_task", self.remember_prechange_task,
                    task_id,
                    str(route_record.get("profile_id") or ""),
                    str(route_record.get("prechange_digest") or ""),
                    str(route_record.get("harness") or ""),
                    mode,
                )
                return "yes", ""
        contract, result_comment, contract_err = prechange_verdict.extract_contract_with_comment(
            comments, task=task, route_record=route_record,
        )
        is_legacy_v1 = bool(contract is not None and contract_err == "v1"
                            and route_record is None and not durable_v2)
        if is_legacy_v1:
            return "no", ""
        if (isinstance(route_record, dict)
                or (isinstance(contract, dict) and contract.get("version") == 2)):
            self._call("_remember_prechange_v2_known", self.remember_prechange_v2_known, task_id)
        is_author = bool(isinstance(route_record, dict) and me_id and route_record.get("author_id") == me_id)
        if is_author:
            valid = any(
                prechange_verdict.validate_verdict(
                    None if contract_err else contract, route_record, c,
                    task=task, result_comment=result_comment, store_error=contract_err,
                )[0]
                for c in reversed(comments or ()) if isinstance(c, dict)
            )
            return ("no", "") if valid else ("yes", "")
        if me_id and not (isinstance(task, dict) and task.get("pre_review_assignee_id") == me_id):
            self._call("_remember_prechange_task", self.remember_prechange_task,
                task_id,
                str((route_record or {}).get("profile_id") or ""),
                str((route_record or {}).get("prechange_digest") or ""),
                str((route_record or {}).get("harness") or ""),
                mode,
            )
        return "yes", ""

    def is_prechange_task(self, task_id: str, mode: str = "", *,
                           task: dict | None = None, comments: list[dict] | None = None) -> bool:
        """True when ``task_id`` is a typed PRE-CHANGE review (or its state could not be verified)."""
        return self._call("_prechange_task_status", self.prechange_task_status, task_id, mode, task=task, comments=comments)[0] != "no"

    def prechange_env_mismatch(self, gate: dict | None, env: dict[str, str] | None, harness: str,
                                *, task_id: str = "", mode: str = "") -> str:
        """Task-scoped PRE-CHANGE binding must match between gate reservation and launch env."""
        r = self.runner
        gate = gate or {}
        env = env or {}
        exp_profile = str(gate.get("RES_PRECHANGE_PROFILE") or "").strip()
        exp_harness = str(gate.get("RES_PRECHANGE_HARNESS") or "").strip()
        exp_digest = str(gate.get("RES_PRECHANGE_DIGEST") or "").strip()
        got_profile = str(env.get(runner_env.TASK_PROFILE_VAR) or "").strip()
        got_digest = str(env.get(runner_env.PRECHANGE_DIGEST_VAR) or "").strip()
        has_gate = self._call("_is_prechange_gate", self.is_prechange_gate, gate)
        env_task_id = str(getattr(r, "_env_task_id", "") or "")
        in_mem_known = (not task_id or not env_task_id) and bool(
            str(getattr(r, "_prechange_digest", "") or "").strip()
            or str(getattr(r, "_task_profile", "") or "").strip()
        )
        if not has_gate:
            if got_profile or got_digest:
                return "prechange task env lacks matching gate reservation"
            if in_mem_known and mode != "work":
                return "prechange task lacks matching gate reservation"
            if task_id:
                status, reason = self._call("_prechange_task_status", self.prechange_task_status, task_id, mode)
                if status == "unknown":
                    return reason or "prechange task state unavailable"
                if status == "yes":
                    return "prechange task lacks matching gate reservation"
            return ""
        if not (exp_profile and exp_harness and exp_digest):
            return "incomplete prechange gate binding"
        permitted = {r.agent.harness, *getattr(r, "alt_adapters", {})}
        if exp_harness not in permitted:
            return f"prechange harness not permitted: {exp_harness}"
        if harness != exp_harness:
            return f"prechange harness mismatch: {harness} != {exp_harness}"
        if got_profile != exp_profile:
            return f"prechange profile mismatch: {got_profile or 'none'} != {exp_profile}"
        if got_digest != exp_digest:
            return "prechange digest mismatch"
        return ""

    def hold_task_env(self, a: Attempt, note: str, expect: tuple[str, ...], *, profile: str = "") -> None:
        r = self.runner
        task_env_hold.hold(r, a, note, expect, profile=profile)

    def api_cfg(self) -> api_mode.ApiConfig:
        r = self.runner
        return r.cfg.api or api_mode.ApiConfig()

    def api_ledger(self) -> api_mode.Ledger:
        r = self.runner
        cfg = self._call("_api_cfg", self.api_cfg)
        ledger = getattr(r, "_ledger", None)
        if ledger is None or ledger.path != cfg.ledger:
            ledger = r._ledger = api_mode.Ledger(cfg.ledger or r.cfg.state_dir / "api-spend.sqlite", cfg.pools)
        return ledger

    def api_route(self, a: Attempt, routed: str):
        """This turn's API route (api_mode.Route), None for the subscription, or False when the start is
        held for a permitted API route that cannot run here (the reason is the attempt's note)."""
        r = self.runner
        try:
            route = api_mode.select(r.agent, r._api_routed, self._call("_api_cfg", self.api_cfg))
            if route is None:
                return None
            if (routed != "claude" or r.launch_mode != "headless"
                    or isinstance(r.adapter_for(routed), interactive.InteractiveAdapter)):
                raise api_mode.Refused("api_requires_headless")
            return route
        except api_mode.Refused as exc:
            if exc.fallback:
                # the route is not permitted for this lane: its subscription, as before
                log.info("%s: #%s API route ignored (%s); subscription", r.agent.name, a.task8, exc.reason)
                r.store.event(a.id, "api_route_ignored", exc.reason)
                return None
            log.warning("%s: #%s API turn held: %s", r.agent.name, a.task8, exc.reason)
            r.store.event(a.id, "api_refused", exc.reason)
            self._call("_release_gate", self.release_gate, a, "api-held")
            self._call("_release_checkout", self._ws_coord().release_checkout, a)
            r.life.to_ready(a, pid=0, stamp="", note=f"API turn refused: {exc.reason}")
            self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, f"API turn refused: {exc.reason}")
            return False

    def api_unspent(self, a: Attempt, key: str) -> None:
        """No child ran: the reservation is returned and the same turn may reserve again."""
        r = self.runner
        if not key:
            return
        try:
            self._call("_api_ledger", self.api_ledger).release(key)
        except api_mode.Refused as exc:
            log.warning("%s: #%s API reservation not returned: %s", r.agent.name, a.task8, exc.reason)
        self._marks().clear(API_SPEND, a.task_id)

    def settle_api(self, a: Attempt, r: TurnResult, base: float | None = None) -> None:
        """An API turn ended: its pool is charged the turn's own cost, ``total_cost_usd`` minus ``base``,
        the session total before this turn (turn_cost: a resumed Claude session reports its running
        total); the whole reservation when the turn reported none. Idempotent: a settled reservation
        stays as it is."""
        runner = self.runner
        mark_store = self._marks()
        rec = mark_store.get(API_SPEND, a.task_id)
        if not rec or rec.get("attempt") != a.id or not rec.get("key"):
            return
        cost = r.cost_usd if r.finished else None
        spent = api_mode.turn_spend(cost, base)
        try:
            charged = self._call("_api_ledger", self.api_ledger).settle(rec["key"], spent, "total_cost_usd_delta")
        except api_mode.Refused as exc:
            log.warning("%s: #%s API spend not settled: %s", runner.agent.name, a.task8, exc.reason)
            return                                   # the mark stays: the next settle tries again
        mark_store.clear(API_SPEND, a.task_id)
        if charged is not None:
            runner.store.event(a.id, "api_spend", json.dumps(
                {"key": rec["key"], "charged_usd": api_mode.fmt(charged), "total_cost_usd": cost,
                 "session_base_usd": base, "api_key_source": r.api_key_source}))
            log.info("%s: #%s API turn charged $%s to %s (apiKeySource %s)", runner.agent.name, a.task8,
                     api_mode.fmt(charged), ",".join(rec.get("pools") or ()), r.api_key_source or "?")

    def auth_hold_attempt(self, a: Attempt, profile: str) -> None:
        """Preserve work, release writer authority and leave a diagnostic local hold."""
        r = self.runner
        self._call("_release_gate", self.release_gate, a, "auth-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        note = f"authentication held for profile {profile}"
        r.life.to_ready(a, pid=0, stamp="", note=note)
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, note)

    def disk_hold_attempt(self, a: Attempt, seconds: float | None = None, reason: str = "") -> None:
        """Return writer authority without changing work, readiness or WAIT context."""
        if seconds is None:
            seconds = start_gate_mod.GATE_HOLD_SECONDS
        self._call("_release_gate", self.release_gate, a, "disk-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + seconds, reason or "host capacity held")

    def record_authentication_failure(self, a: Attempt, auth_only: bool, verification: bool = False) -> str:
        """Record the exact profile that produced the terminal auth failure.

        This is deliberately separate from holding the attempt: the task may
        have left our ownership/status while the child process was running.
        """
        r = self.runner
        mark_store = self._marks()
        launch = mark_store.get(AUTH_LAUNCH, a.task_id) or {}
        profile = launch.get("profile", "")
        account = launch.get("account") if isinstance(launch.get("account"), str) else ""
        if (launch.get("attempt") != a.id or launch.get("turn") != a.turns
                or not isinstance(profile, str) or not auth.PROFILE.fullmatch(profile)):
            # Upgraded while an older runner's process was already running: no
            # evidence of that process's profile. Hold this attempt conservatively;
            # never quarantine a guessed/current account in its place.
            profile = hashlib.sha256(f"unrecorded:{a.id}".encode()).hexdigest()[:32]
            mark_store.set(AUTH_UNKNOWN, {"attempt": a.id, "profile": profile}, a.task_id)
        auth.hold(r.store, profile, verification=verification, account=account)
        r.store.event(a.id, "auth_failed", str(a.turns))
        if verification:
            r.store.event(a.id, "verification_required", str(a.turns))
        if auth_only:
            r.store.event(a.id, "auth_only_turn", str(a.turns))
        return profile

    def outage_paused(self) -> bool:
        """Every start waits while several lanes fail on the provider at once."""
        until = self._marks().get(OUTAGE_PAUSE_UNTIL)
        return until is not None and store_mod.now() < until

    def provider_outage(self, a: Attempt, task: dict, public_error: str, fleet_pause: bool = True) -> None:
        """A provider outage is neither a failed turn nor a start: back off and retry the same
        attempt, give up only after the outage has lasted ``provider_outage_giveup_minutes``.
        ``fleet_pause=False`` (a host egress failure of one harness) never pauses other lanes' starts."""
        r = self.runner
        name, tid = r.agent.name, a.task_id
        # not a product turn: the turn budget ignores it, like an authentication-only turn
        r.store.event(a.id, "auth_only_turn", str(a.turns))
        r.store.event(a.id, "provider_outage", str(a.turns))
        if not fleet_pause:
            r.store.event(a.id, "egress_outage", str(a.turns))
        mark_store = self._marks()
        began = mark_store.get(OUTAGE_SINCE, tid, agent=name)
        if began is None:
            began = store_mod.now()
            mark_store.set(OUTAGE_SINCE, began, tid, agent=name)
            mark_store.set(OUTAGE_N, 0, tid, agent=name)
        n = mark_store.get(OUTAGE_N, tid, agent=name) + 1
        mark_store.set(OUTAGE_N, n, tid, agent=name)
        lasted = (store_mod.now() - began).total_seconds() / 60
        limit = r.cfg.provider_outage_giveup_minutes
        if limit and lasted >= limit:
            mark_store.clear(OUTAGE_SINCE, tid, agent=name)
            log.warning("%s: #%s provider outage lasted %d min", name, a.task8, lasted)
            self._call("_give_up", self._life_coord().give_up, a, task, f"the provider has failed for {int(lasted)} min: {public_error}")
            return
        delay = min(r.cfg.provider_outage_backoff_cap_seconds,
                    r.cfg.provider_outage_backoff_seconds * 2 ** (n - 1))
        lanes = r.cfg.provider_outage_lanes
        if fleet_pause and lanes and r.store.outage_lanes(store_mod.now() - dt.timedelta(minutes=15)) >= lanes:
            until = store_mod.now() + dt.timedelta(seconds=delay)
            held = mark_store.get(OUTAGE_PAUSE_UNTIL)
            if held is None or held <= store_mod.now():
                log.warning("%s: provider outage on %d+ lanes; starts paused %d s", name, lanes, delay)
            if held is None or until > held:        # a later lane's shorter backoff never shortens the pause
                mark_store.set(OUTAGE_PAUSE_UNTIL, until)
        r.life.to_ready(a, pid=0, stamp="", note="provider outage, retrying")
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + delay, "provider outage, retrying")
        log.info("%s: #%s provider outage (%d in a row); retry in %d s", name, a.task8, n, delay)

    def authentication_failed(self, a: Attempt, profile: str, current_route: bool = False) -> None:
        """``current_route``: ``profile`` comes from the environment just built for this spawn,
        so the lane is on the held profile now (not only when an earlier turn launched)."""
        r = self.runner
        self._call("_auth_hold_attempt", self.auth_hold_attempt, a, profile)
        if self._call("_switch_on_auth", self.switch_on_auth, a, profile, current_route):
            self._call("_clear_resume_hold", self.clear_resume_hold, a.id)  # next turn re-runs every admission/checkpoint gate
            r.store.update(a, note="authentication held; routed to another profile")
            self._call("_signal_auth_hold", self.signal_auth_hold, a, profile, routed=True)
            return
        if not self._call("_signal_auth_hold", self.signal_auth_hold, a, profile, routed=False):
            log.info("%s: #%s authentication held; profile %s (operator already told)",
                     r.agent.name, a.task8, profile)

    def signal_auth_hold(self, a: Attempt, profile: str, routed: bool) -> bool:
        """One operator signal per hold generation and per repeat interval, naming the account:
        a hold met on every admission tick is otherwise only a log line while the lane silently
        spends its fallback account."""
        r = self.runner
        since = self._marks().get(AUTH_HOLD, profile)
        if not since:
            return False
        name = auth.account(r.store, profile) or f"profile {profile}"
        text = (f"[mesh-runner] Login expired: {name}. Lane {r.agent.name} "
                + ("moved to its fallback account and spends it until the login is repaired. "
                   if routed else "is held and does not start work. ")
                + f"Held since {since}. Repair the login, then: mesh-runner clear-auth-hold "
                  f"--config {shlex.quote(r.cfg.config_path or '<runner.toml>')} --profile {profile}")
        return operator_alert.signal(r.store, "auth:" + profile, since, text, r.emit,
                                     incident="auth_hold", lane=r.agent.name,
                                     account=auth.account(r.store, profile), profile=profile,
                                     routed=routed)

    def harness_binary(self, harness: str) -> str:
        r = self.runner
        adapter = r.adapter_for(harness)
        return str(getattr(getattr(adapter, "base", adapter), "binary", "") or "")

    def harness_held(self, a: Attempt, harness: str) -> bool:
        """A launch of a CLI version the provider refuses is not made: same pattern as an
        authentication hold, the attempt keeps its counters and stays ready."""
        r = self.runner
        held = harness_hold.active(r.store, harness, self._call("_harness_binary", self.harness_binary, harness))
        if not held:
            return False
        self._call("_release_gate", self.release_gate, a, "harness-upgrade-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        note = f"{harness} CLI upgrade required; lane held"
        r.life.to_ready(a, pid=0, stamp="", note=note)
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, note)
        self._call("_signal_harness_hold", self.signal_harness_hold, harness, held)
        return True

    def provider_refused(self, a: Attempt, task: dict, category: str) -> None:
        """The provider refused the turn's content (Claude ``stop_reason: refusal``). The same session
        on the same harness is refused again, so it is never resumed there. The card continues in a new session on
        the lane's other harness of the Claude/Codex pair, for this card only and once; without one (or refused
        again after that move) it goes up at once, naming the refusal category. Only the typed category and the
        harness names are written: never the provider's text or the prompt."""
        r = self.runner
        refused = a.harness
        target = runner_env.REFUSAL_COUNTERPART.get(refused, "")
        if target not in ([r.agent.harness] + list(r.alt_adapters)):
            target = ""
        moved = self._marks().get(PROVIDER_REFUSAL_ROUTE, a.task_id)
        if moved:
            target = ""                     # one move per card: a second refusal is no reason to move it back
        r.store.event(a.id, "provider_refusal", json.dumps(
            {"harness": refused, "category": category, "route": target}, sort_keys=True))
        r.emit("provider_refusal", a, harness=refused, category=category, route=target,
                  action="route" if target else "hand_up")
        refusal = f"provider refusal: {category}"
        if target:
            log.info("%s: #%s %s on %s; the card continues on %s", r.agent.name, a.task8, refusal, refused, target)
            # The turn budget ignores the refused turn that moves the card (once per card, so this adds
            # at most one turn): a refusal on the last turn of the budget still gets its one turn there
            # instead of ending as a bare turn cap at the next resume.
            r.store.event(a.id, "auth_only_turn", str(a.turns))
            r.life.to_ready(a, marks=PROVIDER_REFUSAL_ROUTE.as_mark(target), pid=0, stamp="",
                               wake_text=prompts.wake_prompt(task, (
                                   f"the provider refused the previous turn on {refused} ({refusal}); the same "
                                   f"session there would be refused again, so this card continues on {target} "
                                   "in a new session")))
            return
        log.info("%s: #%s %s on %s; no other harness for this card: handed up", r.agent.name, a.task8,
                 refusal, refused)
        self._call("_give_up", self._life_coord().give_up, a, task, f"{refusal} on {refused}: the same session is refused again on this harness and "
                               + ("this card already moved once after a refusal" if moved
                                  else "the lane has no other harness for this card"))

    def harness_upgrade_required(self, a: Attempt, task: dict, text: str) -> None:
        """The provider refused this CLI version: a fault of the host's binary, not a turn.
        Not a turn without an outcome and not a failed turn: the card's counters stay, the
        turn budget ignores it, the lane is held until the binary changes."""
        r = self.runner
        r.store.event(a.id, "auth_only_turn", str(a.turns))       # the turn budget ignores it
        r.store.event(a.id, "harness_upgrade_required", str(a.turns))
        held, _ = harness_hold.hold(r.store, a.harness, self._call("_harness_binary", self.harness_binary, a.harness),
                                    harness_hold.reason(text))
        note = f"{a.harness} CLI upgrade required; lane held"
        r.life.to_ready(a, pid=0, stamp="", note=note)
        self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_gate_mod.GATE_HOLD_SECONDS, note)
        log.warning("%s: #%s %s CLI refused by the provider as outdated; lane held",
                    r.agent.name, a.task8, a.harness)
        self._call("_signal_harness_hold", self.signal_harness_hold, a.harness, held)

    def signal_harness_hold(self, harness: str, held: dict) -> bool:
        r = self.runner
        binary = (held.get("binary") or {}).get("path") or self._call("_harness_binary", self.harness_binary, harness)
        text = (f"[mesh-runner] The provider refuses the installed {harness} CLI as outdated "
                f"({binary}): every lane on it is held, cards keep their place. "
                f"Upgrade the CLI; the hold lifts by itself when the binary changes. "
                f"Provider said: {str(held.get('reason') or '')[:200]}")
        return operator_alert.signal(r.store, "upgrade:" + harness, str(held.get("since") or ""), text,
                                     r.emit, incident="harness_upgrade", harness=harness,
                                     reason=str(held.get("reason") or "")[:300])

    def start_fingerprint(self, harness: str, task_id: str) -> str:
        """The launch configuration of ``harness`` for this card that a host start hold is about
        (``start_hold.fingerprint``): a start's argv without session or working copies, with the card's
        model/effort marks, the native tail of an interactive wrapper; the same on every lane that
        launches the same flags and model."""
        r = self.runner
        adapter = r.task_adapter(harness, task_id)
        try:
            argv = adapter.start_config_argv()
            argv = self._call("_with_override_marks", self._life_coord().with_override_marks, adapter, argv, task_id, harness)
            if isinstance(adapter, interactive.InteractiveAdapter):
                argv = interactive.native_tail(argv)
        except Exception:                       # noqa: BLE001 - an unreadable argv is its own configuration
            argv = []
        return start_hold.fingerprint(harness, argv)

    def start_refusal_held(self, a: Attempt, harness: str) -> bool:
        """Defer a held launch unless a probe slot is available. The card keeps its unsent prompt
        and executor. The actual launch must claim the slot after admission checks."""
        r = self.runner
        if not start_hold.active(r.store, harness):
            return False
        if effort_policy.configured(r.agent.default_effort, r.agent.escalate_effort):
            # the lane policy's effort for this launch is chosen further on and read from a card mark:
            # choose it now, so a launch one level up is a new configuration, not held under the old one
            self._call("_effort_choice", self._life_coord().effort_choice, a, r._comments(a.task_id))
        held = start_hold.covers(r.store, harness, self._call("_start_fingerprint", self.start_fingerprint, harness, a.task_id))
        if not held or start_hold.probe_available(r.store, harness, held):
            return False
        self._call("_release_gate", self.release_gate, a, "harness-start-held")
        self._call("_release_checkout", self._ws_coord().release_checkout, a)
        note = f"{harness} CLI refuses to start on this host; held"
        r.life.to_ready(a, pid=0, stamp="", note=note)
        self._call("_signal_start_hold", self.signal_start_hold, harness, held)
        if self._call("_start_route_off", self.start_route_off, a, harness, held):
            # the next read of the lane's env routes elsewhere: the card goes there now, with its unsent prompt
            self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic(), f"{harness} CLI refuses to start on this host; "
                                                       "the lane's route moved off it")
        else:
            self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + start_hold.PAUSE_SECONDS, note)
        return True

    def record_start_probe(self, a: Attempt, harness: str, since: str) -> None:
        r = self.runner
        raw, record = start_hold.route(r.store, r.agent.name, harness)
        if (record.get("state") == start_hold.RETURNED
                and record.get("since") == since and not getattr(r, "_card_routed", False)):
            start_hold.set_route(r.store, r.agent.name, harness, raw,
                                 {**record, "state": start_hold.PROBING, "cause": "probe", "probe": True,
                                  "task": a.task_id, "at": store_mod.iso()})
        r.store.event(a.id, "start_hold_probe", harness)
        log.info("%s: #%s %s start hold: this launch is the probe", r.agent.name, a.task8, harness)

    def signal_start_hold(self, harness: str, held: dict, reasons: list[str] | None = None) -> int:
        """One operator signal per harness and reason of a start hold, with the CLI's words (the masked
        excerpt kept by the hold). ``reasons``: those to signal (default: all of the hold's; a reason
        signalled already is a no-op). Returns how many this caller signalled."""
        r = self.runner
        sent = 0
        known = held.get("reasons") or {}
        for reason in (known if reasons is None else reasons):
            row = known.get(reason) or {}
            excerpt = str(row.get("excerpt") or "")[:300]
            text = (f"[mesh-runner] The {harness} CLI refuses to start on this host before any conversation "
                    f"(cards: {len(held.get('cards') or [])}+): every launch with that configuration is held, "
                    "cards keep their unsent prompts and their executors. Fix the model or flags in the lane "
                    "config: a changed configuration is not held; otherwise one probe launch every "
                    f"{start_hold.PROBE_MINUTES:g} min lifts it once it starts. CLI said: `{excerpt}`")
            if operator_alert.signal(r.store, f"start:{harness}:{reason}", str(row.get("since") or ""),
                                     text, r.emit, repeat_hours=math.inf, incident="harness_start_hold",
                                     harness=harness, reason=excerpt):
                sent += 1
        return sent

    def switch_on_auth(self, a: Attempt, profile: str, current_route: bool = False) -> bool:
        """Optional policy: transient routing probes back off to once per 15 minutes.

        Exit 78 is a permanent policy/config hold; all other failures are transient.
        No probe clears authentication or creates a provider turn.

        A successful route is not final: when the lane's fresh spawn environment is
        on the held profile again (an operator pin or a pool restore returned it),
        the lane is routed again once the backoff has passed. A turn that launched
        before the route (``current_route`` false) never re-routes: the next spawn
        re-checks the lane's current environment.
        """
        r = self.runner
        if not r.agent.on_auth_command or not auth.held(r.store, profile):
            return False
        if a.harness == "codex":
            return False                       # the fallback IS codex: repair the login, then clear-auth-hold
        if r.agent.harness != "codex" and "codex" not in r.alt_adapters:
            return False                       # no runnable fallback adapter
        mark_store = self._marks()
        unknown = mark_store.get(AUTH_UNKNOWN, a.task_id) or {}
        if unknown.get("attempt") == a.id and unknown.get("profile") == profile:
            return False                       # cannot attribute a pre-upgrade failure
        decoded = mark_store.get(AUTH_ROUTE_ATTEMPT, profile)
        if decoded is not None:
            prior = decoded
        elif mark_store.is_set(AUTH_ROUTE_ATTEMPT, profile):
            prior = {"routed": True}   # old once-only marker remains conservative
        else:
            prior = {}
        if prior.get("routed") and not current_route:
            return False                       # launched before the route; the next spawn re-checks
        if prior.get("permanent") or prior.get("retry_at", 0) > time.time():
            suffix = ("permanent routing hold" if prior.get("permanent") else
                      "routed, still on this profile; re-route after backoff" if prior.get("routed") else
                      "routing retry after backoff")
            r.store.update(a, note=f"authentication held; fallback attempt {prior.get('tries', 0)}; {suffix}")
            return False
        tries = prior.get("tries", 0) + 1
        state = {"tries": tries, "retry_at": time.time() + min(900, start_gate_mod.GATE_HOLD_SECONDS * 2 ** min(tries - 1, 4))}
        mark_store.set(AUTH_ROUTE_ATTEMPT, state, profile)
        env = dict(os.environ, MESH_RUNNER_AGENT=r.agent.name, MESH_RUNNER_TASK=a.task_id,
                   MESH_RUNNER_AUTH_PROFILE=profile, MESH_RUNNER_MODE=a.mode)
        try:
            res = progress.run(r.agent.on_auth_command, text=True, timeout=120, env=env)
        except (OSError, subprocess.TimeoutExpired) as exc:
            log.warning("%s: on-auth command failed: %s", r.agent.name, type(exc).__name__)
            r.store.event(a.id, "auth_switch", "command_failed")
            r.store.update(a, note=f"authentication held; fallback {type(exc).__name__}; attempt {tries}")
            return False
        r.store.event(a.id, "auth_switch", f"rc={res.returncode}")
        if res.returncode == 0:
            state["routed"] = True
            mark_store.set(AUTH_ROUTE_ATTEMPT, state, profile)
            log.info("%s: #%s authentication held; operator routed next turn", r.agent.name, a.task8)
        else:
            state["permanent"] = res.returncode == 78
            mark_store.set(AUTH_ROUTE_ATTEMPT, state, profile)
            suffix = "permanent routing hold" if state["permanent"] else "routing retry after backoff"
            r.store.update(a, note=f"authentication held; fallback rc={res.returncode}; attempt {tries}; {suffix}")
        return res.returncode == 0

    def route_limit(self, a: Attempt, limit: dict | None, text) -> bool:
        """A provider limit: ask account routing to switch; True when it did. A routing command that
        ran and found no other account holds the resume (``_hold_unswitched_limit``). Without a
        routing command, or when it could not run, the resume goes through capacity admission as
        before: the start gate may still select an account."""
        switched = self._call("_switch_on_limit", self.switch_on_limit, a, limit)
        if switched:
            self._call("_end_limit_streak", self.end_limit_streak, a)
        elif switched is False:
            self._call("_hold_unswitched_limit", self.hold_unswitched_limit, a, limit, text())
        return bool(switched)

    def switch_on_limit(self, a: Attempt, limit: dict | None = None) -> bool | None:
        """Ask the in-process router or operator command to change the route.
        A literal True or command exit 0 means it did; the next spawn reads the new environment. False: the
        command ran and switched nothing; None: no command, or it could not run.
        ``limit``: the provider's typed verdict of a headless turn (``rate_limit_event``); its window
        and reset time go to the command, so the account returns at ``resetsAt``, not by a guess."""
        r = self.runner
        if r._limit_router is None and not r.agent.on_limit_command:
            return None
        env = dict(os.environ, MESH_RUNNER_AGENT=r.agent.name, MESH_RUNNER_TASK=a.task_id, MESH_RUNNER_MODE=a.mode)
        evidence = ()
        if a.harness in neurohub.HARNESSES:
            facts = self._marks().get(TURN_LAUNCH, a.task_id) or {}
            account = facts.get("account_ref")
            expected = neurohub.account_ref(a.harness, {neurohub.ACCOUNT_VAR: account or ""})
            if (facts.get("attempt") != a.id
                    or type(facts.get("turn")) is not int or facts.get("turn") != a.turns
                    or not expected or account != expected or facts.get("billing_mode") != "api"):
                return False
            generation = neurohub.route_generation({neurohub.ROUTE_GENERATION_VAR: facts.get("route_generation")})
            if not generation:
                return False
            env.update(MESH_RUNNER_LIMIT_SOURCE="neurohub_quota", MESH_RUNNER_LIMIT_ACCOUNT=account,
                       MESH_RUNNER_LIMIT_ATTEMPT=a.id, MESH_RUNNER_LIMIT_TURN=str(a.turns),
                       MESH_RUNNER_LIMIT_ROUTE_GENERATION=generation)
            env.pop("MESH_RUNNER_LIMIT_WINDOW", None)
            env.pop("MESH_RUNNER_LIMIT_RESETS_AT", None)
            evidence = (("source", "neurohub_quota"), ("account", account), ("attempt", a.id),
                        ("turn", str(a.turns)), ("route_generation", generation))
        elif limit:
            env["MESH_RUNNER_LIMIT_SOURCE"] = "rate_limit_event"
            env["MESH_RUNNER_LIMIT_WINDOW"] = str(limit.get("rate_limit_type") or "")
            if limit.get("resets_at"):
                env["MESH_RUNNER_LIMIT_RESETS_AT"] = str(int(limit["resets_at"]))
            evidence = (("source", "rate_limit_event"),
                        ("window", str(limit.get("rate_limit_type") or "")))
            if limit.get("resets_at"):
                evidence += (("resets_at", str(int(limit["resets_at"]))),)
        if r._limit_router is not None:
            return self._call("_route_limit_in_process", self.route_limit_in_process, a, evidence)
        try:
            res = progress.run(r.agent.on_limit_command, text=True, timeout=120, env=env)
        except (OSError, subprocess.TimeoutExpired) as e:
            log.warning("%s: on-limit command: %s", r.agent.name, e)
            return None
        r.store.event(a.id, "limit_switch", f"rc={res.returncode} {res.stdout.strip()[:200]}")
        r.emit("limit", a, switched=res.returncode == 0, detail=res.stdout.strip()[:200])
        # format read by fiddler-exporter (_ONLIMIT_RE): the card is named by the hold line that follows
        log.info("%s: provider limit; on-limit command rc=%s %s", r.agent.name, res.returncode,
                 res.stdout.strip()[:120])
        return res.returncode == 0

    @staticmethod
    def limit_prompt_retry_key(intent: object, launched_turn: int) -> str | None:
        """Bind quota intake to the pending prompt whose launch will be unwound."""
        if not isinstance(intent, dict) or type(intent.get("turn")) is not int or intent["turn"] != launched_turn:
            return None
        prior = intent.get("prior")
        if not isinstance(prior, dict) or type(prior.get("turns")) is not int or prior["turns"] != launched_turn - 1:
            return None
        token, digest, prompt = (intent.get(k) for k in ("token", "sha256", "prompt"))
        if (not isinstance(token, str) or not token or not isinstance(prompt, str)
                or hashlib.sha256(prompt.encode("utf-8")).hexdigest() != digest):
            return None
        return json.dumps([launched_turn, token, digest])

    @staticmethod
    def limit_scope(a: Attempt) -> tuple:
        return (a.id, a.agent, a.task_id, a.turns, a.harness, a.mode, a.state,
                a.pid, a.stamp, a.turn_started_at, GateCoordinator.limit_checkout(a))

    @staticmethod
    def limit_checkout(a: Attempt) -> tuple:
        checkout = a.checkout or {}
        generation = checkout.get("generation")
        return (generation if type(generation) is int else None,
                checkout.get("request_id"), checkout.get("session_id"))

    @staticmethod
    def limit_admission_binding(a: Attempt, gate: dict) -> tuple | None:
        reservation, profile, backend = (gate.get(k) for k in ("RES_ID", "RES_PROFILE", "RES_BACKEND"))
        generation, request, session = GateCoordinator.limit_checkout(a)
        if (backend != "server" or gate.get("RES_ADMITTED") != "1" or gate.get("RES_CONSUMED") != "1"
                or generation is None or generation < 1 or gate.get("RES_GENERATION") != str(generation)
                or any(not isinstance(value, str) or not value for value in (reservation, profile, request, session))):
            return None
        return (reservation, profile, backend, generation, request, session)

    def limit_writer_stopped(self, a: Attempt, proof: _LimitRelease | None) -> bool:
        """Strictly re-read local writers; absence of a gate is not proof of release.

        Unknown inventory, corrupt marks and a superseding attempt all hold. The
        server's reservation read and the route store's atomic commit guard are
        still the consumer's responsibility; this does not grant admission.
        """
        r = self.runner
        try:
            if proof is None or r._limit_released.get(a.id) is not proof:
                return False
            scope = proof.scope
            current = r.store.get(a.id)
            if (current is None or self._call("_limit_scope", self.limit_scope, current) != scope
                    or self._call("_limit_scope", self.limit_scope, a) != scope or a.agent != r.agent.name):
                return False
            if (not r.lanes or r not in r.lanes
                    or {lane.agent.name for lane in r.lanes} != {x.name for x in r.cfg.agents}):
                return False
            for lane in r.lanes:
                if any(r.store.get(attempt_id) is None for attempt_id in lane.procs):
                    return False     # an untracked process cannot be assigned safely to another card
            # Keep raw nonempty marks as holds: permissive readers may discard malformed JSON.
            mark_store = self._marks()
            if (mark_store.has_holders(GATE, a.task_id)
                    or mark_store.has_holders(GATE_RELEASE_PENDING, a.task_id)):
                return False
            attempts = r.store.on_task(a.task_id)
            for other in attempts:
                if other.id != a.id and other.state in store_mod.OPEN:
                    return False
                if adapters_base.group_alive(other.pid, other.stamp):
                    return False
                for lane in r.lanes:
                    proc = lane.procs.get(other.id)
                    if proc is not None and proc.poll() is None:
                        return False
            return True
        except Exception:
            return False

    def route_limit_in_process(self, a: Attempt, evidence: tuple[tuple[str, str], ...]) -> bool:
        r = self.runner
        attempt_id = a.id
        proof = r._limit_released.get(attempt_id)
        active = True

        def stopped() -> bool:
            return active and self._call("_limit_writer_stopped", self.limit_writer_stopped, a, proof)

        switched = False
        try:
            if proof is not None and stopped():
                request = limit_routing_mod.LimitRequest(r.agent.name, a.task_id, a.id, a.turns,
                                       a.harness, a.mode, evidence, stopped, admission=proof.admission)
                switched = r._limit_router(request) is True and stopped()
                if (switched and a.mode == "work" and proof.work_intake_key
                        and proof.admission and proof.admission.work_intake):
                    # Ordinary reserve and admit still run after a route change.
                    r.store.mark(r.agent.name, a.task_id, f"limit_routed_work:{a.id}", proof.work_intake_key)
        except Exception as exc:
            switched = False
            log.warning("%s: in-process limit router held (%s)", r.agent.name, type(exc).__name__)
        finally:
            active = False
            r._limit_released.pop(attempt_id, None)
        try:
            r.store.event(attempt_id, "limit_switch", f"in-process switched={switched}")
        except sqlite3.Error as exc:
            log.warning("%s: limit router store unavailable (%s)", r.agent.name, type(exc).__name__)
            switched = False
        r.emit("limit", a, switched=switched, detail="in-process routing")
        return switched

    def hold_unswitched_limit(self, a: Attempt, limit: dict | None, text: str) -> None:
        """Account routing found no other account: resuming now meets the same exhausted one (21.11:
        76 resumes 20 s apart). Hold this attempt's resume until the window's reset when the provider
        named it, else for a pause that grows with each limit in a row on the task. Runner-internal:
        the card keeps its status, no task wait and no ``start_after``; a turn without an error ends
        the streak."""
        r = self.runner
        name, tid = r.agent.name, a.task_id
        mark_store = self._marks()
        streak = mark_store.get(LIMIT_HOLD_N, tid, agent=name) + 1
        mark_store.set(LIMIT_HOLD_N, streak, tid, agent=name)
        at = store_mod.now().astimezone()                         # a notice without a zone speaks the host's local time
        reset, source = limit_hold.reset_time(limit, text, at)
        delay = limit_hold.hold_seconds(streak, reset, at)
        until = time.monotonic() + delay
        if until > r._resume_hold.get(a.id, 0):      # a longer hold set meanwhile stands
            self._call("_set_resume_hold", self.set_resume_hold, a, until, "provider limit, no account to switch to")
        # a confirmed pool or route change (invalidate_capacity_holds) may bring capacity before the reset
        r._capacity_resume.add(a.id)
        # the deadline outlives a runner restart: read back by _resume_hold_until
        r._limit_hold_tasks[a.id] = tid
        r._limit_hold_read.add(a.id)
        mark_store.set(
            LIMIT_HOLD_UNTIL,
            {"attempt": a.id, "until": store_mod.iso(at + dt.timedelta(seconds=delay))},
            tid,
            agent=name,
        )
        r.store.event(a.id, "limit_hold", json.dumps(
            {"seconds": delay, "streak": streak, "reset_at": store_mod.iso(reset) if reset else None,
             "source": source or "backoff"}))
        log.info("%s: #%s provider limit, no account to switch to: resume held %d s (%s, %d in a row)",
                 name, a.task8, delay, f"reset {store_mod.iso(reset)} from {source}" if reset
                 else f"no reset known{', ' + source if source else ''}", streak)

    def end_limit_streak(self, a: Attempt) -> None:
        mark_store = self._marks()
        for key in (LIMIT_HOLD_N, LIMIT_HOLD_UNTIL):
            if mark_store.is_set(key, a.task_id):
                mark_store.clear(key, a.task_id)

    def resume_hold_until(self, a: Attempt) -> float:
        """The attempt's resume hold (monotonic), with a provider-limit hold persisted before a runner
        restart read back once per process: the restarted runner waits for the same reset."""
        r = self.runner
        mark_store = self._marks()
        if a.id not in r._limit_hold_read:
            r._limit_hold_read.add(a.id)
            rec = mark_store.get(LIMIT_HOLD_UNTIL, a.task_id)
            until = selection_mod.parse_time(rec.get("until")) if rec and rec.get("attempt") == a.id else None
            left = (until - store_mod.now()).total_seconds() if until else 0
            if left > 0:
                hold = time.monotonic() + left
                if hold > r._resume_hold.get(a.id, 0):
                    self._call("_set_resume_hold", self.set_resume_hold, a, hold, "provider limit, no account to switch to")
                r._capacity_resume.add(a.id)
                r._limit_hold_tasks[a.id] = a.task_id
                log.info("%s: #%s provider-limit hold read back: resume held %d s more",
                         r.agent.name, a.task8, left)
        if a.id not in r._start_pause_read:
            r._start_pause_read.add(a.id)
            rec = mark_store.get(START_PAUSE, a.task_id)
            until = selection_mod.parse_time(rec.get("until")) if rec and rec.get("attempt") == a.id else None
            left = min((until - store_mod.now()).total_seconds(), start_hold.PAUSE_SECONDS) if until else 0
            if left > 0 and time.monotonic() + left > r._resume_hold.get(a.id, 0):
                self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + left,
                                      f"{a.harness} CLI refused to start; retry after a pause")
        retry = (a.wait or {}).get("interactive_prompt_intent") or {}
        retry_after = retry.get("neurohub_retry_after")
        if type(retry_after) in (int, float):
            left = retry_after - time.time()
            if left > 0 and time.monotonic() + left > r._resume_hold.get(a.id, 0):
                self._call("_set_resume_hold", self.set_resume_hold, a, time.monotonic() + left, "NeuroHub provider retry delay")
        return r._resume_hold.get(a.id, 0)

    def note_resume_human_hold(self, a: Attempt, task: dict, reason: str, gate: dict) -> None:
        """The start gate refused this resume for a person's decision on this card only (exit 76): as at the
        start (``_gate_hold``), the refusal stands until the card changes (an answer), its declared wake file
        changes, or TASK_HOLD_SECONDS pass, instead of a new env build and gate run every GATE_HOLD_SECONDS."""
        r = self.runner
        if not (r._gate_task_only and reason.startswith(runner_messages.GATE_PUBLIC_REASONS["human"])):
            r._resume_gate_hold.pop(a.id, None)
            return
        wake = runner_env.hold_wake(gate)
        ttl = runner_env.HOLD_WAKE_GUARD_SECONDS if wake else start_gate_mod.TASK_HOLD_SECONDS
        r._resume_gate_hold[a.id] = (reason, time.monotonic() + ttl, self._call("_gate_signature", self.gate_signature, task), wake)

    @staticmethod
    def gate_signature(task: dict | None) -> str:
        """What an answer changes on a gated card: its update time, the gate flag and the gate's details
        (a decision posted or claimed may move ``human_gate_info`` without ``updated_at``)."""
        t = task or {}
        return json.dumps([t.get("updated_at") or "", t.get("human_gate"), t.get("human_gate_info")],
                          sort_keys=True, default=str)

    def resume_gate_first(self, a: Attempt, task: dict) -> str:
        """A card with an open human gate asks the start gate BEFORE the env build: the gate needs no env,
        and a refusal for a person's decision then costs no env build at all, not one per refusal. Any other
        answer is handed back (the reservation released) and the ordinary path asks again after the build."""
        r = self.runner
        reason, gate = self._call("_gate", self.gate, "reserve", a.task_id, a.mode, a)
        if reason and r._gate_task_only and reason.startswith(runner_messages.GATE_PUBLIC_REASONS["human"]):
            self._call("_turn_end", self.turn_end, a.task_id, a.mode, a, gate, "held")
            if a.checkout.get("token"):
                self._call("_release_checkout", self._ws_coord().release_checkout, a)
            self._call("_note_resume_human_hold", self.note_resume_human_hold, a, task, reason, gate)
            return reason
        self._call("_turn_end", self.turn_end, a.task_id, a.mode, a, gate, "held" if reason else "not-started")
        return ""

    def resume_human_hold(self, a: Attempt, task: dict) -> str:
        """The standing human-decision refusal of this resume ('' = none or lifted: ask the gate again)."""
        r = self.runner
        held = r._resume_gate_hold.get(a.id)
        if not held:
            return ""
        reason, until, updated, wake = held
        woke = bool(wake) and runner_env.read_hold_wake(wake[0]) not in (None, wake[1])
        if time.monotonic() < until and updated == self._call("_gate_signature", self.gate_signature, task) and not woke:
            return reason
        r._resume_gate_hold.pop(a.id, None)
        return ""

    def set_resume_hold(self, a: Attempt, until: float, reason: str = "") -> None:
        """Record a local resume backoff and its public reason for runtime_state."""
        r = self.runner
        r._resume_hold[a.id] = until
        if reason:
            r._resume_hold_reason[a.id] = reason

    def clear_resume_hold(self, attempt_id: str) -> None:
        """Clear both the resume hold deadline and its published reason."""
        r = self.runner
        r._resume_hold.pop(attempt_id, None)
        r._resume_hold_reason.pop(attempt_id, None)

    def resume_holds(self, attempts: list[Attempt]) -> dict[str, str]:
        """Active hold reasons for ``ready`` attempts so ``effects.publish`` reports ``stopped``
        (e.g. ``reason_code: "human_gate"``) instead of a misleading ``queued``."""
        r = self.runner
        ready_ids = {a.id for a in attempts if a.state == "ready"}
        for aid in [k for k in r._resume_hold_reason if k not in ready_ids]:
            del r._resume_hold_reason[aid]
        for aid in [k for k in r._resume_gate_hold if k not in ready_ids]:
            del r._resume_gate_hold[aid]
        holds: dict[str, str] = {}
        paused = r.paused()
        disk = r.pool.disk_hold()
        mono = time.monotonic()
        for a in attempts:
            if a.state != "ready":
                continue
            reason = ""
            if mono < self._call("_resume_hold_until", self.resume_hold_until, a):
                reason = r._resume_hold_reason.get(a.id, "") or a.note or "resume held"
            else:
                r._resume_hold_reason.pop(a.id, None)
            if not reason:
                if self._call("_branch_blocked", self._ws_coord().branch_blocked, a):
                    reason = "branch checked out in another active slot"
                elif r._maintenance_held(a):
                    reason = "workspace maintenance held"
                elif disk:
                    reason = disk
                elif paused:
                    reason = "paused"
            if reason:
                holds[a.id] = reason
        return holds

    @staticmethod
    def limit_text(log_path: str | None) -> str:
        """The limit notice the failed turn wrote (its last error result), for the reset it may state."""
        if not log_path:
            return ""
        try:
            events = adapters_base.read_events(Path(log_path))
        except (OSError, ValueError):
            return ""
        for e in reversed(events):
            if e.get("type") == "result" and e.get("is_error"):
                return str(e.get("result") or "")[:500]
        return ""

    def record_rate_limit(self, a: Attempt, result: TurnResult) -> None:
        """The account windows the provider reported in this turn (``rate_limit_event`` /
        ``unifiedWindows``), as a quota-observation source for this lane's account:
        ``<state_dir>/rate-limits/<agent>.json``. The account is the launch's own login label
        (``auth_launch`` of this attempt and turn), never a later route. Numbers and enums only."""
        r = self.runner
        if not result.rate_limit:
            return
        meta = self._marks().get(AUTH_LAUNCH, a.task_id) or {}
        if meta.get("attempt") != a.id or meta.get("turn") != a.turns:
            return                       # the login of this turn is unknown: no record under a guessed account
        try:
            observed = Path(a.log_path).stat().st_mtime
        except (OSError, TypeError):
            return
        record = {"schema": "lane-rate-limit/v1", "agent": r.agent.name, "harness": a.harness,
                  "launch_mode": r.launch_mode, "account": str(meta.get("account") or ""),
                  "profile": str(meta.get("profile") or ""), "attempt": a.id, "turn": a.turns,
                  "observed_at": int(observed), **result.rate_limit}
        path = r.cfg.state_dir / "rate-limits" / f"{re.sub(r'[^A-Za-z0-9_-]', '_', r.agent.name)}.json"
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".rl-")
            with os.fdopen(fd, "w") as fh:
                json.dump(record, fh, sort_keys=True)
            os.replace(tmp, path)
        except OSError as e:
            log.warning("%s: rate-limit observation not written: %s", r.agent.name, type(e).__name__)

    def cap_wait(self, task_id: str) -> dict | None:
        """The record a cap left for this task (kind, input fingerprint), None when it is not waiting."""
        return self._marks().get(CAP_WAIT, task_id)

    def cap_day_rolled(self, task: dict, rec: dict) -> bool:
        """An agent without a lead cannot hand a capped task up, and its own
        comment does not wake it. A new UTC day lifts the daily cap hold."""
        r = self.runner
        if r.agent.lead or rec.get("kind") == runner_env.NEXT_STREAK_CAP:
            return False
        at = selection_mod.parse_time(rec.get("at") or "")
        if not at or at.date() >= store_mod.now().date():
            return False
        key = (task["id"], store_mod.now().date().isoformat())
        if key not in r._cap_day_logged:
            r._cap_day_logged.add(key)
            log.info("%s: #%s cap wake: no lead, new UTC day after %s; restarting", r.agent.name,
                     task["id"][:8], rec.get("kind") or "cap")
        return True

    def input_fingerprint(self, task: dict) -> dict:
        r = self.runner
        return inputs.fingerprint(r.mesh, r.cats, r.agent_id, task)

    def declared_vcs_wait(self, a: Attempt | None, task_id: str = "") -> dict | None:
        """The pipeline / merge request / merge wait the capped attempt had just declared, or None.

        Only a wait saved by this very attempt counts (``cap_observation`` names it): the stored
        wait of an attempt whose last outcome was something else is an older declaration. A cap
        with no attempt (a start cap) takes the wait a review session handed the task back with,
        if no work attempt started since (``_keep_handback_wait``)."""
        r = self.runner
        if a is None:
            wait = self._call("_handback_wait", self._life_coord().handback_wait, task_id) if task_id else None
            return copy.deepcopy(wait) if wait else None
        obs_id = self._marks().get(CAP_OBSERVATION, a.task_id)
        cur = r.store.get(a.id)
        if not (obs_id == a.id and cur and cur.wait):
            return None
        wait = cur.wait
        if wait.get("kind") not in runner_env.VCS_CAP_WAITS or not wait.get("target"):
            return None
        return copy.deepcopy(wait)

    def cap_wake_reason(self, task: dict, rec: dict, current: dict) -> str:
        """Why the inputs of a capped task count as new, '' when they do not. Comments from others,
        closed dependencies and a new assignee always do. A change of a linked merge request or
        pipeline does only when it satisfies the wait the capped session had declared (an
        intermediate pipeline state or a restarted post-review stage does not); with no such wait
        any change of the links counts."""
        r = self.runner
        old = rec.get("fp")
        if not isinstance(old, dict):
            return "inputs changed"
        if current.get("comment") != old.get("comment"):
            return f"comment from someone else ({str(current.get('comment') or '')[:8]})"
        if current.get("blockers") != old.get("blockers"):
            return "a blocking dependency closed"
        if current.get("assignee") != old.get("assignee"):
            return "new assignee"
        wait = rec.get("wait")
        if isinstance(wait, dict) and wait.get("kind") == "merge" and r.gitlab is not None:
            # a merge wait is not advanced by a link change: the gate that would advance it runs
            # only from a waiting session (see ``_merge_cap_event``)
            event = self._call("_declared_wait_event", self._wake_coord().declared_wait_event, task, wait)
            return f"declared wait satisfied: {event[:160]}" if event else ""
        if current.get("links") == old.get("links"):
            return ""
        if not isinstance(wait, dict):
            return "linked merge request or pipeline changed"
        if r.gitlab is None:                  # nothing can observe the declared wait: not satisfied
            return ""
        event = self._call("_declared_wait_event", self._wake_coord().declared_wait_event, task, wait)
        if event:
            return f"declared wait satisfied: {event[:160]}"
        log.info("%s: #%s linked merge request or pipeline changed after a %s, but the declared wait "
                 "(%s %s) is not satisfied; still waiting", r.agent.name, task["id"][:8],
                 rec.get("kind") or "cap", wait.get("kind"), wait.get("target"))
        return ""

    def inputs_changed(self, task: dict, rec: dict) -> bool:
        """New input since the cap. A read that fails is not news: the task stays where it is.
        The answer is kept for ``wake_poll_seconds`` so a long queue does not read every capped
        task on every tick."""
        r = self.runner
        tid = task["id"]
        from . import cap_rearm
        grant = cap_rearm.pending(r.store, r.agent.name, tid)
        if grant:
            r._cap_wake_reasons[tid] = "operator rearm " + grant["id"]
            return True
        got = r._input_checked.get(tid)
        mono = time.monotonic()
        if got and got[0] == rec.get("at") and mono - got[1] < r.cfg.wake_poll_seconds:
            return got[2]
        try:
            reason = self._call("_cap_wake_reason", self.cap_wake_reason, task, rec, self._call("_input_fingerprint", self.input_fingerprint, task))
        except MeshError as e:
            log.info("%s: #%s inputs unreadable after a cap (%s); not started", r.agent.name, tid[:8], e.status)
            return False
        changed = bool(reason)
        if changed:
            r._cap_wake_reasons[tid] = reason
        r._input_checked[tid] = (rec.get("at"), mono, changed)
        return changed

    def backoff_on_input(self, task: dict, until: float) -> None:
        """Set the failed-start backoff of ``task`` until ``until`` and let new input lift it.

        Only for a start that raised unexpectedly: nothing about it says the task itself is the
        problem, so what the task was waiting for arriving (a blocker closed, a linked merge request
        changed, a new assignee, a comment from someone else) is a reason to try again now. The
        fingerprint is taken once, here; if it cannot be read, the backoff simply runs its course.
        Backoffs whose cause new input does not touch never come through here: a refused checkout
        (another writer holds the task), a held workspace or authentication, a refused spawn, the
        daily start/turn budget and gate refusals."""
        r = self.runner
        tid = task["id"]
        r._task_backoff[tid] = until
        r._backoff_inputs.pop(tid, None)
        r._backoff_checked.pop(tid, None)
        try:
            r._backoff_inputs[tid] = (until, self._call("_input_fingerprint", self.input_fingerprint, task))
        except MeshError as e:
            log.info("%s: #%s inputs unreadable at backoff (%s); it runs its course", r.agent.name,
                     tid[:8], e.status)

    def backoff_lifted(self, task: dict) -> bool:
        """True when the task's running failed-start backoff was recorded with a fingerprint and the
        task has received new input since (and the backoff is then dropped). Read at most once per
        ``wake_poll_seconds`` per task; a read that fails is no news. A backoff without a record, or
        replaced by a later one, is never lifted here; a task with no backoff costs no read."""
        r = self.runner
        tid = task["id"]
        recorded = r._backoff_inputs.get(tid)
        if recorded is None:
            return False
        deadline = r._task_backoff.get(tid, 0)
        mono = time.monotonic()
        if recorded[0] != deadline or mono >= deadline:    # replaced by another backoff, or over
            r._backoff_inputs.pop(tid, None)
            r._backoff_checked.pop(tid, None)
            return False
        got = r._backoff_checked.get(tid)
        if got and got[0] == deadline and mono - got[1] < r.cfg.wake_poll_seconds:
            changed = got[2]
        else:
            try:
                changed = self._call("_input_fingerprint", self.input_fingerprint, task) != recorded[1]
            except MeshError as e:
                log.info("%s: #%s inputs unreadable during a backoff (%s); still held", r.agent.name,
                         tid[:8], e.status)
                changed = False
            r._backoff_checked[tid] = (deadline, mono, changed)
        if changed:
            log.info("%s: #%s new input during a failed-start backoff; backoff lifted", r.agent.name, tid[:8])
            r._task_backoff.pop(tid, None)
            r._backoff_inputs.pop(tid, None)
            r._backoff_checked.pop(tid, None)
        return changed

    def cap_wait_of(self, agent: str, task_id: str) -> bool:
        return self._marks().get(CAP_WAIT, task_id, agent=agent) is not None

    def requeue_on_event(self, task: dict, kind: str, banner: str, why: str, a: Attempt | None = None,
                          fp: dict | None = None, keep_lane: bool = False) -> bool:
        """A cap put the task back in the queue. Same assignee, status todo,
        no ``start_after`` of the runner's own waits (taken back by compare-clear; one that will not clear
        is retried per tick and does not stop the requeue; anyone else's date stays), no backoff: it starts again when its inputs change (see inputs.py),
        or at once on a free peer of its pool for a fresh start. False when it could not be done safely
        (the inputs are unreadable, or the move to todo failed): nothing is marked or said, and the
        caller keeps the older behaviour."""
        r = self.runner
        tid = task["id"]
        try:
            fp = fp if fp is not None else self._call("_input_fingerprint", self.input_fingerprint, task)
        except MeshError as e:
            log.warning("%s: #%s %s: inputs unreadable (%s); using the hand-up path", r.agent.name, tid[:8],
                        kind, e.status)
            return False
        # Status first, while the task is still ours: a failure here changes nothing that matters and
        # the caller takes the hand-up path. A start_after that will not clear is not such a failure:
        # compare-clear is retried per tick and the task is requeued meanwhile.
        if not self._call("_back_to_todo", self.back_to_todo, task):
            log.warning("%s: #%s %s: could not move it to todo; using the hand-up path",
                        r.agent.name, tid[:8], kind)
            return False
        peer = None if keep_lane else self._call("_free_peer", self._life_coord().free_peer, task)
        moved_to = ""
        mark_store = self._marks()
        if peer:
            try:
                r.mesh.assign(tid, peer[1]["id"])
            except MeshError as e:                  # a pinned task refuses: it stays and waits for input
                log.info("%s: #%s %s: reassignment refused (%s)", r.agent.name, tid[:8], kind, e.status)
            else:
                moved_to = peer[0].name
                mark_store.set(CAP_REASSIGNED, store_mod.now().date().isoformat(), tid, agent=peer[0].name)
        r._task_backoff.pop(tid, None)
        r._budget_backoff.pop(tid, None)
        record = {"kind": kind, "fp": fp, "at": store_mod.iso()}
        declared = self._call("_declared_vcs_wait", self.declared_vcs_wait, a, tid)
        if declared:
            record["wait"] = declared
        mark_store.clear(HANDBACK_WAIT, tid)
        if moved_to:
            mark_store.clear(CAP_WAIT, tid)
        else:
            mark_store.set(CAP_WAIT, record, tid)
        r._input_checked.pop(tid, None)
        note = f"cap: requeued ({kind})" + (f"; reassigned to {moved_to}" if moved_to else "")
        if a is not None:
            self._call("_finish", self._life_coord().finish, a, "completed", note)
        else:                                       # no attempt: a row of its own for the audit
            try:
                row = r.store.create(r.agent.name, tid, r.agent.harness, task.get("title", ""))
            except sqlite3.IntegrityError:
                row = None
            if row is not None:
                r.life.to_completed(row, note=note)
                r.emit("completed", row, note=note)
        r.emit("cap", a, cap=kind, requeued=True, reassigned_to=moved_to, **({} if a else {"task": tid}))
        if moved_to:
            text = (f"{banner}: {why}. Back in the queue and reassigned to {moved_to} for a fresh start; "
                    f"{r.agent.name} no longer holds it.")
        else:
            text = (f"{banner}: {why}. Back in the queue (todo), still assigned to {r.agent.name}. It starts "
                    "again when something new reaches it: a comment from someone else, a change to a linked "
                    "merge request or its pipeline, a closed dependency or a new assignee. Nothing restarts it "
                    "on a timer.")
        r._comment(tid, text, key=(f"requeue|{kind}|{a.id}|{a.turns}" if a is not None else f"requeue|{kind}|{store_mod.now().strftime('%Y-%m-%d')}"))
        log.info("%s: #%s %s: requeued%s", r.agent.name, tid[:8], kind,
                 f", reassigned to {moved_to}" if moved_to else ", waits for new input")
        return True

    def back_to_todo(self, task: dict) -> bool:
        """Status todo, and a start_after a wait of this runner set taken back. False only when the move
        to todo failed. Only the runner's own dates go (``Effects.runner_schedule_of``: the instant and the
        receipt its waits' writes got): another agent's, a person's, one set again for the same moment
        or any other date stays and holds the card until it passes. An own date that could not be cleared (a card that changed twice, Mesh
        unreachable) is not a reason to hand the task up: the clear is kept and retried per tick
        (``Effects.clear_start_after``) and the task waits in todo, held by that date if it stays."""
        r = self.runner
        tid = task["id"]
        try:
            if r.cats.category(task) != "todo":
                if not self._call("_guarded_todo", self._life_coord().guarded_todo, tid, task, r.agent_id, tid[:8]):
                    return False
        except MeshError as e:
            log.warning("%s: requeue #%s: %s", r.agent.name, tid[:8], e)
            return False
        current = task.get("start_after")
        own = r.effects.runner_schedule_of(tid, task)
        if own:
            outcome = r.effects.clear_start_after(tid, *own)
            if outcome not in ("cleared", "gone"):
                log.info("%s: requeue #%s: start_after not cleared yet (%s); the task stays in the queue",
                         r.agent.name, tid[:8], outcome)
        elif current:
            log.info("%s: requeue #%s: start_after %s was not set by a wait of this runner; left alone",
                     r.agent.name, tid[:8], current)
        return True

    def keep_until_tomorrow(self, task_id: str, text: str, kind: str = "start cap") -> None:
        """No one to hand it to: no start before the next UTC day, said once a day per
        kind of hand-off (a turn cap after a start cap still gets its own banner)."""
        r = self.runner
        midnight = (store_mod.now() + dt.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        r._task_backoff[task_id] = time.monotonic() + (midnight - store_mod.now()).total_seconds()
        if kind == "turn budget":
            r._budget_backoff[task_id] = r._task_backoff[task_id]
        else:
            r._budget_backoff.pop(task_id, None)
        key = "start_cap" if kind == "start cap" else "kept:" + kind.replace(" ", "_")
        told = r.store.mark(r.agent.name, task_id, key)
        today = store_mod.now().date().isoformat()
        if not (told and told[0] == today):
            r.store.mark(r.agent.name, task_id, key, today)
            r._comment(task_id, text + (" Not started again before tomorrow (UTC) unless someone writes here or "
                                           "takes it over." if kind == "turn budget" else
                                           " Not started again before tomorrow (UTC) unless someone takes it over."), key=f"keep-until-tomorrow|{kind}|{store_mod.now().strftime('%Y-%m-%d')}")

    def over_next_streak(self, a: Attempt, task: dict) -> bool:
        if a.mode != "work":
            return False
        limit = runner_env.MAX_CONSECUTIVE_NEXT
        idle = runner_env.ACP_IDLE_NEXT_LIMIT
        if self.runner.store.has_next_streak(a.agent, a.task_id, limit):
            why = f"{limit} consecutive continue_next outcomes on this task, including turns with worktree changes"
        elif a.harness == "acp" and self.runner.store.has_next_streak(a.agent, a.task_id, idle, idle_only=True):
            why = f"{idle} consecutive ACP continue_next outcomes without a verified HEAD or diff change"
        else:
            return False
        self._call("_hand_up", self._life_coord().hand_up, a, task, "🔁 TURN CAP", why, runner_env.NEXT_STREAK_CAP)
        return True

    def budget_spent(self, a: Attempt) -> bool:
        r = self.runner
        used = r.store.outcomes_today(r.agent.name, a.task_id)
        idle = r.store.idle_waits_today(r.agent.name, a.task_id)
        return (used.get("next", 0) > r.cfg.daily_next_budget
                or idle > r.cfg.daily_wait_budget
                or used.get("step", 0) > r.cfg.daily_step_budget)

    def over_budget(self, a: Attempt, task: dict, idle_exempt: bool = False) -> bool:
        """Per task and UTC day: N NEXT, S steps, M idle waits since verified CI progress.
        CI progress does not forgive NEXT/steps, and ordinary met waits do not reset idle waits.
        Past a cap the task goes to the lead (or is released with a note).
        ``idle_exempt``: the idle-wait budget does not stop this declaration (an accepted
        ``merge`` wait); NEXT and step budgets still do."""
        r = self.runner
        used = r.store.outcomes_today(r.agent.name, a.task_id)
        idle = r.store.idle_waits_today(r.agent.name, a.task_id)
        if (used.get("next", 0) <= r.cfg.daily_next_budget
                and (idle_exempt or idle <= r.cfg.daily_wait_budget)
                and used.get("step", 0) <= r.cfg.daily_step_budget):
            return False
        why = (f"{used.get('next', 0)} NEXT, {used.get('wait', 0)} waits and {used.get('step', 0)} "
               f"steps today on this task; {idle} idle waits since the last verified CI step")
        self._call("_hand_up", self._life_coord().hand_up, a, task, "🔁 TURN CAP", why, "turn budget")
        return True

    def start_cap_stale(self, task: dict) -> bool:
        """The tick's snapshot of the task may be minutes old: a first hand-off has already moved
        it to the lead, who holds it now. Acting on the snapshot would hand it up a second time
        (a second banner, a second reassign). Re-read it; a task that is no longer this agent's,
        or is checked out by another writer, is left alone. Only a fresh read that positively shows
        this agent as the assignee lets the hand-off proceed."""
        r = self.runner
        try:
            fresh = r.mesh.task(task["id"])
        except MeshError as e:
            # cannot tell: acting on the stale snapshot is the double hand-off this guards
            # against; the caller does not start the task either, so the next tick retries
            log.warning("%s: #%s start cap deferred: task not readable (%s)",
                        r.agent.name, task["id"][:8], e)
            return True
        mine = fresh.get("assignee_id") == r.agent_id     # a missing assignee is not ours
        other = fresh.get("checked_out_by") not in (None, "", r.agent_id)
        if mine and not other:
            return False
        log.info("%s: #%s start cap skipped: task already moved on (assignee %s, checked out by %s)",
                 r.agent.name, task["id"][:8], (fresh.get("assignee_id") or "-")[:8],
                 (fresh.get("checked_out_by") or "-")[:8])
        return True

    def start_news(self, task: dict) -> str:
        """What reached the task since this agent's last working session on it, in words ('' =
        nothing). A start that such an event woke is not a restart of a loop: it does not count toward
        ``daily_start_cap`` (``informed_start``), and a START CAP taken now would store a fingerprint
        that already contains the event, so the task would wait for input that has arrived. Events:
        a comment from someone else; a linked merge request merged or closed, a pipeline finished, a
        link added; a blocker closed; and, when the session ended parked on a card or a human gate, that
        card closed or that gate lifted. Restarts after a crash, a failed turn, a cooldown or a turn
        cap have none of these. A read that fails is not news."""
        runner = self.runner
        tid = task["id"]
        last = runner.store.last_work_session(runner.agent.name, tid)
        if last is None:
            return ""
        since, wait, note = last
        parked = bool(wait) and note.startswith(first_start_mod.LEFT_WHILE_IDLE)
        if parked:
            # the attempt is closed when the runner notices the card left the agent, long after the
            # session itself stopped: the wait's own start is where the session ended
            declared = selection_mod.parse_time(wait.get("since"))
            if declared is not None and declared < since:
                since = declared
        try:
            comments = runner.mesh.comments(tid)
        except MeshError:
            comments = []
        if any(wake_mod.is_foreign(c, runner.agent_id) and (selection_mod.parse_time(c.get("created_at")) or since) > since
               for c in comments):
            return "a comment arrived after the last session"
        try:
            event = wake_mod.vcs_event(runner.mesh.vcs_links(tid), since, runner_env.SELF_ECHO)
        except MeshError:
            event = ""
        if event:
            return f"{event} since the last session"
        event = self._call("_blocker_closed_since", self.blocker_closed_since, tid, since)
        if event:
            return f"{event} since the last session"
        if parked and wait.get("kind") == "card" and wait.get("target") and not wait.get("settled"):
            pin = str(wait.get("target_id") or "")
            waited = None
            try:
                if pin:
                    # the pin fixes identity: read that card by its full id (this grant, then the
                    # other readers of this process); the short ref is never consulted again
                    waited = wake_mod._read_pinned(runner.mesh, pin)
                else:
                    short = str(wait["target"])
                    by_short = lambda r: r.mesh.task_by_short(short)       # noqa: E731
                    try:
                        waited = runner.mesh.task_by_short(short)
                    except MeshError as e:
                        if e.status != 403:
                            raise
                        waited = None
                        denied = True
                    else:
                        denied = False
                    if denied:             # another workspace: a reader of this process with a grant
                        waited = selection_mod._read_unique_elsewhere(f"s:{short}", runner.mesh, by_short)
                    elif isinstance(waited, dict):
                        own_id = str(waited.get("task", waited).get("id") or "")
                        if own_id:             # the short ref must not collide across tenants
                            waited = (None if selection_mod._read_unique_elsewhere(f"s:{short}", runner.mesh, by_short,
                                                                     known_id=own_id) is selection_mod.AMBIGUOUS else waited)
                    if waited is selection_mod.AMBIGUOUS:
                        waited = None
            except MeshError:
                waited = None
            if isinstance(waited, dict):
                waited = waited.get("task", waited)
            if isinstance(waited, dict) and waited:
                cat = runner.cats.category(waited)
                closed = selection_mod.parse_time(waited.get("completed_at") or waited.get("updated_at"))
                if cat in selection_mod.CLOSED and closed is not None and closed > since:
                    return f"task #{wait['target']} is {cat} since the last session"
        elif parked and wait.get("kind") == "blocking" and not task.get("human_gate"):
            return "the human gate was lifted since the last session"
        return ""

    def blocker_closed_since(self, tid: str, since: dt.datetime) -> str:
        """A ``blocks`` dependency of the task closed after ``since`` ('' = none; an unreadable one is not news)."""
        r = self.runner
        try:
            rows = r.mesh.dependencies(tid)
            if isinstance(rows, dict):
                rows = rows["outgoing"] if "outgoing" in rows else rows.get("dependencies") or rows.get("items") or []
            for dep in rows or []:
                bid = dep.get("depends_on_task_id")
                if (dep.get("dependency_type") or "blocks").lower() != "blocks" or not bid:
                    continue
                blocker = r.mesh.task(bid)
                blocker = blocker.get("task", blocker) if isinstance(blocker, dict) else {}
                cat = r.cats.category(blocker)
                closed = selection_mod.parse_time(blocker.get("completed_at") or blocker.get("updated_at"))
                if cat in selection_mod.CLOSED and closed is not None and closed > since:
                    return f"blocker #{bid[:8]} is {cat}"
        except MeshError:
            pass
        return ""

    def fingerprint_or_none(self, task: dict) -> dict | None:
        try:
            return self._call("_input_fingerprint", self.input_fingerprint, task)
        except MeshError:
            return None

    def start_cap(self, task: dict, cap: int, fp: dict | None = None) -> None:
        """This agent was given this task ``cap`` times today: the task goes to the lead
        instead of another start (a hand-off loop between agents, or a task the agent
        cannot finish). Without a lead it waits for tomorrow."""
        r = self.runner
        if self._call("_start_cap_stale", self.start_cap_stale, task):
            return
        why = f"{r.agent.name} started this task {cap} times today"
        if self._call("_requeue_on_event", self.requeue_on_event, task, "start cap", "🔁 START CAP", why, fp=fp):
            return
        lead, why_not = self._call("_pick_lead", self._life_coord().pick_lead, task)
        tid = task["id"]
        if why_not:
            why += f"; {why_not}"
        if lead:
            try:
                r.mesh.assign(tid, lead["id"])
            except MeshError as e:
                log.warning("%s: start cap #%s: hand-off refused: %s", r.agent.name, tid[:8], e)
                why += f"; hand-off to {lead.get('name')} refused ({e.status})"
            else:
                try:
                    todo = next((s["id"] for s in r.mesh.statuses(task["project_id"])
                                 if s.get("category") == "todo"), None)
                    if todo and r.cats.category(task) != "todo":
                        r.mesh.move(tid, todo)
                except MeshError as e:
                    log.warning("%s: start cap #%s: move: %s", r.agent.name, tid[:8], e)
                self._call("_handed", self._life_coord().handed, tid)
                r._comment(tid, f"🔁 START CAP: {why}. Handed to {lead.get('name')} to decide how to "
                                   "unblock it.", key=f"start-cap|{store_mod.now().strftime('%Y-%m-%d')}")
                log.info("%s: #%s start cap: routed to %s", r.agent.name, tid[:8], lead.get("name"))
                return
        log.info("%s: #%s start cap: kept until tomorrow: %s", r.agent.name, tid[:8], why)
        self._call("_keep_until_tomorrow", self.keep_until_tomorrow, tid, f"🔁 START CAP: {why}.")

    def cap_at_resume(self, a: Attempt) -> bool:
        """The turn cap of a work attempt is applied when it is about to resume (``_turn_cap``), not
        when the capped turn settles: the turn's own outcome is then read and recorded first (a WAIT
        waits, a NEXT counts as progress) instead of being lost to the cap. Any other attempt (a
        review) is capped at settle, before the outcome is read."""
        return a.mode == "work"

    def turn_cap(self, a: Attempt, task: dict | None) -> None:
        """The attempt used ``max_turns`` turns (called from ``_resume_one``, after the capped turn's
        outcome was recorded). An attempt that still made progress (>= ``turn_cap_progress_min`` step/next among its last
        ``TURN_CAP_WINDOW`` declared outcomes) ends as completed and stays with the same agent, whose
        next start is a fresh session; the restart is a start, so ``daily_start_cap`` bounds the loop
        (and is required for it). An exhausted NEXT streak never restarts the session. No recent
        progress, no start cap or a spent one: the task goes up (RUNNER GAVE UP)."""
        r = self.runner
        why = f"stopped after {a.turns} turns on this task"
        verdict = ""
        if task:
            if self.over_next_streak(a, task):
                return
            recent = r.store.recent_outcomes(a.id, runner_env.TURN_CAP_WINDOW)
            progress = sum(1 for k in recent if k in ("step", "next"))
            cap = r.cfg.daily_start_cap
            starts = r.store.starts_today(a.agent, a.task_id)
            if progress < r.cfg.turn_cap_progress_min:
                verdict = f"no recent progress ({progress} step/next of the last {len(recent)} outcomes)"
            elif not cap:
                verdict = "daily_start_cap is off, so a restart would not be bounded"
            elif starts >= cap:
                verdict = f"start cap reached ({starts} starts today)"
            else:
                note = (f"turn cap: continued in a fresh session ({progress} step/next of the last "
                        f"{len(recent)} outcomes after {a.turns} turns)")
                log.info("%s: #%s %s", r.agent.name, a.task8, note)
                r.store.event(a.id, "turn_cap", "continued: " + note)
                r.emit("cap", a, cap="turn cap", continued=True, progress=progress, window=len(recent))
                # before the release: the next start of the card leases these paths again, a slot held
                # for uncommitted changes included (``_turn_cap_carry``)
                self._marks().set(runner_env.TURN_CAP_CARRY_MARK,
                                {"attempt": a.id, "workspaces": list(a.workspaces), "source": "turn_cap"},
                                a.task_id)
                self._call("_finish", self._life_coord().finish, a, "completed", note)
                return
            why += f"; not continued: {verdict}"
            log.info("%s: #%s turn cap: handing up: %s", r.agent.name, a.task8, verdict)
        r.store.event(a.id, "turn_cap", "handed up" + (f": {verdict}" if verdict else ""))
        self._call("_give_up", self._life_coord().give_up, a, task, why)

    def cap_observation(self, task_id: str) -> Attempt | None:
        r = self.runner
        obs_id = self._marks().get(CAP_OBSERVATION, task_id)
        a = r.store.get(obs_id) if obs_id else None
        return a if a and a.state == "failed" and a.note.startswith(runner_env.DAILY_CAP_NOTES) else None

    def check_cap_event(self, a: Attempt) -> None:
        r = self.runner
        observed = self._call("_cap_observation", self.cap_observation, a.task_id)
        if not observed or observed.id != a.id or a.wait.get("cap_wake"):
            return
        task = r._task(a.task_id)
        if not r._still_ours(task, a.mode) or r.store.open_for_task(r.agent.name, a.task_id):
            return
        wait = dict(a.wait)
        if wait.get("kind") not in ("pipeline", "mr", "card"):
            return
        override = self._call("_cap_instruction_override", self.cap_instruction_override, task, a)
        if override:
            comment_id, author_id, body = override
            wait.pop("cap_override_consumed", None)
            wait.update(cap_wake="project lead explicitly changed instructions",
                        cap_override={"attempt_id": a.id, "comment_id": comment_id, "author_id": author_id,
                                      "body": body})
            r.store.update(a, wait=wait)
            r.store.event(a.id, "cap_override", comment_id)
            return
        # Only the declared event can release the cap: no age re-check, comments,
        # cycles or observation errors. Ordinary static and admission gates still apply.
        check = copy.deepcopy(wait)
        check.update(started=store_mod.iso(), rechecks=0)
        check.pop("ci_observation", None)
        event = wake_mod.check(r.mesh, r.cats, r.gitlab, task, check, r.agent_id, [], store_mod.now(),
                           max_wait=dt.timedelta(days=36500), first_recheck=dt.timedelta(days=36500),
                           delivery_reader=lambda key: self._call("_ci_delivered", self._wake_coord().ci_delivered, a.task_id, key))
        met = check.pop("met", False)
        check.pop("settled", None)
        check.pop("recheck_due", None)
        signature = json.dumps([check.get("kind"), check.get("target"), check.get("seen"), event],
                               sort_keys=True)
        if not met and check.get("seen") != wait.get("seen"):
            check.pop("cap_event_signature", None)   # a retry ran again before settling
        if met and event and signature != wait.get("cap_event_signature"):
            check.update(cap_wake=event, cap_event_signature=signature)
            if check.get("ci_observation"):
                check["ci_delivery"] = check.pop("ci_observation")
            r.store.event(a.id, "cap_event", event)
        # Do not move updated_at on every poll: it is also the daily-cap clock.
        check["started"] = wait.get("started", "")
        if check != wait:
            r.store.update(a, wait=check)

    def cap_instruction_override(self, task: dict, a: Attempt) -> tuple[str, str, str] | None:
        """Only an addressed, fresh instruction from the configured project lead.

        Comment identity and authorship come from Mesh, never from its text or
        metadata. Persisting the receipt with this observation fences replay.
        """
        r = self.runner
        raw = r.cfg.project_leads.get(task.get("project_id", ""), "")
        if not raw:
            return None
        # The mark belongs to this exact observation generation and never moves
        # when a pipeline's seen state updates the attempt's updated_at.
        mark = self._marks().get_entry(CAP_OBSERVATION, a.task_id)
        since = mark.at if mark and mark.value == a.id else None
        if since is None:
            return None
        candidates = []
        for c in reversed(r._comments(a.task_id)):
            if (a.wait.get("cap_override_consumed")
                    and c.get("id") == (a.wait.get("cap_override") or {}).get("comment_id")):
                continue
            metadata = c.get("metadata")
            value = metadata.get("runner_cap_override") if isinstance(metadata, dict) else None
            if not isinstance(value, dict) or value != {"attempt_id": a.id, "action": "instructions_changed"}:
                continue
            at = selection_mod.parse_time(c.get("created_at"))
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            try:
                valid_id = str(uuid.UUID(c.get("id"))) == c.get("id")
            except (ValueError, TypeError, AttributeError):
                valid_id = False
            body = c.get("body")
            if (valid_id and author and author != r.agent_id and isinstance(body, str) and body.strip()
                    and len(body) <= 16384
                    and at is not None and since < at <= store_mod.now()
                    and c.get("author_type") != "system" and not c.get("auto_summary")):
                candidates.append((c["id"], author, body))
        if not candidates:
            return None
        # Fresh directory authorization is needed only for an addressed candidate,
        # never for ordinary observation polling or unrelated comments.
        try:
            agents = r.mesh.workspace_agents(r.me.get("workspace_id", ""))
        except MeshError:
            return None             # no override; the original target can still complete
        matches = [x for x in agents if x.get("id") == raw]
        if not matches:
            matches = [x for x in agents if str(x.get("name") or "").casefold() == raw.casefold()]
        lead = matches[0] if len(matches) == 1 else None
        lead_id = (lead or {}).get("id")
        if not lead_id or lead_id == r.agent_id:
            return None
        return next((c for c in candidates if c[1] == lead_id), None)

    def family_hold(self, task: dict) -> str:
        """Epics and parents: an umbrella whose open children all sit parked is not
        fed; a parent is fed again only when a child changed status or someone wrote."""
        r = self.runner
        if not int(task.get("subtask_count") or 0):
            return ""
        try:
            kids = [k for k in r.mesh.subtasks(task["id"]) if r.cats.category(k) in runner_env.OPEN_CHILD]
        except MeshError:
            return ""                         # the feeder fails open here too
        if not kids:
            return ""
        if all(k.get("delegation_level") == "supervised" or k.get("human_gate")
               or r.cats.category(k) == "backlog" for k in kids):
            return "umbrella: all open children are parked, gated or in backlog"
        print_ = ",".join(sorted(f"{k['id'][:8]}:{k.get('status_id')}" for k in kids))
        prev = self._marks().get_entry(CHILDREN, task["id"])
        if prev and prev.value == print_:
            since = prev.at
            if since and not wake_mod.foreign_comment(r._comments(task["id"]), r.agent_id, since):
                return f"parent waits on {len(kids)} open children; none changed since the last feed"
        return ""

    def launch_read_only(self, a: Attempt | None) -> bool:
        """True when the launch of ``a`` is a sandboxed metadata-receipt turn (same rule as _spawn)."""
        r = self.runner
        if a is None:
            return False
        scope = self._marks().get_raw(runner_env.WORKSPACE_SCOPE_MARK, a.task_id)
        if (a.workspaces or not workspace_scope.metadata_receipt(scope[0] if scope else None, a.id)
                or r.pool.leased_to(a.id)):
            return False
        try:
            return bool(workspace_scope.read_only(r._task(a.task_id)))
        except MeshError:
            return True

    def quota_admission_required(self, a: Attempt | None) -> bool:
        if a is None:
            return False
        return self._marks().get(QUOTA_ADMISSION_REQUIRED, a.task_id) == a.id

    def hook_env(self, task_id: str, mode: str, phase: str, attempt: Attempt | None = None,
                  gate: dict | None = None, attestation: dict[str, str] | None = None) -> dict:
        """Hooks get the allowlisted environment (no runner or lane secrets), what the
        task and turn are, the Mesh checkout (writer identity) once there is one, and
        everything the gate said so far as MESH_RUNNER_GATE_<KEY>."""
        r = self.runner
        env = {k: v for k, v in os.environ.items() if k in runner_env.ENV_PASSTHROUGH or k.startswith("LC_")}
        env.update(MESH_RUNNER_AGENT=r.agent.name, MESH_RUNNER_AGENT_ID=r.agent_id,
                   MESH_RUNNER_TASK=task_id, MESH_RUNNER_MODE=mode, MESH_RUNNER_PHASE=phase,
                   MESH_RUNNER_HARNESS=attempt.harness if attempt else r.agent.harness,
                   MESH_RUNNER_ATTEMPT=attempt.id if attempt else "")
        if prechange_handoff.eligible(r, task_id, mode, phase):
            env["MESH_RUNNER_PRECHANGE_HANDOFF_V1"] = "1"
        if getattr(r.agent, 'gate_owner_admission', None) and r.cfg.config_path:
            env["MESH_RUNNER_GATE_OWNER_CHECK"] = json.dumps([
                sys.executable, str(Path(gate_owner.__file__).resolve())])
        if phase in ("reserve", "admit") and self._call("_neurohub_rule_eligible", self.neurohub_rule_eligible, task_id, mode):
            env[neurohub.TEXT_ELIGIBLE_VAR] = "1"
        if phase == 'reserve' and self._call("_neurohub_work_rule_eligible", self.neurohub_work_rule_eligible, task_id, mode, attempt):
            env[neurohub.WORK_ELIGIBLE_VAR] = '1'
        if phase in ("reserve", "admit", "paid-recheck") and neurohub_work_mod.native_qa_eligible(
                r, task_id, mode, attempt if (gate or {}).get("RES_NATIVE_QA") == "1" else None):
            env["MESH_RUNNER_NATIVE_QA_ELIGIBLE"] = "1"
        if mode == source_review.MODE:
            unit = source_review.unit_for(r, task_id, attempt)
            if unit:
                env["MESH_RUNNER_SOURCE_REVIEW"] = json.dumps(unit, sort_keys=True)
        if phase in ("reserve", "admit") and self._call("_quota_admission_required", self.quota_admission_required, attempt):
            env["MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY"] = "1"
        if phase in ("reserve", "admit") and task_id in r._launch_obs:
            env.update(r._launch_obs[task_id][2].gate_env())      # opaque evidence, never a grant
        co = (attempt.checkout if attempt else None) or {}
        if co.get("request_id"):
            env.update(MESH_RUNNER_CHECKOUT_REQUEST=str(co["request_id"]),
                       MESH_RUNNER_CHECKOUT_GENERATION=str(co.get("generation") or ""),
                       MESH_RUNNER_CHECKOUT_SESSION=str(co.get("session_id") or ""))
        for k, v in (gate or {}).items():
            if k != start_gate_mod.LIMIT_WORK_INTAKE:
                env[f"MESH_RUNNER_GATE_{k}"] = v
        if phase == "end":
            att = dict(attestation) if isinstance(attestation, dict) else {}
            if not any(att.values()) and attempt is not None:
                att = dict(r._prechange_end_meta.get(attempt.id) or {})
            if not any(att.values()):
                att = self._call("_pending_attestation", self.pending_attestation, task_id, gate)
            for src_key, env_key in (
                ("actual_model", "MESH_RUNNER_ACTUAL_MODEL"),
                ("actual_provider", "MESH_RUNNER_ACTUAL_PROVIDER"),
                ("actual_family", "MESH_RUNNER_ACTUAL_FAMILY"),
                ("actual_source", "MESH_RUNNER_ACTUAL_SOURCE"),
            ):
                if att.get(src_key):
                    env[env_key] = att[src_key]
        return env

    def probe_adapter(self, harness: str):
        """The Codex adapter a probe applies to: headless, or interactive wrapping Codex (None: other harness)."""
        r = self.runner
        adapter = r.adapter_for(harness)
        if not r.agent.launch_probe_command:
            return None
        if isinstance(adapter, interactive.InteractiveAdapter):
            return adapter if isinstance(adapter.base, adapters_codex.CodexAdapter) else None
        return adapter if isinstance(adapter, adapters_codex.CodexAdapter) else None

    def capture_launch(self, task_id: str, attempt: Attempt | None) -> launch_probe.Observation | None:
        """Early read-only observation of the real candidate launch, after env_command and route
        selection. Once per candidate (reserve and admit share it); a changed route/profile/argv/
        binary/config recaptures. Evidence only: it never grants capacity."""
        r = self.runner
        try:
            env = self._call("_fresh_env", self.fresh_env, task_id, reason="probe")
            harness = r._routed_harness
            adapter = self._call("_probe_adapter", self.probe_adapter, harness)
            if adapter is None:
                r._launch_obs.pop(task_id, None)
                return None
            if r.headless_task_route(task_id) is not None:
                adapter = r.task_adapter(harness, task_id)
            sid = attempt.session_id if attempt else ""
            use_resume = bool(attempt and sid and attempt.harness == harness)
            argv = (adapter.resume_argv if use_resume else adapter.start_argv)(
                sid, r.agent.profile_dir, [Path(p) for p in (attempt.workspaces if attempt else [])])
            if isinstance(adapter, interactive.InteractiveAdapter):
                argv = self._call("_with_override_marks", self._life_coord().with_override_marks, adapter, argv, task_id, harness)
                if self._call("_launch_read_only", self.launch_read_only, attempt):
                    argv = adapter.with_read_only(argv)     # the launch sandboxes it the same way
                argv = interactive.native_tail(argv)
            context = launch_probe.build_context(argv, env, r.agent.profile_dir)
            key = launch_probe.fingerprint(context)
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, chat_diag.EnvDenied) as exc:
            log.warning("%s: #%s launch candidate unavailable: %s", r.agent.name, task_id[:8], type(exc).__name__)
            obs = launch_probe.unknown(launch_probe.LOCAL["invalid"])
            r._launch_obs[task_id] = ("", time.monotonic(), obs)
            return obs
        cached = r._launch_obs.get(task_id)
        if cached and cached[0] == key and time.monotonic() - cached[1] < self._const("LAUNCH_OBS_TTL"):
            return cached[2]
        obs = launch_probe.observe(launch_probe.helper_command(r.agent.launch_probe_command,
                                                            r.agent.launch_probe_version), context,
                                   version=r.agent.launch_probe_version, write_policy=r._lane_write_policy)
        r._launch_obs[task_id] = (key, time.monotonic(), obs)
        return obs

    def launch_hold_reason(self, obs: launch_probe.Observation) -> str:
        if obs.status == "quota_blocked":
            return f"account capacity: launch observation quota_blocked ({obs.reason})"
        return f"account capacity: launch observation unproven ({obs.reason})"

    def run_hook(self, argv: list[str], env: dict, timeout: int, *, pass_fds=()) -> tuple[int, str, str]:
        """(rc, stdout, stderr); rc -1 = could not run. Own process group, killed whole
        on timeout; no stdin."""
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, text=True, env=env, start_new_session=True,
                                    pass_fds=pass_fds)
        except (OSError, ValueError) as e:
            return -1, "", f"{type(e).__name__}: {e}"
        try:
            # in slices: a gate that takes minutes must not freeze the lane's status row meanwhile
            out, err = progress.communicate(proc, None, timeout)
        except subprocess.TimeoutExpired:
            progress.kill_process(proc, group=True)
            return -1, "", "timed out"
        finally:
            progress.close_pipes(proc)
        return proc.returncode, out, err

    @staticmethod
    def kv(text: str) -> dict:
        out = {}
        for line in text.splitlines():
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                if re.fullmatch(r"[A-Z][A-Z0-9_]{0,40}", k.strip()):
                    out[k.strip()] = v.strip()
        return out

    @staticmethod
    def neurohub_reservation(a: Attempt, gate: dict) -> tuple | None:
        """Bind an admitted server reservation to its paid profile and current writer."""
        co = a.checkout or {}
        profile = gate.get("RES_PROFILE")
        reservation = gate.get("RES_ID")
        generation = co.get("generation")
        route_generation = neurohub.route_generation({
            neurohub.ROUTE_GENERATION_VAR: gate.get("RES_TASK_ROUTE_GENERATION"),
        })
        if (profile not in neurohub.PROFILE_REFS or not route_generation
                or gate.get("RES_TASK_ROUTE") != profile or gate.get("RES_BACKEND") != "server"
                or not isinstance(reservation, str) or not reservation
                or gate.get("RES_ADMITTED") != "1" or gate.get("RES_CONSUMED") != "1"
                or type(generation) is not int or generation < 1 or gate.get("RES_GENERATION") != str(generation)
                or not co.get("request_id") or not co.get("session_id")):
            return None
        return (a.id, a.turns + 1, generation, co["request_id"], co["session_id"], reservation, profile, route_generation)

    def gate(self, phase: str, task_id: str, mode: str, attempt: Attempt | None = None,
              gate: dict | None = None, *, require_capacity: bool = False) -> tuple[str, dict]:
        r = self.runner
        return start_gate_mod.run(r, phase, task_id, mode, attempt, gate, require_capacity=require_capacity)

    def note_route_hold(self, reason: str, at: dt.datetime | None = None) -> bool:
        """One operator alert when the runtime route has held this lane with the same reason for
        ROUTE_HOLD_ALERT_SECONDS, never repeated within the episode. The episode begins at the first hold with that reason and ends when
        a start gate passes, the route gives another reason or the gate holds for a reason that is not
        the route's. True when this call signalled."""
        r = self.runner
        if not (reason.startswith("route:") or reason == runner_messages.GATE_PUBLIC_REASONS["profile"]):
            r._route_hold_seen = None
            return False
        at = at or store_mod.now()
        seen = r._route_hold_seen
        if seen is None or seen[0] != reason:
            r._route_hold_seen = (reason, at)
            return False
        if (at - seen[1]).total_seconds() < runner_env.ROUTE_HOLD_ALERT_SECONDS:
            return False
        since = store_mod.iso(seen[1])
        minutes = int((at - seen[1]).total_seconds() // 60)
        text = (f"[mesh-runner] Lane {r.agent.name} has been held by its runtime route for {minutes} min "
                f"with one reason: {reason[:200]}. It starts no work until the route changes. "
                f"Held since {since}.")
        return operator_alert.signal(r.store, "route_hold:" + r.agent.name, since, text, r.emit,
                                     now=at, repeat_hours=math.inf, incident="route_hold",
                                     lane=r.agent.name, reason=reason[:300])

    def turn_end(self, task_id: str, mode: str, attempt: Attempt | None, gate: dict, outcome: str,
                  *, require_confirmation: bool = False, attestation: dict[str, str] | None = None) -> bool:
        """Tell the operator's hook a turn is over (release what the gate reserved)."""
        r = self.runner
        if not gate:
            return True
        if not r.agent.turn_end_command:
            return False
        env = self._call("_hook_env", self.hook_env, task_id, mode, "end", attempt, gate, attestation=attestation)
        env["MESH_RUNNER_OUTCOME"] = outcome
        rc, out, err = self._call("_run_hook", self.run_hook, r.agent.turn_end_command, env, timeout=60)
        # a reservation is released only when the hook confirms it; until then it stays pending
        confirmed = rc == 0 and (not require_confirmation or self._call("_kv", self.kv, out).get("RELEASE_CONFIRMED") == "1")
        if (confirmed and outcome in runner_env.CAPACITY_RELEASING_OUTCOMES and r._agent_gate_hold
                and r._agent_gate_hold[0] == runner_messages.GATE_PUBLIC_REASONS["capacity"]):
            # A local writer released real capacity: ask the gate again, never
            # treat the event itself as authorization to start another writer.
            self._call("_clear_agent_gate_hold", self.clear_agent_gate_hold)
        if confirmed and outcome in runner_env.CAPACITY_RELEASING_OUTCOMES and getattr(r, "_pool_gate_hold", None):
            profile = str((gate or {}).get("RES_PROFILE") or "")
            if profile and (held := r._pool_gate_hold.get(profile)) and held.get("slot_only"):
                self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, profile)
        if rc != 0:
            log.warning("%s: turn-end hook #%s rc=%s: %s", r.agent.name, task_id[:8], rc,
                        (err or out).strip()[:200])
        return confirmed

    def remember_gate(self, a: Attempt, gate: dict) -> None:
        mark_store = self._marks()
        if mark_store.is_set(GATE, a.task_id):
            self._call("_release_gate", self.release_gate, a, "superseded")      # never overwrite a live reservation
        if gate:
            mark_store.set(GATE, gate, a.task_id)
            if self._call("_is_prechange_gate", self.is_prechange_gate, gate):
                self._call("_remember_prechange_task", self.remember_prechange_task,
                    a.task_id,
                    str(gate.get("RES_PRECHANGE_PROFILE") or ""),
                    str(gate.get("RES_PRECHANGE_DIGEST") or ""),
                    str(gate.get("RES_PRECHANGE_HARNESS") or ""),
                    a.mode,
                )

    def gate_of(self, a: Attempt) -> dict:
        return self._marks().get(GATE, a.task_id) or {}

    def log_hold(self, kind: str, task8: str, reason: str, episode: str = "") -> None:
        """Log a hold once per episode (re-logged every HOLD_RELOG_SECONDS), not on every
        GATE_HOLD_SECONDS re-check: a card held for an hour is one event, not thirty. An episode
        ends when the task gets past the check that held it (`_clear_hold_log`), so the next
        hold of the same task logs at once, even with the same reason."""
        r = self.runner
        key = (task8, episode or kind)
        now = time.monotonic()
        last_reason, last_at = r._hold_log_at.get(key, ("", -runner_env.HOLD_RELOG_SECONDS))
        # a changed reason logs at once, also a return to an earlier one (A -> B -> A)
        if reason == last_reason and now - last_at < runner_env.HOLD_RELOG_SECONDS:
            return
        r._hold_log_at[key] = (reason, now)
        for k in [k for k, (_, t) in r._hold_log_at.items() if now - t > 2 * runner_env.HOLD_RELOG_SECONDS]:
            del r._hold_log_at[k]
        log.info("%s: #%s %s held: %s", r.agent.name, task8, kind, reason)

    def clear_hold_log(self, task8: str, *episodes: str) -> None:
        """The task got past a hold check: forget that hold's log entries (all of the task's
        when no episode is named), so a later hold of the same task is a new episode."""
        r = self.runner
        for k in [k for k in r._hold_log_at if k[0] == task8 and (not episodes or k[1] in episodes)]:
            del r._hold_log_at[k]

    def release_gate(self, a: Attempt, outcome: str) -> None:
        """Release the active gate and update the turn's admission and handback state."""
        r = self.runner
        gate = self._call("_gate_of", self.gate_of, a)
        if not gate:
            if outcome == "turn-end":
                self._call("_ship_handed_back", self._merge_coord().ship_handed_back, a)      # no writer slot was held: the card is free now
            return
        router = getattr(r, "_limit_router", None)
        if router is not None:
            r._limit_released.pop(a.id, None)
            release_scope = self._call("_limit_scope", self.limit_scope, a)
            admitted = r._limit_admits.pop(a.id, None)
            binding = self._call("_limit_admission_binding", self.limit_admission_binding, a, gate)
            admission = admitted[2] if admitted and admitted[:2] == (a.turns, binding) else None
        att = {k: str(v) for k, v in (getattr(r, "_prechange_end_meta", {}).get(a.id) or {}).items()
               if isinstance(v, str) and v}
        if not self.end_reservation(a, gate, outcome, marked=True, attestation=att):
            return
        if router is not None and runner_env._requires_release_confirmation(gate) and outcome in ("turn-end", "pre-send-quota"):
            # A pre-send quota retry restores the prior turn count. Its
            # work intake follows the exact pending prompt through that rollback.
            work_intake_key = str(a.turns) if outcome == "turn-end" else self._call("_limit_prompt_retry_key", self.limit_prompt_retry_key,
                a.wait.get("interactive_prompt_intent"), a.turns)
            r._limit_released[a.id] = runner_env._LimitRelease(release_scope, admission, work_intake_key)
        if outcome == "turn-end":
            self._call("_ship_handed_back", self._merge_coord().ship_handed_back, a)

    def end_reservation(self, a: Attempt, gate: dict, outcome: str, *, marked: bool = False,
                        attestation: dict[str, str] | None = None) -> bool:
        """Journal the exact reservation before end. A refused resume has no active gate mark.

        Return whether another reservation may proceed. Only a confirmed release clears
        a pending entry. Ordinary intents run end once and require no confirmation.
        """
        r = self.runner
        need_confirm = runner_env._requires_release_confirmation(gate)
        if need_confirm:
            first = store_mod.now()
            entry = {
                "gate": gate, "mode": a.mode, "attempt": a.id, "outcome": outcome, "tries": 0,
                "first_at": store_mod.iso(first), "next_at": store_mod.iso(first + dt.timedelta(seconds=runner_env.RELEASE_RETRY_SECONDS[0]))}
            if attestation:
                entry["attestation"] = attestation
            self._call("_put_pending", self.put_pending, a.task_id, entry)
        if marked:
            self._marks().clear(GATE, a.task_id)
        confirmed = self._call("_turn_end", self.turn_end, a.task_id, a.mode, a, gate, outcome,
                               require_confirmation=need_confirm, attestation=attestation or None)
        if not need_confirm:
            return True
        if confirmed:
            self._call("_drop_pending", self.drop_pending, a.task_id, gate["RES_ID"])
            return True
        r.store.event(a.id, runner_env.GATE_RELEASE_PENDING, outcome)
        log.warning("%s: #%s gate release unconfirmed (%s); reservation kept, retrying",
                    r.agent.name, a.task8, outcome)
        return False

    def pending_releases(self, task_id: str, agent: str | None = None) -> list[dict]:
        """The unconfirmed gate releases of a card, one entry per server reservation."""
        r = self.runner
        items = self._marks().get(GATE_RELEASE_PENDING, task_id, agent=agent or r.agent.name) or []
        return [x for x in items
                if isinstance(x, dict) and isinstance(x.get("gate"), dict) and x["gate"].get("RES_ID")]

    def save_pending(self, task_id: str, items: list[dict]) -> None:
        mark_store = self._marks()
        if items:
            mark_store.set(GATE_RELEASE_PENDING, items, task_id)
        else:
            mark_store.clear(GATE_RELEASE_PENDING, task_id)

    def put_pending(self, task_id: str, entry: dict) -> None:
        res = entry["gate"]["RES_ID"]
        items = [x for x in self._call("_pending_releases", self.pending_releases, task_id) if x["gate"]["RES_ID"] != res]
        self._call("_save_pending", self.save_pending, task_id, items + [entry])

    def drop_pending(self, task_id: str, res: str) -> None:
        self._call("_save_pending", self.save_pending, task_id, [x for x in self._call("_pending_releases", self.pending_releases, task_id) if x["gate"]["RES_ID"] != res])

    def pending_attestation(self, task_id: str, gate: dict | None) -> dict[str, str]:
        r = self.runner
        res_id = str((gate or {}).get("RES_ID") or "")
        if not res_id or getattr(r, "store", None) is None:
            return {}
        for pend in self._call("_pending_releases", self.pending_releases, task_id):
            if pend.get("gate", {}).get("RES_ID") == res_id and isinstance(pend.get("attestation"), dict):
                return {str(k): str(v) for k, v in pend["attestation"].items() if isinstance(v, str) and v}
        return {}

    def escalate_gate_release(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> None:
        r = self.runner
        res_id = str((pend.get("gate") or {}).get("RES_ID") or "")
        since = str(pend.get("first_at") or store_mod.iso(at))
        text = (f"[mesh-runner] Lane {r.agent.name} failed to confirm gate release for #{task_id[:8]} "
                f"(res={res_id[:12] or '?'}, outcome={pend.get('outcome') or 'turn-end'}) after {tries} tries "
                f"since {since}. Retries stopped; card held locally to prevent checkout_generation spin.")
        operator_alert.signal(
            r.store, f"gate_release:{r.agent.name}:{task_id[:8]}", since, text, r.emit,
            now=at, repeat_hours=math.inf, incident="gate_release_exhausted", lane=r.agent.name,
            task_id=task_id, reservation_id=res_id, tries=tries)

    def mark_gate_release_escalated(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> dict:
        r = self.runner
        gate = pend["gate"]
        update = dict(pend, tries=tries, escalated=True, escalated_at=store_mod.iso(at))
        attempt_id = pend.get("attempt") or ""
        if attempt_id and r.store.get(attempt_id) is not None:
            r.store.event(attempt_id, "gate_release_escalated",
                             f"tries={tries} res={gate.get('RES_ID')}")
        self._call("_escalate_gate_release", self.escalate_gate_release, task_id, update, tries, at)
        return update

    def retry_gate_releases(self) -> None:
        """Each tick: resend unconfirmed admitted gate releases on their backoff, bounded by
        ``GATE_RELEASE_MAX_RETRIES``. Non-admitted intents are cleaned up and dropped; once a
        release hits the retry cap it escalates once via ``operator_alert`` and stops retrying
        while keeping the local writer hold so ``checkout_generation`` cannot spin."""
        r = self.runner
        for task_id in self._marks().marked_tasks(GATE_RELEASE_PENDING):
            items = self._call("_pending_releases", self.pending_releases, task_id)
            kept = []
            for pend in items:
                gate = pend["gate"]
                if not runner_env._requires_release_confirmation(gate):
                    try:
                        attempt = r.store.get(pend.get("attempt") or "")
                        self._call("_turn_end", self.turn_end, task_id, pend.get("mode") or "work", attempt, gate,
                                       pend.get("outcome") or "turn-end", require_confirmation=False,
                                       attestation=pend.get("attestation"))
                    except Exception as e:
                        log.warning("%s: non-admitted gate cleanup #%s: %s",
                                    r.agent.name, task_id[:8], type(e).__name__)
                    log.info("%s: #%s dropped non-admitted intent from gate_release_pending",
                             r.agent.name, task_id[:8])
                    continue
                if pend.get("escalated"):
                    kept.append(pend)
                    continue
                existing_tries = int(pend.get("tries") or 0)
                if existing_tries >= runner_env.GATE_RELEASE_MAX_RETRIES:
                    kept.append(self._call("_mark_gate_release_escalated", self.mark_gate_release_escalated, task_id, pend, existing_tries, store_mod.now()))
                    continue
                due = selection_mod.parse_time(pend.get("next_at"))
                if due is not None and store_mod.now() < due:
                    kept.append(pend)
                    continue
                try:
                    attempt = r.store.get(pend.get("attempt") or "")
                    if self._call("_turn_end", self.turn_end, task_id, pend.get("mode") or "work", attempt, gate,
                                      pend.get("outcome") or "turn-end", require_confirmation=True,
                                      attestation=pend.get("attestation")):
                        log.info("%s: #%s gate release confirmed on retry %d", r.agent.name, task_id[:8],
                                 existing_tries + 1)
                        if attempt is not None and (pend.get("outcome") or "turn-end") == "turn-end":
                            self._call("_ship_handed_back", self._merge_coord().ship_handed_back, attempt)
                        continue
                except Exception as e:                   # never cost the rest of the tick
                    log.warning("%s: gate release retry #%s: %s", r.agent.name, task_id[:8], type(e).__name__)
                at = store_mod.now()
                tries = existing_tries + 1
                if tries >= runner_env.GATE_RELEASE_MAX_RETRIES:
                    kept.append(self._call("_mark_gate_release_escalated", self.mark_gate_release_escalated, task_id, pend, tries, at))
                    continue
                step = runner_env.RELEASE_RETRY_SECONDS[min(tries, len(runner_env.RELEASE_RETRY_SECONDS) - 1)]
                update = dict(pend, tries=tries, next_at=store_mod.iso(at + dt.timedelta(seconds=step)))
                kept.append(update)
            self._call("_save_pending", self.save_pending, task_id, kept)

    def release_stale_gates(self) -> None:
        """Each tick, before this lane resumes or starts anything (so no start of it is in flight):
        give back a gate reservation still held by an attempt that has no turn, ready or waiting
        with no process. Every end of a turn releases its gate; one that did not (turns that
        ended unsent before that path released) left a consumed server slot behind. Such slots
        filled the lane's identity cap, and the lane-wide capacity hold then kept the holders' own
        resumes, whose admit would have released them, from asking the gate again. Released through
        ``_release_gate``: an unconfirmed release stays pending and is retried."""
        r = self.runner
        for task_id in self._marks().marked_tasks(GATE):
            a = r.store.open_for_task(r.agent.name, task_id)
            if a is None or a.state not in ("ready", "waiting"):
                continue
            if a.pid and interactive.pid_alive(a.pid):
                continue                       # a process is there: not proven turnless, keep it
            log.info("%s: #%s %s attempt without a process held a gate reservation; releasing it",
                     r.agent.name, a.task8, a.state)
            self._call("_release_gate", self.release_gate, a, "stale-gate")

    def local_writer(self, task_id: str) -> str:
        """The writer hold of a card another lane of this runner still holds: a gate reservation of a
        running turn or one whose release is pending. The server admits one writer per card, so a
        start now would create an attempt only to have admit refuse it (``task_writer_active``).
        Held before any attempt, checkout or lease; lifted by the holder's own release."""
        r = self.runner
        mark_store = self._marks()
        for agent in mark_store.holder_agents(GATE_RELEASE_PENDING, task_id):
            pending_items = self._call("_pending_releases", self.pending_releases, task_id, agent)
            if pending_items:
                # this lane's own unconfirmed release too: a new reservation waits until it is settled
                state = ("release escalated" if any(x.get("escalated") for x in pending_items)
                         else "release pending")
                return f"{runner_messages.GATE_PUBLIC_REASONS['writer']} (holder={agent}, state={state}, local)"
        for agent, gate in sorted(mark_store.holders(GATE, task_id).items()):
            if agent == r.agent.name:
                continue
            if not gate.get("RES_ID"):
                continue                         # nothing reserved on the server: no writer to wait for
            if not any(x.task_id == task_id for x in r.store.by_state(agent, store_mod.ACTIVE)):
                continue                         # a stale mark without a live turn holds nothing locally
            return f"{runner_messages.GATE_PUBLIC_REASONS['writer']} (holder={agent}, state=running, local)"
        return ""

    def renew_gate(self, a: Attempt) -> None:
        gate = self._call("_gate_of", self.gate_of, a)
        if gate:
            _, merged = self._call("_gate", self.gate, "renew", a.task_id, a.mode, a, gate)
            if merged != gate:
                self._marks().set(GATE, merged, a.task_id)

    def current_adapter_profile(self, harness: str) -> str:
        r = self.runner
        target = r.adapter_for(harness)
        return str(getattr(target, "profile", "") or "") if hasattr(target, "profile") else ""

    def base_adapter_profile(self, harness: str) -> str:
        r = self.runner
        target = r.adapter_for(harness)
        if not hasattr(target, "profile"):
            return ""
        return str(getattr(target, "_base_profile", getattr(target, "profile", "")) or "")

    def clear_pool_gate_hold(self, pool_ref: str, *, keep_streak: bool = False) -> None:
        r = self.runner
        held = r._pool_gate_hold.pop(pool_ref, None)
        if held:
            for tid in held.get("tasks", (held["source"],)):
                r._gate_hold.pop(tid, None)
                r._gate_implementations.pop(tid, None)
        if not keep_streak:
            r._gate_failures = {
                k: v for k, v in r._gate_failures.items()
                if not (len(k) >= 2 and k[0] == "pool" and k[1] == pool_ref)
            }

    def clear_pool_gate_hold_for_admit(self, task_id: str, gate: dict) -> None:
        """Clear only the pool hold matching an admitted task's own route."""
        r = self.runner
        if not r._pool_gate_hold:
            return
        res_profile = str(gate.get("RES_PROFILE") or "")
        res_task_route = str(gate.get("RES_TASK_ROUTE") or "")
        task_override = self._call("_task_route", self.task_route, task_id)
        card_routed = bool(task_override or res_task_route)
        harness = r._routed_harness
        profile = self._call("_current_adapter_profile", self.current_adapter_profile, harness)
        for pool_ref, held in list(r._pool_gate_hold.items()):
            if res_profile:
                if res_profile == pool_ref or (held["res_profile"] and res_profile == held["res_profile"]):
                    self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, pool_ref)
            elif (not held["res_profile"] and held["harness"] == harness
                  and held["profile"] == profile and held["card_routed"] == card_routed):
                self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, pool_ref)

    def matching_pool_hold(self, task_id: str, gate: dict | None, *, env_checked: bool) -> dict | None:
        """Return an active pool hold if ``task_id`` uses the held pool/route, else None."""
        r = self.runner
        now_mono = time.monotonic()
        for pool_ref in [k for k, v in r._pool_gate_hold.items() if now_mono >= v["until"]]:
            r._pool_gate_hold.pop(pool_ref, None)
        if not r._pool_gate_hold:
            return None
        cand_res_profile = str((gate or {}).get("RES_PROFILE") or "")
        cand_res_task_route = str((gate or {}).get("RES_TASK_ROUTE") or "")
        cand_task_route = self._call("_task_route", self.task_route, task_id)
        cand_card_routed = bool(cand_task_route or cand_res_task_route)
        for held in r._pool_gate_hold.values():
            if cand_task_route and held["harness"] and cand_task_route != held["harness"]:
                continue
            if cand_res_profile:
                if cand_res_profile == held["pool"] or (held["res_profile"] and cand_res_profile == held["res_profile"]):
                    return held
                continue
            if cand_res_task_route:
                if cand_res_task_route == held["pool"] or (
                        held["res_task_route"] and cand_res_task_route == held["res_task_route"]):
                    return held
                continue
            if env_checked:
                cand_harness = r._routed_harness
                cand_profile = self._call("_current_adapter_profile", self.current_adapter_profile, cand_harness)
                cand_routed = r._card_routed or cand_card_routed
            elif not r.agent.env_command:
                cand_harness = cand_task_route or r.agent.harness
                cand_profile = self._call("_base_adapter_profile", self.base_adapter_profile, cand_harness)
                cand_routed = cand_card_routed
            else:
                continue
            if cand_profile and (cand_profile == held["pool"]
                                 or (held["res_profile"] and cand_profile == held["res_profile"])):
                return held
            if held["res_profile"]:
                continue
            if (held["harness"] == cand_harness and held["profile"] == cand_profile
                    and held["card_routed"] == cand_routed):
                return held
        return None

    def clear_agent_gate_hold(self) -> None:
        r = self.runner
        if r._agent_gate_hold:
            r._gate_hold.pop(r._agent_gate_hold[2], None)
            r._gate_implementations.pop(r._agent_gate_hold[2], None)
        r._agent_gate_hold = None
        r._gate_failures = {k: v for k, v in r._gate_failures.items() if k[0] != "agent"}

    def lift_overflow_hold(self, task_id: str) -> None:
        """The slot refusal that asked for overflow held this card (and, without account capacity,
        the lane): the overflow feed that follows at once asks the gate anew."""
        r = self.runner
        r._gate_hold.pop(task_id, None)
        r._gate_implementations.pop(task_id, None)
        if r._agent_gate_hold and r._agent_gate_hold[2] == task_id:
            self._call("_clear_agent_gate_hold", self.clear_agent_gate_hold)
        for pool_ref, held in list(r._pool_gate_hold.items()):
            if held["source"] == task_id:
                self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, pool_ref)

    def invalidate_capacity_holds(self, why: str) -> bool:
        """A confirmed change of pool state or runtime route makes a cached capacity/profile
        refusal stale. Lift only those holds (lane hold, per-task cached refusals and the READY
        delay that came from them) so the next ordinary cycle asks the full gate once more.
        Human, auth, ownership and task-only holds stay; a new refusal starts a fresh backoff."""
        r = self.runner
        lifted = False
        held = r._agent_gate_hold
        if held and runner_messages._is_capacity_hold_reason(held[0]):
            self._call("_clear_agent_gate_hold", self.clear_agent_gate_hold)
            lifted = True
        if r._pool_gate_hold:
            for pool_ref in list(r._pool_gate_hold):
                self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, pool_ref)
            lifted = True
        for tid in [t for t, h in r._gate_hold.items() if h and runner_messages._is_capacity_hold_reason(h[0])]:
            r._gate_hold.pop(tid, None)
            lifted = True
        for aid in list(r._capacity_resume):
            r._capacity_resume.discard(aid)
            if r._resume_hold.pop(aid, None) is not None:
                lifted = True
            r._resume_hold_reason.pop(aid, None)
            r._limit_hold_tasks.pop(aid, None)
        # every persisted provider-limit hold of the lane, also one a restarted runner has not read back
        # yet: the change makes it stale, a later restart must not restore it
        mark_store = self._marks()
        for tid in mark_store.marked_tasks(LIMIT_HOLD_UNTIL):
            mark_store.clear(LIMIT_HOLD_UNTIL, tid)
            lifted = True
        r._hold_route = None
        if lifted:
            log.info("%s: capacity hold lifted (%s); the next cycle re-checks the gate", r.agent.name, why)
        return lifted

    def route_event(self) -> None:
        """The runtime route changed since the lane hold was taken (provider fallback)."""
        r = self.runner
        if r._agent_gate_hold and r._hold_route is not None and r._hold_route != r._routed_harness:
            self._call("invalidate_capacity_holds", self.invalidate_capacity_holds, "route changed")

    def gate_implementation(self) -> str | None:
        """Fingerprint the operator-declared installed hook and helpers; unreadable is no event.

        Sample before execution: a concurrent install must not label an old verdict with new bytes.
        No import inference, source-repository revision or mtime stands in for the consumed files.
        """
        r = self.runner
        paths = r.agent.start_gate_implementation_files
        if not paths:
            return None
        digest = hashlib.sha256(json.dumps(r.agent.start_gate_command).encode())
        try:
            for path in paths:
                file_hash = hashlib.sha256()
                with Path(path).open("rb") as stream:
                    while chunk := stream.read(65536):
                        file_hash.update(chunk)
                digest.update(json.dumps([str(path), file_hash.hexdigest()]).encode())
        except (OSError, ValueError):
            return None
        return digest.hexdigest()

    def gate_event(self, task: dict) -> None:
        """Task, declared wake or installed implementation changes recheck the full gate."""
        r = self.runner
        held = r._gate_hold.get(task["id"])
        if not held:
            return
        previous = r._gate_implementations.get(task["id"])
        current = self._call("_gate_implementation", self.gate_implementation) if previous is not None else None
        changed = current is not None and current != previous
        woke = len(held) >= 4 and bool(held[3]) and runner_env.read_hold_wake(held[3][0]) not in (None, held[3][1])
        if woke:
            log.info("%s: #%s start hold lifted: its wake file changed", r.agent.name, task["id"][:8])
        if changed:
            log.info("%s: #%s start hold stale: installed gate implementation changed; rechecking",
                     r.agent.name, task["id"][:8])
        if changed or woke or (len(held) >= 3 and held[2] != (task.get("updated_at") or "")):
            r._gate_hold.pop(task["id"], None)
            r._gate_implementations.pop(task["id"], None)
            if r._agent_gate_hold and r._agent_gate_hold[2] == task["id"]:
                self._call("_clear_agent_gate_hold", self.clear_agent_gate_hold)
            if changed:
                for pool_ref in list(r._pool_gate_hold):
                    self._call("_clear_pool_gate_hold", self.clear_pool_gate_hold, pool_ref)

    def hold_reason(self, task: dict, mode: str, log_change: bool = True) -> str:
        """Every reason not to start this task now ('' = start). Shared by the
        loop and by `plan`, so the dry run says exactly what the loop does. A new
        reason is logged once (gate holds log themselves), so audits see why a task
        sits: dependencies, a park, an umbrella, a review cooldown."""
        r = self.runner
        reason = self._call("_hold_reason", self._hold_reason, task, mode, reconcile=log_change)
        if log_change and not reason and mode == "review" and self._call("_ship_merge_wait", self._merge_coord().ship_merge_wait, task):
            reason = runner_env.SHIP_MERGE_DECLARED          # the card now has a waiting attempt: not a start
        if log_change:
            tid = task["id"]
            if not reason:
                r._hold_logged.pop(tid, None)
            elif r._hold_logged.get(tid) != reason:
                r._hold_logged[tid] = reason
                if not reason.startswith("gate: "):
                    log.info("%s: #%s held: %s", r.agent.name, tid[:8], reason[:200])
        return reason

    def assignment_scope_reason(self, task: dict, mode: str, publish: bool = False) -> str:
        r = self.runner
        mark_store = self._marks()
        problem = workspace_scope.assignment_problem(task, lane=r.agent.name, workspace_id=r.me.get("workspace_id", ""),
                                     mode=mode)
        if problem is None:
            if publish and mark_store.is_set(ASSIGNMENT_PREFLIGHT, task["id"]):
                mark_store.clear(ASSIGNMENT_PREFLIGHT, task["id"])
            return ""
        evidence = json.dumps(problem, sort_keys=True)
        reason = (f"assignment preflight: {problem['reason']}; project={problem['project_id']}; "
                  f"next_actor={problem['next_actor']}; action: {problem['action']}")
        if publish:
            seen = mark_store.get(ASSIGNMENT_PREFLIGHT, task["id"])
            if seen != evidence:
                # Publish first: a failed comment must not acknowledge an undelivered diagnosis.
                r.mesh.add_comment(task["id"], reason + "\n\nassignment_preflight=" + evidence,
                                      key=r._note_key(task["id"], "assignment-preflight"))
                r._note_delivered(task["id"], "assignment-preflight")
                mark_store.set(ASSIGNMENT_PREFLIGHT, evidence, task["id"])
        return reason

    def _hold_reason(self, task: dict, mode: str, reconcile: bool = False) -> str:
        r = self.runner
        if self._call("_awaits_reviewer", self._review_coord().awaits_reviewer, task, mode):
            return effects_mod.REVIEW_ASSIGNMENT_REASON
        if delivery_hold := delivery_resolution.pending_reason(
                r.store, task["id"], lane=r.agent.name if mode == "work" else ""):
            return delivery_hold
        if reason := single_start.hold(r.store, r.agent.name, task["id"], resume=mode != "work"):
            return reason
        if mode == source_review.MODE:
            return source_review.hold(r, task)
        if reason := self._call("_assignment_scope_reason", self.assignment_scope_reason, task, mode, publish=reconcile):
            return reason
        if reason := r.pool.disk_hold():
            return reason
        if mode == "review" and task.get("human_gate"):
            # seen while it holds the task: the author's own question is answered when it is
            # lifted (_review_event), and nothing else reads the gate of a held review card
            mark_store = self._marks()
            seen = mark_store.get_entry(runner_env.GATE_SEEN_MARK, task["id"])
            if not seen or store_mod.now() - (seen.at or store_mod.now()) > dt.timedelta(minutes=10):
                mark_store.set(runner_env.GATE_SEEN_MARK, True, task["id"])
        reason = selection_mod.static_skip_reason(task, r.agent.policy, store_mod.now())
        if (reason.startswith("start_after ") and reconcile
                and r.effects.reconcile_orphan_schedule(task)):
            # the schedule was left by a wait that has ended (ours or another lane's): gone now
            task = dict(task, start_after=None)
            reason = selection_mod.static_skip_reason(task, r.agent.policy, store_mod.now())
        if reason:
            return reason
        from . import access_recovery
        if access_recovery.held(r.store, r.agent.name, task["id"]):
            return access_recovery.REASON
        if reason := self._call("_repo_preflight_hold", self._ws_coord().repo_preflight_hold, task, mode):
            return reason
        self._call("_gate_event", self.gate_event, task)
        self._call("_route_event", self.route_event)
        if reason := r.prestart.reason(task, mode, reconcile):
            return reason
        if r._agent_gate_hold:
            reason, until, source = r._agent_gate_hold
            if source in r._gate_hold and time.monotonic() < until:
                return f"gate: {reason}"
        held = r._gate_hold.get(task["id"])
        if held and time.monotonic() < held[1] and (len(held) < 3 or held[2] == (task.get("updated_at") or "")):
            return f"gate: {held[0]}"
        writer = self._call("_local_writer", self.local_writer, task["id"])
        if writer:
            if reconcile:
                self._call("_log_hold", self.log_hold, "start", task["id"][:8], writer, episode="writer")
            return f"gate: {writer}"
        if mode == "work":
            waiting = self._call("_cap_wait", self.cap_wait, task["id"])
            if waiting and not self._call("_inputs_changed", self.inputs_changed, task, waiting):
                if not self._call("_cap_day_rolled", self.cap_day_rolled, task, waiting):
                    return f"{runner_env.WAITING_FOR_INPUT}{waiting.get('kind') or 'cap'}"
        observed = self._call("_cap_observation", self.cap_observation, task["id"])
        event_ready = bool(observed and observed.wait.get("cap_wake"))
        if observed and not event_ready:
            if observed.wait.get("cap_override_consumed"):
                return ("observed WAIT; instruction reserved for attempt "
                        f"{observed.wait['cap_override_consumed']}; ambiguous spawn outcome requires writer verification")
            return "daily turn budget spent; observed WAIT unresolved; waits for its event or addressed project lead instructions"
        failed_rows = (r.store.by_agent_task_state(r.agent.name, task["id"], ("failed",))
                       if hasattr(r.store, "by_agent_task_state")
                       else r.store.by_state(r.agent.name, ("failed",)))
        failed = [(selection_mod.parse_time(a.updated_at), a.note or "") for a in failed_rows
                  if a.task_id == task["id"]]
        failed = [f for f in failed if f[0]]
        refed = self._marks().get_entry(GAVE_UP_REFED, task["id"]) if mode == "work" else None
        if refed and refed.at is not None:
            failed = [f for f in failed if f[0] > refed.at]     # the re-feed started the card over
        budget_until = r._budget_backoff.get(task["id"])
        if budget_until is not None and (r._task_backoff.get(task["id"]) != budget_until
                                         or time.monotonic() >= budget_until):
            r._budget_backoff.pop(task["id"], None)        # expired or replaced by another backoff
            budget_until = None
        if budget_until is not None and failed:
            at, note = max(failed, key=lambda f: f[0])
            # a lead that could not take a spent-budget task kept it until tomorrow: a new
            # comment releases that the same way as the no-lead hold below
            if note.startswith(runner_env.DAILY_CAP_NOTES) and self._call("_new_comment_since", self._life_coord().new_comment_since, task["id"], at):
                r._task_backoff.pop(task["id"], None)
                r._budget_backoff.pop(task["id"], None)
        if time.monotonic() < r._task_backoff.get(task["id"], 0):
            if task["id"] in r._budget_backoff and event_ready:
                pass                         # the event lifts only this budget backoff
            elif task["id"] in r._budget_backoff:          # still its own deadline (checked above)
                return "daily turn budget spent; waits for tomorrow (UTC) or a new comment"
            elif not self._call("_backoff_lifted", self.backoff_lifted, task):
                return "backing off after a failed start"
        elif task["id"] in r._backoff_inputs:
            r._backoff_inputs.pop(task["id"], None)         # over: its record goes with it
            r._backoff_checked.pop(task["id"], None)
        if failed:
            at, note = max(failed, key=lambda f: f[0])
            if note.startswith("wait correction required:"):
                if not self._call("_correction_rearmed", self._life_coord().correction_rearmed, task["id"], at):
                    return "wait correction required; waits for a foreign correction comment or own continue_next with a repair note"
            elif note.startswith(runner_env.DAILY_CAP_NOTES):
                # the per-day budget is spent: a restart today only runs one turn into the same
                # cap (no lead to take it). It waits for the next UTC day or a new comment; after
                # either, no cooldown applies and the other holds below still decide.
                if not event_ready and at.date() == store_mod.now().date() and not self._call("_new_comment_since", self._life_coord().new_comment_since, task["id"], at):
                    return "daily turn budget spent; waits for tomorrow (UTC) or a new comment"
            elif (note.startswith(("gave up:", "no readable outcome:"))
                  and "without a readable outcome" in note):
                # The no-outcome notice promises input, not a timed retry. Keep legacy
                # failed rows held across restart too; our own NEXT is not new input. A give-up
                # nobody could take (already re-fed that day) also starts on the next UTC day.
                rolled = note.startswith("gave up:") and at.date() < store_mod.now().date()
                if not rolled and not self._call("_new_comment_since", self._life_coord().new_comment_since, task["id"], at):
                    return "no readable outcome; waits for a comment from someone else"
            elif self._call("_failed_recently", self._life_coord().failed_recently, task["id"], at):
                return "failed recently; waits for a new comment"
        cached = r._hold_cache.get(task["id"])
        if cached and cached[0] == (task.get("updated_at") or ""):
            # A blocker closing, a child moving or a merge request changing does not touch
            # this task's updated_at: dependency and own-work verdicts are re-read after
            # 2 min, other review/epic verdicts after 10.
            ttl = 120 if cached[2].startswith(("blocked by", "review: the agent's own work",
                                                "dependencies unreadable")) else 600
            if (time.monotonic() - cached[1] < ttl
                    and time.monotonic() < r._hold_deadline.get(task["id"], float("inf"))):
                return cached[2]
        r._hold_deadline.pop(task["id"], None)
        r._hold_cache.pop(task["id"], None)   # re-read now: an empty verdict must not leave a stale hold
        if mode == "review":
            verdict = self._call("_review_hold", self._review_coord().review_hold, task)
        else:
            try:
                pairs = selection_mod.blocking_edges(r.mesh, r.cats, task["id"])
                blockers = [b for b, _edge in pairs]
                if blockers and self._call("_prep_cleared", self.prep_cleared, task, [e for _b, e in pairs]):
                    blockers = []                # prep may start; the edges stay open for Mesh
            except MeshError as e:
                verdict = f"dependencies unreadable ({e.status})"   # cached below: do not ask each pass
                r._hold_cache[task["id"]] = (task.get("updated_at") or "", time.monotonic(), verdict)
                return verdict
            verdict = self._call("_blocked_verdict", self.blocked_verdict, blockers) if blockers else self._call("_family_hold", self.family_hold, task)
        if verdict:
            r._hold_cache[task["id"]] = (task.get("updated_at") or "", time.monotonic(), verdict)
        return verdict

    def prep_cleared(self, task: dict, edges: list[dict]) -> bool:
        """next-action v1 (opt-in): the prep stage may start past typed blockers, once per
        projection generation. Any doubt (read error, other version, gate on prep) keeps the hold."""
        r = self.runner
        r._prep_pending.pop(task["id"], None)
        if not getattr(r.agent, "next_action_prep", False):
            return False
        try:
            projection = r.mesh.next_action(task["id"])
        except MeshError as e:
            log.info("%s: #%s next-action unreadable (%s); held", r.agent.name, task["id"][:8], e.status)
            return False
        generation, why = next_action.clearance(task["id"], edges, projection)
        if not generation:
            log.debug("%s: #%s next-action: %s", r.agent.name, task["id"][:8], why)
            return False
        if next_action.dispatched(r.store, r.agent.name, task["id"], generation, projection):
            return False
        r._prep_pending[task["id"]] = (generation, projection)
        return True

    def blocked_verdict(self, blockers: list[dict]) -> str:
        """``blocked by …``; a blocker in backlog comes first and is named as such:
        nobody feeds backlog, so this task would otherwise wait without a word."""
        r = self.runner
        def in_backlog(b: dict) -> bool:
            try:
                return r.cats.category(b) == "backlog"
            except MeshError:
                return False
        parked = [b for b in blockers if in_backlog(b)]
        ids = ", ".join(b["id"][:8] for b in parked + [b for b in blockers if b not in parked])
        return (effects_mod.BACKLOG_BLOCKER if parked else "blocked by ") + ids

    def shared_gate_hold(self, default_ttl: float, task_id: str = "") -> tuple[float, dict | None]:
        """Deadline and active pool-hold record for the latest non-task-only gate refusal."""
        r = self.runner
        now_mono = time.monotonic()
        pool_held = (r._pool_gate_hold.get(r._gate_pool_held)
                     if not r._gate_task_only and r._gate_pool_held else None)
        if pool_held and now_mono < pool_held["until"]:
            if task_id:
                pool_held["tasks"].add(task_id)
            return pool_held["until"], pool_held
        if not r._gate_task_only and r._agent_gate_hold and now_mono < r._agent_gate_hold[1]:
            return r._agent_gate_hold[1], None
        return now_mono + default_ttl, None

    def record_gate_hold(self, task: dict, reason: str, gate: dict) -> None:
        """Record the task/pool/lane hold and set ``_start_held`` identically at reserve and admit."""
        r = self.runner
        wake = runner_env.hold_wake(gate) if r._gate_task_only else None
        if wake:
            ttl = runner_env.HOLD_WAKE_GUARD_SECONDS        # a declared wait on its wake file (_gate_event)
        else:
            ttl = (start_gate_mod.TASK_HOLD_SECONDS if r._gate_task_only and not runner_env.route_pending_hold(reason)
                   else start_gate_mod.GATE_HOLD_SECONDS)
        until, pool_held = self._call("_shared_gate_hold", self.shared_gate_hold, ttl, task["id"])
        r._gate_hold[task["id"]] = (reason, until, task.get("updated_at") or "", *([wake] if wake else []))
        r._start_held = not r._gate_task_only and not bool(pool_held)

    def hold_matching_pool(self, task: dict, mode: str, held: dict, gate: dict, log_kind: str = "start") -> None:
        r = self.runner
        r._gate_task_only = False
        r._gate_pool_held = held["pool"]
        self._call("_record_gate_hold", self.record_gate_hold, task, held["reason"], gate)
        self._call("_log_hold", self.log_hold, log_kind, task["id"][:8], held["reason"])
        if mode == "review":
            self._call("_review_gate_refused", self._review_coord().review_gate_refused, task, held["reason"])
