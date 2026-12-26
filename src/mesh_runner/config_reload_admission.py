"""Protected TOML comparison shared by the standalone guard and the supervisor."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

AGENT_MUTABLE = frozenset({"args", "max_parallel", "paused"})
HARNESS_SWITCH = frozenset({
    "harness", "acp", "binary", "api_optin", "codex_profile", "launch_mode",
    "profile_dir", "preamble_file", "start_gate_command", "on_limit_command", "turn_end_command",
    "default_effort", "escalate_effort",
})
ProfilePair = tuple[str, str]
_REPO_FIELDS = frozenset({"name", "base", "max_slots", "remote", "branch"})
_INVENTORY_FIELDS = _REPO_FIELDS | {"provider", "host", "project_path", "pool_alias_of"}
_MISSING = object()
ACCEPTED_RELOAD = "accepted-config-reload.json"


@dataclass(frozen=True)
class AcceptedReload:
    signed: bytes = field(repr=False)
    previous: bytes = field(repr=False)

    def receipt(self, plan: str, loaded_sha256: str) -> dict:
        return {"version": 1, "install_plan_sha256": plan, "loaded_sha256": loaded_sha256,
                "signed_toml": self.signed.decode(), "previous_toml": self.previous.decode()}

    @classmethod
    def read(cls, state: Path, plan: str, loaded_sha256: str) -> AcceptedReload:
        fd = os.open(state / ACCEPTED_RELOAD, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
                raise ValueError("unsafe reload receipt")
            value = json.load(stream)
        if (not isinstance(value, dict) or type(value.get("version")) is not int
                or not isinstance(value.get("signed_toml"), str)
                or not isinstance(value.get("previous_toml"), str)):
            raise ValueError("invalid reload receipt")
        result = cls(value["signed_toml"].encode(), value["previous_toml"].encode())
        if value != result.receipt(plan, loaded_sha256):
            raise ValueError("reload receipt mismatch")
        return result


def read_profile_pair(path: Path, loaded: str) -> ProfilePair | None:
    """Read the operator's two full-file pins once, at supervisor startup."""
    pin = path.with_name(path.name + ".profile-pair")
    try:
        fd = os.open(pin, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
                return None
            data = stream.read(131)
    except OSError:
        return None
    match = re.fullmatch(rb"([0-9a-f]{64})\n([0-9a-f]{64})\n?", data)
    if match is None:
        return None
    first, second = (part.decode("ascii") for part in match.groups())
    return (first, second) if first == loaded and first != second else None


def pinned_switch(pair: ProfilePair | None, old: str, new: str, rollback: bool) -> bool:
    return pair is not None and pair == ((new, old) if rollback else (old, new))


def _same(old, new) -> bool:
    # TOML types matter: Python compares True == 1 and 1 == 1.0.
    if type(old) is not type(new):
        return False
    if isinstance(old, list):
        return len(old) == len(new) and all(_same(a, b) for a, b in zip(old, new))
    if isinstance(old, dict):
        return old.keys() == new.keys() and all(_same(old[key], new[key]) for key in old)
    return old == new


def _changed(old: dict, new: dict, path: str = "", *, skip=()) -> set[str]:
    result = set()
    for key in (old.keys() | new.keys()) - set(skip):
        before, after = old.get(key, _MISSING), new.get(key, _MISSING)
        field = f"{path}.{key}" if path else key
        if not _same(before, after):
            if isinstance(before, dict) and isinstance(after, dict):
                result.update(_changed(before, after, field))
            else:
                result.add(field)
    return result


def _named(items: list) -> dict:
    by_name = {item["name"]: item for item in items}
    if len(by_name) != len(items):
        raise ValueError("duplicate config entry name")
    return by_name


def _repos(old: list, new: list, path: str, *, allow_removal: bool) -> set[str]:
    before, after = _named(old), _named(new)
    result = set()
    if not allow_removal:
        result.update(f"{path}.{name}" for name in before.keys() - after.keys())
    allowed = _INVENTORY_FIELDS if path == "host_repositories" else _REPO_FIELDS
    for name in after.keys() - before.keys():
        result.update(f"{path}.{name}.{field}" for field in after[name].keys() - allowed)
    if [name for name in before if name in after] != [name for name in after if name in before]:
        result.add(path)
    for name in before.keys() & after.keys():
        result.update(_changed(before[name], after[name], f"{path}.{name}", skip={"max_slots"}))
    return result


def harness_fields(before: str, after: str) -> frozenset[str]:
    """Only a Codex/ACP transition may replace the launch profile."""
    if {before, after} == {"codex", "acp"}:
        return HARNESS_SWITCH
    if before == after == "acp":
        return frozenset({"acp"})
    return frozenset()


def protected_changes(previous: bytes, candidate: bytes, *, rollback: bool = False,
                      profile_pair: ProfilePair | None = None) -> set[str]:
    old, new = (tomllib.loads(data.decode()) for data in (previous, candidate))
    result = _changed(old, new, skip={"agents", "repositories"})
    boundary = "lane_write_boundary" in old.get("runner", {})
    before, after = (_named(doc.get("agents", [])) for doc in (old, new))
    if list(before) != list(after):
        result.add("agents")
    pinned = (not boundary and profile_pair is not None
              and sum(before[name].get("harness") != after[name].get("harness")
                      for name in before.keys() & after.keys()) == 1
              and pinned_switch(profile_pair, hashlib.sha256(previous).hexdigest(),
                                hashlib.sha256(candidate).hexdigest(), rollback))
    for name in before.keys() & after.keys():
        path = f"agents.{name}"
        a, b = before[name], after[name]
        mutable = harness_fields(a.get("harness", "claude"), b.get("harness", "claude"))
        if any(agent.get("chat") or agent.get("task_route_harnesses") for agent in (a, b)):
            mutable = frozenset()
        if boundary:
            # A signed Codex lane has no ACP bridge admission to reuse. Keep the
            # executable, bridge images and credential sources bound to startup.
            mutable = frozenset()
            if (a.get("harness") == b.get("harness") == "acp"
                    and isinstance(a.get("acp"), dict) and isinstance(b.get("acp"), dict)):
                mutable = frozenset({"acp"})
                result.update(_changed(a["acp"], b["acp"], f"{path}.acp", skip={"model"}))
        if pinned and mutable == HARNESS_SWITCH and b.get("harness") == ("codex" if rollback else "acp"):
            mutable |= {"env_command", "human_gate_flag_holds"}
            # An explicit spelling of AgentConfig's default preserves the GitLab identity.
            if a.get("gitlab_username", name.lower()) == b.get("gitlab_username", name.lower()):
                mutable |= {"gitlab_username"}
        result.update(_changed(a, b, path, skip=AGENT_MUTABLE | mutable | {"repos", "alt"}))
        # A dedicated ACP profile may narrow its lane list. The host inventory
        # and the clone identity of every retained entry remain pinned.
        activating = "harness" in mutable and b.get("harness") == "acp"
        result.update(_repos(a.get("repos", []), b.get("repos", []), f"{path}.repos",
                             allow_removal=rollback or activating))
        a_routes, b_routes = a.get("alt", {}), b.get("alt", {})
        if "harness" in mutable and (not b_routes or (rollback and not a_routes)):
            # ACP has no alternates. Only the exact previous snapshot may restore them.
            continue
        for harness in a_routes.keys() ^ b_routes.keys():
            result.add(f"{path}.alt.{harness}")
        for harness in a_routes.keys() & b_routes.keys():
            result.update(_changed(a_routes[harness], b_routes[harness], f"{path}.alt.{harness}", skip={"args"}))
    return result | _repos(old.get("repositories", []), new.get("repositories", []),
                           "host_repositories", allow_removal=rollback)
