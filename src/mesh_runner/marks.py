"""Typed key-value wrapper over the SQLite ``marks`` table.

Pure leaf module: zero runtime imports from other ``mesh_runner`` modules.
Encapsulates scopes (task, agent, global), typed codecs (``str``, ``int``,
``float``, ``bool``, ``json``, ``iso``), and ``MarkStore`` over the unchanged
``marks(agent, task_id, key, value, at)`` table.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import math
from dataclasses import dataclass
from typing import Any, Callable, Generic, TypeVar

T = TypeVar("T")

# Existing sentinel ``agent`` / ``task_id`` values stored in SQLite ``marks``.
TASK_WIDE = "*"
RUNTIME_OWNER = "_runtime"
DECISION_OWNER = "_decision"
RUNNER_OWNER = "__runner__"
QUEUE_TASK = "__queue__"
MENTIONS_TASK = "_mentions"
EFFECTS_TASK = "_effects"
REPO_ACCESS_TASK = "_repo_access"
PROVIDER_OUTAGE_TASK = "_provider_outage"


def parse_iso(value: str | None) -> dt.datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC-aware ``datetime`` (or ``None``)."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=dt.timezone.utc)


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non-standard JSON constant {token!r}")


@dataclass(frozen=True)
class MarkCodec(Generic[T]):
    """Bidirectional text codec for one typed mark value."""

    name: str
    encode: Callable[[T], str]
    decode: Callable[[str], T]


def _encode_str(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"expected str, got {type(value).__name__}")
    return value


def _decode_str(raw: str) -> str:
    if not isinstance(raw, str):
        raise ValueError(f"expected str, got {type(raw).__name__}")
    return raw


def _encode_int(value: int) -> str:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"expected int, got {type(value).__name__}")
    return str(value)


def _decode_int(raw: str) -> int:
    if not isinstance(raw, str):
        raise ValueError(f"expected str, got {type(raw).__name__}")
    return int(raw)


def _encode_float(value: float) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"expected float, got {type(value).__name__}")
    val = float(value)
    if not math.isfinite(val):
        raise ValueError(f"expected finite float, got {value!r}")
    return repr(val)


def _decode_float(raw: str) -> float:
    if not isinstance(raw, str):
        raise ValueError(f"expected str, got {type(raw).__name__}")
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"non-finite float mark: {raw!r}")
    return val


def _encode_bool(value: bool) -> str:
    if not isinstance(value, bool):
        raise TypeError(f"expected bool, got {type(value).__name__}")
    return "1" if value else "0"


def _decode_bool(raw: str) -> bool:
    if not isinstance(raw, str):
        raise ValueError(f"expected str, got {type(raw).__name__}")
    norm = raw.strip().lower()
    if norm in ("1", "true"):
        return True
    if norm in ("0", "false"):
        return False
    raise ValueError(f"invalid bool mark: {raw!r}")


def _encode_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, allow_nan=False)


def _decode_json(raw: str) -> Any:
    if not isinstance(raw, str):
        raise ValueError(f"expected str, got {type(raw).__name__}")
    return json.loads(raw, parse_constant=_reject_json_constant)


def _encode_json_dict(value: dict[str, Any]) -> str:
    if not isinstance(value, dict):
        raise TypeError(f"expected dict, got {type(value).__name__}")
    return _encode_json(value)


def _encode_json_dict_ordered(value: dict[str, Any]) -> str:
    if not isinstance(value, dict):
        raise TypeError(f"expected dict, got {type(value).__name__}")
    return json.dumps(value, allow_nan=False)


def _decode_json_dict(raw: str) -> dict[str, Any]:
    parsed = _decode_json(raw)
    if not isinstance(parsed, dict):
        raise ValueError(f"expected JSON object, got {type(parsed).__name__}")
    return parsed


def _encode_json_list(value: list[Any]) -> str:
    if not isinstance(value, list):
        raise TypeError(f"expected list, got {type(value).__name__}")
    return _encode_json(value)


def _decode_json_list(raw: str) -> list[Any]:
    parsed = _decode_json(raw)
    if not isinstance(parsed, list):
        raise ValueError(f"expected JSON array, got {type(parsed).__name__}")
    return parsed


def _encode_iso(value: dt.datetime) -> str:
    if not isinstance(value, dt.datetime):
        raise TypeError(f"expected datetime, got {type(value).__name__}")
    aware = value if value.tzinfo is not None else value.replace(tzinfo=dt.timezone.utc)
    return aware.isoformat(timespec="milliseconds")


def _decode_iso(raw: str) -> dt.datetime:
    parsed = parse_iso(raw)
    if parsed is None:
        raise ValueError(f"invalid ISO-8601 mark: {raw!r}")
    return parsed


STR: MarkCodec[str] = MarkCodec("str", _encode_str, _decode_str)
INT: MarkCodec[int] = MarkCodec("int", _encode_int, _decode_int)
FLOAT: MarkCodec[float] = MarkCodec("float", _encode_float, _decode_float)
BOOL: MarkCodec[bool] = MarkCodec("bool", _encode_bool, _decode_bool)
JSON: MarkCodec[Any] = MarkCodec("json", _encode_json, _decode_json)
JSON_DICT: MarkCodec[dict[str, Any]] = MarkCodec("json_dict", _encode_json_dict, _decode_json_dict)
JSON_DICT_ORDERED: MarkCodec[dict[str, Any]] = MarkCodec("json_dict_ordered", _encode_json_dict_ordered, _decode_json_dict)
JSON_LIST: MarkCodec[list[Any]] = MarkCodec("json_list", _encode_json_list, _decode_json_list)
ISO: MarkCodec[dt.datetime] = MarkCodec("iso", _encode_iso, _decode_iso)

CODECS: dict[str, MarkCodec[Any]] = {
    "str": STR,
    "int": INT,
    "float": FLOAT,
    "bool": BOOL,
    "json": JSON,
    "json_dict": JSON_DICT,
    "json_dict_ordered": JSON_DICT_ORDERED,
    "json_list": JSON_LIST,
    "iso": ISO,
}


class MarkScope:
    """Addressing rule mapping a logical scope to ``marks(agent, task_id)``."""

    agent: str | None = None

    def resolve(
        self,
        *,
        agent: str | None = None,
        task_id: str | None = None,
        default_agent: str | None = None,
    ) -> tuple[str, str]:
        raise NotImplementedError

    def resolve_agent(self, *, agent: str | None = None, default_agent: str | None = None) -> str:
        if self.agent is not None:
            if agent is not None and agent != self.agent:
                raise ValueError(f"{type(self).__name__} pins agent={self.agent!r}, got {agent!r}")
            return self.agent
        resolved = agent if agent is not None else default_agent
        if not isinstance(resolved, str) or not resolved:
            raise ValueError(f"{type(self).__name__} requires a non-empty agent")
        return resolved

    def resolve_task_id(self, task_id: str | None = None) -> str:
        raise NotImplementedError


@dataclass(frozen=True)
class TaskMark(MarkScope):
    """Mark scoped to a task (per-agent or fixed sentinel owner like ``*`` / ``_decision``)."""

    agent: str | None = None

    def __post_init__(self) -> None:
        if self.agent is not None and (not isinstance(self.agent, str) or not self.agent):
            raise ValueError("TaskMark agent must be a non-empty string when provided")

    def resolve_task_id(self, task_id: str | None = None) -> str:
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("TaskMark requires a non-empty task_id")
        return task_id

    def resolve(
        self,
        *,
        agent: str | None = None,
        task_id: str | None = None,
        default_agent: str | None = None,
    ) -> tuple[str, str]:
        return (
            self.resolve_agent(agent=agent, default_agent=default_agent),
            self.resolve_task_id(task_id),
        )


@dataclass(frozen=True)
class AgentMark(MarkScope):
    """Per-agent mark using a sentinel ``task_id`` (e.g. ``_mentions``) or ``task_prefix``."""

    task_id: str = ""
    task_prefix: str = ""
    agent: str | None = None

    def __post_init__(self) -> None:
        if bool(self.task_id) == bool(self.task_prefix):
            raise ValueError("AgentMark requires exactly one of task_id or task_prefix")
        if self.agent is not None and (not isinstance(self.agent, str) or not self.agent):
            raise ValueError("AgentMark agent must be a non-empty string when provided")

    def resolve_task_id(self, task_id: str | None = None) -> str:
        if self.task_id:
            if task_id is not None and task_id != self.task_id:
                raise ValueError(f"AgentMark pins task_id={self.task_id!r}, got {task_id!r}")
            return self.task_id
        if not isinstance(task_id, str) or not task_id:
            raise ValueError(f"AgentMark(task_prefix={self.task_prefix!r}) requires a non-empty target id")
        return self.task_prefix + task_id

    def resolve(
        self,
        *,
        agent: str | None = None,
        task_id: str | None = None,
        default_agent: str | None = None,
    ) -> tuple[str, str]:
        return (
            self.resolve_agent(agent=agent, default_agent=default_agent),
            self.resolve_task_id(task_id),
        )


@dataclass(frozen=True)
class GlobalMark(MarkScope):
    """Global mark scoped to fixed sentinel ``agent`` and sentinel ``task_id`` (or ``task_prefix``)."""

    agent: str
    task_id: str = ""
    task_prefix: str = ""

    def __post_init__(self) -> None:
        if not isinstance(self.agent, str) or not self.agent:
            raise ValueError("GlobalMark requires a non-empty sentinel agent")
        if bool(self.task_id) == bool(self.task_prefix):
            raise ValueError("GlobalMark requires exactly one of task_id or task_prefix")

    def resolve_task_id(self, task_id: str | None = None) -> str:
        if self.task_id:
            if task_id is not None and task_id != self.task_id:
                raise ValueError(f"GlobalMark pins task_id={self.task_id!r}, got {task_id!r}")
            return self.task_id
        if not isinstance(task_id, str) or not task_id:
            raise ValueError(f"GlobalMark(task_prefix={self.task_prefix!r}) requires a non-empty target id")
        return self.task_prefix + task_id

    def resolve(
        self,
        *,
        agent: str | None = None,
        task_id: str | None = None,
        default_agent: str | None = None,
    ) -> tuple[str, str]:
        return (
            self.resolve_agent(agent=agent, default_agent=default_agent),
            self.resolve_task_id(task_id),
        )


TASK_SCOPE = TaskMark()
TASK_WIDE_SCOPE = TaskMark(agent=TASK_WIDE)
DECISION_SCOPE = TaskMark(agent=DECISION_OWNER)
MENTIONS_SCOPE = AgentMark(task_id=MENTIONS_TASK)
EFFECTS_SCOPE = AgentMark(task_id=EFFECTS_TASK)
REPO_ACCESS_SCOPE = AgentMark(task_id=REPO_ACCESS_TASK)
QUEUE_SCOPE = GlobalMark(agent=RUNNER_OWNER, task_id=QUEUE_TASK)
RUNTIME_OUTAGE_SCOPE = GlobalMark(agent=RUNTIME_OWNER, task_id=PROVIDER_OUTAGE_TASK)


@dataclass(frozen=True)
class MarkKey(Generic[T]):
    """Typed key descriptor for a single mark or subkey prefix."""

    name: str
    scope: MarkScope = TASK_SCOPE
    codec: MarkCodec[T] = STR  # type: ignore[assignment]
    default: T = None  # type: ignore[assignment]
    default_factory: Callable[[], T] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("MarkKey name must be a non-empty string")
        if not isinstance(self.scope, MarkScope):
            raise TypeError("MarkKey scope must be a MarkScope")
        if not isinstance(self.codec, MarkCodec):
            raise TypeError("MarkKey codec must be a MarkCodec")
        if self.default_factory is not None and self.default is not None:
            raise ValueError("MarkKey cannot specify both default and default_factory")

    def default_value(self) -> T:
        if self.default_factory is not None:
            return self.default_factory()
        if isinstance(self.default, (dict, list, set)):
            return copy.deepcopy(self.default)
        return self.default

    def encode(self, value: T) -> str:
        return self.codec.encode(value)

    def decode(self, raw: str) -> T:
        return self.codec.decode(raw)

    def as_mark(self, value: T) -> dict[str, str]:
        """Return ``{key.name: encoded}`` for transactional ``Store.update_with_marks``."""
        return {self.name: self.encode(value)}

    def subkey(self, suffix: str) -> MarkKey[T]:
        if not isinstance(suffix, str) or not suffix:
            raise ValueError("MarkKey suffix must be a non-empty string")
        return MarkKey(
            name=f"{self.name}{suffix}",
            scope=self.scope,
            codec=self.codec,
            default=self.default,
            default_factory=self.default_factory,
        )


@dataclass(frozen=True)
class MarkEntry(Generic[T]):
    """Decoded non-empty mark row paired with its SQLite ``at`` timestamp."""

    value: T
    at: dt.datetime | None
    raw: str
    raw_at: str


class MarkStore:
    """Typed wrapper around ``Store`` reading/writing the existing ``marks`` table."""

    def __init__(self, store: Any, *, agent: str | None = None) -> None:
        if store is None:
            raise ValueError("store is required")
        self._store = store
        self._agent = agent or None

    @property
    def raw_store(self) -> Any:
        return self._store

    @property
    def agent(self) -> str | None:
        return self._agent

    def for_agent(self, agent: str) -> MarkStore:
        if not isinstance(agent, str) or not agent:
            raise ValueError("agent must be a non-empty string")
        return MarkStore(self._store, agent=agent)

    def _resolve(self, key: MarkKey[Any], task_id: str | None = None, agent: str | None = None) -> tuple[str, str]:
        return key.scope.resolve(agent=agent, task_id=task_id, default_agent=self._agent)

    def get_raw(
        self,
        key: MarkKey[Any],
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> tuple[str, str] | None:
        """Return ``(value, at)`` when non-empty, or ``None`` when missing/cleared."""
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        row = self._store.mark(resolved_agent, resolved_task, key.name)
        if not row:
            return None
        raw_value = row[0] if len(row) >= 1 else ""
        if not raw_value:
            return None
        raw_at = row[1] if len(row) >= 2 else ""
        return raw_value, raw_at

    def is_set(self, key: MarkKey[Any], task_id: str | None = None, *, agent: str | None = None) -> bool:
        """Return True when a non-empty mark exists (even if its value is malformed)."""
        return self.get_raw(key, task_id=task_id, agent=agent) is not None

    def get_entry(
        self,
        key: MarkKey[T],
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> MarkEntry[T] | None:
        """Read and decode a mark with its ``at`` timestamp; ``None`` if absent, cleared, or malformed."""
        raw = self.get_raw(key, task_id=task_id, agent=agent)
        if raw is None:
            return None
        raw_value, raw_at = raw
        try:
            decoded = key.decode(raw_value)
        except (ValueError, TypeError):
            return None
        return MarkEntry(value=decoded, at=parse_iso(raw_at), raw=raw_value, raw_at=raw_at)

    def get(
        self,
        key: MarkKey[T],
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> T:
        """Read and decode a mark, returning ``key.default_value()`` if absent, cleared, or malformed."""
        entry = self.get_entry(key, task_id=task_id, agent=agent)
        return entry.value if entry is not None else key.default_value()

    def set(
        self,
        key: MarkKey[T],
        value: T,
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> None:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        encoded = key.encode(value)
        self._store.mark(resolved_agent, resolved_task, key.name, encoded)

    def clear(
        self,
        key: MarkKey[Any],
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> None:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        self._store.mark(resolved_agent, resolved_task, key.name, "")

    def touch(
        self,
        key: MarkKey[Any],
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> bool:
        """Refresh the ``at`` timestamp on an existing non-empty mark without altering its raw value."""
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        row = self._store.mark(resolved_agent, resolved_task, key.name)
        raw_value = row[0] if row and len(row) >= 1 else ""
        if not raw_value:
            return False
        self._store.mark(resolved_agent, resolved_task, key.name, raw_value)
        return True

    def claim(
        self,
        key: MarkKey[T],
        value: T,
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> bool:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        encoded = key.encode(value)
        return bool(self._store.claim(resolved_agent, resolved_task, key.name, encoded))

    def add(
        self,
        key: MarkKey[T],
        value: T,
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> bool:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        encoded = key.encode(value)
        return bool(self._store.add_mark(resolved_agent, resolved_task, key.name, encoded))

    def compare_and_set(
        self,
        key: MarkKey[T],
        expected: T,
        value: T,
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> bool:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        exp_raw = key.encode(expected)
        val_raw = key.encode(value)
        return bool(self._store.compare_mark(resolved_agent, resolved_task, key.name, exp_raw, val_raw))

    def compare_and_clear(
        self,
        key: MarkKey[T],
        expected: T,
        task_id: str | None = None,
        *,
        agent: str | None = None,
    ) -> bool:
        resolved_agent, resolved_task = self._resolve(key, task_id=task_id, agent=agent)
        exp_raw = key.encode(expected)
        return bool(self._store.compare_mark(resolved_agent, resolved_task, key.name, exp_raw, ""))

    def clear_all(self, key: MarkKey[Any], *, agent: str | None = None) -> None:
        """Clear every row for ``(agent, key.name)`` (or single global row when fixed)."""
        if isinstance(key.scope, GlobalMark) and key.scope.task_id:
            self.clear(key, agent=agent)
            return
        resolved_agent = key.scope.resolve_agent(agent=agent, default_agent=self._agent)
        self._store.clear_marks(resolved_agent, key.name)

    def marked_tasks(self, key: MarkKey[Any], *, agent: str | None = None) -> list[str]:
        """Return all non-empty target/task IDs for ``(agent, key.name)`` regardless of decode validity."""
        resolved_agent = key.scope.resolve_agent(agent=agent, default_agent=self._agent)
        rows = self._store.marked(resolved_agent, key.name)
        prefix = getattr(key.scope, "task_prefix", "")
        fixed_task = getattr(key.scope, "task_id", "")
        if fixed_task:
            return [fixed_task] if fixed_task in rows else []
        if prefix:
            return [tid.removeprefix(prefix) for tid in rows if tid.startswith(prefix)]
        return list(rows)

    def marked(self, key: MarkKey[T], *, agent: str | None = None) -> dict[str, T]:
        """Return decoded ``{target_id: value}`` for every valid non-empty mark under ``(agent, key.name)``."""
        resolved_agent = key.scope.resolve_agent(agent=agent, default_agent=self._agent)
        rows = self._store.marked(resolved_agent, key.name)
        prefix = getattr(key.scope, "task_prefix", "")
        fixed_task = getattr(key.scope, "task_id", "")
        out: dict[str, T] = {}
        for tid, raw_value in rows.items():
            if fixed_task and tid != fixed_task:
                continue
            if prefix:
                if not tid.startswith(prefix):
                    continue
                target = tid.removeprefix(prefix)
            else:
                target = tid
            try:
                out[target] = key.decode(raw_value)
            except (ValueError, TypeError):
                continue
        return out

    def holder_agents(self, key: MarkKey[Any], task_id: str | None = None) -> list[str]:
        """Return sorted agents holding any non-empty ``key`` mark on ``task_id``."""
        resolved_task = key.scope.resolve_task_id(task_id)
        return sorted(self._store.mark_holders(resolved_task, key.name))

    def has_holders(self, key: MarkKey[Any], task_id: str | None = None) -> bool:
        """Fail-closed check: True if any agent has a non-empty raw mark on ``task_id``."""
        resolved_task = key.scope.resolve_task_id(task_id)
        return bool(self._store.mark_holders(resolved_task, key.name))

    def holders(self, key: MarkKey[T], task_id: str | None = None) -> dict[str, T]:
        """Return decoded ``{agent: value}`` for agents holding valid ``key`` marks on ``task_id``."""
        resolved_task = key.scope.resolve_task_id(task_id)
        raw_holders = self._store.mark_holders(resolved_task, key.name)
        out: dict[str, T] = {}
        for holder_agent, raw_value in raw_holders.items():
            try:
                out[holder_agent] = key.decode(raw_value)
            except (ValueError, TypeError):
                continue
        return out
