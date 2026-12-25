"""Work classification and lane admission. A class belongs to an attempt for its lifetime."""
from __future__ import annotations

from dataclasses import dataclass

from .store import ACTIVE

CLASSES = ("fast", "standard", "long")


@dataclass(frozen=True)
class Rule:
    work_class: str
    labels: tuple[str, ...] = ()
    priority: str = ""
    mode: str = ""


DEFAULT_RULES = (
    Rule("fast", labels=("auto-incident", "kind:ops")),
    Rule("fast", priority="urgent"),
    Rule("fast", priority="high", mode="review"),
    Rule("long", labels=("wake:manual", "epic", "migration")),
)


def classify(rules: tuple[Rule, ...], task: dict, mode: str | None = None) -> str:
    labels = task.get("labels") or ()
    mode = mode or task.get("_mode", "work")
    for rule in rules:
        if rule.mode and rule.mode != mode:
            continue
        if rule.priority and rule.priority != (task.get("priority") or "none"):
            continue
        if rule.labels and not any(label in labels for label in rule.labels):
            continue
        return rule.work_class
    return "standard"


def for_task(runner, task: dict, mode: str | None = None) -> str:
    rules = runner.agent.work_class_rules
    return classify(runner.cfg.work_class_rules if rules is None else rules, task, mode)


def reserve(runner) -> int:
    value = runner.agent.fast_reserve_slots
    return runner.cfg.fast_reserve_slots if value is None else value


def prioritize_fast(runner) -> bool:
    return bool(reserve(runner) or runner.cfg.interactive_fast_reserve_sessions)


@dataclass
class Limits:
    reserve: int
    long_max: int
    active_long: int

    @classmethod
    def for_lane(cls, runner):
        long_max = runner.agent.long_max_slots
        if long_max is None:
            long_max = runner.cfg.long_max_slots
        active_long = 0
        if long_max:
            active_long = sum(a.work_class == "long" for a in runner.store.by_state(runner.agent.name, ACTIVE))
        return cls(reserve(runner), long_max, active_long)

    def allows(self, room: int, work_class: str) -> bool:
        if work_class == "fast":
            return room > 0
        if room <= self.reserve:
            return False
        return work_class != "long" or not self.long_max or self.active_long < self.long_max

    def started(self, work_class: str) -> None:
        if work_class == "long":
            self.active_long += 1


def breakdown(classes, fast_reserve: int) -> dict:
    counts = {kind: {"active": 0} for kind in CLASSES}
    counts["fast"]["reserve"] = fast_reserve
    for kind in classes:
        counts[kind]["active"] += 1
    return counts
