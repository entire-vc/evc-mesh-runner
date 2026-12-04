"""One immutable Mesh report per native execution and meter, independent of turn/harness.

The first observer pins the task, reporting lane, proof fingerprint and full report arguments before
HTTP. A retry uses that body even after a route/config change. UNKNOWN never claims a final meter.
Marks share the Runner's durable SQLite store; INSERT ... DO NOTHING arbitrates concurrent observers.
"""
from __future__ import annotations

import hashlib
import json
import math

from .adapters.neurohub_receipt import ReceiptError, validate_meter_event

_OWNER = "_neurohub_native_usage"


def usage(event: dict) -> dict:
    """Existing fresh-input/cache buckets, only from a fully verified final receipt."""
    raw = validate_meter_event(event)["usage"]
    return dict(input_tokens=raw["input_tokens"] - raw["cache_read_tokens"] - raw["cache_creation_tokens"],
                output_tokens=raw["output_tokens"], cache_read_input_tokens=raw["cache_read_tokens"],
                cache_creation_input_tokens=raw["cache_creation_tokens"])


def claim(store, agent: str, task_id: str, event: dict, report: dict) -> dict | None:
    """Freeze the first report; another lane/task cannot acquire or reattribute this execution."""
    event = validate_meter_event(event)
    execution = event["request_id"]
    proof = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    fingerprint = hashlib.sha256(proof.encode("ascii")).hexdigest()
    value = dict(version=1, agent=agent, task_id=task_id, fingerprint=fingerprint, report=report)
    store.add_mark(_OWNER, execution, "tokens", json.dumps(value, separators=(",", ":")))
    saved = store.mark(_OWNER, execution, "tokens")
    try:
        value = json.loads(saved[0])
        if (value.get("version") != 1 or value.get("fingerprint") != fingerprint
                or not isinstance(value.get("report"), dict)):
            raise ReceiptError("native_report_conflict")
    except (TypeError, ValueError, AttributeError):
        raise ReceiptError("native_report_conflict") from None
    if value.get("agent") != agent or value.get("task_id") != task_id:
        return None
    return value["report"]


def mark_sent(store, execution: str) -> bool:
    """Atomic even for the rollback path that cannot rely on a remote idempotency key."""
    return store.add_mark(_OWNER, execution, "tokens_sent", "1")


def pending(store, agent: str):
    """An outbox in the same atomic record as the global claim: no second write can be lost."""
    delivered = store.marked(_OWNER, "tokens_sent")
    for execution, raw in store.marked(_OWNER, "tokens").items():
        if execution in delivered:
            continue
        try:
            value = json.loads(raw)
            report = value.get("report")
            if (value.get("version") == 1 and value.get("agent") == agent
                    and isinstance(value.get("task_id"), str) and _report_valid(report, execution)):
                yield execution, value["task_id"], report
        except (ValueError, AttributeError):
            continue


def _report_valid(report, execution: str) -> bool:
    """A damaged local outbox must not prevent unrelated settles or send a partial report."""
    return (isinstance(report, dict)
            and set(report) == {"tokens_in", "tokens_out", "model", "cost", "report_id", "turn", "keyed"}
            and all(type(report[k]) is int and 0 <= report[k] < 2**53 for k in ("tokens_in", "tokens_out"))
            and isinstance(report["model"], str) and bool(report["model"])
            and (report["cost"] is None or type(report["cost"]) in (int, float)
                 and math.isfinite(report["cost"]) and report["cost"] >= 0)
            and report["report_id"] == "neurohub:tokens:" + execution
            and (report["turn"] is None or isinstance(report["turn"], dict))
            and type(report["keyed"]) is bool)
