"""Verify the alert receiver's signed resolution on the incident's manual wait."""

import datetime as dt
import hashlib
import hmac
import json
import re

from . import prompt as prompts
from . import runner_env
from .config import ConfigError, read_secret
from .outcome import flatten_whitespace

NOTE_PREFIX = "alertmanager-resolved "
RECEIPT_FIELD = "alertmanager_resolved_v1"
SIGNING_DOMAIN = b"mesh-alertmanager-resolved-v1\n"
DELIVERY_OWNER = "alertmanager-resolved"
TIMESTAMP = r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z"
NOTE = re.compile(rf"{NOTE_PREFIX}([0-9a-f]{{12}}) ([0-9a-f]{{16}}) ({TIMESTAMP})")
SHA256 = re.compile(r"[0-9a-f]{64}")


def armed(wait: dict) -> bool:
    return wait.get("kind") == "manual" and str(wait.get("note") or "").startswith(NOTE_PREFIX)


def accepts(task: dict, alert_id: str) -> bool:
    labels = task.get("labels") or []
    return (task.get("human_gate") is False and not task.get("completion_signal")
            and all(label in labels for label in ("wake:manual", "auto-incident", f"alert-id:{alert_id}")))


def timestamp(value: str) -> dt.datetime | None:
    if not isinstance(value, str) or not re.fullmatch(TIMESTAMP, value):
        return None
    try:
        return dt.datetime.fromisoformat(value)
    except ValueError:
        return None


def find_receipt(comments: list[dict], task_id: str, identity: tuple[str, str, str],
                 key: bytes) -> tuple[str, str] | None:
    alert_id, fingerprint, started = identity
    start_time = timestamp(started)
    if start_time is None:
        return None
    for comment in reversed(comments):
        metadata = comment.get("metadata")
        proof = metadata.get(RECEIPT_FIELD) if isinstance(metadata, dict) else None
        if not isinstance(proof, dict):
            continue
        ended = proof.get("ends_at")
        end_time = timestamp(ended)
        if end_time is None or end_time <= start_time:
            continue
        payload = dict(task_id=task_id, alert_id=alert_id, fingerprint=fingerprint,
                       starts_at=started, ends_at=ended, status="resolved")
        signature = proof.get("signature")
        comment_id = comment.get("id")
        if (not isinstance(signature, str) or not SHA256.fullmatch(signature)
                or not isinstance(comment_id, str)
                or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", comment_id)
                or proof != dict(payload, signature=signature)):
            continue
        wire = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("ascii")
        expected = hmac.new(key, SIGNING_DOMAIN + wire, hashlib.sha256).hexdigest()
        if hmac.compare_digest(signature, expected):
            return comment_id, ended
    return None


def observe(runner, attempt, task: dict) -> None:
    wait = attempt.wait
    match = NOTE.fullmatch(wait["note"])
    key_path = runner.cfg.alert_resolved_key_file
    if (match is None or timestamp(match[3]) is None or key_path is None
            or wait.get("target") != attempt.task8 or not wait.get("mesh_wait_id")
            or attempt.mode != "work" or not accepts(task, match[1])):
        return
    identity = match.groups()
    alert_id, fingerprint, started = identity
    # Use the episode rather than the comment UUID or resolved time. Retries and re-arms
    # may present another legal comment for the episode, including after reassignment.
    mark = f"{alert_id}|{fingerprint}|{started}"
    if runner.store.mark(DELIVERY_OWNER, attempt.task_id, mark) is not None:
        return
    try:
        key_hex = read_secret(str(key_path), None, "alert receipt key")
    except (OSError, UnicodeError, ConfigError):
        return
    if not SHA256.fullmatch(key_hex):
        return

    receipt = find_receipt(runner.mesh.comments_since(attempt.task_id, started),
                           attempt.task_id, identity, bytes.fromhex(key_hex))
    if not receipt:
        return
    active = runner.mesh.wait_receipt(attempt.task_id, wait["mesh_wait_id"])
    if (not isinstance(active, dict) or active.get("id") != wait["mesh_wait_id"] or active.get("kind") != "manual"
            or active.get("task_id") != attempt.task_id or active.get("agent_id") != runner.agent_id
            or flatten_whitespace(active.get("note")) != wait["note"]
            or active.get("resolved_at") or active.get("resolution")):
        return
    fresh = runner._task(attempt.task_id)
    if not runner._still_ours(fresh, attempt.mode) or not accepts(fresh, alert_id):
        return
    comment_id, ended = receipt
    event = f"Alertmanager resolved {alert_id} ({fingerprint}, started {started}, ended {ended}, comment {comment_id})"
    # Store opens a write transaction before evaluating the wait CAS. The unique
    # episode mark and READY outbox both commit, or both roll back.
    if runner.life.to_ready(
            attempt, marks=runner_env.MET_WAKE_MARK.as_mark(attempt.id),
            expect="waiting", expect_wait=wait, wake_text=prompts.wake_prompt(fresh, event),
            validate=lambda: runner.store.add_mark(DELIVERY_OWNER, attempt.task_id, mark, comment_id)):
        runner.emit("wake", attempt, event=event)
