"""Operator-approved archival of one aborted Pi delivery in its owning tick."""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
import uuid
from pathlib import Path

from . import delivery_requests, interactive, workspace_requests
from .adapters.base import group_alive, pid_reused
from .adapters.neurohub import NeuroHubAdapter
from .mesh import MeshError
from .store import OPEN, Store

PREIMAGE_FIELDS = ("wait_sha256", "bindings_sha256", "history_sha256")
SUCCESS = "resolved:terminal-headless-archived"


def digest(value) -> str:
    return delivery_requests.sha(json.dumps(value, sort_keys=True).encode())


def validate_scope(scope: dict) -> None:
    if not isinstance(scope, dict) or set(scope) != {"task", "author", "comment", *PREIMAGE_FIELDS}:
        raise ValueError("invalid archive scope")
    for key in ("task", "author", "comment"):
        value = scope[key]
        if not isinstance(value, str) or str(uuid.UUID(value)) != value:
            raise ValueError("invalid archive approval identity")
    for key in PREIMAGE_FIELDS:
        value = scope[key]
        if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            raise ValueError("invalid archive preimage")


def preimage(store: Store, a) -> dict:
    attempts = store.on_task(a.task_id)
    if any(attempt.state in OPEN for attempt in attempts):
        raise ValueError("source has an open attempt")
    bindings = {k: v for k, v in vars(a).items() if k not in ("wait", "updated_at")}
    history = {"attempts": sorted(attempt.id for attempt in attempts), "events": store.events(a.id)}
    return {"wait_sha256": digest(a.wait), "bindings_sha256": digest(bindings), "history_sha256": digest(history)}


def snapshot(state: Path, store: Store, a) -> dict:
    return {
        **delivery_requests.identity(a), **preimage(store, a),
        "evidence_sha256": delivery_requests.evidence(state, a),
    }


def approval_digest(request: dict) -> str:
    archive = {k: v for k, v in request["archive"].items() if k != "comment"}
    identity = {k: request[k] for k in (
        "request_id", "agent", "task", "attempt", "token", "turn", "generation", "evidence_sha256",
    )}
    return digest({"operation": "terminal-pi-archive-v1", "target": identity, "archive": archive})


def approval_line(request: dict) -> str:
    return "terminal-delivery-archive GO sha256=" + approval_digest(request)


def _approved(runner, request: dict) -> bool:
    scope = request["archive"]
    if scope["task"] == request["task"]:
        return False
    expected = approval_line(request)
    return any(c.get("id") == scope["comment"] and c.get("author_id") == scope["author"]
               and expected in c.get("body", "").splitlines()
               for c in runner.mesh.comments(scope["task"]))


def _native_unsent(runner, a, intent: dict) -> bool:
    if group_alive(a.pid, a.stamp):
        return False
    directory = interactive.agent_dir(runner.cfg.state_dir, a.agent)
    journal = interactive.read_delivery(directory, a.id)
    pid, stamp = journal.get("native_pid"), journal.get("native_stamp")
    if (journal.get("phase") != "native-exited" or type(journal.get("returncode")) is not int
            or journal["returncode"] != 1 or type(pid) is not int or not 1 < pid <= 2147483647
            or not isinstance(stamp, str) or (interactive.pid_alive(pid) and not pid_reused(pid, stamp))):
        return False
    adapter = runner.adapter_for(a.harness)
    return (isinstance(adapter, NeuroHubAdapter)
            and runner._headless_verdict(a, intent) == ("neurohub-backoff-unsent", "")
            and adapter.parse(Path(intent["log_path"])).provider_status == "unavailable")


def apply(runner, a, request: dict) -> str:
    store = runner.store
    archive_key = "terminal_delivery_archive:" + a.id
    approval = approval_digest(request)
    previous = store.mark(a.agent, a.task_id, archive_key)
    intent = a.wait.get("interactive_prompt_intent")
    if previous:
        receipt = json.loads(previous[0])
        if not intent and a.state == "aborted" and receipt["request"] == request:
            return SUCCESS
        return "rejected_archive_already_bound"
    if request["expires"] <= int(time.time()):
        return "rejected_expired"
    if (a.state != "aborted" or a.harness != "pi" or not isinstance(intent, dict)
            or intent.get("kind") != "headless" or intent.get("harness") != "pi"):
        return "rejected_archive_state"

    def evidence_matches() -> bool:
        return delivery_requests.evidence(runner.cfg.state_dir, a) == request["evidence_sha256"]

    try:
        observed = preimage(store, a)
    except ValueError:
        return "rejected_archive_preimage"
    if (any(request["archive"][k] != v for k, v in observed.items())
            or any(request[k] != v for k, v in delivery_requests.identity(a).items()) or not evidence_matches()):
        return "rejected_archive_preimage"
    try:
        if not _approved(runner, request):
            return "rejected_archive_approval"
        if runner.cats.category(runner.mesh.task(a.task_id)) != "done":
            return "rejected_archive_source"
    except MeshError:
        return "rejected_archive_mesh_unavailable"
    if not _native_unsent(runner, a, intent) or not evidence_matches():
        return "rejected_archive_native_proof"

    original_wait = a.wait
    remaining = {k: v for k, v in original_wait.items() if k != "interactive_prompt_intent"}
    receipt = json.dumps({"request": request, "intent": intent, "preimage": original_wait})

    def record_event() -> bool:
        # Inside the same savepoint as the mark and wait CAS. Store.update has
        # temporarily replaced a.wait, so use the captured intent for the evidence.
        current = store.get(a.id)
        actual = preimage(store, current)
        if any(actual[k] != observed[k] for k in ("bindings_sha256", "history_sha256")):
            return False
        current.wait = original_wait
        if not _native_unsent(runner, current, intent):
            return False
        if delivery_requests.evidence(runner.cfg.state_dir, current) != request["evidence_sha256"]:
            return False
        store.event(a.id, "terminal_delivery_archive", approval)
        return True

    if store.update_with_marks(a, {archive_key: receipt}, expect="aborted", expect_wait=original_wait,
                               validate=record_event, wait=remaining):
        return SUCCESS
    return "rejected_archive_cas"


def command(argv=None) -> int:
    from .config import load

    parser = argparse.ArgumentParser(prog="mesh-runner archive-terminal-delivery")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--attempt", required=True)
    parser.add_argument("--request-id", required=True, type=uuid.UUID)
    parser.add_argument("--approval-task", type=uuid.UUID)
    parser.add_argument("--approval-author", type=uuid.UUID)
    parser.add_argument("--approval-comment", type=uuid.UUID)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--receipt", action="store_true")
    args = parser.parse_args(argv)
    request_id = str(args.request_id)
    try:
        cfg = load(args.config)
        if args.agent not in {a.name for a in cfg.agents}:
            raise ValueError("agent-not-configured")
        if args.receipt:
            root = workspace_requests.directory(cfg.state_dir, args.agent, delivery_requests.SPOOL)
            request = workspace_requests._read(root / (request_id + ".request.json"))
            delivery_requests.validate(request, args.agent)
            if "archive" not in request or request["attempt"] != args.attempt or request["request_id"] != request_id:
                raise ValueError("archive-receipt-identity-mismatch")
            receipt = root / (request_id + ".receipt.json")
            result = workspace_requests._read(receipt) if receipt.exists() else {"status": "pending"}
        else:
            if not args.approval_task or not args.approval_author:
                raise ValueError("approval-task-and-author-required")
            store = Store(cfg.state_dir / "runner.sqlite", initialize=False, readonly=True)
            try:
                a = store.get(args.attempt)
                if a is None or a.agent != args.agent:
                    raise ValueError("attempt-not-owned-by-agent")
                if a.state != "aborted" or a.harness != "pi":
                    raise ValueError("attempt-is-not-aborted-pi")
                observed = snapshot(cfg.state_dir, store, a)
            finally:
                store.close()
            scope = {"task": str(args.approval_task), "author": str(args.approval_author),
                     "comment": str(args.approval_comment or uuid.UUID(int=0)),
                     **{k: observed[k] for k in PREIMAGE_FIELDS}}
            observed["archive"] = scope
            request = {**observed, "request_id": request_id}
            result = {"approval_line": approval_line(request), **{k: observed[k] for k in PREIMAGE_FIELDS},
                      "evidence_sha256": observed["evidence_sha256"]}
            if args.approval_comment or args.expected_sha256:
                if not args.approval_comment or args.expected_sha256 != approval_digest(request):
                    raise ValueError("approval-comment-and-exact-preimage-required")
                delivery_requests.submit(cfg.state_dir, observed, request_id, 300)
                result["submitted"] = request_id
        print(json.dumps(result, sort_keys=True))
        return 0
    except (ValueError, KeyError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"eligible": False, "reason": str(exc) if isinstance(exc, ValueError) else type(exc).__name__}))
        return 2
