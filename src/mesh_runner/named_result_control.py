"""Local operator controls for exact named-result waits."""
from __future__ import annotations

import argparse
import json
import sqlite3
from contextlib import closing

from . import config, named_result_wait as result
from .mesh import MeshClient, MeshError
from .selection import StatusCategories
from .store import Store


def _attempt(store, agent: str, task_id: str, attempt_id: str | None = None):
    if not result.uuid(task_id) or (attempt_id is not None and not result.uuid(attempt_id)):
        raise ValueError("task and attempt must use full UUIDs")
    attempts = [a for a in store.open_on_task(task_id) if a.task_id == task_id and a.agent == agent
                and a.wait.get("kind") == "result" and a.state in ("waiting", "ready")]
    if len(attempts) != 1 or (attempt_id is not None and attempts[0].id != attempt_id):
        raise ValueError("no matching current named-result attempt")
    a = attempts[0]
    if not result.owns_fence(store, a, a.wait):
        raise ValueError("named-result attempt fence changed")
    return a


def _task(mesh, task_id: str) -> dict:
    payload = mesh.task(task_id)
    task = payload.get("task", payload) if isinstance(payload, dict) else None
    if not isinstance(task, dict) or task.get("id") != task_id:
        raise ValueError("named-result task identity mismatch")
    return task


def _receipt(mesh, a) -> dict:
    me = mesh.me()
    owner = me.get("id") if isinstance(me, dict) else None
    if not isinstance(owner, str) or not owner:
        raise ValueError("configured lane has no Mesh agent identity")
    receiver = _task(mesh, a.task_id)
    assignee = receiver.get("assignee_id") or (receiver.get("assignee") or {}).get("id")
    if assignee != owner or not result.receiver_matches(receiver, a.wait["result_fence"]):
        raise ValueError("named-result receiver ownership or checkout changed")
    return result.read_receipt(mesh, owner, a, a.wait)


def _identity(a) -> dict:
    return {"task_id": a.task_id, "wait_id": result.wait_id(a.wait.get("mesh_wait_id")), "attempt_id": a.id}


def inspect_wait(store, mesh, agent: str, task_id: str) -> dict:
    a = _attempt(store, agent, task_id)
    wait = a.wait
    receipt = _receipt(mesh, a)
    bound = wait["result_binding"]
    source_id = bound["target_task_id"]
    source = _task(mesh, source_id)
    out = dict(_identity(a), attempt_state=a.state, binding=bound,
               source={"task_id": source_id, "status_category": StatusCategories(mesh).category(source)})
    if receipt.get("resolved_at"):
        out["resolution"] = receipt.get("resolution")
        candidate = None
        if out["resolution"] in ("met", "invalid"):
            candidate = result.sealed(receipt, wait, a.task_id)
    else:
        candidate = result.snapshot(receipt.get("result_snapshot"))
    if candidate is not None:
        out.update(exact_result=candidate["outcome"], exact_artifact_count=len(candidate["artifacts"]))
    if wait.get("result_blocked"):
        out["blocked"] = wait["result_blocked"]
    if wait.get("result_cancel_request"):
        out["cancel_reason"] = wait["result_cancel_request"]
    return out


def _cancel_status(a, wait_id: str, reason: str) -> str:
    wait = a.wait
    if wait.get("mesh_wait_id") != wait_id:
        raise ValueError("named-result wait ID changed")
    if wait.get("result_cancel_request") not in (None, reason):
        raise ValueError("a different cancellation reason is already recorded")
    if a.state == "ready":
        if wait.get("result_cancelled") is True:
            return "cancelled"
        raise ValueError("named-result wait already ended")
    if wait.get("result_cancel_request") and not wait.get("result_blocked"):
        return "requested"
    return ""


def request_cancel(store, mesh, agent: str, task_id: str, wait_id: str, attempt_id: str, reason: str) -> dict:
    result.wait_id(wait_id)
    reason = reason.strip()
    if not 1 <= len(reason) <= 200 or not reason.isprintable():
        raise ValueError("reason must be one printable line of 1–200 characters")
    a = _attempt(store, agent, task_id, attempt_id)
    status = _cancel_status(a, wait_id, reason)
    identity = _identity(a)
    if status == "cancelled":
        return dict(identity, status=status)
    expected = a.wait
    receipt = _receipt(mesh, a)
    same_cancellation = expected.get("result_cancel_request") == reason and result.cancellation_confirmed(receipt, reason)
    if receipt.get("resolved_at") and not same_cancellation:
        raise ValueError("named-result wait already resolved on Mesh")
    if status:
        return dict(identity, status=status)
    updated = dict(expected, result_cancel_request=reason)
    updated.pop("result_blocked", None)
    if store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=updated,
                               validate=lambda: result.owns_fence(store, a, updated)):
        return dict(identity, status="requested")
    latest = _attempt(store, agent, task_id, attempt_id)
    if status := _cancel_status(latest, wait_id, reason):
        return dict(identity, status=status)
    raise ValueError("named-result wait changed before cancellation was queued")


def command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="mesh-runner result-wait")
    sub = parser.add_subparsers(dest="action", required=True)
    inspect = sub.add_parser("inspect", help="show source status and exact result")
    cancel = sub.add_parser("cancel", help="request cancellation and resume the existing attempt")
    for action in (inspect, cancel):
        action.add_argument("--config", required=True)
        action.add_argument("--agent", required=True)
        action.add_argument("--task", required=True, help="full receiver task UUID")
    cancel.add_argument("--wait", required=True, help="exact wait ID from inspect")
    cancel.add_argument("--attempt", required=True, help="full attempt UUID from inspect")
    cancel.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    try:
        cfg = config.load(args.config)
        lane = next((agent for agent in cfg.agents if agent.name == args.agent), None)
        if lane is None:
            raise ValueError("--agent must name an exact configured lane")
        db = cfg.state_dir / "runner.sqlite"
        if not db.is_file():
            raise ValueError("runner state database is missing")
        mesh = MeshClient(cfg.mesh_url, lane.key, basic_auth=cfg.mesh_basic_auth, bearer=cfg.extension_token)
        with closing(Store(db, initialize=False, readonly=args.action == "inspect")) as store:
            if args.action == "inspect":
                out = inspect_wait(store, mesh, lane.name, args.task)
            else:
                out = request_cancel(store, mesh, lane.name, args.task, args.wait, args.attempt, args.reason)
    except MeshError as exc:
        print(json.dumps({"error": f"Mesh read failed (HTTP {exc.status})"}))
        return 1
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"error": str(exc)}))
        return 1
    print(json.dumps(out, sort_keys=True))
    return 0
