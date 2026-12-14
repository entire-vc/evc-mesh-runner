"""Bounded, exact named-result observation without completion dependencies.

A durable intent precedes Mesh's atomic seal. Only its immutable proof permits
recovery into the ordinary persisted READY outbox; local scans cannot grant it.
"""
from __future__ import annotations

import copy
import json
import re
import uuid as uuidlib
from urllib.parse import urlsplit

from . import prompt
from .mesh import MeshError

UUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")
SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
FIELDS = ("target_task_id", "result_name", "result_head_sha", "result_preview_ref", "result_publisher_id")
FOREIGN = ("target_condition", "criterion", "dependency_id", "provider", "project_path", "mr_iid",
           "pipeline_id", "until", "until_at", "after_sha", "after_pipeline_id", "after_status",
           "required_jobs", "registration", "registration_ref", "event_ref", "source", "why",
           "decision_request_id", "human_gate_ref")
MAX_PROOFS = 1000


def uuid(value) -> bool:
    return isinstance(value, str) and UUID.fullmatch(value) is not None


def wait_id(value) -> str:
    """Accept only bounded ASCII identifiers that are literal URL path segments."""
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,200}", value) is None:
        raise ValueError("named result wait ID is missing or invalid")
    return value


def https(value) -> bool:
    if not isinstance(value, str) or not 1 <= len(value) <= 2048 or any(ord(c) <= 32 for c in value):
        return False
    try:
        parsed = urlsplit(value)
        return (parsed.scheme == "https" and bool(parsed.hostname) and parsed.port != 0
                and parsed.username is None and parsed.password is None)
    except ValueError:
        return False


def binding(receipt: dict, self_task8: str = "") -> dict:
    """Preserve exact strings; never trim names, normalize URLs or trust metadata actors."""
    out = {key: receipt.get(key) for key in FIELDS}
    if not uuid(out["target_task_id"]) or not uuid(out["result_publisher_id"]):
        raise ValueError("result target and publisher must be UUIDs")
    if self_task8 and out["target_task_id"][:8] == self_task8:
        raise ValueError("a result wait cannot target itself")
    if not isinstance(out["result_name"], str) or not 1 <= len(out["result_name"]) <= 500:
        raise ValueError("result_name must have 1–500 characters")
    head = out["result_head_sha"]
    if not isinstance(head, str) or SHA.fullmatch(head) is None:
        raise ValueError("result_head_sha must be full lowercase 40/64 hex")
    preview = out["result_preview_ref"]
    if not (https(preview) or (isinstance(preview, str) and preview.startswith("artifact:") and uuid(preview[9:]))):
        raise ValueError("result_preview_ref must be an exact https URL or artifact:UUID")
    if any(receipt.get(key) not in (None, "", [], 0, False) for key in FOREIGN):
        raise ValueError("result wait contains fields of another wait kind")
    if any(key.startswith("result_") and key not in (*FIELDS, "result_snapshot", "result_manifest")
           for key in receipt):
        raise ValueError("unknown named-result binding field")
    return out


def snapshot(value) -> dict:
    """Validate the authoritative server snapshot; revision and digests are opaque."""
    if (not isinstance(value, dict) or set(value) != {"version", "revision", "outcome", "artifacts"}
            or type(value.get("version")) is not int or value["version"] != 1
            or not isinstance(value.get("revision"), str) or not 1 <= len(value["revision"]) <= 2048
            or value.get("outcome") not in ("pending", "approved", "rejected", "conflict")):
        raise ValueError("invalid named-result snapshot")
    proofs = value["artifacts"]
    if not isinstance(proofs, list) or len(proofs) > MAX_PROOFS:
        raise ValueError("unbounded named-result proofs")
    ids, outcomes = set(), set()
    for proof in proofs:
        if (not isinstance(proof, dict) or set(proof) != {"artifact_id", "digest", "outcome", "source_url"}
                or not uuid(proof.get("artifact_id")) or proof["artifact_id"] in ids
                or not isinstance(proof.get("digest"), str)
                or re.fullmatch(r"[0-9a-f]{64}", proof["digest"]) is None
                or proof.get("outcome") not in ("approved", "rejected") or not https(proof.get("source_url"))):
            raise ValueError("invalid named-result artifact proof")
        ids.add(proof["artifact_id"])
        outcomes.add(proof["outcome"])
    outcome = "conflict" if len(outcomes) == 2 else next(iter(outcomes), "pending")
    if value["outcome"] != outcome:
        raise ValueError("named-result snapshot outcome differs from proofs")
    out = copy.deepcopy(value)
    out["artifacts"].sort(key=lambda proof: proof["artifact_id"])
    return out


def wake_text(delivery: dict) -> str:
    status = "invalid/conflict; no approval" if delivery["outcome"] == "conflict" else "outcome=" + delivery["outcome"]
    return (f"Named result {status}. Transport receipt grants no business or merge permission.\n"
            + json.dumps(delivery, ensure_ascii=False, sort_keys=True))


CHECKOUT_INCARNATION = "checkout_incarnation"


def lease(store, a) -> str:
    mark = store.mark(a.agent, a.task_id, CHECKOUT_INCARNATION)
    return mark[0] if mark else ""


def fence(r, a) -> dict:
    return {"attempt": a.id, "session": a.session_id, "turn": a.turns,
            "lease": lease(r.store, a)}


def receiver_matches(task, own) -> bool:
    incarnation = json.loads(own["lease"]) if own.get("lease") else {}
    return bool(isinstance(task, dict) and not task.get("checked_out_by")
                and ("checkout_generation" not in task
                     or task["checkout_generation"] == incarnation.get("generation"))
                and ("checkout_session_id" not in task
                     or task["checkout_session_id"] == incarnation.get("session_id")))


def owns_fence(store, a, expected) -> bool:
    saved = store.get(a.id)
    own = expected.get("result_fence") or {}
    return bool(saved and not saved.checkout and saved.id == own.get("attempt")
                and saved.session_id == own.get("session") and saved.turns == own.get("turn")
                and "lease" in own and lease(store, saved) == own["lease"])


def current(r, a, expected) -> bool:
    saved = r.store.get(a.id)
    return bool(saved and saved.state == "waiting" and saved.wait == expected and owns_fence(r.store, saved, expected))


def claim(wait: dict, candidate: dict) -> dict:
    return dict(version=1, intent_id=str(uuidlib.uuid4()), expected_revision=candidate["revision"],
                receiver_session_id=wait["result_receiver_session_id"], binding=wait["result_binding"])


def exact(actual, expected) -> bool:
    """Bound validation by the locally constructed schema, including scalar types."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return actual.keys() == expected.keys() and all(exact(actual[k], v) for k, v in expected.items())
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(exact(x, y) for x, y in zip(actual, expected))
    return actual == expected


def sealed(receipt: dict, wait: dict, receiver_task_id: str) -> dict:
    intent = wait.get("result_intent")
    if (not isinstance(intent, dict) or set(intent) != {"version", "intent_id", "expected_revision",
            "receiver_session_id", "binding"} or type(intent.get("version")) is not int
            or intent["version"] != 1 or not uuid(intent.get("intent_id"))):
        raise ValueError("named result terminal receipt has no durable v1 intent")
    candidate = snapshot(wait.get("result_snapshot"))
    if (candidate["outcome"] == "pending" or intent["expected_revision"] != candidate["revision"]
            or not exact(intent["binding"], wait["result_binding"])
            or not exact(intent["receiver_session_id"], wait["result_receiver_session_id"])):
        raise ValueError("named result intent differs from durable snapshot")
    resolution = "invalid" if candidate["outcome"] == "conflict" else "met"
    if receipt.get("resolution") != resolution or not receipt.get("resolved_at"):
        raise ValueError("named result terminal receipt has no matching server seal")
    proof = receipt.get("result_manifest")
    expected = dict(version=1, wait_id=wait["mesh_wait_id"], receiver_task_id=receiver_task_id,
                    intent_id=intent["intent_id"], receiver_session_id=intent["receiver_session_id"],
                    binding=intent["binding"], revision=candidate["revision"],
                    outcome=candidate["outcome"], artifacts=candidate["artifacts"])
    if isinstance(proof, dict) and isinstance(proof.get("artifacts"), list):
        # The contract binds the complete proof set, not server list ordering.
        normalized = snapshot({key: proof.get(key) for key in ("version", "revision", "outcome", "artifacts")})
        proof = dict(proof, artifacts=normalized["artifacts"])
    if not exact(proof, expected):
        raise ValueError("named result server seal differs from durable intent")
    return proof


def read_receipt(mesh, agent_id: str, a, wait: dict) -> dict:
    wid = wait_id(wait.get("mesh_wait_id"))
    bound = binding(wait.get("result_binding") or {}, a.task8)
    receipt = mesh.wait_receipt(a.task_id, wid)
    if (not isinstance(receipt, dict) or receipt.get("id") != wid
            or receipt.get("task_id") != a.task_id or receipt.get("agent_id") != agent_id
            or receipt.get("kind") != "result" or binding(receipt, a.task8) != bound
            or not exact(receipt.get("session_id"), wait["result_receiver_session_id"])):
        raise ValueError("named result receipt identity mismatch")
    return receipt


def cancellation_confirmed(receipt: dict, reason: str) -> bool:
    return bool(reason and receipt.get("resolution") == "cancelled" and receipt.get("resolved_at")
                and receipt.get("resolve_cause") == reason and not receipt.get("result_manifest"))


def observe(r, a, task: dict) -> None:
    expected = copy.deepcopy(a.wait)
    if expected.get("result_blocked") or not current(r, a, expected):
        return
    wait = copy.deepcopy(expected)

    def save():
        return r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait,
                                        validate=lambda: current(r, a, wait))

    def blocked(reason):
        wait["result_blocked"] = reason
        if save():
            r.store.event(a.id, "named_result_blocked", reason)
            r.emit("named_result_blocked", a, reason=reason)

    try:
        wait_id(wait.get("mesh_wait_id"))
        if not receiver_matches(task, wait["result_fence"]):
            blocked("named result receiver checkout generation changed")
            return
        if r.store.mark(r.agent.name, a.task_id, "named_result_delivery:" + wait["mesh_wait_id"]):
            blocked("named result wait already delivered")
            return
        receipt = read_receipt(r.mesh, r.agent_id, a, wait)
        cancel_reason = wait.get("result_cancel_request", "")
        if cancel_reason and not receipt.get("resolved_at"):
            if not current(r, a, expected):
                return
            try:
                r.mesh.resolve_wait(a.task_id, wait["mesh_wait_id"], "cancelled", cancel_reason)
            except MeshError as exc:
                if exc.status != 409:
                    raise
            # A competing seal or a previous committed cancellation is authoritative.
            receipt = read_receipt(r.mesh, r.agent_id, a, wait)
            if not receipt.get("resolved_at"):
                return
        intent = wait.get("result_intent")
        if not receipt.get("resolved_at") and intent is None:
            candidate = snapshot(receipt.get("result_snapshot"))
            if candidate["outcome"] == "pending":
                return
            wait["result_snapshot"] = candidate
            wait["result_intent"] = intent = claim(wait, candidate)
            # Intent identity, revision and event digests precede the external CAS.
            if not save():
                return
            expected = copy.deepcopy(wait)
        if not receipt.get("resolved_at"):
            if not intent or type(intent.get("version")) is not int or intent["version"] != 1:
                raise ValueError("unsupported named result intent; repair and re-arm explicitly")
            if not current(r, a, expected):
                return
            try:
                resolution = "invalid" if wait["result_snapshot"]["outcome"] == "conflict" else "met"
                r.mesh.resolve_named_result(a.task_id, wait["mesh_wait_id"], intent, resolution)
            except MeshError as exc:
                if exc.status != 409:
                    raise
            # An unresolved 409 is a rejected revision, never a successful seal.
            # Inspect also recovers a committed seal whose response was lost.
            receipt = read_receipt(r.mesh, r.agent_id, a, wait)
            if not receipt.get("resolved_at"):
                wait.pop("result_intent", None)
                wait.pop("result_snapshot", None)
                save()
                return
        marks = {r.WAIT_RESOLVED: wait["mesh_wait_id"]}
        if cancellation_confirmed(receipt, cancel_reason):
            wait["result_cancelled"] = True
            wait.pop("result_intent", None)
            wait.pop("result_snapshot", None)
            event = "named_result:cancelled"
            wake = f"Operator cancelled the named-result wait. {cancel_reason}"
        else:
            # Seal commit is the delivery boundary. Later artifacts cannot revise it.
            delivery = sealed(receipt, wait, a.task_id)
            wait["result_delivery"] = delivery
            wait.pop("result_cancel_request", None)
            marks["named_result_delivery:" + wait["mesh_wait_id"]] = json.dumps(delivery, sort_keys=True)
            event = f"named_result:{delivery['outcome']}:{delivery['artifacts'][0]['artifact_id']}"
            wake = wake_text(delivery)
        receiver = r._task(a.task_id)
        if not r._still_ours(receiver, a.mode) or not receiver_matches(receiver, wait["result_fence"]):
            blocked("named result receiver changed before delivery")
            return
        if r.life.to_ready(a, marks=marks, expect="waiting", expect_wait=expected, wait=wait,
                wake_text=prompt.wake_prompt(task, wake), validate=lambda: owns_fence(r.store, a, wait)):
            r.emit("wake", a, event=event)
    except ValueError as exc:
        blocked(str(exc))
    except MeshError as exc:
        if exc.status not in (400, 403, 404, 405, 422, 501):
            raise
        blocked(f"named result source/receipt unavailable (HTTP {exc.status}); repair and re-arm explicitly")
