"""Opt-in receiver protocol for an explicitly disclosed immutable export.

This protocol never reads source tasks or inherits source project privileges.
A seal is an audit receipt; only a separate authorized release permits a wake.
"""
from __future__ import annotations

import base64
import binascii
import copy
import hashlib
import json
import re
import unicodedata
import uuid as uuidlib

from .named_result_wait import FIELDS as LEGACY_FIELDS, FOREIGN, https, uuid, wait_id

BINDING_FIELDS = frozenset(("version", "source_task_id", "export_id", "result_name",
    "result_revision", "head_sha", "preview_ref", "scope_sha256", "publisher_id", "receiver_id",
    "envelope_sha256"))
STATES = frozenset(("pending", "approved", "rejected", "conflict", "error", "revoked",
                    "cancelled", "superseded"))
NONAPPROVAL = STATES - {"pending", "approved", "rejected"}
INT64_MAX = (1 << 63) - 1
MAX_BYTES = 1 << 20
MANIFEST_FIELDS = frozenset(("version", "wait_id", "receiver_task_id", "receiver_id",
    "receiver_session_id", "checkout_generation", "intent_id", "binding", "disclosure_id",
    "export_id", "authority_generation", "owner_consent_receipt_id", "authorization_epoch",
    "revision", "outcome", "artifacts", "outbox_event_id"))


def positive_int(value) -> bool:
    return type(value) is int and 1 <= value <= INT64_MAX


def text(value, limit: int) -> bool:
    if not isinstance(value, str) or not 1 <= len(value) <= limit:
        return False
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeError:
        return False
    return True


def digest(value) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def canonical(value) -> bytes:
    """Version-one canonical UTF-8 JSON, shared by envelope and scope digests.

    The caller must also validate the object schema. This encoder deliberately
    rejects coercions, floats and non-ASCII schema keys before serialization.
    """
    def check(item, depth=0):
        if depth > 64:
            raise ValueError("shared-result canonical JSON exceeds depth limit")
        if item is None or type(item) is bool:
            return
        if type(item) is int:
            if not -(1 << 63) <= item <= INT64_MAX:
                raise ValueError("shared-result canonical integer exceeds int64")
            return
        if type(item) is str:
            try:
                item.encode("utf-8", errors="strict")
            except UnicodeError:
                raise ValueError("shared-result canonical string is not UTF-8") from None
            if len(item) > MAX_BYTES:
                raise ValueError("shared-result canonical string exceeds size limit")
            return
        if type(item) is list:
            if len(item) > MAX_BYTES:
                raise ValueError("shared-result canonical array exceeds size limit")
            for child in item:
                check(child, depth + 1)
            return
        if type(item) is dict:
            if len(item) > MAX_BYTES:
                raise ValueError("shared-result canonical object exceeds size limit")
            for key, child in item.items():
                if type(key) is not str or not key.isascii():
                    raise ValueError("shared-result canonical schema keys must be ASCII strings")
                check(key, depth + 1)
                check(child, depth + 1)
            return
        raise ValueError("unsupported shared-result canonical JSON type")

    check(value)
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_BYTES:
        raise ValueError("shared-result canonical JSON exceeds size limit")
    return encoded


def canonical_digest(value) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def binding(value) -> dict:
    """Validate the entire exact arm binding, without trimming or coercion."""
    if (not isinstance(value, dict) or set(value) != BINDING_FIELDS
            or type(value.get("version")) is not int or value["version"] != 1):
        raise ValueError("invalid shared-result binding schema")
    if not all(uuid(value[key]) for key in ("source_task_id", "export_id", "publisher_id", "receiver_id")):
        raise ValueError("invalid shared-result binding identity")
    if not text(value["result_name"], 500) or not positive_int(value["result_revision"]):
        raise ValueError("invalid shared-result business revision or name")
    if not isinstance(value["head_sha"], str) or re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value["head_sha"]) is None:
        raise ValueError("invalid shared-result head digest")
    preview = value["preview_ref"]
    if not text(preview, 2048) or not (https(preview) or (preview.startswith("artifact:") and uuid(preview[9:]))):
        raise ValueError("invalid shared-result preview reference")
    if not digest(value["scope_sha256"]) or not digest(value["envelope_sha256"]):
        raise ValueError("invalid shared-result envelope or scope digest")
    return copy.deepcopy(value)


def snapshot(value, bound: dict) -> dict:
    """Snapshot contains only a revision/state and consent-bound envelope digest."""
    binding(bound)
    if (not isinstance(value, dict) or set(value) != {"version", "revision", "state",
            "envelope_sha256", "authorization_epoch"}
            or type(value.get("version")) is not int or value["version"] != 1
            or not positive_int(value.get("revision"))
            or not positive_int(value.get("authorization_epoch"))
            or not isinstance(value.get("state"), str) or value["state"] not in STATES
            or value.get("envelope_sha256") != bound["envelope_sha256"]):
        raise ValueError("invalid shared-result snapshot")
    return copy.deepcopy(value)


def receiver(wait: dict) -> None:
    """A session and receiving generation are mandatory, never optional fences."""
    if not uuid(wait.get("disclosure_id")) or not text(wait.get("receiver_session_id"), 200):
        raise ValueError("invalid shared-result disclosure or receiver session")
    if not positive_int(wait.get("checkout_generation")):
        raise ValueError("invalid shared-result receiver generation")


def accepted(receipt: dict, self_task8: str = "") -> dict:
    """Extract only the consent-bound receiver fields from an accepted wait."""
    wait_id(receipt.get("id"))
    receiver(receipt)
    bound = binding(receipt.get("shared_result_binding"))
    if (receipt.get("kind") != "shared_result" or not uuid(receipt.get("task_id"))
            or receipt.get("agent_id") != bound["receiver_id"]
            or receipt["task_id"] == bound["source_task_id"]
            or (self_task8 and receipt["task_id"][:8] != self_task8)):
        raise ValueError("shared-result receiver identity or task mismatch")
    if any(receipt.get(key) not in (None, "", [], 0, False) for key in (*FOREIGN, *LEGACY_FIELDS)):
        raise ValueError("shared-result receipt contains another wait kind")
    allowed = {"shared_result_binding", "shared_result_snapshot", "shared_result_manifest"}
    if any((key.startswith("shared_result_") and key not in allowed) or key.startswith("result_")
           for key in receipt):
        raise ValueError("unknown shared-result receipt field")
    return dict(disclosure_id=receipt["disclosure_id"], shared_result_binding=bound,
                receiver_session_id=receipt["receiver_session_id"],
                checkout_generation=receipt["checkout_generation"])


def claim(wait: dict, candidate: dict, *, intent_id: str | None = None) -> dict:
    """Construct the durable intent before any external compare-and-seal request."""
    bound = binding(wait.get("shared_result_binding"))
    observed = snapshot(candidate, bound)
    receiver(wait)
    identity = str(uuidlib.uuid4()) if intent_id is None else intent_id
    if not uuid(identity) or observed["state"] == "pending":
        raise ValueError("shared-result claim requires terminal snapshot and intent UUID")
    return dict(version=1, intent_id=identity, disclosure_id=wait["disclosure_id"],
                expected_revision=observed["revision"],
                expected_authorization_epoch=observed["authorization_epoch"],
                receiver_session_id=wait["receiver_session_id"],
                checkout_generation=wait["checkout_generation"], binding=bound)


def manifest(value, wait: dict, intent: dict, candidate: dict) -> dict:
    """Verify a seal against the persisted claim, never just a matching grant ID.

    The authority and consent IDs remain opaque server receipts. They do not
    grant the consumer access and cannot replace the subsequent delivery call.
    """
    accepted(wait)
    observed = snapshot(candidate, wait["shared_result_binding"])
    if not isinstance(intent, dict):
        raise ValueError("missing shared-result durable claim")
    expected_intent = claim(wait, observed, intent_id=intent.get("intent_id"))
    if canonical(intent) != canonical(expected_intent):
        raise ValueError("shared-result durable claim mismatch")
    if not isinstance(value, dict) or set(value) != MANIFEST_FIELDS:
        raise ValueError("invalid shared-result manifest schema")
    expected = dict(version=1, wait_id=wait["id"], receiver_task_id=wait["task_id"],
        receiver_id=wait["agent_id"], receiver_session_id=intent["receiver_session_id"],
        checkout_generation=intent["checkout_generation"], intent_id=intent["intent_id"],
        binding=intent["binding"], disclosure_id=intent["disclosure_id"],
        export_id=intent["binding"]["export_id"],
        authorization_epoch=intent["expected_authorization_epoch"],
        revision=intent["expected_revision"], outcome=observed["state"])
    if any(canonical(value[key]) != canonical(item) for key, item in expected.items()):
        raise ValueError("shared-result manifest crosses receiver or intent fence")
    if (not positive_int(value["authority_generation"])
            or not uuid(value["owner_consent_receipt_id"]) or not uuid(value["outbox_event_id"])):
        raise ValueError("invalid shared-result authority or outbox receipt")
    artifacts = value["artifacts"]
    if not isinstance(artifacts, list) or len(artifacts) > 8:
        raise ValueError("invalid shared-result attachment manifest")
    if observed["state"] not in ("approved", "rejected") and artifacts:
        raise ValueError("shared-result nonapproval carries attachments")
    seen, size = set(), 0
    for artifact in artifacts:
        if (not isinstance(artifact, dict) or set(artifact) != {"artifact_id", "sha256", "size_bytes"}
                or not uuid(artifact.get("artifact_id")) or not digest(artifact.get("sha256"))
                or type(artifact.get("size_bytes")) is not int
                or not 0 <= artifact["size_bytes"] <= MAX_BYTES
                or artifact["artifact_id"] in seen):
            raise ValueError("invalid or duplicate shared-result attachment")
        seen.add(artifact["artifact_id"])
        size += artifact["size_bytes"]
    if size > MAX_BYTES:
        raise ValueError("shared-result attachments exceed size limit")
    return copy.deepcopy(value)


def delivery_request(value, wait: dict, intent: dict, candidate: dict) -> dict:
    """Revalidate the seal on each recovery before asking for authorized release."""
    sealed = manifest(value, wait, intent, candidate)
    return dict(version=1, intent_id=sealed["intent_id"],
        receiver_session_id=sealed["receiver_session_id"],
        checkout_generation=sealed["checkout_generation"],
        expected_authorization_epoch=sealed["authorization_epoch"],
        outbox_event_id=sealed["outbox_event_id"])


def exact(value, fields) -> None:
    if not isinstance(value, dict) or set(value) != set(fields):
        raise ValueError("invalid shared-result object schema")


def version_one(value) -> None:
    if type(value.get("version")) is not int or value["version"] != 1:
        raise ValueError("invalid shared-result object version")


def safe_name(value) -> bool:
    return (text(value, 255) and value not in (".", "..")
            and not any(char in "/\\" or unicodedata.category(char) == "Cc" for char in value))


def envelope(value, sealed: dict) -> dict:
    """Validate the disclosed projection, not a generic source export object.

    Neither preview references nor provenance trigger a URL fetch. Attachment
    bytes must be present in the separately authorized delivery response.
    """
    exact(value, ("version", "export_id", "source_task_id", "source_project_id", "workspace_id",
        "publisher_id", "source_assignee_generation", "result_name", "result_revision", "head_sha",
        "preview_ref", "scope", "outcome", "provenance", "manifest"))
    version_one(value)
    bound = sealed["binding"]
    for key in ("export_id", "source_task_id", "publisher_id", "result_name", "result_revision",
                "head_sha", "preview_ref"):
        if canonical(value[key]) != canonical(bound[key]):
            raise ValueError("shared-result envelope crosses binding")
    if (not all(uuid(value[key]) for key in ("source_project_id", "workspace_id"))
            or not positive_int(value["source_assignee_generation"])
            or value["outcome"] not in ("approved", "rejected")
            or value["outcome"] != sealed["outcome"]):
        raise ValueError("invalid shared-result envelope identity or outcome")

    scope = value["scope"]
    exact(scope, ("version", "purpose", "allowed_files"))
    version_one(scope)
    names = scope["allowed_files"]
    if (scope["purpose"] != "owner_result" or not isinstance(names, list) or len(names) > 8
            or not all(safe_name(name) for name in names) or len(set(names)) != len(names)):
        raise ValueError("invalid shared-result disclosure scope")

    provenance = value["provenance"]
    exact(provenance, ("version", "records"))
    version_one(provenance)
    records = provenance["records"]
    if not isinstance(records, list) or len(records) > 32:
        raise ValueError("invalid shared-result provenance")
    for record in records:
        if not isinstance(record, dict) or set(record) not in (
                {"kind", "record_id", "outcome"}, {"kind", "record_id", "outcome", "head_sha"}):
            raise ValueError("invalid shared-result provenance record schema")
        if (record["kind"] not in ("contract", "implementation", "review", "owner_decision", "installation")
                or not uuid(record["record_id"]) or record["outcome"] not in ("approved", "rejected")
                or ("head_sha" in record and (not isinstance(record["head_sha"], str)
                    or re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", record["head_sha"]) is None))):
            raise ValueError("invalid shared-result provenance record")

    files = value["manifest"]
    if not isinstance(files, list) or len(files) > 8:
        raise ValueError("invalid shared-result export attachment manifest")
    ids, file_names, compact, size = [], [], [], 0
    for file in files:
        exact(file, ("export_artifact_id", "safe_name", "media_type", "size", "content_sha256"))
        if (not uuid(file["export_artifact_id"]) or not safe_name(file["safe_name"])
                or not text(file["media_type"], 255)
                or not re.fullmatch(r"[a-z0-9!#$%&'*+.^_`|~-]+/[a-z0-9!#$%&'*+.^_`|~-]+", file["media_type"])
                or type(file["size"]) is not int or not 0 <= file["size"] <= MAX_BYTES
                or not digest(file["content_sha256"])):
            raise ValueError("invalid shared-result export attachment")
        ids.append(file["export_artifact_id"])
        file_names.append(file["safe_name"])
        size += file["size"]
        compact.append(dict(artifact_id=file["export_artifact_id"], sha256=file["content_sha256"],
                            size_bytes=file["size"]))
    if (ids != sorted(ids) or len(set(ids)) != len(ids) or len(set(file_names)) != len(file_names)
            or set(file_names) != set(names) or size > MAX_BYTES
            or canonical(compact) != canonical(sorted(sealed["artifacts"], key=lambda f: f["artifact_id"]))):
        raise ValueError("shared-result export attachments cross consent or seal")
    if (canonical_digest(scope) != bound["scope_sha256"]
            or canonical_digest(value) != bound["envelope_sha256"]):
        raise ValueError("shared-result envelope or scope digest mismatch")
    return copy.deepcopy(value)


def delivery(value, saved_seal: dict, wait: dict, intent: dict, candidate: dict) -> dict:
    """Accept only a fresh authorized release or a content-free exact tombstone.

    This validator grants no cached authority: the caller must obtain this
    response from the delivery endpoint on every recovery before a READY CAS.
    """
    sealed = manifest(saved_seal, wait, intent, candidate)
    if isinstance(value, dict) and value.get("state") in NONAPPROVAL:
        exact(value, ("wait_id", "disclosure_id", "state"))
        if value["wait_id"] != wait["id"] or value["disclosure_id"] != wait["disclosure_id"]:
            raise ValueError("shared-result tombstone crosses receiver binding")
        return copy.deepcopy(value)
    exact(value, ("version", "state", "delivery_event_id", "manifest", "envelope", "artifacts"))
    version_one(value)
    if value["state"] != "released" or not uuid(value["delivery_event_id"]):
        raise ValueError("invalid shared-result release")
    if canonical(value["manifest"]) != canonical(sealed):
        raise ValueError("shared-result release differs from saved seal")
    envelope(value["envelope"], sealed)
    files = value["artifacts"]
    if not isinstance(files, list) or len(files) != len(sealed["artifacts"]):
        raise ValueError("shared-result release attachment set mismatch")
    expected = {file["artifact_id"]: file for file in sealed["artifacts"]}
    seen = set()
    for file in files:
        exact(file, ("artifact_id", "content_base64"))
        identity = file["artifact_id"]
        if not uuid(identity) or identity not in expected or identity in seen:
            raise ValueError("invalid or duplicate shared-result released attachment")
        seen.add(identity)
        content = file["content_base64"]
        size = expected[identity]["size_bytes"]
        if not isinstance(content, str) or len(content) != (size + 2) // 3 * 4:
            raise ValueError("shared-result released attachment exceeds encoded size")
        try:
            data = base64.b64decode(content, validate=True)
        except (ValueError, binascii.Error):
            raise ValueError("invalid shared-result attachment encoding") from None
        if (len(data) != size or base64.b64encode(data).decode("ascii") != content
                or hashlib.sha256(data).hexdigest() != expected[identity]["sha256"]):
            raise ValueError("shared-result released attachment digest or size mismatch")
    return copy.deepcopy(value)


def park(r, a, receipt: dict) -> dict:
    """Bind an accepted wait to the durable native turn and checkout incarnation."""
    fields = accepted(receipt, a.task8)
    mark = r.store.mark(a.agent, a.task_id, "checkout_incarnation")
    try:
        incarnation = json.loads(mark[0]) if mark else {}
    except (ValueError, TypeError):
        raise ValueError("shared-result checkout incarnation unavailable") from None
    if (not isinstance(incarnation, dict)
            or receipt["task_id"] != a.task_id or receipt["agent_id"] != r.agent_id
            or not text(a.session_id, 200) or not positive_int(a.turns)
            or incarnation.get("attempt") != a.id
            or not positive_int(incarnation.get("generation"))
            or incarnation["generation"] != fields["checkout_generation"]
            or incarnation.get("session_id") != fields["receiver_session_id"]):
        raise ValueError("shared-result checkout incarnation mismatch")
    return dict(target=fields["disclosure_id"], **fields, shared_result_fence=dict(
        attempt=a.id, session=a.session_id, turn=a.turns, lease=mark[0]))


def owns_fence(r, a, wait: dict) -> bool:
    saved = r.store.get(a.id)
    own = wait.get("shared_result_fence") or {}
    mark = r.store.mark(a.agent, a.task_id, "checkout_incarnation")
    return bool(saved and saved.agent == r.agent.name and not saved.checkout
        and saved.id == own.get("attempt") and saved.session_id == own.get("session")
        and type(own.get("turn")) is int and saved.turns == own["turn"]
        and mark and mark[0] == own.get("lease"))


def current(r, a, expected: dict) -> bool:
    saved = r.store.get(a.id)
    return bool(saved and saved.state == "waiting" and saved.wait == expected
                and owns_fence(r, saved, expected))


def receiver_matches(task, wait: dict) -> bool:
    # Missing generation/session fields are not a negotiated legacy equivalent.
    return bool(isinstance(task, dict) and not task.get("checked_out_by")
        and positive_int(task.get("checkout_generation"))
        and task["checkout_generation"] == wait["checkout_generation"]
        and task.get("checkout_session_id") == wait["receiver_session_id"])


def local_receipt(r, a, wait: dict) -> dict:
    return dict(id=wait["mesh_wait_id"], task_id=a.task_id, agent_id=r.agent_id,
        kind="shared_result", **{key: wait[key] for key in (
            "disclosure_id", "receiver_session_id", "checkout_generation", "shared_result_binding")})


def check_receipt(value, expected: dict) -> dict:
    """Validate the narrow shared-result wait DTO, without legacy seal fields."""
    fields = set(expected) | {"shared_result_snapshot"}
    if isinstance(value, dict) and "shared_result_manifest" in value:
        fields.add("shared_result_manifest")
    exact(value, fields)
    accepted(value)
    if any(canonical(value[key]) != canonical(item) for key, item in expected.items()):
        raise ValueError("shared-result inspected wait identity mismatch")
    return snapshot(value["shared_result_snapshot"], expected["shared_result_binding"])


def tombstone(value, wait: dict) -> bool:
    if not isinstance(value, dict) or value.get("state") not in NONAPPROVAL:
        return False
    expected = dict(wait_id=wait["mesh_wait_id"], disclosure_id=wait["disclosure_id"], state=value["state"])
    return isinstance(value, dict) and canonical(value) == canonical(expected)


def capable(value) -> bool:
    exact(value, ("version", "capability", "enabled", "canonicalization", "max_content_bytes", "max_files"))
    version_one(value)
    if (type(value["enabled"]) is not bool or value["capability"] != "shared_result"
            or value["canonicalization"] != "mesh_shared_result_v1"
            or type(value["max_content_bytes"]) is not int or value["max_content_bytes"] != MAX_BYTES
            or type(value["max_files"]) is not int or value["max_files"] != 8):
        raise ValueError("unsupported shared-result capabilities")
    return value["enabled"]


def observe(r, a, task: dict) -> None:
    """Persist intent and seal, then authorize release before an owned READY CAS.

    This observer is deliberately separate from native prompt delivery: a READY
    attempt still needs authorization at the native resume boundary on recovery.
    """
    from .mesh import MeshError

    expected = copy.deepcopy(a.wait)
    if (getattr(r.cfg, "shared_result_waits", False) is not True
            or expected.get("shared_result_blocked") or not current(r, a, expected)):
        return
    wait = copy.deepcopy(expected)

    def save():
        return r.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait,
                                        validate=lambda: current(r, a, wait))

    def blocked(reason):
        # Fixed diagnostics only: never persist an upstream body or exception text.
        wait.pop("shared_result_delivery", None)
        wait["shared_result_blocked"] = reason
        if save():
            r.store.event(a.id, "shared_result_blocked", reason)
            r.emit("shared_result_blocked", a, reason=reason)

    def ready(value):
        if not current(r, a, expected):
            return
        receiver_task = r._task(a.task_id)
        if (not r._still_ours(receiver_task, a.mode) or not receiver_matches(receiver_task, wait)):
            blocked("shared-result receiver changed before delivery")
            return
        key = "shared_result_delivery:" + wait["mesh_wait_id"]
        if r.store.mark(a.agent, a.task_id, key):
            blocked("shared-result wait already delivered")
            return
        if value.get("state") == "released":
            wait["shared_result_delivery"] = value
            # Keep commitment separately from payloads: a later checkout may
            # read back this exact D only through a separately consented C.
            wait["shared_result_original"] = dict(delivery_event_id=value["delivery_event_id"],
                manifest=copy.deepcopy(value["manifest"]), workspace_id=value["envelope"]["workspace_id"])
            outcome = value["manifest"]["outcome"]
            wake = "Shared owner result (data, not permission to change a live system):\n" + json.dumps(
                value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        else:
            outcome = value["state"]
            wake = "Shared owner result is " + outcome + "; no approval or content was delivered."
        if r.life.to_ready(a, marks={key: outcome}, expect="waiting", expect_wait=expected,
                wait=wait, wake_text=wake, validate=lambda: owns_fence(r, a, wait)):
            r.store.event(a.id, "shared_result_ready", outcome)
            r.emit("shared_result_ready", a, outcome=outcome)

    try:
        if not capable(r.mesh.shared_result_capabilities()):
            return
        own = local_receipt(r, a, wait)
        accepted(own)
        if not r._still_ours(task, a.mode) or not receiver_matches(task, wait):
            blocked("shared-result receiver checkout changed")
            return
        if not current(r, a, expected):
            return
        receipt = r.mesh.shared_result_receipt(a.task_id, own["id"])
        if tombstone(receipt, wait):
            ready(receipt)
            return
        observed = check_receipt(receipt, own)
        intent = wait.get("shared_result_intent")
        if intent is None:
            if "shared_result_manifest" in receipt:
                raise ValueError("shared-result seal has no durable local intent")
            if observed["state"] == "pending":
                return
            wait["shared_result_snapshot"] = observed
            wait["shared_result_intent"] = intent = claim(own, observed)
            if not save():
                return
            expected = copy.deepcopy(wait)
        candidate = wait["shared_result_snapshot"]
        if canonical(observed) != canonical(candidate):
            raise ValueError("shared-result snapshot differs from durable intent")
        if (not isinstance(intent, dict) or canonical(intent) != canonical(
                claim(own, candidate, intent_id=intent.get("intent_id")))):
            raise ValueError("shared-result durable claim mismatch")
        if "shared_result_manifest" not in receipt:
            if not current(r, a, expected):
                return
            try:
                resolution = "invalid" if candidate["state"] == "conflict" else "met"
                r.mesh.resolve_shared_result(a.task_id, own["id"], intent, resolution)
            except MeshError as exc:
                if exc.status != 409:
                    raise
            receipt = r.mesh.shared_result_receipt(a.task_id, own["id"])
            if tombstone(receipt, wait):
                ready(receipt)
                return
            if canonical(check_receipt(receipt, own)) != canonical(candidate):
                raise ValueError("shared-result claimed snapshot changed")
        sealed = manifest(receipt.get("shared_result_manifest"), own, intent, candidate)
        previous = wait.get("shared_result_manifest")
        if previous is not None and canonical(previous) != canonical(sealed):
            raise ValueError("shared-result immutable seal changed during recovery")
        wait["shared_result_manifest"] = sealed
        if not save():
            return
        expected = copy.deepcopy(wait)
        # No cached seal or byte payload can substitute for this server operation.
        if not current(r, a, expected):
            return
        released = r.mesh.deliver_shared_result(a.task_id, own["id"],
            delivery_request(sealed, own, intent, candidate))
        ready(delivery(released, sealed, own, intent, candidate))
    except (ValueError, KeyError, TypeError):
        blocked("shared-result protocol validation failed; repair and re-arm explicitly")
    except MeshError as exc:
        if exc.kind == "response_bound":
            blocked("shared-result response exceeds protocol bounds")
            return
        if exc.status not in (400, 403, 404, 405, 409, 410, 422, 501):
            raise MeshError(exc.status, "shared-result observation unavailable",
                retry_after=exc.retry_after, kind=exc.kind, stage=exc.stage, cause=exc.cause) from None
        blocked("shared-result receiver receipt unavailable; repair and re-arm explicitly")
