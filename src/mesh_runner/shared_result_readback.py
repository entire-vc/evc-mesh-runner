"""Strict native readback protocol, separate from the original release.

A readback authorization is discovery metadata. Only a fresh fenced HTTP
readback response can supply bytes for one native resume; none of these pure
validators turns a stored consent or response into a disclosure permit.
"""
import copy

from . import shared_result_wait as shared

POLICY_FIELDS = frozenset(("version", "purpose", "mode", "wait_id", "disclosure_id",
    "export_id", "original_intent_id", "original_delivery_event_id", "receiver_task_id",
    "receiver_id", "workspace_id", "receiver_session_id", "original_checkout_generation",
    "receiver_assignment_generation", "envelope_sha256"))
AUTHORIZATION_FIELDS = frozenset(("version", "id", "state", "policy", "preview_sha256",
    "authorization_epoch", "authority_generation", "owner_consent_receipt_id"))
REQUEST_FIELDS = frozenset(("version", "readback_authorization_id", "expected_readback_epoch",
    "expected_grant_epoch", "original_intent_id", "original_delivery_event_id",
    "receiver_session_id", "current_checkout_generation", "request_id"))
TERMINAL = frozenset(("revoked", "superseded", "conflict", "error"))


def policy(value) -> dict:
    shared.exact(value, POLICY_FIELDS)
    shared.version_one(value)
    if value["purpose"] != "native_resume" or value["mode"] != "same_receiver_session":
        raise ValueError("unsupported shared-result readback policy")
    for field in ("wait_id", "disclosure_id", "export_id", "original_intent_id",
                  "original_delivery_event_id", "receiver_task_id", "receiver_id", "workspace_id"):
        if not shared.uuid(value[field]):
            raise ValueError("invalid shared-result readback policy identity")
    if (not shared.text(value["receiver_session_id"], 200)
            or not shared.positive_int(value["original_checkout_generation"])
            or not shared.positive_int(value["receiver_assignment_generation"])
            or not shared.digest(value["envelope_sha256"])):
        raise ValueError("invalid shared-result readback policy fence")
    return copy.deepcopy(value)


def authorization(value, original: dict, wait: dict, intent: dict, candidate: dict,
                  *, workspace_id: str, assignment_generation: int) -> dict:
    """Match C to the complete committed release and original ownership stamp."""
    shared.exact(value, AUTHORIZATION_FIELDS)
    shared.version_one(value)
    if (value["state"] != "active" or not shared.uuid(value["id"])
            or not shared.uuid(value["owner_consent_receipt_id"])
            or not shared.positive_int(value["authorization_epoch"])
            or not shared.positive_int(value["authority_generation"])
            or not shared.digest(value["preview_sha256"])
            or not shared.uuid(workspace_id) or not shared.positive_int(assignment_generation)):
        raise ValueError("invalid shared-result readback authorization")
    # Recovery needs the immutable committed ID and saved seal, never an old
    # copy of the bytes. The local READY journal must establish commitment;
    # the API independently checks the release ledger on every readback.
    if not isinstance(original, dict) or not shared.uuid(original.get("delivery_event_id")):
        raise ValueError("readback requires an original committed release")
    sealed = shared.manifest(original.get("manifest"), wait, intent, candidate)
    expected = dict(version=1, purpose="native_resume", mode="same_receiver_session",
        wait_id=sealed["wait_id"], disclosure_id=sealed["disclosure_id"], export_id=sealed["export_id"],
        original_intent_id=sealed["intent_id"], original_delivery_event_id=original["delivery_event_id"],
        receiver_task_id=sealed["receiver_task_id"], receiver_id=sealed["receiver_id"],
        workspace_id=workspace_id, receiver_session_id=sealed["receiver_session_id"],
        original_checkout_generation=sealed["checkout_generation"],
        receiver_assignment_generation=assignment_generation,
        envelope_sha256=sealed["binding"]["envelope_sha256"])
    if (shared.canonical(policy(value["policy"])) != shared.canonical(expected)
            or value["authority_generation"] != sealed["authority_generation"]):
        raise ValueError("readback authorization crosses original receiver binding")
    preview = dict(version=1, policy=expected, grant_authorization_epoch=sealed["authorization_epoch"],
                   authority_generation=value["authority_generation"])
    if shared.canonical_digest(preview) != value["preview_sha256"]:
        raise ValueError("readback owner preview digest mismatch")
    return copy.deepcopy(value)


def request(value) -> dict:
    """Validate the wire before attaching a mandatory current checkout fence."""
    shared.exact(value, REQUEST_FIELDS)
    shared.version_one(value)
    for field in ("readback_authorization_id", "original_intent_id", "original_delivery_event_id", "request_id"):
        if not shared.uuid(value[field]):
            raise ValueError("invalid shared-result readback request identity")
    for field in ("expected_readback_epoch", "expected_grant_epoch", "current_checkout_generation"):
        if not shared.positive_int(value[field]):
            raise ValueError("invalid shared-result readback request fence")
    if not shared.text(value["receiver_session_id"], 200):
        raise ValueError("invalid shared-result readback session")
    return copy.deepcopy(value)


def response(value, consent: dict, sent: dict, original: dict, wait: dict, intent: dict,
             candidate: dict, *, workspace_id: str, assignment_generation: int) -> dict:
    """Verify every original byte and the new fence before returning any payload."""
    c = authorization(consent, original, wait, intent, candidate, workspace_id=workspace_id,
                      assignment_generation=assignment_generation)
    sent = request(sent)
    p = c["policy"]
    expected = dict(readback_authorization_id=c["id"], expected_readback_epoch=c["authorization_epoch"],
        expected_grant_epoch=original["manifest"]["authorization_epoch"],
        original_intent_id=p["original_intent_id"], original_delivery_event_id=p["original_delivery_event_id"],
        receiver_session_id=p["receiver_session_id"])
    if (any(shared.canonical(sent[key]) != shared.canonical(item) for key, item in expected.items())
            or sent["current_checkout_generation"] <= p["original_checkout_generation"]):
        raise ValueError("readback request crosses original consent or current fence")
    if isinstance(value, dict) and value.get("state") in TERMINAL:
        shared.exact(value, ("version", "state", "wait_id", "readback_authorization_id"))
        shared.version_one(value)
        if value["wait_id"] != p["wait_id"] or value["readback_authorization_id"] != c["id"]:
            raise ValueError("readback terminal response crosses consent binding")
        return copy.deepcopy(value)
    shared.exact(value, ("version", "state", "readback_event_id", "readback_authorization_id",
        "readback_epoch", "original_delivery_event_id", "receiver_session_id", "current_checkout_generation",
        "manifest", "envelope", "artifacts"))
    shared.version_one(value)
    if value["state"] != "readback" or not shared.uuid(value["readback_event_id"]):
        raise ValueError("invalid shared-result readback response")
    expected = dict(readback_authorization_id=c["id"], readback_epoch=c["authorization_epoch"],
        original_delivery_event_id=p["original_delivery_event_id"], receiver_session_id=p["receiver_session_id"],
        current_checkout_generation=sent["current_checkout_generation"])
    if any(shared.canonical(value[key]) != shared.canonical(item) for key, item in expected.items()):
        raise ValueError("readback response crosses consent or current checkout")
    # Reuse the full original envelope/manifest/content validators without ever
    # changing the original seal's generation to the current checkout generation.
    released = dict(version=1, state="released", delivery_event_id=p["original_delivery_event_id"],
                    manifest=value["manifest"], envelope=value["envelope"], artifacts=value["artifacts"])
    verified = shared.delivery(released, original["manifest"], wait, intent, candidate)
    if verified["envelope"]["workspace_id"] != workspace_id:
        raise ValueError("readback envelope crosses original workspace")
    return copy.deepcopy(value)


def capable(value) -> bool:
    shared.exact(value, ("version", "capability", "enabled", "canonicalization", "max_content_bytes", "max_files"))
    if value["capability"] != "shared_result_native_readback":
        raise ValueError("unsupported shared-result readback capability")
    return shared.capable(dict(value, capability="shared_result"))
