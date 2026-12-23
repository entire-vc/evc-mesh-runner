"""Write and verify Mesh's protected native PRE-CHANGE completion receipt."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import stat
import sys
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener

from .mesh import MeshClient, MeshError
from . import lane_writer_lock
from .ops_prechange import (BINDING_REF, HEX40, HEX64, Refused, canonical, digest, native_consumed,
                            result_body, server_binding, uuid)

SCHEMA = "ops-prechange-completion/v1"
LIMIT = 16 * 1024
SCOPE_FIELDS = {"workspace_id", "binding_id", "reservation_id", "resource_owner_workspace_id"}
ATTEMPT_FIELDS = {"task_id", "request_id", "permit_request_id", "subject", "criteria_sha256",
                  "reviewer_id", "native_session_id"}
REQUEST_FIELDS = ATTEMPT_FIELDS | {"ship_comment_id"}
RECEIPT_FIELDS = REQUEST_FIELDS | {"schema", "reservation_id", "gate_end_succeeded", "release_id",
                                  "ship_body_sha256", "checkout_generation", "consume_receipt_id",
                                  "released_at", "recorded_at"}
CONFLICTS = {"ops_prechange_completion_" + reason for reason in (
    "request_mismatch", "subject_mismatch", "criteria_mismatch", "reviewer_mismatch", "session_mismatch",
    "task_mismatch", "ship_mismatch", "terminal_release_required", "release_mismatch", "ship_unlinked",
    "missing", "conflict",
)}

SHIP_SCHEMA = "ops-prechange-ship/v1"
SHIP_CONFLICTS = {"ops_prechange_completion_" + reason for reason in (
    "not_native", "task_mismatch", "request_mismatch", "reviewer_mismatch",
    "release_mismatch", "terminal_release_required",
)} | {"ops_prechange_ship_conflict", "ops_prechange_ship_duplicate"}


class ShipConflict(Refused):
    """Mesh definitively refused publication for this attempt."""


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def scope(pins, endpoint="ops-prechange-completion"):
    binding = pins["binding_id"]
    if not matches(BINDING_REF, binding):
        raise Refused("protected-completion-invalid-binding")
    workspace = uuid(pins["workspace_id"])
    resource = uuid(pins["resource_owner_workspace_id"])
    reservation = uuid(pins["reservation_id"])
    path = (f"/workspaces/{workspace}/runtime/bindings/{quote(binding, safe='')}"
            f"/reservations/{reservation}/{endpoint}")
    return path, {"resource_owner_workspace_id": resource}


def request_pins(request):
    if not isinstance(request, dict) or request.keys() != REQUEST_FIELDS:
        raise Refused("protected-completion-invalid-request")
    uuid(request["ship_comment_id"])
    validate_attempt(request)
    return request


def validate_attempt(request):
    for field in ("task_id", "permit_request_id", "reviewer_id", "native_session_id"):
        uuid(request[field])
    if not all(matches(HEX64, request[field]) for field in ("request_id", "criteria_sha256")):
        raise Refused("protected-completion-invalid-request")
    subject = request["subject"]
    fields = {"commit", "diff_sha256", "files"}
    if (not isinstance(subject, dict) or set(subject) - {"base_commit"} != fields
            or not matches(HEX40, subject["commit"]) or not matches(HEX64, subject["diff_sha256"])
            or ("base_commit" in subject and (not matches(HEX40, subject["base_commit"])
                                              or subject["base_commit"] == subject["commit"]))):
        raise Refused("protected-completion-invalid-subject")
    files = subject["files"]
    if not isinstance(files, dict) or not 1 <= len(files) <= 16:
        raise Refused("protected-completion-invalid-subject")
    for name, sha in files.items():
        if not isinstance(name, str):
            raise Refused("protected-completion-invalid-subject")
        path = PurePosixPath(name)
        if (path.is_absolute() or path.as_posix() != name or path == PurePosixPath(".") or ".." in path.parts
                or any(ord(char) < 32 for char in name) or not matches(HEX64, sha)):
            raise Refused("protected-completion-invalid-subject")


def receipt(result, pins, expected):
    if (not isinstance(result, dict) or not RECEIPT_FIELDS <= result.keys() or result["schema"] != SCHEMA
            or result["reservation_id"] != pins["reservation_id"] or result["gate_end_succeeded"] is not True
            or not all(result.get(field) == value for field, value in expected.items())
            or not matches(HEX64, result["ship_body_sha256"])):
        raise Refused("protected-completion-receipt-mismatch")
    for field in ("release_id", "consume_receipt_id"):
        uuid(result[field])
    generation = result["checkout_generation"]
    if type(generation) is not int or not 0 < generation < 2**63:
        raise Refused("protected-completion-invalid-receipt")
    try:
        released, recorded = (datetime.fromisoformat(result[field]) for field in ("released_at", "recorded_at"))
        if released.utcoffset() is None or recorded.utcoffset() is None or recorded < released:
            raise ValueError
    except (TypeError, ValueError):
        raise Refused("protected-completion-invalid-receipt") from None
    return {field: result[field] for field in RECEIPT_FIELDS}


def call(mesh, method, path, query, body, refusal):
    try:
        return mesh.request(method, path, body, query=query, max_bytes=LIMIT, expected_status=200)
    except MeshError as exc:
        details = exc.body.get("details") if isinstance(exc.body, dict) else None
        if exc.status == 409 and isinstance(details, str) and details in CONFLICTS:
            raise Refused(details) from None
        raise Refused(refusal) from None


def verify(mesh, pins):
    if not isinstance(pins, dict) or pins.keys() != SCOPE_FIELDS | {"request"}:
        raise Refused("protected-completion-invalid-pins")
    path, query = scope(pins)
    request = request_pins(pins["request"])
    result = call(mesh, "POST", path + "/verify", query, request, "protected-completion-read-refused")
    return receipt(result, pins, request)


def require_gate_end(native):
    gate = native["gate"]
    if (native["phase"] != "end-done" or not native["released"] or gate.get("RELEASE_CONFIRMED") != "1"
            or gate.get("RES_BACKEND") != "server" or not native_consumed(native)):
        raise Refused("protected-completion-gate-end-unverified")


def ship_publication(row, native, released):
    require_gate_end(native)
    gate = native["gate"]
    subject = {field: value for field, value in row["unit"]["subject"].items() if field != "repository"}
    request = dict(task_id=row["source"]["id"], request_id=row["id"],
                   permit_request_id=native["lease_id"], subject=subject,
                   criteria_sha256=digest(row["unit"]["criteria"]),
                   reviewer_id=row["assignment"]["agent_id"], native_session_id=row["session_id"])
    validate_attempt(request)
    binding, resource = server_binding(gate)
    return dict(workspace_id=row["source"]["workspace_id"], binding_id=binding,
                resource_owner_workspace_id=resource, reservation_id=gate["RES_ID"],
                request=dict(request, release_id=uuid(released["release_receipt"]["release_id"]),
                             body=result_body(row)))


def publish_ship(mesh, publication):
    path, query = scope(publication, endpoint="ops-prechange-ship")
    try:
        status, result = mesh.request("POST", path, publication["request"], query=query, max_bytes=LIMIT,
                                      expected_status=(200, 201), retry=False, strict_json=True,
                                      return_status=True)
    except MeshError as exc:
        if exc.status == 409:
            details = exc.body.get("details") if isinstance(exc.body, dict) else None
            reason = details if isinstance(details, str) and details in SHIP_CONFLICTS else "protected-ship-conflict"
            raise ShipConflict(reason) from None
        raise Refused("protected-ship-publication-refused") from None
    if (not isinstance(result, dict) or result.keys() != {"schema", "reservation_id", "ship_comment_id", "replayed"}
            or result["schema"] != SHIP_SCHEMA or result["reservation_id"] != publication["reservation_id"]
            or result["replayed"] is not (status == 200)):
        raise Refused("protected-ship-receipt-mismatch")
    comment_id = uuid(result["ship_comment_id"])
    if comment_id == "00000000-0000-0000-0000-000000000000":
        raise Refused("protected-ship-receipt-mismatch")
    return comment_id


def record(mesh, publication, released, comment_id):
    path, query = scope(publication)
    ship_request = publication["request"]
    body = {field: ship_request[field] for field in sorted(ATTEMPT_FIELDS)}
    body.update(ship_comment_id=uuid(comment_id), gate_end_succeeded=True, release_id=ship_request["release_id"],
                ship_body_sha256=sha256(ship_request["body"].encode("utf-8")).hexdigest())
    result = call(mesh, "PUT", path, query, body, "protected-completion-write-refused")
    expected = dict(body, checkout_generation=released["checkout_generation"],
                    consume_receipt_id=uuid(released["consume_receipt"]["receipt_id"]))
    return receipt(result, publication, expected)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def open_https_artifact(url, *, timeout):
    destination = urlsplit(url)
    if (destination.scheme != "https" or not destination.hostname or destination.username is not None
            or destination.fragment or any(ord(char) < 33 or ord(char) > 126 for char in url)):
        raise Refused("evidence-unavailable")
    return build_opener(ProxyHandler({}), NoRedirect()).open(url, timeout=timeout)


def https_client(url, key):
    if any(ord(char) < 33 or ord(char) > 126 for char in url) or "?" in url or "#" in url:
        raise Refused("protected-completion-https-origin-required")
    destination = urlsplit(url)
    if (destination.scheme != "https" or not destination.hostname or destination.username is not None
            or destination.password is not None or destination.query or destination.fragment
            or destination.path not in ("", "/")):
        raise Refused("protected-completion-https-origin-required")
    opener = build_opener(ProxyHandler({}), NoRedirect())
    return MeshClient(url, key, opener=opener.open, strict_json=True)


def credential_client(url, path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_nlink != 1 or not 0 < info.st_size <= 4096):
            raise Refused("protected-completion-invalid-key")
        if sys.platform == "darwin":
            lane_writer_lock.require_no_acl(stream.fileno())
        key = stream.read(4097).decode("ascii").strip()
    if not key or len(key) > 4096 or not key.isascii() or not all(33 <= ord(c) <= 126 for c in key):
        raise Refused("protected-completion-invalid-key")
    return https_client(url, key)


def unique_pairs(items):
    mapping = dict(items)
    if len(mapping) != len(items):
        raise Refused("protected-completion-duplicate-field")
    return mapping


def command(argv):
    parser = argparse.ArgumentParser(prog="mesh-runner ops-prechange verify-completion")
    parser.add_argument("--mesh-url", required=True, help="trusted Mesh HTTPS origin")
    parser.add_argument("--read-key-file", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        raw = sys.stdin.buffer.read(LIMIT + 1)
        if len(raw) > LIMIT:
            raise Refused("protected-completion-pins-too-large")
        pins = json.loads(raw, object_pairs_hook=unique_pairs)
        print(canonical(verify(credential_client(args.mesh_url, args.read_key_file), pins)))
        return 0
    except (ValueError, OSError, TypeError, RecursionError, lane_writer_lock.Refused) as exc:
        reason = str(exc) if isinstance(exc, Refused) else "protected-completion-read-refused"
        print(canonical({"status": "refused", "reason": reason}))
        return 3
