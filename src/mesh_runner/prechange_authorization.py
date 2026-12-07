"""Scope checks for an operator-authorized family exception in a trusted route.

This is not an approval issuer. The router must authenticate and admit the
decision and prior technical review using its private policy before persisting
this object. The execution commitment includes the entire authorization; the
exception never supplies or replaces a native execution receipt.
"""
from __future__ import annotations

import datetime as dt
import re

_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_SHA = re.compile(r"[0-9a-f]{64}")


def contract_scope(contract):
    # author_lane is added locally after authenticating the author's Result.
    return {k: v for k, v in contract.items() if k != "author_lane"}


def scope_matches(authorization, contract):
    approved = authorization.get("contract")
    if not isinstance(approved, dict) or not isinstance(contract, dict):
        return False
    current = contract_scope(contract)
    if approved == current:
        return True
    # A reviewed policy may explicitly retain approval across author journal
    # refreshes of these same bytes. The current revision remains in the native
    # execution digest and must pass the ordinary live provenance checks.
    if authorization.get("allow_provenance_refresh") is not True:
        return False
    if any(not _SHA.fullmatch(str(c.get("provenance_revision") or "")) for c in (approved, current)):
        return False
    return ({k: v for k, v in approved.items() if k != "provenance_revision"}
            == {k: v for k, v in current.items() if k != "provenance_revision"})


def proof_time(proof):
    try:
        value = dt.datetime.fromisoformat(proof["created_at"].replace("Z", "+00:00"))
        return value.timestamp() if value.tzinfo is not None else None
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return None


def valid(authorization, contract, author_id, reviewer_id, family):
    """Validate exact scope and separate actors, never infer authority from prose."""
    if (not isinstance(authorization, dict) or type(authorization.get("version")) is not int
            or authorization["version"] != 1
            or not scope_matches(authorization, contract)
            or not _UUID.fullmatch(str(author_id or ""))
            or not _UUID.fullmatch(str(reviewer_id or ""))
            or author_id == reviewer_id
            or authorization.get("author_id") != author_id
            or authorization.get("reviewer_id") != reviewer_id
            or authorization.get("family") != family):
        return False
    decision = authorization.get("decision")
    review = authorization.get("technical_review")
    result = authorization.get("author_result")
    ids = set()
    for proof in (decision, review, result):
        if (not isinstance(proof, dict)
                or not _UUID.fullmatch(str(proof.get("comment_id") or ""))
                or not _UUID.fullmatch(str(proof.get("author_id") or ""))
                or proof.get("author_type") != "agent"
                or proof.get("task_id") != contract.get("source_task_id")
                or not _SHA.fullmatch(str(proof.get("body_sha256") or ""))
                or proof_time(proof) is None):
            return False
        ids.add(proof["comment_id"])
    return (len(ids) == 3 and decision["author_id"] not in (author_id, reviewer_id)
            and review["author_id"] == reviewer_id and result["author_id"] == author_id
            and proof_time(decision) <= proof_time(review))
