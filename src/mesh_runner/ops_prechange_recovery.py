"""Verify a one-use FINAL recovery before the ordinary ledger insert."""

from contextlib import ExitStack
from datetime import datetime
import hashlib
from http.client import HTTPException
import json
from urllib.parse import quote

from .adapters.base import group_alive
from .mesh import MeshError
from .ops_prechange import (
    HEX40, HEX64, MAX_EVIDENCE_BYTES, Refused, artifact_evidence, canonical, client,
    digest, mesh_final_review, native_consumed, native_generation, observe, project_leads,
    review_subject, server_binding, unwrap, uuid,
)


def shaped(value, *keys):
    if not isinstance(value, dict) or value.keys() != set(keys):
        raise Refused("final-recovery-invalid-payload")
    return value


def sha(value, pattern=HEX64):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise Refused("final-recovery-invalid-payload")
    return value


def timestamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise Refused("final-recovery-invalid-time")
    return stamp


def comments(mesh, task_id):
    return [row for row in mesh.comments_all(task_id, page_size=20, max_bytes=4 * MAX_EVIDENCE_BYTES)
            if row.get("task_id") == task_id]


def immutable(comment):
    uuid(comment["id"])
    uuid(comment["author_id"])
    if comment["author_type"] != "agent" or comment["updated_at"] != comment["created_at"]:
        raise Refused("final-recovery-edited-proof")
    return timestamp(comment["created_at"])


def decision(cfg, mesh, source, answer_id):
    rows = comments(mesh, source["id"])
    answer, = [row for row in rows if row["id"] == answer_id]
    request_id = uuid(answer["metadata"]["answers"])
    question, = [row for row in rows if (row.get("metadata") or {}).get("command") == "ask_agent"
                 and row["metadata"].get("decision_request_id") == request_id]
    asked, answered = immutable(question), immutable(answer)
    roster, leads = project_leads(cfg, mesh, source["workspace_id"])
    lead = answer["author_id"]
    owner = source["assignee_id"]
    source_lead = leads.get(source["project_id"])
    # The recovery question must come from the owner. If the owner is also
    # the source lead, the ordinary FINAL contract allows another configured lead.
    eligible_lead = lead == source_lead or (owner == source_lead and lead in leads.values())
    header, _, body = answer["body"].partition("\n\n")
    approval = "\n".join(line for line in body.splitlines() if not line.startswith(">")).strip()
    prefix = "Approve ops-prechange FINAL recovery "
    if (header != f"💬 **Answer to question** `{request_id}`" or not approval.startswith(prefix)
            or answer["metadata"]["command"] != "answer_decision" or answered <= asked
            or not eligible_lead or lead == owner or roster[lead] != answer["author_name"]
            or question["author_id"] != owner):
        raise Refused("final-recovery-decision-unverified")
    raw = approval.removeprefix(prefix)
    binding = shaped(json.loads(raw), "version", "task_id", "owner_id", "original_request_id",
                     "retry_request_id", "original_reservation_id", "retry_reservation_id",
                     "subject_sha256", "final_criteria_sha256", "preliminary_request_id",
                     "preliminary_ship_comment_id", "original_final_decision_comment_id",
                     "pins", "gate", "canary")
    if (type(binding["version"]) is not int or binding["version"] != 1 or canonical(binding) != raw
            or question["body"] != (f"❔ **Question to {roster[lead]}** · request `{request_id}`\n\n"
                                    f"Recover ops-prechange FINAL {raw}")):
        raise Refused("final-recovery-decision-unverified")
    proof = dict(decision_comment_id=answer_id, decision_request_id=request_id, decision_author_id=lead,
                 question_comment_id=question["id"], binding=binding)
    for key, row in (("question_sha256", question), ("decision_sha256", answer)):
        proof[key] = hashlib.sha256(row["body"].encode()).hexdigest()
    return proof, asked, roster


def request_unit(unit):
    return {key: value for key, value in unit.items() if key not in {"final_review", "final_recovery"}}


def same_input(left, right):
    return (review_subject(left) == review_subject(right)
            and {k: v for k, v in left.items() if k != "subject"}
            == {k: v for k, v in right.items() if k != "subject"})


def stopped_server(ledger, row):
    native = ledger.native(row["id"])
    gate = native["gate"]
    if (native["phase"] != "end-done" or not native["released"] or gate.get("RELEASE_CONFIRMED") != "1"
            or gate.get("RES_BACKEND") != "server" or not native_consumed(native)
            or gate.get("RES_PROFILE") != row["assignment"]["profile_id"] or not gate.get("RES_ID")
            or (native["pid"] is not None and group_alive(native["pid"]))):
        raise Refused("final-recovery-unsettled-native-request")
    return native


def released_reservation(cfg, row, native, reservation_id):
    """Read the exact server reservation using its configured binding identity."""
    baseline, assignment = row["source"], row["assignment"]
    reviewer, = [agent for agent in cfg.agents if agent.name == assignment["lane"]]
    mesh = client(cfg, reviewer, protected=row["unit"].get("protected_completion") is True)
    me = unwrap(mesh.me(), "agent")
    binding, resource = server_binding(native["gate"])
    if me.get("id") != assignment["agent_id"] or me.get("workspace_id") != baseline["workspace_id"]:
        raise Refused("final-recovery-reservation-identity-changed")
    prefix = f"/workspaces/{baseline['workspace_id']}/runtime/bindings/{quote(binding, safe='')}"
    result = mesh.request("GET", f"{prefix}/reservations/{uuid(reservation_id)}",
                          query={"resource_owner_workspace_id": resource}, max_bytes=16 * 1024)
    expected = dict(reservation_id=reservation_id, state="released", binding_ref=binding,
                    workspace_id=baseline["workspace_id"], resource_owner_workspace_id=resource,
                    agent_id=assignment["agent_id"], task_id=baseline["id"],
                    ops_prechange_owner_id=baseline["assignee_id"], profile_id=assignment["profile_id"],
                    checkout_request_id=native["lease_id"], checkout_generation=int(native_generation(native)))
    if (type(result["checkout_generation"]) is not int or type(result["fence"]) is not int
            or result["fence"] < 1 or any(result.get(key) != value for key, value in expected.items())):
        raise Refused("final-recovery-release-unverified")
    uuid(result["consume_receipt"]["receipt_id"])
    uuid(result["release_receipt"]["release_id"])
    return result


def historical(ledger, unit, binding):
    original = ledger.get(sha(binding["original_request_id"]))
    retry = ledger.get(sha(binding["retry_request_id"]))
    initial = original["unit"]
    final = initial.get("final_review")
    ordinary = {k: v for k, v in retry["unit"].items() if k not in {"retry_of", "interrupted_native"}}
    if (not final or "final_recovery" in initial or "retry_of" in initial or original["unit"] != ordinary
            or retry["unit"].get("retry_of") != original["id"]
            or original["created"] >= retry["created"] or not same_input(request_unit(initial), unit)):
        raise Refused("final-recovery-lineage-mismatch")
    commit, base, diff, files = review_subject(initial)
    expected = dict(task_id=unit["source"]["id"], owner_id=unit["source"]["assignee_id"],
                    subject_sha256=digest(review_subject(unit)), final_criteria_sha256=digest(unit["criteria"]),
                    preliminary_request_id=final["preliminary_request_id"],
                    preliminary_ship_comment_id=final["ship_comment_id"],
                    original_final_decision_comment_id=final["decision_comment_id"],
                    pins=dict(commit=commit, base_commit=base, diff_sha256=diff, files=files))
    if any(binding[key] != value for key, value in expected.items()):
        raise Refused("final-recovery-pins-mismatch")
    if any(row["state"] != "refused" or any(row[key] is not None for key in ("session_id", "verdict", "comment_id"))
           for row in (original, retry)):
        raise Refused("final-recovery-history-not-refused")
    return original, retry, final


def gate_ship(mesh, source, gate, roster):
    shaped(gate, "task_id", "commit", "sha256", "ship_comment_id")
    task_id, ship_id = uuid(gate["task_id"]), uuid(gate["ship_comment_id"])
    commit, gate_sha = sha(gate["commit"], HEX40), sha(gate["sha256"])
    task = unwrap(mesh.task(task_id), "task")
    project_id = uuid(task["project_id"])
    project = unwrap(mesh.request("GET", f"/projects/{project_id}"), "project")
    ship, = [row for row in comments(mesh, task_id) if row["id"] == ship_id]
    shipped_at = immutable(ship)
    owner = uuid(task["assignee_id"])
    marker = f"Verify: SHIP @{commit}\n\nQualify ops-prechange Gate SHA256 {gate_sha}"
    if (task["id"] != task_id or task_id == source["id"] or task["assignee_type"] != "agent"
            or project["id"] != project_id or project["workspace_id"] != source["workspace_id"]
            or task.get("workspace_id", source["workspace_id"]) != source["workspace_id"]
            or ship["author_id"] in {owner, task.get("created_by")}
            or roster[ship["author_id"]] != ship["author_name"]
            or not (ship["body"] == marker or ship["body"].startswith(marker + "\n\n"))):
        raise Refused("final-recovery-gate-ship-unverified")
    return owner, shipped_at


def canary_receipt(cfg, mesh, ledger, source, gate, canary, owner, shipped_at, asked, historical_ids):
    shaped(canary, "artifact_id", "sha256")
    artifact_id = uuid(canary["artifact_id"])
    path = f"/artifacts/{artifact_id}"
    artifact = unwrap(mesh.request("GET", path, max_bytes=16 * 1024), "artifact")
    if (artifact["id"] != artifact_id or artifact["task_id"] != gate["task_id"]
            or artifact["uploaded_by"] != owner or artifact["uploaded_by_type"] != "agent"
            or artifact["mime_type"] != "application/json"):
        raise Refused("final-recovery-canary-source-unverified")
    data, _ = artifact_evidence(mesh, path, artifact, sha(canary["sha256"]), 32 * 1024, False)
    receipt = shaped(json.loads(data), "version", "gate_commit", "gate_sha256", "task_id",
                     "request_id", "reservation_id", "consume", "renewals", "final_get")
    if data not in (canonical(receipt).encode(), (canonical(receipt) + "\n").encode()):
        raise Refused("final-recovery-invalid-payload")
    row = ledger.get(sha(receipt["request_id"]))
    native = stopped_server(ledger, row)
    reservation_id = uuid(receipt["reservation_id"])
    if (type(receipt["version"]) is not int or receipt["version"] != 1
            or receipt["gate_commit"] != gate["commit"] or receipt["gate_sha256"] != gate["sha256"]
            or native["gate_sha256"] != gate["sha256"] or row["state"] != "completed"
            or not row["session_id"] or not row["verdict"] or not row["comment_id"]
            or row["source"]["id"] != uuid(receipt["task_id"])
            or row["source"]["id"] in {source["id"], gate["task_id"]}
            or row["source"]["workspace_id"] != source["workspace_id"] or reservation_id in historical_ids
            or row["created"] <= shipped_at.timestamp()):
        raise Refused("final-recovery-canary-binding-mismatch")
    renewals = receipt["renewals"]
    if (native["gate"].get("RES_OPS_PRECHANGE_RENEWED") != "1"
            or not isinstance(renewals, list) or not renewals):
        raise Refused("final-recovery-canary-renewal-unverified")
    observed, expiry = shipped_at, shipped_at
    for event in [receipt["consume"], *renewals]:
        next_time, next_expiry = canary_event(event, "consumed")
        if (next_time <= observed or next_time.timestamp() < row["created"]
                or next_expiry <= max(next_time, expiry)):
            raise Refused("final-recovery-canary-renewal-unverified")
        observed, expiry = next_time, next_expiry
    final_at, final_expiry = canary_event(receipt["final_get"], "released")
    if not (observed < final_at <= timestamp(artifact["created_at"]) <= asked and final_expiry == expiry):
        raise Refused("final-recovery-canary-release-unverified")
    result = released_reservation(cfg, row, native, reservation_id)
    if timestamp(result["expires_at"]) != expiry:
        raise Refused("final-recovery-canary-release-unverified")


def canary_event(event, state):
    shaped(event, "http_status", "state", "observed_at", "expires_at")
    if type(event["http_status"]) is not int or event["http_status"] != 200 or event["state"] != state:
        raise Refused("final-recovery-canary-event-unverified")
    return timestamp(event["observed_at"]), timestamp(event["expires_at"])


def verify(cfg, mesh, ledger, unit, assignment, answer_id):
    """Called under the ledger writer lock before a recovery can consume its decision."""
    from .ops_prechange_gate import configured_gate

    try:
        source = unit["source"]
        proof, asked, roster = decision(cfg, mesh, source, answer_id)
        binding = proof["binding"]
        original, retry, final = historical(ledger, unit, binding)
        ledger.check_recovery_use(proof)
        if (asked.timestamp() <= retry["created"]
                or assignment["agent_id"] in {source["assignee_id"], proof["decision_author_id"],
                                               final["decision_author_id"]}):
            raise Refused("final-recovery-decision-unverified")
        preliminary = ledger.get(final["preliminary_request_id"])
        ledger.verify_final_preliminary(unit, preliminary)
        if mesh_final_review(cfg, mesh, unit, final["decision_comment_id"], preliminary) != final:
            raise Refused("final-review-proof-changed")
        reviewer, = [agent for agent in cfg.agents if agent.name == assignment["lane"]]
        gate = binding["gate"]
        owner, shipped_at = gate_ship(mesh, source, gate, roster)
        if configured_gate(reviewer)[2] != gate["sha256"]:
            raise Refused("final-recovery-gate-changed")
        reservations = binding["original_reservation_id"], binding["retry_reservation_id"]
        if reservations[0] == reservations[1]:
            raise Refused("final-recovery-release-unverified")
        with ExitStack() as locks:
            for row in (original, retry):
                locks.enter_context(ledger.worker_lock(row["id"]))
            natives = [stopped_server(ledger, row) for row in (original, retry)]
            if any(native["gate_sha256"] == gate["sha256"] for native in natives):
                raise Refused("final-recovery-gate-not-new")
            interrupted = retry["unit"]["interrupted_native"]
            if any(interrupted.get(k) != v for k, v in
                   dict(classification="codex-startup-only-v1", pid=natives[0]["pid"],
                        runtime_sha256=digest(natives[0]["runtime"])).items()):
                raise Refused("final-recovery-lineage-mismatch")
            for row, native, reservation_id in zip((original, retry), natives, reservations):
                released_reservation(cfg, row, native, reservation_id)
            canary_receipt(cfg, mesh, ledger, source, gate, binding["canary"], owner, shipped_at, asked, reservations)
        if configured_gate(reviewer)[2] != gate["sha256"]:
            raise Refused("final-recovery-gate-changed")
        if observe(mesh, mesh.task(source["id"]), source["workspace_id"]) != source:
            raise Refused("source-changed")
        return dict(unit, final_review=final, final_recovery=proof)
    except Refused:
        raise
    except (MeshError, HTTPException, OSError, KeyError, TypeError, ValueError, AttributeError):
        raise Refused("final-recovery-proof-unavailable") from None
