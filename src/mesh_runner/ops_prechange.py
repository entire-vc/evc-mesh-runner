"""Immutable, owner-preserving pre-change requests for an active operations card.

This ledger is independent of the scheduler registry. It never moves, assigns,
checks out or finishes a product card. A request is not an approval.
"""
from __future__ import annotations

import argparse
import fcntl
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from functools import partial
import hashlib
from http.client import HTTPException
import json
import os
from pathlib import Path, PurePosixPath
import re
import selectors
import sqlite3
import stat
import subprocess
import sys
import time
from urllib.parse import quote, urlsplit
from uuid import UUID, uuid4

from . import coalesced_http, op_pause, reviewer_merge
from .mesh import MeshClient, MeshError

MODE = "ops-prechange"
MAX_FILE_BYTES = 512 * 1024
MAX_SUBJECT_BYTES = 576 * 1024
MAX_EXPLICIT_BASE_SUBJECT_BYTES = 1152 * 1024
MAX_EVIDENCE_BYTES = 256 * 1024
MAX_DIGEST_BYTES = 16 * 1024 * 1024
MAX_EVIDENCE_REFS = 16
HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
BINDING_REF = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}")
CODEX_TURN_INPUT_LIMIT = 1_048_576
CODEX_THREAD_ID = rb'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'
CODEX_THREAD_STARTED = rb'\{"type":"thread\.started","thread_id":"' + CODEX_THREAD_ID + rb'"\}\n'
SPLIT_THREAD_STARTED = rb'\{"thread_id":"' + CODEX_THREAD_ID + rb'","type":"thread\.started"\}\n'
CODEX_INPUT_LIMIT_ERROR = re.compile(
    rb'Error: turn/start: turn/start failed: Input exceeds the maximum length of (\d+) characters\. '
    rb'\(code -32602\), data: \{"input_error_code":"input_too_large","max_chars":(\d+),'
    rb'"actual_chars":(\d+)\}\n')
LAUNCHED_RETRY_KEYS = ("config_refusal", "interrupted_native", "input_limit")


class Refused(ValueError):
    """A stable, value-free refusal, safe for the operator receipt."""


def reserve_refusal_settled(native):
    return (native["phase"] == "reserve-refused" and not native["released"]
            and native["pid"] is None and native["runtime"] is None
            and set(native["gate"]) == {"RESERVE_REFUSAL_PROOF"}
            and isinstance(native["gate"]["RESERVE_REFUSAL_PROOF"], str)
            and HEX64.fullmatch(native["gate"]["RESERVE_REFUSAL_PROOF"]) is not None)


def native_generation(native):
    if native["gate"].get("RES_BACKEND") == "server":
        return native["gate"].get("OPS_PRECHANGE_GENERATION", "")
    return native["lease_id"]


def native_consumed(native):
    gate = native["gate"]
    generation = native_generation(native)
    return (bool(generation) and gate.get("RES_CONSUMED") == "1"
            and gate.get("RES_GENERATION") == generation
            and (gate.get("RES_BACKEND", "local") == "local"
                 or (gate.get("RES_BACKEND") == "server" and gate.get("RES_ADMITTED") == "1")))


def server_binding(gate):
    ref = gate.get("RES_OPS_PRECHANGE_BINDING", "")
    workspace_id = gate.get("RES_OPS_PRECHANGE_RESOURCE_WORKSPACE")
    if not BINDING_REF.fullmatch(ref):
        raise Refused("native-server-binding-missing")
    return ref, uuid(workspace_id)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def uuid(value):
    try:
        if isinstance(value, str) and str(UUID(value)) == value:
            return value
    except (ValueError, AttributeError):
        pass
    raise Refused("invalid-identity")


def unwrap(value, key):
    if not isinstance(value, dict):
        raise Refused("invalid-api-observation")
    return value.get(key, value)


def actor(mesh):
    me = unwrap(mesh.me(), "agent")
    for key in ("id", "workspace_id"):
        uuid(me.get(key))
    if (me.get("computed_status") == "paused"
            or (me.get("capabilities") or {}).get("fleet_paused") is True):
        raise Refused("actor-paused")
    return me


def source(task, statuses):
    """Bind only meaningful source facts; comments and checkout renewals may advance."""
    task = unwrap(task, "task")
    if isinstance(statuses, dict):
        statuses = statuses.get("statuses", statuses.get("items", []))
    stage = [s for s in statuses if s.get("id") == task.get("status_id")]
    labels = task.get("labels") or []
    labels = {v.get("name") if isinstance(v, dict) else v for v in labels}
    if not all(isinstance(label, str) for label in labels):
        raise Refused("source-invalid-labels")
    if "hold" in labels:
        raise Refused("source-held")
    if (len(stage) != 1 or stage[0].get("category") not in {"todo", "in_progress"}
            or task.get("assignee_type") != "agent" or "kind:ops" not in labels
            or task.get("completed_at") or task.get("completion_signal")):
        raise Refused("source-not-active-ops")
    result = {k: uuid(task.get(k)) for k in ("id", "workspace_id", "project_id", "assignee_id", "status_id")}
    context = {k: task.get(k) for k in ("title", "description", "acceptance_criteria", "created_by",
                                       "created_by_type", "delegation_level", "input_revision")}
    context["labels"] = sorted(labels)
    result["context_sha256"] = digest(context)
    return result


def observe(mesh, task, workspace_id):
    task = unwrap(task, "task")
    project = unwrap(mesh.request("GET", f"/projects/{uuid(task.get('project_id'))}"), "project")
    if (project.get("workspace_id") != workspace_id
            or task.get("workspace_id", workspace_id) != workspace_id):
        raise Refused("source-workspace-mismatch")
    return source(dict(task, workspace_id=workspace_id), mesh.statuses(task["project_id"]))


def same_source(expected, task, statuses):
    if source(task, statuses) != expected:
        raise Refused("source-changed")


def _git(repo, *args, limit=MAX_FILE_BYTES, immutable=False, overflow="git-input-unavailable",
         protected=False):
    command = ["git", "--literal-pathspecs", "-C", str(repo)]
    env = None
    if immutable:
        command.extend(("--no-replace-objects", "-c", "core.quotePath=true", "-c", "diff.suppressBlankEmpty=false"))
        env = dict(os.environ, LC_ALL="C")
    if protected:
        command[0] = "/usr/bin/git"
        env = {"LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
               "GIT_NO_LAZY_FETCH": "1", "GIT_NO_REPLACE_OBJECTS": "1"}
    deadline = time.monotonic() + 30
    with subprocess.Popen([*command, *args], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, env=env) as proc:
        try:
            data = bytearray()
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise subprocess.TimeoutExpired("git", 30)
                    chunk = os.read(proc.stdout.fileno(), min(65536, limit + 1 - len(data)))
                    if not chunk:
                        break
                    data.extend(chunk)
                    if len(data) > limit:
                        raise Refused(overflow)
            if proc.wait(timeout=max(0, deadline - time.monotonic())):
                raise Refused("git-input-unavailable")
            return bytes(data)
        finally:
            if proc.poll() is None:
                proc.kill()


def subject(repo, commit, files, *, base_commit=None, protected=False):
    """Pin immutable objects AND the relevant current bytes; unrelated commits are allowed."""
    if not isinstance(repo, (str, Path)) or not isinstance(commit, str):
        raise Refused("invalid-repository-or-commit")
    repo = Path(repo)
    if not repo.is_absolute() or str(repo.resolve(strict=True)) != str(repo) or not HEX40.fullmatch(commit):
        raise Refused("invalid-repository-or-commit")
    git = partial(_git, repo, immutable=base_commit is not None, protected=protected)
    if git("rev-parse", "--show-toplevel").decode().strip() != str(repo):
        raise Refused("repository-root-required")
    if git("cat-file", "-t", commit).strip() != b"commit":
        raise Refused("commit-required")
    git("merge-base", "--is-ancestor", commit, "HEAD")
    if base_commit is not None:
        if not isinstance(base_commit, str) or not HEX40.fullmatch(base_commit) or base_commit == commit:
            raise Refused("invalid-base-commit")
        try:
            if git("cat-file", "-t", base_commit).strip() != b"commit":
                raise Refused("invalid-base-commit")
            git("merge-base", "--is-ancestor", base_commit, commit)
        except Refused:
            raise Refused("base-ancestor-commit-required") from None
    if not isinstance(files, dict) or not 1 <= len(files) <= 16:
        raise Refused("invalid-file-pins")
    subject_limit = MAX_SUBJECT_BYTES if base_commit is None else MAX_EXPLICIT_BASE_SUBJECT_BYTES
    contents, pins = {}, {}
    source_bytes = 0
    for name, sha in sorted(files.items()):
        if not isinstance(name, str):
            raise Refused("invalid-file-pin")
        path = PurePosixPath(name)
        if (not name or path.is_absolute() or str(path) != name or ".." in path.parts
                or path == PurePosixPath(".") or any(ord(c) < 32 for c in name)
                or not isinstance(sha, str) or not HEX64.fullmatch(sha)):
            raise Refused("invalid-file-pin")
        # A symlink, including an ancestor symlink, is never a review input.
        current = repo / name
        if current.resolve(strict=True) != current or not current.is_file():
            raise Refused("unsafe-subject-file")
        tree = git("ls-tree", commit, "--", name).split(b" ", 1)[0]
        if tree not in (b"100644", b"100755"):
            raise Refused("regular-git-file-required")
        blob = git("show", f"{commit}:{name}")
        source_bytes += len(blob)
        if source_bytes > subject_limit:
            raise Refused("subject-too-large")
        head = git("show", f"HEAD:{name}")
        indexed = git("show", f":{name}")
        if (current.stat().st_size > MAX_FILE_BYTES or hashlib.sha256(blob).hexdigest() != sha
                or head != blob or indexed != blob or current.read_bytes() != blob):
            raise Refused("subject-stale-or-pin-mismatch")
        try:
            contents[name] = blob.decode("utf-8")
        except UnicodeDecodeError:
            raise Refused("text-subject-required") from None
        pins[name] = sha
    subject_pins = {"repository": str(repo), "commit": commit, "files": pins}
    diff_limit = subject_limit - source_bytes
    if base_commit is None:
        diff = git("show", "--format=fuller", "--no-ext-diff", "--no-textconv", commit, "--", *pins,
                   limit=diff_limit, overflow="subject-too-large")
    else:
        diff = git("diff", "--no-ext-diff", "--no-textconv", "--no-color", "--no-renames", "--no-relative",
                   "--full-index", "--binary", "--diff-algorithm=myers", "--indent-heuristic", "--unified=3",
                   "--inter-hunk-context=0", "--src-prefix=a/", "--dst-prefix=b/", "--submodule=short",
                   "--ignore-submodules=none", "-O/dev/null", base_commit, commit, "--", *pins,
                   limit=diff_limit, overflow="subject-too-large")
        subject_pins["base_commit"] = base_commit
    subject_pins["diff_sha256"] = hashlib.sha256(diff).hexdigest()
    return subject_pins, contents, diff.decode("utf-8")


def evidence_refs(values, digests=()):
    if (not isinstance(values, (list, tuple)) or not isinstance(digests, (list, tuple))
            or len(values) + len(digests) > MAX_EVIDENCE_REFS):
        raise Refused("invalid-evidence-reference")
    refs = {}
    for value, digest_only in [(v, False) for v in values] + [(v, True) for v in digests]:
        if not isinstance(value, str) or len(value) > 110:
            raise Refused("invalid-evidence-reference")
        kind, _, value = value.partition(":")
        task_id = None
        try:
            if kind == "comment" and not digest_only:
                task, sep, object_id = value.partition(":")
                task_id = uuid(task) if sep else None
                object_id = object_id if sep else task
                checksum = ""
            elif kind == "artifact":
                object_id, sep, checksum = value.partition("=")
                if (sep or digest_only) and not HEX64.fullmatch(checksum):
                    raise Refused("invalid-evidence-reference")
            else:
                raise Refused("invalid-evidence-reference")
            key = (kind, uuid(object_id))
        except Refused:
            raise Refused("invalid-evidence-reference") from None
        if key in refs:
            raise Refused("duplicate-evidence-reference")
        refs[key] = task_id, checksum, digest_only
    return refs


def artifact_evidence(mesh, path, row, expected, remaining, digest_only, *, protected=False):
    size = row.get("size_bytes")
    if type(size) is not int or size < 1:
        raise Refused("evidence-integrity")
    if size > remaining:
        raise Refused("evidence-too-large")
    stored = row.get("checksum_sha256", "")
    if not stored and not expected:
        raise Refused("evidence-checksum-required")
    if stored and (not isinstance(stored, str) or not HEX64.fullmatch(stored)
                   or (expected and expected != stored)):
        raise Refused("evidence-integrity")
    response = mesh.request("GET", path + "/download", max_bytes=16 * 1024)
    url = response.get("url") if isinstance(response, dict) else None
    if not isinstance(url, str):
        raise Refused("evidence-unavailable")
    parsed = urlsplit(url)
    if parsed.scheme not in {"https", "http"} or not parsed.hostname or parsed.username is not None:
        raise Refused("evidence-unavailable")
    # Keep the Mesh authorization on the metadata and URL requests only.
    verified = hashlib.sha256()
    content = None if digest_only else bytearray()
    count = 0
    deadline = time.monotonic() + mesh.timeout
    if protected:
        from .ops_prechange_completion import open_https_artifact
        open_url = open_https_artifact
    else:
        open_url = coalesced_http.safe_urlopen
    with open_url(url, timeout=mesh.timeout) as response:
        while chunk := response.read1(min(64 * 1024, size + 1 - count)):
            count += len(chunk)
            if count > size:
                raise Refused("evidence-integrity")
            if time.monotonic() > deadline:
                raise Refused("evidence-unavailable")
            verified.update(chunk)
            if content is not None:
                content.extend(chunk)
    if count != size or verified.hexdigest() != (stored or expected):
        raise Refused("evidence-integrity")
    return content, verified.hexdigest()


def provenance(row, author_id, author_name):
    created_at = row.get("created_at")
    if (not isinstance(author_name, str) or not author_name.strip() or len(author_name) > 512
            or not isinstance(created_at, str) or len(created_at) > 64
            or not datetime.fromisoformat(created_at).tzinfo):
        raise Refused("evidence-provenance-unavailable")
    return {"task_id": uuid(row.get("task_id")), "author_id": uuid(author_id),
            "author_name": author_name, "created_at": created_at}


def mesh_evidence(mesh, baseline, refs, *, protected=False):
    workspace_id = baseline["workspace_id"]
    checked_tasks = {baseline["id"]}
    comments = {}
    team = None
    items = []
    remaining = MAX_EVIDENCE_BYTES

    def check_workspace(task_id):
        if task_id in checked_tasks:
            return
        task = unwrap(mesh.task(task_id), "task")
        project_id = uuid(task.get("project_id"))
        project = unwrap(mesh.request("GET", f"/projects/{project_id}"), "project")
        if task.get("id") != task_id or project.get("id") != project_id:
            raise Refused("evidence-integrity")
        if (project.get("workspace_id") != workspace_id
                or task.get("workspace_id", workspace_id) != workspace_id):
            raise Refused("evidence-workspace-mismatch")
        checked_tasks.add(task_id)

    try:
        for (kind, object_id), (task_id, expected, digest_only) in sorted(refs.items()):
            item = {"kind": kind, "id": object_id}
            if kind == "comment":
                task_id = task_id or baseline["id"]
                check_workspace(task_id)
                if task_id not in comments:
                    comments[task_id] = {row["id"]: row for row in mesh.comments_all(
                        task_id, page_size=20, max_bytes=4 * MAX_EVIDENCE_BYTES)
                        if isinstance(row, dict) and ("comment", row.get("id")) in refs}
                row = comments[task_id].get(object_id)
                if row is None:
                    raise Refused("evidence-unavailable")
                if row.get("task_id") != task_id:
                    raise Refused("evidence-task-mismatch")
                item.update(provenance(row, row.get("author_id"), row.get("author_name")))
                if not isinstance(row.get("body"), str):
                    raise Refused("evidence-integrity")
                data = row["body"].encode("utf-8")
                item["sha256"] = hashlib.sha256(data).hexdigest()
            else:
                path = f"/artifacts/{object_id}"
                row = unwrap(mesh.request("GET", path, max_bytes=MAX_EVIDENCE_BYTES), "artifact")
                if not isinstance(row, dict) or row.get("id") != object_id:
                    raise Refused("evidence-unavailable")
                check_workspace(uuid(row.get("task_id")))
                author_id = uuid(row.get("uploaded_by"))
                author_name = row.get("uploaded_by_name")
                if not author_name:
                    if team is None:
                        directory = mesh.request("GET", f"/workspaces/{workspace_id}/team",
                                                 max_bytes=1024 * 1024)
                        team = {member["id"]: member["name"] for key in ("agents", "humans")
                                for member in directory[key]}
                    author_name = team.get(author_id)
                item.update(provenance(row, author_id, author_name))
                data, item["sha256"] = artifact_evidence(
                    mesh, path, row, expected, MAX_DIGEST_BYTES if digest_only else remaining, digest_only,
                    protected=protected)
            if digest_only:
                item.update(content_mode="digest-only", size_bytes=row["size_bytes"])
            else:
                remaining -= len(data)
                if remaining < 0:
                    raise Refused("evidence-too-large")
                if not data:
                    raise Refused("evidence-integrity")
                item["content"] = data.decode("utf-8")
            items.append(item)
    except Refused:
        raise
    except UnicodeError:
        raise Refused("evidence-invalid-utf8") from None
    except MeshError as exc:
        reason = "evidence-too-large" if exc.kind == "response_bound" else "evidence-unavailable"
        raise Refused(reason) from None
    except (OSError, HTTPException, ValueError, TypeError, KeyError, AttributeError):
        raise Refused("evidence-unavailable") from None
    return items


def review_subject(unit):
    pins = unit["subject"]
    return pins["commit"], pins.get("base_commit"), pins["diff_sha256"], pins["files"]


def changed_evidence(unit, previous):
    # Older receipts predate task provenance; infer it from their original scope.
    old = [dict({"task_id": previous["source"]["id"]}, **item) for item in previous["unit"].get("evidence", [])]
    return (unit.get("evidence_sha256") and unit["evidence_sha256"] != previous["unit"].get("evidence_sha256")
            and old != unit.get("evidence"))


def decision_ref(value, reason="invalid-blocked-retry-decision"):
    if not isinstance(value, str) or not value.startswith("comment:"):
        raise Refused(reason)
    try:
        return uuid(value.removeprefix("comment:"))
    except Refused:
        raise Refused(reason) from None


def project_leads(cfg, mesh, workspace_id):
    roster = {a["id"]: a["name"] for a in mesh.workspace_agents(workspace_id)}
    leads = {}
    for project, lead in cfg.project_leads.items():
        matches = [lead] if lead in roster else [key for key, name in roster.items()
                                                 if name.casefold() == lead.casefold()]
        if len(matches) == 1:
            leads[project] = matches[0]
    return roster, leads


def approved_retry(body, request_id, subject):
    header, _, text = body.partition("\n\n")
    if header != f"💬 **Answer to question** `{request_id}`":
        return False
    answer = "\n".join(line for line in text.splitlines() if not line.startswith(">")).strip()
    first = answer.split("\n", 1)[0]
    commit, base, diff_sha, _ = subject
    if not all(re.search(rf"(?<![0-9a-f]){pin}(?![0-9a-f])", answer)
               for pin in (commit, base, diff_sha) if pin is not None):
        return False
    if first == f"Approve ops-prechange BLOCKED retry @{commit}":
        return True
    # Accept a native decision issued before the CLI flag existed when its
    # author explicitly designates the answer for this exact retry.
    return (first.startswith("Утверждаю следующий штатный порядок для нативного PRE-CHANGE ")
            and commit in first
            and re.search(r"`--retry-blocked-decision(?: comment:COMMENT_UUID)?`", answer)
            and "Этот ответ служит `COMMENT_UUID`" in answer)


def mesh_blocked_decision(cfg, mesh, baseline, comment_id, previous):
    """Resolve the typed answer and the source lead's corresponding question."""
    try:
        task_id = baseline["id"]
        rows = [c for c in mesh.comments_all(task_id, page_size=20, max_bytes=4 * MAX_EVIDENCE_BYTES)
                if isinstance(c, dict) and c.get("task_id") == task_id]
        decision, = [c for c in rows if c.get("id") == comment_id]
        verdict, = [c for c in rows if c.get("id") == previous["comment_id"]]
        meta = decision.get("metadata") or {}
        request_id = uuid(meta.get("answers"))
        question, = [c for c in rows if (c.get("metadata") or {}).get("command") == "ask_agent"
                     and c["metadata"].get("decision_request_id") == request_id]
        body = decision["body"]
        author_id = uuid(decision.get("author_id"))
        observed = provenance(decision, author_id, decision.get("author_name"))
        verdict_at, asked_at, answered_at = (datetime.fromisoformat(c["created_at"])
                                             for c in (verdict, question, decision))
        if (meta.get("command") != "answer_decision" or decision.get("author_type") != "agent"
                or author_id == baseline["assignee_id"] or question.get("author_type") != "agent"
                or not isinstance(body, str) or not isinstance(question.get("body"), str)
                or not verdict_at < asked_at < answered_at
                or verdict.get("author_id") != previous["assignment"]["agent_id"]
                or verdict.get("body") != result_body(previous)
                or any(c.get("updated_at", c["created_at"]) != c["created_at"] for c in (decision, question))
                or previous["id"] not in question["body"]
                or not approved_retry(body, request_id, review_subject(previous["unit"]))):
            raise Refused("blocked-retry-decision-unverified")
        roster, leads = project_leads(cfg, mesh, baseline["workspace_id"])
        source_lead = leads.get(baseline["project_id"])
        expected_question = f"❔ **Question to {roster[author_id]}** · request `{request_id}`"
        # A lead can approve directly. For a cross-project decision the
        # authenticated source lead must have asked the other configured lead.
        if (not source_lead or decision["author_name"] != roster[author_id]
                or question["body"].split("\n", 1)[0] != expected_question
                or (author_id != source_lead and
                    (question.get("author_id") != source_lead or author_id not in leads.values()))):
            raise Refused("blocked-retry-decision-unverified")
    except (MeshError, KeyError, TypeError, ValueError, AttributeError):
        raise Refused("blocked-retry-decision-unverified") from None
    return dict(observed, id=comment_id, decision_request_id=request_id, question_id=uuid(question["id"]),
                previous_request_id=previous["id"], sha256=hashlib.sha256(body.encode("utf-8")).hexdigest())


def assignment_body(row):
    return "[runner] PRE-CHANGE assignment " + canonical({
        "request_id": row["id"], "reviewer": row["assignment"], "subject": row["unit"]["subject"],
        "criteria_sha256": digest(row["unit"]["criteria"]),
    })


def final_review_binding(unit, previous):
    return {
        "task_id": unit["source"]["id"],
        "preliminary_request_id": previous["id"],
        "preliminary_criteria_sha256": digest(previous["unit"]["criteria"]),
        "final_criteria_sha256": digest(unit["criteria"]),
        "subject_sha256": digest(review_subject(unit)),
    }


def mesh_final_review(cfg, mesh, unit, decision_id, previous):
    """Verify the original native assignment, SHIP and a scoped Mesh decision."""
    baseline = unit["source"]
    binding = final_review_binding(unit, previous)
    payload = canonical(binding)
    reviewer_id = previous["assignment"]["agent_id"]
    try:
        rows = [c for c in mesh.comments_all(baseline["id"], page_size=20, max_bytes=4 * MAX_EVIDENCE_BYTES)
                if isinstance(c, dict) and c.get("task_id") == baseline["id"]]
        expected_assignment = assignment_body(previous)
        assigned, = [c for c in rows if c.get("body") == expected_assignment and c.get("author_id") == reviewer_id]
        shipped, = [c for c in rows if c.get("id") == previous["comment_id"]]
        decision, = [c for c in rows if c.get("id") == decision_id]
        meta = decision["metadata"]
        request = uuid(meta.get("answers"))
        question, = [c for c in rows if (c.get("metadata") or {}).get("command") == "ask_agent"
                     and c["metadata"].get("decision_request_id") == request]
        stamps = []
        for comment in (assigned, shipped, question, decision):
            stamp = datetime.fromisoformat(comment["created_at"])
            if (not stamp.tzinfo or comment.get("updated_at") != comment["created_at"]
                    or comment.get("author_type") != "agent"):
                raise Refused("final-review-proof-unverified")
            stamps.append(stamp)
        roster, leads = project_leads(cfg, mesh, baseline["workspace_id"])
        lead_id = uuid(decision.get("author_id"))
        lead_name = roster[lead_id]
        source_lead = leads.get(baseline["project_id"])
        asker = question.get("author_id")
        if (not source_lead or lead_id in {baseline["assignee_id"], reviewer_id}
                or not ((asker == baseline["assignee_id"] and lead_id == source_lead)
                        or (asker == source_lead and lead_id in leads.values()))
                or decision.get("author_name") != lead_name
                or question["body"] != (f"❔ **Question to {lead_name}** · request `{request}`\n\n"
                                        f"Finalize ops-prechange {payload}")
                or meta.get("command") != "answer_decision"
                or assigned.get("metadata", {}).get("source") != "mesh-runner"
                or shipped.get("author_id") != reviewer_id
                or shipped["body"] != result_body(previous)
                or not stamps[0] < stamps[1] < stamps[2] < stamps[3]):
            raise Refused("final-review-proof-unverified")
        header, _, body = decision["body"].partition("\n\n")
        answer = "\n".join(line for line in body.splitlines() if not line.startswith(">")).strip()
        if (header != f"💬 **Answer to question** `{request}`"
                or answer != f"Approve ops-prechange FINAL {payload}"):
            raise Refused("final-review-proof-unverified")
        return dict(binding, assignment_comment_id=uuid(assigned["id"]), ship_comment_id=uuid(shipped["id"]),
                    question_comment_id=uuid(question["id"]), decision_comment_id=decision_id,
                    decision_request_id=request, decision_author_id=lead_id,
                    decision_sha256=hashlib.sha256(decision["body"].encode()).hexdigest())
    except (MeshError, KeyError, TypeError, ValueError, AttributeError):
        raise Refused("final-review-proof-unverified") from None


def selection(plan, author_id, reviewer, lane):
    """Accept only the configured selector's independent, available native identity."""
    if (not reviewer_merge.assignable(str(plan.get("reason", ""))) or plan.get("lane") != lane
            or reviewer.get("name") != lane or uuid(reviewer.get("id")) == author_id):
        raise Refused("independent-reviewer-required")
    runtime = plan.get("reviewer_runtime")
    if (not isinstance(runtime, dict) or runtime.get("family") not in {"claude", "codex"}
            or not isinstance(runtime.get("profile_id"), str) or not runtime["profile_id"]
            or not isinstance(plan.get("author_family"), str) or not plan["author_family"]):
        raise Refused("reviewer-runtime-unavailable")
    if plan["reason"] == "cross-family" and runtime["family"] == plan["author_family"]:
        raise Refused("reviewer-family-mismatch")
    return {"lane": lane, "agent_id": reviewer["id"], "family": runtime["family"],
            "profile_id": runtime["profile_id"], "author_family": plan["author_family"],
            "reason": plan["reason"]}


class Ledger:
    """SQLite transactions guard assignment, one launch intent, and one result."""

    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.parent.resolve() != self.path.parent.absolute():
            raise Refused("unsafe-ledger-path")
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077 or info.st_nlink != 1):
                raise Refused("unsafe-ledger-file")
        finally:
            os.close(fd)
        self.db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE IF NOT EXISTS requests (id TEXT PRIMARY KEY, source TEXT NOT NULL, "
                        "unit TEXT NOT NULL, assignment TEXT NOT NULL, state TEXT NOT NULL, "
                        "created REAL NOT NULL, session_id TEXT, verdict TEXT, comment_id TEXT, error TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS native_leases (request_id TEXT PRIMARY KEY, "
                        "lease_id TEXT NOT NULL UNIQUE, phase TEXT NOT NULL, gate TEXT NOT NULL, "
                        "gate_sha256 TEXT, pid INTEGER, runtime TEXT, released INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("""CREATE TABLE IF NOT EXISTS protected_ship_intents (
            request_id TEXT PRIMARY KEY, publication TEXT NOT NULL, rejected INTEGER NOT NULL DEFAULT 0
        )""")
        self.db.execute("CREATE TABLE IF NOT EXISTS protected_native_results "
                        "(request_id TEXT PRIMARY KEY, result_sha256 TEXT NOT NULL)")

    def close(self):
        self.db.close()

    @contextmanager
    def worker_lock(self, request_id):
        self.get(request_id)
        with self._lock(request_id):
            yield

    def lane_lock(self, lane):
        return self._lock("lane-" + digest(lane))

    def input_limit_retry_lock(self, request_id):
        self.get(request_id)
        return self._lock("input-limit-" + request_id, wait=True)

    @contextmanager
    def _lock(self, key, *, wait=False):
        path = self.path.parent / ("ops-prechange-" + key + ".lock")
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077 or info.st_nlink != 1):
                raise Refused("unsafe-worker-lock")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Refused("native-worker-active") from None
            yield
        finally:
            os.close(fd)

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def get(self, request_id):
        if not isinstance(request_id, str) or not HEX64.fullmatch(request_id):
            raise Refused("invalid-request-id")
        row = self.db.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
        if not row:
            raise Refused("request-not-found")
        result = dict(row)
        for key in ("source", "unit", "assignment"):
            result[key] = json.loads(result[key])
        if digest(result["unit"]) != request_id or result["unit"]["source"] != result["source"]:
            raise Refused("request-corrupt")
        return result

    def existing(self, unit):
        request_id = digest(unit)
        if self.db.execute("SELECT 1 FROM requests WHERE id=?", (request_id,)).fetchone():
            return self.get(request_id)
        return None

    def validate_retry(self, unit):
        if "retry_of" not in unit:
            return
        previous = self.get(unit["retry_of"])
        if "final_recovery" in previous["unit"]:
            raise Refused("final-recovery-cannot-retry")
        native = self.native(previous["id"])
        retry_keys = {"retry_of", *LAUNCHED_RETRY_KEYS}
        original = {k: v for k, v in previous["unit"].items() if k not in retry_keys}
        current = {k: v for k, v in unit.items() if k not in retry_keys}
        if "input_limit" in unit and original != current:
            raise Refused("retry-input-limit-pins-mismatch")
        if (original != current or previous["state"] != "refused"
                or any(previous[k] is not None for k in ("session_id", "verdict", "comment_id"))
                or not (reserve_refusal_settled(native) or (
                    native["phase"] == "end-done" and native["released"]
                    and native["gate"].get("RELEASE_CONFIRMED") == "1"))):
            raise Refused("retry-requires-released-unlaunched-request")
        evidence_keys = [key for key in LAUNCHED_RETRY_KEYS if key in unit]
        if len(evidence_keys) > 1:
            raise Refused("retry-only-one-recovery-kind")
        if "final_review" in unit and (evidence_keys != ["interrupted_native"]
                                       or "retry_of" in previous["unit"]
                                       or native["gate"].get("RES_BACKEND") != "server"):
            raise Refused("final-review-retry-requires-original-server-interruption")
        if evidence_keys:
            key = evidence_keys[0]
            if unit[key] != self.launched_refusal_evidence(previous, key):
                raise Refused(self.retry_evidence_error(key, "changed"))
        elif native["pid"] is not None or native["runtime"] is not None:
            raise Refused("retry-requires-released-unlaunched-request")

    @staticmethod
    def retry_evidence_error(key, reason):
        prefix = {"config_refusal": "retry-config-evidence", "interrupted_native": "retry-native-evidence",
                  "input_limit": "retry-input-limit-evidence"}[key]
        return f"{prefix}-{reason}"

    def launched_refusal_evidence(self, previous, key):
        """Bind both private logs of a stopped, released Codex request to its retry."""
        from .adapters.base import group_alive
        with self.worker_lock(previous["id"]):
            native = self.native(previous["id"])
            if (previous["state"] != "refused" or previous["error"] != "native-execution-refused"
                    or previous["assignment"]["family"] != "codex"
                    or any(previous[k] is not None for k in ("session_id", "verdict", "comment_id"))
                    or not native["pid"] or group_alive(native["pid"])
                    or not native["runtime"] or native["runtime"].get("family") != "codex"
                    or native["runtime"].get("profile_id") != previous["assignment"]["profile_id"]
                    or native["phase"] != "end-done" or not native["released"]
                    or native["gate"].get("RELEASE_CONFIRMED") != "1"):
                reason = {"config_refusal": "config-refusal", "interrupted_native": "interruption",
                          "input_limit": "input-limit"}[key]
                raise Refused(f"retry-requires-settled-codex-{reason}")
            log = self.path.parent / "logs" / ("ops-prechange-" + previous["id"] + ".jsonl")
            values = []
            for path in (log, log.with_suffix(".stderr")):
                try:
                    if path.resolve() != path:
                        raise Refused(self.retry_evidence_error(key, "unsafe"))
                    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                    try:
                        info = os.fstat(fd)
                        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                                or info.st_mode & 0o077 or info.st_nlink != 1 or info.st_size > 2048):
                            raise Refused(self.retry_evidence_error(key, "unsafe"))
                        value = os.read(fd, 2049)
                        after = os.fstat(fd)
                        if (len(value) != info.st_size or after.st_size != info.st_size
                                or after.st_mtime_ns != info.st_mtime_ns or after.st_ctime_ns != info.st_ctime_ns):
                            raise Refused(self.retry_evidence_error(key, "changed"))
                        values.append(value)
                    finally:
                        os.close(fd)
                except OSError:
                    raise Refused(self.retry_evidence_error(key, "unavailable")) from None
            output, error = values
            details = {}
            if key in {"interrupted_native", "input_limit"}:
                gate = native["gate"]
                if (gate.get("RES_BACKEND") not in {"local", "server"} or not native_consumed(native)
                        or gate.get("RES_PROFILE") != previous["assignment"]["profile_id"]
                        or gate.get("ACCOUNT_CAPACITY_READY") != "1" or not gate.get("RES_ID")):
                    raise Refused("retry-native-admission-unproven")
            if key == "interrupted_native":
                from .ops_prechange_codex import TRANSPORT

                # The split transport records the thread and then only a complete result.
                # Its startup record cannot establish whether turn/start reached Codex.
                transport = native["runtime"].get("input_transport")
                if (transport == TRANSPORT and "final_review" not in previous["unit"]
                        and not previous["unit"].get("protected_completion")):
                    pattern = SPLIT_THREAD_STARTED
                    classification = "codex-split-thread-only-v1"
                elif "input_transport" not in native["runtime"]:
                    pattern = CODEX_THREAD_STARTED + rb'\{"type":"turn\.started"\}\n'
                    classification = "codex-startup-only-v1"
                else:
                    raise Refused("retry-native-interruption-not-proven")
                if error or not re.fullmatch(pattern, output):
                    raise Refused("retry-native-interruption-not-proven")
            elif key == "input_limit":
                match = CODEX_INPUT_LIMIT_ERROR.fullmatch(error)
                if (not match or not re.fullmatch(CODEX_THREAD_STARTED, output)
                        or "input_transport" in native["runtime"]):
                    raise Refused("retry-input-limit-not-proven")
                stated, maximum, actual = map(int, match.groups())
                if stated != maximum or maximum != CODEX_TURN_INPUT_LIMIT or actual <= maximum:
                    raise Refused("retry-input-limit-not-proven")
                classification = "codex-turn-start-input-too-large-v1"
                details = {"max_chars": maximum, "actual_chars": actual, "lease_id": native["lease_id"],
                           "reservation_id": gate["RES_ID"]}
            else:
                if output or not re.fullmatch(
                        rb'Error(?: loading config\.toml)?: invalid transport\s+'
                        rb'in `mcp_servers\.(?:"[A-Za-z0-9_-]+"|[A-Za-z0-9_-]+)`\s*', error):
                    raise Refused("retry-config-refusal-not-proven")
                classification = "codex-config-transport-v1"
            return {"classification": classification, "pid": native["pid"],
                    "runtime_sha256": digest(native["runtime"]),
                    "stdout_sha256": hashlib.sha256(output).hexdigest(),
                    "stderr_sha256": hashlib.sha256(error).hexdigest(), **details}

    def recovery_existing(self, unit, decision_id):
        from .ops_prechange_recovery import request_unit

        used = self.db.execute("SELECT id FROM requests WHERE "
                               "json_extract(unit,'$.final_recovery.decision_comment_id')=?",
                               (decision_id,)).fetchone()
        if not used:
            return None
        prior = self.get(used["id"])
        if request_unit(prior["unit"]) != unit:
            raise Refused("final-recovery-decision-used")
        return prior

    def check_recovery_use(self, proof):
        answer = proof["decision_comment_id"]
        request = proof["decision_request_id"]
        if self.db.execute(
                "SELECT 1 FROM requests WHERE json_extract(unit,'$.final_recovery.decision_request_id')=? "
                "OR json_extract(unit,'$.final_review.decision_request_id')=? "
                "OR json_extract(unit,'$.blocked_retry.decision_request_id')=? "
                "OR json_extract(unit,'$.final_review.decision_comment_id')=? "
                "OR json_extract(unit,'$.blocked_retry.id')=?", (request, request, request, answer, answer)).fetchone():
            raise Refused("final-recovery-decision-used")
        if self.db.execute("SELECT 1 FROM requests WHERE "
                           "json_extract(unit,'$.final_recovery.binding.original_request_id')=?",
                           (proof["binding"]["original_request_id"],)).fetchone():
            raise Refused("final-recovery-lineage-used")

    def assign(self, unit, assignment, *, recovery_decision=None, cfg=None, mesh=None):
        with self.transaction():
            if "final_recovery" in unit or (recovery_decision is not None
                                           and {"retry_of", "blocked_retry", "final_review"} & unit.keys()):
                raise Refused("invalid-final-recovery-decision")
            if recovery_decision is not None and (prior := self.recovery_existing(unit, recovery_decision)):
                return prior
            self.validate_retry(unit)
            if recovery_decision is None and "blocked_retry" not in unit and (
                    "final_review" not in unit or "retry_of" in unit):
                if prior := self.existing(unit):
                    return prior
            # Check history and insert under the same writer lock. Repository path is not a subject pin.
            history = self.history(unit["source"]["id"])
            if unit.get("interrupted_native", {}).get("classification") == "codex-split-thread-only-v1":
                previous = self.get(unit["retry_of"])
                if "interrupted_native" in previous["unit"] or any(
                        row["unit"].get("retry_of") == previous["id"] for row in history):
                    raise Refused("retry-native-interruption-already-used")
            if "input_limit" in unit and any(
                    row["unit"].get("retry_of") == unit["retry_of"] and "input_limit" in row["unit"]
                    for row in history):
                raise Refused("retry-input-limit-already-used")
            if final := unit.get("final_review"):
                previous = self.final_review_previous(unit, final["decision_comment_id"], history,
                                                      retry_of=unit.get("retry_of"))
                if (any(final.get(k) != v for k, v in final_review_binding(unit, previous).items())
                        or final["ship_comment_id"] != previous["comment_id"]
                        or assignment["agent_id"] == final["decision_author_id"]):
                    raise Refused("final-review-proof-changed")
            elif decision := unit.get("blocked_retry"):
                previous = self.blocked_retry_previous(unit, decision["id"], history)
                if decision["previous_request_id"] != previous["id"]:
                    raise Refused("blocked-retry-previous-changed")
            elif recovery_decision is None:
                self.validate_blocked_retry(unit, history)
            # One active request per source. A changed subject never overwrites a launch.
            for previous in history:
                lease = self.db.execute("SELECT 1 FROM native_leases WHERE request_id=?",
                                        (previous["id"],)).fetchone()
                native = self.native(previous["id"]) if lease else None
                if (previous["state"] not in {"completed", "refused"}
                        or (native and not native["released"] and not reserve_refusal_settled(native)
                            and (native["phase"] != "claimed" or native["gate"].get("RES_ID")))):
                    raise Refused("source-request-already-active")
                if recovery_decision is not None and native and native["pid"] is not None:
                    from .adapters.base import group_alive
                    if group_alive(native["pid"]):
                        raise Refused("source-request-already-active")
            if recovery_decision is not None:
                from .ops_prechange_recovery import verify
                unit = verify(cfg, mesh, self, unit, assignment, recovery_decision)
            self.db.execute("INSERT INTO requests(id,source,unit,assignment,state,created) "
                            "VALUES (?,?,?,?,'assigned',?)", (digest(unit), canonical(unit["source"]),
                            canonical(unit), canonical(assignment), time.time()))
        return self.get(digest(unit))

    def history(self, task_id):
        return [self.get(row["id"]) for row in self.db.execute(
            "SELECT id FROM requests WHERE json_extract(source,'$.id')=? ORDER BY rowid", (task_id,))]

    def final_review_previous(self, unit, decision_id, history, *, retry_of=None):
        # assign passes only the original request whose interruption validate_retry proved.
        same_subject = [row for row in history if row["id"] != retry_of
                        and review_subject(row["unit"]) == review_subject(unit)]
        if (any("final_review" in row["unit"] for row in same_subject)
                or self.db.execute("SELECT 1 FROM requests "
                                   "WHERE json_extract(unit,'$.final_review.decision_comment_id')=? AND id IS NOT ?",
                                   (decision_id, retry_of)).fetchone()):
            raise Refused("final-review-already-used")
        previous = next((row for row in reversed(same_subject) if row["state"] == "completed"), None)
        self.verify_final_preliminary(unit, previous)
        return previous

    def verify_final_preliminary(self, unit, previous):
        if (previous is None or previous["state"] != "completed" or previous["source"] != unit["source"]
                or review_subject(previous["unit"]) != review_subject(unit)
                or not previous["verdict"] or previous["verdict"].splitlines()[0] != "SHIP"
                or previous["unit"]["criteria"] == unit["criteria"]):
            raise Refused("final-review-preliminary-required")
        native = self.native(previous["id"])
        gate, runtime = native["gate"], native["runtime"] or {}
        if (previous["assignment"]["agent_id"] == previous["source"]["assignee_id"]
                or native["phase"] != "end-done" or not native["released"] or not native["pid"]
                or gate.get("RES_BACKEND") != "server" or gate.get("RELEASE_CONFIRMED") != "1"
                or not native_consumed(native)
                or any(runtime.get(k) != previous["assignment"][k] for k in ("family", "profile_id"))):
            raise Refused("final-review-preliminary-unverified")

    def blocked_retry_previous(self, unit, comment_id, history):
        if self.db.execute("SELECT 1 FROM requests WHERE json_extract(unit,'$.blocked_retry.id')=?",
                           (comment_id,)).fetchone():
            raise Refused("blocked-retry-decision-used")
        same_subject = [row for row in history if review_subject(row["unit"]) == review_subject(unit)]
        if any("final_review" in row["unit"] for row in same_subject):
            raise Refused("final-review-already-used")
        previous = next((row for row in reversed(same_subject) if row["state"] == "completed"), None)
        if previous is None or previous["verdict"].splitlines()[0] != "BLOCKED":
            raise Refused("subject-already-reviewed")
        if any("blocked_retry" in row["unit"] for row in same_subject):
            raise Refused("blocked-retry-already-used")
        if not changed_evidence(unit, previous):
            raise Refused("blocked-retry-evidence-unchanged")
        return previous

    def validate_blocked_retry(self, unit, history):
        same_subject = [row for row in history if review_subject(row["unit"]) == review_subject(unit)]
        if any("blocked_retry" in row["unit"] for row in same_subject):
            raise Refused("blocked-retry-already-used")
        completed = [(i, row) for i, row in enumerate(same_subject) if row["state"] == "completed"]
        if not completed:
            return
        index, previous = completed[0]
        if (len(completed) != 1 or previous["verdict"].splitlines()[0] != "BLOCKED"
                or not changed_evidence(unit, previous)):
            raise Refused("subject-already-reviewed")
        subsequent = same_subject[index + 1:]
        if subsequent:
            # Only the existing proof of an unlaunched refusal can replace this assignment.
            if (unit.get("retry_of") != subsequent[-1]["id"]
                    or any(key in unit for key in LAUNCHED_RETRY_KEYS)):
                raise Refused("blocked-retry-already-used")

    def claim(self, request_id):
        with self.transaction():
            changed = self.db.execute("UPDATE requests SET state='launch-intent' "
                                      "WHERE id=? AND state='assigned'", (request_id,)).rowcount
            if changed != 1:
                raise Refused("request-already-consumed")
            self.db.execute("INSERT INTO native_leases(request_id,lease_id,phase,gate) VALUES (?,?,?,?)",
                            (request_id, str(uuid4()), "claimed", "{}"))
        return self.get(request_id)

    def native(self, request_id):
        self.get(request_id)
        row = self.db.execute("SELECT * FROM native_leases WHERE request_id=?", (request_id,)).fetchone()
        if not row:
            raise Refused("native-lease-missing")
        result = dict(row)
        uuid(result["lease_id"])
        result["gate"] = json.loads(result["gate"])
        result["runtime"] = json.loads(result["runtime"]) if result["runtime"] else None
        return result

    def bind_runtime(self, request_id, runtime):
        with self.transaction():
            row, native = self.get(request_id), self.native(request_id)
            if (native["phase"] != "admit-done" or native["pid"] is not None
                    or runtime.get("family") != row["assignment"]["family"]
                    or runtime.get("profile_id") != row["assignment"]["profile_id"]
                    or native["runtime"] not in (None, runtime)):
                raise Refused("native-runtime-binding-mismatch")
            self.db.execute("UPDATE native_leases SET runtime=? WHERE request_id=?",
                            (canonical(runtime), request_id))
        return self.native(request_id)

    def bind_server_permit(self, request_id, reserved, generation):
        with self.transaction():
            native = self.native(request_id)
            gate = native["gate"]
            if (native["phase"] != "reserve-done" or gate != reserved["gate"]
                    or native["lease_id"] != reserved["lease_id"]
                    or gate.get("RES_BACKEND") != "server"
                    or gate.get("OPS_PRECHANGE_GENERATION") not in (None, generation)):
                raise Refused("native-capacity-binding-mismatch")
            gate["OPS_PRECHANGE_GENERATION"] = generation
            self.db.execute("UPDATE native_leases SET gate=? WHERE request_id=?",
                            (canonical(gate), request_id))

    def gate_intent(self, request_id, phase, gate_sha256):
        """Never repeat an uncertain reserve/admit. Release remains recoverable."""
        with self.transaction():
            row, native = self.get(request_id), self.native(request_id)
            if phase not in {"reserve", "admit", "renew", "end"}:
                raise Refused("invalid-native-phase")
            if (not HEX64.fullmatch(gate_sha256)
                    or native["gate_sha256"] not in (None, gate_sha256)):
                raise Refused("native-gate-changed")
            if native["released"]:
                raise Refused("native-lease-released")
            if reserve_refusal_settled(native):
                raise Refused("native-lease-settled")
            if phase != "end" and row["state"] != "launch-intent":
                raise Refused("native-request-not-launchable")
            prior = native["phase"]
            allowed = {"reserve": {"claimed"}, "admit": {"reserve-done"},
                       "renew": {"admit-done", "renew-done"}, "end": None}[phase]
            if allowed is not None and prior not in allowed:
                raise Refused("native-phase-already-consumed")
            if phase in {"admit", "renew"}:
                gate = native["gate"]
                backend = gate.get("RES_BACKEND", "local")
                if (backend not in {"local", "server"} or not native_generation(native)
                        or gate.get("RES_PROFILE") != row["assignment"]["profile_id"]
                        or not gate.get("RES_ID") or gate.get("ACCOUNT_CAPACITY_READY") != "1"):
                    raise Refused("native-capacity-binding-mismatch")
            self.db.execute("UPDATE native_leases SET phase=?,gate_sha256=? WHERE request_id=?",
                            (phase + "-intent", gate_sha256, request_id))
        return self.native(request_id)

    def gate_receipt(self, request_id, phase, values, ok):
        with self.transaction():
            native = self.native(request_id)
            if native["phase"] != phase + "-intent":
                raise Refused("native-phase-receipt-mismatch")
            # Keep the original reservation pointer available for release after any refusal.
            previous = native["gate"]
            binding = {"RES_ID", "RES_BACKEND", "RES_PROFILE", "ACCOUNT_CAPACITY_READY",
                       "RES_TASK_ROUTE", "RES_TASK_ROUTE_GENERATION", "RES_OPS_PRECHANGE_BINDING",
                       "RES_OPS_PRECHANGE_RESOURCE_WORKSPACE"}
            if phase in {"renew", "end"}:
                binding.update({"RES_ADMITTED", "RES_CONSUMED", "RES_GENERATION"})
            if phase != "reserve" and any(
                values[key] != previous.get(key, "local" if key == "RES_BACKEND" else None)
                for key in binding & values.keys()
            ):
                values, ok = {}, False
            released = phase == "end" and ok and values.get("RELEASE_CONFIRMED") == "1"
            if phase == "end":
                ok = released
            gate = dict(previous, **values)
            if phase == "reserve" or (phase == "renew" and not ok):
                gate.pop("RES_OPS_PRECHANGE_RENEWED", None)
            if not released:
                gate.pop("RELEASE_CONFIRMED", None)
            self.db.execute("UPDATE native_leases SET phase=?,gate=?,released=? WHERE request_id=?",
                            (phase + ("-done" if ok else "-uncertain"), canonical(gate),
                             int(released), request_id))
        return self.native(request_id)

    def record_reserve_refusal(self, request_id, proof):
        """Record an observed pre-reserve refusal without claiming a release occurred."""
        with self.transaction():
            row, native = self.get(request_id), self.native(request_id)
            if (row["state"] != "refused" or row["error"] != "native-execution-refused"
                    or any(row[k] is not None for k in ("session_id", "verdict", "comment_id"))
                    or native["phase"] != "reserve-uncertain" or native["released"] or native["gate"]
                    or native["pid"] is not None or native["runtime"] is not None
                    or not HEX64.fullmatch(proof)):
                raise Refused("native-reservation-pointer-unknown")
            self.db.execute("UPDATE native_leases SET phase='reserve-refused',gate=? WHERE request_id=?",
                            (canonical({"RESERVE_REFUSAL_PROOF": proof}), request_id))

    def spawned(self, request_id, pid):
        with self.transaction():
            native = self.native(request_id)
            if (native["phase"] != "admit-done" or native["pid"] is not None
                    or not native_consumed(native)
                    or not isinstance(pid, int) or pid <= 0):
                raise Refused("native-launch-without-admission")
            self.db.execute("UPDATE native_leases SET pid=? WHERE request_id=?", (pid, request_id))
        return self.native(request_id)

    def fail(self, request_id, reason):
        self.db.execute("UPDATE requests SET state='refused',error=? "
                        "WHERE id=? AND state IN ('assigned','launch-intent')", (reason, request_id))

    def confirm_protected_native_result(self, request_id, session_id, verdict):
        """Record the worker's observation of a zero exit and a valid native result."""
        with self.transaction():
            row, native = self.get(request_id), self.native(request_id)
            if (not row["unit"].get("protected_completion") or row["state"] != "launch-intent"
                    or not native["pid"] or not native["runtime"] or not native_consumed(native)
                    or native["phase"] not in {"admit-done", "renew-done"}):
                raise Refused("protected-native-result-unconfirmed")
            self.db.execute("INSERT INTO protected_native_results VALUES (?, ?)",
                            (request_id, digest([uuid(session_id), verdict])))

    def save_result(self, request_id, reviewer_id, session_id, verdict):
        uuid(session_id)
        if (not isinstance(verdict, str) or not 1 <= len(verdict) <= 24000
                or verdict.splitlines()[0] not in {"SHIP", "DO-NOT-SHIP", "BLOCKED"}):
            raise Refused("invalid-native-verdict")
        with self.transaction():
            row = self.get(request_id)
            if row["assignment"]["agent_id"] != reviewer_id or reviewer_id == row["source"]["assignee_id"]:
                raise Refused("result-reviewer-mismatch")
            if row["unit"].get("protected_completion"):
                proof = self.db.execute("SELECT result_sha256 FROM protected_native_results WHERE request_id=?",
                                        (request_id,)).fetchone()
                if proof is None or proof[0] != digest([session_id, verdict]):
                    raise Refused("protected-native-result-unconfirmed")
            if row["state"] in {"result-ready", "completed"}:
                if row["session_id"] != session_id or row["verdict"] != verdict:
                    raise Refused("result-already-recorded")
                return row
            if row["state"] != "launch-intent":
                raise Refused("result-without-launch")
            native = self.native(request_id)
            if (not native["pid"] or not native["runtime"] or not native["released"]
                    or not native_consumed(native)
                    or ("final_review" in row["unit"] and native["gate"].get("RES_BACKEND") != "server")):
                raise Refused("result-without-native-receipt")
            self.db.execute("UPDATE requests SET state='result-ready',session_id=?,verdict=? WHERE id=?",
                            (session_id, verdict, request_id))
        return self.get(request_id)

    def begin_protected_ship_publication(self, request_id, publication):
        frozen = canonical(publication)
        with self.transaction():
            row = self.get(request_id)
            if (not row["unit"].get("protected_completion") or row["state"] not in {"result-ready", "completed"}
                    or row["verdict"].splitlines()[0] != "SHIP"):
                raise Refused("result-comment-mismatch")
            intent = self.db.execute("SELECT publication, rejected FROM protected_ship_intents WHERE request_id=?",
                                     (request_id,)).fetchone()
            if intent is None:
                if row["comment_id"] is not None:
                    raise Refused("native-verdict-publication-unbound")
                self.db.execute("INSERT INTO protected_ship_intents (request_id, publication) VALUES (?, ?)",
                                (request_id, frozen))
            elif intent[0] != frozen:
                raise Refused("native-verdict-publication-changed")
            elif intent[1]:
                raise Refused("native-verdict-publication-rejected")
        return row, json.loads(frozen)

    def reject_protected_ship_publication(self, request_id):
        with self.transaction():
            self.db.execute("UPDATE protected_ship_intents SET rejected=1 WHERE request_id=?", (request_id,))

    def confirm_protected_ship_publication(self, request_id, comment_id):
        comment_id = uuid(comment_id)
        with self.transaction():
            row = self.get(request_id)
            self.require_protected_ship_intent(request_id)
            if row["state"] != "result-ready" or row["comment_id"] not in (None, comment_id):
                raise Refused("native-verdict-publication-unbound")
            self.db.execute("UPDATE requests SET comment_id=? WHERE id=?", (comment_id, request_id))

    def require_protected_ship_intent(self, request_id):
        intent = self.db.execute("SELECT 1 FROM protected_ship_intents WHERE request_id=? AND rejected=0",
                                 (request_id,)).fetchone()
        if intent is None:
            raise Refused("native-verdict-publication-unbound")

    def complete_protected_ship(self, request_id, comment_id):
        with self.transaction():
            row = self.get(request_id)
            self.require_protected_ship_intent(request_id)
            if row["state"] not in {"result-ready", "completed"} or row["comment_id"] != uuid(comment_id):
                raise Refused("result-comment-mismatch")
            self.db.execute("UPDATE requests SET state='completed' WHERE id=?", (request_id,))
        return self.get(request_id)

    def delivered(self, request_id, comment):
        with self.transaction():
            row = self.get(request_id)
            if (row["state"] not in {"result-ready", "completed"} or not comment.get("id")
                    or comment.get("author_id") != row["assignment"]["agent_id"]
                    or comment.get("body") != result_body(row)
                    or row["comment_id"] not in (None, comment.get("id"))):
                raise Refused("result-comment-mismatch")
            if row["unit"].get("protected_completion") and row["verdict"].splitlines()[0] == "SHIP":
                raise Refused("native-verdict-publication-unbound")
            self.db.execute("UPDATE requests SET state='completed',comment_id=? WHERE id=?",
                            (uuid(comment["id"]), request_id))
        return self.get(request_id)


def result_body(row):
    unit, assignment = row["unit"], row["assignment"]
    pins = unit["subject"]
    base_binding = ""
    if "base_commit" in pins:
        base_binding = f"Base: {pins['base_commit']}; Diff SHA256: {pins['diff_sha256']}\n"
    return (f"Verify: {row['verdict'].splitlines()[0]} @{pins['commit']}\n"
            f"PRE-CHANGE active ops; request {row['id']}; native session {row['session_id']}\n"
            f"{base_binding}Files: {canonical(pins['files'])}\n"
            f"Criteria SHA256: {digest(unit['criteria'])}; reviewer: {assignment['lane']}\n"
            + "\n".join(row["verdict"].splitlines()[1:]))


def client(cfg, agent, *, protected=False):
    if protected:
        from .ops_prechange_completion import https_client
        return https_client(cfg.mesh_url, agent.key)
    return MeshClient(cfg.mesh_url, agent.key, basic_auth=cfg.mesh_basic_auth, bearer=cfg.extension_token)


def available(cfg, agent):
    if (agent.paused or op_pause.any_token(cfg.state_dir, agent.name)
            or op_pause.legacy_paused(cfg.state_dir, agent.name, {agent.name})):
        raise Refused("configured-lane-paused")


def check(cfg, mesh, row, *, supervisor=None):
    unit = row["unit"]
    if observe(mesh, mesh.task(row["source"]["id"]), row["source"]["workspace_id"]) != row["source"]:
        raise Refused("source-changed")
    expected = unit["subject"]
    protected = unit.get("protected_completion") is True
    if protected:
        if supervisor is None:
            raise Refused("protected-completion-mode-mismatch")
        supervisor.repository(expected["repository"])
    pins, contents, diff = subject(expected["repository"], expected["commit"], expected["files"],
                                   base_commit=expected.get("base_commit"), protected=protected)
    if pins != expected:
        raise Refused("subject-changed")
    return contents, diff


def authorize_server_capacity(ledger, row, owner_mesh):
    native = ledger.native(row["id"])
    if native["phase"] != "reserve-done" or native["gate"].get("RES_BACKEND") != "server":
        raise Refused("native-capacity-binding-mismatch")
    if owner_mesh is None:
        raise Refused("source-owner-required")
    baseline = row["source"]
    me = actor(owner_mesh)
    if me["id"] != baseline["assignee_id"] or me["workspace_id"] != baseline["workspace_id"]:
        raise Refused("source-owner-required")
    if observe(owner_mesh, owner_mesh.task(baseline["id"]), me["workspace_id"]) != baseline:
        raise Refused("source-changed")
    binding, resource_workspace = server_binding(native["gate"])
    request = dict(task_id=baseline["id"], reviewer_id=row["assignment"]["agent_id"],
                   profile_id=row["assignment"]["profile_id"], request_id=native["lease_id"])
    prefix = f"/workspaces/{me['workspace_id']}/runtime/bindings/{quote(binding, safe='')}"
    try:
        permit = owner_mesh.request(
            "POST", prefix + "/ops-prechange-assignments", request,
            query={"resource_owner_workspace_id": resource_workspace},
            idem_key="ops-prechange-permit:" + native["lease_id"], max_bytes=16 * 1024,
        )
    except MeshError:
        raise Refused("native-server-permit-refused") from None
    expected = dict(request, owner_id=me["id"])
    if not isinstance(permit, dict) or any(permit.get(key) != value for key, value in expected.items()):
        raise Refused("native-server-permit-mismatch")
    generation = permit.get("generation")
    try:
        expiry = datetime.fromisoformat(permit.get("expires_at", "").replace("Z", "+00:00"))
        valid_expiry = expiry > datetime.now(timezone.utc)
    except (AttributeError, TypeError, ValueError):
        valid_expiry = False
    if type(generation) is not int or not 0 < generation < 2**63 or not valid_expiry:
        raise Refused("native-server-permit-mismatch")
    ledger.bind_server_permit(row["id"], native, str(generation))


def dispatch(cfg, caller, mesh, ledger, task_id, repo, commit, files, criteria, retry_request=None,
             retry_config_refusal=False, retry_interrupted_native=False, evidence=None, *,
             retry_input_limit=False, base_commit=None, evidence_digest=(), retry_blocked_decision=None, final_review_decision=None,
             final_recovery_decision=None, supervisor=None):
    available(cfg, caller)
    me = actor(mesh)
    task = unwrap(mesh.task(uuid(task_id)), "task")
    baseline = observe(mesh, task, me["workspace_id"])
    if baseline["id"] != task_id:
        raise Refused("source-task-mismatch")
    if me["id"] != baseline["assignee_id"] or me["workspace_id"] != baseline["workspace_id"]:
        raise Refused("source-owner-required")
    if not isinstance(criteria, str) or not 1 <= len(criteria.strip()) <= 16000:
        raise Refused("criteria-required")
    if supervisor is not None:
        supervisor.repository(repo)
    pins, _, _ = subject(repo, commit, files, base_commit=base_commit, protected=supervisor is not None)
    unit = {"version": 1, "type": MODE, "source": baseline, "subject": pins, "criteria": criteria}
    if supervisor is not None:
        unit["protected_completion"] = True
    refs = evidence_refs([] if evidence is None else evidence, evidence_digest)
    if refs:
        items = mesh_evidence(mesh, baseline, refs, protected=supervisor is not None)
        unit.update(evidence=items, criteria_sha256=digest(criteria),
                    evidence_sha256=digest([{k: v for k, v in item.items() if k != "content"} for item in items]))
    launched_retries = [kind for kind, requested in (
        ("config_refusal", retry_config_refusal), ("interrupted_native", retry_interrupted_native),
        ("input_limit", retry_input_limit),
    ) if requested]
    if len(launched_retries) > 1 or (launched_retries and retry_request is None):
        raise Refused("retry-only-one-recovery-kind")
    recovery_id = None
    if final_recovery_decision is not None:
        if any((final_review_decision is not None, retry_blocked_decision is not None,
                retry_request is not None)):
            raise Refused("retry-only-one-recovery-kind")
        recovery_id = decision_ref(final_recovery_decision, "invalid-final-recovery-decision")
        if prior := ledger.recovery_existing(unit, recovery_id):
            return prior
    if final_review_decision is not None:
        if retry_blocked_decision is not None or retry_request is not None:
            raise Refused("retry-only-one-recovery-kind")
        decision_id = decision_ref(final_review_decision, "invalid-final-review-decision")
        previous = ledger.final_review_previous(unit, decision_id, ledger.history(baseline["id"]))
        unit["final_review"] = mesh_final_review(cfg, mesh, unit, decision_id, previous)
    if retry_blocked_decision is not None:
        if retry_request is not None:
            raise Refused("retry-only-one-recovery-kind")
        comment_id = decision_ref(retry_blocked_decision)
        previous = ledger.blocked_retry_previous(unit, comment_id, ledger.history(baseline["id"]))
        unit["blocked_retry"] = mesh_blocked_decision(cfg, mesh, baseline, comment_id, previous)
    if retry_request is not None:
        unit["retry_of"] = retry_request
        previous = ledger.get(retry_request)
        if "final_recovery" in previous["unit"]:
            raise Refused("final-recovery-cannot-retry")
        if launched_retries:
            key = launched_retries[0]
            unit[key] = ledger.launched_refusal_evidence(previous, key)
        if retry_interrupted_native:
            if final := previous["unit"].get("final_review"):
                unit["final_review"] = final
        ledger.validate_retry(unit)
        if final := unit.get("final_review"):
            preliminary = ledger.get(final["preliminary_request_id"])
            if mesh_final_review(cfg, mesh, unit, final["decision_comment_id"], preliminary) != final:
                raise Refused("final-review-proof-changed")
    if retry_blocked_decision is None and final_review_decision is None and recovery_id is None:
        if prior := ledger.existing(unit):
            return prior
    # The supported selector can inspect actual author-attempt family for this card.
    selector = cfg.reviewer_select_command
    options = {"env": None}
    if supervisor is not None:
        if not selector:
            raise Refused("reviewer-select-command-not-configured")
        options = {"env": supervisor.gate_environment(Path(selector[0])),
                   "wrap": supervisor.reviewer_command}
    command = [*selector, "--task-id", task_id]
    picked = reviewer_merge.run_selector(command, project_id=baseline["project_id"], author=caller.name,
                                         **options)
    matches = [a for a in cfg.agents if a.name == picked.get("lane")]
    if len(matches) != 1:
        raise Refused("selected-reviewer-not-configured")
    reviewer = matches[0]
    available(cfg, reviewer)
    fresh = actor(client(cfg, reviewer, protected=supervisor is not None))
    if fresh["workspace_id"] != baseline["workspace_id"]:
        raise Refused("reviewer-workspace-mismatch")
    assignment = selection(picked, me["id"], fresh, reviewer.name)
    if observe(mesh, mesh.task(task_id), me["workspace_id"]) != baseline:
        raise Refused("source-changed")
    return ledger.assign(unit, assignment, recovery_decision=recovery_id, cfg=cfg, mesh=mesh)


def command(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if argv and argv[0] == "verify-completion":
        from .ops_prechange_completion import command as verify_completion
        return verify_completion(argv[1:])
    from .config import load
    p = argparse.ArgumentParser(prog="mesh-runner ops-prechange", description=__doc__,
                                epilog="Use 'mesh-runner ops-prechange verify-completion --help' for Mesh read-back.")
    p.add_argument("action", choices=("dispatch", "receipt", "collect", "release"))
    p.add_argument("--config", required=True)
    p.add_argument("--protected-completion", action="store_true",
                   help="require the host-enrolled supervisor and a Mesh completion receipt for SHIP")
    p.add_argument("--agent", required=True, help="authenticated source owner; never a reviewer override")
    p.add_argument("--task")
    p.add_argument("--repository", type=Path)
    p.add_argument("--commit")
    p.add_argument("--base-commit", metavar="FULL_SHA", help="dispatch only: diff from this strict ancestor")
    p.add_argument("--file", action="append", default=[], metavar="PATH=SHA256")
    p.add_argument("--criteria")
    p.add_argument("--evidence", action="append", default=[], metavar="comment:[TASK_UUID:]UUID|artifact:UUID[=SHA256]",
                   help="dispatch only: embed original UTF-8 evidence from the same workspace")
    p.add_argument("--evidence-digest", action="append", default=[], metavar="artifact:UUID=SHA256",
                   help="dispatch only: verify up to 16 MiB and include artifact metadata and digest")
    p.add_argument("--request")
    p.add_argument("--historical-gate", type=Path,
                   help="release only: absolute path to the exact original mesh-runner-gate.py")
    retry = p.add_mutually_exclusive_group()
    retry.add_argument("--retry-request", help="explicit new request after a settled refusal before native launch")
    retry.add_argument("--retry-config-refusal", help="explicit new request after a proven, released Codex transport config refusal")
    retry.add_argument("--retry-interrupted-native", help="explicit new request after a released Codex launch with only transport-specific startup events")
    retry.add_argument("--retry-input-too-large", metavar="REQUEST_SHA256",
                       help="continue a released Codex request with a proven turn/start input limit refusal")
    retry.add_argument("--retry-blocked-decision", metavar="comment:UUID",
                       help="explicit one-time retry after a confirmed lead approval and new evidence")
    retry.add_argument("--final-review-decision", metavar="comment:UUID",
                       help="explicit one-time final review after a native preliminary SHIP and a confirmed lead approval")
    retry.add_argument("--final-recovery-decision", metavar="comment:UUID",
                       help="explicit one-time FINAL recovery after the original and its ordinary retry are released")
    args = p.parse_args(argv)
    retry_request = (args.retry_request or args.retry_config_refusal
                     or args.retry_interrupted_native or args.retry_input_too_large)
    if args.evidence and args.action != "dispatch":
        p.error("--evidence requires dispatch")
    if args.evidence_digest and args.action != "dispatch":
        p.error("--evidence-digest requires dispatch")
    if args.base_commit is not None and args.action != "dispatch":
        p.error("--base-commit requires dispatch")
    if args.action != "dispatch" and (retry_request or args.retry_blocked_decision is not None
                                      or args.final_review_decision is not None
                                      or args.final_recovery_decision is not None):
        p.error("retry and final review flags require dispatch")
    if args.protected_completion and any((retry_request, args.retry_blocked_decision,
                                          args.final_review_decision, args.final_recovery_decision,
                                          args.historical_gate)):
        p.error("--protected-completion requires a fresh request or recovery of that same request")
    if args.historical_gate is not None and args.action != "release":
        p.error("--historical-gate requires release")
    ledger = None
    try:
        supervisor = None
        if args.protected_completion:
            from .ops_prechange_supervisor import enrolled
            supervisor, raw = enrolled(args.config)
            cfg = load(args.config, source_raw=raw)
            if cfg.state_dir != supervisor.state:
                raise Refused("protected-completion-state-mismatch")
        else:
            cfg = load(args.config)
        agents = [a for a in cfg.agents if a.name == args.agent]
        if len(agents) != 1:
            raise Refused("caller-not-configured")
        caller = agents[0]
        mesh = client(cfg, caller, protected=args.protected_completion)
        ledger = Ledger(cfg.state_dir / "ops-prechange.sqlite3")
        if args.action != "dispatch":
            row = ledger.get(args.request)
            if bool(row["unit"].get("protected_completion")) != args.protected_completion:
                raise Refused("protected-completion-mode-mismatch")
            me = actor(mesh)
            if (me["workspace_id"] != row["source"]["workspace_id"]
                    or me["id"] not in {row["source"]["assignee_id"], row["assignment"]["agent_id"]}):
                raise Refused("receipt-identity-mismatch")
            if args.action in {"collect", "release"}:
                if me["id"] != row["source"]["assignee_id"]:
                    raise Refused("source-owner-required")
                from .ops_prechange_worker import collect
                row = collect(cfg, Path(args.config).expanduser().resolve(), ledger, row,
                              release_only=args.action == "release", historical_gate=args.historical_gate,
                              supervisor=supervisor)
        else:
            files = {}
            for pin in args.file:
                name, separator, sha = pin.rpartition("=")
                if not separator or name in files:
                    raise Refused("invalid-file-pins")
                files[name] = sha
            from .ops_prechange_worker import run
            lock = (ledger.input_limit_retry_lock(retry_request) if args.retry_input_too_large else nullcontext())
            with lock:
                row = dispatch(cfg, caller, mesh, ledger, args.task, args.repository,
                               args.commit, files, args.criteria,
                               retry_request=retry_request, retry_config_refusal=bool(args.retry_config_refusal),
                               retry_interrupted_native=bool(args.retry_interrupted_native),
                               retry_input_limit=bool(args.retry_input_too_large), evidence=args.evidence,
                               base_commit=args.base_commit, evidence_digest=args.evidence_digest,
                               retry_blocked_decision=args.retry_blocked_decision,
                               final_review_decision=args.final_review_decision,
                               final_recovery_decision=args.final_recovery_decision,
                               supervisor=supervisor)
                if "final_recovery" not in row["unit"] or row["state"] not in {"completed", "refused"}:
                    row = run(cfg, Path(args.config).expanduser().resolve(), ledger, row,
                              owner_mesh=mesh, supervisor=supervisor)
        receipt = dict(row)
        if ledger.db.execute("SELECT 1 FROM native_leases WHERE request_id=?", (row["id"],)).fetchone():
            receipt["native"] = ledger.native(row["id"])
        print(canonical(receipt))
        return 3 if args.action == "dispatch" and row["state"] != "completed" else 0
    except Exception as exc:
        # Never echo HTTP bodies, configuration values, native output or hook output.
        print(canonical({"status": "refused", "reason": str(exc) if isinstance(exc, Refused) else type(exc).__name__}))
        return 3
    finally:
        if ledger:
            ledger.close()
