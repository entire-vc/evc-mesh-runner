"""Immutable, owner-preserving pre-change requests for an active operations card.

This ledger is independent of the scheduler registry. It never moves, assigns,
checks out or finishes a product card. A request is not an approval.
"""
from __future__ import annotations

import argparse
import fcntl
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat
import subprocess
import time
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from . import coalesced_http, op_pause, reviewer_merge
from .mesh import MeshClient, MeshError

MODE = "ops-prechange"
MAX_BYTES = 512 * 1024
MAX_EVIDENCE_BYTES = 64 * 1024
MAX_EVIDENCE_REFS = 16
HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
LAUNCHED_RETRY_KEYS = ("config_refusal", "interrupted_native")


class Refused(ValueError):
    """A stable, value-free refusal, safe for the operator receipt."""


def reserve_refusal_settled(native):
    return (native["phase"] == "reserve-refused" and not native["released"]
            and native["pid"] is None and native["runtime"] is None
            and set(native["gate"]) == {"RESERVE_REFUSAL_PROOF"}
            and isinstance(native["gate"]["RESERVE_REFUSAL_PROOF"], str)
            and HEX64.fullmatch(native["gate"]["RESERVE_REFUSAL_PROOF"]) is not None)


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


def _git(repo, *args, limit=MAX_BYTES):
    result = subprocess.run(["git", "--literal-pathspecs", "-C", str(repo), *args], stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, timeout=30, stdin=subprocess.DEVNULL)
    if result.returncode or len(result.stdout) > limit:
        raise Refused("git-input-unavailable")
    return result.stdout


def subject(repo, commit, files):
    """Pin immutable objects AND the relevant current bytes; unrelated commits are allowed."""
    if not isinstance(repo, (str, Path)) or not isinstance(commit, str):
        raise Refused("invalid-repository-or-commit")
    repo = Path(repo)
    if not repo.is_absolute() or str(repo.resolve(strict=True)) != str(repo) or not HEX40.fullmatch(commit):
        raise Refused("invalid-repository-or-commit")
    if _git(repo, "rev-parse", "--show-toplevel").decode().strip() != str(repo):
        raise Refused("repository-root-required")
    if _git(repo, "cat-file", "-t", commit).strip() != b"commit":
        raise Refused("commit-required")
    _git(repo, "merge-base", "--is-ancestor", commit, "HEAD")
    if not isinstance(files, dict) or not 1 <= len(files) <= 16:
        raise Refused("invalid-file-pins")
    contents, pins = {}, {}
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
        tree = _git(repo, "ls-tree", commit, "--", name).split(b" ", 1)[0]
        if tree not in (b"100644", b"100755"):
            raise Refused("regular-git-file-required")
        blob = _git(repo, "show", f"{commit}:{name}")
        head = _git(repo, "show", f"HEAD:{name}")
        indexed = _git(repo, "show", f":{name}")
        if (current.stat().st_size > MAX_BYTES or hashlib.sha256(blob).hexdigest() != sha
                or head != blob or indexed != blob or current.read_bytes() != blob):
            raise Refused("subject-stale-or-pin-mismatch")
        try:
            contents[name] = blob.decode("utf-8")
        except UnicodeDecodeError:
            raise Refused("text-subject-required") from None
        pins[name] = sha
    diff = _git(repo, "show", "--format=fuller", "--no-ext-diff", "--no-textconv", commit, "--", *pins)
    if sum(len(x.encode()) for x in contents.values()) + len(diff) > MAX_BYTES:
        raise Refused("subject-too-large")
    return {"repository": str(repo), "commit": commit, "files": pins,
            "diff_sha256": hashlib.sha256(diff).hexdigest()}, contents, diff.decode("utf-8")


def evidence_refs(values):
    if not isinstance(values, (list, tuple)) or len(values) > MAX_EVIDENCE_REFS:
        raise Refused("invalid-evidence-reference")
    refs = {}
    for value in values:
        if not isinstance(value, str) or len(value) > 110:
            raise Refused("invalid-evidence-reference")
        kind, _, reference = value.partition(":")
        object_id, separator, checksum = reference.partition("=")
        if (kind not in {"comment", "artifact"} or len(object_id) != 36
                or (separator and (kind != "artifact" or not HEX64.fullmatch(checksum)))):
            raise Refused("invalid-evidence-reference")
        try:
            key = (kind, uuid(object_id))
        except Refused:
            raise Refused("invalid-evidence-reference") from None
        if key in refs:
            raise Refused("duplicate-evidence-reference")
        refs[key] = checksum
    return refs


def artifact_evidence(mesh, path, row, expected, remaining):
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
    # The presigned URL authenticates the storage read on its own.
    with coalesced_http.safe_urlopen(url, timeout=mesh.timeout) as response:
        data = response.read(size + 1)
    if len(data) != size or hashlib.sha256(data).hexdigest() != (stored or expected):
        raise Refused("evidence-integrity")
    return data


def mesh_evidence(mesh, baseline, refs):
    task_id = baseline["id"]
    comments = {}
    team = None
    items = []
    remaining = MAX_EVIDENCE_BYTES
    try:
        if any(kind == "comment" for kind, _ in refs):
            comments = {row["id"]: row for row in mesh.comments_all(task_id, page_size=20,
                                                                    max_bytes=4 * MAX_EVIDENCE_BYTES)
                        if (isinstance(row, dict) and ("comment", row.get("id")) in refs)}
        for (kind, object_id), expected in sorted(refs.items()):
            path = f"/artifacts/{object_id}"
            row = (comments.get(object_id) if kind == "comment"
                   else unwrap(mesh.request("GET", path, max_bytes=MAX_EVIDENCE_BYTES), "artifact"))
            if not isinstance(row, dict) or row.get("id") != object_id:
                raise Refused("evidence-unavailable")
            if row.get("task_id") != task_id:
                raise Refused("evidence-task-mismatch")
            if kind == "comment":
                author_id, author_name = row.get("author_id"), row.get("author_name")
                if not isinstance(row.get("body"), str):
                    raise Refused("evidence-integrity")
                data = row["body"].encode("utf-8")
            else:
                author_id = row.get("uploaded_by")
                author_name = row.get("uploaded_by_name")
                if not author_name:
                    if team is None:
                        directory = mesh.request("GET", f"/workspaces/{baseline['workspace_id']}/team",
                                                 max_bytes=16 * MAX_EVIDENCE_BYTES)
                        team = {member["id"]: member["name"] for key in ("agents", "humans")
                                for member in directory[key]}
                    author_name = team.get(author_id)
                data = artifact_evidence(mesh, path, row, expected, remaining)
            created_at = row.get("created_at")
            if (not isinstance(author_name, str) or not author_name.strip()
                    or not isinstance(created_at, str) or not datetime.fromisoformat(created_at).tzinfo):
                raise Refused("evidence-provenance-unavailable")
            remaining -= len(data)
            if remaining < 0:
                raise Refused("evidence-too-large")
            if not data:
                raise Refused("evidence-integrity")
            items.append({"kind": kind, "id": object_id, "author_id": uuid(author_id),
                          "author_name": author_name, "created_at": created_at,
                          "sha256": hashlib.sha256(data).hexdigest(), "content": data.decode("utf-8")})
        if len(canonical(items).encode("utf-8")) > MAX_EVIDENCE_BYTES:
            raise Refused("evidence-too-large")
    except Refused:
        raise
    except UnicodeError:
        raise Refused("evidence-invalid-utf8") from None
    except MeshError as exc:
        reason = "evidence-too-large" if exc.kind == "response_bound" else "evidence-unavailable"
        raise Refused(reason) from None
    except (OSError, ValueError, TypeError, KeyError):
        raise Refused("evidence-unavailable") from None
    return items


def review_subject(unit):
    pins = unit["subject"]
    return pins["commit"], pins["diff_sha256"], pins["files"]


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

    def close(self):
        self.db.close()

    @contextmanager
    def worker_lock(self, request_id):
        self.get(request_id)
        with self._lock(request_id):
            yield

    def lane_lock(self, lane):
        return self._lock("lane-" + digest(lane))

    @contextmanager
    def _lock(self, key):
        path = self.path.parent / ("ops-prechange-" + key + ".lock")
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077 or info.st_nlink != 1):
                raise Refused("unsafe-worker-lock")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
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
        native = self.native(previous["id"])
        retry_keys = {"retry_of", *LAUNCHED_RETRY_KEYS}
        original = {k: v for k, v in previous["unit"].items() if k not in retry_keys}
        current = {k: v for k, v in unit.items() if k not in retry_keys}
        if (original != current or previous["state"] != "refused"
                or any(previous[k] is not None for k in ("session_id", "verdict", "comment_id"))
                or not (reserve_refusal_settled(native) or (
                    native["phase"] == "end-done" and native["released"]
                    and native["gate"].get("RELEASE_CONFIRMED") == "1"))):
            raise Refused("retry-requires-released-unlaunched-request")
        evidence_keys = [key for key in LAUNCHED_RETRY_KEYS if key in unit]
        if len(evidence_keys) > 1:
            raise Refused("retry-only-one-recovery-kind")
        if evidence_keys:
            key = evidence_keys[0]
            if unit[key] != self.launched_refusal_evidence(previous, key):
                raise Refused(self.retry_evidence_error(key, "changed"))
        elif native["pid"] is not None or native["runtime"] is not None:
            raise Refused("retry-requires-released-unlaunched-request")

    @staticmethod
    def retry_evidence_error(key, reason):
        prefix = "retry-config-evidence" if key == "config_refusal" else "retry-native-evidence"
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
                reason = "config-refusal" if key == "config_refusal" else "interruption"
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
            if key == "interrupted_native":
                gate = native["gate"]
                if (gate.get("RES_BACKEND") != "local" or gate.get("RES_CONSUMED") != "1"
                        or gate.get("RES_GENERATION") != native["lease_id"]
                        or gate.get("RES_PROFILE") != previous["assignment"]["profile_id"]
                        or gate.get("ACCOUNT_CAPACITY_READY") != "1" or not gate.get("RES_ID")):
                    raise Refused("retry-native-admission-unproven")
                if error or not re.fullmatch(
                        rb'\{"type":"thread\.started","thread_id":"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}'
                        rb'-[0-9a-f]{12}"\}\n\{"type":"turn\.started"\}\n', output):
                    raise Refused("retry-native-interruption-not-proven")
                classification = "codex-startup-only-v1"
            else:
                if output or not re.fullmatch(
                        rb'Error(?: loading config\.toml)?: invalid transport\s+'
                        rb'in `mcp_servers\.(?:"[A-Za-z0-9_-]+"|[A-Za-z0-9_-]+)`\s*', error):
                    raise Refused("retry-config-refusal-not-proven")
                classification = "codex-config-transport-v1"
            return {"classification": classification, "pid": native["pid"],
                    "runtime_sha256": digest(native["runtime"]),
                    "stdout_sha256": hashlib.sha256(output).hexdigest(),
                    "stderr_sha256": hashlib.sha256(error).hexdigest()}

    def assign(self, unit, assignment):
        with self.transaction():
            self.validate_retry(unit)
            prior = self.existing(unit)
            if prior:
                return prior
            # Check history and insert under the same writer lock. Repository path is not a subject pin.
            history = [self.get(row["id"]) for row in self.db.execute(
                "SELECT id FROM requests WHERE json_extract(source,'$.id')=? ORDER BY rowid",
                (unit["source"]["id"],))]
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
            self.db.execute("INSERT INTO requests(id,source,unit,assignment,state,created) "
                            "VALUES (?,?,?,?,'assigned',?)", (digest(unit), canonical(unit["source"]),
                            canonical(unit), canonical(assignment), time.time()))
        return self.get(digest(unit))

    def validate_blocked_retry(self, unit, history):
        same_subject = [row for row in history if review_subject(row["unit"]) == review_subject(unit)]
        completed = [(i, row) for i, row in enumerate(same_subject) if row["state"] == "completed"]
        if not completed:
            return
        evidence = unit.get("evidence_sha256")
        index, previous = completed[0]
        if (len(completed) != 1 or previous["verdict"].splitlines()[0] != "BLOCKED"
                or not evidence or evidence == previous["unit"].get("evidence_sha256")):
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
                if (gate.get("RES_BACKEND", "local") != "local"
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
            gate = dict(native["gate"], **values)
            released = phase == "end" and ok and gate.get("RELEASE_CONFIRMED") == "1"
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
                    or native["gate"].get("RES_CONSUMED") != "1"
                    or native["gate"].get("RES_GENERATION") != native["lease_id"]
                    or not isinstance(pid, int) or pid <= 0):
                raise Refused("native-launch-without-admission")
            self.db.execute("UPDATE native_leases SET pid=? WHERE request_id=?", (pid, request_id))
        return self.native(request_id)

    def fail(self, request_id, reason):
        self.db.execute("UPDATE requests SET state='refused',error=? "
                        "WHERE id=? AND state IN ('assigned','launch-intent')", (reason, request_id))

    def save_result(self, request_id, reviewer_id, session_id, verdict):
        uuid(session_id)
        if (not isinstance(verdict, str) or not 1 <= len(verdict) <= 24000
                or verdict.splitlines()[0] not in {"SHIP", "DO-NOT-SHIP", "BLOCKED"}):
            raise Refused("invalid-native-verdict")
        with self.transaction():
            row = self.get(request_id)
            if row["assignment"]["agent_id"] != reviewer_id or reviewer_id == row["source"]["assignee_id"]:
                raise Refused("result-reviewer-mismatch")
            if row["state"] in {"result-ready", "completed"}:
                if row["session_id"] != session_id or row["verdict"] != verdict:
                    raise Refused("result-already-recorded")
                return row
            if row["state"] != "launch-intent":
                raise Refused("result-without-launch")
            native = self.native(request_id)
            if (not native["pid"] or not native["runtime"] or not native["released"]
                    or native["gate"].get("RES_CONSUMED") != "1"
                    or native["gate"].get("RES_GENERATION") != native["lease_id"]):
                raise Refused("result-without-native-receipt")
            self.db.execute("UPDATE requests SET state='result-ready',session_id=?,verdict=? WHERE id=?",
                            (session_id, verdict, request_id))
        return self.get(request_id)

    def delivered(self, request_id, comment):
        with self.transaction():
            row = self.get(request_id)
            if (row["state"] not in {"result-ready", "completed"} or not comment.get("id")
                    or comment.get("author_id") != row["assignment"]["agent_id"]
                    or comment.get("body") != result_body(row)
                    or row["comment_id"] not in (None, comment.get("id"))):
                raise Refused("result-comment-mismatch")
            self.db.execute("UPDATE requests SET state='completed',comment_id=? WHERE id=?",
                            (uuid(comment["id"]), request_id))
        return self.get(request_id)


def result_body(row):
    unit, assignment = row["unit"], row["assignment"]
    return (f"Verify: {row['verdict'].splitlines()[0]} @{unit['subject']['commit']}\n"
            f"PRE-CHANGE active ops; request {row['id']}; native session {row['session_id']}\n"
            f"Files: {canonical(unit['subject']['files'])}\n"
            f"Criteria SHA256: {digest(unit['criteria'])}; reviewer: {assignment['lane']}\n"
            + "\n".join(row["verdict"].splitlines()[1:]))


def client(cfg, agent):
    mesh = MeshClient(cfg.mesh_url, agent.key, basic_auth=cfg.mesh_basic_auth, bearer=cfg.extension_token)
    mesh.idempotency_keys = True
    return mesh


def available(cfg, agent):
    if (agent.paused or op_pause.any_token(cfg.state_dir, agent.name)
            or op_pause.legacy_paused(cfg.state_dir, agent.name, {agent.name})):
        raise Refused("configured-lane-paused")


def check(cfg, mesh, row):
    unit = row["unit"]
    if observe(mesh, mesh.task(row["source"]["id"]), row["source"]["workspace_id"]) != row["source"]:
        raise Refused("source-changed")
    pins, contents, diff = subject(unit["subject"]["repository"], unit["subject"]["commit"], unit["subject"]["files"])
    if pins != unit["subject"]:
        raise Refused("subject-changed")
    return contents, diff


def dispatch(cfg, caller, mesh, ledger, task_id, repo, commit, files, criteria, retry_request=None,
             retry_config_refusal=False, retry_interrupted_native=False, evidence=None):
    available(cfg, caller)
    me = actor(mesh)
    task = unwrap(mesh.task(uuid(task_id)), "task")
    baseline = observe(mesh, task, me["workspace_id"])
    if me["id"] != baseline["assignee_id"] or me["workspace_id"] != baseline["workspace_id"]:
        raise Refused("source-owner-required")
    if not isinstance(criteria, str) or not 1 <= len(criteria.strip()) <= 16000:
        raise Refused("criteria-required")
    pins, _, _ = subject(repo, commit, files)
    unit = {"version": 1, "type": MODE, "source": baseline, "subject": pins, "criteria": criteria}
    refs = evidence_refs([] if evidence is None else evidence)
    if refs:
        items = mesh_evidence(mesh, baseline, refs)
        unit.update(evidence=items, criteria_sha256=digest(criteria),
                    evidence_sha256=digest([{k: v for k, v in item.items() if k != "content"} for item in items]))
    if retry_request is not None:
        unit["retry_of"] = retry_request
        if retry_config_refusal and retry_interrupted_native:
            raise Refused("retry-only-one-recovery-kind")
        if retry_config_refusal:
            unit["config_refusal"] = ledger.launched_refusal_evidence(ledger.get(retry_request), "config_refusal")
        if retry_interrupted_native:
            unit["interrupted_native"] = ledger.launched_refusal_evidence(
                ledger.get(retry_request), "interrupted_native")
        ledger.validate_retry(unit)
    if prior := ledger.existing(unit):
        return prior
    # The supported selector can inspect actual author-attempt family for this card.
    command = [*cfg.reviewer_select_command, "--task-id", task_id]
    picked = reviewer_merge.run_selector(command, project_id=baseline["project_id"], author=caller.name)
    matches = [a for a in cfg.agents if a.name == picked.get("lane")]
    if len(matches) != 1:
        raise Refused("selected-reviewer-not-configured")
    reviewer = matches[0]
    available(cfg, reviewer)
    fresh = actor(client(cfg, reviewer))
    if fresh["workspace_id"] != baseline["workspace_id"]:
        raise Refused("reviewer-workspace-mismatch")
    assignment = selection(picked, me["id"], fresh, reviewer.name)
    if observe(mesh, mesh.task(task_id), me["workspace_id"]) != baseline:
        raise Refused("source-changed")
    return ledger.assign(unit, assignment)


def command(argv=None):
    from .config import load
    p = argparse.ArgumentParser(prog="mesh-runner ops-prechange", description=__doc__)
    p.add_argument("action", choices=("dispatch", "receipt", "collect", "release"))
    p.add_argument("--config", required=True)
    p.add_argument("--agent", required=True, help="authenticated source owner; never a reviewer override")
    p.add_argument("--task")
    p.add_argument("--repository", type=Path)
    p.add_argument("--commit")
    p.add_argument("--file", action="append", default=[], metavar="PATH=SHA256")
    p.add_argument("--criteria")
    p.add_argument("--evidence", action="append", default=[], metavar="comment:UUID|artifact:UUID[=SHA256]",
                   help="dispatch only: reference evidence on the source card; repeat for each object")
    p.add_argument("--request")
    p.add_argument("--historical-gate", type=Path,
                   help="release only: absolute path to the exact original mesh-runner-gate.py")
    retry = p.add_mutually_exclusive_group()
    retry.add_argument("--retry-request", help="explicit new request after a settled refusal before native launch")
    retry.add_argument("--retry-config-refusal", help="explicit new request after a proven, released Codex transport config refusal")
    retry.add_argument("--retry-interrupted-native", help="explicit new request after a released Codex turn with only startup events")
    args = p.parse_args(argv)
    retry_request = args.retry_request or args.retry_config_refusal or args.retry_interrupted_native
    if args.evidence and args.action != "dispatch":
        p.error("--evidence requires dispatch")
    if retry_request and args.action != "dispatch":
        p.error("retry flags require dispatch")
    if args.historical_gate is not None and args.action != "release":
        p.error("--historical-gate requires release")
    ledger = None
    try:
        cfg = load(args.config)
        agents = [a for a in cfg.agents if a.name == args.agent]
        if len(agents) != 1:
            raise Refused("caller-not-configured")
        caller = agents[0]
        mesh = client(cfg, caller)
        ledger = Ledger(cfg.state_dir / "ops-prechange.sqlite3")
        if args.action != "dispatch":
            row = ledger.get(args.request)
            me = actor(mesh)
            if (me["workspace_id"] != row["source"]["workspace_id"]
                    or me["id"] not in {row["source"]["assignee_id"], row["assignment"]["agent_id"]}):
                raise Refused("receipt-identity-mismatch")
            if args.action in {"collect", "release"}:
                if me["id"] != row["source"]["assignee_id"]:
                    raise Refused("source-owner-required")
                from .ops_prechange_worker import collect
                row = collect(cfg, Path(args.config).expanduser().resolve(), ledger, row,
                              release_only=args.action == "release", historical_gate=args.historical_gate)
        else:
            files = {}
            for pin in args.file:
                name, separator, sha = pin.rpartition("=")
                if not separator or name in files:
                    raise Refused("invalid-file-pins")
                files[name] = sha
            row = dispatch(cfg, caller, mesh, ledger, args.task, args.repository,
                           args.commit, files, args.criteria,
                           retry_request=retry_request, retry_config_refusal=bool(args.retry_config_refusal),
                           retry_interrupted_native=bool(args.retry_interrupted_native), evidence=args.evidence)
            from .ops_prechange_worker import run
            row = run(cfg, Path(args.config).expanduser().resolve(), ledger, row)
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
