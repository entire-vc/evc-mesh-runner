"""Fail-closed validation of task-scoped PRE-CHANGE v2 verdicts in the Runner.

A no-MR PRE-CHANGE card carries no linked GitLab MR heads, so plain SHA matching
cannot verify that a ``Verify: SHIP`` verdict covers the exact private artifact,
HEAD commit, assigned reviewer actor and native execution attestation recorded in
the Mesh route (or the local route store during migration).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

from . import prechange_authorization, turn_usage
from .mesh import MeshClient, MeshError

# Override with MESH_RUNNER_RUNTIME_HOME or RUNTIME_ROUTE_HOME; otherwise defaults cleanly.
DEFAULT_RUNTIME_HOME: Path | None = None
PRECHANGE_FILE = "prechange-routes.json"
TERMINAL_ROUTE_STATES = frozenset({"signed", "superseded", "closed"})
ROUTE_METADATA_FIELDS = (
    "author_families", "same_family_authorization", "review_policy", "selected_binding_fingerprint",
    "contract_sha256", "artifact_only", "lease", "execution",
)

PRECHANGE_OPS_RE = re.compile(r"^Prechange-ops-review: (\{[^\n]*\})[ \t]*$", re.MULTILINE)
FINISH_REVIEW_RE = re.compile(r"^\s*\*{0,2}Result:\s*review\b", re.IGNORECASE)
UNREVIEWED_DELIVERY_RE = re.compile(
    r"^[ \t]*(?:[-*+][ \t]+)?(?:\*\*|__)?unreviewed-delivery(?:\*\*|__)?[ \t]*:(?:\*\*|__)?[ \t]*(.*)$",
    re.IGNORECASE | re.MULTILINE,
)
_UNREVIEWED_NONE = frozenset({"", "none", "no", "нет", "-", "—", "–", "n/a"})
# Automation comments (additional prefixes may be passed via MESH_RUNNER_ROUTER_PREFIXES).
_ROUTER_OWN = ("🤖 auto:", "[runner")
_UUID_RE = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")
_SHA1_RE = re.compile(r"[0-9a-f]{40}")
_REPO_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}")
_COMPACT_MR_RE = re.compile(r"([A-Za-z0-9_.-]+/[\w.-]+)!([1-9][0-9]*)")
_URL_MR_RE = re.compile(
    r"https?://([a-z0-9.-]+)/([\w.-]+/[\w.-]+)/(-/merge_requests|pull)/([1-9][0-9]*)"
)
_SHIP_FIRST_LINE_RE = re.compile(
    r"^(?:\*\*|__)?Verify:\s*(SHIP|DO-NOT-SHIP)\s*@([0-9a-f]{40})(?![0-9a-f])(?:\*\*|__)?",
    re.I,
)
_INLINE_HEX_FIELD_RE = re.compile(
    r"\b(source_task_id|artifact_id|sha256|artifact_sha256|prechange_digest)(?:=|:\s*)[`\"']?([^\s,;)\]`\"']+)",
    re.I,
)
_INLINE_PROFILE_FIELD_RE = re.compile(
    r"\b(profile_id|execution_profile)(?:=|:\s*)[`\"']?([^\s,;)\]`\"']+)",
    re.I,
)
ATTESTABLE_FAMILIES = frozenset(turn_usage._PROVIDER_FAMILIES.values())


def _comparison_family(family: str) -> str:
    """Compare the registered Google route label with the attested Gemini family."""
    return "gemini" if family == "google" else family


def _canonical_json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_prechange_digest(contract: dict, profile_id: str | None, binding_fp: str | None,
                             *, authorization: dict | None = None,
                             review_policy: dict | None = None) -> str:
    """Compute the canonical task-scoped commitment across contract, profile, and binding."""
    payload = {
        "source_task_id": contract.get("source_task_id"),
        "project_id": contract.get("project_id"),
        "workspace_id": contract.get("workspace_id"),
        "artifact_id": contract.get("artifact_id"),
        "artifact_sha256": contract.get("artifact_sha256"),
        "repo": contract.get("repo"),
        "head_sha": contract.get("head_sha"),
        "base_sha": contract.get("base_sha"),
        "provenance_revision": contract.get("provenance_revision"),
        "profile_id": profile_id,
        "binding_fingerprint": binding_fp,
    }
    if authorization is not None:
        payload["same_family_authorization"] = authorization
    if review_policy is not None:
        payload["review_policy"] = review_policy
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _independent_review_policy(policy, author_id, reviewer_id, author_families) -> bool:
    """Check the actor exclusions committed by the producer's admission policy.

    Availability, permissions and preference are checked live by the start gate;
    this consumer verifies the exact policy and native execution it admitted.
    Absence of the policy keeps the historical family/authorization contract.
    """
    fields = {"version", "family_preference", "author_id", "reviewer_id",
              "excluded_actor_ids", "author_families"}
    if (not isinstance(policy, dict) or set(policy) != fields
            or type(policy.get("version")) is not int or policy["version"] != 1
            or policy.get("family_preference") != "other-family-first"
            or policy.get("author_id") != author_id or policy.get("reviewer_id") != reviewer_id
            or not _UUID_RE.fullmatch(author_id) or not _UUID_RE.fullmatch(reviewer_id)
            or author_id == reviewer_id):
        return False
    excluded = policy.get("excluded_actor_ids")
    families = policy.get("author_families")
    if (not isinstance(excluded, list) or not excluded
            or any(not isinstance(actor, str) or not _UUID_RE.fullmatch(actor) for actor in excluded)
            or excluded != sorted(set(excluded)) or author_id not in excluded or reviewer_id in excluded
            or not isinstance(families, list) or not families
            or any(not isinstance(family, str) for family in families)
            or families != sorted(set(families))
            or {_comparison_family(family) for family in families} != author_families):
        return False
    return True


def _unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate key")
        obj[key] = value
    return obj


def _iso_epoch(value) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.timestamp() if parsed.tzinfo else None


def _router_own_prefixes() -> tuple[str, ...]:
    extra = [p.strip() for p in (os.environ.get("MESH_RUNNER_ROUTER_PREFIXES") or "").split(",") if p.strip()]
    return _ROUTER_OWN + tuple(extra) if extra else _ROUTER_OWN


def _source_mr_identity(ref):
    if not isinstance(ref, str):
        return None
    if m := _COMPACT_MR_RE.fullmatch(ref):
        host = (os.environ.get("MESH_RUNNER_GITLAB_HOST") or "").strip().lower()
        if not host:
            return None
        orgs_raw = (os.environ.get("MESH_RUNNER_COMPACT_MR_ORGS") or "").strip()
        if orgs_raw:
            allowed_orgs = {o.strip() for o in orgs_raw.split(",") if o.strip()}
            if m.group(1).partition("/")[0] not in allowed_orgs:
                return None
        return (host, m.group(1), int(m.group(2)))
    if m := _URL_MR_RE.fullmatch(ref):
        host, project, kind, num = m.group(1), m.group(2), m.group(3), int(m.group(4))
        if (host == "github.com") == (kind == "pull"):
            return (host, project, num)
    return None


def _author_type(comment: dict) -> str:
    return str(comment.get("author_type") or (comment.get("author") or {}).get("type") or "")


def resolve_home(cfg=None, task: dict | None = None, override=None) -> Path:
    """Resolve the directory holding ``prechange-routes.json``."""
    if override:
        return Path(override).expanduser()
    env_home = (os.environ.get("MESH_RUNNER_RUNTIME_HOME") or os.environ.get("RUNTIME_ROUTE_HOME") or "").strip()
    if env_home:
        return Path(env_home).expanduser()
    workspaces = list(getattr(getattr(cfg, "catalog", None), "workspaces", ()) or ())
    ws_id = (task or {}).get("workspace_id") if isinstance(task, dict) else None
    if ws_id:
        for ws in workspaces:
            if getattr(ws, "workspace_id", None) == ws_id:
                loc = getattr(ws, "catalog_dir", None) or getattr(ws, "home", None)
                if loc:
                    return Path(loc).expanduser()
    if len(workspaces) == 1:
        loc = getattr(workspaces[0], "catalog_dir", None) or getattr(workspaces[0], "home", None)
        if loc:
            return Path(loc).expanduser()
    if DEFAULT_RUNTIME_HOME is not None:
        return DEFAULT_RUNTIME_HOME.expanduser()
    state_dir = getattr(cfg, "state_dir", None)
    if state_dir:
        return Path(state_dir) / "runtime-catalog"
    return Path.home() / ".config" / "mesh-runner" / "runtime-catalog"


def _read_route_store_doc(home: Path) -> tuple[dict | None, str]:
    """Fail-closed reader for the decoded ``prechange-routes.json`` document."""
    path = home / PRECHANGE_FILE
    if not path.exists() and not path.is_symlink():
        return None, ""
    try:
        if path.is_symlink() or not path.is_file():
            return None, "prechange route store invalid file type"
        doc = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_pairs)
    except (OSError, ValueError, TypeError, RecursionError):
        return None, "prechange route store unreadable"
    if not isinstance(doc, dict) or doc.get("schema_version") != 1 or not isinstance(doc.get("routes"), dict):
        return None, "prechange route store invalid schema"
    known = doc.get("known_tasks")
    if known is not None and not isinstance(known, dict):
        return None, "prechange route store invalid schema"
    return doc, ""


@dataclass(frozen=True)
class RouteLookup:
    record: dict | None = None
    known: bool = False
    error: str = ""

    @property
    def inactive(self) -> bool:
        return bool(self.record and self.record.get("state") in TERMINAL_ROUTE_STATES)

    @property
    def closed_at(self) -> float | None:
        return _iso_epoch(self.record.get("closed_at") or self.record.get("updated_at")) if self.inactive else None

    def stage_comments(self, comments: list[dict], *, historical: bool = False,
                       since: float | None = None) -> list[dict]:
        """Keep comments on one side of the PRE-CHANGE stage boundary."""
        closed_at = self.closed_at
        if closed_at is None:
            if since is None or historical:
                return []
            # An undated terminal route cannot prove a historical hand-back. A
            # known review start still scopes comments for the current verdict.
            return [c for c in comments if (at := _iso_epoch(c.get("created_at"))) is not None and at >= since]
        return [c for c in comments if (at := _iso_epoch(c.get("created_at"))) is not None
                and (at <= closed_at) == historical]


def lookup_route(task_id: str, home: Path, mesh: MeshClient | None = None) -> RouteLookup:
    """Read the canonical route, falling back only when the endpoint is unavailable during migration."""
    if not task_id:
        return RouteLookup()
    if mesh is not None:
        try:
            response = mesh.request("GET", f"/tasks/{task_id}/prechange-route")
        except MeshError as exc:
            if exc.status not in (404, 501):
                return RouteLookup(error=f"prechange route API unavailable ({exc.status})")
        else:
            record = response.get("route", response) if isinstance(response, dict) else None
            if (not isinstance(record, dict) or record.get("task_id") != task_id
                    or record.get("state") not in ("active", "signed", "superseded", "closed")
                    or record.get("version") != 2):
                return RouteLookup(error="invalid Mesh prechange route record")
            metadata = record.get("metadata")
            if metadata is not None and not isinstance(metadata, dict):
                return RouteLookup(error="invalid Mesh prechange route metadata")
            fields = {k: metadata[k] for k in ROUTE_METADATA_FIELDS if metadata is not None and k in metadata}
            return RouteLookup({**fields, **record, "lane": record.get("reviewer_lane"),
                                "agent_id": record.get("reviewer_id")}, known=True)

    doc, err = _read_route_store_doc(home)
    if err or doc is None:
        return RouteLookup(error=err)
    record = doc["routes"].get(task_id)
    if record is not None and (not isinstance(record, dict) or record.get("kind") != "prechange_task_profile"):
        return RouteLookup(error="invalid prechange route record")
    return RouteLookup(record, task_id in doc["routes"] or task_id in (doc.get("known_tasks") or {}))


def has_prechange_marker(comments) -> bool:
    """True when any non-automation comment carries a PRE-CHANGE routing marker."""
    for c in comments or ():
        if not isinstance(c, dict):
            continue
        body = str(c.get("body") or "")
        if body.lstrip().startswith(_router_own_prefixes()):
            continue
        if PRECHANGE_OPS_RE.search(body):
            return True
    return False


def _unreviewed_delivery(body: str) -> str | None:
    for m in UNREVIEWED_DELIVERY_RE.finditer(str(body or "")):
        what = m.group(1).strip()
        if what.lower().rstrip(".") not in _UNREVIEWED_NONE:
            return what
    return None


def _validate_contract_obj(contract: dict, task: dict | None = None, *,
                           historical: bool = False) -> tuple[bool, str]:
    if not isinstance(contract, dict) or type(contract.get("version")) is not int:
        return False, "invalid prechange contract"
    ver = contract["version"]
    tid = contract.get("source_task_id")
    if (contract.get("scope") != "PRE-CHANGE"
            or contract.get("own_mr") is not None
            or not _UUID_RE.fullmatch(str(tid or ""))
            or not _UUID_RE.fullmatch(str(contract.get("project_id") or ""))
            or not _UUID_RE.fullmatch(str(contract.get("artifact_id") or ""))
            or contract.get("artifact_id") == tid
            or not _SHA256_RE.fullmatch(str(contract.get("artifact_sha256") or ""))):
        return False, "invalid prechange contract identity"
    if isinstance(task, dict):
        if task.get("id") and tid != task.get("id"):
            return False, "prechange contract task mismatch"
        if task.get("project_id") and contract.get("project_id") != task.get("project_id"):
            return False, "prechange contract project mismatch"
        labels = [str(lb.get("name") if isinstance(lb, dict) else lb) for lb in (task.get("labels") or ())]
        if not historical and "kind:ops" not in labels:
            return False, "prechange contract missing kind:ops label"
    if ver == 1:
        fields = {"version", "scope", "own_mr", "source_task_id", "project_id",
                  "artifact_id", "artifact_sha256", "source_mrs"}
        if set(contract) != fields:
            return False, "invalid v1 prechange contract"
        min_refs = 1
    elif ver == 2:
        req = {"version", "scope", "own_mr", "source_task_id", "project_id", "workspace_id",
               "artifact_id", "artifact_sha256", "repo", "head_sha", "base_sha",
               "provenance_revision", "source_mrs"}
        opt = {"manifest_sha256", "criteria_sha256"}
        keys = set(contract)
        if not req <= keys or keys - req - opt:
            return False, "invalid v2 prechange contract fields"
        ws = contract.get("workspace_id")
        if not _UUID_RE.fullmatch(str(ws or "")):
            return False, "invalid v2 prechange workspace"
        if isinstance(task, dict) and task.get("workspace_id") and ws != task.get("workspace_id"):
            return False, "prechange contract workspace mismatch"
        repo = contract.get("repo")
        if not isinstance(repo, str) or ".." in repo.split("/") or not _REPO_RE.fullmatch(repo):
            return False, "invalid v2 prechange repo"
        head = contract.get("head_sha")
        base = contract.get("base_sha")
        if not _SHA1_RE.fullmatch(str(head or "")):
            return False, "invalid v2 prechange head"
        if base is not None and (not _SHA1_RE.fullmatch(str(base)) or base == head):
            return False, "invalid v2 prechange base"
        if not _SHA256_RE.fullmatch(str(contract.get("provenance_revision") or "")):
            return False, "invalid v2 prechange provenance"
        for k in opt:
            if k in contract and not _SHA256_RE.fullmatch(str(contract.get(k) or "")):
                return False, f"invalid v2 prechange {k}"
        min_refs = 0
    else:
        return False, "unsupported prechange contract version"
    refs = contract.get("source_mrs")
    if not isinstance(refs, list) or not min_refs <= len(refs) <= 64:
        return False, "invalid prechange source_mrs"
    ids = [_source_mr_identity(r) for r in refs]
    if any(r is None for r in ids) or len(set(ids)) != len(ids):
        return False, "invalid prechange source_mrs entries"
    return True, "v1" if ver == 1 else "ok"


def _latest_review_result(comments, expected_author: str) -> tuple[dict | None, str]:
    all_results = []
    for c in comments or ():
        if not isinstance(c, dict):
            continue
        body = str(c.get("body") or "")
        if body.lstrip().startswith(_router_own_prefixes()):
            continue
        if c.get("author_id") != expected_author:
            continue
        if FINISH_REVIEW_RE.match(body):
            all_results.append(c)
    if not all_results or any(_iso_epoch(c.get("created_at")) is None for c in all_results):
        return None, "missing or untimestamped prechange Result"
    latest = max(all_results, key=lambda c: _iso_epoch(c["created_at"]))
    if sum(_iso_epoch(c["created_at"]) == _iso_epoch(latest["created_at"]) for c in all_results) != 1:
        return None, "ambiguous prechange Result timestamp"
    return latest, ""


def has_mr_review_result(task: dict, comments: list[dict], route: RouteLookup) -> bool:
    """Identify a later typed change submission without displacing an active PRE-CHANGE route."""
    labels = {str(lb.get("name") if isinstance(lb, dict) else lb) for lb in (task.get("labels") or ())}
    author = task.get("pre_review_assignee_id")
    if not author or "kind:change" not in labels or (route.record or {}).get("state"):
        return False
    latest, _ = _latest_review_result(comments, author)
    if latest is None or latest.get("task_id") != task.get("id") or _author_type(latest) != "agent":
        return False
    meta = latest.get("metadata")
    if not isinstance(meta, dict) or any(meta.get(k) != v for k, v in
                                         {"command": "finish_task", "result_kind": "change", "to": "review"}.items()):
        return False

    submitted_at = _iso_epoch(latest["created_at"])
    earlier = []
    for comment in comments:
        if not isinstance(comment, dict):
            continue
        at = _iso_epoch(comment.get("created_at"))
        if at is not None and at < submitted_at:
            earlier.append(comment)
        elif (not str(comment.get("body") or "").lstrip().startswith(_router_own_prefixes())
              and re.search(r"^Prechange-ops-review:", str(comment.get("body") or ""), re.MULTILINE)):
            return False

    if not has_prechange_marker(earlier):
        return False
    if route.record is not None:
        # Legacy file records have no state. Prove that the exact bound review
        # was signed before the new submission, even if its route survived.
        contract, result, error = extract_contract_with_comment(
            earlier, task=task, route_record=route.record, historical=True,
        )
        if error or not any(validate_verdict(contract, route.record, c, task=task, result_comment=result)[0]
                            for c in earlier):
            return False
    return True


def extract_contract_with_comment(comments, *, task: dict | None = None,
                                 route_record: dict | None = None,
                                 historical: bool = False) -> tuple[dict | None, dict | None, str]:
    """Extract and validate the latest authenticated PRE-CHANGE Result contract and comment."""
    if isinstance(route_record, dict):
        expected_author = str(route_record.get("author_id") or "").strip()
        if not expected_author:
            return None, None, "missing route author_id"
        reviewer_id = str(route_record.get("agent_id") or route_record.get("reviewer_id") or "").strip()
        if reviewer_id and expected_author == reviewer_id:
            return None, None, "prechange self review"
        if isinstance(task, dict):
            task_author = str(task.get("pre_review_assignee_id") or "").strip()
            labels = [str(lb.get("name") if isinstance(lb, dict) else lb).lower() for lb in (task.get("labels") or ())]
            if task_author and task_author != expected_author and not any(lb.startswith("author:") for lb in labels):
                return None, None, "prechange author identity mismatch"
    else:
        expected_author = str(task.get("pre_review_assignee_id") or "").strip() if isinstance(task, dict) else ""
        if not expected_author:
            return None, None, "missing prechange author identity"

    latest, error = _latest_review_result(comments, expected_author)
    if error:
        return None, None, error
    meta = latest.get("metadata")
    if (not isinstance(meta, dict)
            or _author_type(latest) != "agent"
            or any(meta.get(k) != v for k, v in
                   {"command": "finish_task", "result_kind": "ops", "to": "review"}.items())
            or not _unreviewed_delivery(latest.get("body") or "")):
        return None, latest, "unauthenticated prechange Result metadata"
    matches = PRECHANGE_OPS_RE.findall(str(latest.get("body") or ""))
    if len(matches) != 1:
        return None, latest, "missing or duplicate Prechange-ops-review payload"
    try:
        contract = json.loads(matches[0], object_pairs_hook=_unique_pairs)
    except (ValueError, TypeError, RecursionError):
        return None, latest, "malformed Prechange-ops-review JSON"
    ok, kind = _validate_contract_obj(contract, task=task, historical=historical)
    if not ok:
        return None, latest, kind
    if latest.get("task_id") not in (None, contract.get("source_task_id")):
        return None, latest, "prechange Result task_id mismatch"
    return contract, latest, ("v1" if kind == "v1" else "")


def extract_contract(comments, *, task: dict | None = None,
                     route_record: dict | None = None) -> tuple[dict | None, str]:
    """Extract and validate the latest authenticated PRE-CHANGE Result contract."""
    contract, _, err = extract_contract_with_comment(comments, task=task, route_record=route_record)
    return contract, err


def infer_task_id(comments, *, task: dict | None = None) -> str:
    if isinstance(task, dict) and task.get("id"):
        return str(task["id"])
    for c in comments or ():
        if isinstance(c, dict) and c.get("task_id"):
            return str(c["task_id"])
    for c in comments or ():
        if not isinstance(c, dict):
            continue
        for raw in PRECHANGE_OPS_RE.findall(str(c.get("body") or "")):
            try:
                obj = json.loads(raw, object_pairs_hook=_unique_pairs)
                if isinstance(obj, dict) and obj.get("source_task_id"):
                    return str(obj["source_task_id"])
            except (ValueError, TypeError, RecursionError):
                pass
    return ""


def _inline_fields_ok(body: str, contract: dict, route_record: dict | None = None,
                      *, require_binding: bool = True) -> tuple[bool, str]:
    tid = str(contract.get("source_task_id") or "").lower()
    aid = str(contract.get("artifact_id") or "").lower()
    sha = str(contract.get("artifact_sha256") or "").lower()
    digest = str((route_record or {}).get("prechange_digest") or "").lower()
    expected_profile = str((route_record or {}).get("profile_id") or "").strip()
    seen: set[str] = set()
    for k, raw_val in _INLINE_HEX_FIELD_RE.findall(body):
        kl = k.lower()
        vl = raw_val.rstrip(".").lower()
        if kl == "source_task_id":
            if vl != tid:
                return False, "verdict cites different task"
            seen.add("source_task_id")
        elif kl == "artifact_id":
            if vl != aid:
                return False, "verdict cites different artifact"
            seen.add("artifact_id")
        elif kl in ("sha256", "artifact_sha256"):
            if vl != sha:
                return False, "verdict cites different sha256"
            seen.add("artifact_sha256")
        elif kl == "prechange_digest":
            if not digest or vl != digest:
                return False, "verdict cites different prechange_digest"
            seen.add("prechange_digest")
    for _, raw_val in _INLINE_PROFILE_FIELD_RE.findall(body):
        val = raw_val.rstrip(".")
        if expected_profile and val != expected_profile:
            return False, "verdict cites different profile"
    if require_binding:
        if "artifact_id" not in seen:
            return False, "verdict missing bound artifact_id"
        if "artifact_sha256" not in seen:
            return False, "verdict missing bound artifact_sha256"
        if "prechange_digest" not in seen:
            return False, "verdict missing bound prechange_digest"
    return True, "ok"


def validate_verdict(contract: dict | None, route_record: dict | None, comment: dict,
                     *, task: dict | None = None, result_comment: dict | None = None,
                     store_error: str = "") -> tuple[bool, str]:
    """Validate a PRE-CHANGE v2 SHIP verdict against exact object, actor and native attestation."""
    if store_error:
        return False, store_error
    if not isinstance(contract, dict) or contract.get("version") != 2 or not isinstance(route_record, dict):
        return False, "missing contract or route record"
    execution_receipt = route_record.get("execution")
    if not isinstance(execution_receipt, dict) or not isinstance(comment, dict):
        return False, "missing execution receipt or verdict comment"
    ver_at = _iso_epoch(comment.get("created_at"))
    if ver_at is None:
        return False, "missing verdict timestamp"
    author_id = str(route_record.get("author_id") or "").strip()
    if not author_id:
        return False, "missing route author_id"
    reviewer_id = str(route_record.get("agent_id") or route_record.get("reviewer_id") or "").strip()
    if (not reviewer_id or reviewer_id == author_id
            or comment.get("author_id") != reviewer_id
            or comment.get("author_id") == author_id
            or _author_type(comment) != "agent"):
        return False, "reviewer actor mismatch"
    if result_comment is not None:
        if (not isinstance(result_comment, dict)
                or str(result_comment.get("author_id") or "").strip() != author_id
                or result_comment.get("author_id") == reviewer_id
                or _author_type(result_comment) != "agent"):
            return False, "prechange Result author mismatch"
        res_at = _iso_epoch(result_comment.get("created_at"))
        if res_at is None or ver_at <= res_at:
            return False, "verdict precedes latest prechange Result"
    route_digest = route_record.get("prechange_digest")
    if not _SHA256_RE.fullmatch(str(route_digest or "")):
        return False, "missing route prechange_digest"
    tid = contract.get("source_task_id")
    if (comment.get("task_id") not in (None, tid)
            or contract.get("artifact_id") == tid
            or route_record.get("task_id") != tid
            or route_record.get("project_id") != contract.get("project_id")
            or route_record.get("workspace_id") != contract.get("workspace_id")
            or route_record.get("artifact_id") != contract.get("artifact_id")
            or route_record.get("artifact_sha256") != contract.get("artifact_sha256")
            or route_record.get("repo") != contract.get("repo")
            or route_record.get("head_sha") != contract.get("head_sha")
            or route_record.get("base_sha") != contract.get("base_sha")
            or route_record.get("provenance_revision") != contract.get("provenance_revision")):
        return False, "verdict object mismatch"
    binding_fp = str(route_record.get("binding_fingerprint") or "").strip()
    authorization = route_record.get("same_family_authorization")
    policy = route_record.get("review_policy")
    if not binding_fp or compute_prechange_digest(
            contract, route_record.get("profile_id"), binding_fp,
            authorization=authorization, review_policy=policy) != route_digest:
        return False, "verdict prechange_digest mismatch"
    if isinstance(task, dict):
        if task.get("id") and task.get("id") != tid:
            return False, "task id mismatch"
        if task.get("project_id") and task.get("project_id") != contract.get("project_id"):
            return False, "task project mismatch"
        if task.get("workspace_id") and task.get("workspace_id") != contract.get("workspace_id"):
            return False, "task workspace mismatch"
        task_author = str(task.get("pre_review_assignee_id") or "").strip()
        labels = [str(lb.get("name") if isinstance(lb, dict) else lb).lower() for lb in (task.get("labels") or ())]
        if task_author and task_author != author_id and not any(lb.startswith("author:") for lb in labels):
            return False, "prechange author mismatch"

    if (execution_receipt.get("reviewer_id") != reviewer_id
            or not route_record.get("profile_id")
            or execution_receipt.get("profile_id") != route_record.get("profile_id")
            or not route_record.get("harness")
            or execution_receipt.get("harness") != route_record.get("harness")
            or not execution_receipt.get("attempt")
            or not execution_receipt.get("checkout_request_id")
            or not execution_receipt.get("checkout_generation")
            or execution_receipt.get("prechange_digest") != route_digest):
        return False, "execution receipt binding mismatch"

    source = execution_receipt.get("attestation_source")
    if source not in ("adapter_stream", "adapter_turn_context"):
        return False, "execution attestation source unproven"
    actual_model = str(execution_receipt.get("actual_model") or "").strip()
    if not actual_model:
        return False, "actual model unknown"
    expected_provider = str(route_record.get("provider") or "").strip().lower()
    actual_provider = str(execution_receipt.get("actual_provider") or "").strip().lower()
    if not expected_provider or not actual_provider or actual_provider != expected_provider:
        return False, "actual provider mismatch"
    actual_family = str(execution_receipt.get("actual_family") or "").strip().lower()
    if actual_family not in ATTESTABLE_FAMILIES or actual_family != _comparison_family(route_record.get("family")):
        return False, "actual model family mismatch"
    derived_provider, derived_family = turn_usage.attested_identity(actual_model)
    if (not derived_provider or derived_provider != actual_provider
            or not derived_family or derived_family != actual_family):
        return False, "actual model identity mismatch"
    author_fams = {_comparison_family(str(f).lower()) for f in (route_record.get("author_families") or ())}
    if not author_fams or not author_fams <= ATTESTABLE_FAMILIES:
        return False, "invalid author families"
    independent = _independent_review_policy(policy, author_id, reviewer_id, author_fams)
    if "review_policy" in route_record and (not independent or authorization is not None):
        return False, "invalid independent review policy"
    authorized = prechange_authorization.valid(authorization, contract, author_id, reviewer_id, actual_family)
    if authorization is not None and (not authorized or ver_at <= max(
            prechange_authorization.proof_time(authorization["technical_review"]),
            prechange_authorization.proof_time(authorization["author_result"]))):
        return False, "invalid scoped same-family authorization"
    if actual_family in author_fams and not (authorized or independent):
        return False, "actual model overlaps author family"

    body = str(comment.get("body") or "")
    cleaned = re.sub(r"\AHanded over to [^\n]{1,100}\.\r?\n\r?\n", "", body, count=1)
    first = cleaned.splitlines()[0] if cleaned.splitlines() else ""
    m = _SHIP_FIRST_LINE_RE.match(first)
    if not m or m.group(1).upper() != "SHIP" or m.group(2).lower() != str(contract.get("head_sha") or "").lower():
        return False, "missing bound SHIP verdict on exact HEAD"
    return _inline_fields_ok(body, contract, route_record, require_binding=True)


def validate_rejection(contract: dict | None, route_record: dict | None, comment: dict,
                       *, sha: str = "", result_comment: dict | None = None,
                       store_error: str = "") -> tuple[bool, str]:
    """Validate that a DO-NOT-SHIP verdict targets this PRE-CHANGE reviewer/HEAD."""
    if store_error:
        return False, store_error
    if not isinstance(contract, dict) or contract.get("version") != 2 or not isinstance(route_record, dict):
        return False, "missing contract or route record"
    if not isinstance(comment, dict):
        return False, "missing verdict comment"
    if _author_type(comment) in ("user", "human"):
        return False, "non-agent verdict"
    tid = contract.get("source_task_id")
    if comment.get("task_id") not in (None, tid):
        return False, "verdict object mismatch"
    if result_comment is not None:
        res_at = _iso_epoch(result_comment.get("created_at")) if isinstance(result_comment, dict) else None
        ver_at = _iso_epoch(comment.get("created_at"))
        if res_at is None or ver_at is None or ver_at <= res_at:
            return False, "rejection precedes latest prechange Result"
    author_id = str(route_record.get("author_id") or "").strip()
    reviewer_id = str(route_record.get("agent_id") or route_record.get("reviewer_id") or "").strip()
    if not author_id:
        return False, "missing route author_id"
    if not reviewer_id or reviewer_id == author_id or comment.get("author_id") != reviewer_id:
        return False, "reviewer actor mismatch"
    if comment.get("author_id") == author_id:
        return False, "self rejection"
    if result_comment is not None and (
            not isinstance(result_comment, dict)
            or str(result_comment.get("author_id") or "").strip() != author_id
            or result_comment.get("author_id") == reviewer_id):
        return False, "prechange Result author mismatch"
    expected_head = str(contract.get("head_sha") or route_record.get("head_sha") or "").lower()
    if sha and expected_head and sha.lower() != expected_head:
        return False, "rejection head mismatch"
    ok, why = _inline_fields_ok(str(comment.get("body") or ""), contract, route_record, require_binding=False)
    if not ok:
        return False, why
    return True, "ok"
