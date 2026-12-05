"""Closed public-source operation entry point for a trusted supervisor.

Registry authority comes from the supervisor's own Store connection and attempt,
never from the manifest. This internal library supplies no CLI, installed guard
admission, source inventory, runtime launch or credential access. The supervisor
must bound its context lifetime; checkout observations and file locks cooperate
with other writers and do not provide crash-safe multi-file atomicity.
"""

from __future__ import annotations

from . import source_checkout, source_transform
from .source_git import MetadataGit
from .workspace import WorkspacePool


def run(pool: WorkspacePool, attempt_id: str, recorded_path: str,
        manifest: bytes, *, metadata: MetadataGit | None = None,
        task_id=None, authorize=None) -> dict:
    """Return only a safe receipt from a completely pinned source operation.

    All arguments except the manifest are supplied by the trusted supervisor.
    Reject incomplete schemas before any registry reservation or file access.
    A held checkout reservation covers planning, writing and final observation.
    Failed reservation cleanup after a write returns an incomplete receipt; the
    supervisor must reconcile the outputs and discard/recover its Store session.
    """
    receipt = None
    try:
        operation = source_transform.validate(manifest)
        with source_checkout.hold(pool, attempt_id, recorded_path, metadata=metadata,
                                  task_id=task_id, authorize=authorize) as held:
            if operation == "codex-request-patch-plan-v1":
                prepared = source_transform.prepare(
                    held.root, manifest, observed_head=held.head,
                    observed_generation=held.generation)
                held()
                receipt = prepared.receipt()
            else:
                receipt = source_transform.apply(held.root, manifest, observe=held)
        return receipt
    except Exception:
        if receipt is not None and receipt["writes"]:
            return {"result": "incomplete", "writes": True, "outputs": [],
                    "reason": "Source transform incomplete"}
        raise source_transform.Refused("Source transform refused") from None


def derive(pool: WorkspacePool, attempt_id: str, recorded_path: str,
           manifest: bytes, *, metadata: MetadataGit | None = None,
           task_id=None, authorize=None) -> dict:
    """Derive public postimage pins from a completely pinned input manifest.

    This separate read-only operation accepts exactly seven input pins, with no
    caller-selected source or outputs. It returns a complete plan manifest and
    never calls apply. Derived hashes confer no provenance or write admission.
    All schemas are checked before registry access; observations cover two full
    calculations and reservation cleanup before any receipt is returned.
    """
    try:
        data = source_transform._manifest(manifest, derivation=True)
        with source_checkout.hold(pool, attempt_id, recorded_path, metadata=metadata,
                                  task_id=task_id, authorize=authorize) as held:
            prepared = source_transform._calculate(
                held.root, data, observed_head=held.head,
                observed_generation=held.generation)
            held()
            repeated = source_transform._calculate(
                held.root, data, observed_head=held.head,
                observed_generation=held.generation)
            held()
            source_transform._require(prepared == repeated)
            for output in prepared.receipt()["outputs"]:
                data["outputs"][output["path"]]["after"] = {
                    key: output[key] for key in ("bytes", "sha256")}
            data["operation"] = "codex-request-patch-plan-v1"
            receipt = {"result": "derived", "writes": False, "manifest": data}
        return receipt
    except Exception:
        raise source_transform.Refused("Source derivation refused") from None
