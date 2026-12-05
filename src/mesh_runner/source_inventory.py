"""Closed public-source pin inventory for a trusted supervisor.

This internal library is not an installed operation or execution admission.
It reads only the source transform's fixed public inputs, returning sizes and
digests without source text, arbitrary paths or caller-provided I/O options.
Observed hashes are not provenance certification. Postimage pins remain missing;
this receipt cannot be used as a planning or writing manifest.
The supervisor bounds context lifetime; checkout reservations cooperate with
other registry writers, without a hostile same-uid or crash-safety guarantee.
"""

from __future__ import annotations

import hashlib

from . import source_checkout, source_transform as source
from .source_git import MetadataGit
from .workspace import WorkspacePool


def _request(raw: bytes) -> dict:
    source._require(type(raw) is bytes and len(raw) <= 4096)
    data = source._object(source._json(raw), {"version", "operation", "checkout"})
    source._require(type(data["version"]) is int and data["version"] == 1
                    and data["operation"] == "codex-request-source-inventory-v1")
    return source._checkout_identity(data["checkout"])


def _pin(raw: bytes) -> dict:
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def _snapshot(root) -> dict:
    reader = source._Reader(root)
    try:
        archive = reader.read(source.ARCHIVE, source.MAX_ARCHIVE)
        bases = source._bases(archive)
        return {
            "archive": _pin(archive),
            "files": [
                {"path": name, "base": _pin(bases[source.PREFIX + name]),
                 "candidate": _pin(reader.read(source.CANDIDATE + name, source.MAX_SOURCE))}
                for name in source.FILES],
            "outputs": {
                source.PATCH: {"before": _pin(reader.read(source.PATCH, source.MAX_SOURCE))},
                source.LOCK: {"before": _pin(reader.read(source.LOCK, 64 * 1024))}}}
    finally:
        reader.close()


def inspect(pool: WorkspacePool, attempt_id: str, recorded_path: str,
            request: bytes, *, metadata: MetadataGit | None = None,
            task_id=None, authorize=None) -> dict:
    """Inventory a supervisor-owned checkout after validating the closed request.

    Only request bytes are caller supplied. Registry authority is the supervisor's
    connection and attempt, as for the separate pinned transform operation.
    Re-read all fixed inputs and re-observe the lease before returning any pins.
    Refusal releases the reservation and returns no partial inventory.
    """
    try:
        identity = _request(request)
        with source_checkout.hold(pool, attempt_id, recorded_path, metadata=metadata,
                                  task_id=task_id, authorize=authorize) as held:
            source._require(identity == {"root": str(held.root), "head": held.head,
                                         "generation": held.generation})
            observed = _snapshot(held.root)
            held()
            source._require(_snapshot(held.root) == observed)
            held()
            receipt = {
                "result": "inventoried", "writes": False, "checkout": identity,
                **observed,
                "missing": ["outputs." + name + ".after"
                            for name in (source.PATCH, source.LOCK)]}
        return receipt
    except Exception:
        raise source.Refused("Source inventory refused") from None
