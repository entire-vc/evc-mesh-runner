"""One-shot public-source requests consumed by the ordinary supervisor tick.

Disabled unless enabled at supervisor startup and an exact, finite operator
permit is present in its private activation channel. The
request selects a closed stage and public input pins; it supplies no registry,
executable, admission or environment authority. Permits are operator records of
separate decisions, not a way for a requester to grant itself permission.

Claims are durable before dispatch. An interrupted claim is terminal/incomplete,
never an automatic apply retry. Runtime checks bind the cooperative installed
release and interpreter; they do not prove already-loaded bytecode, a hostile
same-uid process, the complete native capability inventory, or installed guard
admission. Preparing this module does not activate any operation.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import time
from urllib.parse import urlsplit

from . import source_authority, source_inventory, source_operation, source_transform as source
from . import workspace_requests as spool
from .adapters.base import precise_stamp
from .source_git import MetadataGit


MODULES = ("source_requests", "source_git", "source_checkout", "source_inventory",
           "source_operation", "source_transform", "workspace", "workspace_requests",
           "store", "runner", "config", "source_authority", "adapters/base")
_FIELDS = {"version", "agent", "task", "attempt", "recorded_path", "request_sha256",
           "operation", "created", "expires", "admission", "runtime"}
_OPERATIONS = {"codex-request-source-inventory-v1", "codex-request-patch-derive-v1",
               "codex-request-patch-plan-v1", "codex-request-patch-apply-v1"}
_APPLY = "codex-request-patch-apply-v1"
_SPOOL = "source-preparation-requests"


def encode(value) -> bytes:
    return json.dumps(value, sort_keys=True, allow_nan=False).encode("ascii")


def _require(condition):
    if not condition:
        raise ValueError("Source request refused")


def _sha(value):
    _require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None)


def _schema(raw: bytes) -> dict:
    _require(type(raw) is bytes and len(raw) <= spool.MAX_BYTES)
    value = source._json(raw)
    _require(type(value) is dict and value.get("operation") in _OPERATIONS)
    if value["operation"] == "codex-request-source-inventory-v1":
        source_inventory._request(raw)
    elif value["operation"] == "codex-request-patch-derive-v1":
        source._manifest(raw, derivation=True)
    else:
        source.validate(raw)
    _require(encode(value) == raw)
    return value


def submit(state: Path, agent: str, request: dict) -> dict:
    """Publish only a closed request. No permit, SQL or source operation here."""
    try:
        raw = encode(request)
        _schema(raw)
        digest = hashlib.sha256(raw).hexdigest()
        path = spool.directory(state, agent, _SPOOL) / (digest + ".json")
        spool._publish(path, request)
        return {"sha256": digest, "path": str(path)}
    except Exception:
        raise ValueError("Source request refused") from None


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_uid,
            info.st_gid, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _read(path: Path, limit: int, *, private=False) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        _require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                 and 0 <= before.st_size <= limit)
        if private:
            _require(before.st_uid == os.getuid() and not before.st_mode & 0o077)
        chunks, remaining = [], before.st_size + 1
        while remaining:
            chunk = os.read(fd, min(remaining, 1024 * 1024))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        _require(len(raw) == before.st_size
                 and _identity(os.fstat(fd)) == _identity(before)
                 and _identity(path.stat(follow_symlinks=False)) == _identity(before))
        return raw
    finally:
        os.close(fd)


def _url(value):
    _require(type(value) is str and 0 < len(value) <= 1024)
    parsed = urlsplit(value)
    _require(parsed.scheme == "https" and parsed.hostname
             and not parsed.username and not parsed.password and not parsed.query)


def _permit(value, agent):
    _require(type(value) is dict)
    fields = _FIELDS | ({"write_admission"} if value.get("operation") == _APPLY else set())
    _require(set(value) == fields)
    _require(type(value["version"]) is int and value["version"] == 1
             and value["agent"] == agent and value["operation"] in _OPERATIONS)
    for key in ("agent", "task", "attempt", "recorded_path"):
        _require(type(value[key]) is str and 0 < len(value[key]) <= 4096
                 and "\0" not in value[key])
    path = Path(value["recorded_path"])
    _require(path.is_absolute() and str(path) == value["recorded_path"]
             and ".." not in path.parts)
    _sha(value["request_sha256"])
    _require(type(value["created"]) is int and type(value["expires"]) is int
             and 0 < value["expires"] - value["created"] <= spool.MAX_TTL
             and value["created"] <= time.time() < value["expires"])
    _url(value["admission"])
    if value["operation"] == _APPLY:
        _url(value["write_admission"])


def _process(value, *, current=True):
    _require(type(value) is dict and set(value) == {
        "interpreter", "argv_sha256", "cwd", "modules", "git", "process"})
    process = value["process"]
    _require(type(process) is dict and set(process) == {"pid", "start"}
             and type(process["pid"]) is int and process["pid"] > 0
             and type(process["start"]) is str
             and re.fullmatch(r"v2:[1-9][0-9]*\.[0-9]{6}", process["start"]))
    _require(not current or process["pid"] == os.getpid())
    # No legacy ps fallback and no missing-read acceptance on this boundary.
    _require(precise_stamp(process["pid"]) == process["start"])


def _runtime(value):
    _process(value)
    _sha(value["argv_sha256"])
    _require(hashlib.sha256(encode(sys.orig_argv)).hexdigest() == value["argv_sha256"]
             and value["cwd"] == str(Path.cwd().resolve()))
    interpreter = value["interpreter"]
    _require(type(interpreter) is dict and set(interpreter) == {"path", "sha256"}
             and interpreter["path"] == str(Path(sys.executable).resolve()))
    _sha(interpreter["sha256"])
    _require(hashlib.sha256(_read(Path(interpreter["path"]), 64 * 1024 * 1024)).hexdigest()
             == interpreter["sha256"])
    modules = value["modules"]
    _require(type(modules) is dict and set(modules) == set(MODULES))
    root = Path(__file__).resolve().parent
    for name in MODULES:
        _sha(modules[name])
        _require(hashlib.sha256(_read(root / (name + ".py"), 4 * 1024 * 1024)).hexdigest()
                 == modules[name])
    git = value["git"]
    _require(type(git) is dict and set(git) == {"path", "sha256"}
             and type(git["path"]) is str)
    metadata = MetadataGit(Path(git["path"]), git["sha256"])
    metadata._observe()
    return metadata


def _receipt(path, value):
    # Publication is exclusive; a completed request is immutable.
    _require(spool._publish(path.with_suffix(".receipt"), value))
    return value


def consume(runner) -> dict | None:
    """Handle at most one exact permitted request; default is zero I/O."""
    if getattr(runner.cfg, "source_preparation_enabled", False) is not True:
        return None
    permits = source_authority.load(runner.cfg.state_dir)
    if type(permits) is not list or not 0 < len(permits) <= 8:
        return None
    for configured in permits:
        try:
            permit = copy.deepcopy(configured)
            _permit(permit, runner.agent.name)
            _require(runner.pool.owner == runner.agent.name)
            metadata = _runtime(permit["runtime"])

            def authorize():
                _permit(permit, runner.agent.name)
                _require(runner.cfg.source_preparation_enabled is True
                         and permit in source_authority.load(runner.cfg.state_dir))
                _runtime(permit["runtime"])

            root = spool.directory(runner.cfg.state_dir, runner.agent.name, _SPOOL)
            path = root / (permit["request_sha256"] + ".json")
            if not path.exists() or path.with_suffix(".receipt").exists():
                continue
        except Exception:
            continue
        is_apply = permit["operation"] == _APPLY
        claimed = False
        try:
            # A prior claim may have crashed at any point, even after writing.
            if not spool._publish(path.with_suffix(".claim"),
                                  {"request": permit["request_sha256"]}):
                return _receipt(path, {"result": "incomplete", "writes": is_apply,
                                       "reason": "Source request incomplete"})
            claimed = True
            raw = _read(path, spool.MAX_BYTES, private=True)
            _require(hashlib.sha256(raw).hexdigest() == permit["request_sha256"])
            request = _schema(raw)
            _require(request["operation"] == permit["operation"]
                     and request["checkout"]["root"] == permit["recorded_path"])
            authorize()
            kwargs = {"metadata": metadata, "task_id": permit["task"], "authorize": authorize}
            args = (runner.pool, permit["attempt"], permit["recorded_path"], raw)
            if permit["operation"] == "codex-request-source-inventory-v1":
                result = source_inventory.inspect(*args, **kwargs)
            elif permit["operation"] == "codex-request-patch-derive-v1":
                result = source_operation.derive(*args, **kwargs)
            else:
                result = source_operation.run(*args, **kwargs)
            return _receipt(path, result)
        except Exception:
            # Never include raw errors, responses, inputs, runtime or permits.
            # Once apply might have entered dispatch, report conservatively.
            result = {"result": "incomplete" if is_apply else "refused",
                      "writes": is_apply, "reason": "Source request incomplete" if is_apply
                      else "Source request refused"}
            if claimed:
                try:
                    return _receipt(path, result)
                except Exception:
                    pass
            return result
    return None
