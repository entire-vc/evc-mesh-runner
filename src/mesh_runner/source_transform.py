"""Prepare and apply a pinned public-source diff without executing source.

This is a source-only library boundary. It is not a CLI,
installation admission, source inventory, or an executable replacement for a
previously rejected command. A trusted caller supplies the observed checkout
identity and repeatable lease observation. No installed observer is supplied
here. The two-file writer uses cooperative advisory locks, not a crash-safe
transaction or protection from hostile same-uid writers.
"""

from __future__ import annotations

import difflib
import fcntl
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import tarfile
from dataclasses import dataclass
from collections.abc import Callable


COMMIT = "938b777722a8c3d2cd3c1f408015328d46e73122"
ARCHIVE = "build/native-confinement-source/upstream.tar.gz"
PREFIX = f"codex-{COMMIT}/"
FILES = ("codex-rs/core/src/client.rs", "codex-rs/core/src/client_tests.rs")
CANDIDATE = "build/native-confinement-source/request-validation/"
PATCH = "patches/codex/startup-request-ceiling.patch"
LOCK = "patches/codex/source-lock.json"
MAX_SOURCE = 2 * 1024 * 1024
MAX_ARCHIVE = 32 * 1024 * 1024
MAX_TAR = 256 * 1024 * 1024


class Refused(ValueError):
    """Fixed, value-free refusal, including for unexpected I/O failures."""


def _require(condition: bool) -> None:
    if not condition:
        raise Refused("Source transform refused")


def _object(value: object, keys: set[str]) -> dict:
    _require(type(value) is dict and set(value) == keys)
    return value


def _pairs(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        _require(key not in result)
        result[key] = value
    return result


def _json(raw: bytes) -> dict:
    def reject_constant(_value: str) -> None:
        raise Refused("Source transform refused")

    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs,
                       parse_constant=reject_constant)
    _require(type(value) is dict)
    return value


def _pin(value: object) -> dict:
    pin = _object(value, {"bytes", "sha256"})
    _require(type(pin["bytes"]) is int and 0 <= pin["bytes"] <= MAX_TAR)
    _require(type(pin["sha256"]) is str
             and re.fullmatch("[0-9a-f]{64}", pin["sha256"]) is not None)
    return pin


def _matches(raw: bytes, pin: dict) -> None:
    _require(len(raw) == pin["bytes"]
             and hashlib.sha256(raw).hexdigest() == pin["sha256"])


class _Reader:
    def __init__(self, root: Path):
        _require(root.is_absolute() and root == root.resolve())
        self.fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)

    def close(self) -> None:
        os.close(self.fd)

    def open(self, name: str, *, writable: bool = False) -> int:
        # All names are fixed by this module; none come from the manifest.
        current = os.dup(self.fd)
        try:
            parts = name.split("/")
            for part in parts[:-1]:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                dir_fd=current)
                os.close(current)
                current = child
            flags = os.O_RDWR if writable else os.O_RDONLY
            return os.open(parts[-1], flags | os.O_NOFOLLOW | os.O_NONBLOCK,
                           dir_fd=current)
        finally:
            os.close(current)

    def read(self, name: str, limit: int) -> bytes:
        fd = self.open(name)
        try:
            return _read_fd(fd, limit)
        finally:
            os.close(fd)


def _read_fd(fd: int, limit: int) -> bytes:
    before = os.fstat(fd)
    _require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
             and before.st_size <= limit)
    raw = os.pread(fd, limit + 1, 0)
    after = os.fstat(fd)
    # Reading may update atime; all other inode metadata must stay stable.
    fields = ("st_dev", "st_ino", "st_mode", "st_nlink", "st_uid",
              "st_gid", "st_size", "st_mtime_ns", "st_ctime_ns")
    _require(all(getattr(before, field) == getattr(after, field)
                 for field in fields) and len(raw) == before.st_size)
    return raw


@dataclass(frozen=True)
class Prepared:
    patch: bytes
    lock: bytes

    def receipt(self) -> dict:
        return {"result": "prepared", "writes": False, "outputs": [
            {"path": path, "bytes": len(raw),
             "sha256": hashlib.sha256(raw).hexdigest()}
            for path, raw in ((PATCH, self.patch), (LOCK, self.lock))
        ]}


def prepare(root: Path, manifest: bytes, *, observed_head: str,
            observed_generation: str) -> Prepared:
    """Validate complete pins and calculate two outputs; never apply them.

    The observed identity is an input from a trusted supervisor, not
    caller-controlled manifest authority. No source path, URL, shell, or code
    is accepted from a manifest. Missing pins refuse before opening the root.
    """
    return _prepare(root, manifest, observed_head=observed_head,
                    observed_generation=observed_generation,
                    operation="codex-request-patch-plan-v1")


def _checkout_identity(value: object) -> dict:
    identity = _object(value, {"root", "head", "generation"})
    root = identity["root"]
    _require(type(root) is str and "\0" not in root
             and Path(root).is_absolute() and str(Path(root)) == root
             and ".." not in Path(root).parts)
    _require(type(identity["head"]) is str
             and re.fullmatch("[0-9a-f]{40}", identity["head"]) is not None)
    _require(type(identity["generation"]) is str
             and 0 < len(identity["generation"]) <= 128)
    return identity


def _manifest(manifest: bytes, *, derivation: bool = False) -> dict:
    _require(type(manifest) is bytes and len(manifest) <= 16 * 1024)
    data = _object(_json(manifest), {"version", "operation", "checkout",
                                   "archive", "files", "outputs"})
    _require(type(data["version"]) is int and data["version"] == 1)
    operations = (("codex-request-patch-derive-v1",) if derivation else
                  ("codex-request-patch-plan-v1", "codex-request-patch-apply-v1"))
    _require(data["operation"] in operations)
    _checkout_identity(data["checkout"])
    _pin(data["archive"])
    _require(type(data["files"]) is list and len(data["files"]) == len(FILES))
    for item, name in zip(data["files"], FILES):
        _object(item, {"path", "base", "candidate"})
        _require(item["path"] == name)
        _pin(item["base"])
        _pin(item["candidate"])
    outputs = _object(data["outputs"], {PATCH, LOCK})
    for output in outputs.values():
        _object(output, {"before"} if derivation else {"before", "after"})
        _pin(output["before"])
        if not derivation:
            _pin(output["after"])
    return data


def validate(manifest: bytes) -> str:
    """Check the complete closed schema without filesystem or registry I/O."""
    try:
        return _manifest(manifest)["operation"]
    except Exception:
        raise Refused("Source transform refused") from None


def _bases(archive: bytes) -> dict[str, bytes]:
    with gzip.GzipFile(fileobj=io.BytesIO(archive)) as compressed:
        unpacked = compressed.read(MAX_TAR + 1)
    _require(len(unpacked) <= MAX_TAR)
    bases = {}
    with tarfile.open(fileobj=io.BytesIO(unpacked), mode="r:") as source:
        for member in source:
            if member.name not in {PREFIX + name for name in FILES}:
                continue
            _require(member.name not in bases and member.isfile()
                     and member.size <= MAX_SOURCE)
            stream = source.extractfile(member)
            _require(stream is not None)
            with stream:
                raw = stream.read(MAX_SOURCE + 1)
            _require(len(raw) == member.size)
            bases[member.name] = raw
    _require(set(bases) == {PREFIX + name for name in FILES})
    return bases


def _prepare(root: Path, manifest: bytes, *, observed_head: str,
             observed_generation: str, operation: str) -> Prepared:
    try:
        data = _manifest(manifest)
        _require(data["operation"] == operation)
        prepared = _calculate(root, data, observed_head=observed_head,
                              observed_generation=observed_generation)
        _matches(prepared.patch, data["outputs"][PATCH]["after"])
        _matches(prepared.lock, data["outputs"][LOCK]["after"])
        return prepared
    except Exception:
        raise Refused("Source transform refused") from None


def _calculate(root: Path, data: dict, *, observed_head: str,
               observed_generation: str) -> Prepared:
    """Render from an already validated input schema; never write files."""
    reader = None
    try:
        identity = data["checkout"]
        _require(identity == {"root": str(root), "head": observed_head,
                              "generation": observed_generation})
        outputs = data["outputs"]

        reader = _Reader(root)
        archive = reader.read(ARCHIVE, MAX_ARCHIVE)
        _matches(archive, data["archive"])
        bases = _bases(archive)

        preimages = {PATCH: reader.read(PATCH, MAX_SOURCE),
                     LOCK: reader.read(LOCK, 64 * 1024)}
        for name, raw in preimages.items():
            _matches(raw, outputs[name]["before"])
        lock = _json(preimages[LOCK])
        _require(lock["commit"] == COMMIT and lock["production_ready"] is False
                 and lock["source_archive_sha256"] == data["archive"]["sha256"])
        entries = lock["patches"]
        _require(type(entries) is list and len(entries) == 2)
        entry = _object(entries[1], {"path", "sha256", "files"})
        _require(entry["path"] == Path(PATCH).name
                 and entry["sha256"] == outputs[PATCH]["before"]["sha256"])
        _require(type(entry["files"]) is list and len(entry["files"]) == len(FILES))
        chunks = []
        for item, previous, name in zip(data["files"], entry["files"], FILES):
            _object(previous, {"path", "base_sha256", "patched_sha256"})
            _require(previous["path"] == name
                     and previous["base_sha256"] == item["base"]["sha256"])
            old = bases[PREFIX + name]
            new = reader.read(CANDIDATE + name, MAX_SOURCE)
            _matches(old, item["base"])
            _matches(new, item["candidate"])
            _require(old.endswith(b"\n") and new.endswith(b"\n"))
            # Git counts LF-delimited lines, including any embedded CR or
            # Unicode separators. Both inputs have a required final LF.
            chunks.extend(difflib.unified_diff(
                [line + "\n" for line in old.decode("utf-8").split("\n")[:-1]],
                [line + "\n" for line in new.decode("utf-8").split("\n")[:-1]],
                fromfile="a/" + name, tofile="b/" + name))
            previous["patched_sha256"] = item["candidate"]["sha256"]
        patch = "".join(chunks).encode("utf-8")
        entry["sha256"] = hashlib.sha256(patch).hexdigest()
        new_lock = (json.dumps(lock, indent=2) + "\n").encode("utf-8")
        _require(len(patch) <= MAX_SOURCE and len(new_lock) <= 64 * 1024)
        return Prepared(patch, new_lock)
    except Exception:
        raise Refused("Source transform refused") from None
    finally:
        if reader is not None:
            reader.close()


def _write_fd(fd: int, raw: bytes, known: dict[int, bytes]) -> None:
    offset = 0
    while offset < len(raw):
        count = os.pwrite(fd, raw[offset:], offset)
        _require(count > 0)
        # Track each successful kernel write, including a partial write before
        # an error. Recovery must not overwrite independently changed bytes.
        known[fd] = known[fd][:offset] + raw[offset:offset + count] + known[fd][offset + count:]
        offset += count
    os.ftruncate(fd, len(raw))
    known[fd] = raw
    os.fsync(fd)


def _output_receipt(result: str, outputs: dict[str, bytes]) -> dict:
    return {"result": result, "writes": True, "outputs": [
        {"path": name, "bytes": len(raw),
         "sha256": hashlib.sha256(raw).hexdigest()}
        for name, raw in outputs.items()]}


def _paths_bound(root: Path, reader: _Reader, handles: dict,
                 initial: dict) -> None:
    _require(root == root.resolve())
    root_stat = root.stat(follow_symlinks=False)
    held_stat = os.fstat(reader.fd)
    _require((root_stat.st_dev, root_stat.st_ino)
             == (held_stat.st_dev, held_stat.st_ino))
    for name, fd in handles.items():
        path_fd = reader.open(name)
        try:
            held, current = os.fstat(fd), os.fstat(path_fd)
            _require(stat.S_ISREG(held.st_mode) and held.st_nlink == 1)
            for field in ("st_dev", "st_ino", "st_mode", "st_uid", "st_gid", "st_nlink"):
                _require(getattr(held, field) == getattr(current, field)
                         == getattr(initial[name], field))
        finally:
            os.close(path_fd)


def apply(root: Path, manifest: bytes, *,
          observe: Callable[[], tuple[str, str]]) -> dict:
    """Apply only the two pinned outputs under an externally held lease.

    ``observe`` belongs to the trusted supervisor, never to manifest input.
    It must refuse when that supervisor no longer holds the checkout lease.
    Before-effects refusals raise a fixed error. A caught write failure returns
    ``restored`` only after both preimages are read back; otherwise it returns
    ``incomplete``. Process death can leave a partial pair: this API provides
    neither crash recovery nor an atomic two-file filesystem commit.
    """
    reader = None
    handles = {}
    initial = {}
    before = {}
    known = {}
    touched = []
    try:
        identity = observe()
        _require(type(identity) is tuple and len(identity) == 2)
        planned = _prepare(root, manifest, observed_head=identity[0],
                           observed_generation=identity[1],
                           operation="codex-request-patch-apply-v1")
        reader = _Reader(root)
        for name in (PATCH, LOCK):
            fd = reader.open(name, writable=True)
            handles[name] = fd
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            before[name] = _read_fd(fd, MAX_SOURCE if name == PATCH else 64 * 1024)
            known[fd] = before[name]
            initial[name] = os.fstat(fd)
            _matches(before[name], _json(manifest)["outputs"][name]["before"])
        # Revalidate the complete source/preimage set after acquiring both
        # output locks, before the first effect. The held output FDs must still
        # be exactly the paths that this validation read.
        _require(observe() == identity)
        repeated = _prepare(root, manifest, observed_head=identity[0],
                            observed_generation=identity[1],
                            operation="codex-request-patch-apply-v1")
        _require(repeated == planned)
        outputs = {PATCH: planned.patch, LOCK: planned.lock}
        expected = dict(before)
        data = _json(manifest)

        def recheck() -> None:
            _require(observe() == identity)
            _paths_bound(root, reader, handles, initial)
            _matches(reader.read(ARCHIVE, MAX_ARCHIVE), data["archive"])
            for item, name in zip(data["files"], FILES):
                _matches(reader.read(CANDIDATE + name, MAX_SOURCE), item["candidate"])
            for name, raw in expected.items():
                _require(_read_fd(handles[name], MAX_SOURCE) == raw)

        for name, raw in outputs.items():
            recheck()
            touched.append(name)
            _write_fd(handles[name], raw, known)
            expected[name] = raw
        recheck()
        return _output_receipt("applied", outputs)
    except Exception:
        if not touched:
            raise Refused("Source transform refused") from None
        try:
            _paths_bound(root, reader, handles, initial)
            for name, fd in handles.items():
                _require(_read_fd(fd, MAX_SOURCE) == known[fd])
            for name in reversed(touched):
                raw = before[name]
                if _read_fd(handles[name], MAX_SOURCE) != raw:
                    _write_fd(handles[name], raw, known)
            for name, raw in before.items():
                _require(_read_fd(handles[name], MAX_SOURCE) == raw)
            _paths_bound(root, reader, handles, initial)
            return _output_receipt("restored", before)
        except Exception:
            return {"result": "incomplete", "writes": True, "outputs": [],
                    "reason": "Source transform incomplete"}
    finally:
        for fd in handles.values():
            os.close(fd)
        if reader is not None:
            reader.close()
