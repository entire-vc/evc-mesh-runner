"""Private operator activation channel, re-read by the running supervisor.

This file records separate admissions; creating it does not supply those decisions.
It is not a lane request interface. The trust model excludes a hostile same-uid
process or root. Provision/withdraw replace only this channel, never source files.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import uuid

DIRECTORY = "source-preparation-authority"
FILE = "permits.json"
MAX_BYTES = 65536


def _require(ok):
    if not ok:
        raise ValueError("Source authority refused")


def _encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False).encode("ascii")


def _decode(raw):
    from .source_transform import _json
    _require(type(raw) is bytes and len(raw) <= MAX_BYTES)
    value = _json(raw)
    _require(type(value) is dict and set(value) == {"version", "permits"}
             and type(value["version"]) is int and value["version"] == 1
             and type(value["permits"]) is list and len(value["permits"]) <= 8
             and all(type(v) is dict for v in value["permits"])
             and _encode(value) == raw)
    return value["permits"]


@contextmanager
def _directory(state: Path, *, create=False):
    # The state root is trusted supervisor configuration, not a requester path.
    root = Path(state).resolve(strict=True)
    parent = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    fd = None
    try:
        if create:
            try:
                os.mkdir(DIRECTORY, 0o700, dir_fd=parent)
            except FileExistsError:
                pass
        fd = os.open(DIRECTORY, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                     dir_fd=parent)
        info = os.fstat(fd)
        _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
                 and stat.S_IMODE(info.st_mode) == 0o700)
        yield fd
        current = os.stat(DIRECTORY, dir_fd=parent, follow_symlinks=False)
        _require((info.st_dev, info.st_ino) == (current.st_dev, current.st_ino))
    finally:
        if fd is not None:
            os.close(fd)
        os.close(parent)


def load(state: Path) -> list[dict]:
    """Missing or unsafe activation fails closed; no static-config fallback."""
    from .source_requests import _identity
    try:
        with _directory(state) as parent:
            fd = os.open(FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
            try:
                before = os.fstat(fd)
                _require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                         and before.st_uid == os.getuid()
                         and stat.S_IMODE(before.st_mode) == 0o600
                         and 0 < before.st_size <= MAX_BYTES)
                raw = b""
                while len(raw) <= before.st_size:
                    chunk = os.read(fd, before.st_size + 1 - len(raw))
                    if not chunk:
                        break
                    raw += chunk
                _require(len(raw) == before.st_size
                         and _identity(os.fstat(fd)) == _identity(before)
                         and _identity(os.stat(FILE, dir_fd=parent, follow_symlinks=False))
                         == _identity(before))
                result = _decode(raw)
            finally:
                os.close(fd)
        return result
    except Exception:
        return []


def provision(state: Path, permits: list[dict]) -> dict:
    """Operator-only atomic activation; an empty list withdraws all permits.

    The operator runs as the supervisor uid after independent observation and
    exact operation admission. The consumer repeats all checks on each use.
    """
    from .source_requests import _permit, _process
    try:
        raw = _encode({"version": 1, "permits": permits})
        _decode(raw)
        for permit in permits:
            _permit(permit, permit.get("agent"))
            _process(permit["runtime"], current=False)
        with _directory(state, create=True) as parent:
            temporary = "." + uuid.uuid4().hex
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, FILE, src_dir_fd=parent, dst_dir_fd=parent)
                os.fsync(parent)
            finally:
                try:
                    os.unlink(temporary, dir_fd=parent)
                except FileNotFoundError:
                    pass
        return {"result": "provisioned", "permits": len(permits), "writes": True,
                "sha256": hashlib.sha256(raw).hexdigest()}
    except Exception:
        raise ValueError("Source authority refused") from None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("operation", choices=("activate", "withdraw"))
    args = parser.parse_args(argv)
    try:
        permits = [] if args.operation == "withdraw" else _decode(
            sys.stdin.buffer.read(MAX_BYTES + 1))
        print(json.dumps(provision(args.state_dir, permits), sort_keys=True))
        return 0
    except Exception:
        print('{"result": "refused", "reason": "Source authority refused"}')
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
