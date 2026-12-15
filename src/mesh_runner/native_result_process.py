"""Read-only, local process incarnation checks; never signal or mutate a process.

snapshot(pid) returns JSON containing only platform, pid, uid, birth and an
actual executable-content SHA-256. validate(value) checks the transport schema
without assuming the receiver's platform/UID. verify(value) requires an exact
fresh local snapshot, including local ownership and a live, non-zombie process.

This does NOT authenticate a native session, source file or operator. A trusted
operator must separately enroll that mapping. Birth checks bound PID reuse;
they do not make a later action atomic or detect exec of identical bytes. The
caller must register kernel exit/exec observation with checks around enrollment
and handle its events before trusting this identity for subsequent source reads.
No executable path, command, argv, file contents or underlying OS errors escape.
"""
from __future__ import annotations

import os
import re
import sys

from .native_result_ledger import Refused
from .platform_boundary import PlatformBoundary, ProcessIdentityError, default_platform


_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_BOOT_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\Z")


def _integer(value, low, high):
    return type(value) is int and low <= value <= high


def _fields(value, names):
    if type(value) is not dict or set(value) != set(names):
        raise Refused("invalid process identity fields")


def validate(value):
    """Return a fresh strict JSON value, without local runtime assumptions."""
    _fields(value, ("platform", "pid", "uid", "birth", "executable_sha256"))
    platform = value["platform"]
    if type(platform) is not str or platform not in ("darwin", "linux"):
        raise Refused("unsupported process identity platform")
    if not _integer(value["pid"], 1, 2**31 - 1):
        raise Refused("invalid process PID")
    if not _integer(value["uid"], 0, 2**32 - 1):
        raise Refused("invalid process UID")
    digest = value["executable_sha256"]
    if type(digest) is not str or not _SHA256.fullmatch(digest):
        raise Refused("invalid process executable digest")
    birth = value["birth"]
    if platform == "darwin":
        _fields(birth, ("tv_sec", "tv_usec"))
        if (not _integer(birth["tv_sec"], 1, 2**64 - 1)
                or not _integer(birth["tv_usec"], 0, 999999)):
            raise Refused("invalid process birth")
    else:
        _fields(birth, ("start_ticks", "boot_id"))
        if (not _integer(birth["start_ticks"], 0, 2**64 - 1)
                or type(birth["boot_id"]) is not str
                or not _BOOT_ID.fullmatch(birth["boot_id"])):
            raise Refused("invalid process birth")
    return {"platform": platform, "pid": value["pid"], "uid": value["uid"],
            "birth": dict(birth), "executable_sha256": digest}


def snapshot(pid, *, platform: PlatformBoundary | None = None):
    """Snapshot a currently owned live process; all failures are scrubbed."""
    if not _integer(pid, 1, 2**31 - 1):
        raise Refused("invalid process PID")
    if platform is None and sys.platform not in ("darwin", "linux"):
        raise Refused("unsupported process identity platform")
    try:
        boundary = platform or default_platform(sys.platform)
        return validate(boundary.process_incarnation(pid))
    except Refused:
        raise
    except ProcessIdentityError as exc:
        raise Refused(str(exc)) from None
    except (OSError, ValueError, UnicodeError, AttributeError, OverflowError):
        raise Refused("process identity unavailable") from None


def verify(value):
    """Return the identity only if an exact fresh, locally owned match exists."""
    expected = validate(value)
    if expected["platform"] != sys.platform or expected["uid"] != os.getuid():
        raise Refused("process identity is not local and owned")
    if snapshot(expected["pid"]) != expected:
        raise Refused("process identity mismatch")
    return expected
