"""Process start-time stamps for PID-reuse detection across restarts."""
from __future__ import annotations

import subprocess
import sys

if __package__:
    from .platform_boundary import (
        STAMP_V2 as STAMP_V2,
        PlatformBoundary,
        darwin_process_start,
        default_platform,
        format_stamp_v2,
        linux_process_start,
    )
else:
    from platform_boundary import (
        STAMP_V2 as STAMP_V2,
        PlatformBoundary,
        darwin_process_start,
        default_platform,
        format_stamp_v2,
        linux_process_start,
    )


def _format_v2(seconds: int, micros: int) -> str:
    return format_stamp_v2(seconds, micros)


def _darwin_start(pid: int) -> str:
    return darwin_process_start(pid)


def _linux_start(pid: int, proc_root: str = "/proc") -> str:
    return linux_process_start(pid, proc_root=proc_root)


def legacy_stamp(pid: int) -> str:
    """Start time as `ps` prints it (one-second precision); the pre-v2 stamp format."""
    if pid <= 0:
        return ""
    res = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True)
    return res.stdout.strip()


def precise_stamp(pid: int, *, platform: PlatformBoundary | None = None) -> str:
    """Sub-second start time as `v2:<seconds>.<microseconds>`, or "" when it cannot be read."""
    return (platform or default_platform(sys.platform)).precise_stamp(pid)


def proc_stamp(pid: int) -> str:
    """Start time of a process, to tell our process from a reused pid. Sub-second when the
    platform allows it (a pid reused within the same second still differs); otherwise the
    legacy `ps` string."""
    if pid <= 0:
        return ""
    return precise_stamp(pid) or legacy_stamp(pid)
