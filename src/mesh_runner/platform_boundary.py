"""OS-specific platform boundary for Darwin and Linux hosts (pure stdlib leaf)."""
from __future__ import annotations

import ctypes
import ctypes.util
from dataclasses import dataclass
import errno
import fcntl
from functools import lru_cache
import hashlib
import os
from pathlib import Path
import re
import socket
import stat
import struct
import subprocess
import sys
from typing import Any, Callable, Protocol, runtime_checkable


STAMP_V2 = "v2:"

SZOMB = 5                       # <sys/proc.h>: p_stat of a zombie
_KINFO_PROC_SIZE = 648          # sizeof(struct kinfo_proc) on 64-bit Darwin
_P_STAT = 36                    # extern_proc: p_un (16), p_vmspace (8), p_sigacts (8), p_flag (4), p_stat
_P_PID = 40                     # ... then 3 bytes of padding and p_pid

KERN_PROCARGS2 = (1, 49)        # CTL_KERN, KERN_PROCARGS2 (macOS)

_MAX_EXECUTABLE = 512 * 1024 * 1024
_SWAP_FIELD = re.compile(r"(total|used|free)\s*=\s*([0-9]+(?:[.,][0-9]+)?)\s*([KMGT]?)", re.I)
_UNIT_MB = {"": 1.0 / (1024 * 1024), "K": 1.0 / 1024, "M": 1.0, "G": 1024.0, "T": 1024.0 * 1024}


class PlatformError(RuntimeError):
    """Base error for platform boundary operations."""


class UnsupportedPlatformError(PlatformError, NotImplementedError):
    """Raised when a required OS primitive is unavailable on the current platform."""


class ProcessIdentityError(PlatformError, ValueError):
    """Scrubbed failure reading local process incarnation metadata."""


class AclCheckError(PlatformError, ValueError):
    """Anchor ACL inspection failed or is unsupported on the current platform."""


def format_stamp_v2(seconds: int, micros: int) -> str:
    return f"{STAMP_V2}{seconds}.{micros:06d}"


@lru_cache(maxsize=1)
def _darwin_libc():
    return ctypes.CDLL(ctypes.util.find_library("c") or "libc.dylib", use_errno=True)


def darwin_process_start(pid: int) -> str:
    """kinfo_proc.kp_proc.p_starttime via sysctl kern.proc.pid.

    Layout (<sys/sysctl.h>, <sys/proc.h>): ``struct kinfo_proc`` starts with ``struct extern_proc
    kp_proc``, whose first member is ``union p_un { struct { proc *__p_forw, *__p_back } p_st1;
    struct timeval __p_starttime; }``. On 64-bit Darwin that timeval sits at offset 0: int64 tv_sec,
    then int32 tv_usec (suseconds_t).
    """
    libc = _darwin_libc()
    mib = (ctypes.c_int * 4)(1, 14, 1, pid)          # CTL_KERN, KERN_PROC, KERN_PROC_PID, pid
    size = ctypes.c_size_t(0)
    if libc.sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0 or size.value < 16:
        return ""
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value < 16:
        return ""
    seconds = int.from_bytes(buf.raw[0:8], "little", signed=True)
    micros = int.from_bytes(buf.raw[8:12], "little", signed=True)
    if seconds <= 0 or not 0 <= micros < 1_000_000:
        return ""
    return format_stamp_v2(seconds, micros)


def linux_process_start(pid: int, proc_root: str = "/proc") -> str:
    """starttime (clock ticks since boot, field 22 of stat) plus the boot time."""
    with open(f"{proc_root}/{pid}/stat") as fh:
        rest = fh.read().rsplit(")", 1)[1].split()
    ticks = int(rest[19])                            # fields after the command start at field 3
    boot = 0
    with open(f"{proc_root}/stat") as fh:
        for line in fh:
            if line.startswith("btime "):
                boot = int(line.split()[1])
                break
    if boot <= 0:
        return ""
    hz = os.sysconf("SC_CLK_TCK")
    total_micros = boot * 1_000_000 + ticks * 1_000_000 // hz
    return format_stamp_v2(total_micros // 1_000_000, total_micros % 1_000_000)


def darwin_proc_group_states(mib3: int, arg: int) -> list[tuple[int, int]] | None:
    """(pid, p_stat) of every kinfo_proc that sysctl kern.proc.<mib3>.<arg> returns; None on failure."""
    libc = _darwin_libc()
    mib = (ctypes.c_int * 4)(1, 14, mib3, arg)       # CTL_KERN, KERN_PROC, KERN_PROC_PID|PGRP, arg
    size = ctypes.c_size_t(0)
    if libc.sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0:
        return None
    size = ctypes.c_size_t(size.value + 8 * _KINFO_PROC_SIZE)   # room for members that join meanwhile
    buf = ctypes.create_string_buffer(size.value)
    if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value % _KINFO_PROC_SIZE:
        return None
    raw = buf.raw[:size.value]
    return [
        (int.from_bytes(raw[i + _P_PID:i + _P_PID + 4], "little", signed=True), raw[i + _P_STAT])
        for i in range(0, len(raw), _KINFO_PROC_SIZE)
    ]


def linux_proc_state(pid: str, proc_root: str = "/proc") -> tuple[str, int] | None:
    """(state, pgrp) from /proc/<pid>/stat; None when the process is gone or the line unreadable."""
    try:
        with open(f"{proc_root}/{pid}/stat") as fh:
            rest = fh.read().rsplit(")", 1)[1].split()
        return rest[0], int(rest[2])
    except (OSError, IndexError, ValueError):
        return None


# Apple ABI: xnu/bsd/sys/proc_info.h, struct proc_bsdinfo (MAXCOMLEN=16),
# PROC_PIDTBSDINFO=3; xnu/libsyscall/wrappers/libproc/libproc.h signatures.
class _ProcBsdInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint32) for name in (
        "flags", "status", "xstatus", "pid", "ppid", "uid", "gid", "ruid",
        "rgid", "svuid", "svgid", "reserved")]
    _fields_ += [("comm", ctypes.c_char * 16), ("name", ctypes.c_char * 32)]
    _fields_ += [(name, ctypes.c_uint32) for name in (
        "nfiles", "pgid", "pjobc", "tdev", "tpgid")]
    _fields_ += [("nice", ctypes.c_int32), ("start_sec", ctypes.c_uint64),
                 ("start_usec", ctypes.c_uint64)]


def _file_key(info: os.stat_result) -> tuple[int, int, int, int, int, int, int]:
    return (
        info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
        info.st_ctime_ns, info.st_mode, info.st_uid,
    )


def _digest_executable(fd: int) -> tuple[str, tuple[int, int, int, int, int, int, int]]:
    before = os.fstat(fd)
    if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= _MAX_EXECUTABLE:
        raise ProcessIdentityError("unreadable process executable")
    digest, size = hashlib.sha256(), 0
    while block := os.read(fd, 1024 * 1024):
        size += len(block)
        if size > _MAX_EXECUTABLE:
            raise ProcessIdentityError("process executable exceeds bound")
        digest.update(block)
    key = _file_key(before)
    if size != before.st_size or _file_key(os.fstat(fd)) != key:
        raise ProcessIdentityError("process executable changed during read")
    return digest.hexdigest(), key


def _darwin_libproc():
    if ctypes.sizeof(_ProcBsdInfo) != 136:
        raise ProcessIdentityError("unsupported process ABI")
    library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    library.proc_pidinfo.argtypes = [
        ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int,
    ]
    library.proc_pidinfo.restype = ctypes.c_int
    library.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
    library.proc_pidpath.restype = ctypes.c_int
    return library


def _darwin_bsdinfo(library: Any, pid: int) -> tuple[int, dict[str, int]]:
    info = _ProcBsdInfo()
    size = ctypes.sizeof(info)
    if library.proc_pidinfo(pid, 3, 0, ctypes.byref(info), size) != size:
        raise ProcessIdentityError("live process identity unavailable")
    # SRUN=2, SSLEEP=3, SSTOP=4; reject SIDL, SZOMB and PROC_FLAG_INEXIT.
    if info.pid != pid or info.status not in (2, 3, 4) or info.flags & 4:
        raise ProcessIdentityError("live non-zombie process required")
    if any(uid != os.getuid() for uid in (info.uid, info.ruid, info.svuid)):
        raise ProcessIdentityError("locally owned process required")
    return info.uid, {"tv_sec": info.start_sec, "tv_usec": info.start_usec}


def _darwin_proc_path(library: Any, pid: int) -> bytes:
    buffer = ctypes.create_string_buffer(4096)  # PROC_PIDPATHINFO_MAXSIZE
    length = library.proc_pidpath(pid, buffer, len(buffer))
    value = buffer.value
    if length <= 0 or length >= len(buffer) or not value.startswith(b"/"):
        raise ProcessIdentityError("process executable unavailable")
    return value


def darwin_process_incarnation(pid: int) -> dict[str, object]:
    library = _darwin_libproc()
    uid, birth = _darwin_bsdinfo(library, pid)
    path = _darwin_proc_path(library, pid)
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        digest, key = _digest_executable(fd)
        if (_darwin_proc_path(library, pid) != path or _file_key(os.stat(path)) != key
                or _darwin_bsdinfo(library, pid) != (uid, birth)):
            raise ProcessIdentityError("process identity changed during snapshot")
    finally:
        os.close(fd)
    return {
        "platform": "darwin",
        "pid": pid,
        "uid": uid,
        "birth": birth,
        "executable_sha256": digest,
    }


def _read_at(directory: int, name: str, bound: int) -> bytes:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
    try:
        data = os.read(fd, bound + 1)
        if len(data) > bound:
            raise ProcessIdentityError("process metadata exceeds bound")
        return data
    finally:
        os.close(fd)


def _linux_proc_info(directory: int, pid: int) -> tuple[int, int]:
    raw = _read_at(directory, "stat", 65536)
    # comm may contain spaces and parentheses; fields after the LAST ') ' are
    # fixed, starting at state (field 3), so starttime (field 22) is index 19.
    prefix, separator, tail = raw.rpartition(b") ")
    fields = tail.split()
    if (not separator or prefix.partition(b" (")[0] != str(pid).encode()
            or len(fields) < 20 or fields[0] not in (b"R", b"S", b"D", b"T",
                                                     b"t", b"W", b"K", b"P", b"I")):
        raise ProcessIdentityError("live non-zombie process required")
    status = _read_at(directory, "status", 65536)
    rows = [line.split()[1:] for line in status.splitlines() if line.startswith(b"Uid:")]
    if len(rows) != 1 or len(rows[0]) != 4:
        raise ProcessIdentityError("process ownership unavailable")
    if any(int(uid) != os.getuid() for uid in rows[0]):
        raise ProcessIdentityError("locally owned process required")
    return os.getuid(), int(fields[19])


def linux_process_incarnation(pid: int, proc_root: str = "/proc") -> dict[str, object]:
    directory = os.open(f"{proc_root}/{pid}", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = _linux_proc_info(directory, pid)
        fd = os.open("exe", os.O_RDONLY | os.O_NONBLOCK, dir_fd=directory)
        try:
            digest, key = _digest_executable(fd)
            if (_file_key(os.stat("exe", dir_fd=directory)) != key
                    or _linux_proc_info(directory, pid) != before):
                raise ProcessIdentityError("process identity changed during snapshot")
        finally:
            os.close(fd)
    finally:
        os.close(directory)
    with open(f"{proc_root}/sys/kernel/random/boot_id", "rb") as stream:
        boot_id = stream.read(64).strip().decode("ascii")
    return {
        "platform": "linux",
        "pid": pid,
        "uid": before[0],
        "birth": {"start_ticks": before[1], "boot_id": boot_id},
        "executable_sha256": digest,
    }


def darwin_peer_identity(sock: socket.socket) -> tuple[int, int]:
    """Darwin LOCAL_PEERPID + getpeereid(3)."""
    pid = struct.unpack("i", sock.getsockopt(0, 0x002, struct.calcsize("i")))[0]
    uid, gid = ctypes.c_uint(), ctypes.c_uint()
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.getpeereid(sock.fileno(), ctypes.byref(uid), ctypes.byref(gid)):
        raise OSError("peer_unavailable")
    return pid, uid.value


def linux_peer_identity(sock: socket.socket) -> tuple[int, int]:
    """Linux SO_PEERCRED."""
    pid, uid, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    return pid, uid


def darwin_parent_pid(pid: int) -> int | None:
    try:
        res = subprocess.run(["/bin/ps", "-o", "ppid=", "-p", str(pid)],
                             capture_output=True, text=True, timeout=2, check=True)
        return int(res.stdout.strip())
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def linux_parent_pid(pid: int, proc_root: str = "/proc") -> int | None:
    try:
        raw = Path(f"{proc_root}/{pid}/stat").read_text()
        return int(raw.rsplit(")", 1)[1].split()[1])
    except (OSError, IndexError, ValueError):
        return None


def parse_procargs2(buf: bytes) -> list[str]:
    """Extract structured argv from a ``KERN_PROCARGS2`` buffer; ``[]`` for anything malformed."""
    if len(buf) < 8:
        return []
    argc = int.from_bytes(buf[:4], "little", signed=True)
    if not 0 < argc <= 4096:
        return []
    end = buf.find(b"\0", 4)
    if end < 0:
        return []
    pos = end
    while pos < len(buf) and buf[pos] == 0:                  # padding after the exec path
        pos += 1
    out = []
    for _ in range(argc):
        stop = buf.find(b"\0", pos)
        if stop < 0:
            return []                                        # truncated: never a partial proof
        out.append(buf[pos:stop].decode("utf-8", "replace"))
        pos = stop + 1
    return out


def darwin_process_argv(pid: int) -> list[str]:
    """Structured argv via ``KERN_PROCARGS2``; ``[]`` when unavailable or malformed."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return []
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        mib = (ctypes.c_int * 3)(KERN_PROCARGS2[0], KERN_PROCARGS2[1], pid)
        size = ctypes.c_size_t(0)
        if libc.sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0 or not 0 < size.value <= 1 << 22:
            return []
        buf = ctypes.create_string_buffer(size.value)
        if libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0) != 0:
            return []
        return parse_procargs2(buf.raw[:size.value])
    except (OSError, ValueError, AttributeError):
        return []


def linux_process_argv(pid: int, proc_root: str = "/proc") -> list[str]:
    """Structured argv from ``/proc/<pid>/cmdline``; ``[]`` when unavailable or malformed."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return []
    try:
        with open(f"{proc_root}/{pid}/cmdline", "rb") as stream:
            raw = stream.read((1 << 22) + 1)
        return (
            [x.decode("utf-8", "replace") for x in raw.rstrip(b"\0").split(b"\0")]
            if raw.endswith(b"\0") and len(raw) <= 1 << 22
            else []
        )
    except OSError:
        return []


def linux_path_has_open_fd(path: Path, proc_root: str = "/proc") -> bool | None:
    """True if any process in proc_root holds ``path`` open, False if none, None if unknown."""
    if not os.path.isdir(f"{proc_root}/self/fd"):
        return None
    try:
        want = os.stat(path)
        for pid in os.listdir(proc_root):
            if not pid.isdigit():
                continue
            try:
                fds = os.listdir(f"{proc_root}/{pid}/fd")
            except FileNotFoundError:
                continue                        # exited meanwhile
            for fd in fds:
                try:
                    st = os.stat(f"{proc_root}/{pid}/fd/{fd}")
                except FileNotFoundError:
                    continue
                if (st.st_dev, st.st_ino) == (want.st_dev, want.st_ino):
                    return True
    except OSError:                             # e.g. another user's process: cannot rule a holder out
        return None
    return False


def _renameat(symbol: str, src_fd: int, src: str, dst_fd: int, dst: str,
              flag: int, err_path: str) -> None:
    libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    fn = getattr(libc, symbol, None)
    if fn is None:
        raise UnsupportedPlatformError(f"missing {symbol}")
    fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    if fn(src_fd, os.fsencode(src), dst_fd, os.fsencode(dst), flag) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), err_path)


@lru_cache(maxsize=1)
def darwin_clonefile_fn() -> Callable[[bytes, bytes, int], int] | None:
    libc = ctypes.CDLL(None, use_errno=True)
    clone = getattr(libc, "clonefile", None)
    if clone is not None:
        clone.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int)
        clone.restype = ctypes.c_int
    return clone


def darwin_full_fsync(fd: int, *, fcntl_mod: Any = None, os_mod: Any = None) -> None:
    fc = fcntl if fcntl_mod is None else fcntl_mod
    os_api = os if os_mod is None else os_mod
    if hasattr(fc, "F_FULLFSYNC"):
        try:
            fc.fcntl(fd, fc.F_FULLFSYNC)
            return
        except OSError:
            pass
    os_api.fsync(fd)


def _check_linux_acl(names: list[str]) -> None:
    if any(name in ("system.posix_acl_access", "system.posix_acl_default") for name in names):
        raise AclCheckError("unsafe_lane_writer_anchor")


def darwin_require_no_acl_fd(fd: int) -> None:
    libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
    libc.acl_get_fd_np.argtypes = [ctypes.c_int, ctypes.c_int]
    libc.acl_get_fd_np.restype = ctypes.c_void_p
    libc.acl_get_entry.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(ctypes.c_void_p)]
    libc.acl_get_entry.restype = ctypes.c_int
    libc.acl_free.argtypes = [ctypes.c_void_p]
    libc.acl_free.restype = ctypes.c_int
    ctypes.set_errno(0)
    acl = libc.acl_get_fd_np(fd, 0x100)  # ACL_TYPE_EXTENDED
    error = ctypes.get_errno()
    if not acl:
        if error == errno.ENOENT:
            return
        raise AclCheckError("unsafe_lane_writer_anchor")
    try:
        entry = ctypes.c_void_p()
        ctypes.set_errno(0)
        result = libc.acl_get_entry(acl, 0, ctypes.byref(entry))  # ACL_FIRST_ENTRY
        if result != -1 or ctypes.get_errno() != errno.EINVAL:
            raise AclCheckError("unsafe_lane_writer_anchor")
    finally:
        libc.acl_free(acl)


def physical_path(path: Path, *, socket_path: bool = False) -> Path:
    try:
        resolved = (
            path.parent.resolve(strict=True) / path.name
            if socket_path and not path.exists() and not path.is_symlink()
            else path.resolve(strict=True)
        )
    except (OSError, RuntimeError) as error:
        raise ValueError("lane policy path is unavailable") from error
    if path != resolved or not path.is_absolute() or path == Path("/") or not all(
        char.isprintable() for char in str(path)
    ):
        raise ValueError("lane policy requires an absolute physical path")
    return resolved


def parse_swapusage(text: str) -> float | None:
    """``sysctl -n vm.swapusage`` -> free swap MB, or None."""
    return _swapusage(text)[0]


def _swapusage(text: str) -> tuple[float | None, float | None]:
    vals = {}
    for k, num, unit in _SWAP_FIELD.findall(text or ""):
        vals[k.lower()] = float(num.replace(",", ".")) * _UNIT_MB[unit.upper()]
    if vals.get("total", 0) <= 0 or "used" not in vals:
        return None, None
    return max(0.0, vals["total"] - vals["used"]), vals["used"]


def parse_meminfo(text: str) -> tuple[float | None, float | None]:
    """``/proc/meminfo`` -> (free %, free swap MB)."""
    return _meminfo_sample(text)[:2]


def _meminfo_sample(text: str) -> tuple[float | None, float | None, float | None]:
    kb = {}
    for line in (text or "").splitlines():
        m = re.match(r"(\w+):\s+(\d+)", line)
        if m:
            kb[m.group(1)] = int(m.group(2))
    free = None
    if kb.get("MemTotal"):
        free = 100.0 * kb.get("MemAvailable", kb.get("MemFree", 0)) / kb["MemTotal"]
    if not kb.get("SwapTotal") or "SwapFree" not in kb:
        return free, None, None
    return free, kb["SwapFree"] / 1024, max(0.0, (kb["SwapTotal"] - kb["SwapFree"]) / 1024)


def _run_stdout(argv: list[str]) -> str:
    return subprocess.run(argv, capture_output=True, text=True, timeout=5, check=True).stdout


def darwin_host_memory(run_cmd: Callable[[list[str]], str] | None = None) -> tuple[float | None, float | None]:
    return _darwin_memory_sample(run_cmd)[:2]


def _darwin_memory_sample(run_cmd=None) -> tuple[float | None, float | None, float | None]:
    run = _run_stdout if run_cmd is None else run_cmd
    free = swap = used = None
    try:
        v = float(run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_level"]).strip())
        free = v if 0 <= v <= 100 else None
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    try:
        swap, used = _swapusage(run(["/usr/sbin/sysctl", "-n", "vm.swapusage"]))
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return free, swap, used


def linux_host_memory(meminfo_path: str = "/proc/meminfo") -> tuple[float | None, float | None]:
    return _linux_memory_sample(meminfo_path)[:2]


def _linux_memory_sample(meminfo_path: str = "/proc/meminfo") -> tuple[float | None, float | None, float | None]:
    try:
        with open(meminfo_path) as fh:
            return _meminfo_sample(fh.read())
    except OSError:
        return None, None, None


@runtime_checkable
class ConfinementBackend(Protocol):
    def wrap_command(self, profile: str, argv: list[str]) -> list[str]: ...

    def kernel_write_check(
        self,
        pid: int,
        witness: Path,
        *,
        resolve_physical: Callable[[Path], Path] | None = None,
    ) -> int: ...


@dataclass(frozen=True)
class DarwinConfinementBackend:
    """Darwin Seatbelt command wrapper and libsandbox ``sandbox_check`` probe."""

    def wrap_command(self, profile: str, argv: list[str]) -> list[str]:
        return ["/usr/bin/sandbox-exec", "-p", profile, *argv]

    def kernel_write_check(
        self,
        pid: int,
        witness: Path,
        *,
        resolve_physical: Callable[[Path], Path] | None = None,
    ) -> int:
        if pid <= 0:
            return -1
        try:
            path = os.fsencode((resolve_physical or physical_path)(witness))
            check = ctypes.CDLL("/usr/lib/libsandbox.1.dylib").sandbox_check
            check.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
            check.restype = ctypes.c_int
            # SANDBOX_FILTER_PATH. An error (-1) is neither an allow nor a deny.
            return check(pid, b"file-write-data", 1, path)
        except (OSError, ValueError, AttributeError):
            return -1


@dataclass(frozen=True)
class UnsupportedConfinementBackend:
    """Fail-closed confinement backend when Seatbelt is unavailable."""

    def wrap_command(self, profile: str, argv: list[str]) -> list[str]:
        raise UnsupportedPlatformError("OS write confinement is unavailable on this platform")

    def kernel_write_check(
        self,
        pid: int,
        witness: Path,
        *,
        resolve_physical: Callable[[Path], Path] | None = None,
    ) -> int:
        return -1


@runtime_checkable
class PlatformBoundary(Protocol):
    name: str

    def precise_stamp(self, pid: int, *, proc_root: str = "/proc") -> str: ...

    def only_zombies(
        self,
        pgid: int,
        *,
        proc_root: str = "/proc",
        darwin_procs: Callable[[int, int], list[tuple[int, int]] | None] | None = None,
        linux_state: Callable[[str, str], tuple[str, int] | None] | None = None,
    ) -> bool: ...

    def process_incarnation(self, pid: int, *, proc_root: str = "/proc") -> dict[str, object]: ...
    def peer_identity(self, sock: socket.socket) -> tuple[int, int]: ...
    def parent_pid(self, pid: int, *, proc_root: str = "/proc") -> int | None: ...
    def process_argv(self, pid: int, *, proc_root: str = "/proc") -> list[str]: ...
    def path_has_open_fd(self, path: Path, *, proc_root: str = "/proc") -> bool | None: ...

    def rename_exchange(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None: ...
    def rename_noreplace(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None: ...
    def clonefile_fn(self) -> Callable[[bytes, bytes, int], int] | None: ...
    def clone_file(self, src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> bool: ...
    def full_fsync(self, fd: int, *, fcntl_mod: Any = None, os_mod: Any = None) -> None: ...
    def require_no_acl_path(self, path: Path) -> None: ...
    def require_no_acl_fd(self, fd: int) -> None: ...

    def host_memory(self) -> tuple[float | None, float | None]: ...
    def memory_sample(self) -> tuple[float | None, float | None, float | None]: ...
    def confinement_backend(self) -> ConfinementBackend: ...


class _PlatformBase:
    name: str = "unsupported"

    def host_memory(self) -> tuple[float | None, float | None]:
        return self.memory_sample()[:2]

    def clonefile_fn(self) -> Callable[[bytes, bytes, int], int] | None:
        return None

    def clone_file(self, src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> bool:
        clone = self.clonefile_fn()
        return clone is not None and clone(os.fsencode(src), os.fsencode(dst), 0) == 0

    def full_fsync(self, fd: int, *, fcntl_mod: Any = None, os_mod: Any = None) -> None:
        (os if os_mod is None else os_mod).fsync(fd)

    def path_has_open_fd(self, path: Path, *, proc_root: str = "/proc") -> bool | None:
        return None

    def confinement_backend(self) -> ConfinementBackend:
        return UnsupportedConfinementBackend()


@dataclass(frozen=True)
class DarwinPlatform(_PlatformBase):
    name: str = "darwin"

    def precise_stamp(self, pid: int, *, proc_root: str = "/proc") -> str:
        if pid <= 0:
            return ""
        try:
            return darwin_process_start(pid)
        except (OSError, ValueError, IndexError, AttributeError):
            return ""

    def only_zombies(
        self,
        pgid: int,
        *,
        proc_root: str = "/proc",
        darwin_procs: Callable[[int, int], list[tuple[int, int]] | None] | None = None,
        linux_state: Callable[[str, str], tuple[str, int] | None] | None = None,
    ) -> bool:
        read_procs = darwin_procs or darwin_proc_group_states
        try:
            leader = read_procs(1, pgid)                    # KERN_PROC_PID
            if not leader or leader[0] != (pgid, SZOMB):
                return False
            members = read_procs(2, pgid)                   # KERN_PROC_PGRP
            return bool(members) and all(state == SZOMB for _, state in members)
        except (OSError, ValueError, AttributeError):
            return False

    def process_incarnation(self, pid: int, *, proc_root: str = "/proc") -> dict[str, object]:
        return darwin_process_incarnation(pid)

    def peer_identity(self, sock: socket.socket) -> tuple[int, int]:
        return darwin_peer_identity(sock)

    def parent_pid(self, pid: int, *, proc_root: str = "/proc") -> int | None:
        return darwin_parent_pid(pid)

    def process_argv(self, pid: int, *, proc_root: str = "/proc") -> list[str]:
        return darwin_process_argv(pid)

    def rename_exchange(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        _renameat("renameatx_np", src_fd, src, dst_fd, dst, 2, src)

    def rename_noreplace(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        _renameat("renameatx_np", src_fd, src, dst_fd, dst, 0x4, dst)

    def clonefile_fn(self) -> Callable[[bytes, bytes, int], int] | None:
        return darwin_clonefile_fn()

    def full_fsync(self, fd: int, *, fcntl_mod: Any = None, os_mod: Any = None) -> None:
        darwin_full_fsync(fd, fcntl_mod=fcntl_mod, os_mod=os_mod)

    def require_no_acl_path(self, path: Path) -> None:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        try:
            self.require_no_acl_fd(fd)
        finally:
            os.close(fd)

    def require_no_acl_fd(self, fd: int) -> None:
        darwin_require_no_acl_fd(fd)

    def memory_sample(self) -> tuple[float | None, float | None, float | None]:
        return _darwin_memory_sample()

    def confinement_backend(self) -> ConfinementBackend:
        return DarwinConfinementBackend()


@dataclass(frozen=True)
class LinuxPlatform(_PlatformBase):
    name: str = "linux"

    def precise_stamp(self, pid: int, *, proc_root: str = "/proc") -> str:
        if pid <= 0:
            return ""
        try:
            return linux_process_start(pid, proc_root=proc_root)
        except (OSError, ValueError, IndexError, AttributeError):
            return ""

    def only_zombies(
        self,
        pgid: int,
        *,
        proc_root: str = "/proc",
        darwin_procs: Callable[[int, int], list[tuple[int, int]] | None] | None = None,
        linux_state: Callable[[str, str], tuple[str, int] | None] | None = None,
    ) -> bool:
        read_state = linux_state or linux_proc_state
        try:
            leader = read_state(str(pgid), proc_root)
            if leader is None or leader != ("Z", pgid):
                return False
            for name in os.listdir(proc_root):
                if not name.isdigit():
                    continue
                row = read_state(name, proc_root)
                if row is not None and row[1] == pgid and row[0] != "Z":
                    return False
            return True
        except (OSError, ValueError, AttributeError):
            return False

    def process_incarnation(self, pid: int, *, proc_root: str = "/proc") -> dict[str, object]:
        return linux_process_incarnation(pid, proc_root=proc_root)

    def peer_identity(self, sock: socket.socket) -> tuple[int, int]:
        return linux_peer_identity(sock)

    def parent_pid(self, pid: int, *, proc_root: str = "/proc") -> int | None:
        return linux_parent_pid(pid, proc_root=proc_root)

    def process_argv(self, pid: int, *, proc_root: str = "/proc") -> list[str]:
        return linux_process_argv(pid, proc_root=proc_root)

    def path_has_open_fd(self, path: Path, *, proc_root: str = "/proc") -> bool | None:
        return linux_path_has_open_fd(path, proc_root=proc_root)

    def rename_exchange(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        _renameat("renameat2", src_fd, src, dst_fd, dst, 2, src)

    def rename_noreplace(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        _renameat("renameat2", src_fd, src, dst_fd, dst, 1, dst)

    def require_no_acl_path(self, path: Path) -> None:
        _check_linux_acl(os.listxattr(path, follow_symlinks=False))

    def require_no_acl_fd(self, fd: int) -> None:
        _check_linux_acl(os.listxattr(fd))

    def memory_sample(self) -> tuple[float | None, float | None, float | None]:
        return _linux_memory_sample()


@dataclass(frozen=True)
class UnsupportedPlatform(_PlatformBase):
    name: str = "unsupported"

    def precise_stamp(self, pid: int, *, proc_root: str = "/proc") -> str:
        return ""

    def only_zombies(
        self,
        pgid: int,
        *,
        proc_root: str = "/proc",
        darwin_procs: Callable[[int, int], list[tuple[int, int]] | None] | None = None,
        linux_state: Callable[[str, str], tuple[str, int] | None] | None = None,
    ) -> bool:
        return False

    def process_incarnation(self, pid: int, *, proc_root: str = "/proc") -> dict[str, object]:
        raise ProcessIdentityError("unsupported process identity platform")

    def peer_identity(self, sock: socket.socket) -> tuple[int, int]:
        raise OSError("peer_unavailable")

    def parent_pid(self, pid: int, *, proc_root: str = "/proc") -> int | None:
        return None

    def process_argv(self, pid: int, *, proc_root: str = "/proc") -> list[str]:
        return []

    def rename_exchange(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        raise UnsupportedPlatformError("no atomic exchange rename on this platform")

    def rename_noreplace(self, src_fd: int, src: str, dst_fd: int, dst: str) -> None:
        raise UnsupportedPlatformError("no atomic no-replace rename on this platform")

    def require_no_acl_path(self, path: Path) -> None:
        raise AclCheckError("unsafe_lane_writer_anchor")

    def require_no_acl_fd(self, fd: int) -> None:
        raise AclCheckError("unsafe_lane_writer_anchor")

    def memory_sample(self) -> tuple[float | None, float | None, float | None]:
        return None, None, None


def default_platform(platform_name: str | None = None) -> PlatformBoundary:
    """Return the active PlatformBoundary for ``platform_name`` (defaults to ``sys.platform``)."""
    name = sys.platform if platform_name is None else platform_name
    if name == "darwin":
        return DarwinPlatform()
    if name.startswith("linux"):
        return LinuxPlatform()
    return UnsupportedPlatform(name)


def is_descendant(
    pid: int,
    ancestor_pid: int,
    *,
    platform: PlatformBoundary | None = None,
    proc_root: str = "/proc",
    max_depth: int = 64,
) -> bool:
    """Return True if ``pid`` equals or descends from ``ancestor_pid`` within ``max_depth`` hops."""
    boundary = platform or default_platform(sys.platform)
    seen: set[int] = set()
    for _ in range(max_depth):
        if pid == ancestor_pid:
            return True
        if pid <= 1 or pid in seen:
            return False
        seen.add(pid)
        parent = boundary.parent_pid(pid, proc_root=proc_root)
        if parent is None:
            return False
        pid = parent
    return False
