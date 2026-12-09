"""Optional cross-state supervisor exclusion on a pre-provisioned empty inode.

This is not a stop proof: children and detached native sessions can outlive their
supervisor. It neither creates an anchor nor transfers an open descriptor.
"""
from __future__ import annotations

import errno
import fcntl
import os
from pathlib import Path
import stat
import sys


class Refused(RuntimeError):
    """The configured lane cannot safely own its shared supervisor lock."""


def _no_acl(path: Path) -> None:
    try:
        if sys.platform == 'linux':
            # A trusted ancestor may grant traversal without directory read access.
            _check_linux_acl(os.listxattr(path, follow_symlinks=False))
            return
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        try:
            require_no_acl(fd)
        finally:
            os.close(fd)
    except (OSError, AttributeError, ValueError):
        raise Refused('unsafe_lane_writer_anchor') from None


def _check_linux_acl(names: list[str]) -> None:
    if any(name in ('system.posix_acl_access', 'system.posix_acl_default') for name in names):
        raise Refused('unsafe_lane_writer_anchor')


def require_no_acl(fd: int) -> None:
    # Mode bits alone do not rule out additional Darwin ACL permissions.
    try:
        if sys.platform == 'darwin':
            import ctypes
            libc = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True)
            libc.acl_get_fd_np.argtypes = [ctypes.c_int, ctypes.c_int]
            libc.acl_get_fd_np.restype = ctypes.c_void_p
            libc.acl_get_entry.argtypes = [ctypes.c_void_p, ctypes.c_int,
                                          ctypes.POINTER(ctypes.c_void_p)]
            libc.acl_get_entry.restype = ctypes.c_int
            libc.acl_free.argtypes = [ctypes.c_void_p]
            libc.acl_free.restype = ctypes.c_int
            ctypes.set_errno(0)
            acl = libc.acl_get_fd_np(fd, 0x100)  # ACL_TYPE_EXTENDED
            error = ctypes.get_errno()
            if not acl:
                # Darwin also returns ENOENT for an absent extended ACL. The
                # open descriptor distinguishes that from a nonexistent path.
                if error == errno.ENOENT:
                    return
                raise Refused('unsafe_lane_writer_anchor')
            try:
                entry = ctypes.c_void_p()
                ctypes.set_errno(0)
                result = libc.acl_get_entry(acl, 0, ctypes.byref(entry))  # ACL_FIRST_ENTRY
                if result != -1 or ctypes.get_errno() != errno.EINVAL:
                    raise Refused('unsafe_lane_writer_anchor')
            finally:
                libc.acl_free(acl)
        elif sys.platform == 'linux':
            _check_linux_acl(os.listxattr(fd))
        else:
            raise Refused('unsafe_lane_writer_anchor')
    except (OSError, AttributeError, ValueError):
        raise Refused('unsafe_lane_writer_anchor') from None


def _secure(path: Path | str) -> tuple[int, int]:
    try:
        raw = str(path)
        if (not raw or '\0' in raw or not Path(raw).is_absolute()
                or raw.startswith('//') or os.path.normpath(raw) != raw):
            raise Refused('unsafe_lane_writer_anchor')
        path = Path(raw)
        # Validate trusted prefixes first. A symlink or an untrusted ancestor
        # must not let either consumer replace the name with a different inode.
        for parent in reversed(path.parents):
            info = parent.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
                raise Refused('unsafe_lane_writer_anchor')
            _no_acl(parent)
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                or info.st_size != 0 or stat.S_IMODE(info.st_mode) != 0o444):
            raise Refused('unsafe_lane_writer_anchor')
        _no_acl(path)
        return info.st_dev, info.st_ino
    except (OSError, ValueError):
        raise Refused('unsafe_lane_writer_anchor') from None


class _Lease:
    """Kernel mechanism; the public WriterLock additionally enforces anchor policy."""
    def __init__(self, path: Path, fd: int):
        self.path, self.fd, self.pid = path, fd, os.getpid()
        info = os.fstat(fd)
        self.stamp = info.st_dev, info.st_ino

    @classmethod
    def claim(cls, path: Path) -> _Lease:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        lease = None
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lease = cls(path, fd)
            lease.check()
            return lease
        except BlockingIOError:
            os.close(fd)
            raise Refused('lane_writer_busy') from None
        except BaseException:
            if lease is not None:
                lease.close()
            else:
                os.close(fd)
            raise

    def check(self) -> None:
        try:
            if self.fd < 0 or self.pid != os.getpid():
                raise Refused('lane_writer_lost')
            opened, named = os.fstat(self.fd), self.path.lstat()
            if (not stat.S_ISREG(opened.st_mode) or not stat.S_ISREG(named.st_mode)
                    or (opened.st_dev, opened.st_ino) != self.stamp
                    or (named.st_dev, named.st_ino) != self.stamp
                    or os.get_inheritable(self.fd)):
                raise Refused('lane_writer_lost')
        except OSError:
            raise Refused('lane_writer_lost') from None

    def close(self) -> None:
        fd, self.fd = self.fd, -1
        if fd >= 0:
            # Do not LOCK_UN: after fork that would unlock the parent's shared
            # open file description. Closing only this descriptor is sufficient.
            os.close(fd)

    def identity(self) -> dict:
        self.check()
        return dict(path=str(self.path), device=self.stamp[0], inode=self.stamp[1])

    def __del__(self):
        self.close()


class WriterLock:
    def __init__(self, lease: _Lease):
        self._lease = lease

    @classmethod
    def claim(cls, path: Path | str) -> WriterLock:
        stamp = _secure(path)
        lease = None
        try:
            lease = _Lease.claim(Path(path))
            if lease.stamp != stamp:
                raise Refused('lane_writer_lost')
            result = cls(lease)
            result.check()
            return result
        except OSError:
            if lease is not None:
                lease.close()
            raise Refused('unsafe_lane_writer_anchor') from None
        except BaseException:
            if lease is not None:
                lease.close()
            raise

    def check(self) -> None:
        self._lease.check()
        if _secure(self._lease.path) != self._lease.stamp:
            raise Refused('lane_writer_lost')

    def close(self) -> None:
        self._lease.close()

    def identity(self) -> dict:
        self.check()
        return self._lease.identity()
