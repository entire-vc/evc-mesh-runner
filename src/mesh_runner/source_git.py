"""Pinned, bounded Git queries for a trusted source-operation supervisor.

This is an internal executor, not a CLI, guard registration or admission. Only
the supervisor supplies the reviewed executable pin and checkout path. Request
manifests cannot choose any of them. The pure source transformer never imports
this module. Repository configuration is still parsed by Git; fixed rev-parse
queries do not invoke hooks, pagers, credential helpers or aliases. Environment
overrides and the corresponding execution-related settings are disabled here.
Executable observations are cooperative checks, not protection against hostile
same-uid replacement or a compromised executable/interpreter.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import selectors
import stat
import subprocess
import time

from .source_transform import Refused
from .workspace import workspace_write_policy


_QUERIES = {"common-dir": "--git-common-dir", "toplevel": "--show-toplevel",
            "head": "--verify"}
_ENV = {"LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_SYSTEM": os.devnull, "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0", "GIT_OPTIONAL_LOCKS": "0",
        "GIT_NO_REPLACE_OBJECTS": "1", "GIT_ATTR_NOSYSTEM": "1"}
_OPTIONS = ("--no-pager", "--no-optional-locks", "--no-replace-objects",
            "-c", "core.hooksPath=" + os.devnull,
            "-c", "core.fsmonitor=false", "-c", "credential.helper=",
            "-c", "protocol.allow=never")
_MAX_BINARY = 64 * 1024 * 1024
_MAX_OUTPUT = 4096


def _require(condition):
    if not condition:
        raise Refused("Source metadata refused")


def _identity(status):
    return (status.st_dev, status.st_ino, status.st_mode, status.st_nlink,
            status.st_uid, status.st_gid, status.st_size,
            status.st_mtime_ns, status.st_ctime_ns)


@dataclass(frozen=True)
class MetadataGit:
    executable: Path
    sha256: str

    def _observe(self):
        _require(isinstance(self.executable, Path))
        _require(self.executable.is_absolute() and self.executable.resolve() == self.executable
                 and type(self.sha256) is str and re.fullmatch(r"[0-9a-f]{64}", self.sha256))
        fd = os.open(self.executable, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            before = os.fstat(fd)
            _require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                     and 0 < before.st_size <= _MAX_BINARY
                     and before.st_mode & 0o111 and not before.st_mode & 0o022)
            digest = hashlib.sha256()
            remaining = before.st_size
            while remaining:
                block = os.read(fd, min(remaining, 1024 * 1024))
                _require(bool(block))
                digest.update(block)
                remaining -= len(block)
            _require(not os.read(fd, 1) and digest.hexdigest() == self.sha256
                     and _identity(before) == _identity(os.fstat(fd))
                     and _identity(before) == _identity(self.executable.stat(follow_symlinks=False)))
            return _identity(before)
        finally:
            os.close(fd)

    def __call__(self, cwd: Path, query: str) -> str:
        process = None
        try:
            _require(type(query) is str and query in _QUERIES
                     and isinstance(cwd, Path) and cwd.is_absolute() and cwd.resolve() == cwd)
            identity = self._observe()
            argv = [str(self.executable), *_OPTIONS, "-C", str(cwd),
                    "rev-parse", _QUERIES[query]]
            if query == "head":
                argv.append("HEAD")
            deadline = time.monotonic() + 2
            policy = workspace_write_policy()
            options = dict(cwd=cwd, env=dict(_ENV), stdin=subprocess.DEVNULL,
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            if policy is None:
                process = subprocess.Popen(argv, close_fds=True, **options)
            else:
                process = policy.spawn(argv, timeout=deadline - time.monotonic(), **options)
            output = bytearray()
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    _require(remaining > 0 and selector.select(remaining))
                    chunk = os.read(process.stdout.fileno(), _MAX_OUTPUT + 1 - len(output))
                    if not chunk:
                        break
                    output.extend(chunk)
                    _require(len(output) <= _MAX_OUTPUT)
            _require(process.wait(timeout=max(0.001, deadline - time.monotonic())) == 0
                     and time.monotonic() < deadline and self._observe() == identity)
            _require(output.endswith(b"\n") and output.count(b"\n") == 1
                     and b"\x00" not in output and b"\r" not in output)
            value = output[:-1].decode("utf-8")
            _require(bool(value) and (query != "head" or re.fullmatch(r"[0-9a-f]{40}", value)))
            return value
        except Exception:
            raise Refused("Source metadata refused") from None
        finally:
            if process is not None:
                try:
                    if process.poll() is None:
                        process.kill()
                    process.wait()
                    process.stdout.close()
                except Exception:
                    raise Refused("Source metadata refused") from None
