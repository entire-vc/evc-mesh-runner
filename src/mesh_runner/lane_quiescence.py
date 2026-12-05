"""Limited source-context observations; never a durable writer-stop receipt."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import stat
import subprocess

from .adapters.base import group_alive
from .auth import codex_profile_id
from .lane_capsule import _current, _directory, _hex, _path, _scope, validate_binding
from .lane_transfer import Refused
from .store import iso


def _binary(path: Path, expected: str) -> tuple:
    path = _path(str(path))
    try:
        if path.resolve(strict=True) != path:
            raise Refused('unsafe_tmux_binary')
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        raise Refused('unsafe_tmux_binary') from None
    try:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid not in (0, os.getuid())
                or before.st_mode & 0o022 or not before.st_mode & 0o111
                or before.st_size > 64 * 1024 * 1024):
            raise Refused('unsafe_tmux_binary')
        digest = hashlib.sha256()
        remaining = before.st_size
        while remaining:
            data = os.read(fd, min(remaining, 1024 * 1024))
            if not data:
                raise Refused('unsafe_tmux_binary')
            digest.update(data)
            remaining -= len(data)
        after = os.fstat(fd)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                before.st_ctime_ns) != (after.st_dev, after.st_ino, after.st_size,
                                       after.st_mtime_ns, after.st_ctime_ns):
            raise Refused('unsafe_tmux_binary')
        if not _hex(expected, 64) or digest.hexdigest() != expected:
            raise Refused('tmux_binary_digest_mismatch')
        return before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns
    finally:
        os.close(fd)


def _socket(path: Path) -> tuple | None:
    path = _path(str(path))
    _directory(path.parent)
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid()
            or info.st_nlink != 1 or info.st_mode & 0o077):
        raise Refused('unsafe_tmux_socket')
    return info.st_dev, info.st_ino


def _groups(groups: list[dict]) -> None:
    if not isinstance(groups, list) or len(groups) > 1024:
        raise Refused('invalid_native_group_inventory')
    seen = set()
    for row in groups:
        if (not isinstance(row, dict) or set(row) != {'pgid', 'stamp'}
                or type(row['pgid']) is not int or row['pgid'] <= 0
                or not isinstance(row['stamp'], str) or not row['stamp']
                or len(row['stamp']) > 256 or row['pgid'] in seen):
            raise Refused('invalid_native_group_inventory')
        seen.add(row['pgid'])
        if group_alive(row['pgid'], row['stamp']):
            raise Refused('native_group_alive')


def _panes(binary: Path, socket: Path, lane: str) -> None:
    try:
        result = subprocess.run(
            [str(binary), '-f', '/dev/null', '-S', str(socket), 'list-panes', '-a', '-F',
             '#{session_name}:#{pane_id}:#{pane_dead}:#{pane_pid}'],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10,
            close_fds=True, env={'PATH': os.defpath, 'HOME': os.environ['HOME'], 'LC_ALL': 'C'})
    except (OSError, UnicodeError, subprocess.TimeoutExpired):
        raise Refused('native_tmux_unreadable') from None
    if result.returncode:
        # A missing server is only an observation about this exact socket. An
        # unlinked server or another socket may still have native writers.
        absent = {f'no server running on {socket}',
                  f'error connecting to {socket} (No such file or directory)'}
        if (result.returncode == 1 and not result.stdout
                and result.stderr.strip() in absent):
            return
        raise Refused('native_tmux_unreadable')
    if result.stderr or not result.stdout or len(result.stdout) > 1024 * 1024:
        raise Refused('native_tmux_unreadable')
    seen = set()
    own = False
    for line in result.stdout.splitlines():
        fields = line.split(':')
        if (len(fields) != 4 or not fields[0] or not re.fullmatch(r'%[0-9]+', fields[1])
                or fields[2] not in ('0', '1') or not re.fullmatch(r'[1-9][0-9]*', fields[3])
                or fields[1] in seen):
            raise Refused('native_tmux_unreadable')
        seen.add(fields[1])
        own |= fields[0] == 'mr-' + lane
    if own:
        raise Refused('native_tmux_lane_present')


def observe(offline, binding: dict, *, tmux_binary: Path, tmux_sha256: str,
            tmux_socket: Path, native_groups: list[dict]) -> dict:
    validate_binding(binding)
    _current(binding['source'])
    if binding['source']['state_dir'] != str(offline.state_dir):
        raise Refused('source_state_binding_mismatch')
    profile = codex_profile_id({'CODEX_HOME': binding['source']['native_home']},
                               binding['codex_profile'])

    def snapshot():
        value = offline.snapshot(binding['lane'], binding['transfer'],
                                 pool_root=Path(binding['pool_root']), auth_profiles={profile})
        _scope(value, binding)
        return value

    before = snapshot()
    _groups(native_groups)
    binary, socket = Path(tmux_binary), Path(tmux_socket)
    binary_identity = _binary(binary, tmux_sha256)
    socket_identity = _socket(socket)
    _panes(binary, socket, binding['lane'])
    if (_socket(socket) != socket_identity
            or _binary(binary, tmux_sha256) != binary_identity):
        raise Refused('native_context_changed')
    _current(binding['source'])
    _groups(native_groups)
    after = snapshot()
    if before != after:
        raise Refused('source_state_changed')
    return dict(version=1, observation_only=True, observed_at=iso(), lane=binding['lane'],
                transfer=binding['transfer'], source_uid=os.getuid(),
                source_state=str(offline.state_dir), tmux_binary=str(binary),
                tmux_sha256=tmux_sha256, tmux_socket=str(socket),
                native_groups=[dict(row) for row in native_groups],
                task_sessions=sorted([
                    dict(attempt=a['id'], task_id=a['task_id'], session_id=a['session_id'])
                    for a in before['tables']['attempts'] if a['state'] == 'waiting'
                ], key=lambda row: row['attempt']))
