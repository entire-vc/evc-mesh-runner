"""Finite, event-driven metadata rendezvous with the supervisor's concrete child.

This is a process barrier, not a credential broker or an execution grant. A snapshot
contains correlation metadata only. The independent root observer must check the
runtime, profile, guards and registration before explicitly admitting that identity.
No expiry, reconnect, saved acknowledgment or Runner restart admits a window.
"""
from __future__ import annotations

import ctypes
import hashlib
import json
import os
import selectors
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

from .adapters.base import proc_stamp

MAX_LEASE = 900
MAX_BYTES = 8192
FIELDS = {'version', 'rendezvous_id', 'agent', 'task', 'attempt', 'session',
          'checkout_generation', 'context_sha256', 'owner_url', 'created', 'expires'}


class Refused(ValueError):
    pass


def digest(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=True).encode()).hexdigest()


def _sha(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _url(value) -> bool:
    if not isinstance(value, str) or len(value) > 1024:
        return False
    try:
        u = urlsplit(value)
    except ValueError:
        return False
    return u.scheme == 'https' and bool(u.hostname) and not u.username and not u.password and not u.query


def _object(pairs):
    value = {}
    for k, v in pairs:
        if k in value:
            raise Refused('invalid_request')
        value[k] = v
    return value


def validate(b: dict) -> None:
    if (not isinstance(b, dict) or set(b) != FIELDS or type(b['version']) is not int
            or b['version'] != 1):
        raise Refused('invalid_binding')
    try:
        for field in ('rendezvous_id', 'task', 'attempt', 'session'):
            if str(uuid.UUID(b[field])) != b[field]:
                raise ValueError()
    except (ValueError, TypeError, AttributeError):
        raise Refused('invalid_identity') from None
    if (not isinstance(b['agent'], str) or not b['agent'] or len(b['agent']) > 80
            or not isinstance(b['checkout_generation'], str) or not b['checkout_generation']
            or len(b['checkout_generation']) > 128 or not _sha(b['context_sha256'])
            or not _url(b['owner_url'])):
        raise Refused('invalid_binding')
    if (type(b['created']) is not int or type(b['expires']) is not int
            or not 0 < b['expires'] - b['created'] <= MAX_LEASE
            or not b['created'] <= time.time() < b['expires']):
        raise Refused('invalid_lease')


def peer_identity(sock: socket.socket) -> tuple[int, int]:
    """Kernel PID and effective UID, never caller-supplied identity.

    Darwin constants are SOL_LOCAL / LOCAL_PEERPID from sys/un.h; getpeereid(3)
    supplies UID. Linux uses SO_PEERCRED. Unknown platforms fail closed.
    """
    if sys.platform == 'darwin':
        pid = struct.unpack('i', sock.getsockopt(0, 0x002, struct.calcsize('i')))[0]
        uid, gid = ctypes.c_uint(), ctypes.c_uint()
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.getpeereid(sock.fileno(), ctypes.byref(uid), ctypes.byref(gid)):
            raise OSError('peer_unavailable')
        return pid, uid.value
    if sys.platform.startswith('linux'):
        pid, uid, _ = struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        return pid, uid
    raise OSError('peer_unavailable')


def _descendant(pid: int, native_pid: int) -> bool:
    """Kernel ancestry only; no command line, environment or transcript reads."""
    seen = set()
    for _ in range(64):
        if pid == native_pid:
            return True
        if pid <= 1 or pid in seen:
            return False
        seen.add(pid)
        try:
            if sys.platform.startswith('linux'):
                raw = Path(f'/proc/{pid}/stat').read_text()
                pid = int(raw.rsplit(')', 1)[1].split()[1])
            else:
                r = subprocess.run(['/bin/ps', '-o', 'ppid=', '-p', str(pid)],
                                   capture_output=True, text=True, timeout=2, check=True)
                pid = int(r.stdout.strip())
        except (OSError, ValueError, subprocess.SubprocessError):
            return False
    return False


def exchange(endpoint: str | Path, request: dict, *, timeout: float = MAX_LEASE + 2) -> dict:
    """One connection; no retries. A join blocks until the supervisor closes its window."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        try:
            s.connect(str(endpoint))
            s.sendall(json.dumps(request, separators=(',', ':')).encode() + b'\n')
            data = bytearray()
            while b'\n' not in data and len(data) <= MAX_BYTES:
                chunk = s.recv(2048)
                if not chunk:
                    raise Refused('window_closed')
                data.extend(chunk)
            if len(data) > MAX_BYTES:
                raise Refused('invalid_reply')
            reply = json.loads(data, object_pairs_hook=_object)
            if not isinstance(reply, dict):
                raise Refused('invalid_reply')
            return reply
        except (OSError, ValueError):
            raise Refused('window_unavailable') from None


class Window:
    """Owned by the ordinary spawn supervisor; never launches a native process itself.

    ``parent_fd`` is the original Runner's keepalive pipe. Its EOF is terminal.
    The native child is watched with wait(), the socket with select(), and the
    finite lease with a selector timeout. There is no polling or delayed retry.
    """

    def __init__(self, endpoint: Path, binding: dict, *, parent_fd: int | None = None):
        validate(binding)
        parent = endpoint.parent.lstat()
        if (not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.geteuid()
                or stat.S_IMODE(parent.st_mode) != 0o700):
            raise Refused('unsafe_directory')
        self.binding = dict(binding)
        self.endpoint = endpoint
        self.parent_fd = parent_fd
        self.identity = None
        self.state = 'pending'
        self.lock = threading.Lock()
        self.cancelled = False
        self.wake_read = self.wake_write = None
        self.endpoint_inode = None
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.listener.bind(str(endpoint))  # never replaces an existing window
            self.endpoint_inode = endpoint.stat().st_ino
            endpoint.chmod(0o600)
            self.listener.listen(8)
            self.listener.setblocking(False)
            self.wake_read, self.wake_write = os.pipe()
        except BaseException:
            self.close()
            raise

    def _close_endpoint(self):
        self.listener.close()
        try:
            if self.endpoint_inode is not None and self.endpoint.lstat().st_ino == self.endpoint_inode:
                self.endpoint.unlink()
        except FileNotFoundError:
            pass

    def close(self):
        """Release an unused or finished window; never remove a replacement endpoint."""
        self._close_endpoint()
        with self.lock:
            for name in ('wake_read', 'wake_write'):
                fd = getattr(self, name)
                if fd is not None:
                    os.close(fd)
                    setattr(self, name, None)

    def cancel(self):
        with self.lock:
            self.cancelled = True
            if self.wake_write is not None:
                try:
                    os.write(self.wake_write, b'c')
                except OSError:
                    pass

    @staticmethod
    def _reply(s, reply):
        try:
            s.settimeout(0.25)
            s.sendall(json.dumps(reply, separators=(',', ':')).encode() + b'\n')
        except OSError:
            pass

    def run(self, proc: subprocess.Popen, *, on_held=None) -> str:
        native_stamp = proc_stamp(proc.pid)
        supervisor_stamp = proc_stamp(os.getpid())
        deadline = time.monotonic() + max(0, self.binding['expires'] - time.time())
        clients = {}
        observing = set()
        join = None
        joined_pid = 0
        outcome = 'refused'

        def revalidate():
            return (proc.poll() is None and bool(native_stamp) and bool(supervisor_stamp)
                    and proc_stamp(proc.pid) == native_stamp
                    and proc_stamp(os.getpid()) == supervisor_stamp
                    and (not self.identity or (proc_stamp(joined_pid) == self.identity['join_stamp']
                                               and _descendant(joined_pid, proc.pid))))

        # The waiter owns its duplicate until this concrete process exits. It must
        # never write through an fd number that a closed window could have reused.
        child_write = os.dup(self.wake_write)

        def child_finished():
            try:
                proc.wait()
                try:
                    os.write(child_write, b'x')
                except OSError:
                    pass
            finally:
                os.close(child_write)

        threading.Thread(target=child_finished, daemon=True).start()
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(self.listener, selectors.EVENT_READ, 'accept')
                sel.register(self.wake_read, selectors.EVENT_READ, 'wake')
                if self.parent_fd is not None:
                    sel.register(self.parent_fd, selectors.EVENT_READ, 'parent')
                while True:
                    remaining = min(deadline - time.monotonic(), self.binding['expires'] - time.time())
                    if remaining <= 0:
                        outcome = 'expired'
                        break
                    events = sel.select(max(0, min([remaining, *[v[1] - time.monotonic()
                                        for s, v in clients.items() if s is not join and s not in observing]])))
                    if self.cancelled:
                        outcome = 'cancelled'
                        break
                    if proc.poll() is not None:
                        outcome = 'native_exited'
                        break
                    if any(key.data == 'parent' for key, _ in events):
                        outcome = 'supervisor_lost'
                        break
                    for s, (_, timeout) in list(clients.items()):
                        if s is not join and s not in observing and timeout <= time.monotonic():
                            sel.unregister(s)
                            clients.pop(s)
                            s.close()
                    terminal = False
                    for key, _ in events:
                        if key.data == 'wake':
                            os.read(self.wake_read, 128)
                            continue
                        if key.data == 'accept':
                            s, _ = self.listener.accept()
                            if len(clients) >= 16:
                                s.close()
                                continue
                            s.setblocking(False)
                            clients[s] = [bytearray(), time.monotonic() + 3]
                            sel.register(s, selectors.EVENT_READ, 'client')
                            continue
                        s = key.fileobj
                        if s not in clients:
                            continue
                        try:
                            chunk = s.recv(2048)
                        except BlockingIOError:
                            continue
                        if s is join:
                            outcome = 'join_lost'  # EOF or extra bytes cannot renew a held window
                            terminal = True
                            break
                        if s in observing:
                            # A waiting observer's EOF/extra input cancels only its subscription.
                            observing.remove(s)
                            sel.unregister(s)
                            clients.pop(s)
                            s.close()
                            continue
                        data = clients[s][0]
                        data.extend(chunk)
                        if chunk and b'\n' not in data and len(data) <= MAX_BYTES:
                            continue
                        reply = {'error': 'invalid_request'}
                        try:
                            request = json.loads(data, object_pairs_hook=_object) if len(data) <= MAX_BYTES else None
                            if (not isinstance(request, dict) or type(request.get('version')) is not int
                                    or request.get('version') != 1
                                    or request.get('rendezvous_id') != self.binding['rendezvous_id']):
                                raise Refused('invalid_request')
                            op = request.get('op')
                            fields = {'version', 'op', 'rendezvous_id'}
                            if op == 'admit':
                                fields |= {'identity_sha256', 'decision_url', 'registration_sha256'}
                            if set(request) != fields or op not in ('snapshot', 'observe', 'join', 'admit', 'reject', 'cancel'):
                                raise Refused('invalid_request')
                            pid, uid = peer_identity(s)
                            if uid not in (0, os.geteuid()):
                                raise Refused('foreign_peer')
                            if op in ('admit', 'reject', 'cancel') and uid != 0:
                                raise Refused('observer_required')
                            if op == 'join':
                                if join is not None:
                                    raise Refused('already_joined')
                                if not revalidate() or not _descendant(pid, proc.pid):
                                    raise Refused('foreign_runtime')
                                stamp = proc_stamp(pid)
                                if not stamp:
                                    raise Refused('foreign_runtime')
                                joined_pid = pid
                                self.identity = dict(binding=self.binding, challenge=uuid.uuid4().hex,
                                    supervisor_pid=os.getpid(), supervisor_stamp=supervisor_stamp,
                                    native_pid=proc.pid, native_stamp=native_stamp,
                                    join_pid=pid, join_stamp=stamp)
                                join = s
                                self.state = 'held'
                                if on_held:
                                    on_held(self.identity)
                                for observer in observing:
                                    self._reply(observer, dict(state=self.state, identity=self.identity))
                                    sel.unregister(observer)
                                    clients.pop(observer)
                                    observer.close()
                                observing.clear()
                                continue
                            if op in ('snapshot', 'observe'):
                                if not revalidate():
                                    outcome = 'identity_changed'
                                    terminal = True
                                    raise Refused(outcome)
                                if op == 'observe' and join is None:
                                    observing.add(s)
                                    continue
                                reply = dict(state=self.state, identity=self.identity)
                            elif op in ('reject', 'cancel'):
                                outcome = 'rejected' if op == 'reject' else 'cancelled'
                                reply = dict(state=outcome)
                                terminal = True
                            else:
                                # Peeking detects a lost handshake even when both sockets were
                                # readable in the same selector result and admit was visited first.
                                connected = False
                                if join is not None:
                                    try:
                                        # EOF *or bytes* invalidates the single join.
                                        join.recv(1, socket.MSG_PEEK)
                                    except BlockingIOError:
                                        connected = True
                                if (not connected or not revalidate()
                                        or request['identity_sha256'] != digest(self.identity)
                                        or not _url(request['decision_url'])
                                        or not _sha(request['registration_sha256'])):
                                    outcome = 'identity_changed'
                                    terminal = True
                                    raise Refused(outcome)
                                if time.monotonic() >= deadline or time.time() >= self.binding['expires']:
                                    outcome = 'expired'
                                    terminal = True
                                    raise Refused(outcome)
                                outcome = 'admitted'
                                reply = dict(state=outcome, identity_sha256=digest(self.identity),
                                             decision_url=request['decision_url'],
                                             registration_sha256=request['registration_sha256'])
                                self._reply(join, reply)
                                terminal = True
                        except (ValueError, OSError, TypeError) as exc:
                            reply = {'error': str(exc) if isinstance(exc, Refused) else 'invalid_request'}
                        self._reply(s, reply)
                        sel.unregister(s)
                        clients.pop(s)
                        s.close()
                        if terminal:
                            break
                    if terminal:
                        break
            if outcome == 'admitted':
                # The acknowledgment releases the join, not the Runner's control
                # over this child. Retire the one-shot endpoint, but keep the
                # original keepalive and finite lease until the native exits.
                self._close_endpoint()
                for s in clients:
                    s.close()
                clients.clear()
                with selectors.DefaultSelector() as sel:
                    sel.register(self.wake_read, selectors.EVENT_READ, 'wake')
                    if self.parent_fd is not None:
                        sel.register(self.parent_fd, selectors.EVENT_READ, 'parent')
                    while True:
                        remaining = min(deadline - time.monotonic(), self.binding['expires'] - time.time())
                        if self.cancelled:
                            outcome = 'cancelled'
                            break
                        if proc.poll() is not None:
                            break
                        if remaining <= 0:
                            outcome = 'expired'
                            break
                        if (proc_stamp(proc.pid) != native_stamp
                                or proc_stamp(os.getpid()) != supervisor_stamp):
                            outcome = 'identity_changed'
                            break
                        events = sel.select(remaining)
                        if any(key.data == 'parent' for key, _ in events):
                            outcome = 'supervisor_lost'
                            break
                        for key, _ in events:
                            if key.data == 'wake':
                                os.read(self.wake_read, 128)
        finally:
            self.state = outcome
            for s in clients:
                if s is join and outcome != 'admitted':
                    self._reply(s, {'error': outcome})
                s.close()
            try:
                if outcome != 'admitted' and proc.poll() is None and proc_stamp(proc.pid) == native_stamp:
                    try:
                        proc.terminate()  # only this still-identical owned child; never a reused PID
                        try:
                            proc.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            if proc_stamp(proc.pid) == native_stamp:
                                proc.kill()
                    except ProcessLookupError:
                        pass  # exit raced the kernel identity check
            finally:
                self.close()
        return outcome
