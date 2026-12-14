"""One-shot, supervisor-owned Unix handoff to an isolated executor."""
from __future__ import annotations

import ctypes
import json
import os
import re
import socket
import sqlite3
import stat
import tempfile
import threading
import time
import uuid
from contextlib import ExitStack, closing
from dataclasses import dataclass, replace
from pathlib import Path

if __package__:
    from . import artifact_peer, lane_write_policy
else:  # launch_guard can run directly from the release tree
    import artifact_peer
    import lane_write_policy


VERSION = 1
MAX_REQUEST = 512
MAX_REPLY = 4096
IO_SECONDS = 1.0
OWNER_RECORD = "isolated-operation-owner.json"
READBACK_OPERATION = "runner-lock-readback-v1"
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_PEER_REFUSALS = {
    "binding_missing", "binding_ambiguous", "lane_mismatch", "binding_inactive",
    "cwd_outside_checkout", "peer_changed", "grant_exhausted", "executor_uid_mismatch",
    "invalid_request", "operation_not_allowed",
}


@dataclass(frozen=True)
class Settings:
    lane: str
    agent_id: str
    operation: str
    grant_id: str
    ingress_socket: Path
    executor_socket: Path
    readback_socket: Path
    expected_executor_uid: int
    expected_executor_gid: int

    @property
    def identity_path(self) -> Path:
        return self.ingress_socket.parent.parent / OWNER_RECORD

    def protect(self, boundary: lane_write_policy.BoundarySettings) -> lane_write_policy.BoundarySettings:
        return replace(boundary, runner_ingress=self.ingress_socket, executor_socket=self.executor_socket,
                       readback_socket=self.readback_socket)


def _socket_path(value: object) -> Path:
    if (not isinstance(value, str) or not value.startswith("/") or value.startswith("//")
            or value != os.path.normpath(value) or not value.isprintable()
            or len(os.fsencode(value)) > 103):
        raise ValueError("isolated_operation requires absolute physical socket paths (max 103 bytes)")
    path = Path(value)
    try:
        if path == Path("/") or path.resolve() != path:
            raise ValueError("isolated_operation requires absolute physical socket paths")
    except (OSError, RuntimeError) as exc:
        raise ValueError("isolated_operation socket path is unavailable") from exc
    return path


def parse_settings(raw, agents, boundary: lane_write_policy.BoundarySettings | None,
                   *, artifact: artifact_peer.Settings | None = None, state: Path | None = None) -> Settings | None:
    if raw is None:
        return None
    if not isinstance(raw, dict) or raw.keys() != Settings.__dataclass_fields__.keys():
        raise ValueError("isolated_operation requires exactly the v1 settings")
    if boundary is None:
        raise ValueError("isolated_operation requires lane_write_boundary")
    lane, agent_id = raw["lane"], raw["agent_id"]
    if not isinstance(lane, str) or not lane:
        raise ValueError("isolated_operation requires a named lane")
    if not isinstance(agent_id, str) or str(uuid.UUID(agent_id)) != agent_id:
        raise ValueError("isolated_operation requires a canonical agent_id UUID")
    if not isinstance(agents, list) or not all(isinstance(agent, dict) for agent in agents):
        raise ValueError("isolated_operation requires a configured agent inventory")
    matches = [agent for agent in agents if agent.get("name") == lane]
    if (len(matches) != 1 or matches[0].get("launch_mode", "") not in ("", "interactive")
            or matches[0].get("agent_id") != agent_id):
        raise ValueError("isolated_operation agent_id must match its configured interactive lane")
    for field in ("operation", "grant_id"):
        if not isinstance(raw[field], str) or not _IDENTIFIER.fullmatch(raw[field]):
            raise ValueError(f"isolated_operation requires a fixed {field} identifier")
    for field in ("expected_executor_uid", "expected_executor_gid"):
        if type(raw[field]) is not int or not 0 <= raw[field] < 2**32 - 1:
            raise ValueError(f"isolated_operation requires an explicit {field}")

    paths = {field: _socket_path(raw[field]) for field in ("ingress_socket", "executor_socket", "readback_socket")}
    settings = Settings(**(raw | paths))
    ingress, executor, readback = settings.ingress_socket, settings.executor_socket, settings.readback_socket
    grants = dict(boundary.lane_unix_sockets)
    if [name for name, paths in grants.items() if ingress in paths] != [lane]:
        raise ValueError("isolated_operation ingress requires a Unix grant exclusive to its lane")
    if not any(settings.identity_path.parent.is_relative_to(path) and path.is_dir()
               for path in boundary.protected_paths):
        raise ValueError("isolated_operation ingress and owner record require a protected directory")
    reserved = {boundary.tmux_socket, boundary.provenance_socket, lane_write_policy.SYSTEM_RESOLVER_SOCKET}
    if artifact is not None:
        reserved.update((artifact.socket, *artifact.broker_sockets.values()))
    endpoints = {ingress, executor, readback, settings.identity_path}
    if (len(endpoints) != 4 or endpoints & reserved
            or any((endpoints - {ingress}).intersection(paths) for paths in grants.values())):
        raise ValueError("isolated_operation sockets and owner record require separate endpoints")
    directory = readback.parent
    if not directory.is_dir() or not any(directory.is_relative_to(path) and path.is_dir()
                                         for path in boundary.protected_paths):
        raise ValueError("isolated_operation readback requires a protected directory")
    other_endpoints = (endpoints - {readback}) | reserved | {path for paths in grants.values() for path in paths}
    if any(path.is_relative_to(directory) for path in other_endpoints):
        raise ValueError("isolated_operation readback requires a dedicated directory")
    private = (boundary.provenance_socket.parent, state)
    if any(directory.is_relative_to(path) or path.is_relative_to(directory)
           for path in private if path is not None):
        raise ValueError("isolated_operation readback must be separate from private state and provenance")
    return settings


def _unique_pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def _invalid_constant(_):
    raise ValueError("nonfinite JSON value")


def _wire(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii") + b"\n"


def _timeout(sock: socket.socket, deadline: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    sock.settimeout(remaining)


def _read_frame(sock: socket.socket, limit: int, deadline: float) -> dict:
    data = bytearray()
    while len(data) <= limit:
        _timeout(sock, deadline)
        chunk = sock.recv(limit + 1 - len(data))
        if not chunk:
            if not data.endswith(b"\n") or data.count(b"\n") != 1:
                break
            value = json.loads(data[:-1].decode("utf-8"), object_pairs_hook=_unique_pairs,
                               parse_constant=_invalid_constant)
            if isinstance(value, dict):
                return value
            break
        data.extend(chunk)
    raise ValueError("invalid JSON frame")


def _executor_credentials(sock: socket.socket) -> tuple[int, int]:
    uid, gid = ctypes.c_uint(), ctypes.c_uint()
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.getpeereid(sock.fileno(), ctypes.byref(uid), ctypes.byref(gid)):
        raise OSError("executor peer credentials unavailable")
    return uid.value, gid.value


def _owned_directory(path: Path, *, mode: int | None = None, group: int | None = None) -> None:
    info = path.lstat()
    permissions = stat.S_IMODE(info.st_mode)
    safe_mode = (permissions & 0o022) == 0 if mode is None else permissions == mode
    if (path.resolve(strict=True) != path or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid() or not safe_mode or (group is not None and info.st_gid != group)):
        raise OSError("isolated_operation requires protected physical socket directories")


def _assert_lock(fd: int, path: Path):
    from .launch_guard import assert_held
    return assert_held(fd, path)


def _owner_record(darwin: artifact_peer.Darwin, fd: int, lock: Path) -> dict:
    from .adapters.base import precise_stamp

    info = _assert_lock(fd, lock)
    process = darwin.process(os.getpid())
    start = precise_stamp(process.pid)
    if not start or process.uid != os.geteuid():
        raise OSError("isolated_operation supervisor identity unavailable")
    return {"pid": process.pid, "uid": process.uid, "unique_id": process.unique,
            "pid_version": process.version, "start_stamp": start,
            "lock_dev": info.st_dev, "lock_ino": info.st_ino}


def _publish_owner(path: Path, data: dict) -> None:
    try:
        previous = path.lstat()
    except FileNotFoundError:
        pass
    else:
        if (not stat.S_ISREG(previous.st_mode) or previous.st_uid != os.geteuid()
                or previous.st_nlink != 1 or stat.S_IMODE(previous.st_mode) != 0o444):
            raise OSError("isolated_operation owner record is occupied")
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".isolated-owner-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(_wire(data))
            stream.flush()
            os.fchmod(stream.fileno(), 0o444)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def supervisor_peer(conn: socket.socket, readback_path: Path, expected_uid: int) -> dict:
    """Verify that the executor's accepted peer still holds the supervisor lock."""
    from .adapters.base import precise_stamp

    deadline = time.monotonic() + IO_SECONDS
    identity = artifact_peer.peer_token(conn)
    uid, pid, _ = identity
    if uid != expected_uid:
        raise artifact_peer.Denied("peer_changed")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as readback:
        _timeout(readback, deadline)
        readback.connect(str(readback_path))
        if artifact_peer.peer_token(readback) != identity:
            raise artifact_peer.Denied("peer_changed")
        readback.shutdown(socket.SHUT_WR)
        reply = _read_frame(readback, MAX_REQUEST, deadline)
    stamp = precise_stamp(pid)
    if (reply.keys() != {"version", "ok", "operation", "service_uid", "pid", "start"}
            or type(reply["version"]) is not int or reply["version"] != VERSION or reply["ok"] is not True
            or reply["operation"] != READBACK_OPERATION
            or type(reply["service_uid"]) is not int or reply["service_uid"] != uid
            or type(reply["pid"]) is not int or reply["pid"] != pid
            or not stamp or reply["start"] != stamp):
        raise artifact_peer.Denied("peer_changed")
    return reply


class Service:
    def __init__(self, settings: Settings, registry: Path, lock: Path, lock_fd: int,
                 lanes, stop: threading.Event):
        self.settings = settings
        self.lock = lock
        self.lock_fd = lock_fd
        self.stop = stop
        self.registry = registry.absolute().as_uri() + "?mode=rw"
        self.bindings = artifact_peer.Bindings(lanes, registry, stop)

    def register(self, attempt, issued, pane: artifact_peer.PaneDelivery, agent_id: str) -> None:
        self.bindings.register(attempt, issued, pane, agent_id=agent_id)

    def revoke(self, attempt: str) -> None:
        self.bindings.revoke(attempt)

    def _exhausted(self) -> bool:
        with closing(sqlite3.connect(self.registry, uri=True, timeout=.1)) as db:
            return db.execute("SELECT 1 FROM isolated_operation_grants WHERE grant_id=?",
                              (self.settings.grant_id,)).fetchone() is not None

    def _consume(self, binding: artifact_peer.Binding) -> dict:
        launch = binding.launch
        with closing(sqlite3.connect(self.registry, uri=True, timeout=.1)) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA fullfsync=ON")
            with db:
                db.execute("BEGIN IMMEDIATE")
                expires = self.bindings.active(launch, binding.root, db=db)
                if expires != binding.expires:
                    raise artifact_peer.Denied("binding_inactive")
                request = {
                    "version": VERSION, "run_id": str(uuid.uuid4()), "grant_id": self.settings.grant_id,
                    "operation": self.settings.operation, "lane": launch.lane, "agent_id": launch.agent_id,
                    "attempt": launch.attempt, "turn": launch.turn,
                    "checkout_generation": launch.generation, "expires_at_unix": expires,
                }
                inserted = db.execute(
                    "INSERT INTO isolated_operation_grants (grant_id, run_id, lane, agent_id, attempt,"
                    " turn, checkout_generation, expires_at_unix, operation, consumed_at)"
                    " VALUES (:grant_id, :run_id, :lane, :agent_id, :attempt, :turn, :checkout_generation,"
                    " :expires_at_unix, :operation, :consumed_at) ON CONFLICT(grant_id) DO NOTHING",
                    request | {"consumed_at": time.time()},
                )
                if inserted.rowcount != 1:
                    raise artifact_peer.Denied("grant_exhausted")
        return request

    def _executor(self, request: dict) -> dict:
        deadline = time.monotonic() + IO_SECONDS
        path = self.settings.executor_socket
        if path.resolve(strict=True) != path or not stat.S_ISSOCK(path.lstat().st_mode):
            raise OSError("isolated_operation requires a physical executor socket")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            _timeout(peer, deadline)
            peer.connect(str(path))
            if _executor_credentials(peer) != (self.settings.expected_executor_uid, self.settings.expected_executor_gid):
                raise artifact_peer.Denied("executor_uid_mismatch")
            if self.stop.is_set() or request["expires_at_unix"] <= time.time():
                raise artifact_peer.Denied("binding_inactive")
            _timeout(peer, deadline)
            peer.sendall(_wire(request))
            peer.shutdown(socket.SHUT_WR)
            return _read_frame(peer, MAX_REPLY, deadline)

    def _reply(self, conn: socket.socket) -> dict:
        try:
            request = _read_frame(conn, MAX_REQUEST, time.monotonic() + IO_SECONDS)
        except (ValueError, RecursionError, TimeoutError):
            raise artifact_peer.Denied("invalid_request") from None
        if (request.keys() != {"version", "operation"} or type(request["version"]) is not int
                or request["version"] != VERSION or not isinstance(request["operation"], str)):
            raise artifact_peer.Denied("invalid_request")
        if request["operation"] != self.settings.operation:
            raise artifact_peer.Denied("operation_not_allowed")
        if self._exhausted():
            raise artifact_peer.Denied("grant_exhausted")
        binding = self.bindings.bind_peer(conn, self.settings.lane, agent_id=self.settings.agent_id)
        wire = self._consume(binding)
        current = self.bindings.bind_peer(conn, self.settings.lane, agent_id=self.settings.agent_id)
        if current != binding:
            raise artifact_peer.Denied("peer_changed")
        _assert_lock(self.lock_fd, self.lock)
        reply = self._executor(wire)
        return {"version": VERSION, "ok": True, "run_id": wire["run_id"], "grant_id": wire["grant_id"],
                "operation": wire["operation"], "executor_reply": reply}

    def _serve(self, conn: socket.socket) -> None:
        try:
            reply = _wire(self._reply(conn))
        except artifact_peer.Denied as exc:
            code = str(exc)
            reply = _wire({"version": VERSION, "ok": False, "error": code if code in _PEER_REFUSALS else "unavailable"})
        except (OSError, ValueError, sqlite3.Error, RuntimeError):
            reply = _wire({"version": VERSION, "ok": False, "error": "unavailable"})
        conn.settimeout(IO_SECONDS)
        conn.sendall(reply)

    def _serve_readback(self, conn: socket.socket) -> None:
        try:
            if _executor_credentials(conn) != (self.settings.expected_executor_uid, self.settings.expected_executor_gid):
                reply = {"ok": False, "error": "peer_denied"}
            else:
                conn.settimeout(IO_SECONDS)
                if conn.recv(1):
                    reply = {"ok": False, "error": "invalid_request"}
                else:
                    owner = _owner_record(self.bindings.darwin, self.lock_fd, self.lock)
                    reply = {"ok": True, "operation": READBACK_OPERATION,
                             "service_uid": owner["uid"], "pid": owner["pid"], "start": owner["start_stamp"]}
        except (OSError, ValueError, RuntimeError, artifact_peer.Denied):
            reply = {"ok": False, "error": "unavailable"}
        conn.settimeout(IO_SECONDS)
        conn.sendall(_wire({"version": VERSION} | reply))

    def _remove_stale_socket(self, path: Path, mode: int, group: int | None) -> None:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != mode
                or (group is not None and info.st_gid != group)):
            raise OSError("isolated_operation socket path is occupied")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.settimeout(IO_SECONDS)
            try:
                probe.connect(str(path))
            except ConnectionRefusedError:
                pass
            else:
                raise OSError("isolated_operation socket already has a listener")
        _unlink_owned(path, info)

    def _listen(self, cleanup: ExitStack, path: Path, mode: int, group: int | None = None) -> socket.socket:
        self._remove_stale_socket(path, mode, group)
        listener = cleanup.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
        listener.bind(str(path))
        info = path.lstat()
        cleanup.callback(_unlink_owned, path, info)
        if group is not None and info.st_gid != group:
            os.chown(path, -1, group, follow_symlinks=False)
        path.chmod(mode)
        listener.listen(8)
        listener.settimeout(.2)
        return listener

    def _accept(self, listener: socket.socket, serve, done: threading.Event) -> None:
        while not self.stop.is_set() and not done.is_set():
            try:
                connection, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            try:
                with connection:
                    serve(connection)
            except OSError:
                continue

    def start(self) -> threading.Thread:
        path, owner_path = self.settings.ingress_socket, self.settings.identity_path
        readback_path, group = self.settings.readback_socket, self.settings.expected_executor_gid
        owner = _owner_record(self.bindings.darwin, self.lock_fd, self.lock)
        _owned_directory(owner_path.parent)
        _owned_directory(path.parent, mode=0o700)
        _owned_directory(readback_path.parent, mode=0o710, group=group)
        done = threading.Event()
        with ExitStack() as cleanup:
            readback = self._listen(cleanup, readback_path, 0o660, group)
            ingress = self._listen(cleanup, path, 0o600)
            _publish_owner(owner_path, owner)
            cleanup.callback(_unlink_owned, owner_path, owner_path.lstat())
            owned = cleanup.pop_all()

        def run():
            with owned:
                # The executor calls readback while the ingress worker is waiting for its reply.
                worker = threading.Thread(target=self._accept, args=(readback, self._serve_readback, done),
                                          daemon=True, name="isolated-operation-readback")
                worker.start()
                try:
                    self._accept(ingress, self._serve, done)
                finally:
                    done.set()
                    worker.join()

        thread = threading.Thread(target=run, daemon=True, name="isolated-operation")
        try:
            thread.start()
        except RuntimeError:
            owned.close()
            raise
        return thread


def _unlink_owned(path: Path, info: os.stat_result | None) -> None:
    if info is not None:
        try:
            current = path.lstat()
            if (info.st_dev, info.st_ino) == (current.st_dev, current.st_ino):
                path.unlink()
        except FileNotFoundError:
            pass
