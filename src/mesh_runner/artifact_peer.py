"""Host-side mesh-artifact peer admission on Darwin."""
from __future__ import annotations

import array
import ctypes
import json
import os
import socket
import sqlite3
import stat
import struct
import sys
import threading
import time
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

if __package__:
    from . import headless_enrollment
else:
    import headless_enrollment

if TYPE_CHECKING:
    from .lane_write_policy import BoundarySettings, LaneWritePolicy


VERSION = 1
REQUEST = b"\x01"
SOL_LOCAL = 0
LOCAL_PEERTOKEN = 6
MAX_REPLY = 4096
MAX_PROCESS_DEPTH = 64
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


@dataclass(frozen=True)
class Settings:
    socket: Path
    broker_sockets: dict[str, Path]
    headless_lanes: frozenset[str] = frozenset()
    headless_task_routes: dict[str, headless_enrollment.TaskRoute] = field(default_factory=dict)


def parse_settings(raw, agents: list[dict], *, boundary: BoundarySettings | None = None,
                   state: Path | None = None) -> Settings | None:
    if raw is None:
        return None
    required = {"socket", "broker_sockets"}
    if not isinstance(raw, dict) or not required <= raw.keys() <= required | {"headless_task_routes"}:
        raise ValueError("artifact_peer_admission requires socket and broker_sockets")

    def path(value):
        if (not isinstance(value, str) or not value.startswith("/") or value.startswith("//")
                or value != os.path.normpath(value) or "\0" in value or len(os.fsencode(value)) > 103):
            raise ValueError("artifact_peer_admission requires absolute physical socket paths (max 103 bytes)")
        return Path(value)

    brokers = raw["broker_sockets"]
    if not isinstance(brokers, dict) or not brokers:
        raise ValueError("artifact_peer_admission requires named broker sockets")
    modes = {agent["name"]: agent.get("launch_mode", "") for agent in agents}
    task_routes = headless_enrollment.parse_task_routes(raw, agents, guarded=boundary is not None)
    if boundary is None and any(modes.get(name) != "headless" for name in brokers):
        raise ValueError("artifact_peer_admission broker_sockets must name explicitly headless lanes")
    headless_lanes = frozenset(name for name in brokers if modes.get(name) == "headless")
    settings = Settings(path(raw["socket"]), {name: path(value) for name, value in brokers.items()},
                        headless_lanes.union(task_routes), task_routes)
    if len({settings.socket, *settings.broker_sockets.values()}) != len(brokers) + 1:
        raise ValueError("artifact_peer_admission socket paths must be distinct")
    if boundary is not None:
        if any(modes.get(name) not in ("", "interactive", "headless") for name in brokers):
            raise ValueError("artifact_peer_admission guarded broker_sockets must name configured lanes")
        if (state is None or settings.socket == state or not settings.socket.is_relative_to(state)
                or settings.socket in (boundary.tmux_socket, boundary.provenance_socket)):
            raise ValueError("artifact_peer_admission requires a separate socket in private state")
        grants = dict(boundary.lane_unix_sockets)
        if any(endpoint not in grants.get(name, ()) for name, endpoint in settings.broker_sockets.items()):
            raise ValueError("artifact_peer_admission broker socket requires a matching lane Unix grant")
    return settings


class Denied(Exception):
    pass


@dataclass(frozen=True)
class Process:
    pid: int
    ppid: int
    uid: int
    unique: int
    parent_unique: int
    version: int

    @property
    def launch_identity(self) -> tuple[int, int, int, int, int]:
        # XNU preserves p_uniqueid across exec and assigns a new one on fork.
        # p_idversion can change on exec and is still used for live peer checks.
        return self.pid, self.ppid, self.uid, self.unique, self.parent_unique


class Darwin:
    def __init__(self):
        if sys.platform != "darwin":
            raise OSError("artifact peer admission is supported only on Darwin")
        self.pidinfo = ctypes.CDLL("/usr/lib/libproc.dylib").proc_pidinfo
        self.pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        self.pidinfo.restype = ctypes.c_int

    def info(self, pid: int, flavor: int, size: int, reason: str) -> bytes:
        data = ctypes.create_string_buffer(size)
        if self.pidinfo(pid, flavor, 0, data, size) != size:
            raise Denied(reason)
        return data.raw

    def process(self, pid: int) -> Process:
        # PROC_PIDT_BSDINFOWITHUNIQID: proc_bsdinfo followed by proc_uniqidentifierinfo.
        data = self.info(pid, 18, 192, "peer_unavailable")
        status, _, actual, parent, uid = struct.unpack_from("=5I", data, 4)
        unique, parent_unique, version = struct.unpack_from("=QQI", data, 152)
        if actual != pid or status not in (2, 3, 4) or not unique:
            raise Denied("peer_unavailable")
        return Process(pid, parent, uid, unique, parent_unique, version)

    def cwd(self, pid: int) -> tuple[Path, tuple[int, int]]:
        # PROC_PIDVNODEPATHINFO returns cwd first, with dev, inode and path in vnode_info_path.
        data = self.info(pid, 9, 2352, "cwd_unavailable")
        path = Path(os.fsdecode(data[152:1176].split(b"\0", 1)[0]))
        if not path.is_absolute():
            raise Denied("cwd_unavailable")
        return path, struct.unpack_from("=I4xQ", data)


@dataclass(frozen=True)
class Root:
    recorded: str
    path: Path
    identity: tuple[int, int]
    slot: tuple[str, str, str]


@dataclass(frozen=True)
class PaneDelivery:
    journal: Path
    token: str
    digest: str
    policy: LaneWritePolicy


@dataclass(frozen=True)
class Launch:
    lane: str
    attempt: str
    mode: str
    turn: int
    generation: int
    lease: tuple[str, str]
    process: Process
    roots: tuple[Root, ...]
    pane: PaneDelivery | None
    policy: LaneWritePolicy | None
    agent_id: str = ""


@dataclass(frozen=True)
class Binding:
    launch: Launch
    root: Root
    chain: tuple[Process, ...]
    cwd: Path
    vnode: tuple[int, int]
    expires: float


def peer_token(peer: socket.socket) -> tuple[int, int, int]:
    audit = struct.unpack("=8I", peer.getsockopt(SOL_LOCAL, LOCAL_PEERTOKEN, 32))
    return audit[1], audit[5], audit[7]  # effective UID, PID, PID version


def identity(stat) -> tuple[int, int]:
    return stat.st_dev & 0xFFFFFFFF, stat.st_ino


def physical_ancestors(path: Path, expected: tuple[int, int]) -> set[tuple[int, int]]:
    fd = os.open(path, DIRECTORY)
    try:
        current = identity(os.fstat(fd))
        if current != expected:
            raise Denied("cwd_unavailable")
        seen = {current}
        for _ in range(256):
            parent_fd = os.open("..", DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = parent_fd
            parent = identity(os.fstat(fd))
            if parent == current:
                return seen
            if parent in seen:
                break
            seen.add(parent)
            current = parent
        raise Denied("cwd_unavailable")
    finally:
        os.close(fd)


class Bindings:
    def __init__(self, lanes, registry: Path, stop: threading.Event):
        self.lanes = frozenset(lanes)
        self.stop = stop
        self.registry = registry.absolute().as_uri() + "?mode=ro"
        self.darwin = Darwin()
        self.supervisor = self.darwin.process(os.getpid())
        self._lock = threading.Lock()
        self._launches: dict[str, Launch] = {}

    @staticmethod
    def _slot(db, path: str):
        return db.execute("SELECT attempt, pool, updated_at FROM slots WHERE path=? AND state='leased'",
                          (path,)).fetchone()

    def register(self, attempt, issued: list[str], pane: PaneDelivery | None = None, *,
                 policy: LaneWritePolicy | None = None, agent_id: str = "") -> None:
        """Bind the supervisor child after the registry commits running.

        For tmux, the child is the driver that attests the new pane in the delivery journal.
        """
        if attempt.agent not in self.lanes or attempt.mode not in ("work", "review"):
            return
        self.revoke(attempt.id)
        generation = attempt.checkout.get("generation")
        lease = attempt.checkout.get("session_id"), attempt.checkout.get("request_id")
        if (type(generation) is not int or generation < 1 or not all(lease)
                or len(issued) != len(attempt.workspaces)):
            return
        try:
            process = self.darwin.process(attempt.pid)
            if ((process.ppid, process.parent_unique) != (self.supervisor.pid, self.supervisor.unique)
                    or process.uid != os.geteuid()):
                return
            roots = []
            with closing(sqlite3.connect(self.registry, uri=True, timeout=.1)) as db:
                for value, physical in zip(attempt.workspaces, issued, strict=True):
                    slot = self._slot(db, value)
                    if not slot or slot[0] != attempt.id or slot[1].partition("/")[0] != attempt.agent:
                        continue
                    path = Path(value).resolve(strict=True)
                    if path == Path(physical):
                        roots.append(Root(value, path, identity(path.stat()), slot))
        except (Denied, OSError, RuntimeError, sqlite3.Error):
            return
        if roots:
            launch = Launch(attempt.agent, attempt.id, attempt.mode, attempt.turns,
                            generation, lease, process, tuple(roots), pane, policy, agent_id)
            with self._lock:
                self._launches[attempt.id] = launch

    def revoke(self, attempt: str) -> None:
        with self._lock:
            self._launches.pop(attempt, None)

    def _snapshot(self) -> tuple[Launch, ...]:
        with self._lock:
            return tuple(self._launches.values())

    def _process_root(self, launch: Launch) -> Process | None:
        delivery = launch.pane
        if delivery is None:
            return launch.process
        from .adapters.base import precise_stamp

        try:
            journal = json.loads(delivery.journal.read_text())
            if (not isinstance(journal, dict) or journal.get("token") != delivery.token
                    or journal.get("sha256") != delivery.digest or journal.get("fresh_pane") is not True
                    or journal.get("phase") not in ("send-intent", "accepted")):
                return None
            pane_id, raw_pid, stamp = journal["pane_policy_identity"]
            if not (isinstance(pane_id, str) and pane_id.startswith("%") and pane_id[1:].isdigit()
                    and isinstance(raw_pid, str) and raw_pid.isascii() and raw_pid.isdigit()
                    and isinstance(stamp, str) and stamp):
                return None
            process = self.darwin.process(int(raw_pid))
            if (self.darwin.process(launch.process.pid).launch_identity != launch.process.launch_identity
                    or process.uid != launch.process.uid or precise_stamp(process.pid) != stamp
                    or not delivery.policy.confirms(process.pid)
                    or self.darwin.process(process.pid).launch_identity != process.launch_identity
                    or precise_stamp(process.pid) != stamp):
                return None
            return process
        except (Denied, OSError, KeyError, TypeError, ValueError, OverflowError):
            return None

    def _ancestry(self, pid: int, uid: int, version: int,
                  panes: set[tuple[int, int, int, int, int]]) -> tuple[Process, ...]:
        first = self.darwin.process(pid)
        if (first.uid, first.version) != (uid, version) or uid != os.geteuid():
            raise Denied("peer_changed")
        chain = [first]
        for _ in range(MAX_PROCESS_DEPTH):
            child = chain[-1]
            if (child.launch_identity in panes
                    or (child.ppid, child.parent_unique) == (self.supervisor.pid, self.supervisor.unique)):
                return tuple(chain)
            if child.ppid <= 1 or not child.parent_unique:
                raise Denied("binding_missing")
            parent = self.darwin.process(child.ppid)
            if parent.unique != child.parent_unique or parent.uid != uid or parent in chain:
                raise Denied("peer_changed")
            chain.append(parent)
        raise Denied("binding_missing")

    def active(self, launch: Launch, root: Root, *, db=None) -> float:
        if db is None:
            with closing(sqlite3.connect(self.registry, uri=True, timeout=.1)) as readable:
                readable.execute("BEGIN")
                return self.active(launch, root, db=readable)
        row = db.execute(
            "SELECT agent, state, mode, pid, turns, checkout, workspaces FROM attempts WHERE id=?",
            (launch.attempt,),
        ).fetchone()
        slot = self._slot(db, root.recorded)
        if not row or row[:5] != (launch.lane, "running", launch.mode, launch.process.pid, launch.turn):
            raise Denied("binding_inactive")
        checkout = json.loads(row[5])
        try:
            expiry = datetime.fromisoformat(checkout.get("expires_at", "").replace("Z", "+00:00"))
            if expiry.utcoffset() is None:
                raise ValueError
            expires = expiry.timestamp()
        except (AttributeError, TypeError, ValueError, OverflowError):
            raise Denied("binding_inactive") from None
        if (checkout.get("generation") != launch.generation or expires <= time.time()
                or (checkout.get("session_id"), checkout.get("request_id")) != launch.lease
                or slot != root.slot or root.recorded not in json.loads(row[6])
                or Path(root.recorded).resolve(strict=True) != root.path
                or identity(root.path.stat()) != root.identity):
            raise Denied("binding_inactive")
        return expires

    def bind_peer(self, peer: socket.socket, lane: str, *, agent_id: str | None = None) -> Binding:
        uid, pid, version = peer_token(peer)
        roots_by_launch = [(launch, self._process_root(launch)) for launch in self._snapshot()]
        panes = {process.launch_identity for launch, process in roots_by_launch if launch.pane and process}
        chain = self._ancestry(pid, uid, version, panes)
        lineage = {process.launch_identity for process in chain}
        matches = [(launch, process) for launch, process in roots_by_launch if process and process.launch_identity in lineage]
        if not matches:
            raise Denied("binding_missing")
        if len(matches) != 1:
            raise Denied("binding_ambiguous")
        launch, process = matches[0]
        if launch.lane != lane or (agent_id is not None and launch.agent_id != agent_id):
            raise Denied("lane_mismatch")
        if agent_id is not None and launch.pane is None:
            raise Denied("binding_missing")
        path, vnode = self.darwin.cwd(pid)
        ancestors = physical_ancestors(path, vnode)
        roots = [root for root in launch.roots if root.identity in ancestors]
        if not roots:
            raise Denied("cwd_outside_checkout")
        if len(roots) != 1:
            raise Denied("binding_ambiguous")
        root = roots[0]
        self.active(launch, root)
        if launch.pane is not None:
            current = self._process_root(launch)
            if current is None or current.launch_identity != process.launch_identity or not launch.pane.policy.confirms(pid):
                raise Denied("binding_inactive")
        if launch.policy is not None and not launch.policy.confirms(pid):
            raise Denied("binding_inactive")
        if self._ancestry(pid, uid, version, panes) != chain or self.darwin.cwd(pid) != (path, vnode):
            raise Denied("peer_changed")
        expires = self.active(launch, root)
        with self._lock:
            if self.stop.is_set() or self._launches.get(launch.attempt) is not launch:
                raise Denied("binding_inactive")
        return Binding(launch, root, chain, path, vnode, expires)


class Producer(Bindings):
    def __init__(self, settings: Settings, registry: Path, stop: threading.Event):
        super().__init__(settings.broker_sockets, registry, stop)
        self.settings = settings
        self.routes = {str(path): lane for lane, path in settings.broker_sockets.items()}

    def admit(self, fd: int) -> dict:
        peer = socket.socket(fileno=fd)
        try:
            if peer.family != socket.AF_UNIX or peer.type != socket.SOCK_STREAM:
                raise Denied("broker_mismatch")
            lane = self.routes.get(peer.getsockname())
            if lane is None:
                raise Denied("broker_mismatch")
            peer.getpeername()  # Must be an established connection.
            binding = self.bind_peer(peer, lane)
        finally:
            peer.detach()  # The receive loop owns the descriptor.
        launch, root = binding.launch, binding.root
        return {"version": VERSION, "ok": True, "lane": lane, "attempt": launch.attempt,
                "turn": launch.turn, "checkout_generation": launch.generation, "expires_at_unix": binding.expires,
                "cwd": str(binding.cwd), "worktree": {"path": str(root.path), "dev": str(root.identity[0]),
                                                     "ino": str(root.identity[1])}}

    def _serve(self, conn: socket.socket) -> None:
        conn.settimeout(.2)
        fds = array.array("i")
        try:
            request, ancillary, flags, _ = conn.recvmsg(2, socket.CMSG_SPACE(4 * fds.itemsize))
            for level, kind, value in ancillary:
                if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                    fds.frombytes(value[:len(value) - len(value) % fds.itemsize])
            for fd in fds:
                os.set_inheritable(fd, False)
            if (request != REQUEST or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
                    or len(fds) != 1 or len(ancillary) != 1):
                raise Denied("invalid_request")
            reply = self.admit(fds[0])
        except Denied as exc:
            reply = {"version": VERSION, "ok": False, "error": str(exc)}
        except (OSError, sqlite3.Error, ValueError, RuntimeError):
            reply = {"version": VERSION, "ok": False, "error": "unavailable"}
        finally:
            for fd in fds:
                os.close(fd)
        wire = json.dumps(reply, separators=(",", ":")).encode("ascii") + b"\n"
        if len(wire) > MAX_REPLY:
            wire = b'{"version":1,"ok":false,"error":"unavailable"}\n'
        conn.sendall(wire)

    def start(self) -> threading.Thread:
        path = self.settings.socket
        for endpoint in (path, *self.settings.broker_sockets.values()):
            parent = endpoint.parent
            info = parent.stat()
            if (parent.resolve(strict=True) != parent or not stat.S_ISDIR(info.st_mode)
                    or info.st_uid != os.geteuid()
                    or info.st_mode & 0o077):
                raise OSError("artifact peer admission requires private physical socket directories")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        bound = None
        try:
            listener.bind(str(path))
            bound = identity(path.stat())
            path.chmod(0o600)
            listener.listen(8)
            listener.settimeout(.2)
        except OSError:
            listener.close()
            if bound is not None and path.exists() and identity(path.stat()) == bound:
                path.unlink()
            raise

        def run():
            with listener:
                while not self.stop.is_set():
                    try:
                        conn, _ = listener.accept()
                    except TimeoutError:
                        continue
                    except OSError:
                        break
                    try:
                        with conn:
                            self._serve(conn)
                    except OSError:
                        continue
            if path.exists() and identity(path.stat()) == bound:
                path.unlink()

        thread = threading.Thread(target=run, daemon=True, name="artifact-peer-admission")
        thread.start()
        return thread
