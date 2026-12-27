"""Build the Darwin write filter for the supervisor's private filesystem paths."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import tempfile
import time
from typing import TYPE_CHECKING, Iterable, Mapping

if TYPE_CHECKING:
    from .platform_boundary import ConfinementBackend


VERIFIED_PROFILE = "lane_write_boundary_sha256"
VERIFIED_ROUTED_PROFILES = "lane_write_boundary_routed_sha256"
SYSTEM_RESOLVER_SOCKET = Path("/private/var/run/mDNSResponder")


@dataclass(frozen=True)
class BoundarySettings:
    protected_paths: tuple[Path, ...]
    tmux_socket: Path
    provenance_socket: Path
    system_dns: bool = False
    workspace_pool_aliases: tuple[tuple[str, Path], ...] = ()
    lane_unix_sockets: tuple[tuple[str, tuple[Path, ...]], ...] = ()
    # Set only by validated isolated_operation settings, never by the boundary table.
    runner_ingress: Path | None = None
    executor_socket: Path | None = None
    readback_socket: Path | None = None
    loopback_tcp: bool = False

    def profile_digests(self, release: Path, config: Path, state: Path, pool_root: Path, *,
                        pool_owners: Mapping[str, bool]) -> dict:
        default = self.bind(release, config, state, pool_root, pool_owners=pool_owners)
        return {
            VERIFIED_PROFILE: default.digest,
            VERIFIED_ROUTED_PROFILES: {
                lane: self.bind(release, config, state, pool_root, pool_owners=pool_owners, lane=lane).digest
                for lane, _ in self.lane_unix_sockets
            },
        }

    def bind(self, release: Path, config: Path, state: Path, pool_root: Path, *,
             pool_owners: Mapping[str, bool] | None = None, lane: str | None = None,
             confinement: ConfinementBackend | None = None) -> LaneWritePolicy:
        if not release.is_dir() or not config.is_file() or not state.is_dir():
            raise ValueError("lane write boundary requires release, configuration and state")
        sockets = (self.tmux_socket, self.provenance_socket)
        if not self.tmux_socket.is_relative_to(state):
            raise ValueError("lane write boundary requires its tmux socket in private state")
        for endpoint in sockets:
            try:
                mode = endpoint.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISSOCK(mode):
                raise ValueError("lane write boundary endpoint is not a Unix socket")
        protected = (release, config, state, self.provenance_socket.parent, *self.protected_paths)
        pool_root = _physical(pool_root)
        if not pool_root.is_dir():
            raise ValueError("lane write boundary requires a physical workspace pool directory")
        owners = pool_owners or {}
        routes = dict(self.lane_unix_sockets)
        if not routes.keys() <= owners.keys():
            raise ValueError("lane write boundary Unix socket lane is not configured")
        anchors = (pool_root,)
        overlap = tuple(path for path in protected if _overlap(pool_root, path))
        if self.workspace_pool_aliases:
            if not overlap or set(overlap) != {state} or pool_root == state:
                raise ValueError("lane write boundary workspace aliases require a registry inside private state")
            anchors += self._workspace_alias_anchors(pool_root, protected, owners, routes.keys())
        elif overlap:
            raise ValueError("lane write boundary workspace pool overlaps protected paths")
        route_sockets = tuple(endpoint for endpoints in routes.values() for endpoint in endpoints)
        for endpoint in route_sockets:
            if (endpoint in sockets or endpoint == SYSTEM_RESOLVER_SOCKET or
                    any(endpoint.is_relative_to(path) for path in (release, state, self.provenance_socket.parent)) or
                    not any(endpoint.is_relative_to(path) and path.is_dir() for path in self.protected_paths)):
                raise ValueError("lane write boundary requires a separate protected Unix socket directory")
            try:
                info = _physical(endpoint, socket_path=endpoint == self.runner_ingress).lstat()
            except FileNotFoundError:
                if endpoint == self.runner_ingress:
                    continue
                raise ValueError("lane write boundary Unix socket is unavailable") from None
            except OSError as error:
                raise ValueError("lane write boundary Unix socket is unavailable") from error
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValueError("lane write boundary requires a private Unix socket")
        controls = (*sockets, *route_sockets)
        controls += tuple(path for path in (self.executor_socket, self.readback_socket) if path is not None)
        rules = profile(protected, control_sockets=controls, directory_anchors=anchors,
                        system_dns=self.system_dns, unix_sockets=routes.get(lane, ()),
                        runner_ingress=self.runner_ingress, loopback_tcp=self.loopback_tcp)
        return LaneWritePolicy(rules, config, confinement=confinement)

    def _workspace_alias_anchors(self, root: Path, protected: tuple[Path, ...],
                                 owners: Mapping[str, bool], routed_lanes: Iterable[str]) -> tuple[Path, ...]:
        aliases = dict(self.workspace_pool_aliases)
        required = {"checkpoints", *routed_lanes}
        required.update(name for name, has_repos in owners.items() if has_repos or not _alias_name(name))
        if not required <= aliases.keys():
            raise ValueError("lane write boundary workspace alias is missing")
        for name in owners.keys() - aliases.keys():
            try:
                (root / name).lstat()
            except FileNotFoundError:
                continue
            raise ValueError("lane write boundary workspace alias is missing")
        for name, target in aliases.items():
            alias = root / name
            if not alias.is_symlink():
                raise ValueError("lane write boundary workspace alias is missing")
            try:
                actual = alias.resolve(strict=True)
            except (OSError, RuntimeError) as error:
                raise ValueError("lane write boundary workspace alias is unavailable") from error
            if actual != _physical(target) or not target.is_dir():
                raise ValueError("lane write boundary workspace alias target changed")
            if any(_overlap(target, path) for path in protected):
                raise ValueError("lane write boundary workspace alias target overlaps protected paths")
        return tuple(aliases.values())


def _overlap(a: Path, b: Path) -> bool:
    return a.is_relative_to(b) or b.is_relative_to(a)


def _alias_name(name: object) -> bool:
    return isinstance(name, str) and name.isprintable() and Path(name).name == name and name not in ("", ".", "..")


def parse_settings(raw: object) -> BoundarySettings | None:
    if raw is None:
        return None
    keys = {"protected_paths", "tmux_socket", "provenance_socket"}
    options = {"loopback_tcp", "loopback_tcp_ports", "system_dns", "workspace_pool_aliases", "lane_unix_sockets"}
    if not isinstance(raw, dict) or not keys <= raw.keys() <= keys | options:
        raise ValueError("invalid [runner.lane_write_boundary] settings")
    protected = raw["protected_paths"]
    if not isinstance(protected, list) or not protected:
        raise ValueError("lane write boundary requires explicit protected launch paths")
    paths = [*protected, raw["tmux_socket"], raw["provenance_socket"]]
    if any(not isinstance(path, str) or not path.startswith("/") or Path(path).as_posix() != path
           or not all(char.isprintable() for char in path) for path in paths):
        raise ValueError("lane write boundary requires absolute canonical paths")
    tmux, provenance = Path(paths[-2]), Path(paths[-1])
    if tmux == provenance:
        raise ValueError("lane write boundary requires distinct control sockets")
    if "," in str(tmux):
        raise ValueError("lane write boundary tmux socket cannot contain commas")
    if raw.get("loopback_tcp_ports", []) != []:
        raise ValueError("lane write boundary does not support loopback TCP ports")
    loopback_tcp = raw.get("loopback_tcp", False)
    if type(loopback_tcp) is not bool:
        raise ValueError("lane policy requires a boolean loopback_tcp")
    system_dns = raw.get("system_dns", False)
    if type(system_dns) is not bool:
        raise ValueError("lane policy requires a boolean system_dns")
    aliases = raw.get("workspace_pool_aliases", {})
    if not isinstance(aliases, dict) or any(
        not _alias_name(name)
        or not isinstance(path, str) or not Path(path).is_absolute() or Path(path).as_posix() != path
        or not path.isprintable()
        for name, path in aliases.items()
    ):
        raise ValueError("lane policy requires literal workspace alias names and absolute canonical targets")
    routes = raw.get("lane_unix_sockets", {})
    if not isinstance(routes, dict) or any(
        not isinstance(lane, str) or not lane or not lane.isprintable()
        or not isinstance(endpoints, list) or not endpoints
        or any(not isinstance(endpoint, str) or not Path(endpoint).is_absolute()
               or Path(endpoint).as_posix() != endpoint or not endpoint.isprintable()
               for endpoint in endpoints)
        for lane, endpoints in routes.items()
    ):
        raise ValueError("lane policy requires exact Unix socket paths per lane")
    endpoints = [Path(endpoint) for values in routes.values() for endpoint in values]
    if len(set(endpoints)) != len(endpoints):
        raise ValueError("lane policy requires a unique lane for each Unix socket")
    return BoundarySettings(
        tuple(Path(path) for path in protected), tmux, provenance, system_dns,
        tuple((name, Path(path)) for name, path in sorted(aliases.items())),
        tuple((lane, tuple(sorted(map(Path, paths)))) for lane, paths in sorted(routes.items())),
        loopback_tcp=loopback_tcp,
    )


def _physical(path: Path, *, socket_path: bool = False) -> Path:
    try:
        # A future socket may be absent, but its directory must already be physical.
        resolved = (path.parent.resolve(strict=True) / path.name if socket_path and not path.exists()
                    and not path.is_symlink() else path.resolve(strict=True))
    except (OSError, RuntimeError) as error:
        raise ValueError("lane policy path is unavailable") from error
    if path != resolved or not path.is_absolute() or path == Path("/") or not all(
        char.isprintable() for char in str(path)
    ):
        raise ValueError("lane policy requires an absolute physical path")
    return resolved


def _literal(rule: str, path: Path) -> str:
    return f"({rule} {json.dumps(str(path), ensure_ascii=False)})"


def open_lane_output(path: Path):
    """Open a designated append log before passing its descriptor to a lane."""
    directory = os.open(_physical(path.parent), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(path.name, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                     0o600, dir_fd=directory)
    finally:
        os.close(directory)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid() or info.st_mode & 0o022):
            raise ValueError("lane output must be an unshared supervisor-owned regular file")
        return os.fdopen(fd, "ab")
    except BaseException:
        os.close(fd)
        raise


def profile(protected: Iterable[Path], *, control_sockets: Iterable[Path] = (),
            directory_anchors: Iterable[Path] = (),
            system_dns: bool = False, unix_sockets: Iterable[Path] = (),
            runner_ingress: Path | None = None, loopback_tcp: bool = False) -> str:
    """Protect directory trees, exact files, and the directory entries above them.

    An ancestor rule is literal so writes to unrelated siblings still work.
    Explicit control endpoints are protected from replacement. Outbound
    connections require a specific exception, including traffic to other
    interface addresses on the supervisor host. The caller must supply the
    complete host path inventory and review the authority of each exception.
    """
    paths = {_physical(Path(path)) for path in protected}
    sockets = {_physical(Path(path), socket_path=True) for path in control_sockets}
    allowed_unix = {_physical(Path(path), socket_path=path == runner_ingress) for path in unix_sockets}
    if not allowed_unix <= sockets:
        raise ValueError("lane policy Unix socket grant requires a protected path")
    anchors = {_physical(Path(path)) for path in directory_anchors}
    if not all(path.is_dir() for path in anchors):
        raise ValueError("lane policy directory anchor must be a directory")
    resolver = _physical(SYSTEM_RESOLVER_SOCKET) if system_dns else None
    if resolver is not None:
        info = resolver.lstat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0 or resolver in sockets:
            raise ValueError("lane policy requires the root-owned system resolver socket")
        sockets.add(resolver)
        allowed_unix.add(resolver)
    if not paths:
        raise ValueError("lane policy requires protected paths")
    if any(len(bytes(path)) > 103 for path in sockets):
        raise ValueError("lane policy control socket path is too long")
    roots = {path for path in paths if path.is_dir()}
    ancestors = {parent for path in paths | sockets | anchors for parent in path.parents}
    exact = (paths - roots) | ancestors | sockets | anchors
    lines = ["(version 1)", "(allow default)", "(deny file-write*"]
    lines.extend(f"  {_literal('subpath', path)}" for path in sorted(roots))
    lines.extend(f"  {_literal('literal', path)}" for path in sorted(exact))
    lines.append(")")
    lines.append("(deny network-outbound)")
    if loopback_tcp:
        lines.append('(allow network-outbound (remote tcp "localhost:*"))')
    lines.extend(f"(allow network-outbound (remote unix-socket {_literal('path-literal', endpoint)}))"
                 for endpoint in sorted(allowed_unix))
    lines.extend(("(deny mach-lookup)", "(deny mach-register)", "(deny appleevent-send)",
                  "(deny distributed-notification-post)", "(deny mach-priv-task-port)", "(deny process-info-setcontrol)",
                  "(deny signal)", "(allow signal (target self) (target children))"))
    return "\n".join(lines) + "\n"


def spawn_driver(argv: list[str], cwd: Path, env: dict[str, str], *, stdout, stderr) -> subprocess.Popen:
    """Start the trusted interactive driver without lane interpreter or loader settings."""
    i = argv.index("--")
    with tempfile.TemporaryFile() as child_env:
        child_env.write(json.dumps(env).encode())
        child_env.seek(0)
        fd = child_env.fileno()
        command = [argv[0], "-I", "-S", *argv[1:i], "--driver-env-fd", str(fd), *argv[i:]]
        return subprocess.Popen(command, cwd=cwd, env={}, stdin=subprocess.PIPE, stdout=stdout, stderr=stderr,
                                start_new_session=True, pass_fds=(fd,))


def _platform_boundary():
    if __package__:
        from . import platform_boundary
        return platform_boundary
    import importlib.util
    name = "_mesh_runner_platform_boundary"
    mod = sys.modules.get(name)
    if mod is not None:
        return mod
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name("platform_boundary.py"))
    if spec is None or spec.loader is None:
        raise ImportError("platform_boundary module not found")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _default_confinement() -> ConfinementBackend:
    return _platform_boundary().default_platform(sys.platform).confinement_backend()


@dataclass(frozen=True)
class LaneWritePolicy:
    """A trusted launcher's write policy and kernel witness for its child."""

    profile: str
    witness: Path
    confinement: ConfinementBackend | None = field(default=None, repr=False, compare=False)

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.profile.encode()).hexdigest()

    def _backend(self) -> ConfinementBackend:
        return self.confinement if self.confinement is not None else _default_confinement()

    def command(self, argv: list[str], *, event_file: Path | None = None) -> list[str]:
        policy = self if event_file is None else self.with_event_file(event_file)
        return self._backend().wrap_command(policy.profile, argv)

    def with_event_file(self, event_file: Path) -> LaneWritePolicy:
        event_file = _physical(event_file)
        info = event_file.stat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid() or info.st_mode & 0o077):
            raise ValueError("lane policy requires a private event file")
        rules = self.profile + f"(allow file-write-data {_literal('literal', event_file)})\n"
        return LaneWritePolicy(rules, self.witness, confinement=self.confinement)

    def confirms(self, pid: int) -> bool:
        return (_kernel_write_check(os.getpid(), self.witness, confinement=self.confinement) == 0
                and _kernel_write_check(pid, self.witness, confinement=self.confinement) == 1)

    def pane_identity(self, listing: subprocess.CompletedProcess) -> list[str] | None:
        if __package__:
            from .proc_stamp import precise_stamp
        else:
            from proc_stamp import precise_stamp

        fields = listing.stdout.split()
        if listing.returncode != 0 or len(fields) != 3 or fields[0] != '0' or not fields[2].isdigit():
            return None
        pid = int(fields[2])
        stamp = precise_stamp(pid)
        if stamp and self.confirms(pid) and precise_stamp(pid) == stamp:
            return [fields[1], fields[2], stamp]
        return None

    def spawn(self, argv: list[str], env: dict[str, str], *, stdin, stdout=None, stderr=None,
              start_new_session: bool = False, timeout: float = 10, text: bool = False,
              errors: str | None = None, cwd: Path | None = None, bufsize: int = -1) -> subprocess.Popen:
        if timeout <= 0 or _kernel_write_check(os.getpid(), self.witness, confinement=self.confinement) != 0:
            raise PolicyNotApplied
        deadline = time.monotonic() + timeout
        reader, writer = socket.socketpair()
        with reader, writer, tempfile.TemporaryFile() as child_env:
            child_env.write(json.dumps(env).encode())
            child_env.seek(0)
            helper = [sys.executable, "-I", "-S", str(Path(__file__).resolve()),
                      str(writer.fileno()), str(child_env.fileno()), str(self.witness), *argv]
            try:
                proc = subprocess.Popen(self.command(helper), stdin=stdin, env={}, cwd=cwd,
                                        stdout=stdout, stderr=stderr, text=text, errors=errors, bufsize=bufsize,
                                        start_new_session=start_new_session,
                                        pass_fds=(writer.fileno(), child_env.fileno()))
            except OSError as error:
                raise PolicyNotApplied from error
            writer.close()
            try:
                with reader.makefile("rb") as status:
                    reader.settimeout(max(0, deadline - time.monotonic()))
                    armed = status.readline(32)
                    reader.settimeout(max(0, deadline - time.monotonic()))
                    failed = status.readline(32) if armed == b"applied\n" else None
            except OSError:
                failed = None
            if failed == b"":
                return proc
            from . import progress

            progress.kill_process(proc, group=start_new_session)
            progress.close_pipes(proc)
            if failed and failed.strip().isdigit():
                raise OSError(int(failed), "native-exec-denied")
            raise PolicyNotApplied


class PolicyNotApplied(Exception):
    """No confined native exec was confirmed."""


def _kernel_write_check(pid: int, witness: Path, *, confinement: ConfinementBackend | None = None) -> int:
    backend = confinement if confinement is not None else _default_confinement()
    return backend.kernel_write_check(pid, witness, resolve_physical=_physical)


def _exec_confined(report: int, child_env: int, witness: Path, argv: list[str]) -> int:
    with os.fdopen(child_env, "rb") as source:
        env = json.load(source)
    if _kernel_write_check(os.getpid(), witness) != 1:
        return 1
    # EOF after the marker is the close-on-exec acknowledgement. If exec
    # errors, we still own the descriptor and can report the actual errno.
    os.set_inheritable(report, False)
    os.write(report, b"applied\n")
    try:
        os.execvpe(argv[0], argv, env)
    except OSError as error:
        os.write(report, f"{error.errno}\n".encode())
    return 1


if __name__ == "__main__":
    raise SystemExit(_exec_confined(int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3]), sys.argv[4:]))
