"""Host enrollment for the protected one-shot PRE-CHANGE worker."""

import argparse
from dataclasses import dataclass
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tomllib

from . import lane_write_policy, lane_writer_lock
from .launch_guard import GuardRefused, read_root_projection
from .ops_prechange import Refused, _git, digest
from .ops_prechange_completion import credential_client, unique_pairs

ENROLLMENT = Path("/private/var/db/mesh-runner/ops-prechange-supervisor.json")
FIELDS = {"schema", "supervisor_uid", "lane_uid", "config", "state_dir", "native_cwd"}
REFUSAL = "protected-completion-supervisor-unverified"

SCRIPT_BOOTSTRAP = (
    "import runpy, sys; root, script, *args = sys.argv[1:]; "
    "sys.path.extend([root, script.rsplit('/', 1)[0]]); sys.argv = [script, *args]; "
    "runpy.run_path(script, run_name='__main__')"
)

NATIVE_BOUNDARY_PROBE = """
import ctypes
import errno
import os
import stat
import sys

denied = (errno.EACCES, errno.EPERM)
read_paths, write_paths = sys.argv[1:3], sys.argv[3:]
for path in read_paths:
    try:
        os.close(os.open(path, os.O_RDONLY | os.O_NOFOLLOW))
    except OSError as error:
        if error.errno in denied:
            continue
        raise
    raise SystemExit(1)

check = ctypes.CDLL("/usr/lib/libsandbox.1.dylib").sandbox_check
check.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
check.restype = ctypes.c_int
for path in write_paths:
    try:
        directory = stat.S_ISDIR(os.lstat(path).st_mode)
    except FileNotFoundError:
        create = True
        directory = False
    else:
        create = False
    operations = (b"file-write-unlink",)
    if create:
        operations = (b"file-write-create",)
    elif not directory:
        operations += (b"file-write-data",)
    for operation in operations:
        if check(os.getpid(), operation, 1, os.fsencode(path)) != 1:
            raise SystemExit(2)
    if directory:
        continue
    flags = os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT | os.O_EXCL
    try:
        os.close(os.open(path, flags, 0o600))
    except OSError as error:
        if error.errno in denied:
            continue
        raise
    if create:
        os.unlink(path)
    raise SystemExit(2)
"""


def isolated_python(interpreter, script, args):
    root = Path(__file__).parents[1]
    return [str(interpreter), "-I", "-S", "-B", "-c", SCRIPT_BOOTSTRAP, str(root), str(script), *args]


def isolated_runner(interpreter, module, args):
    bootstrap = ("import runpy, sys; root, module, *args = sys.argv[1:]; "
                 "sys.path.append(root); sys.argv = [module, *args]; "
                 "runpy.run_module(module, run_name='__main__', alter_sys=True)")
    return [str(interpreter), "-I", "-S", "-B", "-c", bootstrap, str(Path(__file__).parents[1]), module, *args]


def root_parents(path):
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise Refused(REFUSAL)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    for parent in reversed(path.parents):
        fd = os.open(parent, flags)
        try:
            info = os.fstat(fd)
            if info.st_uid != 0 or info.st_mode & 0o022:
                raise Refused(REFUSAL)
            lane_writer_lock.require_no_acl(fd)
        finally:
            os.close(fd)


def private_directory(path, uid):
    """The service owns the private leaf. Root owns the path used to reach it."""
    root_parents(path)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if info.st_uid != uid or stat.S_IMODE(info.st_mode) != 0o700:
            raise Refused(REFUSAL)
        lane_writer_lock.require_no_acl(fd)
    finally:
        os.close(fd)


def executable_digest(path, *, native=False):
    """Bind the actual executable reached through the trusted installation."""
    try:
        root_parents(path)
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022
                    or not info.st_mode & 0o111):
                raise Refused(REFUSAL)
            lane_writer_lock.require_no_acl(fd)
            if native:
                # The kernel loads these binaries directly. A shebang could
                # select a different interpreter or resolve it through PATH.
                headers = (
                    {b"\xfe\xed\xfa\xce", b"\xce\xfa\xed\xfe", b"\xfe\xed\xfa\xcf",
                     b"\xcf\xfa\xed\xfe", b"\xca\xfe\xba\xbe", b"\xbe\xba\xfe\xca",
                     b"\xca\xfe\xba\xbf", b"\xbf\xba\xfe\xca"}
                    if sys.platform == "darwin" else {b"\x7fELF"}
                )
                if stream.read(4) not in headers:
                    raise Refused(REFUSAL)
                stream.seek(0)
            checksum = file_digest(stream, "sha256").hexdigest()
            if os.fstat(fd).st_ctime_ns != info.st_ctime_ns or path.stat().st_ino != info.st_ino:
                raise Refused(REFUSAL)
            return checksum
    except (OSError, ValueError, lane_writer_lock.Refused) as exc:
        raise Refused(REFUSAL) from exc


def inspect_entry(fd, owners):
    info = os.fstat(fd)
    if (info.st_uid not in owners or info.st_mode & 0o022
            or not (stat.S_ISDIR(info.st_mode) or (stat.S_ISREG(info.st_mode) and info.st_nlink == 1))):
        raise Refused(REFUSAL)
    lane_writer_lock.require_no_acl(fd)
    return info


def tree_entries(root):
    def unreadable(error):
        raise error

    yield root
    for folder, directories, files in os.walk(root, onerror=unreadable):
        for name in sorted((*directories, *files)):
            yield Path(folder) / name


def private_git_tree(git):
    try:
        for path in tree_entries(git):
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            try:
                inspect_entry(fd, {0, os.geteuid()})
            finally:
                os.close(fd)
    except (OSError, lane_writer_lock.Refused) as exc:
        raise Refused(REFUSAL) from exc


def gate_bundle_digest(script, *, owner=0):
    """Bind the physical gate and its imports from a dedicated trusted directory."""
    try:
        root_parents(script)
        files = {}
        for path in tree_entries(script.parent):
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            try:
                info = inspect_entry(fd, {owner})
                if stat.S_ISREG(info.st_mode):
                    with os.fdopen(os.dup(fd), "rb") as stream:
                        files[str(path.relative_to(script.parent))] = file_digest(stream, "sha256").hexdigest()
                    if os.fstat(fd).st_ctime_ns != info.st_ctime_ns or path.stat().st_ino != info.st_ino:
                        raise Refused(REFUSAL)
            finally:
                os.close(fd)
        if script.name not in files:
            raise Refused(REFUSAL)
        return digest(files)
    except (OSError, ValueError, lane_writer_lock.Refused) as exc:
        raise Refused(REFUSAL) from exc


@dataclass(frozen=True)
class Supervisor:
    state: Path
    native_cwd: Path
    config: Path | None = None
    config_sha256: str = ""
    runner_sha256: str = ""
    tls_ca_file: Path | None = None
    codex_configs: tuple[Path, ...] = ()

    @property
    def key_path(self):
        return self.state / "ops-prechange-writer.key"

    def writer(self, url):
        return credential_client(url, self.key_path)

    def private_input(self, value):
        path = Path(value)
        if self.state not in path.parents or path.resolve(strict=True) != path:
            raise Refused(REFUSAL)
        for parent in path.parents:
            if parent == self.state:
                break
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                inspect_entry(fd, {0, os.geteuid()})
            finally:
                os.close(fd)
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as stream:
            info = inspect_entry(fd, {0, os.geteuid()})
            if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
                raise Refused(REFUSAL)
            return file_digest(stream, "sha256").hexdigest()

    def gate_environment(self, interpreter):
        env = {
            "HOME": str(self.state), "TMPDIR": str(self.state),
            "PATH": f"{interpreter.parent}:/usr/bin:/bin:/usr/sbin:/sbin",
            "PYTHONNOUSERSITE": "1", "PYTHONDONTWRITEBYTECODE": "1",
        }
        if self.tls_ca_file is not None:
            env["SSL_CERT_FILE"] = str(self.tls_ca_file)
        return env

    def tls_digest(self):
        if self.tls_ca_file is None:
            return None
        root_parents(self.tls_ca_file)
        return sha256(read_root_projection(self.tls_ca_file)).hexdigest()

    def native_environment(self, env):
        env = dict(env)
        env.setdefault("HOME", str(self.native_cwd))
        # The stock selector's lane scratch is outside this native sandbox.
        # Claude uses its own variable for scratch even when TMPDIR is set.
        env["TMPDIR"] = env["CLAUDE_CODE_TMPDIR"] = str(self.native_cwd)
        for key in ("HOME", "CODEX_HOME", "CLAUDE_CONFIG_DIR"):
            if key not in env:
                continue
            path = Path(env[key])
            if (not path.is_absolute() or path.resolve() != path
                    or (path != self.native_cwd and self.native_cwd not in path.parents)):
                raise Refused(REFUSAL)
        return env

    def env_command(self, command):
        executable = Path(command[0])
        if not executable.name.startswith("python") or len(command) < 2 or not Path(command[1]).is_absolute():
            raise Refused(REFUSAL)
        script = Path(command[1])
        checksum = executable_digest(executable, native=True)
        policy = self.control_policy()
        argv = policy.command(isolated_python(executable, script, command[2:]))
        return argv, digest([checksum, gate_bundle_digest(script), policy.digest])

    def reviewer_command(self, command):
        reason = "protected-completion-reviewer-bundle-unverified"
        script = Path(command[1]) if len(command) >= 2 else Path()
        if script.name != "select-card-reviewer.py":
            raise Refused(reason)
        # The stock selector puts router_home/scripts first in sys.path.
        parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, exit_on_error=False)
        parser.add_argument("identity", nargs="*")
        parser.add_argument("--router-home", action="append", type=Path)
        parser.add_argument("--state-dir")
        parser.add_argument("--runner-toml")
        parser.add_argument("--task-id")
        try:
            args, unknown = parser.parse_known_args(command[2:])
        except argparse.ArgumentError:
            raise Refused(reason) from None
        if (unknown or len(args.identity) != 2 or not args.state_dir or not args.router_home
                or len(args.router_home) != 1
                or args.router_home[0] / "scripts" != script.parent):
            raise Refused(reason)
        return self.env_command(command)[0]

    def gate_digest(self, interpreter, script, reviewer):
        gate_config = self.state / ".config" / "fiddler" / "fiddler.json"
        env_command = getattr(reviewer, "env_command", ())
        env_file = getattr(reviewer, "env_file", None)
        manifest_sha = None
        if script.name == "mesh-runner-gate.py":
            manifest = script.parent.parent / "config" / "runtime" / "accounts.json"
            manifest_sha = sha256(read_root_projection(manifest)).hexdigest()
            local_config = self.state / ".mesh-runner" / "runner.toml"
            if self.private_input(local_config) != self.config_sha256:
                raise Refused("protected-completion-config-changed")
        return digest({"python": [str(interpreter), executable_digest(interpreter, native=True)],
                       "gate": [str(script), gate_bundle_digest(script)],
                       "accounts": manifest_sha,
                       "runner": [str(self.config), self.config_sha256, self.runner_sha256],
                       "tls_ca": self.tls_digest(),
                       "control_policy": self.control_policy().digest,
                       "fiddler": self.private_input(gate_config),
                       "env_command": self.env_command(env_command)[1] if env_command else None,
                       "env_file": self.private_input(env_file) if env_file else None,
                       "reviewer_key": sha256(reviewer.key.encode()).hexdigest()})

    def configuration_write_paths(self):
        # Every native process receives this same enrollment-wide rule, even
        # when it uses a different profile or provider.
        immutable = set()
        for path in self.codex_configs:
            if (self.native_cwd not in path.parents or path.resolve() != path
                    or not path.parent.is_dir()
                    or not (path.name == "config.toml" or path.name.endswith(".config.toml"))):
                raise Refused(REFUSAL)
            immutable.add(path)
            immutable.update(parent for parent in path.parents if parent == self.native_cwd
                             or self.native_cwd in parent.parents)
        return sorted(immutable)

    def configuration_write_rules(self):
        return "".join(f"(deny file-write* (literal {json.dumps(str(path), ensure_ascii=False)}))\n"
                       for path in self.configuration_write_paths())

    def control_policy(self):
        # Selectors and the account gate need service state and network access.
        # Every subprocess still inherits the configuration write restrictions.
        home_bin = self.state / "bin"
        try:
            home_bin.lstat()
        except FileNotFoundError:
            pass
        else:
            # The stock account selector inserts this location into sys.path.
            raise Refused(REFUSAL)
        imports = f"(deny file-write* (subpath {json.dumps(str(home_bin), ensure_ascii=False)}))\n"
        return lane_write_policy.LaneWritePolicy(
            "(version 1)\n(allow default)\n" + imports + self.configuration_write_rules(), self.key_path)

    def policy(self, configuration=()):
        # The provider inherits stdout/stderr. Its writable credential home and
        # cwd are separate from Supervisor state, where the gate and key live.
        if not set(configuration).issubset(self.codex_configs):
            raise Refused("native-tool-config-not-enrolled")
        profile = lane_write_policy.profile([self.state], system_dns=True, loopback_tcp=True)
        profile += "(deny file-write*)\n"
        profile += f"(allow file-write* (subpath {json.dumps(str(self.native_cwd))}))\n"
        profile += f"(deny file-read-data (subpath {json.dumps(str(self.state))}))\n"
        if self.config is not None:
            profile += f"(deny file-read-data (literal {json.dumps(str(self.config))}))\n"
        profile += self.configuration_write_rules()
        return lane_write_policy.LaneWritePolicy(profile, self.key_path)

    def confirm_native_boundary(self, policy):
        # Use the same signed Python, sandbox wrapper and profile as the
        # imminent launch. The child never reads or truncates the witnesses.
        witnesses = [self.key_path, self.config]
        for path in witnesses:
            os.close(os.open(path, os.O_RDONLY | os.O_NOFOLLOW))
        paths = [*witnesses, *self.configuration_write_paths()]
        argv = [sys.executable, "-I", "-S", "-B", "-c", NATIVE_BOUNDARY_PROBE, *map(str, paths)]
        result = subprocess.run(policy.command(argv), cwd=self.native_cwd, env={},
                                stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
        if result.returncode:
            raise Refused("protected-completion-native-boundary-unverified")

    def repository(self, value):
        if value is None:
            raise Refused(REFUSAL)
        path = Path(value)
        # Git configuration and object resolution must also originate in the
        # private tree. A linked checkout could resolve Git metadata outside it.
        repo_root = self.state / "repositories"
        git = path / ".git"
        config, objects = git / "config", git / "objects"
        info = objects / "info"
        if (repo_root not in path.parents or path.resolve(strict=True) != path
                or not config.is_file() or config.resolve(strict=True) != config
                or not objects.is_dir() or objects.resolve(strict=True) != objects
                or (info.exists() and not info.is_dir()) or info.is_symlink()
                or any(pointer.exists() or pointer.is_symlink() for pointer in
                       (git / "commondir", git / "shallow", git / "info" / "grafts",
                        info / "alternates", info / "http-alternates"))):
            raise Refused(REFUSAL)
        private_git_tree(git)
        keys = _git(path, "config", "--file", str(config), "--no-includes", "--null", "--name-only",
                    "--list", protected=True).lower().split(b"\0")
        if any(key.startswith((b"include.", b"includeif.")) or key in
               (b"core.worktree", b"extensions.worktreeconfig", b"extensions.partialclone") for key in keys):
            raise Refused(REFUSAL)


def enrolled(config_path):
    try:
        spec = json.loads(read_root_projection(ENROLLMENT), object_pairs_hook=unique_pairs)
        uid = os.geteuid()
        if (sys.platform != "darwin" or not isinstance(spec, dict)
                or not FIELDS <= spec.keys() <= FIELDS | {"tls_ca_file", "codex_configs"}
                or spec["schema"] != "ops-prechange-supervisor/v1"
                or type(spec["supervisor_uid"]) is not int or type(spec["lane_uid"]) is not int
                or not 0 < spec["lane_uid"] or uid != os.getuid() or uid != spec["supervisor_uid"]
                or uid in {0, spec["lane_uid"]} or not sys.flags.isolated or not sys.flags.no_site):
            raise Refused(REFUSAL)
        config = Path(spec["config"])
        if not config.is_absolute() or Path(config_path) != config:
            raise Refused(REFUSAL)
        root_parents(config)
        raw = read_root_projection(config)
        state, cwd = Path(spec["state_dir"]), Path(spec["native_cwd"])
        private_directory(state, uid)
        private_directory(cwd, uid)
        if state == cwd:
            raise Refused(REFUSAL)
        codex_configs = spec.get("codex_configs", [])
        if (not isinstance(codex_configs, list) or not all(isinstance(value, str) and value.isprintable()
                and str(Path(value)) == value for value in codex_configs)
                or len(codex_configs) != len(set(codex_configs))):
            raise Refused(REFUSAL)
        runtime = Path(__file__).absolute()
        ca_path = Path(spec["tls_ca_file"]) if "tls_ca_file" in spec else None
        supervisor = Supervisor(state, cwd, config, sha256(raw).hexdigest(),
                                gate_bundle_digest(runtime), ca_path, tuple(map(Path, codex_configs)))
        supervisor.configuration_write_paths()
        if (os.environ.get("SSL_CERT_FILE") != (str(ca_path) if ca_path else None)
                or "SSL_CERT_DIR" in os.environ):
            raise Refused(REFUSAL)
        supervisor.tls_digest()
        executable_digest(Path(sys.executable), native=True)
        settings = tomllib.loads(raw.decode())
        for section, fields in {
            "runner": ("basic_auth_file",), "extension": ("token_file", "signing_secret_file"),
            "gitlab": ("token_file",), "github": ("token_file",), "chat": ("credential_file",),
        }.items():
            for name in fields:
                if value := settings.get(section, {}).get(name):
                    supervisor.private_input(value)
        for agent in settings.get("agents", ()):
            supervisor.private_input(agent["key_file"])
            if agent.get("env_file"):
                supervisor.private_input(agent["env_file"])
        for workspace in settings.get("catalog", {}).get("workspace", ()):
            if value := workspace.get("reporter_key_file"):
                supervisor.private_input(value)
        return supervisor, raw
    except (OSError, ValueError, TypeError, KeyError, GuardRefused, lane_writer_lock.Refused) as exc:
        raise Refused(REFUSAL) from exc
