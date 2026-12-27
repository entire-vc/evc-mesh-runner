"""Unit tests for the pure leaf OS platform boundary and injectable backends."""
from __future__ import annotations

import ast
import ctypes
import errno
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from mesh_runner import (
    hostmem,
    interactive,
    lane_write_policy,
    native_result_process,
    platform_boundary as pb,
)


class PlatformDispatchTests(unittest.TestCase):
    def test_default_platform_selects_expected_backend(self):
        self.assertIsInstance(pb.default_platform("darwin"), pb.DarwinPlatform)
        self.assertIsInstance(pb.default_platform("linux"), pb.LinuxPlatform)
        self.assertIsInstance(pb.default_platform("linux2"), pb.LinuxPlatform)
        other = pb.default_platform("freebsd")
        self.assertIsInstance(other, pb.UnsupportedPlatform)
        for impl in (pb.default_platform("darwin"), pb.default_platform("linux"), other):
            self.assertIsInstance(impl, pb.PlatformBoundary)
            self.assertIsInstance(impl.confinement_backend(), pb.ConfinementBackend)

    def test_platform_boundary_is_pure_stdlib_leaf(self):
        tree = ast.parse(Path(pb.__file__).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(alias.name.startswith("mesh_runner"), alias.name)
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(node.level, 0, ast.dump(node))
                if node.module:
                    self.assertFalse(node.module.startswith("mesh_runner"), node.module)


class ProcessBoundaryTests(unittest.TestCase):
    def test_linux_precise_stamp_and_only_zombies_with_fake_proc(self):
        linux = pb.LinuxPlatform()
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "self").mkdir()
            (proc / "stat").write_text("cpu 1 2 3\nbtime 1700000000\n")
            for pid, state, pgrp, comm in (
                (100, "Z", 100, "a (b) c"),
                (101, "Z", 100, "child"),
                (200, "S", 200, ") Z 1 100 100"),
            ):
                d = proc / str(pid)
                d.mkdir()
                fields = [state, "1", str(pgrp), str(pgrp)] + ["0"] * 15 + ["250"] + ["0"] * 5
                (d / "stat").write_text(f"{pid} ({comm}) " + " ".join(fields) + "\n")
            with mock.patch("os.sysconf", return_value=100):
                self.assertEqual(linux.precise_stamp(100, proc_root=str(proc)), "v2:1700000002.500000")
            self.assertEqual(linux.precise_stamp(999, proc_root=str(proc)), "")
            self.assertEqual(linux.precise_stamp(0, proc_root=str(proc)), "")
            self.assertTrue(linux.only_zombies(100, proc_root=str(proc)))
            # Adding a running process in group 100 with a hostile comm flips to False.
            (proc / "102").mkdir()
            (proc / "102" / "stat").write_text("102 () Z 1 100 100) S 1 100 100\n")
            self.assertFalse(linux.only_zombies(100, proc_root=str(proc)))

    def test_darwin_only_zombies_with_mocked_proc_reader(self):
        darwin = pb.DarwinPlatform()
        self.assertTrue(
            darwin.only_zombies(
                50,
                darwin_procs=lambda mib3, arg: [(50, pb.SZOMB)] if mib3 == 1 else [(50, pb.SZOMB), (51, pb.SZOMB)],
            )
        )
        self.assertFalse(
            darwin.only_zombies(
                50,
                darwin_procs=lambda mib3, arg: [(50, pb.SZOMB)] if mib3 == 1 else [(50, pb.SZOMB), (51, 2)],
            )
        )
        self.assertFalse(darwin.only_zombies(50, darwin_procs=lambda _m, _a: None))
        self.assertEqual(pb.UnsupportedPlatform().precise_stamp(os.getpid()), "")
        self.assertFalse(pb.UnsupportedPlatform().only_zombies(os.getpid()))

    def test_linux_process_argv_and_parent_pid(self):
        linux = pb.LinuxPlatform()
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "42").mkdir()
            (proc / "42" / "cmdline").write_bytes(b"codex\x00--resume\x00sess-1\x00")
            (proc / "42" / "stat").write_text("42 (my ) proc) S 17 42 42\n")
            (proc / "43").mkdir()
            (proc / "43" / "cmdline").write_bytes(b"missing-trailing-nul")
            self.assertEqual(linux.process_argv(42, proc_root=str(proc)), ["codex", "--resume", "sess-1"])
            self.assertEqual(linux.process_argv(43, proc_root=str(proc)), [])
            self.assertEqual(linux.process_argv(True, proc_root=str(proc)), [])
            self.assertEqual(linux.parent_pid(42, proc_root=str(proc)), 17)
            self.assertTrue(pb.is_descendant(42, 17, platform=linux, proc_root=str(proc)))
            self.assertFalse(pb.is_descendant(42, 99, platform=linux, proc_root=str(proc)))
        self.assertEqual(pb.UnsupportedPlatform().process_argv(42), [])
        self.assertIsNone(pb.UnsupportedPlatform().parent_pid(42))

    def test_darwin_process_argv_parses_kern_procargs2_via_mocked_sysctl(self):
        payload = (2).to_bytes(4, "little") + b"/usr/bin/tool\x00\x00\x00tool\x00--flag\x00HOME=/tmp\x00"
        self.assertEqual(pb.parse_procargs2(payload), ["tool", "--flag"])
        self.assertEqual(pb.parse_procargs2(b"short"), [])

        def sysctl(_mib, _miblen, buf, size_ptr, _newp, _newlen):
            size_ref = ctypes.cast(size_ptr, ctypes.POINTER(ctypes.c_size_t))
            if buf is None:
                size_ref.contents.value = len(payload)
                return 0
            ctypes.memmove(buf, payload, len(payload))
            size_ref.contents.value = len(payload)
            return 0

        fake_libc = SimpleNamespace(sysctl=sysctl)
        with mock.patch("ctypes.CDLL", return_value=fake_libc):
            self.assertEqual(pb.DarwinPlatform().process_argv(1234), ["tool", "--flag"])

    def test_linux_open_fd_inspection(self):
        linux = pb.LinuxPlatform()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "index.lock"
            target.write_text("")
            other = root / "other"
            other.write_text("")
            proc = root / "proc"
            (proc / "self" / "fd").mkdir(parents=True)
            (proc / "10" / "fd").mkdir(parents=True)
            (proc / "10" / "fd" / "3").symlink_to(other)
            self.assertFalse(linux.path_has_open_fd(target, proc_root=str(proc)))
            (proc / "11" / "fd").mkdir(parents=True)
            (proc / "11" / "fd" / "4").symlink_to(target)
            self.assertTrue(linux.path_has_open_fd(target, proc_root=str(proc)))
            self.assertIsNone(linux.path_has_open_fd(target, proc_root=str(root / "missing-proc")))

            real_listdir = os.listdir

            def denied_listdir(path):
                if str(path).endswith("/11/fd"):
                    raise PermissionError(errno.EACCES, "denied")
                return real_listdir(path)

            with mock.patch("os.listdir", side_effect=denied_listdir):
                self.assertIsNone(linux.path_has_open_fd(target, proc_root=str(proc)))
        self.assertIsNone(pb.DarwinPlatform().path_has_open_fd(Path("/tmp/x")))
        self.assertIsNone(pb.UnsupportedPlatform().path_has_open_fd(Path("/tmp/x")))

    def test_peer_identity_mocked_darwin_and_linux(self):
        fake_sock = mock.Mock(spec=socket.socket)
        fake_sock.fileno.return_value = 9
        fake_sock.getsockopt.return_value = (4321).to_bytes(4, "little")

        def fake_getpeereid(_fd, uid_ptr, gid_ptr):
            ctypes.cast(uid_ptr, ctypes.POINTER(ctypes.c_uint)).contents.value = 501
            ctypes.cast(gid_ptr, ctypes.POINTER(ctypes.c_uint)).contents.value = 20
            return 0

        with mock.patch("ctypes.CDLL", return_value=SimpleNamespace(getpeereid=fake_getpeereid)):
            self.assertEqual(pb.DarwinPlatform().peer_identity(fake_sock), (4321, 501))

        linux_sock = mock.Mock(spec=socket.socket)
        linux_sock.getsockopt.return_value = (888).to_bytes(4, "little") + (1000).to_bytes(4, "little") + (1000).to_bytes(4, "little")
        with mock.patch.object(socket, "SO_PEERCRED", 17, create=True):
            self.assertEqual(pb.LinuxPlatform().peer_identity(linux_sock), (888, 1000))

        with self.assertRaises(OSError):
            pb.UnsupportedPlatform().peer_identity(fake_sock)

    def test_linux_process_incarnation_with_fake_proc_and_native_result_bridge(self):
        linux = pb.LinuxPlatform()
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            exe = proc / "fake-bin"
            exe.write_bytes(b"binary-bytes")
            (proc / "sys" / "kernel" / "random").mkdir(parents=True)
            (proc / "sys" / "kernel" / "random" / "boot_id").write_text("12345678-1234-1234-1234-1234567890ab\n")
            pid = 77
            uid = os.getuid()
            (proc / str(pid)).mkdir()
            fields = ["S"] + ["0"] * 18 + ["9876"] + ["0"] * 5
            (proc / str(pid) / "stat").write_text(f"{pid} (agent) " + " ".join(fields) + "\n")
            (proc / str(pid) / "status").write_text(f"Name:\tagent\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n")
            (proc / str(pid) / "exe").symlink_to(exe)
            snap = linux.process_incarnation(pid, proc_root=str(proc))
            self.assertEqual(snap["platform"], "linux")
            self.assertEqual(snap["pid"], pid)
            self.assertEqual(snap["uid"], uid)
            self.assertEqual(snap["birth"], {"start_ticks": 9876, "boot_id": "12345678-1234-1234-1234-1234567890ab"})
            self.assertEqual(native_result_process.validate(snap), snap)

            # Zombie state is refused cleanly via ProcessIdentityError -> Refused.
            fields[0] = "Z"
            (proc / str(pid) / "stat").write_text(f"{pid} (agent) " + " ".join(fields) + "\n")
            with self.assertRaises(pb.ProcessIdentityError):
                linux.process_incarnation(pid, proc_root=str(proc))


class FilesystemAndAclBoundaryTests(unittest.TestCase):
    def test_rename_exchange_and_noreplace_dispatch_per_platform(self):
        calls = []

        def make_libc(symbol, rc=0, err=0):
            def fn(sfd, src, dfd, dst, flag):
                calls.append((symbol, sfd, src, dfd, dst, flag))
                if rc != 0:
                    ctypes.set_errno(err)
                return rc
            return SimpleNamespace(**{symbol: fn})

        with mock.patch("ctypes.CDLL", return_value=make_libc("renameatx_np")):
            pb.DarwinPlatform().rename_exchange(1, "a", 2, "b")
            pb.DarwinPlatform().rename_noreplace(1, "a", 2, "b")
        with mock.patch("ctypes.CDLL", return_value=make_libc("renameat2")):
            pb.LinuxPlatform().rename_exchange(3, "c", 4, "d")
            pb.LinuxPlatform().rename_noreplace(3, "c", 4, "d")
        self.assertEqual(
            calls,
            [
                ("renameatx_np", 1, b"a", 2, b"b", 2),
                ("renameatx_np", 1, b"a", 2, b"b", 0x4),
                ("renameat2", 3, b"c", 4, b"d", 2),
                ("renameat2", 3, b"c", 4, b"d", 1),
            ],
        )
        with mock.patch("ctypes.CDLL", return_value=make_libc("renameat2", rc=-1, err=errno.EEXIST)):
            with self.assertRaises(FileExistsError):
                pb.LinuxPlatform().rename_noreplace(3, "c", 4, "d")
        with mock.patch("ctypes.CDLL", return_value=SimpleNamespace()):
            with self.assertRaises(pb.UnsupportedPlatformError):
                pb.DarwinPlatform().rename_exchange(1, "a", 2, "b")
        with self.assertRaises(pb.UnsupportedPlatformError):
            pb.UnsupportedPlatform().rename_noreplace(1, "a", 2, "b")

    def test_clone_file_and_full_fsync_dispatch(self):
        cloned = []

        def fake_clone(src, dst, flags):
            cloned.append((src, dst, flags))
            return 0

        darwin = pb.DarwinPlatform()
        with mock.patch.object(pb, "darwin_clonefile_fn", return_value=fake_clone):
            self.assertTrue(darwin.clone_file("/tmp/src", "/tmp/dst"))
        self.assertEqual(cloned, [(b"/tmp/src", b"/tmp/dst", 0)])
        self.assertFalse(pb.LinuxPlatform().clone_file("/tmp/src", "/tmp/dst"))
        self.assertIsNone(pb.UnsupportedPlatform().clonefile_fn())

        # full_fsync dispatch on Darwin vs fallback vs Linux
        fake_fcntl = SimpleNamespace(F_FULLFSYNC=51, fcntl=mock.Mock(return_value=0))
        fake_os = SimpleNamespace(fsync=mock.Mock())
        darwin.full_fsync(7, fcntl_mod=fake_fcntl, os_mod=fake_os)
        fake_fcntl.fcntl.assert_called_once_with(7, 51)
        fake_os.fsync.assert_not_called()

        failing_fcntl = SimpleNamespace(F_FULLFSYNC=51, fcntl=mock.Mock(side_effect=OSError(errno.ENOTSUP, "no")))
        darwin.full_fsync(8, fcntl_mod=failing_fcntl, os_mod=fake_os)
        fake_os.fsync.assert_called_once_with(8)

        fake_os.fsync.reset_mock()
        pb.LinuxPlatform().full_fsync(9, fcntl_mod=fake_fcntl, os_mod=fake_os)
        fake_os.fsync.assert_called_once_with(9)

    def test_acl_checks_for_linux_and_darwin(self):
        linux = pb.LinuxPlatform()
        with mock.patch("os.listxattr", return_value=["user.note"], create=True):
            linux.require_no_acl_path(Path("/tmp/ok"))
            linux.require_no_acl_fd(3)
        with mock.patch("os.listxattr", return_value=["system.posix_acl_access"], create=True):
            with self.assertRaises(pb.AclCheckError):
                linux.require_no_acl_path(Path("/tmp/bad"))
        with mock.patch("os.listxattr", return_value=["system.posix_acl_default"], create=True):
            with self.assertRaises(pb.AclCheckError):
                linux.require_no_acl_fd(3)

        darwin = pb.DarwinPlatform()
        # No extended ACL -> ENOENT -> passes
        fake_no_acl = SimpleNamespace(
            acl_get_fd_np=lambda _fd, _t: (ctypes.set_errno(errno.ENOENT), None)[1],
            acl_get_entry=lambda *_a: -1,
            acl_free=lambda _a: 0,
        )
        with mock.patch("ctypes.CDLL", return_value=fake_no_acl):
            darwin.require_no_acl_fd(3)
        # Extended ACL present -> entry found (result == 0) -> refuses
        freed = []
        fake_has_acl = SimpleNamespace(
            acl_get_fd_np=lambda _fd, _t: 0x1234,
            acl_get_entry=lambda *_a: 0,
            acl_free=lambda ptr: freed.append(ptr) or 0,
        )
        with mock.patch("ctypes.CDLL", return_value=fake_has_acl):
            with self.assertRaises(pb.AclCheckError):
                darwin.require_no_acl_fd(3)
        self.assertEqual(freed, [0x1234])


class HostMemAndConfinementTests(unittest.TestCase):
    def test_host_memory_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            meminfo = Path(tmp) / "meminfo"
            meminfo.write_text("MemTotal: 1000 kB\nMemAvailable: 400 kB\nSwapTotal: 2048 kB\nSwapFree: 512 kB\n")
            self.assertEqual(pb.linux_host_memory(str(meminfo)), (40.0, 0.5))
            self.assertEqual(pb._linux_memory_sample(str(meminfo)), (40.0, 0.5, 1.5))
        self.assertEqual(pb.linux_host_memory("/nonexistent/meminfo"), (None, None))

        def fake_sysctl(argv):
            if argv[-1] == "kern.memorystatus_level":
                return "42\n"
            if argv[-1] == "vm.swapusage":
                return "total = 1024.00M  used = 256.00M  free = 768.00M\n"
            raise AssertionError(argv)

        self.assertEqual(pb.darwin_host_memory(fake_sysctl), (42.0, 768.0))
        self.assertEqual(pb._darwin_memory_sample(fake_sysctl), (42.0, 768.0, 256.0))
        self.assertEqual(pb.UnsupportedPlatform().host_memory(), (None, None))
        fake_plat = mock.Mock(spec=pb.PlatformBoundary)
        fake_plat.host_memory.return_value = (77.0, 128.0)
        self.assertEqual(hostmem.read_host(platform=fake_plat), (77.0, 128.0))

    def test_confinement_backend_protocol_and_lane_write_policy_injection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            witness = root / "witness"
            witness.touch()
            symlink = root / "alias"
            symlink.symlink_to(witness)

            # DarwinConfinementBackend enforces _physical and wraps via /usr/bin/sandbox-exec
            darwin_backend = pb.DarwinConfinementBackend()
            self.assertEqual(
                darwin_backend.wrap_command("(version 1)", ["/bin/echo", "hi"]),
                ["/usr/bin/sandbox-exec", "-p", "(version 1)", "/bin/echo", "hi"],
            )
            calls = []

            def fake_sandbox_check(pid, op, filter_type, path):
                calls.append((pid, op, filter_type, path))
                return 0 if pid == os.getpid() else 1

            with mock.patch("ctypes.CDLL", return_value=SimpleNamespace(sandbox_check=fake_sandbox_check)):
                self.assertEqual(darwin_backend.kernel_write_check(os.getpid(), witness), 0)
                self.assertEqual(darwin_backend.kernel_write_check(9999, witness), 1)
                # Symlink witness must fail closed (-1) via physical path check.
                self.assertEqual(darwin_backend.kernel_write_check(os.getpid(), symlink), -1)
            self.assertEqual(
                calls,
                [
                    (os.getpid(), b"file-write-data", 1, os.fsencode(witness)),
                    (9999, b"file-write-data", 1, os.fsencode(witness)),
                ],
            )

            unsupported = pb.UnsupportedConfinementBackend()
            with self.assertRaises(pb.UnsupportedPlatformError):
                unsupported.wrap_command("(version 1)", ["/bin/echo"])
            self.assertEqual(unsupported.kernel_write_check(os.getpid(), witness), -1)

            # Custom ConfinementBackend injected into LaneWritePolicy works across commands & event files.
            class FakeBackend:
                def __init__(self):
                    self.checks = []

                def wrap_command(self, profile: str, argv: list[str]) -> list[str]:
                    return ["/fake/confine", profile, *argv]

                def kernel_write_check(self, pid: int, path: Path, *, resolve_physical=None) -> int:
                    self.checks.append((pid, resolve_physical(path) if resolve_physical else path))
                    return 0 if pid == os.getpid() else 1

            fake_backend = FakeBackend()
            policy = lane_write_policy.LaneWritePolicy("(version 1)\n", witness, confinement=fake_backend)
            event_file = root / "events"
            event_file.touch(mode=0o600)
            wrapped = policy.command(["/bin/true"], event_file=event_file)
            self.assertEqual(wrapped[0], "/fake/confine")
            self.assertIn(str(event_file), wrapped[1])
            self.assertTrue(policy.confirms(12345))
            self.assertEqual(fake_backend.checks, [(os.getpid(), witness), (12345, witness)])
            self.assertIs(policy.with_event_file(event_file).confinement, fake_backend)

    def test_lane_write_policy_isolated_main_loads_platform_boundary(self):
        # Simulate the -I -S execution mode used by LaneWritePolicy.spawn without package context.
        probe = (
            "import importlib.util, pathlib, sys\n"
            f"spec = importlib.util.spec_from_file_location('lwp', {str(Path(lane_write_policy.__file__).resolve())!r})\n"
            "mod = importlib.util.module_from_spec(spec)\n"
            "sys.modules['lwp'] = mod\n"
            "spec.loader.exec_module(mod)\n"
            "assert mod._kernel_write_check(-1, pathlib.Path('/nonexistent')) == -1\n"
        )
        res = subprocess.run([sys.executable, "-I", "-S", "-c", probe], capture_output=True, text=True, timeout=10)
        self.assertEqual(res.returncode, 0, res.stderr)
        # Also invoke lane_write_policy.py directly as __main__ under -I -S (the real spawn entry point).
        with tempfile.TemporaryFile() as env_fh:
            env_fh.write(b"{}")
            env_fh.seek(0)
            r, w = os.pipe()
            try:
                os.set_inheritable(w, True)
                os.set_inheritable(env_fh.fileno(), True)
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-S",
                        str(Path(lane_write_policy.__file__).resolve()),
                        str(w),
                        str(env_fh.fileno()),
                        "/nonexistent-witness",
                        "/bin/true",
                    ],
                    pass_fds=(w, env_fh.fileno()),
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
            finally:
                os.close(r)
                os.close(w)
            # Outside Seatbelt, _kernel_write_check != 1 so _exec_confined exits cleanly with 1 and zero traceback.
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(proc.stderr, "")


class HostSmokeTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin" or sys.platform.startswith("linux"), "POSIX host")
    def test_host_platform_smoke(self):
        plat = pb.default_platform()
        stamp = plat.precise_stamp(os.getpid())
        self.assertRegex(stamp, r"^v2:\d+\.\d{6}$")
        self.assertFalse(plat.only_zombies(os.getpid()))
        self.assertTrue(plat.process_argv(os.getpid()))
        free, swap = plat.host_memory()
        self.assertTrue(free is None or isinstance(free, float))
        self.assertTrue(swap is None or isinstance(swap, float))
        self.assertEqual(plat.process_incarnation(os.getpid()), native_result_process.snapshot(os.getpid()))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            f = root / "file.txt"
            f.write_text("ok")
            plat.require_no_acl_path(f)
            fd = os.open(f, os.O_RDONLY)
            try:
                plat.full_fsync(fd)
                plat.require_no_acl_fd(fd)
            finally:
                os.close(fd)
            # interactive._full_fsync delegates cleanly on the real host
            fd = os.open(f, os.O_RDONLY)
            try:
                interactive._full_fsync(fd)
            finally:
                os.close(fd)


if __name__ == "__main__":
    unittest.main()
