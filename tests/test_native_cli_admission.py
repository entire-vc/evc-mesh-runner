import errno
import hashlib
import json
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from mesh_runner import lane_write_policy, launch_guard, native_cli_admission as native
from mesh_runner.adapters.kimi import KimiAdapter
from mesh_runner.adapters.zcode import ZCodeAdapter
from test_main_route import ConnectProxy, _cert


class NativeCLIAdmissionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="native-cli-", dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.state = self.root / "state"
        self.state.mkdir()
        self.release = self.root / "release"
        self.release.mkdir()
        (self.root / "provenance").mkdir()
        self.pool = self.root / "pool"
        self.pool.mkdir()
        self.assets = self.root / "assets"
        self.assets.mkdir()
        self.config = self.root / "runner.toml"
        self.config.touch()
        self.boundary = lane_write_policy.BoundarySettings(
            (self.assets,), self.state / "tmux.sock", self.root / "provenance" / "socket",
            loopback_tcp=True)
        self.kimi, self.wrapper, self.zcode = (
            self.file(name, b"fixture", 0o500) for name in ("kimi", "glm-zcode", "zcode"))
        self.egress = self.file("egress.json", json.dumps({"version": 1,
            "proxy": "http://127.0.0.1:1081", "destinations": ["api.example.test:443"],
            "local_tcp_ports": [9443]}).encode(), 0o444)
        self.routes = {
            "kimi": {"commands": [self.kimi], "assets": [], "egress": self.egress},
            "zcode": {"commands": [self.wrapper], "assets": [], "egress": self.egress,
                      "native_binary": self.zcode},
        }
        self.agents = [{"name": "review", "harness": "codex", "alt": {
            "kimi": {"binary": self.kimi["path"]}, "zcode": {"binary": self.wrapper["path"]}}}]
        self.binding = {"release": str(self.release), "config": str(self.config), "state": str(self.state)}
        self.policy = self.boundary.bind(self.release, self.config, self.state, self.pool, lane="review")
        projection = patch.object(launch_guard, "read_root_projection", side_effect=Path.read_bytes)
        projection.start()
        self.addCleanup(projection.stop)

    def file(self, name, data, mode):
        path = self.assets / name
        path.write_bytes(data)
        path.chmod(mode)
        return {"path": str(path), "sha256": hashlib.sha256(data).hexdigest()}

    def inspect(self, routes):
        proof = native.verify_inputs(routes, self.agents, self.boundary, self.binding, self.pool, {})
        return {**self.binding, native.PROOF: proof}

    def test_exact_native_routes_are_signed_without_changing_the_lane_policy(self):
        binding = self.inspect(self.routes)
        cfg = SimpleNamespace(guarded_reload=SimpleNamespace(startup_binding=json.dumps(binding)),
                              lane_write_boundary=self.boundary)
        self.assertIsNone(native.admitted(cfg, "another-lane", "kimi"))
        self.assertIsNone(native.admitted(cfg, "review", "pi"))
        self.assertIsNone(native.verify_inputs(None, self.agents, self.boundary, self.binding, self.pool, {}))
        for harness, adapter in (("kimi", KimiAdapter(self.kimi["path"])),
                                 ("zcode", ZCodeAdapter(self.wrapper["path"]))):
            with self.subTest(harness=harness):
                pin = native.admitted(cfg, "review", harness)
                argv = adapter.start_argv("", self.root, [])
                env = {"HTTPS_PROXY": "http://untrusted:8443", "ALL_PROXY": "socks5://untrusted:1080",
                       "KIMI_CODE_HOME": "/account-dir", "ZCODE_DATA_BASE_DIR": "/lane-data"}
                with patch.object(native, "_verify_dispatch", return_value=binding):
                    result, policy = native.prepare(cfg, "review", harness, pin, adapter, argv, env, self.policy)
                    self.assertEqual(result["HTTPS_PROXY"], "http://127.0.0.1:1081")
                    self.assertEqual(result["NODE_USE_ENV_PROXY"], "1")
                    self.assertEqual(result["KIMI_CODE_HOME"], env["KIMI_CODE_HOME"])
                    self.assertEqual(result["ZCODE_DATA_BASE_DIR"], env["ZCODE_DATA_BASE_DIR"])
                    self.assertNotIn("ALL_PROXY", result)
                    self.assertEqual("com.apple.FSEvents" in policy.profile, harness == "kimi")
                    self.assertIn('(remote tcp "localhost:1081")', policy.profile)
                    self.assertIn('(remote tcp "localhost:9443")', policy.profile)
                    self.assertIn("(deny network-outbound (remote tcp))", policy.profile)
                    self.assertEqual(policy.digest, pin["profile_sha256"])
                    with self.assertRaisesRegex(ValueError, native.UNVERIFIED):
                        native.prepare(cfg, "review", harness, pin, adapter, argv, env,
                                       lane_write_policy.LaneWritePolicy("different profile", self.config))
                self.assertNotIn("com.apple.FSEvents", self.policy.profile)

    def test_launcher_and_egress_drift_refuse_before_native_exec(self):
        binding = self.inspect(self.routes)
        cfg = SimpleNamespace(lane_write_boundary=self.boundary)
        adapter = KimiAdapter(self.kimi["path"])
        argv = adapter.start_argv("", self.root, [])
        pin = native._route(binding, "review", "kimi")
        with patch.object(native, "_verify_dispatch", return_value=binding):
            for asset in (self.kimi, self.egress):
                path = Path(asset["path"])
                original, mode = path.read_bytes(), path.stat().st_mode
                path.chmod(0o600)
                path.write_bytes(b"drift")
                path.chmod(mode)
                with self.assertRaisesRegex(ValueError, native.UNVERIFIED):
                    native.prepare(cfg, "review", "kimi", pin, adapter, argv, {}, self.policy)
                path.chmod(0o600)
                path.write_bytes(original)
                path.chmod(mode)

    @unittest.skipUnless(sys.platform == "darwin", "Darwin Seatbelt required")
    def test_native_profile_only_opens_signed_tcp_ports(self):
        probe = """
import json, socket, sys
with socket.socket() as sock:
    allowed = sock.connect_ex(('127.0.0.1', int(sys.argv[1])))
with socket.socket() as sock:
    denied = sock.connect_ex(('127.0.0.1', int(sys.argv[2])))
with socket.socket() as sock:
    sock.setblocking(False)
    direct = sock.connect_ex(('192.0.2.1', 443))
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    udp = sock.connect_ex(('192.0.2.1', 443))
print(json.dumps([allowed, denied, direct, udp]))
"""
        with socket.socket() as permitted, socket.socket() as blocked:
            for listener in (permitted, blocked):
                listener.bind(("127.0.0.1", 0))
                listener.listen()
            port, other_port = (str(listener.getsockname()[1]) for listener in (permitted, blocked))
            command = [sys.executable, "-I", "-S", "-c", probe, port, other_port]
            positive = json.loads(subprocess.check_output(self.policy.command(command), timeout=10))
            self.assertEqual(positive, [0, 0, errno.EPERM, errno.EPERM])
            for harness in ("kimi", "zcode"):
                policy = native._profile(self.policy, harness, {"local_tcp_ports": []}, int(port))
                observed = json.loads(subprocess.check_output(policy.command(command), timeout=10))
                self.assertEqual(observed, [0, errno.EPERM, errno.EPERM, errno.EPERM])

    def _provider(self):
        requests = []

        class Provider(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append(request)
                events = [
                    ("message_start", {"message": {"id": "msg_fixture", "type": "message", "role": "assistant",
                        "content": [], "model": "smoke", "stop_reason": None, "stop_sequence": None,
                        "usage": {"input_tokens": 1, "output_tokens": 0}}}),
                    ("content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}),
                    ("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": "STAGE1_NATIVE_OK"}}),
                    ("content_block_stop", {"index": 0}),
                    ("message_delta", {"delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                       "usage": {"output_tokens": 1}}),
                    ("message_stop", {}),
                ]
                data = "".join(f"event: {event}\ndata: {json.dumps(dict(body, type=event))}\n\n"
                               for event, body in events).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        crt, key = _cert(self.root, "upstream.example.test")
        server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(crt, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join, 5)
        self.addCleanup(server.shutdown)
        proxy = ConnectProxy(server.server_port)
        self.addCleanup(proxy.close)
        self.egress = self.file("fixture-egress.json", json.dumps({"version": 1, "proxy": proxy.url,
            "destinations": ["upstream.example.test:443"], "local_tcp_ports": []}).encode(), 0o444)
        return crt, proxy, requests

    def _installed_pin(self, key):
        path = Path(os.environ[key]).resolve(strict=True)
        return {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

    def _run_native(self, harness):
        crt, proxy, requests = self._provider()
        home, work = self.root / "home", self.pool / "work"
        home.mkdir()
        work.mkdir()
        env = {"HOME": str(home), "PATH": os.defpath, "NODE_EXTRA_CA_CERTS": crt}
        if harness == "kimi":
            command = self._installed_pin("KIMI_TEST_BINARY")
            adapter = KimiAdapter(command["path"])
            env.update(KIMI_CODE_HOME=str(home), KIMI_CODE_NO_AUTO_UPDATE="1", KIMI_CODE_NO_TELEMETRY="1")
            (home / "config.toml").write_text('''default_model = "smoke"
[providers.fixture]
type = "anthropic"
base_url = "https://upstream.example.test"
api_key = "fixture"
[models.smoke]
provider = "fixture"
model = "smoke"
protocol = "anthropic"
max_context_size = 131072
[thinking]
enabled = false
''')
            native_binary = {}
        else:
            command = self._installed_pin("ZCODE_TEST_WRAPPER")
            native_binary = {"native_binary": self._installed_pin("ZCODE_TEST_BINARY")}
            adapter = ZCodeAdapter(command["path"])
            carrier = home / "glm.fixture"
            carrier.write_text("GLM_API_KEY=fixture\n")
            env.update(PATH=f"{Path(sys.executable).parent}:{os.defpath}", GLM_ENV_FILE=str(carrier),
                       ZCODE_DATA_BASE_DIR=str(home / "lane-data"), ZCODE_GLM_MODEL="smoke",
                       ZCODE_GLM_BASE_URL="https://upstream.example.test")
        protected = (Path(command["path"]).parent,)
        if native_binary:
            protected += (Path(native_binary["native_binary"]["path"]).parent,)
        self.boundary = replace(self.boundary, protected_paths=(*self.boundary.protected_paths, *protected))
        self.policy = self.boundary.bind(self.release, self.config, self.state, self.pool, lane="review")
        self.agents[0]["alt"][harness]["binary"] = command["path"]
        binding = self.inspect({harness: {"commands": [command], "assets": [], "egress": self.egress, **native_binary}})
        pin = native._route(binding, "review", harness)
        cfg = SimpleNamespace(lane_write_boundary=self.boundary)

        def run(argv, *, allow_fsevents=True):
            with patch.object(native, "_verify_dispatch", return_value=binding):
                routed_env, profile = native.prepare(cfg, "review", harness, pin, adapter, argv, env, self.policy)
            if not allow_fsevents:
                profile = replace(profile, profile=profile.profile.removesuffix(
                    '(allow mach-lookup (global-name "com.apple.FSEvents"))\n'))
            return subprocess.run(profile.command(argv), cwd=work, input="Reply with the marker.",
                                  text=True, capture_output=True, timeout=30, env=routed_env)

        log = self.root / "turn.jsonl"
        first = adapter.start_argv("", work, [])
        if harness == "kimi":
            failed = run(first, allow_fsevents=False)
            self.assertNotEqual(failed.returncode, 0, failed.stdout)
            self.assertIn("EMFILE", failed.stderr)
        session = ""
        for mode in ("fresh", "resume", "ordinary"):
            with self.subTest(mode=mode):
                argv = adapter.resume_argv(session, work, []) if mode == "resume" else first
                before = len(requests)
                result = run(argv)
                self.assertEqual(result.returncode, 0, result.stderr)
                log.write_text(result.stdout)
                turn = adapter.parse(log)
                self.assertTrue(turn.finished, result.stdout)
                self.assertIn("STAGE1_NATIVE_OK", result.stdout)
                self.assertGreater(len(requests), before)
                if mode == "resume":
                    self.assertEqual(turn.session_id, session)
                session = turn.session_id
                self.assertTrue(session)
        self.assertTrue(any(head.startswith(b"CONNECT upstream.example.test:443 ") for head in proxy.connects))

    @unittest.skipUnless(sys.platform == "darwin" and os.getenv("KIMI_TEST_BINARY"), "installed Darwin Kimi required")
    def test_installed_kimi_uses_signed_loopback_proxy(self):
        self._run_native("kimi")

    @unittest.skipUnless(sys.platform == "darwin" and os.getenv("ZCODE_TEST_BINARY") and
                         os.getenv("ZCODE_TEST_WRAPPER"), "installed Darwin ZCode and glm-zcode required")
    def test_installed_zcode_uses_signed_loopback_proxy(self):
        self._run_native("zcode")
