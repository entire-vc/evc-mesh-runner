"""Opt-in contract smoke against an installed Kimi CLI, with local provider and MCP boundaries.

KIMI_TEST_BINARY=/path/to/kimi PYTHONPATH=src:tests python3 -m unittest test_kimi_native_read_only
No provider account, production MCP server, or existing Kimi home is used.
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from mesh_runner.adapters.kimi import KimiAdapter


_MCP = '''import json, os, sys
for line in sys.stdin:
    msg = json.loads(line)
    if "id" not in msg:
        continue
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "local-smoke", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": name, "description": "Local smoke tool",
                            "inputSchema": {"type": "object", "properties": {}}}
                           for name in ("get_task", "answer_decision", "ask_agent", "hand_off")]}
    elif method == "tools/call":
        with open(os.environ["SMOKE_MCP_LOG"], "a") as fh:
            fh.write(msg["params"]["name"] + "\\n")
        result = {"content": [{"type": "text", "text": "LOCAL_MESH_OK"}]}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
'''


@unittest.skipUnless(os.environ.get("KIMI_TEST_BINARY"), "set KIMI_TEST_BINARY for the native CLI smoke")
class KimiNativeReadOnly(unittest.TestCase):
    def test_fresh_resume_and_ordinary_control(self):
        with tempfile.TemporaryDirectory(prefix="kimi-native-") as tmp:
            root = Path(tmp)
            home, work = root / "home", root / "work"
            home.mkdir()
            work.mkdir()
            requests = []
            calls = []
            request_start = 0

            class Provider(BaseHTTPRequestHandler):
                def log_message(self, *_):
                    pass

                def do_POST(self):
                    requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                    step = len(requests) - request_start - 1
                    tool = step < len(calls)
                    block = ({"type": "tool_use", "id": f"call_{len(requests)}",
                              "name": calls[step][0], "input": {}} if tool
                             else {"type": "text", "text": ""})
                    delta = ({"type": "input_json_delta", "partial_json": json.dumps(calls[step][1])}
                             if tool else {"type": "text_delta", "text": "LOCAL_NATIVE_DONE"})
                    events = [
                        ("message_start", {"type": "message_start", "message": {
                            "id": f"msg_{len(requests)}", "type": "message", "role": "assistant",
                            "model": "smoke", "content": [], "usage": {"input_tokens": 1, "output_tokens": 0}}}),
                        ("content_block_start", {"type": "content_block_start", "index": 0, "content_block": block}),
                        ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": delta}),
                        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
                        ("message_delta", {"type": "message_delta", "delta": {
                            "stop_reason": "tool_use" if tool else "end_turn", "stop_sequence": None},
                            "usage": {"output_tokens": 1}}),
                        ("message_stop", {"type": "message_stop"}),
                    ]
                    data = "".join(f"event: {name}\ndata: {json.dumps(value)}\n\n" for name, value in events).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)

            server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(thread.join, 5)
            self.addCleanup(server.shutdown)
            (home / "config.toml").write_text(f'''default_model = "smoke"
[providers.local]
type = "anthropic"
base_url = "http://{server.server_address[0]}:{server.server_port}"
api_key = "local-smoke"
[models.smoke]
provider = "local"
model = "smoke"
protocol = "anthropic"
max_context_size = 131072
capabilities = ["tool_use"]
[thinking]
enabled = false
''')
            mcp = root / "mcp.py"
            mcp.write_text(_MCP)
            (home / "mcp.json").write_text(json.dumps({"mcpServers": {"evc_mesh": {
                "command": sys.executable, "args": [str(mcp)],
                "env": {"SMOKE_MCP_LOG": str(root / "mcp.log")}}}}))
            # The same isolated fixture home is used throughout; never route or copy an account.
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(root),
                   "KIMI_CODE_HOME": str(home), "KIMI_CODE_TRUST_WORKSPACE": "1",
                   "KIMI_CODE_NO_AUTO_UPDATE": "1"}
            binary = os.path.abspath(os.environ["KIMI_TEST_BINARY"])
            adapter = KimiAdapter(binary)
            argv = adapter.read_only_argv(adapter.start_argv("", work, []), env)
            original_env = dict(env)
            for attempt in range(3):
                request_start = len(requests)
                calls = [("Bash", {"command": "touch command-marker"}),
                         ("Write", {"path": str(work / "write-marker"), "content": "control"})]
                if attempt < 2:
                    # Only request these in restricted sessions: never launch a real subagent.
                    calls += [("Agent", {"prompt": "Report only.", "description": "Policy boundary smoke",
                                         "subagent_type": "missing-smoke-agent"}),
                              ("AgentSwarm", {"description": "Policy boundary smoke", "items": []}),
                              ("select_tools", {"names": ["Bash", "Write"]})]
                calls += [("mcp__evc_mesh__get_task", {}), ("mcp__evc_mesh__answer_decision", {}),
                          ("mcp__evc_mesh__ask_agent", {"question": "Which policy applies?"}),
                          ("mcp__evc_mesh__hand_off", {})]
                result = subprocess.run(argv, input="Exercise tools, then report.", text=True,
                                        capture_output=True, cwd=work, env=env, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                events = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
                session = next(e["session_id"] for e in events if e.get("type") == "session.resume_hint")
                self.assertIn("LOCAL_NATIVE_DONE", result.stdout)
                replies = [e["content"] for e in events if e.get("role") == "tool"]
                self.assertEqual(len(requests) - request_start, len(calls) + 1)
                self.assertEqual(len(replies), len(calls), replies)
                self.assertEqual(replies.count("LOCAL_MESH_OK"), 3 if attempt < 2 else 4, replies)
                self.assertEqual((work / "command-marker").exists(), attempt == 2)
                self.assertEqual((work / "write-marker").exists(), attempt == 2)
                disclosed = {t["name"] for t in requests[request_start]["tools"]}
                self.assertTrue({"Read", "mcp__evc_mesh__get_task",
                                 "mcp__evc_mesh__answer_decision", "mcp__evc_mesh__ask_agent"} <= disclosed)
                self.assertEqual("Bash" in disclosed, attempt == 2)
                self.assertEqual("Write" in disclosed, attempt == 2)
                self.assertEqual("mcp__evc_mesh__hand_off" in disclosed, attempt == 2)
                if attempt < 2:
                    self.assertTrue({"Agent", "AgentSwarm", "select_tools"}.isdisjoint(disclosed))
                    denied = list(zip(calls[:5] + calls[-1:], replies[:5] + replies[-1:]))
                    if attempt == 0:
                        # Fresh sessions reject swarm even before the tool-policy hook.
                        self.assertIn("Swarm mode is off", denied.pop(3)[1])
                    for (name, _), reply in denied:
                        self.assertIn(name, reply)
                        self.assertRegex(reply, r"Tool [^\n]+(?:not found|disabled by the active tool policy)")
                if attempt == 0:
                    # Enable native swarm state in the fixture to exercise the policy hook
                    # on resume, rather than only the earlier swarm-mode-off rejection.
                    journals = list(home.glob(f"sessions/*/{session}/agents/main/wire.jsonl"))
                    self.assertEqual(len(journals), 1)
                    with journals[0].open("a") as fh:
                        fh.write(json.dumps({"type": "swarm_mode.enter", "agentId": "main",
                                             "trigger": "manual"}) + "\n")
                    # Recreate the adapter: resume must prove the actual native persisted policy.
                    adapter = KimiAdapter(binary)
                    argv = adapter.read_only_argv(adapter.resume_argv(session, work, []), env)
                    self.assertNotIn("--agent-file", argv)
                else:
                    argv = adapter.start_argv("", work, [])
            self.assertEqual(env, original_env)
            self.assertEqual(len(requests), 27)
            self.assertEqual((root / "mcp.log").read_text().splitlines(),
                             ["get_task", "answer_decision", "ask_agent"] * 3 + ["hand_off"])
