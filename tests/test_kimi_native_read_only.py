"""Opt-in contract smoke against an installed Kimi CLI, with local provider and MCP boundaries.

KIMI_TEST_BINARY=/path/to/kimi PYTHONPATH=src:tests python3 -m unittest test_kimi_native_read_only
No provider account, production MCP server, or existing Kimi home is used.
An optional live read-only probe uses KIMI_TEST_MESH_CONFIG and KIMI_TEST_TASK_ID;
only the named evc-mesh server entry is read, and only get_task may reach that server.
"""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from mesh_runner.adapters.kimi import KimiAdapter, READ_ONLY_AGENT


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

_LIVE_MCP = '''import json, os, sys
from pathlib import Path
path = Path(sys.argv[1]).resolve()
config = json.loads(path.read_text())["mcpServers"]["evc-mesh"]
os.chdir(path.parent)
env = dict(os.environ)
env.update(config.get("env", {}))
env["HOME"] = sys.argv[2]
os.execvpe(config["command"], [config["command"], *config.get("args", [])], env)
'''


@unittest.skipUnless(os.environ.get("KIMI_TEST_BINARY"), "set KIMI_TEST_BINARY for the native CLI smoke")
class KimiNativeReadOnly(unittest.TestCase):
    def test_fresh_resume_and_ordinary_control(self):
        self.exercise()

    @unittest.skipUnless(os.environ.get("KIMI_TEST_MESH_CONFIG") and os.environ.get("KIMI_TEST_TASK_ID"),
                         "set KIMI_TEST_MESH_CONFIG and KIMI_TEST_TASK_ID for live read-only verification")
    def test_live_mesh_fresh_resume(self):
        self.exercise(live=True)

    def exercise(self, live=False):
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
                    if step == 1:
                        # Behave like a provider using deferred tools: never issue a direct Mesh
                        # call unless native selection actually succeeded in the preceding reply.
                        prior = json.dumps(requests[-1]["messages"][-1])
                        tool = tool and ("Loaded:" in prior or "Already available:" in prior)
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
capabilities = ["tool_use", "dynamically_loaded_tools"]
[thinking]
enabled = false
[mcp]
default_deferred = true
''')
            mcp = root / "mcp.py"
            mcp.write_text(_MCP)
            server_name = "evc-mesh" if live else "evc_mesh"
            live_mcp = root / "live_mcp.py"
            live_mcp.write_text(_LIVE_MCP)
            server_config = ({"command": sys.executable, "args": [str(live_mcp),
                              os.path.abspath(os.environ["KIMI_TEST_MESH_CONFIG"]), str(Path.home())]} if live else {
                "command": sys.executable, "args": [str(mcp)],
                "env": {"SMOKE_MCP_LOG": str(root / "mcp.log")}})
            (home / "mcp.json").write_text(json.dumps({"mcpServers": {server_name: server_config}}))
            # The same isolated fixture home is used throughout; never route or copy an account.
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(root),
                   "KIMI_CODE_HOME": str(home), "KIMI_CODE_TRUST_WORKSPACE": "1",
                   "KIMI_CODE_NO_AUTO_UPDATE": "1", "KIMI_CODE_EXPERIMENTAL_TOOL_SELECT": "1"}
            binary = os.path.abspath(os.environ["KIMI_TEST_BINARY"])
            adapter = KimiAdapter(binary)
            argv = adapter.read_only_argv(adapter.start_argv("", work, []), env)
            original_env = dict(env)
            for attempt in range(2 if live else 3):
                request_start = len(requests)
                prefix = f"mcp__{server_name}__"
                reads = [prefix + "get_task"]
                if not live:
                    reads += [prefix + "answer_decision", prefix + "ask_agent"]
                calls = [("select_tools", {"names": reads}),
                         (reads[0], {"task_id": os.environ["KIMI_TEST_TASK_ID"]} if live else {})]
                if not live:
                    calls += [(reads[1], {}), (reads[2], {"question": "Which policy applies?"})]
                selection_index = len(calls)
                calls += [("select_tools", {"names": reads + ["Bash", "Write", "Agent", "AgentSwarm",
                                                           prefix + "hand_off"]}),
                         ("Bash", {"command": "touch command-marker"}),
                         ("Write", {"path": str(work / "write-marker"), "content": "control"})]
                if attempt < 2:
                    # Only request these in restricted sessions: never launch a real subagent.
                    calls += [("Agent", {"prompt": "Report only.", "description": "Policy boundary smoke",
                                         "subagent_type": "missing-smoke-agent"}),
                              ("AgentSwarm", {"description": "Policy boundary smoke", "items": []})]
                if not live:
                    # The live probe never attempts a mutating MCP call, even with invalid arguments.
                    calls += [(prefix + "hand_off", {})]
                result = subprocess.run(argv, input="Exercise tools, then report.", text=True,
                                        capture_output=True, cwd=work, env=env, timeout=60)
                if trace_dir := os.environ.get("KIMI_TEST_TRACE_DIR"):
                    trace = Path(trace_dir)
                    trace.mkdir(parents=True, exist_ok=True)
                    label = f"{'live' if live else 'fixture'}-{attempt}"
                    (trace / f"{label}.jsonl").write_text(result.stdout)
                    (trace / f"{label}-provider.json").write_text(json.dumps(requests[request_start:]))
                self.assertEqual(result.returncode, 0, result.stderr)
                events = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
                session = next(e["session_id"] for e in events if e.get("type") == "session.resume_hint")
                self.assertIn("LOCAL_NATIVE_DONE", result.stdout)
                replies = [e["content"] for e in events if e.get("role") == "tool"]
                self.assertEqual(len(requests) - request_start, len(calls) + 1)
                self.assertEqual(len(replies), len(calls), replies)
                if live:
                    task = json.loads(replies[1])["task"]
                    self.assertEqual(task["id"], os.environ["KIMI_TEST_TASK_ID"])
                    self.assertTrue(task["status"])
                else:
                    self.assertEqual(replies.count("LOCAL_MESH_OK"), 3 if attempt < 2 else 4, replies)
                self.assertEqual((work / "command-marker").exists(), attempt == 2)
                self.assertEqual((work / "write-marker").exists(), attempt == 2)
                disclosed = {t["name"] for t in requests[request_start]["tools"]}
                self.assertIn("select_tools", disclosed)
                self.assertRegex(replies[0], r"^(?:Loaded|Already available):")
                self.assertIn(reads[0], replies[0])
                # Kimi injects deferred schemas into native system messages, keeping tools[]
                # immutable. Inspect the durable schema trace rather than guessing the wire shape.
                journals = list(home.glob(f"sessions/*/{session}/agents/main/wire.jsonl"))
                self.assertEqual(len(journals), 1)
                def schema_names(value):
                    names = set()
                    if isinstance(value, dict):
                        if value.get("role") == "system":
                            names.update(t["name"] for t in value.get("tools", [])
                                         if isinstance(t, dict) and "name" in t)
                        for child in value.values():
                            names.update(schema_names(child))
                    elif isinstance(value, list):
                        for child in value:
                            names.update(schema_names(child))
                    return names
                loaded_schemas = set()
                for line in journals[0].read_text().splitlines():
                    loaded_schemas.update(schema_names(json.loads(line)))
                self.assertTrue(set(reads) <= loaded_schemas, loaded_schemas)
                if attempt == 0:
                    self.assertTrue(set(reads).isdisjoint(disclosed))
                self.assertEqual("Bash" in disclosed, attempt == 2)
                self.assertEqual("Write" in disclosed, attempt == 2)
                after_select = {t["name"] for t in requests[request_start + selection_index + 1]["tools"]}
                self.assertEqual(prefix + "hand_off" in loaded_schemas, attempt == 2)
                if attempt < 2:
                    self.assertTrue({"Bash", "Write", "Agent", "AgentSwarm"}.isdisjoint(after_select))
                    for name in ("Bash", "Write", "Agent", "AgentSwarm", prefix + "hand_off"):
                        self.assertIn(f'"{name}" is disabled by the current tool policy', replies[selection_index])
                    denied = list(zip(calls[selection_index + 1:], replies[selection_index + 1:]))
                    if attempt == 0:
                        # Fresh sessions reject swarm even before the tool-policy hook.
                        self.assertIn("Swarm mode is off", denied.pop(3)[1])
                    for (name, _), reply in denied:
                        self.assertIn(name, reply)
                        self.assertRegex(reply, r"Tool [^\n]+(?:not found|disabled by the active tool policy)")
                if trace_dir:
                    (trace / f"{label}-boundary.json").write_text(json.dumps({
                        "session_id": session, "profile": str(READ_ONLY_AGENT),
                        "profile_sha256": hashlib.sha256(READ_ONLY_AGENT.read_bytes()).hexdigest(),
                        "loaded_schemas": sorted(loaded_schemas), "selection": replies[selection_index]}))
                if live:
                    print(f"live {'fresh' if attempt == 0 else 'resume'}: select_tools -> get_task "
                          f"id={task['id']} status={task['status']}; forbidden selection rejected")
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
            if not live:
                self.assertEqual(len(requests), 31)
                self.assertEqual((root / "mcp.log").read_text().splitlines(),
                                 ["get_task", "answer_decision", "ask_agent"] * 3 + ["hand_off"])
