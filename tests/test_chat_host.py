import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fake_chat_mesh import FakeChatMesh
from test_agy_adapter import CID, FRESH
from mesh_runner import config
from mesh_runner.chat_delivery import DriverDelivery, window_key
from mesh_runner.chat_host import ChatHost, ChatRefused, make_plan, session_id_for
from mesh_runner.chat_machine import chat_dir
from mesh_runner.chat_protocol import ChatClient
from mesh_runner.chat_turn import ChatTurnRunner
from mesh_runner.interactive import write_meta


class Stub:
    """An InteractiveAdapter look-alike: start/resume argv of the driver form."""
    session_id_known_upfront = True

    def __init__(self, state):
        self.dir = state / "interactive" / "a"
        self.seen, self.cwds = [], []                   # extra directories and cwd of each launch

    def start_argv(self, sid, cwd, dirs):
        self.seen.append(list(dirs))
        self.cwds.append(cwd)
        return ["python", "driver", "--mode", "start", "--", "claude", "--session-id", sid]

    def resume_argv(self, sid, cwd, dirs):
        return ["python", "driver", "--mode", "resume", "--", "claude", "--resume", sid]

    def with_read_only(self, argv):
        return argv + ["--disallowedTools", "Edit", "Write", "Bash"]

    def with_slot_confined(self, argv):
        return argv + ["--confined"]

    def without_local_memory(self, env):
        return env

    def prepare_resume(self, sid, cwd, env):
        return ""

    def session_known(self, sid, cwd, env):
        return True


def runner(state, adapter):
    ar = SimpleNamespace(_routed_harness="claude", agent=SimpleNamespace(profile_dir=state, harness="claude"),
                         cfg=SimpleNamespace(state_dir=state), _read_chat_env=lambda: {"HOME": "/h"}, _route_env=lambda raw: (dict(raw), "claude", None),
                         adapter_for=lambda h: adapter)
    return ar


class Plan(unittest.TestCase):
    def setUp(self):
        self.state = Path(tempfile.mkdtemp())
        self.mesh = FakeChatMesh()
        self.client = ChatClient("https://mesh.test", "secret", opener=self.mesh)
        self.turn = {"turn_id": "t", "thread_id": "th-1", "message": {"body": "hi"}, "settings": {}}

    def test_cold_chat_starts_with_stable_id_and_window_key(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})      # isinstance(InteractiveAdapter)
        argv, cwd, env, prompt, _harness = make_plan(runner(self.state, ad), self.client)(self.turn)
        self.assertIn(session_id_for("th-1"), argv)
        self.assertEqual(argv[argv.index("--key") + 1], window_key("th-1"))
        self.assertLess(argv.index("--key"), argv.index("--"))
        self.assertIn("MESH_CHAT_TOKEN_FILE", env)
        self.assertEqual(session_id_for("th-1"), session_id_for("th-1"))
        self.assertNotEqual(session_id_for("th-1"), session_id_for("th-2"))

    def test_chat_with_configured_boundary_refuses_an_unbound_interactive_adapter(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        ar = runner(self.state, ad)
        ar.cfg.lane_write_boundary = SimpleNamespace(tmux_socket=self.state / 'private-tmux')
        with self.assertRaises(ChatRefused) as refused:
            make_plan(ar, self.client)(self.turn)
        self.assertEqual(refused.exception.code, 'lane_write_boundary_unverified')

    def test_a_claude_chat_session_may_read_its_attachment_directory(self):
        # the files are saved under the state directory, outside the session's cwd: without the directory in
        # its scope a Claude session asks for a read permission nobody in a chat window answers
        from mesh_runner.chat_machine import chat_dir
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        make_plan(runner(self.state, ad), self.client, "read")(self.turn)
        files = chat_dir(self.state, "th-1") / "files"
        self.assertEqual(ad.seen, [[files]])
        self.assertTrue(files.is_dir())

    def test_a_codex_chat_gets_no_extra_directory(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        ar = runner(self.state, ad)
        ar._route_env = lambda raw: (dict(raw), "codex", None)
        make_plan(ar, self.client, "read")(self.turn)
        self.assertEqual(ad.seen, [[]])

    def test_warm_chat_resumes_by_recorded_session(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        write_meta(ad.dir, window_key("th-1"), {"session_id": "sess-9"})
        argv, *_ = make_plan(runner(self.state, ad), self.client)(self.turn)
        self.assertIn("--resume", argv)
        self.assertIn("sess-9", argv)

    def test_headless_adapter_is_refused_with_stable_code(self):
        with self.assertRaises(ChatRefused) as cm:
            make_plan(runner(self.state, object()), self.client)(self.turn)
        self.assertEqual(cm.exception.code, "headless_forbidden")

    def api_host(self, harness, alt, route, launch_mode="interactive"):
        from mesh_runner.runner import chat_lanes

        agent = config.AgentConfig(
            name="chat-agent", key="fake-agent-key", harness=harness, profile_dir=self.state,
            repos=[], alt=alt, env_command=[sys.executable, "-c", route], launch_mode=launch_mode,
        )
        cfg = config.RunnerConfig(mesh_url="https://mesh.test", state_dir=self.state,
                                  agents=[agent], chat_agents=(agent.name,))
        lanes = chat_lanes(cfg)
        self.addCleanup(lanes[0].store.db.close)
        host = ChatHost(SimpleNamespace(cfg=cfg, agents=lanes), self.client, {"agent-id": agent.name},
                        max_per_agent=2, host_cap=4, idle_minutes=10, chat_workspace="lane")
        return host._delivery("agent-id").plan, lanes[0]

    def test_api_chat_and_acp_do_not_reroute_cards_or_answer_desk(self):
        from mesh_runner.answer_desk import desk_plan

        plan, lane = self.api_host("agy", {"claude": {}, "codex": {}, "kimi": {}}, """
import os
if (os.environ.get("MESH_RUNNER_STANDING_CHAT_HARNESSES") == "claude,codex"
        and "MESH_RUNNER_TASK" not in os.environ):
    print("MESH_RUNNER_HARNESS=codex")
    print("MESH_RUNNER_PROFILE=chat-profile")
    print("CODEX_HOME=/acct/chat")
else:
    print("MESH_RUNNER_HARNESS=agy")
    print("AGY_HOME=/acct/cards")
""")
        _, card_harness, _ = lane._route_env(lane._read_env("test-card"))
        self.assertEqual(card_harness, "agy")
        desk = desk_plan(lane, "test-card", "Question")
        _, _, desk_env, _, desk_harness = desk(self.turn)
        self.assertEqual((desk_harness, desk_env["AGY_HOME"]), ("agy", "/acct/cards"))

        for read_only in (False, True):
            with self.subTest(read_only=read_only):
                argv, cwd, env, _, harness = plan({**self.turn, "acp_read_only": read_only})
                command = argv[argv.index("--") + 1:]
                self.assertEqual((harness, command[0]), ("codex", "codex"))
                self.assertIn("chat-profile", command)
                self.assertEqual("read-only" in command, read_only)
                self.assertEqual(cwd, self.state)
                self.assertEqual(env["CODEX_HOME"], "/acct/chat")
                self.assertNotIn("AGY_HOME", env)
                self.assertNotIn("MESH_RUNNER_STANDING_CHAT_HARNESSES", env)

        card_env, card_harness, _ = lane._route_env(lane._read_env("test-card"))
        self.assertEqual((card_harness, lane._routed_harness, card_env["AGY_HOME"]),
                         ("agy", "agy", "/acct/cards"))
        self.assertNotEqual(lane.adapter_for("codex").profile, "chat-profile")
        _, _, desk_env, _, desk_harness = desk(self.turn)
        self.assertEqual((desk_harness, desk_env["AGY_HOME"]), ("agy", "/acct/cards"))

    def test_api_chat_refuses_a_route_to_an_unconfigured_harness(self):
        plan, _ = self.api_host("claude", {}, "print('MESH_RUNNER_HARNESS=agy')")
        with self.assertRaises(ChatRefused) as cm:
            plan(self.turn)
        self.assertEqual(cm.exception.code, "headless_forbidden")

    def test_api_chat_plans_native_agy_when_the_lane_has_no_interactive_adapter(self):
        plan, _ = self.api_host("agy", {"codex": {}}, """
import os
assert "MESH_RUNNER_STANDING_CHAT_HARNESSES" not in os.environ
print("MESH_RUNNER_HARNESS=agy")
""", launch_mode="headless")
        with self.assertRaises(ChatRefused) as cm:
            plan(self.turn)
        self.assertEqual(cm.exception.code, "chat_mcp_unconfigured")

    def test_none_and_read_workspace_deny_write_tools_on_start_and_resume(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        for mode in ("none", "read"):
            argv, *_ = make_plan(runner(self.state, ad), self.client, mode)(self.turn)
            self.assertIn("--disallowedTools", argv)
        write_meta(ad.dir, window_key("th-1"), {"session_id": "sess-9"})
        argv, *_ = make_plan(runner(self.state, ad), self.client, "read")(self.turn)
        self.assertIn("--resume", argv)
        self.assertIn("--disallowedTools", argv)

    def test_lane_workspace_keeps_the_lanes_own_tools(self):
        """``chat_workspace = "lane"``: no checkout and no denial added by the chat; the session still gets the
        chat's Mesh token in place of the agent key."""
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        argv, cwd, env, *_ = make_plan(runner(self.state, ad), self.client, "lane")(self.turn)
        self.assertNotIn("--disallowedTools", argv)
        self.assertNotIn("MESH_AGENT_KEY", env)
        self.assertIn("MESH_CHAT_TOKEN_FILE", env)
        write_meta(ad.dir, window_key("th-1"), {"session_id": "sess-9"})
        argv, *_ = make_plan(runner(self.state, ad), self.client, "lane")(self.turn)
        self.assertIn("--resume", argv)
        self.assertNotIn("--disallowedTools", argv)

    def adapter(self):
        from mesh_runner.interactive import InteractiveAdapter
        ad = Stub(self.state)
        ad.__class__ = type("A", (Stub, InteractiveAdapter), {})
        return ad

    def write_runner(self, pool, repos=("r",)):
        ar = runner(self.state, self.adapter())
        ar.agent.repos = [SimpleNamespace(name=n) for n in repos]
        ar.pool = pool
        return ar

    def test_write_workspace_leases_a_slot_and_keeps_write_tools(self):
        pool = FakePool(self.state)
        ar = self.write_runner(pool)
        ad = ar.adapter_for(None)
        argv, plan_cwd, *_ = make_plan(ar, self.client, "write")(self.turn)
        self.assertNotIn("--disallowedTools", argv)         # no read-only denial ...
        self.assertIn("--confined", argv)                   # ... but the harness confines writes to the slot
        self.assertEqual(ad.seen, [[]])
        self.assertEqual(ad.cwds, [pool.path])                  # in the slot, never in the profile directory
        self.assertEqual(plan_cwd, pool.path)
        self.assertEqual(pool.leases, [(window_key("th-1"), "r")])
        make_plan(ar, self.client, "write")(self.turn)          # next turn of the same chat: same slot
        self.assertEqual(len(pool.leases), 1)

    def test_write_workspace_of_an_unconfinable_harness_is_refused_and_returns_the_slot(self):
        pool = FakePool(self.state)
        ar = self.write_runner(pool)
        ad = ar.adapter_for(None)
        ad.with_slot_confined = lambda argv: (_ for _ in ()).throw(NotImplementedError("no sandbox"))
        with self.assertRaises(ChatRefused) as cm:
            make_plan(ar, self.client, "write")(self.turn)
        self.assertEqual(cm.exception.code, "chat_workspace_unconfinable")
        self.assertEqual(pool.released, [window_key("th-1")])

    def test_unconfinable_refusal_keeps_a_slot_the_chat_already_held(self):
        pool = FakePool(self.state)
        pool.held[window_key("th-1")] = pool.path           # an earlier turn's slot, its window may be live
        ar = self.write_runner(pool)
        ar.adapter_for(None).with_slot_confined = lambda argv: (_ for _ in ()).throw(NotImplementedError("x"))
        with self.assertRaises(ChatRefused):
            make_plan(ar, self.client, "write")(self.turn)
        self.assertEqual(pool.released, [])

    def test_write_workspace_without_free_slot_is_refused_with_stable_code(self):
        pool = FakePool(self.state, full=True)
        with self.assertRaises(ChatRefused) as cm:
            make_plan(self.write_runner(pool), self.client, "write")(self.turn)
        self.assertEqual(cm.exception.code, "chat_workspace_busy")

    def test_write_workspace_without_repository_is_refused(self):
        with self.assertRaises(ChatRefused) as cm:
            make_plan(self.write_runner(FakePool(self.state), repos=()), self.client, "write")(self.turn)
        self.assertEqual(cm.exception.code, "chat_workspace_no_repo")

    def test_read_workspace_takes_no_slot(self):
        pool = FakePool(self.state)
        make_plan(self.write_runner(pool), self.client, "read")(self.turn)
        self.assertEqual(pool.leases, [])

    def test_acp_start_and_resume_are_read_only_without_a_worktree(self):
        self.turn["acp_read_only"] = True
        for workspace in ("write", "lane"):
            with self.subTest(workspace=workspace):
                pool = Mock(spec=FakePool, wraps=FakePool(self.state))
                ar = self.write_runner(pool)
                thread = f"thread-{workspace}"
                turn = {**self.turn, "thread_id": thread}
                plan = make_plan(ar, self.client, workspace)

                argv, cwd, *_ = plan(turn)
                self.assertEqual(argv[argv.index("--mode") + 1], "start")
                self.assertEqual(argv[argv.index("--session-id") + 1], session_id_for(thread))
                self.assertEqual(argv[-4:], ["--disallowedTools", "Edit", "Write", "Bash"])
                self.assertEqual(cwd, self.state)

                write_meta(ar.adapter_for(None).dir, window_key(thread), {"session_id": "sess-9"})
                argv, cwd, *_ = plan(turn)
                self.assertEqual(argv[argv.index("--mode") + 1], "resume")
                self.assertEqual(argv[argv.index("--resume") + 1], "sess-9")
                self.assertEqual(argv[-4:], ["--disallowedTools", "Edit", "Write", "Bash"])
                self.assertEqual(cwd, self.state)
                self.assertEqual(pool.mock_calls, [])

    def test_acp_unsupported_adapter_fails_after_start_without_launching_driver(self):
        pool = Mock(spec=FakePool, wraps=FakePool(self.state))
        ar = self.write_runner(pool)
        ar.adapter_for(None).with_read_only = Mock(side_effect=NotImplementedError)
        delivery = DriverDelivery("claude", make_plan(ar, self.client, "lane"), self.state / "logs")
        self.mesh.queue_turn()
        turn = self.client.claim(["agent-1"])["turns"][0]
        turn["acp_read_only"] = True

        with patch("mesh_runner.chat_delivery.subprocess.Popen") as popen:
            outcome = ChatTurnRunner(self.client, delivery).run(turn)

        tid = turn["turn_id"]
        self.assertEqual((outcome.state, outcome.detail), ("failed", "acp_read_only_unsupported"))
        self.assertEqual(self.mesh.requests[-2:],
                         [("POST", f"/turns/{tid}/start"), ("POST", f"/turns/{tid}/events")])
        stored = self.mesh.turns[tid]
        self.assertEqual(stored["state"], "failed")
        self.assertEqual([(event["type"], event["code"], event["retryable"]) for event in stored["events"]],
                         [("error", "acp_read_only_unsupported", False)])
        popen.assert_not_called()
        self.assertEqual(pool.mock_calls, [])


class AgyDelivery(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.state = Path(root.name)
        self.cli = self.state / "stream.py"
        stream = "\n".join(map(json.dumps, FRESH))
        self.cli.write_text(f"#!{sys.executable}\nimport sys\n"
                            "assert '--print=the question' in sys.argv or sys.stdin.read() == 'the question'\n"
                            f"print({stream!r})\n")
        self.cli.chmod(0o700)

    def test_chat_turn_posts_what_the_routed_agy_driver_yields(self):
        mesh = FakeChatMesh()
        client = ChatClient("https://mesh.test", "secret", opener=mesh)
        queued = mesh.queue_turn()
        turn = client.claim(["agent-1"])["turns"][0]
        plan = lambda _: ([str(self.cli)], self.state, {}, "the question", "agy")
        delivery = DriverDelivery("claude", plan, self.state / "logs", poll=0.02)
        with self.assertNoLogs("mesh_runner.chat_delivery", level="WARNING"):
            outcome = ChatTurnRunner(client, delivery).run(turn)

        self.assertEqual((outcome.state, queued["state"], queued["text"]), ("done", "done", "OK\n"))
        self.assertEqual([ev["type"] for ev in queued["events"]],
                         ["session", "text_delta", "text_delta", "usage", "final"])
        self.assertEqual(queued["events"][0]["session_id"], CID)
        self.assertEqual(queued["events"][-2]["tokens_in"], 9500)
        self.assertEqual(queued["events"][-1]["stop_reason"], "end_turn")

    def test_answer_desk_finishes_a_native_agy_turn_and_records_its_session(self):
        from mesh_runner.adapters.agy import AgyAdapter
        from mesh_runner.answer_desk import AnswerDesk, _native_dir, thread_of
        from mesh_runner.interactive import read_meta
        from mesh_runner.store import Store

        adapter = AgyAdapter(binary=str(self.cli))
        lane = runner(self.state, adapter)
        lane.agent.name = "lead"
        lane.launch_mode = "headless"
        lane._routed_harness = "agy"
        lane._read_env = lambda: {}
        lane._route_env = lambda env: (env, "agy", None)
        lane.cfg.cardless_question_lanes = ["lead"]
        lane.cfg.interactive_max_sessions = 2
        store = Store(self.state / "desk.sqlite")
        self.addCleanup(store.db.close)
        tmux = SimpleNamespace(all_windows=lambda: [])  # external tmux has no sessions on the fixture host
        desk = AnswerDesk(lane.cfg, [lane], store, tmux=tmux)
        desk._set("lead", "request-id", {"state": "queued"})
        with self.assertNoLogs("mesh_runner.chat_delivery", level="WARNING"):
            ended = desk._drive(lane, "request-id", "task-id", "the question")

        self.assertEqual(ended, "end_turn")
        self.assertTrue(desk._get("lead", "request-id")["first_turn"])
        meta = read_meta(_native_dir(self.state, "lead"), window_key(thread_of("task-id")))
        self.assertEqual((meta["session_id"], meta["harness"]), (CID, "agy"))


class NativeAgentChat(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.state = Path(root.name)
        self.home = self.state / "home"
        self.home.mkdir()
        self.probe = self.state / "launch.json"
        self.cli = self.state / "agy"
        self.mesh = FakeChatMesh()
        self.client = ChatClient("https://mesh.test", "secret", opener=self.mesh)

    def host(self, workspace="read", args=(), status="SUCCESS", conversation=CID, after_result="", *,
             env_command=(), alt=None):
        from mesh_runner.runner import chat_lanes

        stream = [*FRESH[:-1], {**FRESH[-1], "result": {**FRESH[-1]["result"], "status": status,
                                                        "error": "fixture secret" if status != "SUCCESS" else ""}}]
        stream = json.loads(json.dumps(stream).replace(CID, conversation))
        self.cli.write_text(f"""#!{sys.executable}
import hashlib, json, os, sys
from pathlib import Path
config = json.loads(Path(".agents/mcp_config.json").read_text())
server = config["mcpServers"]["evc-mesh"]
token = Path(server["env"]["MESH_CHAT_TOKEN_FILE"])
Path({str(self.probe)!r}).write_text(json.dumps({{
    "argv": sys.argv[1:], "cwd": str(Path.cwd()), "server": server, "names": list(config["mcpServers"]),
    "agent_key_present": "MESH_AGENT_KEY" in os.environ,
    "token_in_launcher_env": "MESH_CHAT_TOKEN_FILE" in os.environ,
    "token_digest": hashlib.sha256(token.read_bytes()).hexdigest(),
    "token_mode": token.stat().st_mode & 0o777,
}}))
print("timing: fixture secret", file=sys.stderr)
for event in {stream!r}:
    print(json.dumps(event), flush=True)
{after_result}
""")
        self.cli.chmod(0o700)
        profile = self.state / "profile"
        profile.mkdir(exist_ok=True)
        agent = config.AgentConfig(
            name="chat-agent", key="fake-agent-key", harness="agy", profile_dir=profile,
            repos=[], args=list(args), binary=str(self.cli), launch_mode="interactive",
            alt=alt or {}, env_command=list(env_command),
            inline_env={"HOME": str(self.home), "MESH_AGENT_KEY": "fixture secret"},
            admission_commands=[[sys.executable, "-c", "pass"]],
        )
        cfg = config.RunnerConfig(mesh_url="https://mesh.test", state_dir=self.state, agents=[agent],
                                  chat_agents=(agent.name,), chat_mcp_command=("/mcp", "--transport", "stdio"))
        lanes = chat_lanes(cfg)
        self.addCleanup(lanes[0].store.db.close)
        host = ChatHost(SimpleNamespace(cfg=cfg, agents=lanes), self.client, {"agent-1": agent.name},
                        max_per_agent=2, host_cap=4, idle_minutes=10, chat_workspace=workspace)
        host.tmux = SimpleNamespace(all_windows=lambda: [], windows_strict=lambda: [], windows=lambda _: [])
        host.service.spawn = lambda work: work()
        return host, lanes[0]

    def test_scoped_agy_turn_launches_and_delivers_via_the_chat_service(self):
        route = """
import os
offered = os.environ.get("MESH_RUNNER_STANDING_CHAT_HARNESSES", "").split(",")
assert "codex" in offered and "agy" in offered, offered
print("MESH_RUNNER_HARNESS=agy")
"""
        host, _ = self.host(
            args=("--model", "test-model", "--settings", '{"permissions":{"allow":["command(*)"]}}'),
            env_command=(sys.executable, "-c", route), alt={"codex": {}},
        )
        queued = self.mesh.queue_turn(text="the question")
        with self.assertLogs("mesh_runner", level="INFO") as logs:
            self.assertEqual(host.service.step(), 1)

        self.assertEqual((queued["state"], queued["text"]), ("done", "OK\n"))
        events = queued["events"]
        self.assertEqual([e["type"] for e in events], ["session", "text_delta", "text_delta", "usage", "final"])
        self.assertEqual((events[0]["harness"], events[0]["session_id"]), ("agy", CID))
        self.assertEqual((events[-2]["tokens_in"], events[-1]["stop_reason"]), (9500, "end_turn"))
        probe = json.loads(self.probe.read_text())
        argv = probe["argv"]
        self.assertEqual(argv[:2], ["--output-format", "stream-json"])
        self.assertEqual(argv[argv.index("--model") + 1], "test-model")
        self.assertIn("--disable-slash-commands", argv)
        self.assertIn("remember", argv[-1])
        self.assertTrue(argv[-1].endswith("the question"))
        settings = json.loads(argv[argv.index("--settings") + 1])
        self.assertEqual(settings["permissions"]["allow"], ["mcp(evc-mesh/*)"])
        self.assertIn("write_file(*)", settings["permissions"]["deny"])
        self.assertIn("read_file(*)", settings["permissions"]["deny"])
        self.assertIn("command(*)", settings["permissions"]["deny"])
        directory = chat_dir(self.state, queued["thread_id"])
        self.assertEqual(probe["cwd"], str(directory / "native"))
        self.assertEqual(probe["names"], ["evc-mesh"])
        self.assertEqual(probe["server"], {"command": "/mcp", "args": ["--transport", "stdio"],
                         "env": {"MESH_API_URL": "https://mesh.test",
                                 "MESH_CHAT_TOKEN_FILE": str(directory / "session-token")}})
        self.assertFalse(probe["agent_key_present"])
        self.assertFalse(probe["token_in_launcher_env"])
        self.assertEqual(probe["token_digest"], hashlib.sha256(b"tkn-1").hexdigest())
        self.assertEqual(probe["token_mode"], 0o600)
        self.assertFalse((directory / "session-token").exists())
        self.assertNotIn("fixture secret", str(logs.output) + str(events))
        self.assertNotIn("tkn-1", str(logs.output) + str(events) + self.probe.read_text())
        self.assertEqual(list((directory / "native").glob("stream-*")), [])

        other = self.mesh.queue_turn(text="another chat", thread="thread-2")
        self.assertEqual(host.service.step(), 1)
        self.assertEqual(other["state"], "done")
        other_probe = json.loads(self.probe.read_text())
        self.assertNotEqual(probe["server"]["env"], other_probe["server"]["env"])
        self.assertEqual(other_probe["token_digest"], hashlib.sha256(b"tkn-2").hexdigest())
        self.assertFalse(Path(other_probe["server"]["env"]["MESH_CHAT_TOKEN_FILE"]).exists())

    def test_non_success_result_status_is_a_harness_error_even_with_exit_zero(self):
        host, _ = self.host(status="ERROR")
        queued = self.mesh.queue_turn()
        with self.assertLogs("mesh_runner", level="INFO") as logs:
            self.assertEqual(host.service.step(), 1)
        self.assertTrue(self.probe.exists())
        self.assertEqual((queued["state"], queued["events"][-1]["code"]), ("failed", "harness_error"))
        self.assertNotIn("fixture secret", str(queued["events"]) + str(logs.output))

    def test_native_terminal_events_survive_a_cli_stuck_on_exit(self):
        from mesh_runner.host_admission import HostAdmission

        marker = self.state / "natural-exit"
        for status, close_stdout, state, terminal in [
            ("SUCCESS", False, "done", {"type": "final", "stop_reason": "end_turn"}),
            ("ERROR", True, "failed", {"type": "error", "code": "harness_error"}),
        ]:
            with self.subTest(status=status, close_stdout=close_stdout):
                tail = ("os.close(1)\n" if close_stdout else "")
                tail += f"import time\ntime.sleep(3)\nPath({str(marker)!r}).touch()"
                host, _ = self.host(status=status, after_result=tail)
                queued = self.mesh.queue_turn(thread=status)
                self.assertEqual(host.service.step(), 1)
                reached_exit = marker.exists()
                marker.unlink(missing_ok=True)
                self.assertEqual(queued["state"], state)
                self.assertEqual(terminal, {key: queued["events"][-1][key] for key in terminal})
                self.assertEqual(HostAdmission(self.state / "interactive", 1, host.tmux).held(), 0)
                self.assertFalse(reached_exit, "the native turn waited for the CLI's natural exit")

    def test_native_cli_exit_retires_its_child_without_the_stream_pipe(self):
        import os
        import signal

        from mesh_runner.host_admission import HostAdmission, Lease
        from mesh_runner.platform_boundary import SZOMB, darwin_proc_group_states, linux_proc_state

        pid_file = self.state / "native-child-pid"
        host, _ = self.host(after_result=f"""
import subprocess
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
Path({str(pid_file)!r}).write_text(str(child.pid))
""")

        def child_alive(pid):
            if sys.platform == "darwin":
                return any(state != SZOMB for _, state in darwin_proc_group_states(1, pid) or [])
            state = linux_proc_state(str(pid))
            return state is not None and state[0] != "Z"

        def kill_child():
            if pid_file.exists():
                pid = int(pid_file.read_text())
                if child_alive(pid):
                    os.kill(pid, signal.SIGKILL)

        released_with_live_child = []
        release = Lease.release

        def observe_release(lease):
            if pid_file.exists():
                released_with_live_child.append(child_alive(int(pid_file.read_text())))
            release(lease)

        self.addCleanup(kill_child)
        queued = self.mesh.queue_turn()
        with patch.object(Lease, "release", observe_release):
            self.assertEqual(host.service.step(), 1)
        self.assertEqual(queued["state"], "done")
        self.assertEqual(queued["events"][-1]["stop_reason"], "end_turn")
        self.assertEqual(HostAdmission(self.state / "interactive", 1, host.tmux).held(), 0)
        self.assertEqual(released_with_live_child, [False])

    def test_delete_removes_every_native_transcript_across_routed_homes(self):
        conversations = (CID, "9832de60-e50d-4589-b2be-71c0654337d2", "6a369ee1-e6cc-41df-a0fb-38c534441602")
        thread = "thread-1"
        transcripts = []
        for index, conversation in enumerate(conversations):
            self.home = self.state / f"home-{index}"
            host, _ = self.host(conversation=conversation)
            transcript = self.home / ".gemini" / "antigravity-cli" / "conversations" / f"{conversation}.db"
            transcript.parent.mkdir(parents=True)
            for suffix in ("", "-shm", "-wal"):
                artifact = transcript.with_name(transcript.name + suffix)
                artifact.touch()
                transcripts.append(artifact)
            queued = self.mesh.queue_turn(thread=thread)
            self.assertEqual(host.service.step(), 1)
            self.assertEqual(queued["events"][0]["session_id"], conversation)
            self.assertNotIn("--conversation", json.loads(self.probe.read_text())["argv"])
            if index == 0:
                # Exercise the on-disk format left by the previously installed Runner.
                directory = chat_dir(self.state, thread) / "native"
                write_meta(directory, window_key(thread), {"harness": "agy", "session_id": CID,
                                                          "transcript": str(transcript)})
        self.mesh.commands["delete"] = {"command_id": "delete", "kind": "delete_transcript",
                                        "agent_id": "agent-1", "thread_id": thread}
        host.service.step()
        self.assertEqual(self.mesh.acks["delete"]["result"], "done")
        self.assertEqual([path.name for path in transcripts if path.exists()], [])

    def test_native_chat_admits_only_the_pinned_pre_tool_guard(self):
        host, lane = self.host()
        hooks = self.home / ".gemini/config/hooks.json"
        hooks.parent.mkdir(parents=True)
        guard = {"guard": {"enabled": True, "PreToolUse": [{"matcher": "*", "hooks": [
            {"type": "command", "command": "/guard", "timeout": 30}]}]}}
        hooks.write_text(json.dumps(guard))
        lane.cfg.chat_agy_guard_sha256 = hashlib.sha256(hooks.read_bytes()).hexdigest()
        lane.adapter.admission_commands = [[sys.executable, "-c",
            "import pathlib, sys; assert (pathlib.Path(sys.argv[1]) / 'config/hooks.json').is_file()",
            "{gemini_dir}"]]
        queued = self.mesh.queue_turn()
        self.assertEqual(host.service.step(), 1)
        self.assertEqual((queued["state"], queued["text"]), ("done", "OK\n"))
        self.assertEqual(queued["events"][0]["harness"], "agy")
        self.probe.unlink()

        def refused(code="chat_isolation_unsupported"):
            queued = self.mesh.queue_turn()
            self.assertEqual(host.service.step(), 1)
            self.assertEqual(queued["events"][-1]["code"], code)
            self.assertFalse(self.probe.exists())

        lane.adapter.admission_commands = [[sys.executable, "-c", "raise SystemExit(1)"]]
        refused("agy_admission_refused")
        lane.adapter.admission_commands = [[sys.executable, "-c", "pass"]]
        mcp = hooks.with_name("mcp_config.json")
        mcp.write_text(json.dumps({"mcpServers": {"shared": {"command": "/server"}}}))
        refused()
        mcp.unlink()
        hooks.write_text(json.dumps(guard, indent=2))
        refused()
        hooks.write_text(json.dumps({**guard, "extra": guard["guard"]}))
        lane.cfg.chat_agy_guard_sha256 = hashlib.sha256(hooks.read_bytes()).hexdigest()
        refused()
        hooks.unlink()
        refused()
        target = self.state / "guard.json"
        target.write_text(json.dumps(guard))
        lane.cfg.chat_agy_guard_sha256 = hashlib.sha256(target.read_bytes()).hexdigest()
        hooks.symlink_to(target)
        refused()

    def test_native_chat_refuses_global_local_memory_before_launch(self):
        host, _ = self.host()
        for path in ("GEMINI.md", "config/AGENTS.md", "config/rules/learned.md", "config/rules.json",
                     "config/hooks.json", "config/plugins.json", "config/plugins/ruleset/plugin.json"):
            with self.subTest(path=path):
                rule = self.home / ".gemini" / path
                rule.parent.mkdir(parents=True, exist_ok=True)
                rule.write_text("shared local memory")
                queued = self.mesh.queue_turn()
                try:
                    self.assertEqual(host.service.step(), 1)
                    self.assertEqual(queued["events"][-1].get("code"), "chat_isolation_unsupported")
                    self.assertFalse(self.probe.exists())
                finally:
                    rule.unlink()

    def test_native_lane_chat_keeps_read_only_rules_and_resumes_its_session(self):
        host, _ = self.host(workspace="lane")
        queued = self.mesh.queue_turn()
        self.assertEqual(host.service.step(), 1)
        first = json.loads(self.probe.read_text())
        self.assertNotIn("--conversation", first["argv"])
        transcript = self.home / ".gemini" / "antigravity-cli" / "conversations" / f"{CID}.db"
        transcript.parent.mkdir(parents=True)
        transcript.touch()
        settings = json.loads(first["argv"][first["argv"].index("--settings") + 1])
        for rule in ("write_file(*)", "command(*)"):
            self.assertIn(rule, settings["permissions"]["deny"])

        follow_up = self.mesh.queue_turn(thread=queued["thread_id"])
        self.assertEqual(host.service.step(), 1)
        self.assertEqual(follow_up["state"], "done")
        argv = json.loads(self.probe.read_text())["argv"]
        self.assertEqual(argv[argv.index("--conversation") + 1], CID)

    def test_write_profile_refuses_without_start_and_returns_the_slot(self):
        host, lane = self.host(workspace="write")
        lane.agent.repos = [SimpleNamespace(name="r")]
        lane.pool = FakePool(self.state)
        queued = self.mesh.queue_turn()
        self.assertEqual(host.service.step(), 1)
        self.assertEqual(queued["events"][-1]["code"], "chat_workspace_unconfinable")
        self.assertEqual(lane.pool.held, {})
        self.assertFalse(self.probe.exists())

    def test_unsafe_lane_args_refuse_before_native_launch(self):
        host, _ = self.host(args=("--dangerously-skip-permissions",))
        queued = self.mesh.queue_turn()
        self.assertEqual(host.service.step(), 1)
        self.assertEqual(queued["events"][-1]["code"], "chat_isolation_unsupported")
        self.assertFalse(self.probe.exists())

    def test_refused_token_issue_prevents_launch_even_with_a_stale_file(self):
        class NoToken(FakeChatMesh):
            def _session_token(self, req, turn, body):
                return self._err(req, 403, "chat_token_denied")

        self.mesh = NoToken()
        self.client = ChatClient("https://mesh.test", "secret", opener=self.mesh)
        host, _ = self.host()
        queued = self.mesh.queue_turn()
        token = chat_dir(self.state, queued["thread_id"]) / "session-token"
        token.parent.mkdir(parents=True)
        token.write_text("stale-token")
        self.assertEqual(host.service.step(), 1)
        self.assertEqual(queued["events"][-1]["code"], "chat_token_unavailable")
        self.assertFalse(token.exists())
        self.assertFalse(self.probe.exists())


class Confinement(unittest.TestCase):
    def test_codex_runs_in_its_sandbox_and_claude_is_unconfinable(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        from mesh_runner.adapters.codex import CodexAdapter
        from mesh_runner.interactive import wrap
        codex = wrap(CodexAdapter(profile="p"), "a", "interactive", Path(tempfile.mkdtemp()), "tmux", 4)
        tail = codex.with_slot_confined(codex.start_argv("s", Path("/slot"), []))
        tail = tail[tail.index("--") + 1:]
        self.assertEqual(tail[tail.index("--sandbox") + 1], "workspace-write")
        extra = wrap(CodexAdapter(profile="p", extra_args=["--add-dir", "/profile", "--add-dir=/other"]), "a",
                     "interactive", Path(tempfile.mkdtemp()), "tmux", 4)
        tail = extra.with_slot_confined(extra.start_argv("s", Path("/slot"), [Path("/more")]))
        tail = tail[tail.index("--") + 1:]
        self.assertNotIn("--add-dir", tail)                         # no other writable root survives
        self.assertNotIn("--add-dir=/other", tail)
        self.assertNotIn("/profile", tail)
        self.assertIn("sandbox_workspace_write.writable_roots=[]", tail)
        claude = wrap(ClaudeAdapter(), "a", "interactive", Path(tempfile.mkdtemp()), "tmux", 4)
        with self.assertRaises(NotImplementedError):
            claude.with_slot_confined(claude.start_argv("s", Path("/slot"), []))


class FakePool:
    def __init__(self, state, full=False):
        self.path, self.full, self.leases, self.held, self.released = state / "slot-1", full, [], {}, []

    def leased_path(self, attempt):
        return self.held.get(attempt)

    def lease(self, attempt, repo):
        from mesh_runner.workspace import WorkspaceError
        if self.full:
            raise WorkspaceError("no free worktree for r (max 1)")
        self.leases.append((attempt, repo))
        self.held[attempt] = self.path
        return self.path

    def release(self, attempt):
        self.released.append(attempt)
        self.held.pop(attempt, None)
        return []


class LostTranscript(unittest.TestCase):
    """A chat whose transcript was removed from the machine continues in a new session fed from Mesh."""

    def setUp(self):
        self.state = Path(tempfile.mkdtemp())
        self.home = Path(tempfile.mkdtemp())
        self.mesh = FakeChatMesh()
        self.mesh.history["th-1"] = [{"role": "user", "body": "the code word is heron-417"},
                                     {"role": "assistant", "body": "Noted: heron-417."}]
        self.client = ChatClient("https://mesh.test", "secret", opener=self.mesh)
        self.turn = {"turn_id": "t", "thread_id": "th-1", "message": {"body": "what is the code word?"},
                     "settings": {}}

    def plan(self, base, sid):
        from mesh_runner.interactive import wrap
        ad = wrap(base, "a", "interactive", self.state, "tmux", 4)
        write_meta(ad.dir, window_key("th-1"), {"session_id": sid, "harness": base.name})
        ar = runner(self.state, ad)
        ar._routed_harness = base.name
        ar._read_chat_env = ar._fresh_env = lambda: {"HOME": str(self.home)}
        return make_plan(ar, self.client, "read")(self.turn)

    def history_calls(self):
        return [r for r in self.mesh.requests if r == ("GET", "/threads/th-1/history")]

    def test_claude_without_transcript_starts_anew_with_the_history(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        sid = session_id_for("th-1")
        with self.assertLogs("mesh_runner", "INFO") as logs:
            argv, _, _, prompt, _ = self.plan(ClaudeAdapter(), sid)
        tail = argv[argv.index("--") + 1:]
        self.assertNotIn("--resume", tail)
        self.assertNotIn(sid, tail)                          # a new id: the old one may still have side data
        self.assertIn("--session-id", tail)
        self.assertEqual(len(self.history_calls()), 1)
        self.assertIn("heron-417", prompt)
        self.assertLess(prompt.index("heron-417"), prompt.index("what is the code word?"))
        text = "\n".join(logs.output)
        self.assertIn("has no transcript on this machine", text)
        self.assertIn("history (limit=20, before=-) gave 2 messages", text)

    def test_a_failed_history_call_logs_one_line_without_the_server_text(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        self.mesh.history.clear()
        self.mesh.fail_next.append((500, "boom\nFORGED entry"))
        with self.assertLogs("mesh_runner", "WARNING") as logs:
            _, _, _, prompt, _ = self.plan(ClaudeAdapter(), session_id_for("th-1"))
        line = next(o for o in logs.output if "history" in o)
        self.assertNotIn("\n", line)
        self.assertIn("failed: 500 'boom\\nFORGED entry'", line)
        self.assertEqual(prompt.split("\n\n")[-1], "what is the code word?")

    def test_claude_with_transcript_resumes_without_history(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        sid = session_id_for("th-1")
        proj = self.home / ".claude" / "projects" / "-p"
        proj.mkdir(parents=True)
        (proj / f"{sid}.jsonl").write_text("{}\n")
        argv, _, _, prompt, _ = self.plan(ClaudeAdapter(), sid)
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[tail.index("--resume") + 1], sid)
        self.assertEqual(self.history_calls(), [])
        self.assertNotIn("heron-417", prompt)

    def test_codex_without_rollout_starts_anew_with_the_history(self):
        from mesh_runner.adapters.codex import CodexAdapter
        (self.home / ".codex" / "sessions" / "2026" / "10" / "29").mkdir(parents=True)
        argv, _, _, prompt, _ = self.plan(CodexAdapter(), "0199aaaa-bbbb-7ccc-8ddd-eeeeffff0000")
        tail = argv[argv.index("--") + 1:]
        self.assertNotIn("resume", tail)
        self.assertEqual(len(self.history_calls()), 1)
        self.assertIn("heron-417", prompt)

    def test_codex_with_rollout_resumes(self):
        from mesh_runner.adapters.codex import CodexAdapter
        thread = "0199aaaa-bbbb-7ccc-8ddd-eeeeffff0000"
        day = self.home / ".codex" / "sessions" / "2026" / "10" / "29"
        day.mkdir(parents=True)
        (day / f"rollout-2026-10-29T08-00-00-{thread}.jsonl").write_text("{}\n")
        argv, *_ = self.plan(CodexAdapter(), thread)
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[tail.index("resume") + 1], thread)
        self.assertEqual(self.history_calls(), [])


HTTP_PROFILE = """
[mcp_servers.evc-mesh]
url = "http://127.0.0.1:18081/mcp"
bearer_token_env_var = "MESH_AGENT_KEY"
env_http_headers = { "X-Example" = "EXAMPLE" }
startup_timeout_sec = 30
disabled_tools = ["delete_task"]
[mcp_servers.evc-mesh.tools.move_task]
approval_mode = "approve"
"""


class ChatMcp(unittest.TestCase):
    """The chat session's Mesh MCP runs with the thread's token, never the agent key (real adapters)."""

    def setUp(self):
        self.state = Path(tempfile.mkdtemp())
        self.home = self.state / "codex"
        self.home.mkdir()
        self.client = ChatClient("https://mesh.test", "secret", opener=FakeChatMesh())
        self.turn = {"turn_id": "t", "thread_id": "th-1", "message": {"body": "hi"}, "settings": {}}
        from mesh_runner.chat_machine import chat_dir
        self.token = str(chat_dir(self.state, "th-1") / "session-token")

    def plan(self, base, command=("/opt/evc-mesh-mcp", "--transport", "stdio")):
        from mesh_runner.interactive import wrap
        ad = wrap(base, "a", "interactive", self.state, "tmux", 4)
        ar = runner(self.state, ad)
        ar._routed_harness = base.name
        ar._read_chat_env = lambda: {"HOME": "/h", "CODEX_HOME": str(self.home), "MESH_AGENT_KEY": "agent-secret"}
        ar._route_env = lambda raw: (dict(raw), base.name, None)
        ar.cfg = SimpleNamespace(state_dir=self.state, mesh_url="https://mesh.test",
                                 chat_mcp_command=tuple(command), chat_mcp_url="")
        return make_plan(ar, self.client, "read")(self.turn)

    def test_claude_gets_only_the_chat_token_server(self):
        import json
        from mesh_runner.adapters.claude import ClaudeAdapter
        argv, _, env, *_ = self.plan(ClaudeAdapter())
        tail = argv[argv.index("--") + 1:]
        self.assertIn("--strict-mcp-config", tail)
        server = json.loads(tail[tail.index("--mcp-config") + 1])["mcpServers"]["evc-mesh"]
        self.assertEqual((server["command"], server["args"]), ("/opt/evc-mesh-mcp", ["--transport", "stdio"]))
        self.assertEqual(server["env"], {"MESH_API_URL": "https://mesh.test", "MESH_CHAT_TOKEN_FILE": self.token})
        self.assertEqual(env["MESH_CHAT_TOKEN_FILE"], self.token)
        self.assertNotIn("MESH_AGENT_KEY", env)
        self.assertNotIn("agent-secret", " ".join(argv))
        self.assertIn("--disallowedTools", tail)            # read-only still applies

    def chat_args(self):
        from mesh_runner.adapters.codex import CodexAdapter
        argv, _, env, *_ = self.plan(CodexAdapter(profile="p"), command=("mesh-mcp", "--transport", "stdio"))
        self.assertNotIn("MESH_AGENT_KEY", env)
        return argv[argv.index("--") + 1:]

    def test_http_chat_has_only_scoped_stdio_and_retains_tool_policy(self):
        (self.home / "config.toml").write_text(HTTP_PROFILE)
        (self.home / "p.config.toml").write_text('[mcp_servers.evc-mesh.tools.move_task]\noutput_token_limit = 512\n')
        argv = self.chat_args()
        overrides = {}
        for i, arg in enumerate(argv):
            if arg == "-c":
                for name, spec in tomllib.loads(argv[i + 1]).get("mcp_servers", {}).items():
                    overrides.setdefault(name, {}).update(spec)
        self.assertEqual(overrides["evc-mesh"], {"enabled": False})
        scoped = overrides["evc-mesh-chat"]
        self.assertEqual(scoped["command"], "mesh-mcp")
        self.assertEqual(scoped["args"], ["--transport", "stdio"])
        self.assertEqual(scoped["env"], {"MESH_API_URL": "https://mesh.test", "MESH_CHAT_TOKEN_FILE": self.token})
        self.assertEqual(scoped["tools"]["move_task"], {"approval_mode": "approve", "output_token_limit": 512})
        self.assertEqual(scoped["disabled_tools"], ["delete_task"])
        self.assertEqual(scoped["startup_timeout_sec"], 30)
        self.assertFalse({"url", "bearer_token_env_var", "env_http_headers", "env_vars"} & scoped.keys())
        self.assertNotIn("MESH_AGENT_KEY", " ".join(argv))
        self.assertIn("evc-mesh-chat", next(x for x in argv if x.startswith("developer_instructions=")))

    def test_scoped_name_collision_refuses_before_launch(self):
        (self.home / "p.config.toml").write_text(HTTP_PROFILE + '[mcp_servers.evc-mesh-chat]\ncommand = "other"\n')
        with self.assertRaises(ChatRefused) as cm:
            self.chat_args()
        self.assertEqual(cm.exception.code, "chat_mcp_unavailable")

    @unittest.skipUnless(shutil.which("codex"), "requires the Codex CLI")
    def test_codex_parses_both_transports(self):
        def server(argv, name):
            # Only parse local config. No account, subprocess credentials or MCP connection.
            args = [argv[0], "--profile", "p"]
            for i, arg in enumerate(argv):
                if arg == "-c":
                    args.extend(argv[i:i + 2])
            result = subprocess.run([*args, "mcp", "get", name, "--json"], cwd=self.home, timeout=10,
                                    env={"HOME": str(self.home), "CODEX_HOME": str(self.home), "PATH": os.environ["PATH"]},
                                    text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        (self.home / "p.config.toml").write_text(HTTP_PROFILE)
        argv = self.chat_args()
        self.assertFalse(server(argv, "evc-mesh")["enabled"])
        scoped = server(argv, "evc-mesh-chat")
        self.assertTrue(scoped["enabled"])
        self.assertEqual(scoped["transport"]["type"], "stdio")
        self.assertEqual(scoped["transport"]["env"]["MESH_CHAT_TOKEN_FILE"], self.token)
        self.assertEqual(scoped["disabled_tools"], ["delete_task"])
        (self.home / "p.config.toml").write_text('[mcp_servers.evc-mesh]\ncommand="mesh-mcp-agent"\nargs=["builder"]\n')
        stdio = server(self.chat_args(), "evc-mesh")
        self.assertTrue(stdio["enabled"])
        self.assertEqual(stdio["transport"]["command"], "mesh-mcp")
        self.assertEqual(stdio["transport"]["args"], ["--transport", "stdio"])

    def test_codex_overrides_the_evc_mesh_entry(self):
        from mesh_runner.adapters.codex import CodexAdapter
        argv, _, env, *_ = self.plan(CodexAdapter(profile="p"))
        tail = argv[argv.index("--") + 1:]
        server = {}
        for i, a in enumerate(tail):
            if a == "-c":
                server.update(tomllib.loads(tail[i + 1]).get("mcp_servers", {}).get("evc-mesh", {}))
        self.assertEqual((server["command"], server["args"]), ("/opt/evc-mesh-mcp", ["--transport", "stdio"]))
        self.assertEqual(server["env"], {"MESH_API_URL": "https://mesh.test", "MESH_CHAT_TOKEN_FILE": self.token})
        self.assertNotIn("MESH_AGENT_KEY", env)
        self.assertNotIn("agent-secret", " ".join(argv))
        self.assertLess(tail.index("-c"), tail.index("--sandbox"))

    def test_claude_chat_has_no_local_memory_and_codex_env_is_unchanged(self):
        # with auto-memory on, "remember this" went to a memory file (denied read-only) and never to Mesh
        from mesh_runner.adapters.claude import ClaudeAdapter
        from mesh_runner.adapters.codex import CodexAdapter
        _, _, env, *_ = self.plan(ClaudeAdapter())
        self.assertEqual(env.get("CLAUDE_CODE_DISABLE_AUTO_MEMORY"), "1")
        _, _, env, *_ = self.plan(ClaudeAdapter(), command=())
        self.assertEqual(env.get("CLAUDE_CODE_DISABLE_AUTO_MEMORY"), "1")
        _, _, env, *_ = self.plan(CodexAdapter(profile="p"))
        self.assertNotIn("CLAUDE_CODE_DISABLE_AUTO_MEMORY", env)

    def test_memory_note_names_the_remember_tool_for_claude_and_codex(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        from mesh_runner.adapters.codex import CodexAdapter
        from mesh_runner.chat_host import MEMORY_NOTE
        self.assertIn("remember", MEMORY_NOTE)
        self.assertIn("evc-mesh", MEMORY_NOTE)
        argv, *_ = self.plan(ClaudeAdapter())
        tail = argv[argv.index("--") + 1:]
        self.assertEqual(tail[tail.index("--append-system-prompt") + 1], MEMORY_NOTE)
        argv, *_ = self.plan(CodexAdapter(profile="p"))
        tail = argv[argv.index("--") + 1:]
        notes = [tomllib.loads(tail[i + 1]).get("developer_instructions") for i, a in enumerate(tail)
                 if a == "-c" and tail[i + 1].startswith("developer_instructions=")]
        self.assertEqual(notes, [MEMORY_NOTE])
        argv, *_ = self.plan(ClaudeAdapter(), command=())     # no server injected: nothing to point at
        self.assertNotIn("--append-system-prompt", argv)

    def test_unconfigured_leaves_the_command_line_alone(self):
        from mesh_runner.adapters.claude import ClaudeAdapter
        argv, *_ = self.plan(ClaudeAdapter(), command=())
        self.assertNotIn("--mcp-config", argv)


class Cfg(unittest.TestCase):
    def load(self, extra):
        d = Path(tempfile.mkdtemp())
        p = d / "runner.toml"
        (d / "cred").write_text("c-secret")
        (d / "cred").chmod(0o600)
        p.write_text(f'[runner]\nmesh_url = "http://mesh"\n{extra.replace("CRED", str(d / "cred"))}\n')
        return config.load(p)

    def test_off_by_default_and_parsed_when_on(self):
        self.assertFalse(self.load("").chat_enabled)
        c = self.load('[chat]\nenabled = true\nagents = ["a"]\ncredential_file = "CRED"\nmax_chat_sessions = 2\n')
        self.assertEqual((c.chat_enabled, c.chat_agents, c.chat_max_per_agent), (True, ("a",), 2))
        self.assertNotIn("c-secret", repr(c))

    def test_mcp_command_parsed(self):
        c = self.load('[chat]\nmcp_command = ["/b/mesh-mcp", "--transport", "stdio"]\nmcp_url = "https://m"\n')
        self.assertEqual((c.chat_mcp_command, c.chat_mcp_url), (("/b/mesh-mcp", "--transport", "stdio"), "https://m"))
        self.assertEqual(self.load("").chat_mcp_command, ())
        with self.assertRaises(config.ConfigError):
            self.load('[chat]\nmcp_command = "/b/mesh-mcp"\n')

    def test_agy_guard_pin_is_explicit_and_validated(self):
        self.assertEqual(self.load("").chat_agy_guard_sha256, "")
        digest = "a" * 64
        self.assertEqual(self.load(f'[chat]\nagy_guard_sha256 = "{digest}"').chat_agy_guard_sha256, digest)
        for value in ('""', '"bad"', 'true'):
            with self.assertRaises(config.ConfigError):
                self.load(f'[chat]\nagy_guard_sha256 = {value}')

    def test_write_workspace_parsed_and_unknown_rejected(self):
        self.assertEqual(self.load('[chat]\nchat_workspace = "write"\n').chat_workspace, "write")
        self.assertEqual(self.load('[chat]\nchat_workspace = "lane"\n').chat_workspace, "lane")
        with self.assertRaises(config.ConfigError):
            self.load('[chat]\nchat_workspace = "rw"\n')


if __name__ == "__main__":
    unittest.main()


class FakeTmux:
    def __init__(self, windows):
        self.windows, self.killed = windows, []

    def all_windows(self):
        return list(self.windows)

    def windows_strict(self):
        return [w for w in self.windows if w not in self.killed]

    def kill_window(self, session, window):
        self.killed.append((session, window))


class HostWindows(unittest.TestCase):
    """The tmux server is shared with the other runners of the host: only this runner's windows count."""

    def host(self, windows):
        h = ChatHost.__new__(ChatHost)
        h.runners = {"e2e-chat-claude": None}
        h.tmux = FakeTmux(windows)
        return h

    def test_other_runners_card_windows_do_not_fill_the_host_cap(self):
        h = self.host([("mr-Deployer", "card-1"), ("mr-Director", "card-2"), ("mr-Director", "chat-x"),
                       ("mr-e2e-chat-claude", "card-3"), ("mr-e2e-chat-claude", "chat-y")])
        self.assertEqual(h._card_sessions(), 1)

    def test_orphan_sweep_leaves_other_runners_chats_alone(self):
        h = self.host([("mr-Director", "chat-x"), ("mr-e2e-chat-claude", "chat-y")])
        h._stop_orphans()
        self.assertEqual(h.tmux.killed, [("mr-e2e-chat-claude", "chat-y")])

    def test_loop_does_not_sweep(self):
        # the sweep covers every agent of the runner: it runs once before the loops, a loop that swept
        # would kill a chat another loop had just started
        import threading
        from types import SimpleNamespace as NS
        h = self.host([("mr-e2e-chat-claude", "chat-y")])
        h.service = NS(recover=lambda: None, step=lambda t: None, reap_idle=lambda: None,
                       free_slots=lambda: 1, hold_until=0)
        stop = threading.Event()
        stop.set()
        h.loop(stop)
        self.assertEqual(h.tmux.killed, [])


class SlotReturn(unittest.TestCase):
    def host(self, mode, windows=()):
        from types import SimpleNamespace as NS
        pool = FakePool(Path(tempfile.mkdtemp()))
        ar = NS(pool=pool, agent=NS(name="A"))
        host = ChatHost(NS(cfg=NS(tmux_binary="tmux", state_dir=Path(tempfile.mkdtemp())), agents=[ar]),
                        object(), {"id-a": "A"}, 1, 6, 10, mode)
        class Tmux:
            def __init__(self, live):
                self.live, self.killed = list(live), []

            def windows(self, session):                     # stop_window's per-session view
                return {w: True for s, w in self.live if s == session}

            def windows_strict(self):
                return [x for x in self.live if x not in self.killed]

            def kill_window(self, session, window):
                self.killed.append((session, window))
        host.tmux = Tmux(windows)
        return host, pool

    def test_stop_returns_the_chat_slot_only_in_write_mode(self):
        for mode, expect in (("write", [window_key("th-1")]), ("read", [])):
            host, pool = self.host(mode)
            host._stop("id-a", "th-1")
            self.assertEqual(pool.released, expect)

    def test_slot_is_kept_while_the_window_is_not_confirmed_stopped(self):
        host, pool = self.host("write", [("mr-A", window_key("th-1"))])
        host.tmux.kill_window = lambda s, w: None           # the kill did not take
        host._stop("id-a", "th-1")
        self.assertEqual(pool.released, [])
        host, pool = self.host("write")
        host.tmux.windows_strict = lambda: None             # tmux failed: nothing is confirmed
        host._stop("id-a", "th-1")
        self.assertEqual(pool.released, [])


class OrphanSlots(unittest.TestCase):
    def test_restart_sweep_returns_chat_leases_but_not_card_leases(self):
        from types import SimpleNamespace as NS
        released = []
        pool = NS(rows=lambda: [{"state": "leased", "attempt": "chat-abc"}, {"state": "leased", "attempt": "card-1"},
                                {"state": "held", "attempt": "chat-old"}],
                  release=lambda a: released.append(a) or [])
        ar = NS(pool=pool, agent=NS(name="A"))
        host = ChatHost(NS(cfg=NS(tmux_binary="tmux", state_dir=Path(tempfile.mkdtemp())), agents=[ar]),
                        object(), {"id-a": "A"}, 1, 6, 10, "write")
        host.tmux = FakeTmux([])
        host._stop_orphans()
        self.assertEqual(released, ["chat-abc"])


class OrphanSweepFailure(unittest.TestCase):
    def test_leases_stay_when_the_window_sweep_failed(self):
        from types import SimpleNamespace as NS
        released = []
        pool = NS(rows=lambda: [{"state": "leased", "attempt": "chat-abc"}], release=lambda a: released.append(a) or [])
        ar = NS(pool=pool, agent=NS(name="A"))
        host = ChatHost(NS(cfg=NS(tmux_binary="tmux", state_dir=Path(tempfile.mkdtemp())), agents=[ar]),
                        object(), {"id-a": "A"}, 1, 6, 10, "write")
        host.tmux = FakeTmux([])
        host.tmux.windows_strict = lambda: (_ for _ in ()).throw(OSError("tmux gone"))
        host._stop_orphans()
        self.assertEqual(released, [])                  # a live window may still use the slot

    def test_leases_stay_when_a_chat_window_survives_the_kill(self):
        from types import SimpleNamespace as NS
        released = []
        pool = NS(rows=lambda: [{"state": "leased", "attempt": "chat-abc"}], release=lambda a: released.append(a) or [])
        host = ChatHost(NS(cfg=NS(tmux_binary="tmux", state_dir=Path(tempfile.mkdtemp())),
                           agents=[NS(pool=pool, agent=NS(name="A"))]), object(), {"id-a": "A"}, 1, 6, 10, "write")
        host.tmux = FakeTmux([("mr-A", "chat-abc")])
        host.tmux.kill_window = lambda s, w: None       # the kill did not take
        host._stop_orphans()
        self.assertEqual(released, [])

    def test_leases_stay_when_the_window_list_is_unreadable(self):
        from types import SimpleNamespace as NS
        released = []
        pool = NS(rows=lambda: [{"state": "leased", "attempt": "chat-abc"}], release=lambda a: released.append(a) or [])
        host = ChatHost(NS(cfg=NS(tmux_binary="tmux", state_dir=Path(tempfile.mkdtemp())),
                           agents=[NS(pool=pool, agent=NS(name="A"))]), object(), {"id-a": "A"}, 1, 6, 10, "write")
        host.tmux = FakeTmux([])
        host.tmux.windows_strict = lambda: None         # tmux failed: an empty list would mean nothing
        host._stop_orphans()
        self.assertEqual(released, [])


class SharedPool(unittest.TestCase):
    """Mesh authorises a claim per agent key, so each agent has a host of its own; the host cap stays one."""

    def runner(self):
        from types import SimpleNamespace as NS
        cfg = NS(tmux_binary="tmux", state_dir=None)
        return NS(cfg=cfg, agents=[])

    def test_hosts_of_two_agents_share_one_pool_but_claim_only_their_own_agent(self):
        a = ChatHost(self.runner(), object(), {"id-a": "A"}, 1, 6, 10)
        b = ChatHost(self.runner(), object(), {"id-b": "B"}, 1, 6, 10, pool=a.pool)
        self.assertIs(a.pool, b.pool)
        self.assertEqual(a.service.agents, ["id-a"])
        self.assertEqual(b.service.agents, ["id-b"])

    def test_claim_key_is_the_agents_own_and_the_credential_only_as_fallback(self):
        from types import SimpleNamespace as NS
        from mesh_runner.chat_host import claim_key
        self.assertEqual(claim_key(NS(agent=NS(key="own")), "shared"), "own")
        self.assertEqual(claim_key(NS(agent=NS(key="")), "shared"), "shared")
