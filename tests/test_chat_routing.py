"""The standing chat routes by its own command's harness and never writes the card routing."""
import sys
import time
import unittest
from unittest import mock

from fakes import FakeMesh, FakeProfileAdapter
from test_runner import Bench

ROUTE = [sys.executable, "-c", "print('MESH_RUNNER_HARNESS=codex'); print('MESH_RUNNER_PROFILE=steward'); "
                              "print('CODEX_HOME=/acct/steward')"]


class ChatRouting(Bench):
    def chat_runner(self, command, base="claude", route=ROUTE, commands=None):
        self.agent.harness = base
        self.agent.chat = {"session": "lane-chat", "command": command}
        if commands:
            self.agent.chat["commands"] = commands
        self.agent.env_command = route
        r = self.runner(FakeMesh([]))
        r.alt_adapters = {"codex": FakeProfileAdapter(r.adapter.script, "codex-base")}
        r.chat.state = mock.Mock(return_value="gone")
        r.chat.start = mock.Mock(return_value=True)
        r._chat_due = 0
        return r

    def test_codex_chat_on_a_claude_base_lane_is_created_with_its_routed_env(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r.keep_chat()
        r.chat.start.assert_called_once()
        env, digest = r.chat.start.call_args.args[:2]
        self.assertEqual(env["CODEX_HOME"], "/acct/steward")
        self.assertNotIn("MESH_RUNNER_HARNESS", env)
        self.assertNotIn("MESH_RUNNER_PROFILE", env)
        self.assertTrue(digest)
        self.assertEqual(r._chat_hold, "")

    def test_chat_routing_leaves_the_card_routing_alone(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r._routed_harness, r.pool.env = "claude", {"POOL": "1"}
        agent_env, adapter = dict(self.agent.env), r.adapter_for("codex")
        r.keep_chat()
        self.assertEqual((r._routed_harness, r.pool.env, self.agent.env), ("claude", {"POOL": "1"}, agent_env))
        self.assertEqual(adapter.profile, "codex-base")
        self.assertIsNot(r.env, None)

    def test_a_command_of_another_harness_never_runs_with_a_foreign_env(self):
        r = self.chat_runner(["claude", "--model", "opus"])          # routed to codex, command is claude
        r.keep_chat()
        r.chat.start.assert_not_called()
        self.assertIn("restart pending", r._chat_hold)
        r2 = self.chat_runner(["codex"], route=[sys.executable, "-c", "print('X=1')"])   # routed home: claude
        r2.keep_chat()
        r2.chat.start.assert_not_called()

    def test_a_live_session_is_not_restarted_while_busy(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r.chat.state = mock.Mock(return_value="ours")
        r.chat.option = mock.Mock(return_value="stale-digest")
        r.chat.idle = mock.Mock(return_value=False)
        r.chat.stop = mock.Mock()
        r.keep_chat()
        r.chat.stop.assert_not_called()
        r.chat.start.assert_not_called()
        self.assertIn("restart pending", r._chat_hold)

    def test_baseline_claude_chat_on_a_claude_lane_starts(self):
        r = self.chat_runner(["claude"], route=[sys.executable, "-c", "print('CLAUDE_CONFIG_DIR=/acct/a')"])
        r.keep_chat()
        r.chat.start.assert_called_once()
        self.assertEqual(r.chat.start.call_args.args[0]["CLAUDE_CONFIG_DIR"], "/acct/a")

    def test_baseline_codex_lane_without_a_command_binary_name_uses_the_base_harness(self):
        r = self.chat_runner(["/opt/bin/steward-chat"], base="codex")
        r.alt_adapters = {}
        r.keep_chat()
        r.chat.start.assert_called_once()

    # a gone chat routed to another harness used to be held silently for hours
    def test_a_gone_chat_routed_to_another_harness_starts_with_that_harness_command(self):
        r = self.chat_runner(["claude", "--model", "opus"], commands={"codex": ["codex", "--profile", "steward"]})
        r.keep_chat()
        r.chat.start.assert_called_once()
        env, digest, command = r.chat.start.call_args.args
        self.assertEqual(command, ["codex", "--profile", "steward"])
        self.assertEqual(env["CODEX_HOME"], "/acct/steward")
        self.assertEqual(r._chat_hold, "")

    def test_an_alt_harness_session_returns_home_when_the_route_does(self):
        claude_route = [sys.executable, "-c", "print('CLAUDE_CONFIG_DIR=/acct/a')"]
        r = self.chat_runner(["claude"], commands={"codex": ["codex"]})
        r.keep_chat()                                             # routed to codex: started on codex
        alt_digest = r.chat.start.call_args.args[1]
        self.agent.env_command = claude_route
        r2 = self.chat_runner(["claude"], route=claude_route, commands={"codex": ["codex"]})
        r2.keep_chat()                                            # routed home: the home command
        home_digest = r2.chat.start.call_args.args[1]
        self.assertEqual(r2.chat.start.call_args.args[2], ["claude"])
        self.assertNotEqual(alt_digest, home_digest)              # a live alt session is restarted (when idle)

    def test_a_held_chat_is_logged_and_exported(self):
        r = self.chat_runner(["claude", "--model", "opus"])       # routed to codex, no codex command
        with self.assertLogs("mesh_runner", "WARNING") as logs:
            r.keep_chat()
        self.assertTrue(any("held" in m for m in logs.output))
        self.assertGreater(r.status()["chat_hold_since"], 0)

    def live_runner(self, command, commands=None, recorded="home-digest"):
        r = self.chat_runner(command, commands=commands)
        r.chat.state = mock.Mock(return_value="ours")
        r.chat.option = mock.Mock(side_effect=lambda name: {"@mr_digest": recorded, "@mr_started": "0"}.get(name, ""))
        r.chat.stop = mock.Mock()
        return r

    # a live session routed to a harness it has no command for was reported "kept": no hold, no alert
    def test_a_live_chat_routed_to_a_harness_without_a_command_is_held_visibly_and_left_alone(self):
        r = self.live_runner(["claude", "--model", "opus"])         # routed to codex, no codex command
        r.chat.clock = lambda: time.time() - 120
        route_env = r._route_env
        r._route_env = mock.Mock(side_effect=route_env)
        with self.assertLogs("mesh_runner", "WARNING") as logs:
            r.keep_chat()
            r._chat_due = 0
            r.keep_chat()                                            # same episode, next minute
        self.assertEqual(sum("held" in m for m in logs.output), 1)
        self.assertEqual(r._route_env.call_count, 1)                 # a route hold re-reads the route every 5 min
        r.chat.stop.assert_not_called()
        r.chat.start.assert_not_called()
        self.assertIn("no chat command", r._chat_hold)
        st = r.status()
        self.assertGreater(st["chat_hold_since"], 0)
        from mesh_runner.runner import Runner as R
        from mesh_runner.store import Store
        self.cfg.metrics_file = self.root / "runner.prom"
        wrapper = R.__new__(R)
        wrapper.cfg, wrapper.store, wrapper._lock = self.cfg, Store(self.root / "state" / "r.sqlite"), None
        wrapper.agents = [r]
        wrapper.write_status([st])
        line = next(x for x in self.cfg.metrics_file.read_text().splitlines()
                    if x.startswith('mesh_runner_chat_hold_seconds{agent="builder"}'))
        self.assertGreaterEqual(int(line.split()[-1]), 120)

    def test_a_live_home_session_switches_to_the_routed_harness_command_when_idle(self):
        r = self.live_runner(["claude"], commands={"codex": ["codex", "--profile", "steward"]})
        r.chat.idle = mock.Mock(return_value=True)
        r.keep_chat()
        r.chat.stop.assert_called_once()
        r.chat.start.assert_called_once()
        self.assertEqual(r.chat.start.call_args.args[2], ["codex", "--profile", "steward"])
        self.assertEqual((r._chat_hold, r.status()["chat_hold_since"]), ("", 0))

    def test_a_live_chat_whose_route_gains_a_command_leaves_the_hold(self):
        r = self.live_runner(["claude"])
        r.keep_chat()
        self.assertTrue(r.chat.held_since)
        r._chat_commands["codex"] = ["codex"]
        r.chat._compared_at = -1e18                                  # the next route check is due
        r.chat.idle = mock.Mock(return_value=True)
        r._chat_due = 0
        r.keep_chat()
        self.assertEqual(r.chat.start.call_args.args[2], ["codex"])
        self.assertEqual((r.chat.held_since, r._chat_hold), (None, ""))

    # the chat was checked only as the tick's last step, so a session that died in a
    # 12-repository start (up to 14 min) or a 35-minute tick stayed down until the tick ended
    def test_a_gone_chat_is_started_between_the_steps_of_a_long_tick(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r._between(step=True)
        r.chat.start.assert_called_once()

    def test_a_gone_chat_is_started_between_the_repositories_of_one_start(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r._between_repos()
        r.chat.start.assert_called_once()

    def test_the_chat_check_between_steps_keeps_its_once_a_minute_pace(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r._between(step=True)
        r._between()
        r._between_repos()
        r.chat.start.assert_called_once()                        # the next check is a minute away

    def test_a_failing_chat_check_between_steps_does_not_fail_the_start(self):
        r = self.chat_runner(["codex", "--profile", "steward"])
        r.chat.check = mock.Mock(side_effect=ValueError("broken"))
        with self.assertLogs("mesh_runner", "WARNING"):
            r._between_repos()
        self.assertIn("broken", r._chat_error)


# A lane whose cards go to agy/kimi kept its standing chat on a held route ("no chat command for the routed
# harness"): a gone session was never started again. The chat's env read now names the harnesses it can run.
def scripted_route(tmp, body):
    """An env command recording what it was asked, answering by ``body`` (python, ``asked`` is the request)."""
    script = tmp / "route.py"
    script.write_text("import json, os, sys\n"
                      f"open({str(tmp / 'asked.jsonl')!r}, 'a').write(json.dumps({{k: os.environ.get(k) for k in "
                      "('MESH_RUNNER_STANDING_CHAT_HARNESSES', 'MESH_RUNNER_TASK', 'MESH_RUNNER_TASK_HARNESS')}) + '\\n')\n"
                      "asked = os.environ.get('MESH_RUNNER_STANDING_CHAT_HARNESSES', '')\n" + body)
    return [sys.executable, str(script)]


ANSWERS_CLAUDE = ("if 'claude' in asked.split(','):\n"
                  "    print('MESH_RUNNER_HARNESS=claude'); print('CLAUDE_CONFIG_DIR=/acct/steward-max')\n"
                  "else:\n"
                  "    print('MESH_RUNNER_HARNESS=agy'); print('MESH_RUNNER_PROFILE=owner-ultra'); print('AGY_HOME=/acct/agy')\n")
IGNORES = "print('MESH_RUNNER_HARNESS=agy'); print('MESH_RUNNER_PROFILE=owner-ultra'); print('AGY_HOME=/acct/agy')\n"


class StandingChatHarnesses(Bench):
    chat_runner = ChatRouting.chat_runner

    def standing(self, body, commands=None, alts=("codex", "agy")):
        import json
        r = self.chat_runner(CLAUDE_CHAT, route=scripted_route(self.root, body),
                             commands=commands if commands is not None else {"codex": ["codex", "--profile", "steward"]})
        r.alt_adapters = {h: FakeProfileAdapter(r.adapter.script, f"{h}-base") for h in alts}
        r.asked = lambda: [json.loads(x) for x in (self.root / "asked.jsonl").read_text().splitlines()]
        return r

    def test_the_chat_read_asks_for_its_harnesses_home_first_and_no_other_read_does(self):
        r = self.standing(ANSWERS_CLAUDE)
        with mock.patch.dict("os.environ", {"MESH_RUNNER_STANDING_CHAT_HARNESSES": "inherited"}):
            r.keep_chat()
            r._read_env()                                   # card-less
            r._read_env("task-0001", "agy")             # a card on its own harness
        chat, cardless, card = r.asked()
        self.assertEqual(chat["MESH_RUNNER_STANDING_CHAT_HARNESSES"], "claude,codex")   # dict order is codex, claude
        self.assertIsNone(cardless["MESH_RUNNER_STANDING_CHAT_HARNESSES"])
        self.assertIsNone(card["MESH_RUNNER_STANDING_CHAT_HARNESSES"])
        self.assertEqual(card["MESH_RUNNER_TASK_HARNESS"], "agy")
        self.assertIsNone(chat["MESH_RUNNER_TASK"])

    def test_a_command_echoing_the_request_does_not_put_it_in_the_env(self):
        r = self.standing("print('MESH_RUNNER_STANDING_CHAT_HARNESSES=' + asked); print('X=1')\n")
        self.assertNotIn("MESH_RUNNER_STANDING_CHAT_HARNESSES", r._read_env(chat_harnesses=["claude"]))

    def test_a_command_ignoring_the_request_keeps_the_chat_held(self):
        r = self.standing(IGNORES)
        r.keep_chat()                                        # gone: not started
        r.chat.start.assert_not_called()
        self.assertIn("no chat command for the routed harness", r._chat_hold)
        live = self.standing(IGNORES)
        live.chat.state = mock.Mock(return_value="ours")
        live.chat.option = mock.Mock(side_effect=lambda n: {"@mr_digest": "home", "@mr_started": "0"}.get(n, ""))
        live.chat.idle = mock.Mock(return_value=True)
        live.chat.stop = mock.Mock()
        live.keep_chat()                                     # live: left alone
        live.chat.stop.assert_not_called()
        live.chat.start.assert_not_called()
        self.assertEqual(live.chat.hold_kind, "route")

    def test_a_claude_answer_while_cards_go_to_agy_starts_the_gone_chat_on_claude(self):
        r = self.standing(ANSWERS_CLAUDE)
        r._routed_harness = "agy"
        r.keep_chat()
        r.chat.start.assert_called_once()
        env, digest, command = r.chat.start.call_args.args
        self.assertEqual(command, CLAUDE_CHAT)
        self.assertEqual(env["CLAUDE_CONFIG_DIR"], "/acct/steward-max")
        self.assertNotIn("AGY_HOME", env)
        self.assertNotIn("MESH_RUNNER_STANDING_CHAT_HARNESSES", env)
        self.assertEqual(r._chat_hold, "")
        self.assertEqual(r._routed_harness, "agy")           # the card route is untouched
        self.assertEqual(r._read_env()["MESH_RUNNER_HARNESS"], "agy")   # a card-less read still routes to agy
        r._chat_due = 0
        r.keep_chat()
        self.assertEqual(r.chat.start.call_args.args[1], digest)   # same profile, same digest: stable

    def test_a_failing_env_command_starts_nothing(self):
        r = self.standing("print('synthetic diagnostic', file=sys.stderr); sys.exit(3)\n")
        with self.assertLogs("mesh_runner") as log:
            r.keep_chat()
        r.chat.start.assert_not_called()
        self.assertIn("env command failed (rc 3)", r._chat_error)
        self.assertNotIn("synthetic diagnostic", "\n".join(log.output))

    def test_env_command_receives_only_allowed_ambient_and_explicit_values(self):
        r = self.standing(
            "for name in ('PATH', 'LC_ALL', 'UNLISTED_FIXTURE', 'MESH_RUNNER_TASK'):\n"
            "    print('SEEN_' + name + '=' + os.environ.get(name, 'missing'))\n"
        )
        with mock.patch.dict("os.environ", {"PATH": "/fixture/bin", "LC_ALL": "C",
                                             "UNLISTED_FIXTURE": "fixture"}):
            values = r._read_env(task_id="task-fixture")
        self.assertEqual(values["SEEN_PATH"], "/fixture/bin")
        self.assertEqual(values["SEEN_LC_ALL"], "C")
        self.assertEqual(values["SEEN_UNLISTED_FIXTURE"], "missing")
        self.assertEqual(values["SEEN_MESH_RUNNER_TASK"], "task-fixture")

    def test_a_raw_harness_outside_the_list_is_held_even_when_it_is_no_alt(self):
        # _route_env folds a harness outside alt_adapters into the base one: claude would start with agy's env
        r = self.standing(IGNORES, alts=("codex",))
        r.keep_chat()
        r.chat.start.assert_not_called()
        self.assertEqual(r.chat.hold_kind, "route")


CLAUDE_CHAT = ["/usr/bin/env", "DISABLE_AUTOUPDATER=1", "claude", "--model", "opus"]


if __name__ == "__main__":
    unittest.main()
