"""The contract agents see names the Mesh turn commands first, with the tool names, parameters and values the
Mesh MCP server exposes (evc-mesh-mcp internal/mcp/turn_outcomes.go); there is no marker fallback section."""
import re
import unittest

from mesh_runner import prompt as prompts
from mesh_runner import outcome as outcome_mod
from mesh_runner.adapters.metadata import ACP_RULES
from mesh_runner.outcome import CONTRACT, DECISION_WAIT_GUIDANCE, MERGE_WAIT_GUIDANCE, contract

from fakes import task

# copied from evc-mesh-mcp internal/mcp/turn_outcomes.go (registerTurnOutcomeTools)
TOOLS = {
    "wait_for": {"task_id", "on", "target_task_id", "target_condition", "criterion", "vcs_link_id", "provider", "project_path",
                 "mr_iid", "pipeline_id", "required_jobs", "until", "after_sha", "after_pipeline_id",
                 "after_status", "registration", "registration_ref", "until_at", "event_ref", "source", "why", "note"},
    "continue_next": {"task_id", "note"},
    "ask_agent": {"task_id", "to", "question"},
    "ask_human": {"task_id", "to", "question", "recommended_default", "deadline", "soft", "canonical_key",
                  "supersedes"},
    "finish_task": {"task_id", "result_kind", "evidence", "evidence_links", "to"},
    "hand_off": {"task_id", "to", "why"},
}
VALUES = {
    "on": {"card", "mr", "pipeline", "time", "merge", "registered"},
    "until": {"merged", "green", "changed", "finished"},
    "target_condition": {"task_done", "shipped", "deployed", "accepted", "artifact_published"},
    "provider": {"gitlab", "github"},
    "registration": {"ops-review", "gmail", "receipt", "lifecycle", "stall", "recovery", "queue", "native"},
    "result_kind": {"change", "defect", "research", "content", "ops"},
    "to": None,                                         # a name; finish_task's to is done|review
}


class TurnContract(unittest.TestCase):

    def command_lines(self, text):
        return [line.strip() for line in text.splitlines()
                if line.strip().split(" ", 1)[0] in TOOLS]

    def test_every_command_and_argument_is_one_the_mcp_server_exposes(self):
        for merge in (False, True):
            lines = self.command_lines(contract(merge))
            self.assertEqual({line.split(" ", 1)[0] for line in lines}, set(TOOLS))
            for line in lines:
                tool = line.split(" ", 1)[0]
                for key, value in re.findall(r"\b(\w+)=([^\s\]]+)", line.split("—")[0]):
                    self.assertIn(key, TOOLS[tool], line)
                    allowed = VALUES.get(key)
                    if allowed and not value.startswith("<"):
                        self.assertLessEqual(set(value.split("|")), allowed, line)

    def test_every_wait_the_old_contract_covered_has_its_command(self):
        text = contract(True)
        for form in ("wait_for on=card", "wait_for on=mr", "wait_for on=pipeline", "wait_for on=merge",
                     "wait_for on=time", "registration=queue", "ask_agent",
                     "ask_human", "continue_next", "finish_task", "hand_off", "after_sha=", "after_pipeline_id",
                     "after_status=opened", "required_jobs=", "provider=github", "event_ref=", "source=", "why="):
            self.assertIn(form, text)
        self.assertNotIn("on=merge", CONTRACT)              # only where the merge gate runs
        self.assertEqual(contract(True).replace(MERGE_WAIT_GUIDANCE, ""), CONTRACT)

    def test_there_is_no_marker_fallback_section(self):
        for merge in (False, True):
            text = contract(merge)
            for marker in ("⏳ WAIT", "↻ NEXT", "❓ Blocking", "Only if the Mesh command is unavailable",
                           "Marker:", "external=<stable-reference>", "until=merged after="):
                self.assertNotIn(marker, text)
            self.assertIn("Text is not an outcome", text)
        for name in ("parse_line", "MERGE_MARKER_GUIDANCE", "JOBS_EMPTY"):
            self.assertFalse(hasattr(outcome_mod, name), name)

    def test_retired_ops_review_wait_is_not_advertised(self):
        self.assertNotIn("ops-review", contract(True))

    def test_the_prompts_name_the_command_and_never_ask_for_a_line(self):
        t = task(1)
        for text in (prompts.no_outcome_prompt(t), prompts.no_outcome_prompt(t, "⏳ WAIT 2h", "relative", merge=True)):
            head = " ".join(text.split())
            self.assertIn("call it, do not write it as a line", head)
            self.assertIn("Text is never read as an outcome", head)
            self.assertNotIn("marker", head)

    def test_the_correction_names_the_contract_instead_of_repeating_it(self):
        # The session already holds the contract; ~4k characters per correction were repeats
        t = task(1)
        for merge in (False, True):
            text = prompts.no_outcome_prompt(t, merge=merge)
            self.assertNotIn("End every turn", text)
            self.assertNotIn(DECISION_WAIT_GUIDANCE.strip()[:60], text)
            self.assertIn("outcome contract at the end of this session's first prompt", " ".join(text.split()))
            self.assertEqual("wait_for on=merge" in text, merge)
            self.assertLess(len(text), 1200)

    def test_a_named_result_wait_and_the_answered_refusal_are_offered(self):
        # a result another card produces in parts is waited on as that result, not as the card's
        # closure; an answered question is refused, not asked again
        for merge in (False, True):
            text = " ".join(contract(merge).split())
            self.assertIn("target_condition=shipped|deployed|accepted|artifact_published", text)
            self.assertIn("artifact_published criterion=<named result>", text)
            self.assertIn("not its closure", text)
        self.assertIn("already_answered", " ".join(DECISION_WAIT_GUIDANCE.split()))
        self.assertIn("a new question says what changed", " ".join(DECISION_WAIT_GUIDANCE.split()))
        self.assertTrue(CONTRACT.endswith(DECISION_WAIT_GUIDANCE))

    def test_compact_contract_and_turn_prompt_utf8_budgets(self):
        card = {
            "id": task(1)["id"],
            "title": "Сократить промпт Runner",
            "priority": "medium",
            "description": "Убрать повторяющиеся правила. Критерий: сохранить обязательные команды.",
        }
        rendered = prompts.start_prompt(card, "Lane", ["/work/evc-mesh-runner"], [], merge=True, harness="codex")
        review = prompts.review_prompt(card, "Reviewer", ["/work/evc-mesh-runner"], [], harness="codex")
        wake = prompts.wake_prompt(card, "pipeline complete", "pipeline 42: success")
        # Before compaction: 4109 bytes for the template and 5536 for the start prompt with merge.
        self.assertLessEqual(len(outcome_mod._CONTRACT_TEMPLATE.encode("utf-8")), 3000)
        self.assertLessEqual(len(contract(True).encode("utf-8")), 3350)
        self.assertLessEqual(len(rendered.encode("utf-8")), 4200)
        self.assertLessEqual(len(review.encode("utf-8")), 1450)
        self.assertLessEqual(len(wake.encode("utf-8")), 750)
        self.assertIn("pipeline 42: success", wake)

    def test_kimi_turn_reminder_in_start_review_and_wake_prompts(self):
        card = task(1)
        ops = {**card, "labels": ["kind:ops"]}
        renderers = {
            "start": lambda h: prompts.start_prompt(card, "Lane", ["/w"], [], harness=h),
            "ops": lambda h: prompts.start_prompt(ops, "Lane", ["/w"], [], harness=h),
            "review": lambda h: prompts.review_prompt(card, "Lane", ["/w"], [], harness=h),
            "custom review": lambda h: prompts.review_prompt(
                card, "Lane", ["/w"], [], protocol="Post the pinned verdict.", harness=h),
            "wake": lambda h: prompts.wake_prompt(ops, "pipeline complete", "success", harness=h),
        }
        for name, render in renderers.items():
            with self.subTest(prompt=name):
                reminders = [line for line in render("kimi").splitlines()
                             if "exactly one Mesh turn command" in line and "`add_comment`" in line]
                self.assertEqual(len(reminders), 1)
                reminder = reminders[0]
                for command in TOOLS:
                    self.assertIn(f"`{command}`", reminder)
                self.assertIn("Text, `add_comment` and `move_task` do not end the turn.", reminder)
                for harness in ("", "agy", "claude", "codex", "zcode"):
                    self.assertNotIn(reminder, render(harness))

    def test_review_and_ops_delivery_name_the_turn_commands(self):
        card = task(1)
        review = prompts.review_prompt(card, "Lane", ["/w"], [], harness="kimi")
        self.assertIn("`finish_task to=done`", review)
        self.assertIn("`hand_off`", review)
        self.assertNotIn("move it back to todo", review)
        ops = {**card, "labels": ["kind:ops"]}
        for text in (prompts.start_prompt(ops, "Lane", ["/w"], [], harness="kimi"),
                     prompts.no_outcome_prompt(ops)):
            self.assertIn("Put the evidence in `finish_task", text)
            self.assertNotIn("move the card to done", " ".join(text.split()))

    def test_result_command_is_off_until_api_and_mcp_are_available(self):
        for enabled in (False, True):
            texts = (contract(named_result=enabled),
                     prompts.start_prompt(task(1), "Lane", ["/fixture"], [], named_result=enabled),
                     prompts.no_outcome_prompt(task(1), full=True, named_result=enabled))
            for text in texts:
                self.assertEqual("wait_for on=result" in text, enabled)
            if enabled:
                text = contract(named_result=True)
                for field in ("target_task_id", "result_name", "result_head_sha", "result_preview_ref", "result_publisher_id"):
                    self.assertIn(field + "=", text)
                self.assertLessEqual(len(text), 4513)
                self.assertLessEqual(len(contract(True, named_result=True)), 4749)

    def test_shared_contract_is_additive_and_never_advertises_readback_as_a_turn_command(self):
        for enabled in (False, True):
            texts = (contract(shared_result=enabled, shared_readback=enabled),
                prompts.start_prompt(task(1), "Lane", ["/fixture"], [],
                    shared_result=enabled, shared_readback=enabled),
                prompts.no_outcome_prompt(task(1), full=True,
                    shared_result=enabled, shared_readback=enabled))
            for text in texts:
                self.assertEqual("wait_for on=shared_result" in text, enabled)
                self.assertEqual("separate native readback consent" in text, enabled)
                self.assertNotIn("wait_for on=readback", text)
        self.assertNotIn("separate native readback consent", contract(shared_readback=True))
        shared_only = contract(shared_result=True)
        self.assertIn("wait_for on=shared_result", shared_only)
        self.assertNotIn("separate native readback consent", shared_only)

    def test_the_corrections_ask_for_the_command_first(self):
        t = task(1)
        for text in (prompts.no_outcome_prompt(t), prompts.no_outcome_prompt(t, "⏳ WAIT 2h", "relative")):
            self.assertIn("End the turn now with ONE Mesh turn command", text)
        asked = prompts.ask_not_raised_prompt(t, "owner")
        self.assertIn("ask_human to=owner", asked)
        self.assertIn("text is not an outcome", asked)
        self.assertIn("supersedes=", prompts.ask_not_raised_prompt(t, "owner", "answered on 10.11"))
        self.assertIn("one Mesh turn command", " ".join(prompts.wake_prompt(t, "resumed").split()))


if __name__ == "__main__":
    unittest.main()


class FinishTaskTarget(unittest.TestCase):
    """Mesh refuses finish_task without `to` (schema Required, Enum done|review): every closing hint names it."""

    def test_the_contract_requires_to_done_or_review(self):
        for merge in (False, True):
            text = contract(merge)
            line = next(l.strip() for l in text.splitlines() if l.strip().startswith("finish_task "))
            self.assertIn(" to=done|review", line)
            self.assertNotIn("[to=", text)
            explained = " ".join(text.split())
            self.assertIn("to=done: an independent verdict on the current head and the criteria met", explained)
            self.assertIn("to=review: submit for acceptance", explained)

    def test_local_checks_and_a_published_mr_trigger_review_in_both_prompts(self):
        for rules in (CONTRACT, ACP_RULES):
            text = " ".join(rules.split())
            with self.subTest(rules=rules[:65]):
                self.assertIn("After local checks pass and the MR is published", text)
                self.assertIn("finish_task result_kind=change to=review", text)
                self.assertIn("independent review (Verify: SHIP)", text)
                self.assertIn("Use event waits for review, merge or deploy", text)

    def test_closing_hints_name_the_target(self):
        from mesh_runner import reviewer_merge
        for name in ("MANUAL_WAIT_GUIDANCE", "QUEUE_WAIT_GUIDANCE"):
            with self.subTest(name):
                self.assertIn("finish_task to=done|review", " ".join(getattr(outcome_mod, name).split()))
        req = {"project": "g/p", "iid": 1, "source_task": "0" * 36, "reason": reviewer_merge.RIGHTS_REASON,
               "author_lane": "a", "reviewer_lane": "r", "reviewer_username": "r", "sha": "f" * 40,
               "key": "k"}
        with self.subTest("merge-rights card"):
            body = " ".join(str(v) for v in reviewer_merge.card_fields(req, "p", "s").values())
            self.assertIn("finish_task to=done", body)
