"""A cross-family admit must match the final adapter of an ordinary review."""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from mesh_runner.adapters import neurohub
from mesh_runner.config import RunnerConfig
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store


class ReviewLaunchFamilyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        state_dir = Path(tmp.name)
        runner = self.runner = AgentRunner.__new__(AgentRunner)
        runner.cfg = RunnerConfig(mesh_url="", state_dir=state_dir, agents=[])
        runner.agent = SimpleNamespace(harness="codex", name="reviewer", start_gate_command="",
                                       turn_end_command="")
        runner._writer_lock = None
        runner._neurohub_admits = {}
        runner.alt_adapters = {"claude": object(), "agy": object(), "pi": object(), "zcode": object()}
        runner.mesh = SimpleNamespace(comments=lambda task_id: [])
        runner.store = Store(state_dir / "runner.sqlite")
        self.addCleanup(runner.store.db.close)
        self.attempt = SimpleNamespace(id="review-attempt", task_id="review-card", task8="review-c",
                                       harness="codex", mode="review", workspaces=(), wait={})
        self.holds = []
        self.ready = []
        runner._hold_task_env = lambda attempt, note, expect: self.holds.append(note)
        runner._launch_ready = self.stop_before_launch

    def stop_before_launch(self, attempt, env, expect):
        self.ready.append(attempt.id)
        return False

    def launch(self, admitted, routed, *, profile="", generation="42", live_generation="42"):
        gate = {"ORIGINAL_REVIEW_CROSS_FAMILY": admitted}
        env = {}
        if profile:
            gate.update(RES_PROFILE=profile, RES_TASK_ROUTE=profile, RES_TASK_ROUTE_GENERATION=generation)
            env.update({neurohub.ACCOUNT_VAR: profile.removesuffix("/api"),
                        neurohub.ROUTE_GENERATION_VAR: live_generation})
        self.runner._remember_gate(self.attempt, gate)
        self.runner._routed_harness = routed
        self.assertFalse(self.runner._spawn(self.attempt, "review", resume=False,
                                            expect=("starting",), env=env))

    def test_holds_when_launch_uses_a_different_family(self):
        self.launch("claude", "codex")
        self.assertEqual(self.holds, ["cross-family review route drifted: expected claude, launch uses codex"])
        self.assertEqual(self.ready, [])

    def test_allows_matching_family_even_if_attempt_harness_was_different(self):
        self.launch("claude", "claude")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_holds_when_routed_harness_has_no_adapter(self):
        self.runner.alt_adapters.clear()
        self.launch("claude", "claude")
        self.assertEqual(self.holds, ["cross-family review route drifted: expected claude, launch uses codex"])
        self.assertEqual(self.ready, [])

    def test_empty_admission_allows_ordinary_review(self):
        self.launch("", "codex")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_native_google_matches_the_admitted_family(self):
        self.launch("google", "agy")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_native_zcode_matches_the_admitted_glm_family(self):
        self.launch("glm", "zcode")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_native_glm_admission_holds_after_rerouting_to_codex(self):
        self.launch("glm", "codex")
        self.assertEqual(self.holds, ["cross-family review route drifted: expected glm, launch uses codex"])
        self.assertEqual(self.ready, [])

    def test_google_admission_holds_after_rerouting_to_either_author_family(self):
        for author_family in ("codex", "claude"):
            with self.subTest(author_family=author_family):
                self.holds.clear()
                self.launch("google", author_family)
                self.assertEqual(self.holds, [
                    f"cross-family review route drifted: expected google, launch uses {author_family}"
                ])
                self.assertEqual(self.ready, [])

    def test_paid_pi_matches_google_when_its_exact_profile_is_bound(self):
        self.launch("google", "pi", profile="neurohub/gemini/api")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_paid_pi_matches_claude_when_its_exact_profile_is_bound(self):
        self.launch("claude", "pi", profile="neurohub/claude/api")
        self.assertEqual(self.holds, [])
        self.assertEqual(self.ready, [self.attempt.id])

    def test_pi_cannot_claim_google_without_the_exact_route(self):
        for profile, live_generation in (("", "42"), ("neurohub/claude/api", "42"),
                                         ("neurohub/gemini/api", "43")):
            with self.subTest(profile=profile, live_generation=live_generation):
                self.holds.clear()
                self.launch("google", "pi", profile=profile, live_generation=live_generation)
                self.assertEqual(len(self.holds), 1)
                self.assertEqual(self.ready, [])
