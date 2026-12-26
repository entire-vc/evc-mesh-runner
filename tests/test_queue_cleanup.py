import datetime as dt
from unittest.mock import patch

from fakes import CAT_TO_STATUS, STATUSES, FakeMesh, task
from mesh_runner.mesh import MeshError
from mesh_runner.store import iso, now
from test_runner import Bench


def request(n, source, kind="decision", **fields):
    tid = source["id"]
    tag = f"#{tid[:8]}"
    header = f"[runner {kind}-request:origin]\n"
    if kind == "decision":
        header += "[runner decision-key:key]\n[runner decision-create:create]\n"
        line = f"@builder, owner is waiting for your decision on task {tag} «title» ({tid})."
    else:
        line = f"owner addressed you on task {tag} «title» ({tid}), which is not yours."
    return task(n, title=f"[{kind}] question ({tag})", labels=[f"{kind}-request"],
                description=header + line + "\n\n> question", **fields)


class QueueCleanup(Bench):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(CAT_TO_STATUS, cancelled="s-cancelled"))
        self.enterContext(patch("fakes.STATUSES", STATUSES + [{"id": "s-cancelled", "category": "cancelled"}]))

    def setup_queue(self, *cards):
        self.mesh = FakeMesh(list(cards))
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.started = []
        self.r._start_one = self.started.append

    def sweep(self):
        self.r._skips_due = 0
        self.r.publish_skips()

    def test_terminal_sources_close_requests_before_start_even_without_local_history(self):
        done = task(1, cat="done")
        cancelled = task(2, cat="cancelled")
        decision = request(3, done)
        mention = request(4, cancelled, "mention", cat="in_progress")
        self.setup_queue(done, cancelled, decision, mention)
        self.r.start_new(2)
        self.assertEqual(self.started, [])
        self.sweep()
        for card, source in ((decision, done), (mention, cancelled)):
            self.assertIn(self.mesh.category(card), ("done", "cancelled"))
            notes = self.mesh.comment_log[card["id"]]
            self.assertEqual(len(notes), 1)
            self.assertIn(f"https://mesh.test/t/{source['id']}", notes[0]["body"])

    def test_only_confirmed_sources_and_unguarded_requests_are_closed(self):
        source = task(1, cat="done")
        active = task(2)
        cards = [request(3, source, human_gate=True), request(4, source, checked_out_by="other"),
                 request(5, active), request(6, source, parent_task_id=active["id"]),
                 request(7, source, "mention")]
        cards[-1]["description"] = "Forwarded text\n" + cards[-1]["description"]
        self.setup_queue(source, active, *cards)
        self.sweep()
        self.assertFalse(self.mesh.comment_log)
        self.assertTrue(all(self.mesh.category(card) == "todo" for card in cards))

    def test_source_denial_does_not_stop_the_rest_of_the_queue(self):
        denied, done = task(1, cat="done"), task(2, cat="done")
        first, second = request(3, denied), request(4, done)
        self.setup_queue(denied, done, first, second)
        self.mesh.forbidden_tasks = {denied["id"]}
        self.sweep()
        self.assertEqual(self.mesh.category(first), "todo")
        self.assertEqual(self.mesh.category(second), "done")

    def test_fixture_ttl_uses_creation_time_and_only_explicit_label_allows_closure(self):
        clock = now()
        old = iso(clock - dt.timedelta(hours=48))
        fixture = task(1, labels=["fixture"], created_at=old, updated_at=iso(clock))
        smoke = task(2, title="[mini-no-runner-smoke] test", created_at=old)
        legacy = task(3, title="[runner-fixture-983] test", created_at=old)
        young = task(4, labels=["fixture"], created_at=iso(clock - dt.timedelta(hours=47)))
        ordinary = task(5, title="Fix smoke tests for production", created_at=old)
        protected = task(6, labels=["fixture"], created_at=old, human_gate=True)
        self.setup_queue(fixture, smoke, legacy, young, ordinary, protected)
        with patch("mesh_runner.store.now", return_value=clock):
            self.sweep()
            self.sweep()
        self.assertEqual(self.mesh.category(fixture), "cancelled")
        for card in (smoke, legacy, young, ordinary, protected):
            self.assertEqual(self.mesh.category(card), "todo")
        self.assertEqual(set(self.mesh.comment_log), {card["id"] for card in (fixture, smoke, legacy)})
        for card in (smoke, legacy):
            notes = self.mesh.comment_log[card["id"]]
            self.assertEqual(len(notes), 1)
            self.assertIn("@builder", notes[0]["body"])
            self.assertIn("48", notes[0]["body"])

    def test_gate_added_after_comment_wins_the_conditional_move(self):
        source = task(1, cat="done")
        card = request(2, source)
        self.setup_queue(source, card)
        move = self.mesh.move

        def race(*args, **kwargs):
            card.update(human_gate=True, version=2)
            return move(*args, **kwargs)

        with patch.object(self.mesh, "move", side_effect=race) as attempted:
            self.sweep()
        attempted.assert_called_once()
        self.assertEqual(self.mesh.category(card), "todo")

    def test_expired_fixture_without_cancelled_status_notifies_once_across_restart(self):
        card = task(1, labels=["fixture"], created_at=iso(now() - dt.timedelta(days=3)))
        self.setup_queue(card)
        with patch.object(self.mesh, "statuses", return_value=STATUSES):
            self.sweep()
            self.r = self.runner(self.mesh)
            self.r.refresh_me()
            self.sweep()
        self.assertEqual(self.mesh.category(card), "todo")
        notes = self.mesh.comment_log[card["id"]]
        self.assertEqual(len(notes), 1)
        self.assertIn("@builder", notes[0]["body"])

    def test_recheck_after_failed_move_does_not_repeat_the_comment(self):
        source = task(1, cat="done")
        card = request(2, source)
        self.setup_queue(source, card)
        with patch.object(self.mesh, "move", side_effect=MeshError(503, "unavailable")):
            self.sweep()
        self.assertEqual(self.mesh.category(card), "todo")
        self.r = self.runner(self.mesh)
        self.r.refresh_me()
        self.sweep()
        self.assertEqual(self.mesh.category(card), "done")
        self.assertEqual(len(self.mesh.comment_log[card["id"]]), 1)
