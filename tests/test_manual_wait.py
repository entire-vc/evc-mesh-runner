"""`wait_for on=manual`: a lead-decided passive wait on a card
labelled `wake:manual`.

No observer exists for it, so it has no timer and no age re-check: only a comment by someone
else (or the owner's own typed continue_next) resumes the session. Without the label, or naming another card,
it is refused like any unreadable outcome, so it never becomes a silent park."""
import copy
import datetime as dt
import unittest

from fakes import FakeMesh, calls, task, typed, wait_manual, write_replies
from test_runner import Bench

from mesh_runner.outcome import MANUAL_WAIT_GUIDANCE, TIME_WAIT_GUIDANCE, from_typed
from mesh_runner.effects import Effects, runtime_state
from mesh_runner.store import Attempt
from mesh_runner.wake import check

NOW = dt.datetime(2026, 11, 10, 18, 0, tzinfo=dt.timezone.utc)
LONG_AGO = "2026-10-01T00:00:00+00:00"


def wait(**extra):
    return {"kind": "manual", "target": "abcdef12", "handle": "", "until": "",
            "since": LONG_AGO, "started": LONG_AGO, **extra}


def comment(author, body, minute=1):
    return {"id": f"c{minute}", "author_id": author, "author_name": author, "author_type": "agent",
            "body": body, "created_at": f"2026-11-10T17:0{minute}:00+00:00"}


class Parse(unittest.TestCase):
    def test_the_command_is_a_manual_wait_on_this_card(self):
        o = typed(wait_manual("вход: новый attachment-артефакт на этой карточке"), task8="abcdef12", now=NOW)
        self.assertEqual((o.kind, o.target, o.is_wait), ("manual", "abcdef12", True))


class Typed(unittest.TestCase):
    """The record Mesh writes for `wait_for on=manual` (evc-mesh typed_outcome_command_service.go): kind
    manual, no target, the card itself as task_id, the note required."""
    TASK = "abcdef12-0000-4000-8000-000000000000"

    def outcome(self, **wait):
        row = {"id": "o-1", "kind": "wait", "wait_id": "w-1", "task_id": self.TASK, "note": ""}
        return from_typed(row, {"id": "w-1", "kind": "manual", "task_id": self.TASK, **wait}, NOW, "abcdef12")

    def test_it_is_the_markers_manual_wait_on_this_card(self):
        o = self.outcome(note="вход: новый attachment-артефакт")
        self.assertEqual((o.kind, o.target, o.is_wait, o.note), ("manual", "abcdef12", True,
                                                               "вход: новый attachment-артефакт"))
        self.assertEqual(o.line, "⏳ WAIT manual:#abcdef12: вход: новый attachment-артефакт")
        self.assertEqual(o.typed["wait_kind"], "manual")

    def test_without_a_reason_or_naming_another_card_it_gets_the_manual_guidance(self):
        for wait in ({"note": ""}, {"note": "x", "target_task_id": "12345678-0000-4000-8000-000000000000"}):
            o = self.outcome(**wait)
            self.assertEqual((o.kind, o.note), ("unparsed", MANUAL_WAIT_GUIDANCE), wait)

    def test_the_guidance_names_the_turn_command_not_the_marker(self):
        self.assertIn("wait_for on=manual", MANUAL_WAIT_GUIDANCE)
        self.assertNotIn("⏳", MANUAL_WAIT_GUIDANCE)


class Wake(unittest.TestCase):
    def woken(self, w, comments, mode="all"):
        return check(None, None, None, {}, w, "me", comments, NOW, comment_wake=mode, agent_name="builder")

    def test_age_alone_never_wakes_it(self):
        w = wait()
        self.assertEqual(self.woken(w, []), "")
        self.assertFalse(w.get("recheck_due"))
        self.assertFalse(w.get("met"))

    def test_a_comment_by_someone_else_resumes_it(self):
        self.assertIn("commented", self.woken(wait(), [comment("lead", "артефакт: bridge v1 готов")]))

    def test_a_next_marker_in_the_owners_comment_is_ignored(self):
        """Only a typed continue_next ends the wait now; marker text in a comment says nothing."""
        w = wait()
        self.assertEqual(self.woken(w, [comment("me", "нашёл вход сам\n↻ NEXT")]), "")
        self.assertFalse(w.get("met"))
        self.assertFalse(w.get("superseded"))

    def test_the_owners_own_note_does_not_wake_it(self):
        self.assertEqual(self.woken(wait(), [comment("me", "проверка: входа нет")]), "")


class Settlement(Bench):
    def line(self, t, target=None):
        return wait_manual("вход: новый attachment-артефакт")

    def test_publication_replaces_stale_working_without_changing_a_legacy_wait(self):
        t = task(1, labels=["wake:manual"])
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: self.line(t)})
        r = self.runner(mesh)
        r.tick()
        self.assertEqual(mesh.runtime[t["id"]], {"kind": "working", "lane": self.agent.name})
        self.settle_all(r)
        a = r.store.by_state(self.agent.name, ("waiting",))[0]
        self.assertEqual(a.wait["kind"], "manual")
        self.assertNotIn(t["id"], mesh.checkouts)
        # A legacy wait stays valid for display even without today's admission label.
        mesh.tasks[t["id"]]["labels"] = []
        mesh.tasks[t["id"]]["human_gate"] = True
        mesh.runtime[t["id"]] = {"kind": "working", "lane": self.agent.name}

        def authoritative_state():
            return copy.deepcopy((r.store.get(a.id), mesh.tasks, mesh.checkouts,
                                  mesh.active_wait(t["id"], r.me["id"]), mesh.comment_log,
                                  getattr(mesh, "resolved", []), getattr(mesh, "declared", []),
                                  calls(self.calls)))

        before = authoritative_state()
        self.assertIsNotNone(before[3])
        # A fresh publisher models installing the fix over a persisted manual wait.
        effects = Effects(mesh, r.cats, self.agent.name, store=r.store)
        effects.publish([a])
        self.assertEqual(mesh.runtime[t["id"]], {"kind": "stopped", "reason": "waits for manual input"})
        effects.publish([a])
        self.assertEqual(authoritative_state(), before)

    def test_a_labelled_card_sleeps_until_someone_else_writes(self):
        t = task(1, labels=["passive-wait", "wake:manual"])
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: self.line(t), t["id"][:8] + ":resume": self.line(t)})
        r = self.runner(mesh)
        r.tick()
        self.settle_all(r)
        self.assertEqual(self.states(r)[t["id"][:8]], "waiting")
        a = r.store.by_state(self.agent.name, ("waiting",))[0]
        self.assertEqual((a.wait.get("kind"), a.wait.get("target")), ("manual", t["id"][:8]))
        self.assertEqual(mesh.category(mesh.tasks[t["id"]]), "in_progress")
        self.assertFalse(mesh.tasks[t["id"]].get("start_after"))
        for _ in range(3):
            r.tick()
            self.settle_all(r)
        self.assertEqual(len(calls(self.calls)), 1)            # nothing woke it
        mesh.add_comment(t["id"], "артефакт доставлен: bridge v1", author="lead")
        r.tick()
        self.settle_all(r)
        c = calls(self.calls)
        self.assertEqual([x["resume"] for x in c], [False, True])
        self.assertEqual(c[0]["sid"], c[1]["sid"])

    def test_without_the_label_it_is_refused_with_the_guidance(self):
        t = task(1, labels=["passive-wait"])
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: self.line(t)})
        r = self.runner(mesh)
        r.tick()
        a = self.finish_turn(r)
        self.assertEqual((a.state, a.no_outcome, a.wait), ("ready", 1, {}))
        self.assertIn("wake:manual", a.wake_text)

    def test_a_resumed_attempt_whose_label_was_removed_is_refused_not_parked(self):
        """Once the lead removes `wake:manual`, the same line no longer parks the card: the resumed turn is
        unreadable like any other (ready, counted, told why). The woken wait record stays, as for every kind."""
        t = task(1, labels=["passive-wait", "wake:manual"])
        mesh = FakeMesh([t], max_concurrent=1)
        write_replies(self.replies, {t["id"][:8]: self.line(t), t["id"][:8] + ":resume": self.line(t)})
        r = self.runner(mesh)
        r.tick()
        self.settle_all(r)
        self.assertEqual(self.states(r)[t["id"][:8]], "waiting")
        mesh.tasks[t["id"]]["labels"] = ["passive-wait"]
        mesh.add_comment(t["id"], "метка снята, вход есть", author="lead")
        r.tick()                                              # woken -> resumed -> same line, now refused
        a = self.finish_turn(r)
        self.assertEqual((a.state, a.no_outcome), ("ready", 1))
        self.assertIn("wake:manual", a.wake_text)
        self.assertEqual(r.store.by_state(self.agent.name, ("waiting",)), [])


class RuntimeProjection(unittest.TestCase):
    def test_manual_waits_with_or_without_typed_metadata_are_stopped(self):
        for w in ({"kind": "manual"}, wait(), wait(mesh_wait_id="w-1", note="input needed")):
            with self.subTest(wait=w):
                a = Attempt(id="a", agent="lane", task_id="abcdef12", harness="x", state="waiting", wait=w)
                before = copy.deepcopy(a)
                self.assertEqual(runtime_state(a, "lane"),
                                 {"kind": "stopped", "reason": "waits for manual input"})
                self.assertEqual(a, before)


if __name__ == "__main__":
    unittest.main()
