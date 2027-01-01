"""A reviewer's SHIP on the head of the card's one open merge request: the runner declares the author's
``wait_for on=merge`` itself, the merge gate runs from that wait, and the author's session starts only on
the gate's answer. The same holds whether the card stays in review or the reviewer hands it back to the
author (todo). Anything else (the author's own verdict, no commit named, two open MRs, a draft, a refused
declaration, the merge gate off, someone else speaking after the verdict, a DO-NOT-SHIP) keeps the ordinary
path. FakeMesh and FakeGitLab are the external boundaries; Runner, Store and the merge gate command are real."""
import datetime as dt
import io
import sys
from dataclasses import replace
from functools import partial
from http.server import ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace
from unittest.mock import patch

from fakes import AGENT_ID, FakeGitLab, FakeMesh, calls, finish, task, wait_card, write_replies
from mesh_runner import repo_access
from mesh_runner.config import AgentConfig, RepoSpec
from mesh_runner.mesh import MeshClient, MeshError
from mesh_runner.runner import AgentRunner, Runner, ShipDue, TaskOwners
from mesh_runner.store import iso
from mesh_runner.wake import GitLab
from mesh_runner.workspace import git
from test_workspace import make_repo
from test_ownership_pool_alias import QuietFiles
from test_merge_wait import MergeBench, OTHER, PROJECT, SHA, TARGET, mr_row

MR_URL = "https://git.example/g/app/-/merge_requests/56"
MR2_URL = "https://git.example/g/app/-/merge_requests/57"
TARGET2 = f"{PROJECT}!57"


def pr(url=MR_URL):
    return {"link_type": "pr", "url": url, "status": "open", "created_at": "2026-01-01T00:00:00Z"}


def soon(seconds=1):
    return dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=seconds)


class MergeLinkMesh(FakeMesh):
    """Use the real client routes with a fake Mesh API and provider evidence."""

    add_merged_gitlab_link = MeshClient.add_merged_gitlab_link
    sync_vcs_link = MeshClient.sync_vcs_link
    patch_vcs_delivery = MeshClient.patch_vcs_delivery

    def __init__(self, tasks, gitlab):
        super().__init__(tasks, max_concurrent=1)
        self.gitlab = gitlab
        self.link_writes = []
        self.link_patch_error = None

    def _fenced(self, method, tid, path, body):
        prefix = f"/tasks/{tid}/vcs-links"
        self.link_writes.append((method, path, body))
        links = self.links[tid]
        if method == "POST" and path == prefix:
            link = {**body, "id": "link-1", "task_id": tid, "metadata": {}}
            links.append(link)
            return dict(link)
        link, = [link for link in links if path.startswith(f"{prefix}/{link['id']}/")]
        if method == "POST" and path == f"{prefix}/{link['id']}/sync":
            row = self.gitlab.get_mr(TARGET)
            link["status"] = row["state"]
            link.setdefault("metadata", {})["head_sha"] = row["sha"]
            return {"link": dict(link)}
        if method == "PATCH" and path == f"{prefix}/{link['id']}/metadata":
            if self.link_patch_error:
                raise self.link_patch_error
            link["metadata"].update(body)
            return dict(link)
        raise AssertionError((method, path))


class ShipBench(MergeBench):
    def setUp(self):
        super().setUp()
        gate = self.gate_dir / "glab-merge"
        # mock: external boundary — exercise the real command dispatch without the live merge gate.
        gate.write_text(fr"""#!{sys.executable}
import os, pathlib, sys
iid, project, pin, sha, *options = sys.argv[1:]
assert pin == "--expected-sha"
assert {{"--use-lead-accept", "--gate"}}.issubset(options)
root = pathlib.Path(__file__).parent
if "--check-only" in options:
    with (root / "review-checks.log").open("a") as out:
        print(iid, project, sha, file=out)
    result = root / "review-check.txt"
    if result.exists():
        rc, message = result.read_text().split("\n", 1)
        print(message)
        sys.exit(int(rc))
    sys.exit(0)
os.execv(sys.executable, [sys.executable, str(root / "gate.py"), iid, project, sha])
""")
        gate.chmod(0o755)
        self.cfg.merge_command = ("./glab-merge", "{iid}", "{project}", "--expected-sha", "{sha}",
                                  "--use-lead-accept", "--gate")

    def review_check(self, rc, message):
        (self.gate_dir / "review-check.txt").write_text(f"{rc}\n{message}")

    def review_checks(self):
        path = self.gate_dir / "review-checks.log"
        return path.read_text().splitlines() if path.exists() else []

    def flow(self, links=None, rows=None, *, scoped=False):
        """The author's work turn ended in review; nobody has answered yet."""
        t = task(1)
        gl = FakeGitLab()
        mesh = MergeLinkMesh([t], gl)
        mesh.links = {t["id"]: [pr()] if links is None else links}
        gl.mr_rows.update({TARGET: mr_row()} if rows is None else rows)
        if scoped:
            published = self.root / "forge" / "g"
            published.mkdir(parents=True)
            origin = self.root / "origin.git"
            (published / "app.git").symlink_to(origin, target_is_directory=True)
            git(origin, "update-server-info")
            server = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=str(published.parent)))
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(thread.join, 5)
            self.addCleanup(server.shutdown)
            gl.base_url = f"http://127.0.0.1:{server.server_port}"
            mesh.links[t["id"]] = [pr(f"{gl.base_url}/{PROJECT}/-/merge_requests/56")]
            project = repo_access.card_identity(gl.base_url, PROJECT)
            spec = replace(self.agent.repos[0], project=project)
            git(spec.base, "remote", "set-url", spec.remote, f"{gl.base_url}/{PROJECT}.git")
            self.cfg.host_repositories = self.agent.repos = [spec]
            me = mesh.me
            mesh.me = lambda: {**me(), "repository_access": {"revision": 1, "repositories": [project._asdict()]}}
        r = self.runner(mesh, gl)
        write_replies(self.replies, {t["id"][:8]: "SLEEP:1:done"})
        r.tick()                                                   # the work turn
        mesh.add_comment(t["id"], "done; sent to review", author=AGENT_ID)
        mesh.set_category(t["id"], "review")
        self.settle_all(r)
        self.assertEqual(len(self.prompts()), 1)
        return r, t, mesh, gl

    def publish_merge(self, t, mesh, gl, attempt):
        """Publish the same merge in GitLab and the task's typed Mesh binding."""
        merge = "c" * 40
        since = dt.datetime.fromisoformat(attempt.wait["since"])
        merged_at = max(soon(0), since + dt.timedelta(milliseconds=1))
        gl.mr_rows[TARGET] = mr_row("merged", merge_commit_sha=merge, merged_at=iso(merged_at))
        mesh.links[t["id"]][0].update(id="link-1", task_id=t["id"], provider="gitlab", external_id="56",
                                      status="merged", metadata={"head_sha": SHA, "merged_sha": merge})

    def webhook_review(self, mesh, tid, *, commit="ccccccc"):
        mesh.set_category(tid, "review")
        mesh.tasks[tid]["pre_review_assignee_id"] = AGENT_ID
        merged_at = dt.datetime.fromisoformat(mesh.gitlab.mr_rows[TARGET]["merged_at"])
        comment = mesh.add_comment(tid, f"🤖 Auto: MR !56 merged (commit `{commit}`) → moved to review.",
                                   author=None, at=max(soon(0), merged_at))
        comment.update(author_type="system", system_code="vcs_webhook", metadata={"source": "gitlab-webhook"})

    def verdict(self, r, t, line=f"Verify: SHIP @{SHA}", by="agent-reviewer"):
        r.mesh.add_comment(t["id"], line, author=by, at=soon())
        r._hold_cache.clear()
        r.tick()

    def hand_back(self, r, t, line=f"Verify: SHIP @{SHA}", by="agent-reviewer", after=(), category="todo",
                  *, verdict_at=None):
        """The reviewer's verdict, then its hand_off: a note and the card back with the author."""
        at = verdict_at or soon()
        r.mesh.add_comment(t["id"], line, author=by, at=at)
        r.mesh.add_comment(t["id"], "Handed over to the author: the head is reviewed.", author=by,
                           at=at + dt.timedelta(microseconds=1))
        for n, (author, body) in enumerate(after):
            r.mesh.add_comment(t["id"], body, author=author, at=soon(3 + n))
        r.mesh.set_category(t["id"], category)
        r._hold_cache.clear()
        r.tick()

    def prompts(self):
        return [c["prompt"] for c in calls(self.calls)]

    def work_prompts(self):
        """The author's work session starts (a reprompt of the same session is not a start)."""
        return [p for p in self.prompts() if p.startswith("[runner] Task #") and "Review #" not in p]

    def review_prompts(self):
        return [p for p in self.prompts() if "Review #" in p]

    def parked(self, r):
        rows = r.store.by_state(self.agent.name, ("waiting", "ready"))
        self.assertEqual(len(rows), 1, rows)
        return rows[0]

    def started(self, r):
        """The parked attempt after the gate run its declaration started in the same tick (joined)."""
        a = self.parked(r)
        job = r._merge_jobs.get(a.id)
        self.assertIsNotNone(job, "the declaring tick started no gate run")
        job["thread"].join(15)
        self.assertIsNotNone(job["result"])
        return r.store.get(a.id)

    def assert_fed(self, r, t):
        """The ordinary path: no declaration, the author's review session starts with the verdict."""
        self.settle_all(r)
        self.assertEqual(getattr(r.mesh, "declared", []), [])
        review = self.review_prompts()
        self.assertEqual(len(review), 1, self.prompts())
        self.assertIn("review verdict SHIP by", review[0])


class TerminalRouteVerdicts(MergeBench):
    def assert_merge_admission(self, *, timed_route=False, timed_mr=True, rejected=False, prep_at=None):
        primary, related = task(1), task(2)
        mesh = FakeMesh([primary, related])
        tid, related_id = primary["id"], related["id"]
        mesh.links = {tid: [pr()], related_id: [pr()]}
        r = self.runner(mesh, FakeGitLab())
        r.refresh_me()
        subject = SimpleNamespace(task_id=tid, task8=tid[:8])
        at = dt.datetime(2026, 12, 13, 9, tzinfo=dt.timezone.utc)
        boundary = at - dt.timedelta(hours=1)
        row = mr_row(title=f"Change #{related_id[:8]}")
        if timed_mr:
            row["created_at"] = iso(boundary)

        # The SHIP remains readable in the two-card case even if a bug drops
        # the related verdict. Use FakeMesh for unrelated API requests.
        route_task = related_id if rejected else tid
        request = mesh.request

        def mesh_request(method, path, body=None, query=None):
            if method == "GET" and path == f"/tasks/{route_task}/prechange-route":
                route = {"task_id": route_task, "version": 2, "state": "signed"}
                if timed_route:
                    route["closed_at"] = iso(boundary)
                return route
            return request(method, path, body=body, query=query)

        if prep_at is not None:
            mesh.add_comment(tid, 'Prechange-ops-review: {"version":2}', author="author", at=prep_at)
        mesh.add_comment(tid, f"Verify: SHIP @{SHA}", author="reviewer", at=at)
        if rejected:
            mesh.add_comment(related_id, f"Verify: DO-NOT-SHIP @{SHA}",
                             author="other-reviewer", at=at + dt.timedelta(seconds=1))
        with patch.object(mesh, "request", side_effect=mesh_request):
            self.assertEqual(r._ship_on_head(subject, row, TARGET), not rejected)

    def test_undated_terminal_route_preserves_current_ship(self):
        for timed_mr in (False, True):
            with self.subTest(timed_mr=timed_mr):
                self.assert_merge_admission(timed_mr=timed_mr)

    def test_terminal_route_preserves_newer_rejection_on_other_card(self):
        for timed_route, timed_mr in ((False, False), (False, True), (True, False)):
            with self.subTest(timed_route=timed_route, timed_mr=timed_mr):
                self.assert_merge_admission(timed_route=timed_route, timed_mr=timed_mr, rejected=True)

    def test_mr_opening_separates_historical_prechange_from_current_review(self):
        self.assert_merge_admission(prep_at=dt.datetime(2026, 12, 13, 7, tzinfo=dt.timezone.utc))


class ShipMergeWait(ShipBench):
    def test_ship_on_the_head_declares_the_merge_wait_without_a_session(self):
        r, t, mesh, gl = self.flow()
        self.verdict(r, t)
        a = self.parked(r)
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])
        tid, body, row = mesh.declared[0]
        self.assertEqual(tid, t["id"])
        self.assertEqual({k: body[k] for k in ("on", "project_path", "mr_iid", "after_sha", "session_id")},
                         {"on": "merge", "project_path": PROJECT, "mr_iid": 56, "after_sha": SHA,
                          "session_id": a.id})
        self.assertNotIn(t["id"], mesh.checkouts)                  # Mesh released it with the declaration
        self.assertEqual(a.checkout, {})
        self.assertEqual((a.mode, a.turns, a.session_id, a.pid), ("review", 0, "", 0))
        self.assertEqual((a.wait["kind"], a.wait["target"], a.wait["merge"]["sha"]), ("merge", TARGET, SHA))
        self.assertEqual((a.wait["mesh_wait_id"], a.wait["runner_declared"]), (row["id"], "ship"))
        self.assertEqual(self.review_prompts(), [])                # no author session was started
        self.assertEqual(r.store.mark(self.agent.name, t["id"], "review_fed")[0], a.id)
        self.assertNotIn(t["id"], r._review_why)
        self.started(r)
        r.tick()
        self.assertEqual(len(mesh.declared), 1)                    # one declaration per verdict

    def test_the_gate_runs_from_that_wait_and_the_author_starts_on_its_answer(self):
        r, t, mesh, gl = self.flow(scoped=True)
        self.say("merged ok\n", rc=0)
        self.verdict(r, t)
        a = self.started(r)
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])     # the gate ran with no author session
        self.assertEqual(self.review_prompts(), [])
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))                         # the ordinary observer of a waiting attempt
        a = r.store.get(a.id)
        self.assertEqual(a.state, "ready")
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", a.wake_text)
        self.assertEqual([x[:3] for x in getattr(mesh, "resolved", [])], [(t["id"], "wait-1", "met")])
        self.settle_all(r)
        review = self.review_prompts()
        self.assertEqual(len(review), 1, self.prompts())           # the author's first session, on the answer
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", review[0])
        self.assertEqual(len(self.runs()), 1)

    def test_confirmed_merge_backfills_delivery_shas_before_waking(self):
        r, t, mesh, gl = self.flow(scoped=True)
        self.say("merged ok\n", rc=0)
        self.verdict(r, t)
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        link = mesh.links[t["id"]][0]
        link["metadata"].update(implementation_sha=OTHER, merged_sha=None, unrelated="preserved")

        r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(link["metadata"], {"head_sha": SHA, "implementation_sha": SHA, "merged_sha": "c" * 40,
                                             "unrelated": "preserved"})
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.settle_all(r)
        self.assertEqual(len(self.review_prompts()), 1)

    def test_merge_backfill_retries_after_a_partial_sync(self):
        r, t, mesh, gl = self.flow(scoped=True)
        self.verdict(r, t)
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        link = mesh.links[t["id"]][0]
        link.update(status="open", metadata={"head_sha": OTHER, "implementation_sha": OTHER})
        mesh.link_patch_error = MeshError(503, "unavailable")

        r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertFalse(getattr(mesh, "resolved", []))
        self.assertEqual((link["status"], link["metadata"]["head_sha"]), ("merged", SHA))
        mesh.link_patch_error = None
        r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertEqual([method for method, _, _ in mesh.link_writes], ["POST", "PATCH", "PATCH"])
        self.assertEqual(link["metadata"], {"head_sha": SHA, "implementation_sha": SHA, "merged_sha": "c" * 40})

    def test_link_missing_on_merge_requires_a_card_reference_and_the_pinned_head(self):
        r, t, mesh, gl = self.flow(scoped=True)
        self.verdict(r, t)
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        url = mesh.links[t["id"]].pop()["url"]
        gl.mr_rows[TARGET].update(web_url=url, source_branch="dev/independent")

        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertFalse(mesh.link_writes)
        gl.mr_rows[TARGET].update(source_branch=f"dev/{t['id'][:8]}", sha=OTHER)
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertFalse(mesh.link_writes)

        gl.mr_rows[TARGET]["sha"] = SHA
        r._wake_budgeted(r.store.get(a.id))

        link, = mesh.links[t["id"]]
        self.assertEqual((link["url"], link["status"]), (url, "merged"))
        self.assertEqual(link["metadata"], {"head_sha": SHA, "implementation_sha": SHA, "merged_sha": "c" * 40})
        self.assertEqual(r.store.get(a.id).state, "ready")

    def test_the_gate_starts_in_the_tick_of_the_verdict(self):
        # 17.11 live: the declaration and the first gate run were one tick apart (20 s of 77 s SHIP -> gate)
        r, t, mesh, gl = self.flow()
        self.say("queued\n", rc=0)
        self.verdict(r, t)
        a = self.started(r)
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])     # no wake check was needed to start it
        self.assertEqual((a.state, a.wait["merge"]["runs"]), ("waiting", 1))
        self.assertIn("first_run", a.wait["merge"])
        self.assertEqual(self.review_prompts(), [])

    def test_a_closed_mr_wakes_the_author_with_that_answer(self):
        r, t, mesh, gl = self.flow()
        self.say("not merged\n", rc=1)
        self.verdict(r, t)
        self.started(r)                                            # the gate ran once in the verdict tick
        gl.mr_rows[TARGET] = mr_row("closed")
        a = self.check(r, self.parked(r))
        self.assertEqual(a.state, "ready")
        self.assertIn(f"MR {TARGET} was closed without merge", a.wake_text)
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])     # and not again on the closed MR
        self.settle_all(r)
        review = self.review_prompts()
        self.assertEqual(len(review), 1, self.prompts())
        self.assertIn("was closed without merge", review[0])

    def test_the_authors_own_verdict_keeps_the_ordinary_feed(self):
        r, t, mesh, gl = self.flow()
        self.verdict(r, t, by=AGENT_ID)
        self.assert_fed(r, t)

    def test_a_verdict_naming_no_commit_keeps_the_ordinary_feed(self):
        r, t, mesh, gl = self.flow()
        self.verdict(r, t, line="Verify: SHIP")
        self.assert_fed(r, t)

    def test_two_open_merge_requests_keep_the_ordinary_feed(self):
        r, t, mesh, gl = self.flow(links=[pr(), pr(MR2_URL)], rows={TARGET: mr_row(), TARGET2: mr_row(sha=OTHER)})
        self.verdict(r, t)
        self.assert_fed(r, t)

    def test_a_draft_keeps_the_ordinary_feed(self):
        r, t, mesh, gl = self.flow(rows={TARGET: mr_row(draft=True)})
        self.verdict(r, t)
        self.assert_fed(r, t)

    def test_a_hold_keeps_the_ordinary_feed(self):
        r, t, mesh, gl = self.flow(rows={TARGET: mr_row(labels=["hold"])})
        self.verdict(r, t)
        self.assert_fed(r, t)

    def test_merge_gate_off_keeps_the_ordinary_feed(self):
        self.cfg.merge_command = ()
        r, t, mesh, gl = self.flow()
        self.verdict(r, t)
        self.assert_fed(r, t)

    def test_a_refused_declaration_aborts_once_and_feeds_the_author(self):
        r, t, mesh, gl = self.flow()
        mesh.wait_for_error = MeshError(409, "not the checkout holder")
        self.verdict(r, t)
        self.settle_all(r)
        aborted = r.store.by_state(self.agent.name, ("aborted",))
        self.assertEqual(len(aborted), 1)
        self.assertIn("runner merge wait refused", aborted[0].note)
        self.assertNotIn(t["id"], mesh.checkouts)
        review = self.review_prompts()
        self.assertEqual(len(review), 1, self.prompts())
        self.assertIn("review verdict SHIP by agent-reviewer", review[0])

    def test_a_dry_run_declares_nothing(self):
        r, t, mesh, gl = self.flow()
        mesh.add_comment(t["id"], f"Verify: SHIP @{SHA}", author="agent-reviewer", at=soon())
        r._hold_cache.clear()
        self.assertEqual(r.hold_reason(dict(mesh.tasks[t["id"]], _mode="review"), "review", log_change=False), "")
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(r.store.by_state(self.agent.name, ("waiting", "ready", "starting")), [])


class HandedBack(ShipBench):
    """The reviewer hands the card back (todo) after SHIP: the work start would open the author's session
    only to declare the merge wait. The runner declares it instead."""

    def test_ship_then_todo_declares_the_merge_wait_without_a_session(self):
        r, t, mesh, gl = self.flow()
        self.hand_back(r, t)
        a = self.parked(r)
        self.assertEqual(len(mesh.declared), 1)
        tid, body, row = mesh.declared[0]
        self.assertEqual({k: body[k] for k in ("on", "project_path", "mr_iid", "after_sha", "session_id")},
                         {"on": "merge", "project_path": PROJECT, "mr_iid": 56, "after_sha": SHA,
                          "session_id": a.id})
        self.assertNotIn(t["id"], mesh.checkouts)
        self.assertEqual((a.mode, a.state, a.turns, a.session_id, a.pid), ("work", "waiting", 0, "", 0))
        self.assertEqual((a.wait["kind"], a.wait["target"], a.wait["runner_declared"]), ("merge", TARGET, "ship"))
        self.assertEqual(len(self.prompts()), 1)                    # only the author's original work turn
        self.assertIn("informed_start", [kind for _, kind, _ in r.store.events(a.id)])
        self.started(r)
        r.tick()
        self.assertEqual(len(mesh.declared), 1)                     # one declaration per verdict

    def test_acp_ship_handback_uses_card_environment_before_starting_an_author_turn(self):
        r, t, mesh, gl = self.flow()
        self.agent.harness = "acp"
        # mock: external boundary — a lane environment command that refuses card-less ACP merge commands.
        self.agent.env_command = (sys.executable, "-c", (
            "import os, sys; "
            "sys.exit(int(os.getenv('MESH_RUNNER_ENV_REASON') == 'merge-gate' "
            f"and os.getenv('MESH_RUNNER_TASK') != {t['id']!r}))"
        ))
        self.say("merged ok\n", rc=0)
        self.hand_back(r, t)
        a = self.started(r)
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])
        self.assertEqual(a.wait["merge"]["sha"], SHA)
        self.assertEqual(mesh.declared[0][1]["on"], "merge")
        self.assertEqual(gl.get_mr(TARGET)["state"], "opened")
        self.assertEqual(len(self.prompts()), 1)

    def test_the_gate_answer_starts_the_authors_work_session(self):
        r, t, mesh, gl = self.flow(scoped=True)
        self.say("merged ok\n", rc=0)
        self.hand_back(r, t)
        a = self.started(r)                                         # in the tick of the hand-back
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])      # the gate ran with no author session
        self.assertEqual(len(self.prompts()), 1)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.settle_all(r)
        work = self.work_prompts()
        self.assertEqual(len(work), 2, self.prompts())
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", work[-1])
        self.assertIn("the merge gate ran without you", work[-1])
        self.assertEqual(self.review_prompts(), [])
        self.assertEqual(len(self.runs()), 1)
        self.assertEqual(r.store.starts_today(self.agent.name, t["id"]), 1)   # the woken start is news
        r._hold_cache.clear()
        r.tick()
        self.settle_all(r)
        self.assertEqual(len(mesh.declared), 1)                     # never again for the same verdict

    def test_merge_webhook_preserves_the_authors_work_wake(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.say("merged ok\n", rc=0)
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.assertEqual((a.mode, a.state, a.wait["kind"], a.wait["runner_declared"]),
                         ("work", "waiting", "merge", "ship"))
        self.publish_merge(t, mesh, gl, a)
        self.webhook_review(mesh, tid)
        self.assertTrue(r._coord("review").awaits_reviewer(mesh.task(tid), "review"))

        r._wake_budgeted(r.store.get(a.id))

        ready = r.store.get(a.id)
        self.assertEqual(ready.state, "ready", ready.note)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", ready.wake_text)
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])
        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        work = self.work_prompts()
        self.assertEqual(len(work), 2, self.prompts())
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", work[-1])
        self.assertEqual(self.review_prompts(), [])
        self.assertEqual(len(self.runs()), 1)

    def test_merge_webhook_restores_work_with_a_stale_open_link(self):
        self.check_merge_with_other_mr("merged", "open", expect_resume=True)

    def test_merge_webhook_preserves_open_mr_review_with_a_stale_merged_link(self):
        self.check_merge_with_other_mr("opened", "merged", expect_resume=False)

    def test_merge_webhook_preserves_review_with_another_open_mr(self):
        self.check_merge_with_other_mr("opened", "open", expect_resume=False)

    def test_merge_webhook_restores_work_with_an_open_review_reference(self):
        self.check_merge_with_other_mr("opened", "open", expect_resume=True, metadata={"role": "review"})

    def test_merge_webhook_restores_work_with_a_compact_review_reference(self):
        self.check_merge_with_other_mr("opened", "open", expect_resume=True, role="review")

    def check_merge_with_other_mr(self, state, cached_state, *, expect_resume, **link_fields):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        gl.mr_rows[TARGET2] = mr_row(state)
        link = pr(f"{gl.base_url}/{PROJECT}/-/merge_requests/57")
        mesh.links[tid].append(dict(link, id="link-2", task_id=tid, provider="gitlab", external_id="57",
                                    status=cached_state, status_synced_at=None, **link_fields))
        self.webhook_review(mesh, tid)
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])

        r.resume_ready(1)

        if expect_resume:
            self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
            self.settle_all(r)
            self.assertEqual(len(self.work_prompts()), 2)
            self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])
            self.assertEqual(self.review_prompts(), [])
        else:
            self.assertEqual(r.store.get(a.id).state, "completed")
            self.assertEqual(r.cats.category(mesh.task(tid)), "review")
            self.assertTrue(r._coord("review").awaits_reviewer(mesh.task(tid), "review"))
            self.assertEqual(len(self.work_prompts()), 1)

    def test_merge_wake_survives_review_status_ahead_of_webhook_comment(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        mesh.set_category(tid, "review")
        mesh.tasks[tid]["pre_review_assignee_id"] = AGENT_ID
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])

        for _ in range(3):
            r.resume_ready(1)
            ready = r.store.get(a.id)
            self.assertEqual(ready.state, "ready", ready.note)
            self.assertEqual(r.cats.category(mesh.task(tid)), "review")

        self.webhook_review(mesh, tid)
        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])
        self.assertEqual(self.review_prompts(), [])

    def test_merge_webhook_after_wake_restores_work_on_resume(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual(r.store.get(a.id).state, "ready")
        self.webhook_review(mesh, tid)

        move = mesh.move

        def replay_webhook(*args, **kwargs):
            moved = move(*args, **kwargs)
            self.webhook_review(mesh, tid)
            return moved

        with patch.object(mesh, "move", side_effect=replay_webhook):
            r.resume_ready(1)
        self.assertEqual(r.store.get(a.id).state, "ready")

        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])

    def test_merge_webhook_during_addressed_comment_read_prefers_merge_wake(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.cfg.comment_wake = "addressed"
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        mesh.add_comment(tid, f"@{self.agent.name} Please check the deployment.",
                         author="agent-lead", at=soon(5))
        comments = mesh.comments

        def webhook_before_comments(task_id):
            self.webhook_review(mesh, tid)
            return comments(task_id)

        with patch.object(mesh, "comments", side_effect=webhook_before_comments):
            r._wake_budgeted(r.store.get(a.id))

        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])
        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])

    def test_merge_webhook_with_addressed_comment_survives_gitlab_timeout(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.cfg.comment_wake = "addressed"
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        mesh.add_comment(tid, f"@{self.agent.name} Please check the deployment.",
                         author="agent-lead", at=soon(5))
        comments = mesh.comments

        def webhook_before_comments(task_id):
            self.webhook_review(mesh, tid)
            return comments(task_id)

        with (patch.object(mesh, "comments", side_effect=webhook_before_comments),
              patch.object(gl, "get_mr", side_effect=TimeoutError)):
            r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertEqual(getattr(mesh, "resolved", []), [])
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])
        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])

    def test_merge_webhook_during_opened_response_defers_comment_wake(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.cfg.comment_wake = "addressed"
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        mesh.add_comment(tid, f"@{self.agent.name} Please check the deployment.",
                         author="agent-lead", at=soon(5))
        opened = gl.get_mr(TARGET)

        def stale_opened_response(target):
            self.assertEqual(target, TARGET)
            self.publish_merge(t, mesh, gl, a)
            self.webhook_review(mesh, tid)
            return opened

        with patch.object(gl, "get_mr", side_effect=stale_opened_response):
            r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.store.get(a.id).state, "waiting")
        self.assertEqual(getattr(mesh, "resolved", []), [])
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])
        r.resume_ready(1)
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.settle_all(r)
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])

    def test_merge_webhook_during_post_merge_turn_preserves_next_wait(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        dependency = task(2, assignee_id="agent-lead")
        mesh.tasks[dependency["id"]] = dependency
        self.hand_back(r, t, category="in_progress", verdict_at=soon(0))
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        write_replies(self.replies, {tid[:8]: wait_card(dependency["id"], condition="accepted")})

        r.resume_ready(1)
        self.assertEqual(r.store.get(a.id).state, "running")
        self.webhook_review(mesh, tid)
        self.settle_all(r)

        settled = r.store.get(a.id)
        self.assertEqual(settled.state, "waiting", settled.note)
        self.assertEqual(settled.wait["kind"], "card")
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")
        self.assertIn(f"MR !56 ({PROJECT}) merged at {'c' * 40}", self.work_prompts()[1])

    def test_merge_webhook_after_post_merge_turn_preserves_active_wait(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        dependency = task(2, assignee_id="agent-lead")
        mesh.tasks[dependency["id"]] = dependency
        self.hand_back(r, t, category="in_progress", verdict_at=soon(0))
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        write_replies(self.replies, {tid[:8]: wait_card(dependency["id"], condition="accepted")})
        r.resume_ready(1)
        self.settle_all(r)
        parked = r.store.get(a.id)
        self.assertEqual((parked.state, parked.wait["kind"]), ("waiting", "card"))

        self.webhook_review(mesh, tid)
        r._wake_budgeted(r.store.get(a.id))

        current = r.store.get(a.id)
        self.assertEqual(current.state, "waiting", current.note)
        self.assertEqual(current.wait["mesh_wait_id"], parked.wait["mesh_wait_id"])
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "met")])
        self.assertEqual(r.cats.category(mesh.task(tid)), "in_progress")

    def test_review_for_a_new_open_mr_is_preserved_during_post_merge_wait(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        dependency = task(2, assignee_id="agent-lead")
        mesh.tasks[dependency["id"]] = dependency
        self.hand_back(r, t, category="in_progress", verdict_at=soon(0))
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        self.webhook_review(mesh, tid)
        r._wake_budgeted(r.store.get(a.id))
        write_replies(self.replies, {tid[:8]: wait_card(dependency["id"], condition="accepted")})
        r.resume_ready(1)
        self.settle_all(r)
        parked = r.store.get(a.id)
        self.assertEqual((parked.state, parked.wait["kind"]), ("waiting", "card"))

        # A lead requests review of another MR while the card still belongs to the author.
        gl.mr_rows[TARGET2] = mr_row()
        mesh.links[tid].append(pr(f"{gl.base_url}/{PROJECT}/-/merge_requests/57"))
        mesh.set_category(tid, "review")
        mesh.tasks[tid]["pre_review_assignee_id"] = AGENT_ID
        r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.cats.category(mesh.task(tid)), "review")
        self.assertTrue(r._coord("review").awaits_reviewer(mesh.task(tid), "review"))
        self.assertEqual(r.store.get(a.id).state, "completed")
        self.assertEqual([x[:3] for x in mesh.resolved],
                         [(tid, "wait-1", "met"), (tid, parked.wait["mesh_wait_id"], "cancelled")])

    def test_review_webhook_for_a_different_commit_does_not_restore_author_work(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.hand_back(r, t, category="in_progress", verdict_at=soon(0))
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        self.assertEqual(r.store.get(a.id).state, "ready")

        self.webhook_review(mesh, tid, commit="ddddddd")
        r.resume_ready(1)
        r.resume_ready(1)

        self.assertEqual(r.store.get(a.id).state, "ready")
        self.assertEqual(r.cats.category(mesh.task(tid)), "review")
        self.assertTrue(r._coord("review").awaits_reviewer(mesh.task(tid), "review"))
        self.assertEqual(len(self.work_prompts()), 1)

    def test_post_merge_author_can_send_card_to_review(self):
        r, t, mesh, gl = self.flow(scoped=True)
        tid = t["id"]
        self.hand_back(r, t, category="in_progress", verdict_at=soon(0))
        a = self.started(r)
        self.publish_merge(t, mesh, gl, a)
        r._wake_budgeted(r.store.get(a.id))
        write_replies(self.replies, {tid[:8]: finish(to="review")})

        r.resume_ready(1)
        self.assertEqual(r.store.get(a.id).state, "running")
        self.webhook_review(mesh, tid)
        self.settle_all(r)

        self.assertEqual(r.store.get(a.id).state, "completed")
        self.assertEqual(r.cats.category(mesh.task(tid)), "review")
        self.assertEqual(len(self.work_prompts()), 2)

    def test_open_mr_in_review_does_not_resume_the_author(self):
        r, t, mesh, gl = self.flow()
        tid = t["id"]
        self.hand_back(r, t, category="in_progress")
        a = self.started(r)
        mesh.set_category(tid, "review")
        mesh.tasks[tid]["pre_review_assignee_id"] = AGENT_ID

        r._wake_budgeted(r.store.get(a.id))

        self.assertEqual(r.store.get(a.id).state, "completed")
        self.assertEqual(r.cats.category(mesh.task(tid)), "review")
        self.assertEqual([x[:3] for x in mesh.resolved], [(tid, "wait-1", "cancelled")])
        self.assertEqual(len(self.runs()), 1)

    def test_someone_else_after_the_verdict_starts_the_author(self):
        r, t, mesh, gl = self.flow()
        self.hand_back(r, t, after=[("agent-lead", "Hold the merge: fix the README first.")])
        self.settle_all(r)
        self.assertEqual(getattr(mesh, "declared", []), [])
        work = self.work_prompts()
        self.assertEqual(len(work), 2, self.prompts())
        self.assertIn("Hold the merge", work[-1])

    def test_do_not_ship_handed_back_starts_the_author_as_before(self):
        # positive control: the same hand-back without SHIP is the ordinary work start
        r, t, mesh, gl = self.flow()
        self.hand_back(r, t, line=f"Verify: DO-NOT-SHIP @{SHA}")
        self.settle_all(r)
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(len(self.work_prompts()), 2, self.prompts())

    def test_the_authors_own_verdict_handed_back_starts_the_author(self):
        r, t, mesh, gl = self.flow()
        self.hand_back(r, t, by=AGENT_ID)
        self.settle_all(r)
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(len(self.work_prompts()), 2, self.prompts())

    def test_a_refused_declaration_starts_the_author_once(self):
        r, t, mesh, gl = self.flow()
        mesh.wait_for_error = MeshError(409, "not the checkout holder")
        self.hand_back(r, t)
        self.settle_all(r)
        aborted = r.store.by_state(self.agent.name, ("aborted",))
        self.assertEqual(len(aborted), 1)
        self.assertIn("runner merge wait refused", aborted[0].note)
        self.assertEqual(len(self.work_prompts()), 2, self.prompts())


class ExternalHandBack(ShipBench):
    def setUp(self):
        super().setUp()
        other_root = self.root / "other"
        other_root.mkdir()
        other_base = make_repo(other_root)
        self.agent.repos.append(RepoSpec("other", other_base, max_slots=1))
        route = patch("mesh_runner.repo_requirements.clone_project",
                      side_effect=lambda base, remote: "g/other" if base == other_base else PROJECT)
        route.start()
        self.addCleanup(route.stop)

    def flow_from_external_author(self, *, verdict_sha=SHA, verdict_by="reviewer-id", push_by="builder",
                                  handoff_by="reviewer-id", handoff_to=None, joint_verdict=False, full=None,
                                  review_state="completed", push_offset=-10, verdict_offset=10):
        t = task(len(getattr(self, "_runners", [])) + 1)
        mesh, gl = FakeMesh([t]), FakeGitLab()
        mesh.links = {t["id"]: [pr()]}
        branch = "builder/change"
        gl.mr_rows[TARGET] = mr_row(head=(10, "success"), source_branch=branch,
                                   source_project_id=42, target_project_id=42,
                                   author={"id": 5, "username": "builder"})
        review_start = soon(-20).replace(microsecond=0)
        pushed_at = review_start + dt.timedelta(seconds=push_offset)
        pushes = {(PROJECT, branch): {"project_id": 42, "author_id": 5,
                                      "author": {"username": push_by}, "id": 21,
                                      "created_at": iso(pushed_at), "push_data": {"commit_to": SHA}}}
        gl.latest_branch_push = lambda project, ref: pushes.get((project, ref))
        self.cfg.gitlab_url = gl.base_url
        self.agent.env_command = [sys.executable, "-c", "print('LANE_ID=author-lane\\nGITLAB_TOKEN=test-token')"]
        r = self.runner(mesh, gl)
        r.refresh_me()
        reviewer = SimpleNamespace(agent=SimpleNamespace(name="reviewer"), agent_id="reviewer-id")
        r.lanes = [r, reviewer]
        review = r.store.create("reviewer", t["id"], "codex", t["title"], mode="review")
        r.store.update(review, state=review_state, turns=1, created_at=iso(review_start))
        verdict = f"Verify: SHIP @{verdict_sha}"
        if not joint_verdict:
            mesh.add_comment(t["id"], verdict, author=verdict_by,
                             at=review_start + dt.timedelta(seconds=verdict_offset))
        handed_at = soon(0)
        mesh.outcomes = {t["id"]: [{"id": "handoff-receipt", "kind": "handoff", "task_id": t["id"],
                                     "agent_id": handoff_by, "created_at": handed_at.isoformat()}]}
        to = handoff_to or r.me.get("name") or self.agent.name
        note = verdict if joint_verdict else "Merge the reviewed head."
        receipt = mesh.add_comment(t["id"], f"Handed over to {to}.\n\n{note}",
                                   author=handoff_by, at=handed_at)
        receipt["metadata"] = {"typed_outcome": {"kind": "handoff", "outcome_id": "handoff-receipt"}}
        if full:
            for index in range(r.pool.repos[full].max_slots):
                r.pool.lease(f"unrelated-task-{index}", full)
            self.assertTrue(r.pool.full(full))
        # mock: external boundary — GitLab /user for the token passed to the merge command.
        identity = patch("mesh_runner.reviewer_merge.urllib.request.OpenerDirector.open",
                         side_effect=lambda *a, **kw: io.BytesIO(b'{"username":"builder"}'))
        self.identity = identity.start()
        self.addCleanup(identity.stop)
        self.assertEqual(r.store.work_agents(t["id"]), [])
        return r, t, mesh, gl

    def assert_external_merge(self, r, t, mesh):
        a = self.started(r)
        self.assertEqual((a.agent, a.mode, a.turns, a.workspaces),
                         (self.agent.name, "work", 0, []))
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])
        self.assertIn("|author-lane|", (self.gate_dir / "seen.log").read_text())
        evidence = a.wait["merge"]["external_ship"]
        self.assertEqual((evidence["handoff"], evidence["push_event"]), ("handoff-receipt", 21))

    def test_external_author_handoff_without_pool_contention(self):
        r, t, mesh, _ = self.flow_from_external_author()
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assert_external_merge(r, t, mesh)

    def test_mesh_fallback_reviewer_without_official_route_does_not_declare_wait(self):
        r, t, mesh, gl = self.flow_from_external_author(joint_verdict=True)
        gl.mr_rows[TARGET]["reviewers"] = []
        self.review_check(2, "ОТКАЗ: HOLD — lead-accept: no structured review verdict to accept")

        with self.assertLogs("mesh_runner", level="INFO") as logs:
            self.assertFalse(r._ship_merge_wait(t, "work"))

        self.assertIn("no structured review verdict to accept", "\n".join(logs.output))
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])
        self.assertFalse(getattr(mesh, "declared", []))
        self.assertEqual(self.runs(), [])
        self.assertFalse(r._ship_merge_wait(t, "work"))          # same verdict is used once
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])

    def test_other_admissible_review_evidence_can_queue_ci(self):
        r, t, mesh, gl = self.flow_from_external_author(joint_verdict=True)
        gl.mr_rows[TARGET]["reviewers"] = []
        self.review_check(3, f"⏳ WAIT pipeline:{PROJECT}#10")

        self.assertTrue(r._ship_merge_wait(t, "work"))
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])
        self.assert_external_merge(r, t, mesh)

    def test_head_moving_during_the_read_only_check_prevents_declaration(self):
        r, t, mesh, gl = self.flow_from_external_author(joint_verdict=True)
        get_mr = gl.get_mr

        # mock: external boundary — GitLab advances the source while the gate is checking it.
        def get_moved_mr(target):
            row = get_mr(target)
            return {**row, "sha": OTHER} if self.review_checks() else row

        gl.get_mr = get_moved_mr
        self.assertFalse(r._ship_merge_wait(t, "work"))
        self.assertEqual(self.review_checks(), [f"56 {PROJECT} {SHA}"])
        self.assertFalse(getattr(mesh, "declared", []))
        self.assertEqual(self.runs(), [])

    def test_external_ship_can_be_in_the_typed_handoff_itself(self):
        r, t, mesh, _ = self.flow_from_external_author(joint_verdict=True)
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assert_external_merge(r, t, mesh)

    def test_native_author_handoff_with_unrelated_pool_full(self):
        r, t, mesh, _ = self.flow()
        r.pool.lease("unrelated-task", "other")
        self.assertTrue(r.pool.full("other"))
        self.assertFalse(r._workspace_candidate_fits(t, "work"))
        mesh.add_comment(t["id"], f"Verify: SHIP @{SHA}", author="agent-reviewer", at=soon())
        mesh.set_category(t["id"], "todo")
        r._hold_cache.clear()
        r.start_new(1)
        self.started(r)
        self.assertEqual(self.runs(), [f"56 {PROJECT} {SHA}"])

    def test_external_author_handoff_with_unrelated_pool_full_and_no_event(self):
        r, t, mesh, _ = self.flow_from_external_author(full="other")
        self.assertFalse(r.pool.full("app"))
        r.start_new(1)
        self.assert_external_merge(r, t, mesh)
        a = r.store.open_for_task(self.agent.name, t["id"])
        r.life.to_completed(a, note="merge gate answered")
        # A later mark may replace the lane's last SHIP. The original verdict still cannot replay.
        r.store.mark(self.agent.name, t["id"], "ship_merge_wait", "a later SHIP")
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual(len(self.runs()), 1)

    def test_missing_author_ship_or_handoff_provenance(self):
        for override in ({"push_by": "someone-else"}, {"verdict_by": "other-reviewer"},
                         {"verdict_sha": OTHER}, {"verdict_sha": SHA[:12]},
                         {"handoff_by": "other-reviewer"}, {"handoff_to": "different-author"},
                         {"push_offset": 1}, {"push_offset": 0}, {"verdict_offset": -1}):
            with self.subTest(override=override):
                r, t, mesh, _ = self.flow_from_external_author(**override)
                r.ship_due.add([self.agent.name], t["id"])
                r._ship_due_pass()
                self.assertEqual(getattr(mesh, "declared", []), [])
                self.assertEqual(self.runs(), [])

    def test_assignment_before_review_settlement_keeps_merge_due_without_start_room(self):
        r, t, mesh, _ = self.flow_from_external_author(full="other", review_state="running")
        run = Runner.__new__(Runner)
        run._wake_gen, run._task_owner = {}, TaskOwners()
        run.agents = r.lanes
        run.ship_due = r.ship_due = ShipDue(run.wake)
        tid = t["id"]
        self.assertFalse(r.pool.full("app"))
        self.assertFalse(r._local_writer(tid))
        run.wake_event("task.assigned", {"task_id": tid, "assignee_id": r.agent_id, "author_id": "reviewer-id"})
        self.assertEqual(r.start_new(0), 0)
        with patch("mesh_runner.runner.SHIP_DUE_RECHECK_SECONDS", 0):
            r._ship_due_pass()
            self.assertEqual(getattr(mesh, "declared", []), [])
            self.assertEqual(r.ship_due.due(self.agent.name), [tid])
            r.life.to_completed(r.store.latest_review(tid))
            r._ship_due_pass()
        self.assert_external_merge(r, t, mesh)

    def test_new_review_without_turns_cannot_reuse_previous_review_for_work_start(self):
        r, t, mesh, _ = self.flow_from_external_author()
        r.store.create("reviewer", t["id"], "codex", t["title"], mode="review")
        self.assertFalse(r._ship_merge_wait(t, "work"))
        self.assertEqual(getattr(mesh, "declared", []), [])

    def test_review_settlement_wakes_author_even_if_the_assignment_hint_expired(self):
        r, t, mesh, _ = self.flow_from_external_author(full="other", review_state="running")
        cfg = AgentConfig(name="reviewer", key="k2", harness="codex", profile_dir=self.agent.profile_dir,
                          repos=self.agent.repos, env=self.agent.env)
        rev = AgentRunner(self.cfg, cfg, r.store, mesh=mesh, adapter=self.adapter)
        self._runners.append(rev)
        rev.ship_due, rev.lanes, r.lanes = r.ship_due, [r, rev], [r, rev]
        rev.me = {"id": "reviewer-id", "name": "reviewer"}
        tid = t["id"]
        with patch("mesh_runner.runner.SHIP_DUE_TTL_SECONDS", 0):
            r.ship_due.add([self.agent.name], tid)
            r._ship_due_pass()
        self.assertEqual(r.ship_due.due(self.agent.name), [])
        rev._finish(r.store.latest_review(tid), "completed")
        r._ship_due_pass()
        self.assert_external_merge(r, t, mesh)

    def test_operator_disk_and_mesh_checkout_hold_external_handoff(self):
        r, t, mesh, _ = self.flow_from_external_author()
        self.agent.paused = True
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.agent.paused = False
        r.ship_due.add([self.agent.name], t["id"])
        r.pool.min_free_gb = 10 ** 9
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        r.pool.min_free_gb = 0
        mesh.refuse_checkout.add(t["id"])
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(self.runs(), [])
        self.assertIn("checkout refused", r.store.by_state(self.agent.name, ("aborted",))[0].note)

    def test_order_holds_the_gate_and_changed_head_needs_fresh_ship(self):
        r, t, mesh, gl = self.flow_from_external_author()
        mesh.tasks[t["id"]]["description"] = f"merge-after: {TARGET2}"
        gl.mr_rows[TARGET2] = mr_row()
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        a = self.parked(r)
        self.assertIn("waits for the merge order", a.wait["note"])
        self.assertEqual(self.runs(), [])
        gl.mr_rows[TARGET2] = mr_row("merged")
        gl.mr_rows[TARGET]["sha"] = OTHER
        a = self.check(r, a)
        self.assertIn("the review covers the old head", a.wake_text)
        self.assertEqual(self.runs(), [])

    def test_gate_requires_the_author_token(self):
        r, t, mesh, _ = self.flow_from_external_author()
        self.identity.side_effect = lambda *a, **kw: io.BytesIO(b'{"username":"other"}')
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        a = r.store.open_for_task(self.agent.name, t["id"])
        self.assertIn("author identity check failed", a.wake_text)
        self.assertEqual(self.runs(), [])

    def test_lane_requires_the_linked_repo(self):
        r, t, mesh, _ = self.flow_from_external_author()
        self.agent.repos.clear()
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(self.runs(), [])

    def test_full_workspace_still_holds_ordinary_work(self):
        r, t, mesh, _ = self.flow_from_external_author(full="other")
        mesh.comment_log.clear()
        mesh.links[t["id"]] = [pr("https://git.example/g/other/-/merge_requests/12")]
        r.start_new(1)
        self.assertEqual(r.store.work_agents(t["id"]), [])
        self.assertIsNone(r.store.open_for_task(self.agent.name, t["id"]))
        self.assertIn("worktree pool full: other", r._pool_hold)

    def test_branch_push_uses_the_most_recent_event_for_exact_ref(self):
        gl = GitLab("https://git.example", "test-token")
        unrelated = {"id": 3, "push_data": {"ref_type": "branch", "ref": "builder/change-2"}}
        latest = {"id": 2, "push_data": {"ref_type": "branch", "ref": "builder/change", "commit_to": OTHER}}
        old = {"id": 1, "push_data": {"ref_type": "branch", "ref": "builder/change", "commit_to": SHA}}
        with patch.object(gl, "get", return_value=[unrelated, latest, old]) as request:
            self.assertEqual(gl.latest_branch_push(PROJECT, "builder/change"), latest)
        request.assert_called_once_with("projects/g%2Fapp/events?action=pushed&sort=desc&per_page=100&page=1")


class SpokenAfter(ShipBench):
    def test_in_review_someone_else_after_the_verdict_keeps_the_feed(self):
        r, t, mesh, gl = self.flow()
        mesh.add_comment(t["id"], f"Verify: SHIP @{SHA}", author="agent-reviewer", at=soon())
        mesh.add_comment(t["id"], "Hold the merge: fix the README first.", author="agent-lead", at=soon(2))
        r._hold_cache.clear()
        r.tick()
        self.assert_fed(r, t)


class HandOffVerdictLine(ShipBench):
    """A verdict below a blank line: the hand-off note "Handed over to X." + blank line + "Verify: SHIP @sha"
    (17.11: 20 of 49 SHIP verdicts). ``^\\W*`` took the newline, the line read from the start of
    the match came out empty, no sha was found and the author's session started to declare the wait."""

    NOTE = f"Handed over to the author.\n\nVerify: SHIP @{SHA}\nMR: {MR_URL}"

    def test_the_line_is_read_from_the_verdict_word(self):
        import re
        from mesh_runner.config import DEFAULT_VERDICT_PATTERN
        from mesh_runner.runner_messages import verdict_line
        m = list(re.compile(DEFAULT_VERDICT_PATTERN, re.I | re.M).finditer(self.NOTE))[-1]
        self.assertEqual(verdict_line(self.NOTE, m), (f"Verify: SHIP @{SHA}", f"Verify: SHIP @{SHA}"))
        plain = f"Verify: SHIP @{SHA}"                       # positive control: the one-line verdict
        m = next(re.compile(DEFAULT_VERDICT_PATTERN, re.I | re.M).finditer(plain))
        self.assertEqual(verdict_line(plain, m), (plain, plain))

    def test_the_verdict_inside_the_hand_off_note_declares_the_merge_wait(self):
        r, t, mesh, gl = self.flow()
        mesh.add_comment(t["id"], self.NOTE, author="agent-reviewer", at=soon())
        mesh.set_category(t["id"], "todo")
        r._hold_cache.clear()
        r.tick()
        a = self.parked(r)
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual((a.mode, a.wait["runner_declared"], a.wait["merge"]["sha"]), ("work", "ship", SHA))
        self.assertEqual(len(self.prompts()), 1)                   # only the author's original work turn

    def test_the_verdict_below_a_blank_line_in_review_declares_the_merge_wait(self):
        r, t, mesh, gl = self.flow()
        self.verdict(r, t, line=f"Reviewed the head.\n\nVerify: SHIP @{SHA}")
        self.parked(r)
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual(self.review_prompts(), [])

    def test_an_enumerated_line_below_a_blank_line_is_no_verdict(self):
        r, t, mesh, gl = self.flow()
        since = soon(-60)
        ask = {"body": f"Please check.\n\nVerify: SHIP / DO-NOT-SHIP @{SHA}", "author_id": "agent-reviewer",
               "created_at": soon().isoformat()}
        self.assertEqual(r._verdict_event([ask], since, lambda: [SHA]), "")
        ship = dict(ask, body=f"Checked.\n\nVerify: SHIP @{SHA}")  # positive control
        self.assertTrue(r._verdict_event([ship], since, lambda: [SHA]).startswith("review verdict SHIP by "))


class HandBackBetweenSteps(ShipBench):
    """A card handed back with SHIP gets its merge wait between the steps of the author's tick (``ShipDue``),
    not in the start phase of its next tick: a busy lane's tick took 135-274 s (17.11)."""

    def handed(self):
        r, t, mesh, gl = self.flow()
        mesh.add_comment(t["id"], f"Verify: SHIP @{SHA}", author="agent-reviewer", at=soon())
        mesh.set_category(t["id"], "todo")
        r._hold_cache.clear()
        return r, t, mesh, gl

    def test_a_due_card_is_declared_by_the_pass_alone(self):
        r, t, mesh, gl = self.handed()
        r._ship_due_pass()                                         # positive control: nothing due, nothing done
        self.assertEqual(getattr(mesh, "declared", []), [])
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()                                         # no tick, no start phase
        a = self.started(r)
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual((a.mode, a.wait["runner_declared"]), ("work", "ship"))
        self.assertEqual(r.ship_due.due(self.agent.name), [])
        self.assertEqual(len(self.prompts()), 1)
        r.tick()                                                   # the start phase finds it parked
        self.assertEqual(len(mesh.declared), 1)
        self.assertEqual(len(self.prompts()), 1)

    def test_a_step_of_the_tick_takes_a_due_card_before_the_start_phase(self):
        r, t, mesh, gl = self.handed()
        r.ship_due.add([self.agent.name], t["id"])
        seen = []
        real = r.check_wakes

        def wakes():
            seen.append(len(getattr(mesh, "declared", [])))
            real()
        r.check_wakes = wakes
        r.tick()
        self.assertEqual(seen, [1])                                # declared before the wakes step began
        self.parked(r)

    def test_the_reviewers_turn_holding_the_card_keeps_it_due_until_its_release(self):
        r, t, mesh, gl = self.handed()
        rev = r.store.create("reviewer", t["id"], "codex", "task 1", mode="review")
        r.store.mark("reviewer", t["id"], "gate", '{"RES_ID": "r0"}')
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(r.ship_due.due(self.agent.name), [t["id"]])   # looked at again shortly
        r.store.mark("reviewer", t["id"], "gate", "")             # the reviewer's release ...
        r.store.update(rev, state="completed")
        r.ship_due.add([self.agent.name], t["id"])                # ... makes it due now (``_ship_handed_back``)
        r._ship_due_pass()
        self.parked(r)
        self.assertEqual(len(mesh.declared), 1)

    def test_a_card_not_handed_back_or_without_ship_is_dropped(self):
        r, t, mesh, gl = self.flow()                               # still in review, no verdict
        r.ship_due.add([self.agent.name], t["id"])
        r._ship_due_pass()
        self.assertEqual(getattr(mesh, "declared", []), [])
        self.assertEqual(r.ship_due.due(self.agent.name), [])
        r.ship_due.add([self.agent.name], "not-this-lanes-card")
        r._ship_due_pass()
        self.assertEqual(r.ship_due.due(self.agent.name), [])

    def test_a_review_turn_end_makes_the_card_due_for_its_author_and_wakes_it(self):
        from mesh_runner.config import AgentConfig
        from mesh_runner.runner import AgentRunner, ShipDue
        from mesh_runner.store import Store
        r, t, mesh, gl = self.handed()
        poked = []
        r.ship_due = ShipDue(poked.append)
        cfg = AgentConfig(name="reviewer", key="k2", harness="claude", profile_dir=self.agent.profile_dir,
                          repos=self.agent.repos, env=self.agent.env)
        rev = AgentRunner(self.cfg, cfg, Store(self.root / "state" / "r.sqlite"), mesh=FakeMesh([]),
                          adapter=self.adapter)
        self._runners.append(rev)
        rev.ship_due, rev.lanes, r.lanes = r.ship_due, [r, rev], [r, rev]
        a = rev.store.create("reviewer", t["id"], "claude", "task 1", mode="review")
        rev._release_gate(a, "launch-probe-denied")                 # not a turn end: nobody is told
        self.assertEqual((r.ship_due.due(self.agent.name), poked), ([], []))
        rev._release_gate(a, "turn-end")
        self.assertEqual((r.ship_due.due(self.agent.name), poked), ([t["id"]], [[self.agent.name]]))
        r._ship_due_pass()
        self.parked(r)
        self.assertEqual(len(mesh.declared), 1)

    def test_an_unconfirmed_release_tells_the_author_only_once_confirmed(self):
        import sys
        from mesh_runner.config import AgentConfig
        from mesh_runner.runner import AgentRunner, ShipDue
        from mesh_runner.store import Store
        r, t, mesh, gl = self.handed()
        r.ship_due = ShipDue()
        # mock: external boundary — the operator's end hook answers without contacting a live writer service.
        answer = self.root / "release-confirmation"
        answer.write_text("RELEASE_CONFIRMED=0\n")
        cfg = AgentConfig(name="reviewer", key="k2", harness="claude", profile_dir=self.agent.profile_dir,
                          repos=self.agent.repos, env=self.agent.env,
                          turn_end_command=[sys.executable, "-c",
                                            "import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text())",
                                            str(answer)])
        rev = AgentRunner(self.cfg, cfg, Store(self.root / "state" / "r.sqlite"), mesh=FakeMesh([]),
                          adapter=self.adapter)
        self._runners.append(rev)
        rev.ship_due, rev.lanes = r.ship_due, [r, rev]
        a = rev.store.create("reviewer", t["id"], "claude", "task 1", mode="review")
        rev.store.mark("reviewer", t["id"], "gate", '{"RES_ID": "r1", "RES_ADMITTED": "1"}')
        rev._release_gate(a, "turn-end")
        self.assertEqual(r.ship_due.due(self.agent.name), [])     # the writer slot is still taken
        pending = rev._pending_releases(t["id"])
        self.assertEqual(len(pending), 1)
        pending[0]["next_at"] = soon(-1).isoformat()
        rev._save_pending(t["id"], pending)
        answer.write_text("RELEASE_CONFIRMED=1\n")
        rev.retry_gate_releases()
        self.assertEqual(r.ship_due.due(self.agent.name), [t["id"]])
        self.assertEqual(rev._pending_releases(t["id"]), [])

    def test_a_hand_back_event_makes_the_card_due_for_the_lane_it_names(self):
        from types import SimpleNamespace as NS
        from mesh_runner.runner import Runner, ShipDue, TaskOwners
        run = Runner.__new__(Runner)
        run._wake_gen, run._task_owner = {}, TaskOwners()
        run.agents = [NS(agent=NS(name=n), agent_id=i) for n, i in (("a", "id-a"), ("b", "id-b"))]
        run.ship_due = ShipDue(run.wake)
        run.wake_event("task.assigned", {"task_id": "t1", "assignee_id": "id-a", "author_id": "id-b"})
        run.wake_event("comment.created", {"task_id": "t2", "assignee_id": "id-a"})   # a comment is no hand-back
        self.assertEqual((run.ship_due.due("a"), run.ship_due.due("b")), (["t1"], []))
