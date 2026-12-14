"""Wake conditions for waiting attempts.

A wait ends when its own condition is met, or earlier when somebody other than
the agent writes on the task: a reviewer's verdict or a lead's answer must not
sit behind a timer.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import hashlib
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

from . import observation_budget as budget
from . import progress
from .coalesced_http import SafeRedirectHandler
from .mesh import MeshClient, MeshError
from .outcome import mr_merged_wait
from .selection import AMBIGUOUS, CLOSED, StatusCategories, _read_unique_elsewhere, parse_time, satisfied

log = logging.getLogger("mesh_runner")

PIPELINE_DONE = {"success", "failed", "canceled", "cancelled", "skipped", "manual"}
# A job's final states (``manual``: it starts only by hand) and every state GitLab gives a job.
JOB_FINAL = frozenset({"success", "failed", "canceled", "skipped", "manual"})
JOB_STATES = JOB_FINAL | {"cancelled", "created", "pending", "running", "preparing",
                          "waiting_for_resource", "scheduled", "canceling", "waiting_for_callback"}
# A job that is moving on its own (queued, running, delayed, stopping). ``created`` is not: it waits
# for the jobs before it, and behind a ``manual`` one it waits for a person.
JOB_ACTIVE = JOB_STATES - JOB_FINAL - {"cancelled", "created"}
JOB_PAGES = 10                 # 1000 jobs: past that a pipeline is not one a wait names jobs in
# Queue and run states of an unfinished pipeline. For ``until=change`` they are ONE phase: a hop
# between them on the same commit and pipeline (pending -> running) is not news to an agent that
# waits for the pipeline to settle or to move to another commit/pipeline.
PIPELINE_IN_PROGRESS = frozenset({"created", "waiting_for_resource", "preparing", "pending", "running", "scheduled"})
PIPELINE_STATES = PIPELINE_DONE | PIPELINE_IN_PROGRESS
NO_PIPELINE_GRACE = dt.timedelta(minutes=15)    # a push takes a moment to get its pipeline


# GitHub Actions run -> the status vocabulary of a GitLab pipeline.
RUN_STATUSES = {"queued": "pending", "requested": "pending", "pending": "pending",
                "in_progress": "running", "waiting": "waiting_for_resource"}
RUN_CONCLUSIONS = {"success": "success", "neutral": "success", "failure": "failed", "timed_out": "failed",
                   "startup_failure": "failed", "cancelled": "canceled", "stale": "canceled",
                   "skipped": "skipped", "action_required": "manual"}


_PROVIDER = re.compile(r"^(github|gitlab):")


TRACE_RANGE = 64 * 1024        # Ф1: how much of a failed job's log end is asked for
TRACE_MAX = 4 * 1024 * 1024    # a server that ignores the range: past this the tail is not read
TRACE_LINES = 25               # lines of that tail the woken session gets
TRACE_CHARS = 2000
FAILED_LISTED = 5
_TRACE_NOISE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]|section_(?:start|end):\d+:[^\r\n]*?(?=\r|\n|$)|\r")

# Per-attempt timeout and transient retry delays for idempotent VCS GETs (GitHub / GitLab).
# Normal RTT is <1s; a 12s per-attempt cap with (1s, 3s) backoff fits inside the 45s wake
# observation budget (12 + 1 + 12 + 3 + 12 = 40s) and recovers from single-socket stalls/resets.
VCS_TIMEOUT = 12.0
VCS_RETRY_DELAYS = (1.0, 3.0)
_VCS_RETRY_HTTP = frozenset({502, 503, 504})


_vcs_opener: urllib.request.OpenerDirector | None = None


def _vcs_open(req: urllib.request.Request, timeout: float):
    """The stock ``urllib.request.urlopen`` (environment proxies, safe redirects, certificate checks)
    over connections the observation watchdog can shut."""
    global _vcs_opener
    if _vcs_opener is None:
        _vcs_opener = urllib.request.build_opener(
            SafeRedirectHandler(),
            budget.GuardedHTTPHandler(),
            budget.GuardedHTTPSHandler(),
        )
    return _vcs_opener.open(req, timeout=timeout)


def _vcs_read(req: urllib.request.Request, stage: str, *, max_bytes: int | None = None) -> bytes:
    """One idempotent VCS GET with bounded per-attempt timeout and transient retry inside the
    active observation budget (mirroring MeshClient GET retry discipline)."""
    delays = list(VCS_RETRY_DELAYS)
    while True:
        progress.beat()
        timeout = budget.cap(VCS_TIMEOUT, "GET", stage)
        try:
            with budget.urlopen(_vcs_open, req, timeout) as r:
                return budget.read(r, max_bytes)
        except Exception as e:
            if isinstance(e, budget.Exhausted):
                raise
            retryable = budget.classify(e) in ("timeout", "transport") or (
                isinstance(e, urllib.error.HTTPError) and e.code in _VCS_RETRY_HTTP
            )
            if retryable and delays and budget.sleep_allowed(delays[0]):
                time.sleep(delays.pop(0))
                continue
            raise


def split_provider(target: str) -> tuple[str, str]:
    """(provider, target without the selector): ``github:org/repo!N`` -> ("github", "org/repo!N");
    a bare target -> ("", target) and keeps the configured-allowlist inference."""
    m = _PROVIDER.match(target)
    return (m[1], target[m.end():]) if m else ("", target)


class ProviderUnavailable(ValueError):
    """An explicit ``github:`` target while no GitHub is configured (never read from GitLab)."""


@dataclass
class GitHub:
    """Reads a GitHub pull request as the merge-request dict the wait evaluators already
    understand (``state`` opened/merged/closed, ``sha``, ``merge_commit_sha``, ``labels``,
    ``target_branch``), and a GitHub Actions run as the pipeline dict (``id``, ``sha``, ``ref``,
    ``status`` in GitLab's vocabulary), so ``mr:`` / ``merge:`` / ``pipeline:`` waits on a GitHub
    target need no second code path."""
    token: str = ""
    api_url: str = "https://api.github.com"
    orgs: tuple = ()

    def __repr__(self) -> str:
        return f"GitHub({self.api_url!r})"

    def owns(self, target: str) -> bool:
        """True for ``org/repo!N`` (pull request) and ``org/repo#N`` (Actions run) whose org (or
        full org/repo) is configured as GitHub-hosted. One repo can be listed alone, because the
        same org may also exist on GitLab."""
        provider, target = split_provider(target)
        if provider:
            return provider == "github"
        project = re.split(r"[!#]", target, maxsplit=1)[0]
        return any(project == o or project.startswith(o.rstrip("/") + "/") for o in self.orgs)

    def get(self, path: str) -> dict:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "mesh-runner",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(f"{self.api_url.rstrip('/')}/{path}", headers=headers)
        return json.loads(_vcs_read(req, f"vcs/github/{path}"))

    def get_mr(self, target: str) -> dict:
        project, number = split_provider(target)[1].rsplit("!", 1)
        pr = self.get(f"repos/{project}/pulls/{number}")
        state = "merged" if pr.get("merged") or pr.get("merged_at") else \
            ("closed" if pr.get("state") == "closed" else "opened")
        head = pr.get("head") or {}
        return {"state": state, "sha": head.get("sha") or "", "merged_at": pr.get("merged_at"),
                "closed_at": pr.get("closed_at"), "updated_at": pr.get("updated_at"),
                "merge_commit_sha": pr.get("merge_commit_sha") if state == "merged" else None,
                "target_branch": (pr.get("base") or {}).get("ref"),
                "labels": [l.get("name") for l in pr.get("labels") or [] if isinstance(l, dict)],
                "head_pipeline": None, "web_url": pr.get("html_url")}

    def get_run(self, target: str) -> dict:
        """A GitHub Actions run as a GitLab pipeline row. ``finished_at`` is the run's last update
        once it is completed: a re-run moves it, as a retried GitLab pipeline moves its own."""
        project, run_id = split_provider(target)[1].rsplit("#", 1)
        run = self.get(f"repos/{project}/actions/runs/{run_id}")
        status, conclusion = run.get("status"), run.get("conclusion")
        if status == "completed":
            if conclusion not in RUN_CONCLUSIONS:
                raise ValueError(f"unknown GitHub run conclusion {conclusion!r}")
            mapped = RUN_CONCLUSIONS[conclusion]
        elif status in RUN_STATUSES:
            mapped = RUN_STATUSES[status]
        else:
            raise ValueError(f"unknown GitHub run status {status!r}")
        return {"id": run.get("id"), "sha": run.get("head_sha"), "ref": run.get("head_branch"),
                "status": mapped, "created_at": run.get("created_at"), "updated_at": run.get("updated_at"),
                "finished_at": run.get("updated_at") if status == "completed" else None,
                "web_url": run.get("html_url")}


@dataclass
class GitLab:
    base_url: str
    token: str
    github: "GitHub | None" = None

    def __repr__(self) -> str:
        return f"GitLab({self.base_url!r})"

    def get(self, path: str) -> dict:
        if not self.base_url:                  # GitHub-only configuration: no GitLab to read
            raise ValueError("no [gitlab] base_url configured")
        req = urllib.request.Request(f"{self.base_url.rstrip('/')}/api/v4/{path}",
                                     headers={"PRIVATE-TOKEN": self.token})
        return json.loads(_vcs_read(req, f"vcs/gitlab/{path}"))

    @staticmethod
    def project(path: str) -> str:
        return urllib.parse.quote(path, safe="")

    def latest_branch_push(self, project: str, branch: str) -> dict | None:
        """The latest visible push event for this branch, within a bounded project history."""
        for page in range(1, 4):
            rows = self.get(f"projects/{self.project(project)}/events?action=pushed&sort=desc&per_page=100&page={page}")
            if not isinstance(rows, list):
                return None
            for row in rows:
                push = row.get("push_data") or {}
                if push.get("ref_type") == "branch" and push.get("ref") == branch:
                    return row
            if len(rows) < 100:
                break
        return None

    def github_owns(self, target: str) -> bool:
        """Explicit ``github:`` always selects GitHub (and fails closed when none is configured);
        explicit ``gitlab:`` never does; a bare target follows the configured allowlist."""
        provider = split_provider(target)[0]
        if provider == "github":
            if self.github is None:
                raise ProviderUnavailable("github: target but no [github] section is configured")
            return True
        if provider == "gitlab":
            return False
        return self.github is not None and self.github.owns(target)

    def host(self, target: str) -> str:
        """The host a CI/MR target is read from: github.com for a GitHub-hosted repo, else GitLab's."""
        try:
            owned = self.github_owns(target)
        except ProviderUnavailable:
            return "github.com (not configured)"
        if owned:
            host = urllib.parse.urlsplit(self.github.api_url).hostname or "github.com"
            return "github.com" if host == "api.github.com" else host
        return urllib.parse.urlsplit(self.base_url).hostname or self.base_url or "GitLab"

    def get_pipeline(self, target: str) -> dict:
        if self.github_owns(target):
            return self.github.get_run(target)
        project, pid = split_provider(target)[1].rsplit("#", 1)
        return self.get(f"projects/{self.project(project)}/pipelines/{pid}")

    def pipeline_status(self, target: str) -> str:
        return self.get_pipeline(target).get("status", "")

    def get_job(self, project: str, job_id: int) -> dict:
        """One exact GitLab job attempt; never select a newer retry by name."""
        return self.get(f"projects/{self.project(project)}/jobs/{job_id}")

    def pipeline_has_active_jobs(self, target: str) -> bool:
        """True while any job of the pipeline is queued or running (a pipeline can read
        ``canceled`` for a moment with jobs still winding down)."""
        if self.github_owns(target):
            return self.github.get_run(target)["status"] in PIPELINE_IN_PROGRESS
        project, pid = split_provider(target)[1].rsplit("#", 1)
        scopes = "&".join(f"scope[]={s}" for s in sorted(PIPELINE_IN_PROGRESS))
        return bool(self.get(f"projects/{self.project(project)}/pipelines/{pid}/jobs?{scopes}&per_page=1"))

    def pipeline_job_attempts(self, target: str) -> list[dict]:
        """Include retried jobs so a pinned attempt survives later provider retries."""
        return self.pipeline_jobs(target, include_retried=True)

    def pipeline_jobs(self, target: str, *, include_retried: bool = False) -> list[dict]:
        """The jobs of pipeline ``target`` (latest tries by default, or history when requested).
        A GitHub run has no per-job reads here: a ``jobs=`` wait on one is refused."""
        if self.github_owns(target):
            raise ValueError("jobs= waits read GitLab pipeline jobs; a GitHub run has none")
        project, pid = split_provider(target)[1].rsplit("#", 1)
        rows: list[dict] = []
        for page in range(1, JOB_PAGES + 1):
            retries = "&include_retried=true" if include_retried else ""
            batch = self.get(f"projects/{self.project(project)}/pipelines/{pid}/jobs?per_page=100&page={page}{retries}")
            if not isinstance(batch, list):
                raise ValueError("pipeline jobs unreadable")
            rows += batch
            if len(batch) < 100:
                return rows
        raise ValueError("pipeline jobs incomplete: page limit reached")

    def job_trace_tail(self, target: str, job_id: int) -> str:
        """The end of a job's log (Ф1). Asks for the last 64 KiB; a server that ignores the range
        and sends a log over 4 MiB gives '' rather than its beginning."""
        project = split_provider(target)[1].rsplit("#", 1)[0]
        path = f"projects/{self.project(project)}/jobs/{int(job_id)}/trace"
        req = urllib.request.Request(f"{self.base_url.rstrip('/')}/api/v4/{path}",
                                     headers={"PRIVATE-TOKEN": self.token, "Range": f"bytes=-{TRACE_RANGE}"})
        body = _vcs_read(req, f"vcs/gitlab/{path}", max_bytes=TRACE_MAX + 1)
        if len(body) > TRACE_MAX:
            return ""
        return body.decode("utf-8", "replace")

    def pipeline_bridges(self, target: str) -> list[dict]:
        """Downstream (trigger) jobs of a GitLab pipeline: they are not in ``pipeline_jobs``."""
        project, pid = split_provider(target)[1].rsplit("#", 1)
        rows: list[dict] = []
        for page in range(1, JOB_PAGES + 1):
            batch = self.get(f"projects/{self.project(project)}/pipelines/{pid}/bridges?per_page=100&page={page}")
            if not isinstance(batch, list) or any(
                    not isinstance(row, dict) or type(row.get("id")) is not int
                    or row["id"] <= 0 or not isinstance(row.get("name"), str)
                    or not row["name"] or row.get("status") not in JOB_STATES for row in batch):
                raise ValueError("pipeline bridges unreadable")
            rows += batch
            if len(batch) < 100:
                return rows
        raise ValueError("pipeline bridges incomplete: page limit reached")

    def pipeline_of_sha(self, project: str, sha: str) -> dict | None:
        """The newest pipeline GitLab ran on commit ``sha`` of ``project``, or None."""
        rows = self.get(f"projects/{self.project(project)}/pipelines?sha={urllib.parse.quote(sha)}"
                        "&order_by=id&sort=desc&per_page=1")
        return rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else None

    def newer_pipeline(self, target: str, row: dict | None = None) -> dict | None:
        """The latest pipeline of the same ref that is newer than ``target``, or None (always None
        for a GitHub run: the runs of a branch are not listed)."""
        if self.github_owns(target):
            return None
        project, pid = split_provider(target)[1].rsplit("#", 1)
        row = row if row is not None else self.get_pipeline(target)
        ref = row.get("ref")
        if not ref:
            return None
        rows = self.get(f"projects/{self.project(project)}/pipelines?ref={self.project(str(ref))}"
                        "&order_by=id&sort=desc&per_page=5")
        newer = [r for r in rows if isinstance(r, dict) and type(r.get("id")) is int and r["id"] > int(pid)]
        return newer[0] if newer else None

    def pipeline_event(self, target: str, last: dict) -> str:
        """Wake on a settled status that differs from the one seen when the wait
        began: re-waiting on a pipeline still in `manual` must not loop."""
        status = self.pipeline_status(target)
        if status in PIPELINE_DONE and status != last.get("pipeline"):
            baseline_known = last.get("pipeline") in PIPELINE_STATES
            last["pipeline"] = status
            if baseline_known:
                last["ci_progress"] = ci_delivery_key(target, int(target.rsplit("#", 1)[1]))
            return f"pipeline {target} finished: {status}"
        if status not in PIPELINE_DONE:
            last["pipeline"] = status
        return ""

    def mr_head_key(self, target: str) -> str:
        project, iid = split_provider(target)[1].rsplit("!", 1)
        head = self.get(f"projects/{self.project(project)}/merge_requests/{iid}").get("head_pipeline") or {}
        return f"{head.get('id')}:{head.get('status')}"

    def get_mr(self, target: str) -> dict:
        if self.github_owns(target):
            return self.github.get_mr(target)
        project, iid = split_provider(target)[1].rsplit("!", 1)
        return self.get(f"projects/{self.project(project)}/merge_requests/{iid}")

    def seed(self, kind: str, target: str, now: dt.datetime) -> dict:
        """Wait bookkeeping at the moment the wait is declared: ``seen`` (the
        baseline a later change is measured against) and, when the awaited result
        is already final, ``settled`` (the text that wakes the wait at once).

        Measured on the fleet: waits declared on a pipeline that had already
        failed, or on a merge request whose head pipeline had already passed,
        waited for a change that could never come."""
        if kind == "pipeline":
            status = self.pipeline_status(target)
            out: dict = {"seen": {"pipeline": status}}
            if status == "manual":
                out["settled"] = (f"pipeline {target} was already waiting for a manual job when you "
                                  "declared the wait; it will not move on its own")
            elif status in PIPELINE_DONE:
                out["settled"] = f"pipeline {target} had already finished ({status}) when you declared the wait"
            return out
        mr = self.get_mr(target)
        head = mr.get("head_pipeline") or {}
        key = f"{head.get('id')}:{head.get('status')}"
        out = {"seen": {"mr_pipeline": key, "mr_state": mr.get("state", "")}}
        if mr.get("state") in ("merged", "closed"):
            out["settled"] = f"MR {target} was already {mr['state']} when you declared the wait"
        elif not _on_head(mr, head):
            out["seen"].update(no_pipeline_since=now.isoformat(), no_pipeline_sha=str(mr.get("sha", "")))
        elif head.get("status") == "manual":
            out["settled"] = (f"MR {target}: pipeline {head.get('id')} on the head was already waiting for "
                              "a manual job when you declared the wait; it will not move on its own")
        elif head.get("status") in PIPELINE_DONE:
            out["settled"] = (f"MR {target}: pipeline {head.get('id')} on the head "
                              f"{str(mr.get('sha', ''))[:8]} had already finished ({head.get('status')}) "
                              "when you declared the wait")
        return out

    def mr_event(self, target: str, last: dict, now: dt.datetime | None = None) -> str:
        mr = self.get_mr(target)
        if mr.get("state") in ("merged", "closed"):
            # once per state: a wait declared again on an MR already merged must not
            # wake on every check
            if last.get("mr_state") == mr["state"]:
                return ""
            baseline_known = last.get("mr_state") in {"opened", "locked", "merged", "closed"}
            last["mr_state"] = mr["state"]
            if baseline_known:
                last["ci_progress"] = "mr-state:" + target
            return f"MR {target} is {mr['state']}"
        last["mr_state"] = mr.get("state", "")
        head = mr.get("head_pipeline") or {}
        key = f"{head.get('id')}:{head.get('status')}"
        baseline_known = _known_pipeline_key(last.get("mr_pipeline"))
        if head.get("status") in PIPELINE_DONE and key != last.get("mr_pipeline"):
            last["mr_pipeline"] = key
            last.pop("no_pipeline_since", None)
            if baseline_known and _on_head(mr, head) and type(head.get("id")) is int and head["id"] > 0:
                last["ci_progress"] = ci_delivery_key(target, head["id"])
            return f"MR {target}: pipeline {head.get('id')} {head.get('status')} on {str(mr.get('sha', ''))[:8]}"
        now = now or dt.datetime.now(dt.timezone.utc)
        if _on_head(mr, head):
            # A failed/empty seed can recover a baseline from a later valid read.
            # The first terminal read still wakes, but cannot prove a transition.
            if not baseline_known and _known_pipeline_key(key):
                last["mr_pipeline"] = key
            last.pop("no_pipeline_since", None)
            return ""
        # the head commit has no pipeline (pushed with ci.skip, or CI did not trigger):
        # nothing will come; after a grace for a slow trigger, say so
        sha = str(mr.get("sha", ""))
        since = parse_time(last.get("no_pipeline_since"))
        if since is None or last.get("no_pipeline_sha", sha) != sha:
            # the grace runs per head commit: a new push gets its own
            last.update(no_pipeline_since=now.isoformat(), no_pipeline_sha=sha)
            return ""
        if now - since >= NO_PIPELINE_GRACE and last.get("no_pipeline_told") != str(mr.get("sha", "")):
            last["no_pipeline_told"] = str(mr.get("sha", ""))
            return (f"MR {target}: the head {str(mr.get('sha', ''))[:8]} has no pipeline "
                    f"{int((now - since).total_seconds() // 60)} min after the wait began "
                    "(pushed with ci.skip / SKIP_CI?); start one or change the wait")
        return ""


def _known_pipeline_key(key: str | None) -> bool:
    pid, _, status = str(key or "").partition(":")
    return bool(re.fullmatch(r"[1-9][0-9]*", pid)) and status in PIPELINE_STATES


def _on_head(mr: dict, head: dict) -> bool:
    """The MR's head pipeline belongs to its current head commit. A merged-results
    pipeline runs on a merge ref whose sha is not the head's: GitLab only makes it
    the head pipeline for the current head, so it counts."""
    if not head or not mr.get("sha"):
        return False
    if str(head.get("ref", "")).startswith("refs/merge-requests/") and str(head.get("ref", "")).endswith(
            ("/merge", "/train")):
        return True
    return str(head.get("sha", "")) == str(mr.get("sha"))


def _after(value: str | None, since: dt.datetime) -> bool:
    at = parse_time(value)
    return at is not None and at > since


def changed_since(gitlab, kind: str, target: str, since: dt.datetime,
                  echo: dt.timedelta = dt.timedelta(0)) -> str:
    """What happened to a merge request or pipeline after ``since``, by GitLab's own
    timestamps ('' = nothing). Stateless: no baseline is needed, so a restart or a
    wait that was never registered loses nothing. A merge, a close or a new head
    pipeline must come ``echo`` after ``since``: one right after the agent's last word
    is the echo of its own merge or push."""
    if kind == "pipeline":
        p = gitlab.get_pipeline(target)
        if p.get("status") in PIPELINE_DONE and _after(p.get("finished_at") or p.get("updated_at"), since):
            return f"pipeline {target} finished: {p['status']}"
        return ""
    mr = gitlab.get_mr(target)
    for state, field in (("merged", "merged_at"), ("closed", "closed_at")):
        if mr.get("state") == state and _after(mr.get(field) or mr.get("updated_at"), since + echo):
            return f"MR {target} was {state}"
    head = mr.get("head_pipeline") or {}
    sha = str(mr.get("sha") or head.get("sha") or "")[:8]
    if head.get("status") in PIPELINE_DONE and _after(head.get("finished_at") or head.get("updated_at"), since):
        return f"MR {target}: pipeline {head.get('id')} {head['status']} on {sha}"
    if _after(head.get("created_at"), since + echo):
        return f"MR {target}: new head {sha} (pipeline {head.get('id')} {head.get('status')})"
    return ""


GITLAB_MR_URL = re.compile(r"^https?://([^/]+)/(.+?)/-/merge_requests/(\d+)")


def gitlab_mr_targets(links: list[dict], base_url: str) -> list[str]:
    """``group/project!iid`` of every linked merge request on this GitLab."""
    host = urllib.parse.urlsplit(base_url).netloc
    out = []
    for link in links:
        m = GITLAB_MR_URL.match(str(link.get("url") or ""))
        if m and m[1] == host and f"{m[2]}!{m[3]}" not in out:
            out.append(f"{m[2]}!{m[3]}")
    return out


CARD_MR_MERGED = "card_mr_merged:"     # delivery mark: the merged MR set of a card target already told


def target_mr_merged(mesh, gitlab, target: dict, wait: dict, delivery_reader=None) -> str:
    """A plain card WAIT (no typed condition, not a question to the target's holder) waits for the
    target's code: it ends when the target's merge requests are merged, not when somebody closes the
    card hours later (2026-11-16: 6 of 25 live card waits, ~45 h, sat behind an already merged MR).

    Mesh's own link states pick the moment (no GitLab read while an MR is open); every linked merge
    request is then confirmed in that state by GitLab itself. Every linked MR must be settled
    (merged or closed) with at least one merged; an open one, a target without merge requests, an
    unreadable link set, a disagreeing GitLab, no GitLab observer at all, or a merge request this
    GitLab does not hold (another forge or host: nothing confirms it) leave the wait to the target's
    ordinary closing. Mesh's link state alone never ends the wait.

    Told once per merged set: the set goes into ``wait["ci_observation"]`` and the runner commits it
    as a delivery mark with the wake, so a wait re-declared on the same target afterwards waits for
    the closing (or a newly merged MR) instead of waking again."""
    tid = str(target.get("id") or "")
    if not tid or wait.get("card_condition") or wait.get("watch_comments_by"):
        return ""
    if gitlab is None:
        return ""                          # no observer to confirm a merge: the ordinary closing decides
    try:
        links = [link for link in mesh.vcs_links(tid)
                 if link.get("link_type") in ("pr", "pull_request", "merge_request")]
        states = {str(link.get("url") or link.get("external_id") or ""): str(link.get("status") or "")
                  for link in links}
        if not states or "" in states or any(state not in ("merged", "closed") for state in states.values()):
            return ""
        merged = sorted(url for url, state in states.items() if state == "merged")
        if not merged:
            return ""
        key = CARD_MR_MERGED + tid
        value = " ".join(merged)
        if delivery_reader is not None and str(delivery_reader(key) or "") == value:
            return ""
        shown = []
        for link in links:
            url = str(link.get("url") or link.get("external_id") or "")
            ref = gitlab_mr_targets([link], getattr(gitlab, "base_url", ""))
            if not ref:
                return ""                  # a merge request this GitLab does not hold: nothing confirms it
            row = gitlab.get_mr(ref[0])
            if not isinstance(row, dict) or row.get("state") != states[url]:
                return ""                  # Mesh ahead of or behind GitLab: the next check decides
            if states[url] == "merged":
                shown.append(ref[0])
    except Exception as e:                 # noqa: BLE001 - the ordinary closing still ends this wait
        log.debug("card #%s merge request read failed: %r", tid[:8], e)
        return ""
    wait["ci_observation"] = {"key": key, "value": value}
    return (f"the merge request of task #{tid[:8]} is merged ({', '.join(shown)}); the card itself is still "
            "open. Its code is in: continue the work that waited for it. If you need more than the code "
            "(its deploy, its acceptance), wait for that condition (wait_for on=card target_condition="
            "deployed|accepted|shipped), not for the card's closing")


def vcs_event(links: list[dict], since: dt.datetime, echo: dt.timedelta = dt.timedelta(0)) -> str:
    """A change Mesh recorded on the task's VCS links after ``since`` ('' = none): a
    link added (a new MR, commit or branch), an MR merged or closed, its pipeline
    finished. Mesh stamps these from provider webhooks, a moment after the fact: a
    link or a state stamped within ``echo`` of ``since`` is the agent's own last
    push or merge arriving, not news."""
    for link in links:
        what = link.get("title") or link.get("url") or link.get("external_id") or "a link"
        kind = "MR" if link.get("link_type") in ("pr", "pull_request") else (link.get("link_type") or "link")
        if link.get("status") in ("merged", "closed") and _after(link.get("status_synced_at"), since + echo):
            return f"{kind} {what} was {link['status']}"
        if link.get("pipeline_status") in PIPELINE_DONE and _after(link.get("pipeline_updated_at"), since + echo):
            return f"{kind} {what}: pipeline {link['pipeline_status']}"
        if _after(link.get("created_at"), since + echo):
            return f"{kind} linked: {what}"
    return ""


SYSTEM_AUTHOR = "00000000-0000-0000-0000-000000000000"


def is_foreign(c: dict, agent_id: str) -> bool:
    """Written by someone who can tell the agent something: not the agent, not a
    runner note, not Mesh's own automation (gate armed / gate cleared notices).
    Measured: a "gate armed" notice woke a decision wait before the human answered."""
    author = c.get("author_id") or (c.get("author") or {}).get("id")
    body = c.get("body") or ""
    if not author or author == agent_id or author == SYSTEM_AUTHOR:
        return False
    if c.get("author_type") == "system" or c.get("auto_summary"):
        return False
    return not body.startswith("[runner]")


def is_human_comment(c: dict) -> bool:
    """Whether a foreign comment carries positive human attribution.

    Mesh sets ``author_type`` to ``"user"`` for people and ``"agent"``/``"bot"``/``"system"``
    for automated actors. Missing or unknown ``author_type`` fails closed (False) so untyped
    or automated notes cannot wake a blocking wait under a standing ``human_gate``."""
    author_type = c.get("author_type") or (c.get("author") or {}).get("type")
    return bool(author_type) and str(author_type).casefold() in ("user", "human")


def foreign_comments(comments: list[dict], agent_id: str, since: dt.datetime) -> list[dict]:
    """Every foreign comment after ``since``, oldest first."""
    out = []
    for c in reversed(comments):
        at = parse_time(c.get("created_at"))
        if at is None or at <= since:
            break
        if is_foreign(c, agent_id):
            out.append(c)
    return out[::-1]


def foreign_comment(comments: list[dict], agent_id: str, since: dt.datetime) -> dict | None:
    """Newest comment after ``since`` written by anyone but the agent itself."""
    found = foreign_comments(comments, agent_id, since)
    return found[-1] if found else None


def own_card_comment_event(comments: list[dict], wait: dict, agent_id: str, now: dt.datetime,
                           comment_wake: str = "all", agent_name="", always_from=()) -> str:
    """Wake text of a foreign comment on the waiting card itself, '' when none may wake it.

    For a card WAIT whose target observation is held by its formal edges (an open typed edge, an
    unreadable or ambiguous edge set): what is held is the TARGET's event (closed, shipped, a
    watched comment there). A comment on the waiting card is news for its own agent, the same as
    on any card wait: under ``comment_wake = "addressed"`` it passes ``wakes_on_comment`` (an
    @-mention, a person, an always-from author), so a question another agent delivered here with
    ``@<lane>`` wakes it and an unaddressed note by another agent still does not."""
    since = parse_time(wait.get("since")) or now
    foreign = foreign_comments(comments, agent_id, since)
    if comment_wake == "addressed":
        foreign = [x for x in foreign if wakes_on_comment(x, wait, agent_name, always_from)]
    if not foreign:
        return ""
    c = foreign[-1]
    who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
    return f"{who} commented: {(c.get('body') or '')[:300]}"


ANSWER_MARKER = re.compile(r"^\s*(?:[✅*_>\s]*)(?:answer|decision|ответ|решение)\s*[:：]", re.I | re.M)


def answers_wait(c: dict, wait: dict) -> bool:
    """A comment is the answer to a decision/blocking wait only when the addressee wrote it
    (``handle``) or it carries an explicit answer marker. Anyone else's remark wakes the
    agent but does not make the wait *met*: the next wait stays idle time, not progress."""
    handle = str(wait.get("handle") or "").lstrip("@").casefold()
    author = {str(v).casefold() for v in (c.get("author_name"), (c.get("author") or {}).get("name"),
                                          c.get("author_id")) if v}
    recipient_id = str(wait.get("recipient_id") or "").casefold()
    if (handle and handle in author) or (recipient_id and recipient_id in author):
        return True
    return bool(ANSWER_MARKER.search(c.get("body") or ""))


# Waits whose own event (a pipeline result, an MR change, a deadline, an answer, the awaited card
# closing, the MR merging) is what the agent sleeps for, so a stranger's remark is the cheapest
# thing to defer. Blocking waits keep waking on every comment: a person's ask is news.
ADDRESSED_FILTERED_KINDS = frozenset({"decision", "pipeline", "mr", "time", "card", "merge"})

_MENTION = re.compile(r"(?<![\w.\-])@([\w\-]+(?:\.[\w\-]+)*)")


def mentions(body: str, name) -> bool:
    """True when ``body`` @-mentions ``name`` anywhere (not only at the start of a line). ``name`` is one
    handle or several: a lane is addressed by its runner name and by its Mesh agent name or slug, and the
    two differ for a lane that runs a Mesh agent under another name (lane ``ops-vc`` runs Mesh agent ``ops`` of
    another workspace): a question delivered on its card as ``@ops`` must wake it."""
    names = (name,) if isinstance(name, str) or name is None else tuple(name)
    wanted = {str(n or "").lstrip("@").casefold() for n in names} - {""}
    return bool(wanted) and any(h.casefold() in wanted for h in _MENTION.findall(body or ""))


def wakes_on_comment(c: dict, wait: dict, agent_name, always_from=()) -> bool:
    """Whether a foreign comment may end ``wait`` early under ``comment_wake = "addressed"``.

    Only a comment provably written by another agent (``author_type == "agent"``) is ever
    held back, and only on pipeline/MR/time/decision/card/merge waits (a card wait ends when the
    awaited card closes or ships, a merge wait when the MR merges or closes: neither is a comment).
    Always wakes: a person's comment (or one whose author kind is not stated), an @-mention of the
    waiting agent, an author the operator listed in ``comment_wake_always_from`` unless the comment
    opens with an FYI marker (``is_fyi``: it asks nothing, so authorship alone does not wake), and
    on a decision wait the addressee or an explicit answer marker (``answers_wait``). A held-back
    comment is not lost: the agent reads every comment since its previous turn when the wait ends
    for its own reason."""
    if wait.get("kind") not in ADDRESSED_FILTERED_KINDS:
        return True
    if c.get("author_type") != "agent":
        return True
    if mentions(c.get("body") or "", agent_name):
        return True
    who = str(c.get("author_name") or (c.get("author") or {}).get("name") or "").casefold()
    if who and who in {str(x).casefold() for x in always_from} and not is_fyi(c.get("body") or ""):
        return True
    return wait.get("kind") == "decision" and answers_wait(c, wait)


# A comment that opens with an answer word, colon or no colon: «Answer: ...», «Ответ на запрос ...»,
# «Решение Ray: ...», «[decision-answer] ...». Measured: addressees answer this way far more often
# than with the strict ``Answer:`` form, and those answers carry no @-mention.
ANSWER_LEAD = re.compile(r"^[\s*_>#\[\]✅:\-]*(?:decision-answer|answer|ответ|решение|decision)\b", re.I)


# A comment that only informs: it opens with FYI («FYI», «**FYI», «[FYI]», «fyi:»), or its first
# bold or heading line carries «(FYI ...)» like «**Combined handback (FYI, same grant).**».
# Cross-posted handbacks and notes look like this and ask the reader nothing.
FYI_LEAD = re.compile(r"^[\s*_>#\[\](){}:\-]*fyi\b", re.I)
_FYI_MARKED_LINE = re.compile(r"^\s*[*_>#]+[^\n]*\(\s*fyi\b", re.I)


def is_fyi(body: str) -> bool:
    """True when ``body`` opens as a pure notification (see ``FYI_LEAD``). Callers check an
    @-mention of the reader first; a mention still wakes."""
    body = body or ""
    if FYI_LEAD.match(body):
        return True
    first = next((ln for ln in body.splitlines() if ln.strip()), "")
    return bool(_FYI_MARKED_LINE.match(first))


def answers_on_source(c: dict, wait: dict, agent_name, always_from=()) -> bool:
    """``decision_wake = "answer"``: whether a foreign comment on the waiting card may end a decision
    wait that has a request card. A person's comment (or one whose author kind is not stated) does;
    so does one by an author in ``comment_wake_always_from``. Another agent's comment does only when
    it @-mentions the waiting agent, carries an answer marker (``ANSWER_MARKER``/``ANSWER_LEAD``) or
    quotes the request card's id. The addressee's plain progress note is none of these."""
    if c.get("author_type") != "agent":
        return True
    body = c.get("body") or ""
    if mentions(body, agent_name) or ANSWER_MARKER.search(body) or ANSWER_LEAD.match(body):
        return True
    who = str(c.get("author_name") or (c.get("author") or {}).get("name") or "").casefold()
    if who and who in {str(x).casefold() for x in always_from}:
        return True
    request = str((wait.get("request") or {}).get("id") or "").casefold()
    return bool(request) and (request in body.casefold() or request[:8] in body.casefold())


def request_answer(mesh: MeshClient, cats: StatusCategories, wait: dict, agent_id: str,
                   since: dt.datetime, closure_only: bool = False) -> tuple[str, bool]:
    """``decision_wake = "answer"``: the wake event for the request card of a decision wait, and
    whether it is the answer itself. A comment on it from a person or from the addressee, or a card
    closed since the wait began (done: answered; cancelled: no answer, but the asker must know).
    ('', False) while it holds or cannot be read: an unreadable request is never an answer."""
    rid = str((wait.get("request") or {}).get("id") or "")
    if not rid or mesh is None:
        return "", False
    try:
        card = mesh.task(rid)
        card = card.get("task", card)
        comments = [] if closure_only else foreign_comments(mesh.comments(rid), agent_id, since)
        closed = cats.category(card) if cats is not None else ""
    except Exception as e:                    # noqa: BLE001 - a read that fails is not an answer
        log.debug("decision request %s: %s", rid[:8], e)
        return "", False
    for c in reversed(comments):
        if c.get("author_type") != "agent" or answers_wait(c, wait):
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            return f"{who} commented on decision request #{rid[:8]}: {(c.get('body') or '')[:300]}", True
    if closed in CLOSED:
        changed = parse_time(card.get("updated_at") or card.get("completed_at"))
        if changed is None or changed > since:
            return f"decision request #{rid[:8]} is {closed}", closed == "done"
    return "", False


def _watched_comment(mesh: MeshClient, target: dict, wait: dict, since: dt.datetime,
                     delivery_reader=None) -> str:
    """A card wait made from a question to the target's own holder (``watch_comments_by``) also
    ends when that holder comments on the target: its handback or verdict is the answer."""
    watch = wait.get("watch_comments_by") or {}
    rid, tid = str(watch.get("id") or ""), str(target.get("id") or "")
    if not rid or not tid:
        return ""
    key = "card_comment_delivery:" + hashlib.sha256(f"{tid}:{rid}".encode()).hexdigest()
    previous = str(delivery_reader(key) or "") if delivery_reader else ""
    cursor = json.loads(previous) if previous else {}
    after = parse_time(cursor.get("at")) if cursor else since
    if after is None:
        raise ValueError("invalid watched-comment delivery cursor")
    seen = set(cursor.get("ids", []))
    name = str(watch.get("name") or "").casefold()
    candidates = []
    for c in mesh.comments(tid):
        at = parse_time(c.get("created_at"))
        if at is None or at < after or (not cursor and at == after):
            continue
        author = c.get("author_id") or (c.get("author") or {}).get("id")
        who = str(c.get("author_name") or (c.get("author") or {}).get("name") or "")
        if author == rid or (name and who.casefold() == name):
            identity = str(c.get("id") or hashlib.sha256(json.dumps(c, sort_keys=True).encode()).hexdigest())
            if at > after or identity not in seen:
                candidates.append((at, identity, who, c.get("body") or ""))
    if not candidates:
        return ""
    at, _, who, body = max(candidates)
    # Coalesce the observed generation, retaining IDs for equal Mesh timestamps.
    ids = seen if at == after else set()
    ids.update(identity for timestamp, identity, _, _ in candidates if timestamp == at)
    wait["card_comment_observation"] = {
        "key": key, "previous": previous,
        "value": json.dumps({"at": at.isoformat(), "ids": sorted(ids)}, sort_keys=True)}
    return f"{who or watch.get('name') or 'the holder'} commented on #{tid[:8]}: {body[:300]}"


def _hours(d: dt.timedelta) -> str:
    h = d.total_seconds() / 3600
    return f"{h:.0f}h" if h >= 1 else f"{d.total_seconds() // 60:.0f} min"


def ci_delivery_key(target: str, pipeline: int, jobs: tuple[str, ...] | list[str] = ()) -> str:
    # MR and pipeline spellings of the same project's observation share memory. A wait on named
    # jobs is a different observation of the same pipeline: it never shares the pipeline's mark.
    project = re.split(r"[!#]", target)[0]
    ident = f"{project}#{pipeline}" + (f" jobs={','.join(jobs)}" if jobs else "")
    return "ci_delivery:" + hashlib.sha256(ident.encode()).hexdigest()


class UnknownJobs(ValueError):
    """A ``jobs=`` wait names jobs the pipeline does not have: it could never complete."""
    def __init__(self, pipeline: int, names: list[str]):
        super().__init__(f"pipeline {pipeline} has no job named {', '.join(names)}")
        self.pipeline, self.names = pipeline, names


def target_jobs_state(gitlab, target: str, pipeline: int, names,
                      pipeline_status: str | None = None) -> tuple[str, str]:
    """(status, identity) of the named jobs of ``pipeline``; see ``named_jobs_state``."""
    status, identity, _statuses = named_jobs_state(gitlab, target, pipeline, names, pipeline_status)
    return status, identity


def _named_job_rows(gitlab, target: str, names, *, history: bool = False) -> list[dict]:
    """Read both GitLab job kinds completely before resolving a requested name.

    Bridge names must identify one trigger, including when a job has the same name.
    The bridges endpoint has no history selector: if an exact attempt disappears,
    the caller must keep waiting rather than substitute the latest retry.
    """
    reader = getattr(gitlab, "pipeline_job_attempts", gitlab.pipeline_jobs) if history else gitlab.pipeline_jobs
    jobs = reader(target)
    bridges_of = getattr(gitlab, "pipeline_bridges", None)
    bridges = bridges_of(target) if bridges_of is not None else []
    for rows in (jobs, bridges):
        if not isinstance(rows, list) or any(
                not isinstance(row, dict) or type(row.get("id")) is not int
                or row["id"] <= 0 or not isinstance(row.get("name"), str)
                or not row["name"] or row.get("status") not in JOB_STATES for row in rows):
            raise ValueError("pipeline jobs unreadable")
    requested = set(names)
    seen = {job["name"] for job in jobs}
    for row in bridges:
        name = row["name"]
        if name in requested and name in seen:
            raise ValueError(f"ambiguous pipeline job name: {name}")
        seen.add(name)
    return jobs + bridges


def ci_attempt_baseline(gitlab, kind: str, target: str, contract: dict,
                        since: str, generation: str) -> dict | None:
    """Bind a newly declared CI wait to the jobs already in flight at its baseline.

    A job that settled between Mesh's registration and this read also qualifies,
    but only with provider timestamps proving that it crossed that baseline.
    Final older jobs never turn a new declaration into a replay permission.
    """
    if getattr(gitlab, "github_owns", lambda _t: False)(target):
        return None
    sha, pid, pipeline_status = ci_observation(gitlab, kind, target)
    if (sha, pid) != (contract["sha"], contract["pipeline"]):
        return None
    project = re.split(r"[!#]", target)[0]
    at = parse_time(since)
    latest = {}
    reader = getattr(gitlab, "pipeline_job_attempts", gitlab.pipeline_jobs)
    rows = (_named_job_rows(gitlab, f"{project}#{pid}", contract["jobs"], history=True)
            if contract.get("jobs") else reader(f"{project}#{pid}"))
    for job in rows:
        if (isinstance(job, dict) and type(job.get("id")) is int and job["id"] > 0
                and isinstance(job.get("name"), str) and job.get("status") in JOB_STATES):
            created = parse_time(job.get("created_at")) or parse_time(job.get("started_at"))
            if at is not None and created is not None and created > at:
                continue                    # an attempt started after this declaration is another wait's
            if job["name"] not in latest or job["id"] > latest[job["name"]]["id"]:
                latest[job["name"]] = job

    def crossed(job):
        created = parse_time(job.get("created_at")) or parse_time(job.get("started_at"))
        if job["status"] in JOB_ACTIVE or (
                job["status"] == "created" and pipeline_status in PIPELINE_IN_PROGRESS):
            return True
        end = parse_time(job.get("finished_at"))
        return at is not None and created is not None and end is not None and created <= at < end

    names = contract.get("jobs")
    if names:
        if any(n not in latest for n in names) or not any(crossed(latest[n]) for n in names):
            return None
    else:
        names = sorted(n for n, j in latest.items() if j.get("allow_failure") is not True and crossed(j))
    if not names:
        return None
    return {"generation": generation, "jobs": {n: latest[n]["id"] for n in names}}


def named_jobs_state(gitlab, target: str, pipeline: int, names,
                     pipeline_status: str | None = None,
                     attempts: dict | None = None,
                     result: dict | None = None, *,
                     required_only: bool = False) -> tuple[str, str, dict[str, str]]:
    """(status, identity, {name: job status}) of the named jobs of ``pipeline``. Status:
    ``running`` while any of them is not final, else ``success`` when all succeeded, else the
    worst final status among them (failed, canceled, skipped, manual). Jobs outside ``names``
    (manual siblings included) do not decide the status. Identity names each job's id, so a
    retried job is a new observation. Raises ``UnknownJobs`` for a name the pipeline has no job
    for; anything unreadable raises too.

    One exception to ``running``: the pipeline is ``manual`` (``pipeline_status``, read by the
    caller), no job of it is moving (``JOB_ACTIVE``) and every unfinished named job is ``created``.
    Those jobs wait behind a manual job and start only after a person plays it, so the status is
    ``manual``: a wait on them would otherwise never wake.

    ``required_only`` evaluates an ordinary wait saved before optional attempts
    were excluded from capture. Read optionality from the exact pinned rows and
    retain the whole identity for the existing generation's delivery receipt.
    Explicitly named jobs always use the default, regardless of optionality.
    """
    project = re.split(r"[!#]", target)[0]
    latest: dict[str, dict] = {}
    active = False
    for job in _named_job_rows(gitlab, f"{project}#{pipeline}", names, history=attempts is not None):
        if not isinstance(job, dict) or type(job.get("id")) is not int or not isinstance(job.get("name"), str):
            continue
        active = active or job.get("status") in JOB_ACTIVE
        if attempts is not None and attempts.get(job["name"]) != job["id"]:
            continue
        if job["name"] not in latest or job["id"] > latest[job["name"]]["id"]:
            latest[job["name"]] = job
    missing = [n for n in names if n not in latest]
    if missing:
        raise UnknownJobs(pipeline, missing)
    named: dict[str, str] = {}
    for n in names:
        status = latest[n].get("status")
        if not isinstance(status, str) or status not in JOB_STATES:
            raise ValueError("job status unavailable")
        named[n] = "canceled" if status == "cancelled" else status
    identity = ",".join(f"{n}={latest[n]['id']}" for n in names)
    if result is not None:
        fields = ('id', 'name', 'stage', 'status', 'failure_reason', 'allow_failure')
        result['jobs'] = [{key: copy.deepcopy(latest[n][key]) for key in fields if key in latest[n]}
                          for n in names]
    statuses = [st for n, st in named.items()
                if not required_only or latest[n].get("allow_failure") is not True]
    unfinished = [st for st in statuses if st not in JOB_FINAL]
    if unfinished:
        if (pipeline_status == "manual" and all(st == "created" for st in unfinished)
                and not active):
            return "manual", identity, named
        return "running", identity, named
    for st in ("failed", "canceled", "skipped", "manual"):
        if st in statuses:
            return st, identity, named
    return "success", identity, named


def jobs_manual_text(named: dict[str, str]) -> str:
    """'job(s) a manual, b blocked behind it' for named jobs that wait for a person."""
    manual = [n for n, st in named.items() if st == "manual"]
    blocked = [n for n, st in named.items() if st == "created"]
    parts = ([f"job(s) {','.join(manual)} manual"] if manual else []) + \
        ([f"job(s) {','.join(blocked)} blocked behind a manual job"] if blocked else [])
    return ", ".join(parts)


class Delivered(str):
    """A stored delivery mark that remembers when it was stored (``at``, ISO time, '' = unknown).
    Compares as the plain string, so every existing equality check keeps working."""
    at: str = ""

    def __new__(cls, value: str, at: str = ""):
        obj = super().__new__(cls, value)
        obj.at = at or ""
        return obj


# A retry of a failed job leaves the pipeline id unchanged; only the terminal timestamp of its
# next settled state differs. The clock of the provider and of the runner may disagree a little.
RETRY_CLOCK_SKEW = dt.timedelta(minutes=2)


def _terminal_generation(head: dict) -> str:
    """The provider's ``finished_at`` of a pipeline row as a UTC ISO string: it moves every time
    the pipeline settles again after a retry and stays put across polls of an unchanged
    terminal state. '' when absent or malformed (the caller then keys without a generation)."""
    raw = head.get("finished_at") if isinstance(head, dict) else None
    if not isinstance(raw, str) or len(raw) > 64 or not _MR_TERMINAL_TIME.fullmatch(raw):
        return ""
    when = parse_time(raw.upper())
    return when.astimezone(dt.timezone.utc).isoformat() if when else ""


def pipeline_host(gitlab, target: str) -> str:
    """The host a pipeline target is read from, for messages; works on any observer."""
    host = getattr(gitlab, "host", None)
    if callable(host):
        return host(target)
    return urllib.parse.urlsplit(str(getattr(gitlab, "base_url", "") or "")).hostname or "GitLab"


def ci_observation(gitlab, kind: str, target: str, row: dict | None = None) -> tuple[str, int, str]:
    """The validated (sha, pipeline id, status) of a CI target; raises on anything unreadable,
    off-head or malformed. One validation for the evaluator and for the checks that send a
    wait back at declaration. ``row``: the target's provider row already read by the caller."""
    return ci_observation_gen(gitlab, kind, target, row)[:3]


def _ci_result_snapshot(kind: str, row: dict) -> dict:
    """Only metadata rendered in a wake, isolated from subsequent provider mutations.

    An aggregate-only observation makes no claim about jobs or downstream pipelines.
    Named-job evaluation supplies exactly the rows that decided its predicate.
    """
    fields = ('id', 'sha', 'status', 'ref', 'web_url')
    head = row.get('head_pipeline') if kind == 'mr' else row
    head = head if isinstance(head, dict) else {}
    pipeline = {key: copy.deepcopy(head[key]) for key in fields if key in head}
    if kind == 'mr':
        pipeline['sha'] = row.get('sha')
    fields = ('state', 'sha', 'web_url', 'merge_commit_sha', 'squash_commit_sha', 'target_branch')
    mr = {key: copy.deepcopy(row[key]) for key in fields if key in row} if kind == 'mr' else {}
    if kind == 'mr':
        mr['head_pipeline'] = copy.deepcopy(pipeline)
    return dict(row=mr, pipeline=pipeline, jobs=[])


def ci_observation_gen(gitlab, kind: str, target: str, row: dict | None = None,
                       result: dict | None = None) -> tuple[str, int, str, str]:
    """``ci_observation`` plus the retry generation (see ``_terminal_generation``) of the head."""
    statuses = PIPELINE_DONE | {"created", "waiting_for_resource", "preparing", "pending", "running", "scheduled"}
    if not gitlab:
        raise ValueError("CI observer unavailable")
    if row is None:
        row = gitlab.get_mr(target) if kind == "mr" else gitlab.get_pipeline(target)
    if not isinstance(row, dict):
        raise ValueError("CI observation unavailable")
    sha = row.get("sha")
    head = row.get("head_pipeline") if kind == "mr" else row
    if (not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)
            or not isinstance(head, dict) or (kind == "mr" and not _on_head(row, head))):
        raise ValueError("CI head unavailable")
    pid, status = head.get("id"), head.get("status")
    if type(pid) is not int or not 0 < pid < 10**12 or status not in statuses:
        raise ValueError("CI pipeline unavailable")
    if kind == "pipeline" and str(pid) != target.rsplit("#", 1)[1]:
        raise ValueError("CI pipeline identity mismatch")
    if result is not None:
        # The provider may move an MR head or retry a job before the READY write.
        # Detail must describe this observation, never a second latest read.
        result.update(_ci_result_snapshot(kind, row))
    return sha, pid, status, _terminal_generation(head)


_MR_PIPELINE_REF = re.compile(r"refs/merge-requests/([1-9][0-9]{0,11})/(head|merge|train)")


def pipeline_merge_request(row: dict | None) -> tuple[str, str]:
    """(merge request iid, reviewed head SHA) a pipeline row tells about itself; '' where unknown.

    A merge request pipeline runs on ``refs/merge-requests/<iid>/head`` (the head commit itself) or
    on ``.../merge`` / ``.../train`` (a merge commit whose SHA is NOT the reviewed head). A branch
    pipeline names no merge request, but its SHA is the commit it ran on."""
    if not isinstance(row, dict):
        return "", ""
    ref, sha = row.get("ref"), row.get("sha")
    sha = sha if isinstance(sha, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha) else ""
    if not isinstance(ref, str) or not ref:
        return "", ""
    m = _MR_PIPELINE_REF.fullmatch(ref)
    if m:
        return m.group(1), (sha if m.group(2) == "head" else "")
    if ref.startswith("refs/"):
        return "", ""
    return "", sha


def manual_next_step(kind: str, target: str, sha: str, row: dict | None, merge_gate: bool) -> str:
    """The way out of a wait on a pipeline blocked on manual jobs, which never reaches success by
    itself. With a merge gate (``merge_command``) the gate starts the post-review jobs once a
    verdict exists and then merges, so the next wait is ``merge:``; without one, the owner arranges
    the review or the authorized manual action. Never suggests another wait on the blocked pipeline:
    measured, agents copied such a hint literally and re-armed the same dead wait."""
    if split_provider(target)[0]:
        merge_gate = False                       # `merge:` has no provider-qualified form
    if kind == "mr":
        project, _, iid = target.rpartition("!")
        head = sha
    else:
        project = target.rsplit("#", 1)[0]
        iid, head = pipeline_merge_request(row)
    iid_s, head_s = iid or "<iid>", head or "<full-head-sha>"
    if merge_gate:
        text = (f"Next step: obtain the review verdict on head {head_s}; once it is SHIP, end with "
                f"`wait_for on=merge project_path={project} mr_iid={iid_s} after_sha={head_s}` and the merge gate starts the "
                "post-review jobs and merges.")
        if not iid:
            text += (" Fill in the merge request number and its full head SHA. If this pipeline belongs "
                     "to no merge request, arrange the required review or authorized manual action instead.")
        return text
    return ("Next step: arrange the required review or authorized manual action. To await the merge "
            f"after that, end with `wait_for on=mr project_path={project} mr_iid={iid_s} until=merged "
            f"after_sha={head_s} after_status=opened`"
            + (" (fill in the merge request number and its full head SHA)." if not (iid and head) else "."))


def red_merge_statuses(merge_gate: bool) -> frozenset[str]:
    """Head statuses on which an MR will not merge as is. A skipped head counts only behind a
    merge gate, which merges on success alone; without one a project may let it merge."""
    base = {"failed", "canceled", "cancelled"}
    return frozenset(base | {"skipped"} if merge_gate else base)


def mr_merge_blocker(row: dict | None) -> str:
    """Why the provider says an open MR cannot merge into its target as is: ``conflict`` (a merge
    conflict, ``has_conflicts`` or ``detailed_merge_status`` ``conflict``) or ``need_rebase`` (the
    project merges fast-forward only and the branch is behind). '' = no such signal, including the
    provider still checking (``unchecked``/``checking``) or a field of an unknown shape."""
    if not isinstance(row, dict):
        return ""
    detailed = row.get("detailed_merge_status")
    if row.get("has_conflicts") is True or detailed == "conflict":
        return "conflict"
    if detailed == "need_rebase":
        return "need_rebase"
    return ""


def blocked_mr_next_step(target: str, cause: str, merge_gate: bool, sha: str = "") -> str:
    """The way out of a wait for the merge of MR ``target`` that will not merge as is: its head is
    red (``cause`` ``red``), it conflicts with its target (``conflict``) or it is behind a target
    that merges fast-forward or semi-linear only (``need_rebase``). The way out is a new head, made
    by merging the target into the branch, never by rewriting it (the merge gate's own rule), so the text never suggests another wait for the
    merge of the current one: measured, agents re-armed that same wait and it parked for good.

    Exception: a branch only behind its target (``need_rebase``) behind a merge gate. The gate
    syncs it itself, once, right before merging, so the author leaves
    the branch alone and arms the merge wait on the current head ``sha``: every sync push of an
    author costs a CI round and a new review."""
    if split_provider(target)[0]:
        merge_gate = False                       # `merge:` has no provider-qualified form
    project, _, iid = target.rpartition("!")
    if cause == "need_rebase" and merge_gate:
        head = sha if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha or "") else "<full-head-sha>"
        return ("Next step: leave the branch as it is and do not sync it yourself (no catch-up merge, "
                "no rebase, no push). The merge gate syncs a branch that is only behind, right before merging, "
                f"and carries the review over. Obtain the review verdict on the current head {head}; once "
                f"it is SHIP, end with `wait_for on=merge project_path={project} mr_iid={iid or '<iid>'} "
                f"after_sha={head}` (not on=mr, "
                "which never runs the gate). If the gate refuses the sync, its refusal wakes you with "
                "the next step.")
    if cause == "red":
        fix = ("open the failed job, fix the cause and push (or retry it once if it is a proven flake), "
               "then obtain the review verdict on the new head")
    elif cause == "conflict":
        fix = ("merge the target branch into the MR branch, resolve the conflicts and push normally (never "
               "rebase or force-push a pushed branch), then have the review cover the merge delta and give "
               "its verdict on the new head")
    else:
        fix = ("merge the target branch into the MR branch and push normally (never rebase or force-push a "
               "pushed branch), then have the review cover the merge delta and give its verdict on the new "
               "head")
    if merge_gate:
        then = (f"once it is SHIP, end with `wait_for on=merge project_path={project} mr_iid={iid or '<iid>'} "
                "after_sha=<full-new-head-sha>` "
                "and the merge gate merges it.")
    else:
        then = "once it is SHIP, arrange the merge of the new head with the project's merge tool."
    return f"Next step: {fix}; {then} Do not wait for this MR to merge again until it has a new head."


def foreign_mr_notice(target: str, what: str, card: str) -> str:
    """Owner notice for a task that only waits on MR ``target``, which belongs to another card
    (``card``: its 8-hex id, '' when the runner found none). ``what`` names the state (a red head, a
    conflict, failed named jobs). The owner's notice says push a fix; told to a waiter as well, it made
    a second session push the same fix into the owner's branch while the owner pushed its own. This
    one names the owner and the wait that follows it, and never asks for a push: the owner makes the
    new head, and a merge wait on the MR declared again after it stands."""
    return f"action required: MR {target} {what}; it will not merge as is. " + foreign_mr_next_step(card, target)


def foreign_mr_next_step(card: str, target: str = "") -> str:
    """Whose MR it is and what a task that only waits on it does next (see ``foreign_mr_notice``);
    also the tail of a declaration send-back on someone else's MR. ``target``: that MR. Its merge is
    the event: a merge wait on it or a stack on its branch, never a wait on the
    owner's card, which closes long after the code merged."""
    wait = f"keep waiting for this MR to merge ({mr_merged_wait(target)}) or stack your branch on its branch"
    if card:
        owner = f"it is the MR of card #{card}"
        step = f"{wait}; work on what does not need it meanwhile"
    else:
        owner = "it is not linked to this card and does not name it"
        step = ("if it is in fact this card's MR, link it to this card (`add_vcs_link`) and declare the "
                f"wait again; otherwise {wait}")
    return (f"This MR is not this task's: {owner}. Its owner makes the new head: do not push, merge or "
            f"rebase its branch from this task. Next step: {step}.")


def manual_pipeline_text(target: str, sha: str, pid: int, row: dict | None, merge_gate: bool,
                         sent_back: bool = False) -> str:
    """Owner notice (``sent_back=False``) or declaration send-back for a wait on pipeline ``target``
    that is blocked on manual jobs."""
    if sent_back:
        head = (f"pipeline {target} is blocked on manual jobs (pipeline {pid}, {sha[:8]}) and will not "
                "reach success by itself, so this wait cannot complete on its own and was sent back. ")
    else:
        head = (f"action required: pipeline {target} on {sha[:8]} is blocked on manual jobs; the success "
                "predicate is not met and this pipeline will not reach success by itself. ")
    return (head + "Do not run jobs or skip a project gate automatically, and do not wait on this "
            "pipeline again while it is manual. " + manual_next_step("pipeline", target, sha, row, merge_gate))


def owner_action_delivered(target: str, sha: str, pid: int, status: str, delivered,
                           generation: str = "") -> bool:
    """The owner notice for this exact head/pipeline/status/retry generation was already delivered
    (read only: nothing is recorded)."""
    return _owner_action_once(target, sha, pid, status, delivered, None, generation) is None


def ci_change_event(gitlab, kind: str, target: str, contract: dict,
                    delivered: str = "", observation: dict | None = None,
                    allow_action_required: bool = False, merge_gate: bool = False,
                    foreign_mr=None, result: dict | None = None) -> str:
    """Evaluate an explicit baseline without acknowledging delivery.

    Pending attempt capture may complete; the declared baseline tuple stays fixed.
    Unknown/malformed observations raise; callers retain the contract. Only
    bounded identity/status metadata is included in event text. ``merge_gate``: the runner
    runs a merge gate for ``merge:`` waits, so owner notices may point at one. ``foreign_mr``:
    see ``typed_event``; called with no row here.
    """
    pending = contract.get("attempt")
    if pending and pending.get("pending"):
        # A failed declaration read is not permission to fall back to a global
        # receipt. Retry from the same durable baseline, even after restart.
        captured = ci_attempt_baseline(gitlab, kind, target, contract,
                                       pending["since"], pending["generation"])
        if captured is not None or not contract.get("jobs"):
            contract["attempt"] = captured
    sha, pid, status, generation = ci_observation_gen(gitlab, kind, target, result=result)
    same_pipeline = (sha, pid) == (contract["sha"], contract["pipeline"])
    if same_pipeline and contract.get("jobs") and (contract.get("attempt") or {}).get("pending"):
        # A later retry cannot replace the attempt whose registration read failed.
        # Keep the durable baseline until timestamps prove the original attempt.
        return ""
    attempt = contract.get("attempt") if same_pipeline else None
    if contract.get("jobs"):
        return _jobs_event(gitlab, kind, target, contract, sha, pid, delivered, observation,
                           allow_action_required, status, foreign_mr, result)
    identity = ""
    if attempt:
        try:
            job_status, identity, _ = named_jobs_state(gitlab, target, pid, attempt["jobs"],
                                                       status, attempt["jobs"], result,
                                                       required_only=True)
        except UnknownJobs:
            return ""
        if job_status == "running" or status not in PIPELINE_DONE:
            return ""
        if status == "success" and job_status != "success":
            # A retry may turn the aggregate green without the pinned attempt
            # succeeding. Its result cannot satisfy this wait's predicate.
            return ""
    if allow_action_required and kind == "pipeline" and contract["predicate"] == "success":
        # A pipeline ID is immutable: a different SHA is not evidence about the
        # exact requested pipeline. Never diagnose an unbound/stale observation.
        if sha != contract["sha"] or pid != contract["pipeline"]:
            raise ValueError("CI pipeline baseline identity mismatch")
        if status in PIPELINE_DONE - {"success"}:
            # Non-success terminal states need the owner's next step. Aggregate
            # manual blocks too, unlike optional jobs in a running/successful CI.
            if _owner_action_once(target, sha, pid, status, delivered, observation, generation) is None:
                return ""
            if status == "manual":
                try:
                    row = gitlab.get_pipeline(target)  # its ref names the merge request, if any
                except Exception:                      # noqa: BLE001 - the hint degrades to placeholders
                    row = None
                return manual_pipeline_text(target, sha, pid, row, merge_gate)
            return (f"action required: pipeline {target} on {sha[:8]} finished: {status}; "
                    "the success predicate is not met. The owner must inspect the outcome and take "
                    "the next authorized step or wait on a new concrete action, rather than wait "
                    "on this finished event again. Do not retry pipelines, run jobs or skip "
                    "a project gate automatically.")
    if allow_action_required and kind == "mr" and contract["predicate"] == "success" \
            and status in PIPELINE_DONE - {"success"}:
        # An MR head moves, so every head gets its own notice; a manual head
        # (jobs played only after review) can never reach success before review.
        notice = _owner_action_once(target, sha, pid, status, delivered, observation, generation)
        if notice is None:
            return ""
        card = foreign_mr(target, None) if foreign_mr else None
        if card is not None:
            what = ("is blocked on manual jobs" if status == "manual" else f"finished: {status}")
            return foreign_mr_notice(target, f"head {sha[:8]} pipeline {pid} {what}", card)
        if status == "manual":
            return (f"action required: MR {target} head {sha[:8]} pipeline {pid} is blocked on "
                    "manual jobs; the success predicate is not met before review and the pipeline "
                    "will not reach success by itself. Do not run jobs or skip a project gate "
                    "automatically, and do not wait for its success again. "
                    + manual_next_step("mr", target, sha, None, merge_gate))
        return (f"action required: MR {target} head {sha[:8]} pipeline {pid} finished: {status}; "
                "the success predicate is not met. The owner must inspect the outcome and push a "
                "fix or take the next authorized step, rather than wait on this head again.")
    if not attempt and (sha, pid, status) == (contract["sha"], contract["pipeline"], contract["status"]):
        return ""
    if (contract["predicate"] == "change" and sha == contract["sha"] and pid == contract["pipeline"]
            and status in PIPELINE_IN_PROGRESS and contract["status"] in PIPELINE_IN_PROGRESS):
        # Same commit, same pipeline, still unfinished on both sides: a queue/run hop. Nothing is
        # recorded as delivered, so the later settled state is still a fresh change.
        return ""
    fingerprint = f"{sha}:{pid}:{identity}:{status}" if attempt else f"{sha}:{pid}:{status}"
    key = ci_delivery_key(target, pid, attempt["jobs"] if attempt else ())
    wait_generation = attempt["generation"] if attempt else contract.get("generation")
    if wait_generation:
        key += ":wait:" + hashlib.sha256(wait_generation.encode()).hexdigest()
    previous = delivered(key) if callable(delivered) else delivered
    if fingerprint == previous:
        return ""
    if contract["predicate"] == "success" and status != "success":
        return ""
    tail = _foreign_red_tail(kind, target, status, foreign_mr)
    if observation is not None:
        observation.update(key=key, value=fingerprint)
        # Declaration guards remember an unchanged terminal result independently
        # of the receipt that deduplicates this particular wait's delivery.
        if wait_generation and status in PIPELINE_DONE:
            observation["terminal_marks"] = {ci_delivery_key(target, pid): f"{sha}:{pid}:{status}"}
    suffix = f"; observed job attempts {identity}" if attempt else ""
    return f"{kind} {target}: changed CI {sha[:8]} pipeline {pid} {status} ({contract['predicate']})" + suffix + tail


def _foreign_red_tail(kind: str, target: str, status: str, foreign_mr) -> str:
    """For a red result of someone else's MR that wakes an until=change wait: whose MR it is and
    the wait that follows (``foreign_mr_next_step``), so the waiter neither pushes into it nor has
    to look the owner up. '' for the task's own MR, any other kind or status, or no ``foreign_mr``."""
    if kind != "mr" or not foreign_mr or status not in ("failed", "canceled", "cancelled", "skipped"):
        return ""
    card = foreign_mr(target, None)
    return "" if card is None else ". " + foreign_mr_next_step(card, target)


def _jobs_event(gitlab, kind: str, target: str, contract: dict, sha: str, pid: int, delivered,
                observation, allow_action_required: bool, pipeline_status: str | None = None,
                foreign_mr=None, result: dict | None = None) -> str:
    """``ci_change_event`` for a wait on named jobs (``jobs=[...]``): the predicate is read from
    those jobs, never from the aggregate pipeline status, so a pipeline left ``manual`` by an
    unstarted sibling does not hold back a target job that has finished. Once every named job is
    final the wait wakes: ``until=change`` on any final result, ``until=success`` when all
    succeeded; a non-success result under ``until=success`` wakes once as an owner notice. A
    retried job (new id) is a new observation. An MR wait reads the jobs of its current head; on
    someone else's MR (``foreign_mr``, see ``typed_event``) that notice names the MR's owner instead
    of asking for a fix."""
    if kind == "pipeline" and (sha != contract["sha"] or pid != contract["pipeline"]):
        raise ValueError("CI pipeline baseline identity mismatch")
    attempt = contract.get("attempt") if (sha, pid) == (contract["sha"], contract["pipeline"]) else None
    jobs = tuple(contract["jobs"])
    names = ",".join(jobs)
    try:
        status, identity, named = named_jobs_state(gitlab, target, pid, jobs, pipeline_status,
                                                 attempt["jobs"] if attempt else None, result)
    except UnknownJobs as e:
        if attempt:
            return ""  # a stale response or a different attempt cannot satisfy this wait
        # an MR head can move to a pipeline without the job; it would never wake by itself
        if not allow_action_required or _owner_action_once(
                target, sha, pid, f"jobs[{names}]:missing", delivered, observation) is None:
            return ""
        return (f"action required: {kind} {target} pipeline {pid} on {sha[:8]}: {e}, so this wait cannot "
                "complete. Wait on jobs this pipeline has, or on the pipeline itself.")
    if status == "running":
        return ""
    suffix = f"; observed job attempts {identity}" if attempt else ""
    if contract["predicate"] == "success" and status != "success":
        if not allow_action_required or _owner_action_once(
                target, sha, pid, f"jobs[{names}]:{status}", delivered, observation, identity) is None:
            return ""
        card = foreign_mr(target, None) if kind == "mr" and foreign_mr else None
        if card is not None:
            what = (jobs_manual_text(named) if status == "manual" else f"job(s) {names} finished: {status}")
            return foreign_mr_notice(target, f"head {sha[:8]} pipeline {pid}: {what}", card)
        if status == "manual":
            return (f"action required: {kind} {target} pipeline {pid} on {sha[:8]}: {jobs_manual_text(named)}; "
                    "they start only by hand, so the success predicate will not be met by itself. Take the "
                    "authorized step (the gate's owner plays the manual job, or remove what holds it), then "
                    "wait on the new result. Do not run jobs or skip a project gate automatically, and do "
                    "not wait on these jobs again while they are manual.")
        return (f"action required: {kind} {target} pipeline {pid} on {sha[:8]}: job(s) {names} finished: "
                f"{status}; the success predicate is not met. Inspect the job, fix and push or retry it "
                "once, then wait on the new result. Do not run sibling jobs or skip a project gate "
                "automatically.")
    terminal_key = ci_delivery_key(target, pid, jobs)
    key = terminal_key
    wait_generation = attempt["generation"] if attempt else contract.get("generation")
    if wait_generation:
        key += ":wait:" + hashlib.sha256(wait_generation.encode()).hexdigest()
    fingerprint = f"{sha}:{pid}:{identity}:{status}"
    previous = delivered(key) if callable(delivered) else delivered
    if fingerprint == previous:
        return ""
    tail = _foreign_red_tail(kind, target, status, foreign_mr)
    if observation is not None:
        observation.update(key=key, value=fingerprint)
        if wait_generation:
            observation["terminal_marks"] = {terminal_key: fingerprint}
    if status == "manual" and "created" in named.values():
        return (f"{kind} {target}: {jobs_manual_text(named)}; they start only by hand (pipeline {pid}, "
                f"{sha[:8]}, {contract['predicate']}); other jobs of the pipeline were not considered")
    return (f"{kind} {target}: job(s) {names} finished: {status} (pipeline {pid}, {sha[:8]}, "
            f"{contract['predicate']})" + suffix
            + "; other jobs of the pipeline were not considered" + tail)


def _owner_action_once(target: str, sha: str, pid: int, status: str, delivered, observation,
                       generation: str = ""):
    """Record one owner-action notice per exact head/pipeline/status/retry generation; None if
    already delivered.

    The generation (the terminal ``finished_at``) tells a new settled outcome of the SAME pipeline
    after a retry from a repeated poll of the unchanged one. Without it the second failure of a
    retried pipeline carried the identity of the first, was taken for delivered, and the owner was
    never woken. No generation (the provider row has none) keys exactly as before.

    Backward compatibility: a notice delivered before generations existed is stored under the
    generation-less identity. It still covers a terminal state that settled no later than it was
    stored (an unchanged failure must not wake twice just because the key format changed); a state
    that settled after it, or any state when the stored time is unknown, is judged as above."""
    legacy = f"{target}:{sha}:{pid}:{status}"
    identity = f"{legacy}@{generation}" if generation else legacy
    key = "ci_action_required:" + hashlib.sha256(identity.encode()).hexdigest()
    previous = delivered(key) if callable(delivered) else delivered
    if previous == identity:
        return None
    if generation:
        legacy_key = "ci_action_required:" + hashlib.sha256(legacy.encode()).hexdigest()
        old = delivered(legacy_key) if callable(delivered) else delivered
        if old == legacy and _settled_before_delivery(generation, getattr(old, "at", "")):
            return None
    if observation is not None:
        observation.update(key=key, value=identity, action_required=True)
    return identity


def _settled_before_delivery(generation: str, stored_at: str) -> bool:
    """True when the terminal state settled (``generation``) no later than the stored delivery
    (``stored_at``), allowing for clock skew. An unreadable stored time counts as covered: the
    pre-generation mark is all that is known, and a repeat wake is worse than a deferred one."""
    stored, settled = parse_time(stored_at) if stored_at else None, parse_time(generation)
    if stored is None or settled is None:
        return True
    return settled <= stored + RETRY_CLOCK_SKEW


def typed_wait(wait: dict) -> bool:
    return bool(wait.get("ci_change") or wait.get("mr_state"))


_MR_TERMINAL_TIME = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt](?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
    r"(?:\.[0-9]+)?(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")


def typed_event(gitlab, kind: str, target: str, wait: dict, delivered="", observation=None,
                allow_action_required=False, merge_gate=False, foreign_mr=None) -> str:
    """Attach the evaluated provider rows only when an event is actually delivered."""
    result = {}
    event = _typed_event(gitlab, kind, target, wait, delivered, observation,
                         allow_action_required, merge_gate, foreign_mr, result)
    if event and observation is not None:
        observation['result'] = result
    return event


def _typed_event(gitlab, kind: str, target: str, wait: dict, delivered, observation,
                 allow_action_required, merge_gate, foreign_mr, result: dict) -> str:
    """Shared evaluator; receipt acknowledgement belongs to the state transition.

    ``foreign_mr(target, row)``: None when the MR is the waiting task's own, else the 8-hex id of the
    card it belongs to ('' unknown). An owner notice about an MR that is not the task's own becomes
    ``foreign_mr_notice``. Asked only when a notice is due (once per head), so a lookup per tick is
    never paid. Absent: every waiter is the owner."""
    if not wait.get("mr_state"):
        return ci_change_event(gitlab, kind, target, wait["ci_change"], delivered, observation,
                               allow_action_required=allow_action_required, merge_gate=merge_gate,
                               foreign_mr=foreign_mr, result=result)
    contract = wait["mr_state"]
    if kind != "mr" or contract.get("predicate") != "merged" or contract.get("state") != "opened":
        raise ValueError("invalid MR state contract")
    row = gitlab.get_mr(target) if gitlab else None
    if not isinstance(row, dict) or row.get("state") not in {"opened", "merged", "closed"}:
        raise ValueError("MR state unavailable")
    result.update(_ci_result_snapshot(kind, row))
    state = row["state"]
    if state == "opened":
        head = row.get("head_pipeline")
        sha = row.get("sha")
        if (allow_action_required and isinstance(head, dict) and isinstance(sha, str)
                and _on_head(row, head) and head.get("status") in red_merge_statuses(merge_gate)
                and type(head.get("id")) is int):
            status, pid = head["status"], head["id"]
            if _owner_action_once(target, sha, pid, status, delivered, observation,
                                  _terminal_generation(head)) is not None:
                card = foreign_mr(target, row) if foreign_mr else None
                if card is not None:
                    return foreign_mr_notice(target, f"head {sha[:8]} pipeline {pid} finished: {status}", card)
                return (f"action required: MR {target} head {sha[:8]} pipeline {pid} finished: "
                        f"{status}; it will not merge as is. The owner must push a fix or take "
                        "the next authorized step rather than wait for the merge. "
                        + blocked_mr_next_step(target, "red", merge_gate))
        cause = mr_merge_blocker(row)
        if cause == "need_rebase" and merge_gate and not split_provider(target)[0]:
            cause = ""                          # the merge gate syncs a branch that is only behind
        if (allow_action_required and cause and isinstance(sha, str)
                and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)
                and _owner_action_once(target, sha, 0, cause, delivered, observation) is not None):
            # One notice per head and cause: a new head (the catch-up merge) is judged afresh.
            what = ("has a merge conflict with its target branch" if cause == "conflict"
                    else "is behind its target branch, which merges fast-forward or semi-linear only")
            card = foreign_mr(target, row) if foreign_mr else None
            if card is not None:
                return foreign_mr_notice(target, f"head {sha[:8]} {what}", card)
            return (f"action required: MR {target} head {sha[:8]} {what}; it will not merge as is. "
                    + blocked_mr_next_step(target, cause, merge_gate))
        return ""
    raw = row.get("merged_at" if state == "merged" else "closed_at")
    # The general time parser also accepts dates and assumes UTC for naive
    # values. A provider terminal receipt needs a full, zoned timestamp.
    if not isinstance(raw, str) or len(raw) > 64 or not _MR_TERMINAL_TIME.fullmatch(raw):
        raise ValueError("MR terminal timestamp unavailable")
    when = parse_time(raw.upper())
    if when is None:
        raise ValueError("MR terminal timestamp unavailable")
    fingerprint = state + ":" + when.astimezone(dt.timezone.utc).isoformat()
    key = "mr-state:" + target
    previous = delivered(key) if callable(delivered) else delivered
    if fingerprint == previous:
        return ""
    if observation is not None:
        observation.update(key=key, value=fingerprint)
    return f"mr {target}: " + ("merged" if state == "merged" else "closed without merge (terminal failure)")


def window_complete(comments: list[dict], since: dt.datetime, limit: int = 40) -> bool:
    """True when ``comments`` provably holds every comment since ``since``: the read came
    back short of its page size (so it is the whole thread) or reaches back past ``since``.
    Decided from the rows already read; it never asks the provider for more."""
    if len(comments) < limit:
        return True
    oldest = parse_time(comments[0].get("created_at")) if comments else None
    return oldest is not None and oldest <= since


def wait_generation(wait: dict) -> str:
    """Stable id of one declared wait: kind, target and typed contract plus its start. Free
    of observer bookkeeping (seen, errors), so it survives a restart and changes on re-declare."""
    ident = {k: wait.get(k) for k in ("kind", "target", "handle", "ci_change", "mr_state",
                                      "since", "started", "rechecks")}
    return hashlib.sha256(json.dumps(ident, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _negative_observation(wait: dict, kind: str, comments: list[dict], since: dt.datetime,
                          started: dt.datetime, interval: dt.timedelta, now: dt.datetime) -> None:
    """Record, on ``wait``, that a COMPLETE negative observation just ran at a moment when the
    age re-check would have woken the agent. Only the paths that read their target to the end
    qualify: a typed CI/MR contract that evaluated ``unchanged``, and a decision wait whose
    comment window is provably complete. Everything else (card, legacy pipeline/MR, time,
    blocking, errors, UNKNOWN) is unsupported: absence of a start is never taken as proof."""
    due = started + interval
    if now < due or wait.get("recheck_due"):
        return
    if typed_wait(wait):
        if wait.get("observation_state") != "unchanged" or kind not in ("pipeline", "mr"):
            return
        observer = "typed_mr" if wait.get("mr_state") else "typed_ci"
    elif kind == "decision":
        if not window_complete(comments, since):
            return
        observer = "decision_comments"
    else:
        return
    contract = wait.get("mr_state") or wait.get("ci_change") or {}
    wait["negative_observation"] = {
        "observer": observer, "wait_kind": kind, "generation": wait_generation(wait),
        "contract": hashlib.sha256(json.dumps(contract, sort_keys=True, default=str).encode()).hexdigest()[:16],
        "legacy_due_at": due.astimezone(dt.timezone.utc).isoformat(),
        "interval_s": int(interval.total_seconds())}


def _read_pinned(mesh: MeshClient, pin: str):
    """The pinned card read by its full id: this agent's grant first, then another reader of this
    process; None when nobody can read exactly that card (an UNKNOWN, never a verdict)."""
    try:
        got = mesh.task(pin)
        got = got.get("task", got) if isinstance(got, dict) else {}
        if str(got.get("id") or "") == pin:
            return got
    except MeshError as e:
        if e.status not in (403, 404, 410):
            raise
    got = _read_unique_elsewhere(f"t:{pin}", mesh, lambda r: r.mesh.task(pin), pinned=pin)
    return got if isinstance(got, dict) and got is not AMBIGUOUS else None


def _unreadable_event(wait: dict, kind: str, started: dt.datetime, interval: dt.timedelta,
                      now: dt.datetime, ambiguous: bool = False) -> str:
    """The bounded re-check text for a target this process cannot read. It names the concrete
    action (access or owner), never a verdict on the target, and never its title or body."""
    if now - started < interval:
        return ""
    wait["recheck_due"] = True
    ref = wait.get("target") or ""
    why = ("the short id resolves to different cards in different workspaces; re-declare the wait "
           "with the full task id" if ambiguous else
           "no agent of this runner has a grant for its workspace: ask the owner of that workspace "
           "for access, or move the wait to a card you can read")
    return (f"re-check: the wait ({kind} {ref}) has lasted {_hours(now - started)}; its target is "
            f"UNKNOWN (unreadable, not done and not missing): {why}")


def check(mesh: MeshClient, cats: StatusCategories, gitlab: GitLab | None, task: dict,
          wait: dict, agent_id: str, comments: list[dict], now: dt.datetime,
          max_wait: dt.timedelta = dt.timedelta(hours=6), max_errors: int = 5,
          first_recheck: dt.timedelta | None = None, delivery_reader=None,
          allow_action_required: bool = False, comment_wake: str = "all", agent_name="",
          comment_wake_always_from=(), decision_wake: str = "any", merge_gate: bool = False,
          foreign_mr=None) -> str:
    """Wake event text, or '' while the wait holds. Mutates ``wait`` bookkeeping
    (seen pipeline, consecutive check errors; ``recheck_due`` when the wake is a re-check;
    ``met`` when the awaited thing itself happened: the time came, the card closed, the
    pipeline or MR moved, the gate lifted, the awaited answer arrived).

    With ``decision_wake = "answer"`` a decision wait that has a request card ignores the
    addressee's progress notes on the waiting card and wakes on an answer only (see
    ``answers_on_source`` and ``request_answer``).

    Observable waits are checked before any age-based wake. A healthy unchanged target
    stays asleep; time waits wake only at their deadline. Age re-checks remain for human
    gates and targets this runner cannot read, where there is no successful observation."""
    action_required = False
    if typed_wait(wait):
        wait["observation_state"] = "unknown"
    wait.pop("ci_progress", None)
    if wait.get("settled") and not typed_wait(wait):
        wait["met"] = True
        return str(wait["settled"])          # the awaited result was final when the wait began
    since = parse_time(wait.get("since")) or now
    kind = wait.get("kind")
    if kind == "neurohub-result":
        # An accepted paid answer waits for operator acceptance of the card.
        # Comments, missing turn commands and Runner restarts never send it again.
        return ""
    foreign = foreign_comments(comments, agent_id, since)
    if kind == "blocking" and task.get("human_gate"):
        # Under a standing human_gate, agent/bot notes (alerts, @-mentions, bystander remarks)
        # cannot satisfy the gate: waking would cancel the Mesh wait and strand the attempt in
        # ready behind the same gate. Only a person's comment (or lifting the gate below) wakes it.
        foreign = [x for x in foreign if is_human_comment(x)]
    elif comment_wake == "addressed":
        foreign = [x for x in foreign if wakes_on_comment(x, wait, agent_name, comment_wake_always_from)]
    answer_mode = decision_wake == "answer" and kind == "decision" and bool(wait.get("request"))
    held = []
    if answer_mode:
        # the addressee's progress notes stay in the thread: only an answer ends the wait
        held = [x for x in foreign if not answers_on_source(x, wait, agent_name, comment_wake_always_from)]
        foreign = [x for x in foreign if x not in held]
    c = foreign[-1] if foreign else None
    if c:
        who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
        if kind in ("decision", "blocking") and any(answers_wait(x, wait) for x in foreign):
            wait["met"] = True               # a decision or an ask waits for exactly this
        return f"{who} commented: {(c.get('body') or '')[:300]}"
    if answer_mode:
        event, answered = request_answer(mesh, cats, wait, agent_id, since)
        if event:
            wait["met"] = answered
            return event
    elif kind == "decision" and wait.get("request") and not wait.get("attached_closed"):
        # A request closed with no comment on the waiting card is no answer, but nothing will ever
        # resume the wait: the asker gets it back to read the thread and decide (any mode).
        event, answered = request_answer(mesh, cats, wait, agent_id, since, closure_only=True)
        if event:
            wait["met"] = answered
            return event
    started = parse_time(wait.get("started")) or since
    first = first_recheck if first_recheck is not None else max_wait
    interval = max_wait if int(wait.get("rechecks", 0) or 0) else first
    if held:
        # An answer written as a plain comment would otherwise never end this wait: the first
        # held-back comment older than the re-check interval wakes the agent to read the thread.
        at = parse_time(held[0].get("created_at"))
        if at is not None and now - at >= interval:
            wait["recheck_due"] = True
            who = held[0].get("author_name") or (held[0].get("author") or {}).get("name") or "someone"
            return (f"re-check: {who} commented {_hours(now - at)} ago on the waiting card without an answer "
                    "marker, an @-mention of you or the request card id; read the thread, it may be the answer")
    if (kind == "decision" and wait.get("person_ask") and not wait.get("recipient_id")
            and task.get("human_gate") is False):
        # A question to a person that stands behind no gate (cancelled, refused, or never raised by
        # Mesh) and no agent request: nobody can answer it, and only a comment would ever wake it.
        # Bounded re-check, never a verdict: an unread gate (key absent) or a request to an agent
        # keeps the wait asleep, and the owner decides in the woken turn.
        if now - started >= interval:
            wait["recheck_due"] = True
            return (f"re-check: decision wait @{wait.get('handle') or ''} has lasted {_hours(now - started)} "
                    "and no human gate or agent request stands behind it; the question may be gone. "
                    "Continue the work, or ask again with `ask_human` if an answer is still needed")
        return ""
    if kind == "decision" and wait.get("attached_closed"):
        # the same question again, attached to its closed request without reopening it: only a
        # comment answers it, so after the re-check interval the asker gets it back, once per wait
        if now - started >= interval:
            wait["recheck_due"] = True
            if wait.get("attached_answered"):
                return (f"re-check: decision wait @{wait.get('handle') or ''} repeats a question already answered "
                        f"on request #{wait['attached_closed']} (closed as done), which was not reopened, so "
                        f"nobody was asked again. Answer reference: request #{wait['attached_closed']}: read that "
                        "answer and continue; a new question must say what changed")
            return (f"re-check: decision wait @{wait.get('handle') or ''} repeats the question of request "
                    f"#{wait['attached_closed']}, which is closed and was not reopened, so nobody was asked again. "
                    "Continue with what the thread holds, or ask a materially different question")
        return ""
    if kind == "manual":
        # A lead-decided passive wait: nothing to observe and no age re-check. Only the comment
        # (above) or the owner's own NEXT ends it.
        # The paired-user bridge posts through the lane's own service identity. Its durable
        # delivery marker distinguishes this external input from an agent's ordinary own note.
        # Only manual waits accept it: it cannot answer a decision or lift a human gate.
        for c in reversed(comments):
            at = parse_time(c.get("created_at"))
            meta = c.get("metadata")
            key = meta.get("telegram_binding_key") if isinstance(meta, dict) else None
            body = c.get("body")
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            if (at is not None and at > since and author == agent_id
                    and c.get("author_type") == "agent" and not c.get("auto_summary")
                    and isinstance(body, str)
                    and isinstance(key, str) and re.fullmatch(r"[0-9a-f]{16}:-?[0-9]+:[1-9][0-9]*", key)
                    and re.fullmatch(r"Ответ .+ в Telegram \(message_id " + key.rsplit(':', 1)[-1]
                                     + r"(?:, reply на [1-9][0-9]*)?\):",
                                     body.split("\n", 1)[0])):
                return f"bound Telegram reply: {body[:300]}"
        return ""
    if kind == "time":
        until = parse_time(wait.get("until"))
        if until and now >= until:
            wait["met"] = True
            return f"wait until {wait.get('until')} elapsed"
        return ""
    if kind == "blocking":
        if task.get("human_gate"):
            # A question to a person ends when the person answers (a comment, above) or the gate is
            # lifted. Its age is not an event: the daily re-check spent a model turn per gated card
            # only to re-declare the same question.
            return ""
        wait["met"] = True
        return "the human gate was lifted"
    try:
        if kind == "card":
            own_read = False
            try:
                target = mesh.request("GET", f"/tasks/by-short-id/{wait['target']}")
                own_read = True
            except MeshError as e:
                if e.status in (404, 410):
                    if not wait.get("target_id"):
                        # a 404 of this grant can be a masked foreign card: ask the other readers of
                        # this process before concluding it is gone (all of them agreeing it is absent)
                        other = _read_unique_elsewhere(f"s:{wait['target']}", mesh,
                                                       lambda r: r.mesh.task_by_short(wait["target"]))
                        if other is AMBIGUOUS:
                            wait["unreadable"], wait["ambiguous"], wait["errors"] = True, True, 0
                            return _unreadable_event(wait, kind, started, interval, now, ambiguous=True)
                        if other is None:
                            # no grant of this process sees the card: a masked foreign card and a
                            # deleted one look the same, so this is UNKNOWN, never "gone"/satisfied
                            wait["unreadable"], wait["errors"] = True, 0
                            return _unreadable_event(wait, kind, started, interval, now)
                        if other.get("id"):
                            wait["target_id"] = other["id"]
                        target = other
                    else:
                        # pinned: a masked 404 of this grant is not "gone"; read the pinned card itself
                        target = _read_pinned(mesh, str(wait["target_id"]))
                        if target is None:
                            wait["unreadable"], wait["errors"] = True, 0
                            return _unreadable_event(wait, kind, started, interval, now)
                elif e.status != 403:
                    raise
                else:
                    target = None
            if not own_read and target is None:
                # a card of another workspace: this agent may not read it, another agent of
                # this process (its own grant) may. Nobody can: a denial is not transient, so
                # it is not counted toward a wake (the wake re-declared the same wait, a loop);
                # the wait's own re-check still comes back to the agent.
                if wait.get("target_id"):
                    target = _read_pinned(mesh, str(wait["target_id"]))
                else:
                    target = _read_unique_elsewhere(f"s:{wait['target']}", mesh,
                                                    lambda r: r.mesh.task_by_short(wait["target"]))
                if target is AMBIGUOUS:
                    wait["unreadable"], wait["ambiguous"], wait["errors"] = True, True, 0
                    return _unreadable_event(wait, kind, started, interval, now, ambiguous=True)
                if target is None:
                    wait["unreadable"], wait["errors"] = True, 0
                    return _unreadable_event(wait, kind, started, interval, now)
                if target.get("id"):
                    wait["target_id"] = target["id"]     # provenance: later ticks read this card only
                wait.pop("ambiguous", None)
            target = target.get("task", target)
            if own_read:
                own_id = str(target.get("id") or "")
                pin = str(wait.get("target_id") or "")
                if own_id and pin and own_id != pin:
                    # the short ref now reads as another card than the pinned one: never switch;
                    # the pinned card itself is read by its full id (this grant, then the others)
                    target = _read_pinned(mesh, pin)
                    if target is None:
                        wait["unreadable"], wait["ambiguous"], wait["errors"] = True, True, 0
                        return _unreadable_event(wait, kind, started, interval, now, ambiguous=True)
                    own_id = pin
                if own_id and not pin:
                    # first sight of this card by its own grant: another tenant's reader must not
                    # see a different card under the same short ref
                    other = _read_unique_elsewhere(f"s:{wait['target']}", mesh,
                                                   lambda r: r.mesh.task_by_short(wait["target"]),
                                                   known_id=own_id)
                    if other is AMBIGUOUS:
                        wait["unreadable"], wait["ambiguous"], wait["errors"] = True, True, 0
                        return _unreadable_event(wait, kind, started, interval, now, ambiguous=True)
                    wait["target_id"] = own_id
                    wait.pop("ambiguous", None)
            cat = cats.category(target)
            if cat in CLOSED:
                event = f"task #{wait['target']} is {cat}"
            elif satisfied(cats, target):
                event = f"task #{wait['target']} has shipped (still {cat})"
            else:
                event = (target_mr_merged(mesh, gitlab, target, wait, delivery_reader)
                         or _watched_comment(mesh, target, wait, since, delivery_reader))
        elif kind in ("pipeline", "mr"):
            if gitlab is None:
                wait["integration_blocked"] = "GitLab observer unavailable"
                # UNKNOWN integration state, never a time result or an age-based recheck.
                return ""
            wait.pop("integration_blocked", None)
            if typed_wait(wait):
                observation = {}
                event = typed_event(gitlab, kind, wait["target"], wait,
                                    delivery_reader or "", observation,
                                    allow_action_required=allow_action_required, merge_gate=merge_gate,
                                    foreign_mr=foreign_mr)
                wait["observation_state"] = "changed" if event else "unchanged"
                if event:
                    action_required = bool(observation.pop("action_required", False))
                    wait["ci_action_observation" if action_required else "ci_observation"] = observation
                    if action_required:
                        wait["observation_state"] = "action_required"
                    elif wait.get("mr_state") or observation.get("value", "").rsplit(":", 1)[-1] in PIPELINE_DONE:
                        wait["ci_progress"] = observation["key"]
            elif kind == "pipeline":
                event = gitlab.pipeline_event(wait["target"], wait.setdefault("seen", {}))
            else:
                event = gitlab.mr_event(wait["target"], wait.setdefault("seen", {}), now)
            if not typed_wait(wait):
                progress = wait.get("seen", {}).pop("ci_progress", "")
                if event and progress:
                    wait["ci_progress"] = progress
        else:
            event = ""             # decision: only a comment wakes it (above)
    except Exception as e:         # transient or misconfigured: count, then tell the agent
        if kind == "card" and isinstance(e, MeshError) and e.status == 403:
            wait["unreadable"], wait["errors"] = True, 0     # e.g. its project's statuses: a denial, not a fault
            return _unreadable_event(wait, kind, started, interval, now)
        if budget.classify(e) in ("timeout", "transport"):
            # a slow or broken CHANNEL says nothing about the awaited thing: it neither wakes the agent
            # nor changes the wait; the caller records the safe cause and the next check reads again.
            # A target-side answer (http/parse) still counts toward the "check it yourself" wake.
            raise
        wait["errors"] = int(wait.get("errors", 0)) + 1
        if wait.get("mr_state"):
            return ""
        if wait["errors"] >= max_errors:
            if typed_wait(wait):
                return f"cannot check the {kind} wait (UNKNOWN CI observation); baseline retained"
            return f"cannot check the {kind} wait ({budget.describe(e) if budget.classify(e) else type(e).__name__}); check it yourself"
        return ""
    wait["errors"] = 0
    if not event:
        _negative_observation(wait, kind, comments, since, started, interval, now)
    if kind not in ("card", "pipeline", "mr", "decision") and now - started >= interval:
        wait["recheck_due"] = True
        return (f"re-check: the wait ({kind} {wait.get('target') or wait.get('handle') or ''}) has lasted "
                f"{_hours(now - started)} with no change; re-check and decide")
    if event and not action_required:
        wait["met"] = True
    return event


def _trace_tail(text: str) -> str:
    lines = [ln.rstrip() for ln in _TRACE_NOISE.sub("", text).split("\n")]
    lines = [ln for ln in lines if ln.strip()][-TRACE_LINES:]
    out = "\n".join(lines)
    return out[-TRACE_CHARS:]


def _pipeline_detail(gitlab, target: str, result: dict | None = None) -> list[str]:
    row = (result.get('pipeline') or {}) if result is not None else (gitlab.get_pipeline(target) or {})
    status = str(row.get("status") or "unknown")
    head = (f"pipeline {target}: {status}, sha {str(row.get('sha') or '')[:12] or '?'}, "
            f"ref {row.get('ref') or '?'}")
    if row.get("web_url"):
        head += f", {row['web_url']}"
    out = [head]
    owns = getattr(gitlab, "github_owns", None)
    if owns is not None and owns(target):
        return out                              # a GitHub run: no per-job reads here
    jobs = result.get('jobs', []) if result is not None else gitlab.pipeline_jobs(target)
    failed = [j for j in jobs if j.get("status") == "failed" and not j.get("allow_failure")]
    soft = [j for j in jobs if j.get("status") == "failed" and j.get("allow_failure")]
    if failed:
        named = ", ".join(f"{j.get('name')} (stage {j.get('stage') or '?'}, "
                          f"{j.get('failure_reason') or 'failed'}, job {j.get('id')})" for j in failed[:FAILED_LISTED])
        more = f" and {len(failed) - FAILED_LISTED} more" if len(failed) > FAILED_LISTED else ""
        out.append(f"failed jobs: {named}{more}")
        tail_of = getattr(gitlab, "job_trace_tail", None)
        if tail_of is not None and failed[0].get("id") is not None:
            try:
                tail = _trace_tail(tail_of(target, failed[0]["id"]))
            except Exception:                   # noqa: BLE001 - the job list is still worth giving
                tail = ""
            if tail:
                out.append(f"last lines of {failed[0].get('name')}:\n```\n{tail}\n```")
    elif jobs:
        counts: dict[str, int] = {}
        for j in jobs:
            counts[str(j.get("status"))] = counts.get(str(j.get("status")), 0) + 1
        out.append("jobs: " + ", ".join(f"{n} {st}" for st, n in sorted(counts.items(), key=lambda kv: -kv[1])))
    if soft:
        out.append("failed but allowed to fail: " + ", ".join(str(j.get("name")) for j in soft[:FAILED_LISTED]))
    bridges_of = getattr(gitlab, "pipeline_bridges", None) if result is None else None
    if bridges_of is not None:
        try:
            bridges = bridges_of(target)
        except Exception:                       # noqa: BLE001
            bridges = []
        if bridges:
            out.append("downstream: " + ", ".join(
                f"{b.get('name')} {((b.get('downstream_pipeline') or {}).get('status')) or b.get('status')}"
                for b in bridges[:FAILED_LISTED]))
    return out


def ci_result_detail(gitlab, kind: str, target: str, result: dict | None = None) -> str:
    """Ф1: what a session woken on a settled pipeline, merge request or merge reads first, read once
    by the runner and put into the wake prompt: the sha, the link and the pipeline result; on a
    failure the failed jobs and the end of the first one's log. '' when nothing could be read: the
    wake itself never depends on it. A typed event supplies ``result`` from its evaluation;
    only a trace read by immutable job ID is allowed after that observation."""
    if gitlab is None or not target:
        return ""
    try:
        if kind == "pipeline" and "#" in target:
            return "\n".join(_pipeline_detail(gitlab, target, result))
        if kind not in ("mr", "merge") or "!" not in target:
            return ""
        provider, path = split_provider(target)
        project = path.rsplit("!", 1)[0]
        mr = (result.get('row') or {}) if result is not None else (gitlab.get_mr(target) or {})
        state = str(mr.get("state") or "unknown")
        line = f"MR {target}: {state}, head {str(mr.get('sha') or '')[:12] or '?'}"
        if mr.get("web_url"):
            line += f", {mr['web_url']}"
        out = [line]
        merged_at = mr.get("merge_commit_sha") or mr.get("squash_commit_sha")
        if state == "merged" and merged_at:
            out.append(f"merged as {str(merged_at)[:12]} into {mr.get('target_branch') or '?'}")
            of_sha = getattr(gitlab, "pipeline_of_sha", None)
            owns = getattr(gitlab, "github_owns", None)
            if result is None and of_sha is not None and not (owns is not None and owns(target)):
                row = of_sha(project, str(merged_at))
                if row and type(row.get("id")) is int:
                    out.append(f"pipeline on the merge commit: {row['id']} {row.get('status')}"
                               + (f", {row['web_url']}" if row.get("web_url") else ""))
            return "\n".join(out)
        head = mr.get("head_pipeline") or {}
        if type(head.get("id")) is int and head["id"] > 0:
            prefix = f"{provider}:" if provider else ""
            out += _pipeline_detail(gitlab, f"{prefix}{project}#{head['id']}", result)
        return "\n".join(out)
    except Exception as e:                      # noqa: BLE001 - a missing detail never blocks the wake
        log.info("ci result detail for %s %s unavailable: %s", kind, target, type(e).__name__)
        return ""
