"""One-shot, exact GitLab job-running condition on the ordinary merge gate."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re

from .selection import parse_time

PREFIX = "merge-on-job:"
POLL_SECONDS = 5
# Marks share this namespace across all owners of a card. Lane reassignment
# must not grant a second invocation of an already consumed source event.
CLAIM_OWNER = "@merge-on-job"
_SOURCE = re.compile(
    r"merge-on-job: (?P<project>[A-Za-z0-9_][A-Za-z0-9_.-]*(?:/[A-Za-z0-9_][A-Za-z0-9_.-]*)+)"
    r"#(?P<pipeline>[1-9][0-9]{0,11})/(?P<job>[1-9][0-9]{0,11})@(?P<sha>[0-9a-f]{40}|[0-9a-f]{64})")
_PENDING = {"created", "pending", "preparing", "scheduled", "manual", "waiting_for_resource"}


def _time(value) -> dt.datetime | None:
    return parse_time(value) if isinstance(value, str) else None


def parse(note: str) -> dict | None:
    """Reserved syntax fails closed; ordinary explanatory notes keep their old meaning."""
    if "merge-on-job" not in note.casefold():
        return None
    found = _SOURCE.fullmatch(note)
    if not found or any(p in (".", "..") for p in found["project"].split("/")):
        raise ValueError("use note=\"merge-on-job: <project>#<pipeline-id>/<job-id>@<full-source-sha>\"")
    return {"project": found["project"], "pipeline": int(found["pipeline"]),
            "job": int(found["job"]), "sha": found["sha"]}


def active(wait: dict) -> bool:
    return wait.get("kind") == "merge" and bool((wait.get("merge") or {}).get("job_trigger"))


def reference(source: dict) -> str:
    return f"{source['project']}#{source['pipeline']}/{source['job']}@{source['sha']}"


def key(wait: dict) -> str:
    """Stable across restart and replay of the same source → target pair on this card."""
    m = wait["merge"]
    value = json.dumps([m["job_trigger"], wait["target"], m["sha"]], sort_keys=True)
    return "merge-job:" + hashlib.sha256(value.encode()).hexdigest()


def read(gitlab, source: dict) -> dict:
    """Read both exact endpoints; job retries, latest jobs and name matching are never used."""
    pipeline = gitlab.get_pipeline(f"gitlab:{source['project']}#{source['pipeline']}")
    job = gitlab.get_job(source["project"], source["job"])
    if not isinstance(pipeline, dict) or not isinstance(job, dict):
        raise ValueError("source unavailable")
    embedded = job.get("pipeline") or {}
    commit = job.get("commit") or {}
    if not isinstance(embedded, dict) or not isinstance(commit, dict):
        raise ValueError("source pipeline/commit unavailable")
    if (pipeline.get("id") != source["pipeline"] or pipeline.get("sha") != source["sha"]
            or job.get("id") != source["job"] or embedded.get("id") != source["pipeline"]
            or embedded.get("sha") != source["sha"] or commit.get("id") != source["sha"]
            or not pipeline.get("project_id") or embedded.get("project_id") != pipeline["project_id"]):
        raise ValueError("source project/pipeline/job/SHA mismatch")
    return {k: job.get(k) for k in ("status", "started_at", "finished_at")}


def condition(job: dict, registered_at: str, current: dt.datetime) -> tuple[str, str]:
    """pending / running / refused. A past start is not a new running event."""
    registered = _time(registered_at)
    started = _time(job.get("started_at"))
    if registered is None or registered > current:
        return "refused", "registration timestamp unavailable or in the future"
    if job.get("status") in _PENDING and not job.get("started_at") and not job.get("finished_at"):
        return "pending", ""
    if (job.get("status") != "running" or started is None or started <= registered
            or started > current or job.get("finished_at")):
        return "refused", "source already started before registration, ended, or has no valid running timestamp"
    return "running", ""


def overlap(receipt: dict, mr: dict, job: dict) -> bool:
    """A gate dispatch is not proof of overlap: require the actual merge inside this job's interval."""
    started = _time(receipt.get("source_started_at"))
    observed = _time(receipt.get("observed_at"))
    merged = _time(mr.get("merged_at"))
    finished = _time(job.get("finished_at"))
    return bool(receipt.get("phase") == "finished" and receipt.get("rc") == 0
                and mr.get("state") == "merged" and mr.get("sha") == receipt.get("target_sha")
                and started and observed and merged
                and started <= observed <= merged <= dt.datetime.now(dt.timezone.utc)
                and job.get("started_at") == receipt.get("source_started_at")
                and ((finished and merged <= finished)
                     or (job.get("status") == "running" and not job.get("finished_at"))))
