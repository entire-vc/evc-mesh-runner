"""Read deployment evidence on the host for an isolated ACP workspace."""

import json
import re
from urllib.parse import urlsplit

from .acp_bridge import is_mr_head
from .wake import JOB_ACTIVE, JOB_STATES, PIPELINE_IN_PROGRESS, PIPELINE_STATES


def _pipeline(gitlab, project, branch, commit):
    row = gitlab.pipeline_of_sha(project, commit)
    if not row or row.get("sha") != commit or row.get("ref") != branch:
        return None
    if row.get("status") not in ("canceled", "cancelled"):
        return row
    # A newer build of the same ref can follow a force push. Require ancestry.
    newer = gitlab.newer_pipeline(f"{project}#{row['id']}", row)
    if not newer or newer.get("ref") != branch or not is_mr_head(newer.get("sha")):
        return row
    base = gitlab.get(f"projects/{gitlab.project(project)}/repository/merge_base"
                      f"?refs[]={commit}&refs[]={newer['sha']}")
    if not isinstance(base, dict):
        raise ValueError("unverified merge base")
    return newer if base.get("id") == commit else row


def _verification(gitlab, project, row):
    pid, sha, status = row["id"], row["sha"], row["status"]
    if type(pid) is not int or pid <= 0 or not is_mr_head(sha) or status not in PIPELINE_STATES:
        raise ValueError("unverified pipeline")
    target = f"{project}#{pid}"
    rows = gitlab.pipeline_jobs(target)
    if any(not isinstance(job, dict) or not isinstance(job.get("name"), str) for job in rows):
        raise ValueError("unreadable jobs")
    jobs = [job for job in rows if job["name"].startswith("verify:")]
    if not jobs:
        return None
    names = [job["name"] for job in jobs]
    if len(set(names)) != len(names) or any(
            not re.fullmatch(r"verify:[\w.:-]+", job["name"]) or type(job["id"]) is not int
            or job["id"] <= 0 or job["status"] not in JOB_STATES for job in jobs):
        raise ValueError("unverified jobs")
    evidence = f"{target} at {sha} ({status}): " + ", ".join(
        f"{job['name']} #{job['id']} {job['status']}" for job in jobs)
    states = {job["status"] for job in jobs}
    if states == {"success"} and status in PIPELINE_IN_PROGRESS | {"success"}:
        return evidence, ""
    if status in PIPELINE_IN_PROGRESS and states <= (JOB_ACTIVE | {"created", "success"}):
        args = dict(on="pipeline", project_path=project, pipeline_id=pid, until="green",
                    required_jobs=names, after_sha=sha, after_pipeline_id=pid, after_status=status)
        return evidence, f"Call mesh_wait_for with {json.dumps(args)}."
    return evidence, "Verification is blocked. Report the exact job state and its owner."


def _downstream(gitlab, target):
    """Only follow an actual GitLab trigger, never a project URL from the task."""
    for bridge in gitlab.pipeline_bridges(target):
        child = bridge.get("downstream_pipeline")
        if not child:
            continue
        url, origin = urlsplit(child["web_url"]), urlsplit(gitlab.base_url)
        match = re.fullmatch(r"/(\w[\w.-]*(?:/[\w.-]+)+)/-/pipelines/([1-9][0-9]*)", url.path)
        if ((url.scheme, url.netloc) != (origin.scheme, origin.netloc) or not match
                or int(match[2]) != child["id"] or {".", ".."}.intersection(match[1].split("/"))):
            raise ValueError("unverified downstream")
        project = match[1]
        row = gitlab.get_pipeline(f"{project}#{child['id']}")
        if not isinstance(row, dict) or row.get("id") != child["id"] or row.get("sha") != child["sha"]:
            raise ValueError("downstream pipeline changed")
        if result := _verification(gitlab, project, row):
            yield result


def instruction(gitlab, publication, commit):
    missing = ("No verified deployment result is available. Report the missing CI evidence "
               "to its owner. Do not infer success from the merge.")
    project = publication.project
    try:
        row = _pipeline(gitlab, project, publication.branch, commit)
        if not row:
            return missing
        target = f"{project}#{row['id']}"
        parent = _verification(gitlab, project, row)
        if parent and parent[1]:
            return "\n".join(parent)
        if row["status"] not in PIPELINE_IN_PROGRESS | {"success"}:
            return f"{target} {row['status']}. {missing}"
        results = [parent] if parent else []
        results.extend(_downstream(gitlab, target))
        if not results and row["status"] in PIPELINE_IN_PROGRESS:
            args = dict(on="pipeline", project_path=project, pipeline_id=row["id"], until="finished")
            return f"{target} at {row['sha']} ({row['status']}). Call mesh_wait_for with {json.dumps(args)}."
        if not results:
            return f"{target} {row['status']}. {missing}"
        evidence = "\n".join(item[0] for item in results)
        action = next((item[1] for item in results if item[1]), "")
        return evidence + "\n" + (action or (
            "If these jobs satisfy the deployment criteria and all other criteria are proven, call "
            "mesh_finish_task (finish_task result_kind=change to=done) with evidence covering the "
            "review, merge, pipeline and job. Otherwise report the missing criterion."))
    except (OSError, ValueError, TypeError, KeyError):
        return missing
