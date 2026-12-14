#!/usr/bin/env python3
"""Self-contained reviewer selector example for `mesh-runner reviewer-merge`.

    select-reviewer.py <project_id> <author-lane> [--config FILE] [--state-dir DIR] [--router-home DIR]

Prints one JSON object ``{lane, reason, author_family}`` (``lane`` null when no
eligible reviewer is available). Reads a JSON policy file from ``--config``
(or ``MESH_RUNNER_REVIEWER_POLICY``), ``<state-dir>/reviewers.json``, or
``<router-home>/reviewers.json`` (env ``MESH_ROUTER_STATE_DIR`` / ``MESH_ROUTER_HOME``).
If no policy is configured or readable, fails closed with ``unknown: inputs``.

Example policy JSON::

    {
      "lanes": {"alice": "codex", "bob": "claude"},
      "projects": {
        "proj-1": {"reviewers": ["bob", "alice"]}
      }
    }
"""
import json
import os
import sys
from pathlib import Path


def _emit(payload: dict, code: int) -> int:
    print(json.dumps(payload))
    return code


def _load_policy(opts: dict) -> dict:
    candidates = []
    if opts["config"]:
        candidates.append(Path(os.path.expanduser(opts["config"])))
    if opts["state-dir"]:
        candidates.append(Path(os.path.expanduser(opts["state-dir"])) / "reviewers.json")
    if opts["router-home"]:
        candidates.append(Path(os.path.expanduser(opts["router-home"])) / "reviewers.json")
    if not candidates:
        raise ValueError("reviewer policy location not set")
    for path in candidates:
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("policy must be a JSON object")
            return data
    raise FileNotFoundError(candidates[0])


def main(argv) -> int:
    args = []
    opts = {
        "config": os.environ.get("MESH_RUNNER_REVIEWER_POLICY", ""),
        "router-home": os.environ.get("MESH_ROUTER_HOME", ""),
        "state-dir": os.environ.get("MESH_ROUTER_STATE_DIR", ""),
    }
    it = iter(argv)
    for a in it:
        name, eq, val = a.partition("=")
        if name in ("--config", "--router-home", "--state-dir"):
            opts[name[2:]] = val if eq else next(it, "")
        else:
            args.append(a)
    if len(args) != 2:
        return _emit({"lane": None, "reason": "unknown: usage"}, 2)
    project_id, author = args
    try:
        policy = _load_policy(opts)
    except Exception as exc:                                    # noqa: BLE001
        return _emit({"lane": None, "reason": f"unknown: inputs ({type(exc).__name__})"}, 1)

    lanes = policy.get("lanes") if isinstance(policy.get("lanes"), dict) else {}
    author_family = lanes.get(author)
    projects = policy.get("projects") if isinstance(policy.get("projects"), dict) else {}
    project = projects.get(project_id) if isinstance(projects.get(project_id), dict) else {}

    reviewers = project.get("reviewers")
    if isinstance(reviewers, list):
        candidates = [str(r) for r in reviewers if isinstance(r, str) and r and r != author]
    elif isinstance(project, dict):
        candidates = [str(v) for v in project.values() if isinstance(v, str) and v and v != author]
    else:
        candidates = []

    cross = [r for r in candidates if author_family and lanes.get(r) and lanes.get(r) != author_family]
    if cross:
        return _emit({"lane": cross[0], "reason": "cross-family", "author_family": author_family}, 0)
    if candidates:
        return _emit({"lane": candidates[0], "reason": "same-family", "author_family": author_family}, 0)
    return _emit({"lane": None, "reason": "no-available-reviewer", "author_family": author_family}, 1)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
