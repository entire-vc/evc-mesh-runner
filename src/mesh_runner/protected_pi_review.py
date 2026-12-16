"""Admit an operational Pi review through its operator-enrolled bridge."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import stat

from . import lane_writer_lock, launch_guard, ops_review
from .adapters import neurohub
from .lane_write_policy import _physical
from .spend_attribution import GATE_HEAD, OPS_RESULT_PREFIX


PROJECTION = Path("/private/var/db/mesh-runner/pi-review.json")
HANDOFF = "_MESH_RUNNER_PROTECTED_PI_REVIEW"
UNVERIFIED = "lane-write-boundary-pi-review-unverified"
TASK = "7fa4756f-96a5-4fbd-a749-50ffa083a64a"
LANE = "relay-reviewer-claude"
SUBJECT = ("task_id", "result_id", "lane", "reviewer_id", "profile", "reviewer_family")
BRIDGE_BOOTSTRAP = (
    "import runpy,sys; p=sys.argv[1]; sys.argv=sys.argv[1:]; "
    "sys.path.insert(0,p.rsplit('/',1)[0]); runpy.run_path(p,run_name='__main__')"
)


def required(gate, *, task_id="", lane=""):
    return ((task_id, lane) == (TASK, LANE) or ops_review.GATE_RECEIPT in gate
            or str(gate.get(GATE_HEAD, "")).startswith(OPS_RESULT_PREFIX))


def _path(raw):
    if not isinstance(raw, str) or Path(raw).as_posix() != raw:
        raise ValueError(UNVERIFIED)
    return _physical(Path(raw))


def _digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _asset(pin):
    if not isinstance(pin, dict) or set(pin) != {"path", "sha256"} or not _digest(pin["sha256"]):
        raise ValueError(UNVERIFIED)
    path = _path(pin["path"])
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o022
                or hashlib.file_digest(stream, "sha256").hexdigest() != pin["sha256"]):
            raise ValueError(UNVERIFIED)
    return path


def _bridge(directory):
    # The isolated interpreter can import from this flat root-owned directory
    # and its standard library. Reject caches, symlinks and extra file types.
    index = {}
    for path in sorted(directory.iterdir()):
        if path.name != "neurohub-cli" and not re.fullmatch(r"[a-zA-Z0-9_-]+\.py", path.name):
            raise ValueError(UNVERIFIED)
        mode = 0o555 if path.name == "neurohub-cli" else 0o444
        content = launch_guard.read_root_projection(path, max_size=2 * 1024 * 1024, mode=mode)
        index[path.name] = hashlib.sha256(content).hexdigest()
    if not {"neurohub-cli", "neurohub_review_pi.py", "mesh-runner-gate.py"} <= index.keys():
        raise ValueError(UNVERIFIED)
    return hashlib.sha256(json.dumps(index, sort_keys=True).encode()).hexdigest()


def read_binding(cfg):
    guarded = cfg.guarded_reload
    dispatch = json.loads(guarded.startup_binding)
    snapshot = Path(cfg.config_path).read_bytes()
    if snapshot != guarded.raw:
        raise ValueError(UNVERIFIED)
    observed = {**dispatch, "config_sha256": guarded.loaded_sha256}
    proof = launch_guard.headless_enrollment.VERIFIED_CONFIG
    if proof in observed:
        observed[proof] = guarded.loaded_sha256
    launch_guard.verify_dispatch_admission(Path(dispatch["release"]), observed, snapshot=snapshot)
    data = json.loads(launch_guard.read_root_projection(PROJECTION), object_pairs_hook=ops_review._unique_pairs)
    fields = (*SUBJECT, "version", "harness", "dispatch_plan_sha256", "boundary_sha256",
              "bridge", "bridge_sha256", "python", "node", "entry", "pi_version", "route_generation",
              "board_gate_root", "receipt_root", "mcp", "runner_release", "runner_state")
    if (not isinstance(data, dict) or data.keys() != set(fields) or type(data["version"]) is not int
            or data["version"] != 1 or data["dispatch_plan_sha256"] != dispatch[launch_guard.DISPATCH_PLAN_SHA256]
            or data["runner_release"] != dispatch["release"] or data["runner_state"] != dispatch["state"]
            or not _digest(data["boundary_sha256"]) or not _digest(data["bridge_sha256"])):
        raise ValueError(UNVERIFIED)
    bridge = _path(data["bridge"])
    if bridge.name != "neurohub-cli" or _bridge(bridge.parent) != data["bridge_sha256"]:
        raise ValueError(UNVERIFIED)
    if not os.access(_asset(data["python"]), os.X_OK) or not os.access(_asset(data["node"]), os.X_OK):
        raise ValueError(UNVERIFIED)
    entry = _asset(data["entry"])
    if (entry.parts[-5:] != ("@earendil-works", "pi-coding-agent", "dist", "bundle", "cli.js")
            or not isinstance(data["pi_version"], str)
            or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", data["pi_version"])):
        raise ValueError(UNVERIFIED)
    mcp = data["mcp"]
    expected_env = {"MCP_WRAP_NAME", "MESH_MCP_DECIDER_USERNAME", "MESH_MCP_LEGACY_TOOL_ALIASES",
                    "RECALL_GRAPH_ENABLED"}
    if (not isinstance(mcp, dict) or set(mcp) != {"name", "wrapper", "binary", "proxy", "port", "env"}
            or mcp["name"] != "evc-mesh" or type(mcp["port"]) is not int or not 1 <= mcp["port"] <= 65535
            or not isinstance(mcp["env"], dict) or not mcp["env"].keys() <= expected_env
            or mcp["env"].get("MCP_WRAP_NAME") != "evc-mesh"
            or any(not isinstance(value, str) or not value.isprintable() for value in mcp["env"].values())):
        raise ValueError(UNVERIFIED)
    paths = {_asset(mcp[key]) for key in ("wrapper", "binary", "proxy")}
    python = Path(data["python"]["path"])
    paths.update((python, python.parent.parent, Path(data["node"]["path"]), entry.parents[4]))
    board_gate = _path(data["board_gate_root"])
    receipt = _path(data["receipt_root"])
    if not all(path.is_dir() for path in (board_gate, receipt)):
        raise ValueError(UNVERIFIED)
    allowed_paths = cfg.lane_write_boundary.protected_paths
    if not all(any(path.is_relative_to(root) for root in allowed_paths) for path in (board_gate, receipt)):
        raise ValueError(UNVERIFIED)
    for path in paths:
        if not any(path.is_relative_to(root) for root in allowed_paths):
            for parent in (path, *path.parents):
                info = parent.stat()
                if info.st_uid != 0 or info.st_mode & 0o022:
                    raise ValueError(UNVERIFIED)
    return data


def authorize(runner, attempt, harness, env, gate, policy):
    generation = neurohub.route_generation(env)
    if ((attempt.task_id, runner.agent.name) != (TASK, LANE)
            or policy is None or runner.cfg.guarded_reload is None or harness != "pi"
            or neurohub.account_ref(harness, env) != "neurohub/gemini"
            or env.get(neurohub.WORK_VAR) != "1" or env.get(neurohub.PILOT_VAR) != "1"
            or not generation or gate.get("RES_TASK_ROUTE_GENERATION") != generation):
        return None
    try:
        receipt = ops_review.check_gate(gate, task_id=attempt.task_id, agent_id=runner.agent_id,
                                        lane=runner.agent.name, mode=attempt.mode)
        if receipt is None:
            return None
        data = read_binding(runner.cfg)
        if (any(data[key] != receipt[key] for key in SUBJECT)
                or data["harness"] != harness or data["boundary_sha256"] != policy.digest
                or data["route_generation"] != generation):
            return None
        return data
    except (OSError, ValueError, KeyError, TypeError, RecursionError, RuntimeError, lane_writer_lock.Refused):
        return None


def launch_argv(data, argv, policy):
    if (not argv or Path(argv[0]).resolve(strict=True) != Path(data["bridge"])
            or "--read-only" not in argv[1:]):
        raise ValueError(UNVERIFIED)
    python = data["python"]["path"]
    protected = {data["runner_state"], data["runner_release"], str(policy.witness), str(PROJECTION.parent),
                 str(Path(data["bridge"]).parent), data["board_gate_root"], data["receipt_root"]}
    payload = {**data, "protected_paths": sorted(protected)}
    return [python, "-I", "-S", "-B", "-c", BRIDGE_BOOTSTRAP, data["bridge"], *argv[1:]], json.dumps(payload)


def launch_environment(env, proof):
    # The trusted Python starts isolated and child tools inherit a fixed PATH.
    # Ambient loader variables and extra binary selectors never cross this boundary.
    home = pwd.getpwuid(os.getuid()).pw_dir
    retained = {name: value for name, value in env.items()
                if name.startswith("MESH_RUNNER_") or name.startswith("_MESH_RUNNER_PROMPT_")}
    return {**retained, "HOME": home, "PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin",
            "LANG": "en_US.UTF-8", HANDOFF: proof}
