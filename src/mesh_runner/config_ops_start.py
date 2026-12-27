"""Verify a one-start operator phase inside a held config transaction."""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import re
import stat
import time
from contextlib import contextmanager
from pathlib import Path

from . import config_receipt, op_pause
from .mesh import MeshError

PHASE = "OPS_START_READY"
HARNESS_LABEL_PREFIX = "runner-harness:"
LIMIT = 1024 * 1024


class InvalidPhase(ValueError):
    pass


def _require(condition):
    if not condition:
        raise InvalidPhase("config ops start phase absent or changed")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _positive_number(value):
    return type(value) in (float, int) and 0 < value < math.inf


def _validate_harness(harness):
    _require(isinstance(harness, str) and re.fullmatch(r"[a-z][a-z0-9-]*", harness))


def validate_scope(scope):
    fields = {"directory", "receipt_sha256", "owner_sha256", "fence", "phase_lock",
              "task", "request_id", "authorization"}
    if "expected_harness" in scope:
        _validate_harness(scope["expected_harness"])
        fields.add("expected_harness")
    _require(set(scope) == fields)
    _require(isinstance(scope["directory"], str) and Path(scope["directory"]).is_absolute()
             and all(_digest(scope[key]) for key in ("receipt_sha256", "owner_sha256", "fence")))
    lock = scope["phase_lock"]
    _require(isinstance(lock, str) and re.fullmatch(r"[0-9]+:[0-9]+", lock))


def _identity(st):
    return st.st_dev, st.st_ino


def _same(fd, path):
    _require(_identity(os.fstat(fd)) == _identity(path.lstat()))


@contextmanager
def _file(path, *, links=1):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as exc:
        raise InvalidPhase("config ops start file unavailable") from exc
    try:
        st = os.fstat(fd)
        _require(stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() and st.st_nlink == links
                 and not (st.st_mode & 0o077))
        yield fd
    finally:
        os.close(fd)


def _read(fd):
    raw = os.pread(fd, LIMIT + 1, 0)
    _require(len(raw) <= LIMIT)
    return raw


def _owner(cfg, directory, recorded):
    path = Path(cfg.config_path).parent.resolve() / "config-operation.lock"
    with _file(path) as fd:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise InvalidPhase("config operation lock is idle")
        raw = _read(fd)
        owner = json.loads(raw)
        _require(owner == recorded and owner["op_dir"] == str(directory) and owner["mode"] == "scoped-apply"
                 and owner["uid"] == os.getuid() and owner["lock"] == str(path)
                 and type(owner["pid"]) is int and owner["pid"] > 0)
        os.kill(owner["pid"], 0)
        _same(fd, path)
        return _sha(raw + repr(_identity(os.fstat(fd))).encode())


def _receipt(cfg, directory, lane, phase_fd):
    path = directory / "receipt.json"
    with _file(path) as fd:
        raw = _read(fd)
        _same(fd, path)
    receipt = json.loads(raw)
    _require(receipt["phase"] == PHASE and isinstance(receipt["operation"], str)
             and bool(receipt["operation"].strip()))
    token = receipt["token"]
    name = op_pause._check(token["name"], "token")
    _require(token["ns"] == op_pause.ALL and name.startswith("cfgop-") and token["ownership_journalled"] is True)
    _require(op_pause.tokens(cfg.state_dir, lane) == [f"{op_pause.ALL}/{name}"])
    path = cfg.state_dir / op_pause.DIRNAME / op_pause.ALL / name
    _require(path.parent.resolve() == cfg.state_dir.resolve() / op_pause.DIRNAME / op_pause.ALL)
    source = directory / ("token-" + name)
    with _file(path, links=2) as fd:
        dev, ino = _identity(os.fstat(fd))
        _require((token["dev"], token["ino"]) == (dev, ino))
        token_raw = _read(fd)
        pointer = json.loads(token_raw)
        _require(pointer["receipt_path"] == str(directory / "receipt.json")
                 and pointer["operator_pid"] == receipt["operation_owner"]["pid"])
        _same(fd, source)
        _same(fd, path)
    start = receipt["ops_start"]
    _require(type(start["schema"]) is int and start["schema"] in (1, 2)
             and start["lane"] == lane and _positive_number(start["expires_at"])
             and time.time() < start["expires_at"]
             and type(start["runner_pid"]) is int and start["runner_pid"] > 0
             and _positive_number(start["runner_started_unix"])
             and isinstance(start["release"], str) and bool(start["release"])
             and isinstance(start["assignee_id"], str) and bool(start["assignee_id"])
             and all(_digest(start[key]) for key in ("config_digest", "raw_sha256", "binding_sha256")))
    scope = {"directory": str(directory), "receipt_sha256": _sha(raw),
             "owner_sha256": _owner(cfg, directory, receipt["operation_owner"]),
             "fence": _sha(token_raw + f"{dev}:{ino}".encode()), "task": start["task_id"],
             "request_id": start["request_id"], "authorization": start["authorization"],
             "phase_lock": "{}:{}".format(*_identity(os.fstat(phase_fd)))}
    if start["schema"] == 2:
        harness = start["expected_harness"]
        _validate_harness(harness)
        _require(any(agent.name == lane and harness in agent.alt for agent in cfg.agents))
        scope["expected_harness"] = harness
    else:
        _require("expected_harness" not in start)
    return start, scope


@contextmanager
def phase(cfg, directory, lane):
    """Keep operator close/rollback serialized with the start, without waiting on the tick."""
    try:
        directory = Path(directory)
        st = directory.lstat()
        _require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not (st.st_mode & 0o077))
        directory = directory.resolve(strict=True)
        path = directory / "ops-start.lock"
    except (OSError, ValueError, TypeError) as exc:
        raise InvalidPhase("config ops start directory unavailable") from exc
    # Keep errors raised by the caller distinct from errors reading the phase.
    with _file(path) as fd:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            _same(fd, path)
            snapshot = _receipt(cfg, directory, lane, fd)
            _same(fd, path)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise InvalidPhase("config ops start phase unavailable") from exc
        yield snapshot


def check_binding(scope, task_id, request_id, authorization):
    _require((scope["task"], scope["request_id"], scope["authorization"])
             == (task_id, request_id, authorization))


def check_config(cfg, start):
    loaded = config_receipt.build(cfg, time.time())
    try:
        _require((start["release"], start["config_digest"]) == (loaded["release"], loaded["cfg_sha256"])
                 and start["raw_sha256"] == _sha(Path(cfg.config_path).read_bytes())
                 and start["binding_sha256"] == _sha((cfg.state_dir / "activated-release.json").read_bytes()))
    except OSError as exc:
        raise InvalidPhase("config ops start readback unavailable") from exc
    return loaded


@contextmanager
def runner_phase(runner, scope, task_id, *, fresh_task=False,
                 selected_harnesses: tuple[str, str, str] | None = None):
    _require(not runner.agent.paused
             and not op_pause.legacy_paused(runner.cfg.state_dir, runner.agent.name, runner.legacy_pause))
    with phase(runner.cfg, scope["directory"], runner.agent.name) as (start, current):
        _require(current == scope and start["assignee_id"] == runner.agent_id and start["task_id"] == task_id)
        loaded = check_config(runner.cfg, start)
        _require((start["runner_pid"], start["runner_started_unix"])
                 == (loaded["pid"], loaded["started_unix"]))
        expected = scope.get("expected_harness")
        if fresh_task:
            try:
                task = runner._task(task_id)
            except MeshError as exc:
                raise InvalidPhase("config ops task readback unavailable") from exc
            _require(eligible(runner, task_id, task))
            if expected:
                _require(isinstance(task.get("labels"), list))
                names = [label.get("name") if isinstance(label, dict) else label for label in task["labels"]]
                _require(all(isinstance(name, str) and name for name in names))
                _require([name for name in names if name.startswith("kind:")] == ["kind:ops"])
                _require([name for name in names if name.startswith(HARNESS_LABEL_PREFIX)]
                         == [HARNESS_LABEL_PREFIX + expected])
        if expected and selected_harnesses is not None:
            _require(selected_harnesses == (expected, expected, expected))
        yield


def eligible(runner, task_id, task):
    return (task and task.get("id") == task_id and runner._still_ours(task, "work")
            and {label for label in task.get("labels") or []
                 if isinstance(label, str) and label.startswith("kind:")} == {"kind:ops"})
