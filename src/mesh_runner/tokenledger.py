"""Opt-in turn and attempt telemetry. Only closed, validated rows enter the outbox."""
from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import queue
import re
import threading
import time
import uuid
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

from . import __version__, store, turn_usage
from . import tokenledger_diagnostics as diagnostics
from .adapters import acp

log = logging.getLogger(__name__)
_CLI = {"agy": "gemini", "zcode": "glm"}
_ENDPOINT = {"calls": "batches", "diagnostics": "diagnostics"}
_ACCOUNT_RE = r"[A-Za-z0-9._+-]{1,128}"
_MODEL_RE = r"[A-Za-z0-9._:/+\[\]-]{1,128}(?:@(?:[0-9]{1,16}|sha256:[0-9a-f]{16,64}))?"
_JUDGE_MODEL_RE = r"[A-Za-z0-9._:/+\[\]-]{1,128}"


def _label(value, pattern):
    return value if isinstance(value, str) and re.fullmatch(pattern, value) else None


def _uuid(value):
    return _label(value, r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def _identity(a, agent_id, model, effort):
    return {
        "attempt_id": _label(a.id, r"[A-Za-z0-9._:-]{1,64}"),
        "task_id": _uuid(a.task_id),
        "agent_id": _uuid(agent_id),
        "lane": _label(a.agent, r"[A-Za-z0-9._-]{1,64}"),
        "role_class": None,
        "cli": _label(_CLI.get(a.harness, a.harness), r"[a-z][a-z0-9-]{0,31}") or "unknown",
        "model": (_label(model, _MODEL_RE) if isinstance(model, str) and len(model) <= 128 else None) or "unknown",
        "effort": _label(effort, r"[a-z][a-z0-9_-]{0,15}"),
    }


def call_row(cfg, a, agent_id, result, launch, usage=None):
    identity = _identity(a, agent_id, result.model or launch.get("model"), launch.get("effort"))
    tokens = turn_usage.ledger_tokens(a.harness, result.usage if usage is None else usage)
    if tokens is None or not identity["attempt_id"] or not 1 <= a.turns <= 2147483647:
        return None
    key = f"runner:{cfg.host}:{a.id}:{a.turns}"
    if len(key) > 200:
        key = "runner:" + hashlib.sha256(key.encode()).hexdigest()
    session = _label(result.session_id or a.session_id, r"[A-Za-z0-9._:-]{1,128}")
    ref = launch.get("account_ref") or ""
    account = _label(ref.partition("/")[2] if "/" in ref else ref, _ACCOUNT_RE)
    started = turn_usage._time(launch.get("started_at")) or turn_usage._time(a.turn_started_at)
    return dict(identity, session_id=session or a.id, account=account, message_id=key, turn=a.turns,
                ts=turn_usage._rfc3339(started) if started else store.iso(),
                tokens=tokens, parser_version=__version__)


def _acp_call_row(cfg, a, agent_id, result, launch):
    if not a.log_path or result.native_turn != a.turns or result.session_id != a.session_id:
        return None
    dimensions = acp.ledger_dimensions(Path(a.log_path), result.usage)
    if not dimensions:
        return None
    model, effort, calls = dimensions
    if not _valid_model(model):
        return None
    row = call_row(cfg, a, agent_id, replace(result, model=model), {**launch, "effort": effort})
    if row:
        row["provider_calls"] = calls
    return row


def diagnostic_row(a, agent_id, events, usage):
    latest = usage[max(usage)] if usage else {}
    row = _identity(a, agent_id, latest.get("model"), latest.get("effort"))
    if not row["attempt_id"] or not row["lane"]:
        return None
    return dict(row, **diagnostics.analyze(a, events, usage), mast_flags=None, judge_model=None)


def _read_diagnostics(path, a, agent_id):
    # A worker must own its SQLite connection. Never queue a transcript or event history.
    db = store.Store(path, initialize=False, readonly=True)
    try:
        events = db.events(a.id)
    finally:
        db.close()
    usage = {}
    for _, kind, detail in events:
        if kind == "tokenledger_usage":
            counters = json.loads(detail)
            usage[counters["turn"]] = counters
    return diagnostic_row(a, agent_id, events, usage)


def batch(cfg, kind, row):
    version = "1.2" if kind == "calls" else "1.0"
    if "provider_calls" in row:
        version = "1.3"
    return {
        "schema_version": version,
        "batch_id": str(uuid.uuid4()),
        "sent_at": store.iso(),
        "collector": {"host": cfg.host, "version": f"{__version__}-runner"},
        kind: [row],
    }


def _valid_model(value):
    return isinstance(value, str) and len(value) <= 128 and _label(value, _MODEL_RE) is not None


def _sanitize_body(kind, body):
    """Strip invalid account/model/judge_model labels (including emails) before spool/network egress."""
    if kind not in _ENDPOINT:
        return body
    try:
        data = json.loads(body)
    except Exception:
        return body
    rows = data.get(kind) if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return body
    changed = False
    for row in rows:
        if not isinstance(row, dict):
            continue
        if kind == "calls" and row.get("account") is not None and _label(row["account"], _ACCOUNT_RE) is None:
            row["account"] = None
            changed = True
        if row.get("model") is not None and not _valid_model(row["model"]):
            row["model"] = "unknown"
            changed = True
        if kind == "diagnostics" and row.get("judge_model") is not None and _label(row["judge_model"], _JUDGE_MODEL_RE) is None:
            row["judge_model"] = None
            changed = True
    if not changed:
        return body
    return json.dumps(data, separators=(",", ":"), allow_nan=False).encode()


def post(cfg, kind, body):
    """Use a direct HTTPS connection. Redirects never receive the ingest credential."""
    body = _sanitize_body(kind, body)
    url = urlsplit(cfg.url)
    conn = http.client.HTTPSConnection(url.hostname, url.port, timeout=cfg.timeout_seconds)
    try:
        conn.request("POST", f"{url.path}/api/ingest/v1/{_ENDPOINT[kind]}", body, {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + cfg.credential(),
        })
        return conn.getresponse().status
    finally:
        conn.close()


class Spool:
    """One writer per runner. Rename publishes a complete batch; retries replay its exact bytes."""

    def __init__(self, cfg, state_dir):
        self.cfg = cfg
        self.root = state_dir / "tokenledger"
        # A reconfigured destination must never drain a previous workspace's pending rows.
        route = f"{cfg.url}\0{cfg.host}\0{cfg.token_file}\0{cfg.token_env}"
        self.route = hashlib.sha256(route.encode()).hexdigest()[:24]

    def put(self, kind, row):
        body = _sanitize_body(kind, json.dumps(batch(self.cfg, kind, row), separators=(",", ":"), allow_nan=False).encode())
        self.root.mkdir(mode=0o700, exist_ok=True)
        files = list(self.root.glob("*.json"))
        if (len(files) >= self.cfg.spool_max_rows
                or sum(p.stat().st_size for p in files) + len(body) > self.cfg.spool_max_bytes):
            log.warning("tokenledger drop reason=spool_full kind=%s count=1", kind)
            return
        path = self.root / f"{time.time_ns():020d}-{self.route}-{kind}-{uuid.uuid4().hex}.json"
        pending = self.root / ".pending"
        pending.unlink(missing_ok=True)
        with pending.open("xb") as fh:
            fh.write(body)
        os.replace(pending, path)

    def drain(self):
        blocked = set()
        for path in sorted(self.root.glob(f"*-{self.route}-*.json")):
            kind = path.name.split("-")[2]
            if kind not in _ENDPOINT or kind in blocked or not getattr(self.cfg, "send_" + kind):
                continue
            try:
                status = post(self.cfg, kind, _sanitize_body(kind, path.read_bytes()))
            except Exception as exc:
                log.warning("tokenledger retry kind=%s error=%s", kind, type(exc).__name__)
                blocked.add(kind)
                continue
            if 200 <= status < 300:
                path.unlink()
            elif 400 <= status < 500:
                path.unlink()
                log.warning("tokenledger drop reason=http status=%d kind=%s count=1", status, kind)
            else:
                log.warning("tokenledger retry kind=%s status=%d", kind, status)
                blocked.add(kind)


def publisher(cfg):
    settings = getattr(cfg, "tokenledger", None)
    if settings and (settings.send_calls or settings.send_diagnostics):
        return Publisher(settings, cfg.state_dir)
    return None


class Publisher:
    """One bounded queue shared by the lanes. Network and transcript reads run off the tick."""

    def __init__(self, cfg, state_dir):
        self.spool = Spool(cfg, state_dir)
        self.jobs = queue.Queue(maxsize=min(256, cfg.spool_max_rows))
        self.lock = threading.Lock()
        self.worker = None

    def turn(self, runner, a, result, usage, launch):
        cfg = self.spool.cfg
        if a.harness == "acp":
            if cfg.send_calls and result.usage:
                snapshot, agent_id = replace(a), runner.agent_id
                self.submit("calls", lambda: _acp_call_row(cfg, snapshot, agent_id, result, launch))
            return
        # Mesh uses the session delta for Claude. Preserve the turn-only details
        # (thinking and cache lifetimes) that are absent from modelUsage.
        row = call_row(cfg, a, runner.agent_id, result, launch, {**result.usage, **usage})
        if row is None:
            return
        if cfg.send_calls:
            self.submit("calls", lambda: row)
        if cfg.send_diagnostics:
            counters = {key: row["tokens"][key] for key in ("cache_read", "output", "reasoning")}
            counters.update(turn=a.turns, model=row["model"], effort=row["effort"],
                            cache_peak=result.peak_cache_read)
            runner.store.event(a.id, "tokenledger_usage", json.dumps(counters))

    def ended(self, runner, a):
        if not self.spool.cfg.send_diagnostics or a.harness == "acp":
            return
        try:
            path = runner.store.path
            agent_id = runner.agent_id
            snapshot = replace(a)
            self.submit("diagnostics", lambda: _read_diagnostics(path, snapshot, agent_id))
        except Exception as exc:
            log.warning("tokenledger drop reason=diagnostics error=%s count=1", type(exc).__name__)

    def submit(self, kind, build):
        try:
            self.jobs.put_nowait((kind, build))
        except queue.Full:
            log.warning("tokenledger drop reason=queue_full kind=%s count=1", kind)
        self.tick()

    def tick(self):
        try:
            with self.lock:
                if self.worker and self.worker.is_alive():
                    return
                if self.jobs.empty() and not self.spool.root.exists():
                    return
                self.worker = threading.Thread(target=self._flush, name="tokenledger", daemon=True)
                self.worker.start()
        except Exception as exc:
            log.warning("tokenledger retry error=%s", type(exc).__name__)

    def _flush(self):
        try:
            while True:
                try:
                    kind, build = self.jobs.get_nowait()
                except queue.Empty:
                    break
                try:
                    row = build()
                    if row is not None:
                        self.spool.put(kind, row)
                except Exception as exc:
                    log.warning("tokenledger drop kind=%s error=%s count=1", kind, type(exc).__name__)
            self.spool.drain()
            if self.spool.root.exists() and not any(self.spool.root.iterdir()):
                self.spool.root.rmdir()
        except Exception as exc:
            log.warning("tokenledger retry error=%s", type(exc).__name__)
