"""Side services as processes of their own: ``mesh-runner service <chat|editor|gmail> --config runner.toml``.

Chat answers people and the editor answers CI jobs on a deadline; the Gmail observer may wait a minute on its
reader. None of them is a step in the life of a task, and none may stop working because the task loop is busy,
restarting or crashed, nor slow a lane's tick down. Listed in the top-level ``service_processes``, a service
leaves the runner process: the runner starts nothing of it in-process and its ``Supervisor`` runs
``mesh-runner service <name>`` instead. Unlisted (the default), everything stays as it was.

A service process works on the runner's state directory as the runner does:

- chat: the claim loops and turn workers of ``services.serve_chat`` over lanes built for the chat agents only
  (``runner.chat_lanes``); tmux windows, the host cap and the chat files are shared through the filesystem;
- editor: the editor-job routes and their operator control (``services.attach_editor``) on a listener of its
  own, ``[extension] port + 1`` (``config.editor_port``); its ledger (``editor-jobs.sqlite``) is its own;
- gmail: ``gmail_watch.scan`` for every lane on its own schedule, writing the ``gmail_*`` rows and the outbox of
  the shared store; the lanes only read the wake rows.

The entry point needs no supervising parent: on a dedicated host it runs under its own launchd job. One
instance per service and state directory: ``<state_dir>/services/<name>.lock`` is held for the life of the
process (exit 3 when another holds it) and ``<name>.pid`` names the holder, so a runner that starts while a
service process is alive (its previous run crashed, or the operator's own job runs it) watches that process
instead of starting a second one.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading

from . import config as config_mod
from .service_supervisor import (
    BACKOFF_CAP as BACKOFF_CAP,
    BACKOFF_FIRST as BACKOFF_FIRST,
    EXIT_CONFIG as EXIT_CONFIG,
    EXIT_OK as EXIT_OK,
    EXIT_RUNNING as EXIT_RUNNING,
    HEALTHY_AFTER as HEALTHY_AFTER,
    LOG_ROTATE_BYTES as LOG_ROTATE_BYTES,
    STOP_GRACE as STOP_GRACE,
    InstanceLock as InstanceLock,
    Supervisor as Supervisor,
    _Service as _Service,
    _iso as _iso,
    _signal_group as _signal_group,
    service_dir as service_dir,
)

log = logging.getLogger("mesh_runner")

NAMES = config_mod.SERVICE_NAMES


# ---------------------------------------------------------------------- the services
def gmail_clients(cfg) -> list:
    """One Mesh client per lane for the Gmail service; ``[runner] idempotency_keys`` applies to them as
    to the lanes' own clients, so the rollback also covers the Gmail outbox comments."""
    from .mesh import MeshClient
    lanes = []
    for a in cfg.agents:
        mesh = MeshClient(cfg.mesh_url, a.key, basic_auth=cfg.mesh_basic_auth, bearer=cfg.extension_token)
        mesh.idempotency_keys = cfg.idempotency_keys
        lanes.append((a.name, mesh))
    return lanes


def run_gmail(cfg, stop: threading.Event) -> int:
    """The Gmail observer of every lane, every ``poll_seconds``: each due registration is read (one reader
    call at a time, each bounded by ``gmail_watch_timeout_seconds``) and committed, then pending comments are
    posted with the lane's key. A lane whose Mesh identity is unknown yet is retried on the next pass."""
    from . import gmail_watch
    from .mesh import MeshError
    from .store import Store
    store = Store(cfg.state_dir / "runner.sqlite")
    gmail_watch.ensure_schema(store.db)
    reader = gmail_watch.SubprocessReader(list(cfg.gmail_watch_reader), cfg.gmail_watch_timeout_seconds)
    lanes = gmail_clients(cfg)
    ids: dict[str, str] = {}
    busy: set[str] = set()
    log.info("gmail service: %d lane(s)", len(lanes))
    while not stop.is_set():
        for name, mesh in lanes:
            if stop.is_set():
                break
            if name not in ids:
                try:
                    ids[name] = str(mesh.me()["id"])
                except (MeshError, KeyError, TypeError) as e:
                    log.warning("gmail: %s has no Mesh identity yet: %s", name, type(e).__name__)
                    continue
            gmail_watch.scan(store, reader, mesh, ids[name], cfg.gmail_watch_interval_seconds, busy,
                             lambda reg, cls, name=name: _event(cfg, name, "gmail_alert", registration=reg,
                                                                error_class=cls), name)
        stop.wait(cfg.poll_seconds)
    return EXIT_OK


def _event(cfg, agent: str, kind: str, **detail) -> None:
    """One line of ``events.jsonl``, the file the lanes write their lifecycle events to (one short append)."""
    from .store import iso
    try:
        with open(cfg.state_dir / "events.jsonl", "a") as fh:
            fh.write(json.dumps({"at": iso(), "agent": agent, "kind": kind, **detail}, ensure_ascii=False) + "\n")
    except OSError as e:
        log.warning("event log: %s", e)


def run_editor(cfg, stop: threading.Event) -> int:
    """The editor-job routes and the operator editor control on ``[extension] host`` : ``editor_port``. The
    Mesh routes are off on this listener; on stop the editor drains first, then the listener closes."""
    from . import services
    from .extension_service import ExtensionService
    service = ExtensionService(cfg.state_dir, lambda kind, payload: [], cfg.extension_workspace_id,
                               tolerance=cfg.extension_tolerance_seconds, mesh_routes=False)
    services.attach_editor(service, cfg)
    port = config_mod.editor_port(cfg)
    service.serve(cfg.extension_host, port)
    log.info("editor service on %s:%s", cfg.extension_host, port)
    try:
        stop.wait()
    finally:
        service.shutdown()
    return EXIT_OK


def run_chat(cfg, stop: threading.Event) -> int:
    """Agent Chat over lanes built for the chat agents. A chat window left by a previous chat process is
    stopped on start (its session resumes on the next message), as a runner restart does today."""
    import types
    from . import services
    from .runner import chat_lanes
    host = types.SimpleNamespace(cfg=cfg, agents=chat_lanes(cfg))
    while not services.serve_chat(host, stop):           # Mesh unreachable at start: try again, never give up
        if stop.wait(30):
            return EXIT_OK
    stop.wait()
    return EXIT_OK


RUN = {"chat": run_chat, "editor": run_editor, "gmail": run_gmail}


def command(argv: list[str]) -> int:
    p = argparse.ArgumentParser(prog="mesh-runner service")
    p.add_argument("name", choices=NAMES)
    p.add_argument("--config", required=True)
    p.add_argument("--log-level", default="INFO")
    args = p.parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(), format=f"%(asctime)s %(levelname)s [{args.name}] %(message)s")
    try:
        cfg = config_mod.load(args.config)
    except (config_mod.ConfigError, OSError, ValueError) as e:
        print(f"service {args.name}: {e}", file=sys.stderr)
        return EXIT_CONFIG
    if args.name not in cfg.service_processes:
        # unlisted, the runner serves it in-process: a second copy would claim the same turns or jobs
        print(f"service {args.name}: not listed in service_processes of {args.config}", file=sys.stderr)
        return EXIT_CONFIG
    if args.name == "chat" and cfg.lane_write_boundary is not None:
        print("lane-write-boundary-standalone-chat-unverified", file=sys.stderr)
        return EXIT_CONFIG
    os.umask(0o077)                          # chat files, logs and tokens: the runner's own mode
    cfg.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock = InstanceLock(cfg.state_dir, args.name)
    if not lock.acquire():
        print(f"service {args.name}: already running (pid {lock.read_pid().get('pid', '?')})", file=sys.stderr)
        return EXIT_RUNNING
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        # set from a helper thread: Event.set() inside a handler can deadlock on the Event's own lock
        signal.signal(sig, lambda *_: threading.Thread(target=stop.set, daemon=True).start())
    try:
        lock.write_pid()
        log.info("service %s started (pid %d)", args.name, os.getpid())
        return RUN[args.name](cfg, stop)
    finally:
        lock.release()
        log.info("service %s stopped", args.name)
