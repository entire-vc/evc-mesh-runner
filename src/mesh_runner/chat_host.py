"""Wires the chat service into a runner: the per-agent launch plan and the loop thread.

The plan asks the agent's env command for routing (account, profile, identity) to one of the
lane's interactive adapters or to native agy with its scoped chat MCP.

chat_workspace: ``none`` and ``read`` run in the agent's profile directory with no repository
checkout. ``write`` leases a slot of the agent's card worktree pool (its first configured repo)
for the life of the chat session and returns it when the session stops (idle, Stop, eviction,
delete); the session runs with the slot as its working directory and the harness confines its writes to it
(Codex: its workspace-write sandbox). A harness with no such sandbox (Claude) is refused with
``chat_workspace_unconfinable`` rather than run unconfined.
The agent's profile directory is not the cwd, so its CLAUDE.md is not loaded in a write chat. A pool with no free
slot refuses the turn with ``chat_workspace_busy``.
"""
from __future__ import annotations

import logging
import threading
import time
import uuid
from pathlib import Path

from . import interactive
from .adapters.agy import AgyAdapter
from .chat_announce import build_snapshot
from .chat_delivery import DriverDelivery, session_id_for as session_id_for, window_key
from .chat_lane import lane_of
from .chat_machine import build_prompt, chat_dir, delete_chat, fetch_attachments, stop_window
from .chat_pool import ChatPool
from .chat_protocol import ChatClient, ChatError
from .chat_service import ChatService
from .chat_token import CHAT_TOKEN_READY
from .host_admission import HostAdmission
from .interactive import CHAT_PREFIX, InteractiveAdapter, read_meta
from .workspace import WorkspaceError

log = logging.getLogger("mesh_runner")
# A claim that gets no answer is a lost connection (nothing at Mesh sees it, the runner waits for its own
# read timeout), so the poll is short and the read timeout tight: a turn queued meanwhile waits for one
# poll plus the slack, not for the 45 s the old 30 s poll + 15 s slack took to give up.
STEP_TIMEOUT = 3
REAP_EVERY = 30.0


def claim_key(ar, fallback: str) -> str:
    """The key a chat claim for agent ``ar`` is made with: Mesh authorises a claim per agent key, so the
    agent's own key; ``fallback`` (``[chat] credential_file``) only for an agent with no key of its own."""
    return getattr(ar.agent, "key", "") or fallback


def runtime_snapshot(pool: ChatPool, tmux, names: dict[str, str]) -> dict | None:
    """The chat runtime snapshot the announcement carries. ``names``: Mesh agent id -> runner agent name.
    A process is alive when its chat window is listed with a live pane; card windows are never looked at.
    An unreadable tmux list gives no snapshot (Mesh ages the last one to unknown), never "nothing alive"."""
    panes = tmux.panes_strict()
    if panes is None:
        return None

    def alive(agent: str, thread: str) -> bool:
        name = names.get(agent)
        return bool(name) and panes.get((interactive.session_name(name), window_key(thread)), False)
    return build_snapshot(pool.sessions(), alive, pool.max_per_agent)


class ChatRefused(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


CHAT_POLL, CHAT_SETTLE = "0.2", "0.3"
HISTORY_LIMIT = 20                                          # messages a new session of an old chat is fed


ENV_TTL = 30.0
_env_cache: dict[tuple[int, bool], tuple[float, dict, str, object, object]] = {}
_env_lock = threading.Lock()


def routed(ar, clock=time.monotonic, ttl: float = ENV_TTL, *, for_chat: bool = False) -> tuple[dict, str, object]:
    """The lane's env, harness and profile. API Chat has its own cache entries so the Answer Desk and
    metadata receiver keep the lane's ordinary route. The env command runs synchronously on the first
    call for a route. After the TTL it refreshes in the background while callers use the cached route.
    The entry holds its lane owner so an object's recycled id cannot match another lane's entry."""
    lane = lane_of(ar)
    owner = lane.owner
    key = (id(owner), for_chat)
    lock = _agent_lock(owner)
    with lock:
        with _env_lock:
            hit = _env_cache.get(key)
        if hit is None or hit[4] is not owner:
            return _store(lane, clock, lane.read_env(for_chat=for_chat), for_chat=for_chat)
        with _env_lock:
            refresh = clock() - hit[0] >= ttl and key not in _refreshing
            if refresh:
                _refreshing.add(key)
    if refresh:
        threading.Thread(target=_refresh, args=(lane, clock, lock, for_chat),
                         name="chat-env-refresh", daemon=True).start()
    return dict(hit[1]), hit[2], hit[3]


def _agent_lock(ar) -> threading.RLock:
    with _env_lock:
        return _agent_locks.setdefault(id(ar), threading.RLock())


def pinned(adapter, profile):
    """A private copy of ``adapter`` routed to ``profile``: the command line of a chat turn is built from
    the entry its env came from, whatever a card turn sets on the shared adapter meanwhile."""
    import copy
    own = copy.copy(adapter)
    base = getattr(adapter, "base", None)
    if base is not None:
        object.__setattr__(own, "base", copy.copy(base))
        target = own.base
    else:
        target = own
    if profile is not None and hasattr(target, "profile"):
        target.profile = profile
    return own


def require_lane_driver(lane, adapter) -> None:
    boundary = getattr(lane.cfg, 'lane_write_boundary', None)
    if boundary is None:
        return
    policy = getattr(lane.owner, '_lane_write_policy', None)
    if (policy is None or not isinstance(adapter, InteractiveAdapter)
            or getattr(adapter, 'write_policy', None) != policy
            or getattr(adapter, 'tmux_socket', None) != boundary.tmux_socket):
        raise ChatRefused('lane_write_boundary_unverified', 'chat adapter has no verified lane write policy')


_refreshing: set[tuple[int, bool]] = set()
_agent_locks: dict[int, threading.RLock] = {}


def _store(lane, clock, raw: dict, *, for_chat: bool) -> tuple[dict, str, object]:
    from .runner_env import session_env
    env, harness, profile = lane.route_env(raw, for_chat=for_chat)          # pure: derived from the read env alone
    env = session_env(env)                                # what a session gets: the allowlisted runner env + the lane's
    with _env_lock:
        _env_cache[(id(lane.owner), for_chat)] = (clock(), dict(env), harness, profile, lane.owner)
    return dict(env), harness, profile


def _refresh(lane, clock, lock, for_chat: bool) -> None:
    try:
        raw = lane.read_env(for_chat=for_chat)                    # the slow part, no lock held
        with lock:
            _store(lane, clock, raw, for_chat=for_chat)
    except Exception as e:                       # the stale entry stays; the next call tries again
        log.warning("chat env refresh: %s", type(e).__name__)
    finally:
        with _env_lock:
            _refreshing.discard((id(lane.owner), for_chat))


def routed_env(ar, clock=time.monotonic, ttl: float = ENV_TTL, *, for_chat: bool = False) -> dict:
    env, harness, _ = routed(ar, clock, ttl, for_chat=for_chat)
    if not harness:
        raise ChatRefused("headless_forbidden", "chats run in interactive sessions only")
    return env


MCP_NAME = "evc-mesh"
# the model otherwise reads "remember this" as its harness's own memory (seen live: a file write, no Mesh call)
MEMORY_NOTE = (f"Shared memory in this chat is the `remember` tool of the active Mesh server "
               f"(`{MCP_NAME}` or `{MCP_NAME}-chat`). "
               f"When the person asks you to remember something (\"remember this\"), call that tool.")


def with_chat_mcp(adapter, argv: list[str], cfg, token_file: str, *, launch_env: dict | None = None,
                  cwd: Path | None = None) -> list[str]:
    """Configure the chat MCP command with the thread's token file in its child environment.
    Interactive harnesses receive argv overrides. Agy reads a config from its chat workspace."""
    command = list(getattr(cfg, "chat_mcp_command", ()) or ())
    if not command:
        return argv
    url = getattr(cfg, "chat_mcp_url", "") or getattr(cfg, "mesh_url", "")
    env = {"MESH_API_URL": url, "MESH_CHAT_TOKEN_FILE": token_file}
    try:
        if cwd is not None:
            return adapter.with_workspace_chat_mcp(argv, cwd, MCP_NAME, command, env)
        argv = adapter.with_mcp(argv, MCP_NAME, command, env, launch_env=launch_env)
    except (OSError, ValueError):
        raise ChatRefused("chat_mcp_unavailable", "could not configure the scoped chat MCP server") from None
    return adapter.with_instructions(argv, MEMORY_NOTE)


def lease_slot(ar, thread: str) -> Path:
    """The chat's worktree slot: the one it already holds, else a new lease from the agent's pool."""
    lane = lane_of(ar)
    key = window_key(thread)
    held = lane.pool.leased_path(key)
    if held is not None:
        return held
    repos = list(getattr(lane.agent, "repos", None) or [])
    if not repos:
        raise ChatRefused("chat_workspace_no_repo", "chat_workspace=write: the agent has no repository configured")
    try:
        return lane.pool.lease(key, repos[0].name)
    except WorkspaceError as e:
        raise ChatRefused("chat_workspace_busy", f"no worktree slot for a chat: {e}"[:200]) from e


def return_slot(ar, thread: str) -> None:
    """Give the chat's slot back; an unsafe one (uncommitted work) stays held for the operator, never wiped."""
    pool = lane_of(ar).pool
    if pool is None:
        return
    for path, reason in pool.release(window_key(thread)):
        log.warning("chat %s: worktree %s kept: %s", window_key(thread), path, reason)


def attachment_dirs(ar, thread: str, harness: str, slot: Path | None) -> list[Path]:
    """Directories the chat session is started with besides its cwd: the chat's attachment directory, so a
    Claude session may read the files a message brings (they are saved outside its cwd, under the state
    directory; without the directory in its scope Read asks for a permission nobody in a chat window answers).
    The directory is stable per chat, so a session started for one message also reads the next one's files.
    Codex reads the whole disk in both of its sandboxes and a write chat's slot is its whole boundary, so
    neither gets one."""
    if slot is not None or harness != "claude":
        return []
    files = chat_dir(lane_of(ar).cfg.state_dir, thread) / "files"
    files.mkdir(parents=True, exist_ok=True, mode=0o700)
    return [files]


def session_for(adapter, ar, thread: str, env: dict) -> tuple[str, bool]:
    """``(session id, resume)`` of the session keyed by ``thread`` (its window ``window_key(thread)``): the one
    the window's metadata recorded, resumed when this machine still has its transcript; otherwise a new one,
    with the id stable per thread when the harness takes an id up front."""
    key = window_key(thread)
    meta = read_meta(adapter.dir, key)
    warm_id = str(meta.get("session_id") or "")
    sid = warm_id or (session_id_for(thread) if adapter.session_id_known_upfront else "")
    resume = bool(warm_id)
    if resume:
        profile_dir = lane_of(ar).agent.profile_dir
        try:
            note = adapter.prepare_resume(sid, profile_dir, env)
            known = adapter.session_known(sid, profile_dir, env)
        except OSError as e:
            note, known = f"could not carry the session over: {e}", True
        if note:
            log.info("chat %s: %s", key, note[:200])
        if not known:
            # the transcript is gone from this machine (deleted by hand, a lost account): --resume
            # would fail the turn, so a new session starts and is fed the chat's past from Mesh
            log.info("chat %s: session %s has no transcript on this machine; new session with history",
                     key, sid[:8])
            resume = False
            sid = str(uuid.uuid4()) if adapter.session_id_known_upfront else ""
    return sid, resume


def make_plan(ar, client: ChatClient, chat_workspace: str = "none"):
    """``plan(turn)`` for ``DriverDelivery``, bound to one lane ``ar`` (a ChatLane or an AgentRunner)."""
    ar = lane_of(ar)

    def plan(turn: dict):
        env, harness, profile = routed(ar, for_chat=True)  # account/profile routing, may raise
        adapter = ar.adapter_for(harness) if harness else None
        require_lane_driver(ar, adapter)
        native = isinstance(adapter, AgyAdapter)
        if not native and not isinstance(adapter, InteractiveAdapter):
            raise ChatRefused("headless_forbidden", "this harness has no supported chat launch")
        adapter = pinned(adapter, profile)
        acp_read_only = turn.get("acp_read_only") is True
        workspace = "read" if acp_read_only else chat_workspace
        thread = turn["thread_id"]
        key = window_key(thread)
        directory = chat_dir(ar.cfg.state_dir, thread)
        if native:
            adapter.dir = directory / "native"
        sid, resume = session_for(adapter, ar, thread, env)
        had_slot = workspace == "write" and ar.pool.leased_path(key) is not None
        slot = lease_slot(ar, thread) if workspace == "write" else None
        # a write chat runs IN its slot, so its write tools reach the slot and nothing else of the agent's
        # (the profile directory stays out of reach; the card sessions' profile-cwd + add-dir model is not used)
        cwd = slot or (adapter.dir if native else ar.agent.profile_dir)
        argv = (adapter.resume_argv if resume else adapter.start_argv)(sid, cwd, attachment_dirs(ar, thread, harness, slot))
        if not native:
            argv = interactive.with_host_reserve(argv, getattr(ar.cfg, "interactive_fast_reserve_sessions", 0))
            i = argv.index("--")
            # a chat answers a person: short polling and settle (the card defaults are 1 s / 1.5 s)
            argv = argv[:i] + ["--key", key, "--poll", CHAT_POLL, "--settle", CHAT_SETTLE] + argv[i:]
        # none/read: no repository, no writes; write: writes only in the slot. Both enforced by the harness.
        # lane: no repository and nothing denied here: the chat runs with the tools the lane's own arguments
        # allow, as its card turns do (the operator's choice: who may chat with the agent may use its tools)
        try:
            if native or workspace != "lane":
                argv = adapter.with_read_only(argv) if slot is None else adapter.with_slot_confined(argv)
        except NotImplementedError as e:
            if acp_read_only:
                raise ChatRefused("acp_read_only_unsupported", f"{harness} cannot run an ACP turn read-only") from e
            if slot is not None:
                if not had_slot:                            # leased just now; a held one may have a live window
                    return_slot(ar, thread)
                raise ChatRefused("chat_workspace_unconfinable", f"chat_workspace=write: {harness} {e}") from e
            if native:
                raise ChatRefused("chat_isolation_unsupported", "native agy cannot apply its chat profile") from None
            raise
        token = directory / "session-token"
        if native:
            if not getattr(ar.cfg, "chat_mcp_command", ()):
                raise ChatRefused("chat_mcp_unconfigured", "native agy requires a scoped chat MCP server")
            if turn.get(CHAT_TOKEN_READY) is not True or not token.is_file():
                raise ChatRefused("chat_token_unavailable", "could not issue a token for this chat")
            try:
                env = adapter.without_local_memory(dict(env))
                adapter.chat_profile(env, guard_sha256=getattr(ar.cfg, "chat_agy_guard_sha256", ""))
            except (OSError, ValueError, NotImplementedError):
                raise ChatRefused("chat_isolation_unsupported", "native agy cannot apply its chat profile") from None
            env.pop("MESH_AGENT_KEY", None)
            env.pop("MESH_CHAT_TOKEN_FILE", None)           # scoped MCP child only
            if adapter.admit(env):
                raise ChatRefused("agy_admission_refused", "native agy launch did not pass admission")
        else:
            env = adapter.without_local_memory(dict(env))
            env.pop("MESH_AGENT_KEY", None)                 # a chat writes with the scoped token
            env["MESH_CHAT_TOKEN_FILE"] = str(token)
        argv = with_chat_mcp(adapter, argv, ar.cfg, str(token), launch_env=env, cwd=cwd if native else None)
        history = None
        if not resume:                                      # a new session for an old chat: feed it the past
            try:
                history = client.history(thread, limit=HISTORY_LIMIT).get("messages") or None
            except ChatError as e:
                # status and code only, escaped: the message text comes from the server
                log.warning("chat %s: history (limit=%d, before=-) failed: %s %r", key, HISTORY_LIMIT,
                            e.status, str(e.error_code)[:60])
                history = None
            else:
                log.info("chat %s: history (limit=%d, before=-) gave %d messages", key, HISTORY_LIMIT,
                         len(history or ()))
        files = fetch_attachments(client, turn, ar.cfg.state_dir)
        prompt = build_prompt(turn, files, history)
        return argv, cwd, env, f"{MEMORY_NOTE}\n\n{prompt}" if native else prompt, harness
    return plan


class ChatHost:
    """One chat service for the agents this runner serves (those listed in the config)."""

    def __init__(self, runner, client: ChatClient, agent_ids: dict[str, str], max_per_agent: int,
                 host_cap: int, idle_minutes: float, chat_workspace: str = "none", pool: ChatPool | None = None):
        self.runner, self.client = runner, client
        self.by_id = agent_ids                              # Mesh agent id -> runner agent name
        self.boundary = getattr(runner.cfg, 'lane_write_boundary', None)
        self.tmux = (interactive.Tmux(runner.cfg.tmux_binary, socket_path=self.boundary.tmux_socket)
                     if self.boundary else interactive.Tmux(runner.cfg.tmux_binary))
        self.runners = {ar.agent.name: lane_of(ar) for ar in runner.agents}    # name -> ChatLane
        # one pool per runner: hosts of several agents share the host cap (each host has its own claim key)
        self.pool = pool or ChatPool(max_per_agent=max_per_agent, max_host=host_cap, idle_minutes=idle_minutes,
                                     host_used=self._card_sessions)
        pool = self.pool
        self.workspace = chat_workspace
        self.service = ChatService(client, list(agent_ids), pool, self._delivery, self._stop, self._delete,
                                   token_path=self._token_path)

    def _name(self, agent_id: str) -> str:
        return self.by_id[agent_id]

    def _own_windows(self) -> list[tuple[str, str]]:
        """Windows of this runner's agents only: the tmux server is shared with other runners on
        the host, whose card and chat windows are neither counted nor stopped here."""
        own = {interactive.session_name(name) for name in self.runners}
        return [(s, w) for s, w in self.tmux.all_windows() if s in own]

    def _card_sessions(self) -> int:
        try:
            return sum(1 for _, w in self._own_windows() if not w.startswith(interactive.CHAT_PREFIX))
        except Exception:
            return 0

    def _delivery(self, agent_id: str):
        ar = lane_of(self.runners[self._name(agent_id)])
        state = self.runner.cfg.state_dir
        admission = HostAdmission(interactive.state_root(state),
                                  getattr(self.runner.cfg, "interactive_max_sessions", 20), self.tmux,
                                  fast_reserve=getattr(self.runner.cfg, "interactive_fast_reserve_sessions", 0))
        return DriverDelivery(ar.routed_harness, make_plan(ar, self.client, self.workspace),
                              state / "chat" / "logs", isolate_driver=self.boundary is not None,
                              native_admission=admission)

    def _return_if_gone(self, name: str, thread: str) -> None:
        """Give the chat's slot back once its window is confirmed gone by a listing that tmux answered;
        a window that survived the kill, or an unreadable list, keeps the slot (the restart sweep returns it)."""
        listed = self.tmux.windows_strict()
        key, session = window_key(thread), interactive.session_name(name)
        if listed is None or (session, key) in listed:
            log.warning("chat %s: window not confirmed stopped, worktree slot kept", key)
            return
        return_slot(self.runners[name], thread)

    def _stop(self, agent_id: str, thread: str) -> None:
        stop_window(self.tmux, self.runner.cfg.state_dir, self._name(agent_id), thread)
        if self.workspace == "write":
            self._return_if_gone(self._name(agent_id), thread)

    def _delete(self, agent_id: str, thread: str) -> bool:
        name = self._name(agent_id)
        # transcripts live under the agent's routed account; no env, no delete (the failure is acked and retried)
        env = routed_env(self.runners[name], for_chat=True)
        found = delete_chat(self.tmux, self.runner.cfg.state_dir, name, thread, env)
        if self.workspace == "write":                       # after the window is gone; a failed delete is retried
            self._return_if_gone(name, thread)
        return found

    def _token_path(self, turn: dict) -> Path:
        return chat_dir(self.runner.cfg.state_dir, turn["thread_id"]) / "session-token"

    def _stop_orphans(self) -> None:
        """Chat windows that outlived a runner restart are not in the pool: stop them (the
        session stays resumable from its metadata), so the limits and idle rules hold. Covers every
        agent of the runner, so it runs once before the claim loops start, never inside a loop."""
        swept = False
        try:
            own = {interactive.session_name(name) for name in self.runners}

            def chat_windows():
                listed = self.tmux.windows_strict()
                if listed is None:
                    raise OSError("tmux window list unavailable")      # an unreadable list looks like an empty one
                return [(s, w) for s, w in listed if s in own and w.startswith(interactive.CHAT_PREFIX)]
            for session, window in chat_windows():
                self.tmux.kill_window(session, window)
            swept = not chat_windows()                                 # confirmed gone, not assumed
        except Exception as e:
            log.warning("chat orphan sweep: %s", type(e).__name__)
        # every chat window is gone, so every chat lease is orphaned; after a failed sweep a window may still
        # be using its slot, and the leases stay until the next start
        if swept and getattr(self, "workspace", "none") == "write":
            for ar in self.runners.values():
                try:
                    for slot in (ar.pool.rows() if ar.pool is not None else ()):
                        if slot["state"] == "leased" and str(slot["attempt"]).startswith(CHAT_PREFIX):
                            for path, reason in ar.pool.release(slot["attempt"]):
                                log.warning("chat orphan %s: worktree %s kept: %s", slot["attempt"], path, reason)
                except Exception as e:
                    log.warning("chat orphan slots (%s): %s", ar.agent.name, type(e).__name__)

    def _claim_agents(self) -> list[str]:
        """Hold new turns before claim; active workers, commands and idle reap continue."""
        eligible = []
        for agent_id, name in self.by_id.items():
            try:
                reason = lane_of(self.runners[name]).transport_hold()
            except Exception:                        # a broken admission hook must not claim a turn
                continue
            if not reason:
                eligible.append(agent_id)
        return eligible

    def loop(self, stop: threading.Event) -> None:
        backoff, reaped = 1.0, 0.0
        try:
            self.service.recover()
        except Exception as e:
            log.warning("chat recover: %s", getattr(e, "error_code", type(e).__name__))
        while not stop.is_set():
            t0 = time.monotonic()
            eligible, gate_s = [], 0.0
            try:
                eligible = self._claim_agents()
                gate_s = time.monotonic() - t0
                self.service.step(STEP_TIMEOUT, claim_agents=eligible)
                backoff = 1.0
            except ChatError as e:
                # the time before the failure tells a stalled connection from a read timeout; gate and
                # claim apart say which of them it was
                claim_s = getattr(self.service, "claim_s", None)
                log.warning("chat claim (%s): %s after %.1fs (gate %.1fs, claim %s)%s",
                            ", ".join(self.by_id.values()), e.error_code, time.monotonic() - t0, gate_s,
                            "-" if claim_s is None else f"{claim_s:.1f}s", f" ({e})" if e.status == 0 else "")
                stop.wait(backoff)
                backoff = min(30.0, backoff * 2)
            except Exception as e:
                log.warning("chat loop: %s", type(e).__name__)
                stop.wait(backoff)
                backoff = min(30.0, backoff * 2)
            if time.monotonic() - reaped > REAP_EVERY:
                reaped = time.monotonic()
                try:
                    self.service.reap_idle()
                except Exception as e:
                    log.warning("chat reap: %s", type(e).__name__)
            if not eligible or self.service.free_slots() <= 0 or time.monotonic() < self.service.hold_until:
                stop.wait(1.0)
