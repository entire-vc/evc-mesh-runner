"""Answer desk: a question one lane asks another lane of this runner is answered without a request card.

``ask_agent`` opens a decision request on Mesh and delivers it to nobody, so the asking lane files a
``[decision]`` card for the addressee (``effects._file_decision``). For an addressee listed in
``[runner] cardless_question_lanes`` the desk replaces that card:

- asker side (``defer``, called from ``Effects.on_wait``): the question is put on the addressee's desk instead
  of a card when the addressee is a lane of this process, listed, not paused, its desk is live (the endpoint
  answered), using the serving lane whose own recipient key is scoped to the asking card's workspace.
  Multiple workspace lanes of the same recipient are supported; a missing scoped lane uses the ordinary
  card fallback. The wait carries ``cardless = {since, lane}``; the request is queued in the store.
- addressee side (``AnswerDesk.step``, one thread of the runner): for each queued request the desk runs one
  agent turn in the lane's profile, keyed by the ASKING card (a second question about it resumes the same
  session), asking it to answer with the Mesh command ``answer_decision``. The answer lands on the asking card
  and wakes the asker exactly as an answer on a request card does. Still open after the turn: one reminder
  turn; still open after that: failed. A turn that found no room on the host (every slot of the host cap busy
  for the driver's whole wait) reached nobody: no turn is spent, the request goes back to the queue and the
  next pass drives it again; a request the asker carded meanwhile is not pasted.
- fallback (``waiting``, called from ``Effects.adopt`` on every pass over the parked wait): the request card is
  filed through the usual path when 20 minutes passed since the first delivered turn, the desk failed the
  request, or the addressee cannot take it any more (paused, removed, not listed, desk disabled). Host-slot
  and queue waits do not spend these 20 minutes. The lane's transport gate holding its turns does: a held request
  is stamped with the moment the hold began (``held_since``) and the same 20 minutes run from it, so a gate that
  holds without end files the card instead of keeping the question; the hold is logged once per reason and the
  gate is asked again only after ``GATE_RETRY_SECONDS``. The stamp measures one continuous hold: the gate letting
  a turn through, or a host wait that keeps the gate from being asked, clears it on every request of the lane.
  A question is never lost.

A turn runs the way a chat turn runs (``chat_host`` / ``chat_delivery``): the lane's routed env and harness
(``chat_host.routed``: account routing), its transport gate (``ChatLane.transport_hold``), and ``DriverDelivery``
over either the lane's native headless adapter or its interactive tmux driver, no worktree, no card, no checkout.
Native turns hold a lease of the same host cap for their whole process lifetime. An interactive window key has
the chat prefix (``chat-ask<task>``), so the card reaper and ``make_room`` leave it alone and it counts against
the host cap; the desk stops it after ``IDLE_MINUTES`` (its metadata stays, so the next question resumes).

A desk session has no worktree. It runs with the lane's ordinary tools, as a request card does, and is told to
change no files; for the addressees of ``decision_request_metadata_only_recipients`` the harness denies commands
and writes, as it does on their request cards. A question that needs changes or a worktree is not answered
there: the prompt tells the agent to say so and stop without ``answer_decision``; the request stays open, the
reminder turn ends the same way, the desk fails it and the asker files the card.

A question the desk session itself puts to a third agent with ``ask_agent`` (on the asking card: a desk session
holds no card of its own) is delivered by the desk too (``_route_asks``): Mesh opens such a request and delivers it
to nobody, and no lane files its request card (``Effects._file_decision`` files one only from a turn on the asker's
own card; a desk turn has no card, no attempt and no wait). After the turn the desk reads the asking card for the
``ask_agent`` comments the lane wrote during it and puts each request on its addressee's desk queue (mark ``via =
desk``; the answer lands on the asking card, where its owner reads it). One that cannot go there (the addressee is
no scoped lane of this runner, not listed, paused, its desk off), or that the addressee's desk then fails, is
refused visibly: a comment on the asking card addressed to its owner names the request and the route (ask from that
card with ``ask_agent``, which files the request card). The refusal is retried until Mesh takes it (mark
``answer_desk_ask`` of the asking lane). The card read itself (back from the newest comment to the turn's start,
however long the card's history) is owed from the turn's
start (mark ``answer_desk_scan``): one that fails, or that a crash cut off, is read again until it succeeds or the
card is gone or Mesh confirms the lane is outside its project. A routed question no desk takes has no asker to
file its card, so it is refused the same way once its lane has no desk, or when it is still unanswered
``FALLBACK_SECONDS`` after its first delivered turn. Measured: a QA lane asked an operator lane
from a desk turn and the question sat unseen for two days, its asker sure it was being answered.

Known interaction: the chat service's start sweep (``ChatHost._stop_orphans``) kills every ``chat-*`` window of
its lanes, desk windows included, so a restart of the chat process can cut a running desk turn; the reminder
turn and the card fallback cover it.

Off (``cardless_question_lanes = []``): nothing here is built, no thread, no request, no mark.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import re
import threading
import time
import uuid
from pathlib import Path

from .mesh import DecisionInbox, MeshError, automation_comment

log = logging.getLogger("mesh_runner")

MARK = "answer_desk"                 # store mark: agent = addressee lane, task_id = "_desk:<request id>"
POLL_SECONDS = 30.0                  # at most one list read per lane in this time (the post-turn check aside)
DISABLED_SECONDS = 600.0             # a Mesh without the route (404) is asked again after this
ERROR_LOG_SECONDS = 60.0             # any other read failure is logged at most once a minute per lane
LEASE_SECONDS = 15 * 60.0            # one turn's limit; a ``running`` request older than this was cut by a crash
FALLBACK_SECONDS = 20 * 60.0         # after the first delivered turn; queue/host waits do not spend it
IDLE_MINUTES = 10.0                  # a desk session idle this long is stopped (resumable from its metadata)
STEP_SECONDS = 2.0
GATE_RETRY_SECONDS = 60.0            # a lane its transport gate held is asked again after this, not on every pass
KEEP_DAYS = 7                        # marks older than this are emptied
THREAD_PREFIX = "ask"                # window key chat-ask<task>: not hex, so never a chat thread's key
DONE = ("answered", "failed", "carded")
HOST_BUSY = "host_busy"              # a turn that found no room on the host: nothing reached the session
# A turn that ended on the harness, not on the addressee's choice: the desk asks once more before the
# asker files a card (26 of 302 unanswered desk requests in a week). A started turn that ends
# "cancelled" ran out of its lease while the addressee worked: asking again would paste the question
# into a session still busy with it, so it is not retried.
INFRA_ENDS = ("harness_error",)
GONE_CHECK_SECONDS = 2.0             # how often a turn waiting for room re-reads whether its request is still ours
ASK_MARK = "answer_desk_ask"         # store mark: agent = asking desk lane, task_id = "_desk:<request id>" of a
                                     # question its desk session asked (routed to a desk, or refused on the card)
ASK_SLACK_SECONDS = 60.0             # an ask comment stamped this much before the turn's start still belongs to it
                                     # (clock drift between this host and Mesh; an earlier desk ask is deduplicated)
REFUSE_RETRY_SECONDS = 60.0          # a refusal Mesh did not take, or a card read that failed, is retried after this
SCAN_MARK = "answer_desk_scan"       # store mark: agent = asking desk lane, task_id = "_desk:<desk request id>": the
                                     # asking card still to read for the questions its desk turn asked; written when
                                     # the turn starts, emptied once the read succeeds or access is lost; never pruned
SCAN_NONMEMBER_MARK = "answer_desk_scan_nonmember"  # lane and source task, shared by its owed reads
SCAN_RETRY_MAX_SECONDS = 3600.0      # a card read failing again and again is retried at least this often
# The comment Mesh writes for ``ask_agent`` (evc-mesh ``AskAgent``): the addressee's directory name and the request.
ASKED = re.compile(r"Question to (?P<to>.+?)\*\* · request `(?P<rid>[0-9a-fA-F-]{36})`")


def _key(rid: str) -> str:
    return "_desk:" + rid


def thread_of(task_id: str) -> str:
    """The session key of the questions about one asking card."""
    return THREAD_PREFIX + task_id


def _native_dir(state_dir: Path, name: str) -> Path:
    """Native sessions have their own metadata, separate from tmux windows of the same lane."""
    return Path(state_dir) / "answer_desk" / "native" / re.sub(r"[^A-Za-z0-9_-]", "_", name)


def _since(value: str) -> float:
    try:
        return dt.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


def prompt(lane: str, item: dict, read_only: bool = True, owner: str = "") -> str:
    """The question as the addressee reads it (the meaning of ``Effects._decision_ask``, with the command in
    place of a comment). ``read_only``: the session cannot run commands (see ``AnswerDesk.read_only``).
    ``owner``: the question was asked from another lane's desk turn (``via = desk``): nobody waits on it, the
    answer is read on the card by its owner."""
    rid = str(item.get("id") or "")
    asker = str((item.get("from_agent") or {}).get("name") or "another agent")
    task = item.get("task") or {}
    task_id = str(item.get("task_id") or task.get("id") or "")
    short = task_id[:8]
    question = "\n> ".join(str(item.get("question") or "").splitlines() or [""])
    if item.get("mention"):
        return (f"@{lane}, {asker} addressed you on task #{short} «{task.get('title', '')}» ({task_id}).\n\n"
                f"Request (verbatim):\n> {question}\n\n"
                f"Answer with a comment ON TASK {task_id}; start it with `Answer:`. "
                "There is no decision request: do not call answer_decision or a turn command. "
                "Do not take, move or edit the task. This session has no worktree; change no files. "
                + ("You cannot run commands. " if read_only else "Read and run only what the request names. ")
                + "If this needs changes or work you cannot do here, comment `Needs work:` with the reason; "
                  "the request then reaches you as an ordinary request card.")
    lands = (f"it writes the answer on task #{short}, where {owner} (its owner) and {asker} read it"
             if owner else f"it writes the answer on task #{short} and resumes {asker}")
    return (f"@{lane}, {asker} is waiting for your decision on task #{short} «{task.get('title', '')}» ({task_id}).\n\n"
            f"Question (verbatim):\n> {question}\n\n"
            f"Answer with the Mesh command `answer_decision` (request_id `{rid}`, answer: your decision and why): "
            f"{lands}. Do not take, move or edit #{short}.\n"
            f"An ordinary answer comment ON TASK {task_id} also counts; start it with `Answer:`. "
            + ("This session has no worktree and cannot run commands or change files (reading files and Mesh works). "
               "If a sound answer needs work you cannot do here, "
               if read_only else
               "This session has no worktree of its own: read and run what the question names where it is, and "
               "change no files. If a sound answer needs changes or a worktree of your own, ")
            + "do NOT call `answer_decision`: comment `Needs work:` with the reason and stop — the question then reaches you as an "
              "ordinary request card.")


def reminder(item: dict) -> str:
    if item.get("mention"):
        return "No answer was recorded. Comment on the source task with `Answer:` or `Needs work:` and the reason."
    rid = str(item.get("id") or "")
    asker = str((item.get("from_agent") or {}).get("name") or "the asking agent")
    return (f"Request `{rid}` from {asker} is still open: no answer was recorded. Call `answer_decision` now "
            f"with request_id `{rid}` and your answer. If a sound answer needs work this session cannot do, reply "
            f"with one line saying so and stop: the question will reach you as a request card.")


def desk_plan(ar, task_id: str, text: str, read_only: bool = True):
    """``plan(turn)`` for ``DriverDelivery``: the chat plan without the chat parts (no chat token, no history,
    no attachments). The lane's routed env as a card turn gets it (its agent key reaches the profile's Mesh
    MCP, which ``answer_decision`` needs), the profile directory as cwd. ``read_only``: the harness denies
    commands and writes; otherwise the lane's ordinary tools, as on a request card."""
    from .chat_delivery import window_key
    from .chat_host import pinned, require_lane_driver, routed, session_for
    from .chat_lane import lane_of
    from .interactive import InteractiveAdapter
    lane = lane_of(ar)

    def plan(turn: dict):
        env, harness, profile = routed(lane)
        adapter = pinned(lane.adapter_for(harness), profile)
        require_lane_driver(lane, adapter)
        interactive = isinstance(adapter, InteractiveAdapter)
        if not interactive:
            adapter.dir = _native_dir(lane.cfg.state_dir, lane.name)
        thread = thread_of(task_id)
        sid, resume = session_for(adapter, lane, thread, env)
        cwd = lane.agent.profile_dir
        argv = (adapter.resume_argv if resume else adapter.start_argv)(sid, cwd, [])
        if interactive:
            i = argv.index("--")
            argv = argv[:i] + ["--key", window_key(thread)] + argv[i:]
        if read_only:
            argv = adapter.with_read_only(argv)
        return argv, cwd, dict(env), text, harness
    return plan


class AnswerDesk:
    """The desk of every listed lane of one runner process. ``lanes``: every lane of the process (the asker
    side checks an addressee against them); ``store``: a connection of its own, used under ``lock``."""

    def __init__(self, cfg, lanes, store, *, clock=time.time, spawn=None, run_turn=None, tmux=None):
        self.cfg, self.store, self.clock = cfg, store, clock
        self.lanes = {ar.agent.name: ar for ar in lanes}
        wanted = {str(n).strip().casefold() for n in cfg.cardless_question_lanes}
        self.listed = {name for name in self.lanes if "*" in wanted or name.casefold() in wanted}
        self.spawn = spawn or (lambda fn: threading.Thread(target=fn, daemon=True, name="answer-desk-turn").start())
        self.run_turn = run_turn or self._drive
        self.tmux = tmux
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.live: dict[str, bool] = {}          # lane -> the endpoint answered (a desk not probed yet is not live)
        self.disabled_until: dict[str, float] = {}
        self.next_poll: dict[str, float] = {}
        self.inboxes: dict[str, tuple[float, DecisionInbox]] = {}
        self.busy: dict[str, str] = {}           # lane -> request id of its running turn
        self.error_logged: dict[str, float] = {}
        self.gate_next: dict[str, float] = {}    # lane -> when its transport gate may be asked again after a hold
        self.gate_held: dict[str, str] = {}      # lane -> the transport hold last logged
        self.hold_began: dict[str, float] = {}   # lane -> when the desk first saw its current transport hold
        self.idle: dict[tuple[str, str], float] = {}   # (lane, window) -> end of its last turn
        self._pruned = 0.0
        self._refusals_at = 0.0

    def _iso(self) -> str:
        return dt.datetime.fromtimestamp(self.clock(), dt.timezone.utc).isoformat(timespec="milliseconds")

    # ------------------------------------------------------------------ marks
    def _get(self, lane: str, rid: str) -> dict:
        with self.lock:
            row = self.store.mark(lane, _key(rid), MARK)
        try:
            data = json.loads(row[0]) if row and row[0] else {}
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}

    def _set(self, lane: str, rid: str, record: dict) -> None:
        with self.lock:
            self.store.mark(lane, _key(rid), MARK, json.dumps(record))

    def _marks(self, lane: str) -> dict[str, dict]:
        with self.lock:
            rows = self.store.marked(lane, MARK)
        out = {}
        for key, value in rows.items():
            try:
                out[key[len("_desk:"):]] = json.loads(value)
            except ValueError:
                continue
        return out

    def state(self, lane: str, rid: str) -> str:
        return str(self._get(lane, rid).get("state") or "")

    def _swap(self, lane: str, rid: str, record: dict) -> bool:
        """The desk's own write of a request it read earlier: written unless the request is already done
        (answered, failed or carded) in the store; the check and the write hold one lock, the one ``carded``
        holds. False when the stored state won: the asker filed the card meanwhile and it stays filed."""
        with self.lock:
            if self.state(lane, rid) in DONE:
                return False
            current = self._get(lane, rid)
            if current.get("first_turn"):
                record["first_turn"] = current["first_turn"]
            self._set(lane, rid, record)
            return True

    def _delivered(self, lane: str, rid: str, at: str = "") -> None:
        """Start the answer deadline once a prompt reached its session, never while it waits for room."""
        with self.lock:
            mark = self._get(lane, rid)
            if not mark or mark.get("state") in DONE or mark.get("first_turn"):
                return
            mark["first_turn"] = at or self._iso()
            self._set(lane, rid, mark)

    @staticmethod
    def _first_turn(mark: dict) -> str:
        # Marks from an older runner that already delivered a turn predate this field.
        return str(mark.get("first_turn") or (mark.get("since") if mark.get("turns") else "") or "")

    def _expired(self, mark: dict, now: float) -> str:
        """Why the request's answering time is up ('' = not yet): ``FALLBACK_SECONDS`` after its first delivered
        turn, or after its lane's transport gate began holding it (``held_since``: no turn starts while it holds)."""
        first = self._first_turn(mark)
        if first and now - _since(first) >= FALLBACK_SECONDS:
            return "not answered within %d minutes" % (FALLBACK_SECONDS // 60)
        held = str(mark.get("held_since") or "")
        if held and now - _since(held) >= FALLBACK_SECONDS:
            return "transport gate held it for %d minutes: %s" % (FALLBACK_SECONDS // 60, mark.get("held") or "?")
        return ""

    def recipient(self, addressee: dict, workspace: str):
        """The listed serving lane whose own agent key belongs to this recipient AND source workspace.

        An agent may have several lanes/keys. A grant in another workspace does not change a key's scope.
        """
        if not workspace or not addressee.get("id"):
            return None
        return next((ar for name, ar in self.lanes.items() if name in self.listed
                     and (getattr(ar, "me", None) or {}).get("id") == addressee["id"]
                     and str((getattr(ar, "me", None) or {}).get("workspace_id") or "") == workspace), None)

    # ------------------------------------------------------------------ who can take a question
    def _lane(self, name: str):
        name = str(name or "").casefold()
        return next((ar for n, ar in self.lanes.items() if n.casefold() == name and n in self.listed), None)

    @staticmethod
    def _paused(ar) -> bool:
        try:
            return bool(ar.paused())
        except Exception:
            return True

    def hold(self, name: str) -> str:
        """Why the desk of lane ``name`` cannot take a question now ('' = it can)."""
        ar = self._lane(name)
        if ar is None:
            return "not listed"
        if self.clock() < self.disabled_until.get(ar.agent.name, 0.0):
            return "desk disabled: Mesh has no decision-request list"
        if self._paused(ar):
            return "paused"
        if not self.live.get(ar.agent.name):
            return "desk not live yet"
        return ""

    def defer(self, asker: str, a, task: dict, wait: dict, addressee: dict | None, me: dict) -> bool:
        """Asker side: True when the question goes to the addressee's desk instead of a request card (the wait
        then carries ``cardless``). Anything uncertain answers False: the card is filed as before."""
        rid = str(wait.get("decision_request_id") or "")
        if not rid or wait.get("desk_fallback") or not addressee or not addressee.get("id"):
            return False
        card_ws = str((task or {}).get("workspace_id") or (me or {}).get("workspace_id") or "")
        ar = self.recipient(addressee, card_ws)
        if ar is None or ar.agent.name.casefold() == str(asker).casefold() or self.hold(ar.agent.name):
            return False
        lane = ar.agent.name
        known = self._get(lane, rid)
        if known.get("state") in ("failed", "carded"):
            return False
        at = self._iso()
        if not known:
            self._set(lane, rid, {"state": "queued", "at": at, "since": at, "task": a.task_id, "from": asker})
        wait["cardless"] = {"since": at, "lane": lane}
        log.info("%s: #%s question to %s goes to its answer desk (request %s), no request card", asker, a.task8,
                 lane, rid[:8])
        return True

    def still_waiting(self, wait: dict) -> str:
        """Asker side: '' while the desk may still answer the cardless question, otherwise why the card is due."""
        cardless = wait.get("cardless") or {}
        lane, rid = str(cardless.get("lane") or ""), str(wait.get("decision_request_id") or "")
        mark = self._get(lane, rid) if lane and rid else {}
        state = mark.get("state") or ""
        if state == "failed":
            return "the answer desk could not get an answer"
        if state == "answered":
            return ""                                     # the wake is on its way
        return self._expired(mark, self.clock()) or self.hold(lane)

    def carded(self, lane: str, rid: str, why: str) -> None:
        """The asker filed the card: the desk does not answer this request any more."""
        with self.lock:                                   # against the desk's own writes (``_swap``)
            record = self._get(lane, rid)
            if record.get("state") in DONE or not record:
                return
            record.update(state="carded", at=self._iso(), why=why[:120])
            self._set(lane, rid, record)

    def mention(self, ar, task: dict, mention: dict) -> bool:
        """Queue an addressed request without inventing an AskAgent/checkout for its author."""
        lane = ar.agent.name
        if lane not in self.listed or self._paused(ar) or self.clock() < self.disabled_until.get(lane, 0.0):
            return False
        workspace = str(task.get("workspace_id") or (getattr(ar, "me", None) or {}).get("workspace_id") or "")
        if workspace != str((getattr(ar, "me", None) or {}).get("workspace_id") or ""):
            return False
        cid = str(mention.get("comment_id") or "")
        if not cid:
            return False
        rid = "mention:" + cid
        with self.lock:
            if not self._get(lane, rid):
                at = self._iso()
                item = {"id": rid, "task_id": task["id"], "task": task, "mention": True,
                        "question": mention.get("comment_body") or "",
                        "from_agent": {"id": mention.get("author_id"), "name": mention.get("author_name")}}
                self._set(lane, rid, {"state": "queued", "at": at, "since": at, "task": task["id"],
                                      "via": "mention", "item": item, "mention": mention})
        return True

    def _fallback_mentions(self, now: float) -> None:
        """A mention has no parked asker to file its fallback. Retain it until the card is delivered."""
        for lane, ar in self.lanes.items():
            for rid, mark in self._marks(lane).items():
                if mark.get("via") != "mention" or mark.get("state") in ("answered", "carded"):
                    continue
                expired = bool(self._expired(mark, now))
                held = self.hold(lane)
                if mark.get("state") != "failed" and not expired and held in ("", "desk not live yet"):
                    continue
                if self.busy.get(lane) == rid or now < float(mark.get("fallback_next") or 0):
                    continue
                try:
                    delivered = ar._mention(mark["mention"], desk_fallback=True)
                    if delivered:
                        mark.update(state="carded", at=self._iso())
                    else:
                        mark.update(state="answered", at=self._iso(), why="source no longer needs delivery")
                except Exception as e:
                    mark.update(fallback_next=now + REFUSE_RETRY_SECONDS)
                    log.warning("%s: mention fallback %s: %s", lane, rid, type(e).__name__)
                self._set(lane, rid, mark)

    # ------------------------------------------------------------------ addressee side
    def attach(self) -> "AnswerDesk":
        for ar in self.lanes.values():
            effects = getattr(ar, "effects", None)
            if effects is not None:
                effects.desk = self
        return self

    def start(self, stop: threading.Event) -> None:
        self.stop = stop
        self._stop_orphans()
        threading.Thread(target=self.loop, args=(stop,), name="answer-desk", daemon=True).start()
        log.info("answer desk: lanes %s", ", ".join(sorted(self.listed)) or "-")

    def loop(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.step()
            except Exception as e:                        # one bad pass must not end the desk
                log.warning("answer desk: %s: %s", type(e).__name__, str(e)[:200])
            stop.wait(STEP_SECONDS)

    def step(self) -> None:
        now = self.clock()
        self._fallback_mentions(now)
        for name in sorted(self.listed):
            self._lane_step(self.lanes[name], now)
        if now - self._refusals_at >= REFUSE_RETRY_SECONDS:
            self._refusals_at = now
            self._retry_scans(now)
            self._sweep_routed(now)
            self._post_refusals(now)
        self._reap(now)
        self._prune(now)

    def _held(self, ar) -> str:
        if self._paused(ar):
            return "paused"
        for gate in ("memgate", "loadgate"):
            if getattr(getattr(ar, gate, None), "holding", False):
                return gate
        return ""

    def _read_inbox(self, ar, started_at: float) -> DecisionInbox:
        name = ar.agent.name
        self.inboxes.pop(name, None)
        inbox = ar.mesh.decision_requests("open")
        self.inboxes[name] = (started_at, inbox)
        return inbox

    def _poll(self, ar, now: float) -> DecisionInbox | None:
        name = ar.agent.name
        self.next_poll[name] = now + POLL_SECONDS
        try:
            inbox = self._read_inbox(ar, now)
        except MeshError as e:
            if e.status == 404:
                self.disabled_until[name] = now + DISABLED_SECONDS
                self.live[name] = False
                log.warning("%s: answer desk off for %d min: Mesh has no decision-request list (404)", name,
                            DISABLED_SECONDS // 60)
            elif now - self.error_logged.get(name, -1e9) >= ERROR_LOG_SECONDS:
                self.error_logged[name] = now
                log.warning("%s: answer desk: decision requests: %s", name, str(e)[:200])
            return None
        self.live[name] = True
        self.disabled_until.pop(name, None)
        return inbox

    def _lane_step(self, ar, now: float) -> None:
        name = ar.agent.name
        if name in self.busy:
            return
        if self._held(ar):
            self._unstamp(name)                           # a host wait spends nothing, a transport hold neither
            return
        if now < self.disabled_until.get(name, 0.0):
            return
        marks = self._marks(name)
        todo = {rid: m for rid, m in marks.items() if self._due(m, now)}
        for rid, mark in list(todo.items()):
            if mark.get("state") == "running" and mark.get("recovered"):
                # its retry was cut as well: failed, so the asker files the card
                mark.update(state="failed", at=self._iso(), why="cut twice without a result")
                del todo[rid]
                if not self._swap(name, rid, mark):
                    continue
                log.warning("%s: answer desk request %s: cut twice without a result; failed", name, rid[:8])
                self._failed_via_desk(name, rid, mark)
        if not self.live.get(name):                       # the probe: is the desk live on this Mesh at all
            if now >= self.next_poll.get(name, 0.0):
                self._poll(ar, now)
            if not self.live.get(name):
                return
        if not todo:
            return
        if now >= self.next_poll.get(name, 0.0) and self._poll(ar, now) is None:
            return
        polled_at, inbox = self.inboxes.get(name, (0.0, None))
        listed = {str(item["id"]): item for item in inbox.items} if inbox is not None else {}
        listed.update({rid: mark["item"] for rid, mark in todo.items() if mark.get("via") == "mention"})
        for rid, mark in sorted(todo.items(), key=lambda kv: kv[1].get("since") or ""):
            if rid in listed:
                continue
            # Only a complete walk begun after queuing can prove absence (a second of slack for the stamps).
            if inbox is not None and inbox.complete and polled_at > _since(mark.get("at") or "") + 1.0:
                mark.update(state="answered", at=self._iso(), why="no longer open")
                self._swap(name, rid, mark)               # answered meanwhile, withdrawn or deleted
        item = next((listed[rid] for rid, _ in sorted(todo.items(), key=lambda kv: kv[1].get("since") or "")
                     if rid in listed), None)
        if item is None:
            return
        if now < self.gate_next.get(name, 0.0):           # its transport gate held it a moment ago
            self._stamp_held(name, self.gate_held.get(name, ""), todo)    # a question come since counts too
            return
        from .chat_lane import lane_of
        try:
            reason = lane_of(ar).transport_hold()
        except Exception as e:
            reason = f"gate failed: {type(e).__name__}"
        if reason:
            self._transport_held(name, reason, todo, now)
            return
        self.gate_next.pop(name, None)
        if self.gate_held.pop(name, None):
            log.info("%s: answer desk: transport gate lets %s's questions through again", name, name)
        self._unstamp(name)                               # the hold ended for the whole queue, not just this one
        rid = str(item["id"])
        mark = todo[rid]
        if mark.get("state") == "running":                # cut by a crash: retried once
            mark["recovered"] = True
        mark.pop("held_since", None)
        mark.pop("held", None)
        mark.update(state="running", at=self._iso())
        if not self._swap(name, rid, mark):               # carded since this pass read it: the card has it
            return
        self.busy[name] = rid
        if not mark.get("host_busy") and not mark.get("infra_retry"):   # back from a full host or a harness retry: already started
            self._emit(ar, "answer_started", item)
        self.spawn(lambda: self._answer(ar, item))

    def _transport_held(self, name: str, reason: str, marks: dict[str, dict], now: float) -> None:
        """The lane's transport gate holds its turns: the gate is asked again after ``GATE_RETRY_SECONDS``, the
        reason is logged once (again only when it changes), and every queued request is stamped (``_stamp_held``)."""
        self.gate_next[name] = now + GATE_RETRY_SECONDS
        self.hold_began.setdefault(name, now)
        if self.gate_held.get(name) != reason:
            self.gate_held[name] = reason
            log.warning("%s: answer desk: transport gate holds %d question(s), request card after %d min: %s", name,
                        len(marks), FALLBACK_SECONDS // 60, reason[:300])
        self._stamp_held(name, reason, marks)

    def _stamp_held(self, name: str, reason: str, marks: dict[str, dict]) -> None:
        """Each queued request of a held lane keeps when its hold began (``held_since``, persisted across restarts),
        from which ``_expired`` counts its answering time: the later of the lane's hold and the request's own arrival,
        so a question that came between two gate calls (or before a list read showed it) counts from its arrival,
        not from when the desk next looked."""
        began = self.hold_began.get(name)
        if began is None or not reason:
            return
        for rid, mark in marks.items():
            if mark.get("held_since") and mark.get("held") == reason[:300]:
                continue
            if not mark.get("held_since"):
                start = max(began, _since(mark.get("since") or ""))
                mark["held_since"] = dt.datetime.fromtimestamp(start, dt.timezone.utc).isoformat(timespec="milliseconds")
            mark["held"] = reason[:300]
            self._swap(name, rid, mark)                   # a request carded meanwhile stays carded

    def _unstamp(self, name: str) -> None:
        """The lane's transport hold is no longer continuous (the gate let a turn through, or a host wait keeps
        it from being asked): no request of the lane keeps its ``held_since``; a hold seen again starts anew, and
        the gate is asked at the next pass."""
        self.hold_began.pop(name, None)
        self.gate_next.pop(name, None)
        for rid, mark in self._marks(name).items():
            if "held_since" not in mark or mark.get("state") in DONE:
                continue
            mark.pop("held_since", None)
            mark.pop("held", None)
            self._swap(name, rid, mark)

    def _due(self, mark: dict, now: float) -> bool:
        state = mark.get("state")
        if state == "queued":
            return True
        return state == "running" and now - _since(mark.get("at") or "") >= LEASE_SECONDS

    def _answer(self, ar, item: dict) -> None:
        name, rid = ar.agent.name, str(item["id"])
        task_id = str(item.get("task_id") or (item.get("task") or {}).get("id") or "")
        mark = self._get(name, rid)
        state, why, turns = "failed", "", 0
        started = None                                    # the clock at the first turn's start
        scan_new = False                                  # this run wrote the card read the turn owes
        try:
            owner = str(mark.get("owner") or "") if mark.get("via") == "desk" else ""
            if mark.get("state") == "running" and mark.get("recovered") and mark.get("turns"):
                texts = [reminder(item)]                  # the crashed run already asked once
            else:
                texts = [prompt(name, item, self.read_only(ar), owner=owner), reminder(item)]
            if "reply_since" not in mark:
                mark["reply_since"] = dt.datetime.fromtimestamp(self.clock() - ASK_SLACK_SECONDS, dt.timezone.utc).isoformat()
                try:
                    mark["prior_comments"] = [str(c.get("id")) for c in ar.mesh.comments_since(task_id, mark["reply_since"])]
                except MeshError:
                    # A failed comment read must not prevent an explicit answer_decision. Do not
                    # accept an older prose answer without the snapshot; the owed scan retries below.
                    mark["reply_since"] = dt.datetime.fromtimestamp(self.clock(), dt.timezone.utc).isoformat()
                    mark["prior_comments"] = []
                self._swap(name, rid, mark)
            for text in texts:
                if started is None:
                    started = self.clock()
                    scan_new = self._scan_open(ar, item, started)  # owed before the session can ask anything
                ended = self.run_turn(ar, rid, task_id, text)
                if ended == HOST_BUSY:
                    # no room on the host for the session: nothing reached it, so no turn is spent and the
                    # request goes back to the queue (the next pass drives it again, the full question first)
                    state, why = "queued", "no free session slot on the host"
                    break
                # Injected turn drivers may report only their final result. The ordinary driver records
                # delivery while it runs; preserve that timestamp rather than overwriting it at completion.
                self._delivered(name, rid, dt.datetime.fromtimestamp(started, dt.timezone.utc).isoformat())
                turns += 1
                self.idle[(name, task_id)] = self.clock()
                mark.update(turns=int(mark.get("turns") or 0) + 1)
                if not self._swap(name, rid, mark):
                    state = ""                            # carded during the turn: no reminder next to its card
                    break
                still = True if item.get("mention") else self._still_open(ar, rid)
                if still is None:
                    why = "the request list could not be read after the turn"
                    break
                if not still:
                    state, why = "answered", ""           # not the first turn's «still open» note
                    break
                if self._comment_answer(ar, item, mark):
                    state, why = "answered", ""
                    break
                if mark.get("needs_work"):
                    why = "the answer needs a work session"
                    break
                why = f"still open after {turns} turn(s) ({ended or 'no result'})"
            else:
                if turns and ended in INFRA_ENDS and not mark.get("infra_retry"):
                    # the harness, not the addressee, ended the turns: queue the request once more (the full
                    # question first); the asker's 20-minute fallback keeps running from the first turn
                    mark["infra_retry"] = ended
                    state, why = "queued", f"retried once after {ended}"
        except Exception as e:
            state, why = "failed", f"turn failed: {type(e).__name__}: {str(e)[:120]}"
            log.warning("%s: answer desk request %s: %s", name, rid[:8], why)
        finally:
            if state:
                mark.update(state=state, at=self._iso(), why=why)
                if state == "queued" and not why.startswith("retried once"):
                    mark.update(host_busy=int(mark.get("host_busy") or 0) + 1)
                if not self._swap(name, rid, mark):
                    state = ""                            # the asker filed the card meanwhile: it stays filed
            if started is not None and (turns or state != "queued"):    # a turn reached the session
                try:
                    self._scan_close(ar, rid)
                except Exception as e:                    # never the turn's own result; the read stays owed
                    log.warning("%s: answer desk: questions of the turn on #%s: %s: %s", name, task_id[:8],
                                type(e).__name__, str(e)[:160])
            elif scan_new:                                # nothing reached the session: nothing was asked
                self._scan_drop(name, rid)
            if state == "failed":
                self._failed_via_desk(name, rid, mark)
            self.busy.pop(name, None)
        if state == "queued":
            log.info("%s: answer desk request %s: %s; stays queued", name, rid[:8],
                     why if why.startswith("retried once") else "no free session slot on the host")
            return
        if not state:
            log.info("%s: answer desk request %s: carded meanwhile; the request card has it now", name, rid[:8])
            return
        self._emit(ar, "answer_done" if state == "answered" else "answer_failed", item, turns=turns, why=why)
        log.log(logging.INFO if state == "answered" else logging.WARNING, "%s: answer desk request %s from %s: %s%s",
                name, rid[:8], (item.get("from_agent") or {}).get("name") or "?", state, f" ({why})" if why else "")

    def _comment_answer(self, ar, item: dict, mark: dict) -> bool:
        """Only a fresh comment of this addressee can answer this turn. Use Mesh's answer transaction
        for a real request, so server waits and repeat-question protection see the same answer."""
        task_id = str(item.get("task_id") or (item.get("task") or {}).get("id") or "")
        prior = set(mark.get("prior_comments") or [])
        candidates = ar.mesh.comments_since(task_id, mark["reply_since"])
        for c in reversed(candidates):
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            meta = c.get("metadata") or {}
            body = str(c.get("body") or "").strip()
            if (str(c.get("id")) in prior or author != ar.me.get("id") or not body
                    or automation_comment(c) or meta.get("command") or meta.get("wakes") is False):
                continue
            if re.match(r"^(?:needs work|нужна (?:отдельная )?(?:карточка|рабочая сессия))\s*:", body, re.I):
                mark["needs_work"] = True
                return False
            # A progress note is not a decision, and a question the desk asks is not its answer.
            if re.match(r"^(?:принял|проверю|сделаю|проверяю|работаю|i(?:'ll| will)|checking|working on)\b", body, re.I):
                continue
            if body.startswith("@") or ("?" in body and not re.match(r"^(?:answer|ответ|решение)\s*:", body, re.I)):
                continue
            if item.get("mention"):
                return True
            try:
                ar.mesh.answer_decision(str(item["id"]), body, comment_id=str(c.get("id") or ""))
            except MeshError as e:
                if e.status != 409 or self._still_open(ar, str(item["id"])) is not False:
                    raise
            return True
        return False

    def read_only(self, ar) -> bool:
        """Whether the lane answers without commands. A request card gives its addressee the lane's ordinary
        tools, except the addressees of ``decision_request_metadata_only_recipients``, whose requests are
        confined by the harness; the desk keeps that split. Most questions between lanes ask for a verdict on
        a commit or a diff, which nobody can give without ``git`` (the first live question, 2026-11-11, was
        declined for that reason and went to a card)."""
        confined = set(getattr(self.cfg, "decision_request_metadata_only_recipients", None) or [])
        return str((getattr(ar, "me", None) or {}).get("id") or "") in confined

    def _still_open(self, ar, rid: str) -> bool | None:
        name, now = ar.agent.name, self.clock()
        try:
            inbox = self._read_inbox(ar, now)
        except MeshError as e:
            log.warning("%s: answer desk: decision requests after a turn: %s", name, str(e)[:200])
            return None
        if any(str(item["id"]) == rid for item in inbox.items):
            return True
        return False if inbox.complete else None

    # ------------------------------------------------------------------ questions a desk session asks
    def _scan_get(self, lane: str, rid: str) -> dict:
        with self.lock:
            row = self.store.mark(lane, _key(rid), SCAN_MARK)
        try:
            data = json.loads(row[0]) if row and row[0] else {}
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}

    def _scan_set(self, lane: str, rid: str, record: dict | None) -> None:
        with self.lock:
            self.store.mark(lane, _key(rid), SCAN_MARK, json.dumps(record) if record else "")

    def _scan_open(self, ar, item: dict, since: float) -> bool:
        """Record, before the turn starts, that ``item``'s card is owed a read for the questions the turn asks;
        True when this call wrote it. One left by a crashed run keeps its earlier start (its asks are owed too)."""
        name, rid = ar.agent.name, str(item["id"])
        task = item.get("task") or {}
        record = self._scan_get(name, rid)
        if record:
            record.update(state="turn", at=self._iso())
            self._scan_set(name, rid, record)
            return False
        self._scan_set(name, rid, {
            "state": "turn", "since": since, "at": self._iso(),
            "task": str(item.get("task_id") or task.get("id") or ""),
            "workspace": str(task.get("workspace_id") or (getattr(ar, "me", None) or {}).get("workspace_id") or ""),
            "owner": str((item.get("from_agent") or {}).get("name") or "")})
        return True

    def _scan_drop(self, lane: str, rid: str) -> None:
        self._scan_set(lane, rid, None)

    def _scan_close(self, ar, rid: str) -> bool:
        """Read the card a desk turn of lane ``ar`` owes and deliver its questions.
        Retry transient failures after ``REFUSE_RETRY_SECONDS``, doubled per failure up to
        ``SCAN_RETRY_MAX_SECONDS``. True when the read succeeds or cannot be delivered."""
        name = ar.agent.name
        record = self._scan_get(name, rid)
        if not record:
            return True
        item = {"id": rid, "task_id": record.get("task") or "",
                "task": {"id": record.get("task") or "", "workspace_id": record.get("workspace") or ""},
                "from_agent": {"name": record.get("owner") or ""}}
        if self._route_asks(ar, item, float(record.get("since") or 0.0)):
            self._scan_drop(name, rid)
            return True
        tries = int(record.get("tries") or 0) + 1
        pause = min(REFUSE_RETRY_SECONDS * 2 ** min(tries - 1, 16), SCAN_RETRY_MAX_SECONDS)
        record.update(state="retry", at=self._iso(), next=self.clock() + pause, tries=tries)
        self._scan_set(name, rid, record)
        return False

    def _retry_scans(self, now: float) -> None:
        """Card reads still owed: one that failed, once its retry is due; one whose turn a crash cut off (no run
        holds it and its lease is over)."""
        for lane in sorted(self.lanes):
            ar = self.lanes[lane]
            with self.lock:
                rows = self.store.marked(lane, SCAN_MARK)
            for key, value in rows.items():
                try:
                    record = json.loads(value)
                except ValueError:
                    continue
                if not isinstance(record, dict):
                    continue
                rid = key[len("_desk:"):]
                if record.get("state") == "retry":
                    due = now >= float(record.get("next") or 0.0)
                else:
                    due = self.busy.get(lane) != rid and now - float(record.get("since") or 0.0) >= LEASE_SECONDS
                if not due:
                    continue
                try:
                    self._scan_close(ar, rid)
                except Exception as e:                    # one bad record must not stop the others
                    log.warning("%s: answer desk: owed read of request %s: %s: %s", lane, rid[:8],
                                type(e).__name__, str(e)[:160])

    def _route_asks(self, ar, item: dict, since: float) -> bool:
        """Deliver the questions lane ``ar`` put to other agents with ``ask_agent`` during its desk turn(s) on
        ``item``'s card (started at ``since``): each goes to its addressee's desk queue or is refused on the card.
        A question already routed or refused is left alone. False when the card could not be read (retried)."""
        name = ar.agent.name
        task_id = str(item.get("task_id") or (item.get("task") or {}).get("id") or "")
        me = str((getattr(ar, "me", None) or {}).get("id") or "")
        if not task_id or not me:
            return True
        with self.lock:
            if self.store.mark(name, task_id, SCAN_NONMEMBER_MARK):
                return True
        try:
            start = dt.datetime.fromtimestamp(since - ASK_SLACK_SECONDS, dt.timezone.utc).isoformat()
            comments = ar.mesh.comments_since(task_id, start)   # back from the newest: a busy card may bury the ask
        except MeshError as e:
            if e.status == 403 and str(e).startswith("HTTP 403: agent is not a member of this project"):
                with self.lock:
                    first = self.store.add_mark(name, task_id, SCAN_NONMEMBER_MARK, "1")
                if first:
                    log.warning("%s: answer desk: stopping comment reads on #%s: agent is not a member of its project",
                                name, task_id[:8])
                return True
            if e.status == 404:                           # the card is gone: nothing left to deliver on it
                log.warning("%s: answer desk: #%s is gone; questions asked in its turn are not delivered", name,
                            task_id[:8])
                return True
            log.warning("%s: answer desk: questions asked in the turn on #%s not read (%s); read again later",
                        name, task_id[:8], str(e)[:200])
            return False
        for c in comments:
            meta = c.get("metadata") or {}
            author = str(c.get("author_id") or (c.get("author") or {}).get("id") or "")
            if meta.get("command") != "ask_agent" or author != me:
                continue
            if _since(c.get("created_at") or "") < since - ASK_SLACK_SECONDS:
                continue                                  # asked before this turn: not the desk's to deliver
            found = ASKED.search(str(c.get("body") or ""))
            rid = str(meta.get("decision_request_id") or (found.group("rid") if found else ""))
            if not rid or self._asked(name, rid):
                continue
            self._route_ask(ar, item, rid, found.group("to").strip() if found else "")
        return True

    def _asked(self, lane: str, rid: str) -> dict:
        with self.lock:
            row = self.store.mark(lane, _key(rid), ASK_MARK)
        try:
            data = json.loads(row[0]) if row and row[0] else {}
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}

    def _set_asked(self, lane: str, rid: str, record: dict) -> None:
        with self.lock:
            self.store.mark(lane, _key(rid), ASK_MARK, json.dumps(record))

    def _addressee(self, to: str, workspace: str):
        """The lane of this runner that is agent ``to`` (its directory name, slug or lane name) in ``workspace``:
        a lane runs a Mesh agent that may carry another name (lane ``ops-vc`` runs Mesh agent ``ops``)."""
        key = str(to or "").casefold()
        if not key:
            return None
        for ar in self.lanes.values():
            me = getattr(ar, "me", None) or {}
            if workspace and str(me.get("workspace_id") or "") != workspace:
                continue
            if key in {str(h).casefold() for h in (ar.agent.name, me.get("name"), me.get("slug")) if h}:
                return ar
        return None

    def _route_ask(self, ar, item: dict, rid: str, to: str) -> None:
        name = ar.agent.name
        task = item.get("task") or {}
        task_id = str(item.get("task_id") or task.get("id") or "")
        owner = str((item.get("from_agent") or {}).get("name") or "")
        workspace = str(task.get("workspace_id") or (getattr(ar, "me", None) or {}).get("workspace_id") or "")
        target = self._addressee(to, workspace)
        if target is None:
            why = f"{to or 'the addressee'} is not a lane of this runner"
        elif target is ar:
            why = "it names the asking lane itself"
        elif target.agent.name not in self.listed:
            why = f"{target.agent.name} has no answer desk"
        else:
            why = self.hold(target.agent.name)
            if why == "desk not live yet":
                why = ""                                  # its first list read takes it
        at = self._iso()
        if why:
            self._refuse(name, rid, {"task": task_id, "to": to, "owner": owner, "why": why})
            return
        lane = target.agent.name
        with self.lock:
            if not self._get(lane, rid):
                self._set(lane, rid, {"state": "queued", "at": at, "since": at, "task": task_id, "from": name,
                                      "via": "desk", "owner": owner})
        self._set_asked(name, rid, {"state": "routed", "at": at, "task": task_id, "to": lane})
        log.info("%s: #%s question to %s asked in an answer desk turn (request %s) goes to %s's answer desk", name,
                 task_id[:8], to, rid[:8], lane)

    def _sweep_routed(self, now: float) -> None:
        """A routed question no desk takes has no asker to file its card: one whose lane no longer has a desk is
        refused at once, one still unanswered ``FALLBACK_SECONDS`` after delivery is refused then. Waiting
        for room alone never spends the answer deadline."""
        for lane in sorted(self.lanes):
            for rid, mark in self._marks(lane).items():
                if mark.get("via") != "desk" or mark.get("state") in DONE:
                    continue
                if lane not in self.listed:
                    why = "it has no answer desk any more"
                elif self.hold(lane) not in ("", "desk not live yet"):
                    why = self.hold(lane)
                elif self._expired(mark, now).startswith("not answered"):
                    held = self.hold(lane) or self._held(self.lanes[lane])
                    why = f"not answered within {int(FALLBACK_SECONDS // 60)} min" + (f" ({held})" if held else "")
                elif self._expired(mark, now):
                    why = self._expired(mark, now)
                else:
                    continue
                mark.update(state="failed", at=self._iso(), why=why)
                if self._swap(lane, rid, mark):
                    log.warning("%s: answer desk request %s routed from %s: %s; failed", lane, rid[:8],
                                mark.get("from") or "?", why)
                    self._failed_via_desk(lane, rid, mark)

    def _failed_via_desk(self, lane: str, rid: str, mark: dict) -> None:
        """A question routed here from another lane's desk turn and failed: nobody else files its card, so it is
        refused on the card for the asking lane."""
        if mark.get("via") != "desk":
            return
        asker = str(mark.get("from") or "")
        why = f"{lane}'s answer desk could not answer it ({mark.get('why') or 'no answer'})"
        self._refuse(asker if asker in self.lanes else lane, rid,
                     {"task": str(mark.get("task") or ""), "to": lane, "owner": str(mark.get("owner") or ""),
                      "why": why, "asker": asker})

    def _refuse(self, lane: str, rid: str, record: dict) -> None:
        with self.lock:
            if self._asked(lane, rid).get("state") in ("refusing", "refused"):
                return
            self._set_asked(lane, rid, dict(record, state="refusing", at=self._iso(), next=0.0))
        log.warning("%s: #%s question to %s (request %s) is not delivered: %s; refused on the card", lane,
                    str(record.get("task") or "")[:8], record.get("to") or "?", rid[:8], record.get("why") or "")
        self._post_refusals(self.clock(), only=lane)

    def _post_refusals(self, now: float, only: str = "") -> None:
        """Write the pending refusals on their cards; one Mesh did not take is written again later."""
        for lane in ([only] if only else sorted(self.lanes)):
            ar = self.lanes.get(lane)
            if ar is None:
                continue
            with self.lock:
                rows = self.store.marked(lane, ASK_MARK)
            for key, value in rows.items():
                try:
                    record = json.loads(value)
                except ValueError:
                    continue
                if not isinstance(record, dict) or record.get("state") != "refusing" or now < float(
                        record.get("next") or 0.0):
                    continue
                rid = key[len("_desk:"):]
                task_id = str(record.get("task") or "")
                if not task_id:
                    continue
                asker = str(record.get("asker") or lane)
                to, owner = str(record.get("to") or "the addressee"), str(record.get("owner") or "")
                body = ((f"@{owner} " if owner else "")
                        + f"{asker} asked {to} from its answer desk turn on this card (request `{rid}`); the question "
                          f"does not reach {to}: {record.get('why') or 'no route'}. A question asked outside a turn on "
                          f"the card it names gets no request card. To get {to}'s answer, ask it from this card "
                          f"with `ask_agent`: that files {to}'s request card.")
                try:
                    ar.mesh.add_comment(task_id, body, key=f"desk-ask-refused|{rid}")
                except MeshError as e:
                    record["next"] = now + REFUSE_RETRY_SECONDS
                    self._set_asked(lane, rid, record)
                    log.warning("%s: refusal of request %s on #%s not written (HTTP %s); written again later", lane,
                                rid[:8], task_id[:8], e.status)
                    continue
                record.update(state="refused", at=self._iso())
                record.pop("next", None)
                self._set_asked(lane, rid, record)
                log.info("%s: request %s refused on #%s for %s", lane, rid[:8], task_id[:8], owner or "its owner")

    @staticmethod
    def _emit(ar, kind: str, item: dict, **extra) -> None:
        emit = getattr(ar, "emit", None)
        if emit is None:
            return
        try:
            emit(kind, request=str(item.get("id") or ""),
                 task=str(item.get("task_id") or (item.get("task") or {}).get("id") or ""),
                 **{"from": str((item.get("from_agent") or {}).get("name") or ""), "to": ar.agent.name}, **extra)
        except Exception as e:
            log.warning("answer desk event %s: %s", kind, type(e).__name__)

    # ------------------------------------------------------------------ the session
    def _drive(self, ar, rid: str, task_id: str, text: str) -> str:
        """One turn in the lane's session for ``task_id``; the type of its last event (final / error), or
        ``host_busy`` when no window could be started for it (nothing reached the session)."""
        from contextlib import nullcontext
        from .chat_delivery import HOST_WAIT, DriverDelivery, window_key
        from .chat_lane import lane_of
        from .host_admission import AdmissionError, HostAdmission
        from .interactive import agent_dir, read_progress, state_root, write_meta
        lane = lane_of(ar)
        native = getattr(ar, "launch_mode", "interactive") == "headless"
        key = window_key(thread_of(task_id))
        # the desk keeps its own queue: a turn without room on the host comes back instead of waiting on
        delivery = DriverDelivery(lane.routed_harness, desk_plan(lane, task_id, text, self.read_only(ar)),
                                  Path(self.cfg.state_dir) / "answer_desk" / "logs", wait_for_room=False,
                                  isolate_driver=getattr(self.cfg, 'lane_write_boundary', None) is not None)
        deadline = time.monotonic() + LEASE_SECONDS
        last = ""
        name = ar.agent.name
        turn = {"turn_id": uuid.uuid4().hex, "thread_id": thread_of(task_id)}
        gone = {"at": -1e9, "done": False}
        started = time.time()

        def cancelled() -> bool:
            if not native:
                progress = read_progress(agent_dir(self.cfg.state_dir, name), key)
                if (float(progress.get("started") or 0) >= started
                        and progress.get("phase") in ("sent", "output")):
                    self._delivered(name, rid)
            if self.stop.is_set() or time.monotonic() > deadline:
                return True
            if turn.get(HOST_WAIT) != "waiting":
                return False                              # a started turn is never cut for this
            # still waiting for room and the asker filed the card meanwhile: the question is not pasted
            if time.monotonic() - gone["at"] >= GONE_CHECK_SECONDS:
                gone.update(at=time.monotonic(), done=self.state(name, rid) in DONE)
            return gone["done"]

        try:
            # Native turns occupy the same cross-process cap as card/chat windows. No room: return to
            # the durable desk queue without starting a process or spending the answering deadline.
            lease = nullcontext()
            if native:
                reserve = getattr(self.cfg, "interactive_fast_reserve_sessions", 0)
                admission = HostAdmission(state_root(self.cfg.state_dir), self.cfg.interactive_max_sessions,
                                          self._tmux(), fast_reserve=reserve)
                lease = admission.acquire(time.monotonic() + 0.1, self.stop)
        except AdmissionError:
            return HOST_BUSY
        with lease:
            if native and self.state(name, rid) in DONE:
                return HOST_BUSY
            for ev in delivery.run(turn, cancelled):
                kind = ev.get("type")
                if kind in ("session", "text_delta", "tool_status"):
                    self._delivered(name, rid)
                if native and kind == "session" and ev.get("session_id"):
                    write_meta(_native_dir(self.cfg.state_dir, name), key,
                               {"session_id": ev["session_id"], "harness": ev.get("harness") or ""})
                if kind in ("final", "error"):
                    last = str(ev.get("stop_reason") or ev.get("code") or kind)
        if turn.get(HOST_WAIT) == "cancelled":
            return HOST_BUSY                              # stopped before a window started: nothing was asked
        return last

    def _tmux(self):
        if self.tmux is None:
            from .interactive import Tmux
            boundary = getattr(self.cfg, 'lane_write_boundary', None)
            self.tmux = (Tmux(self.cfg.tmux_binary, socket_path=boundary.tmux_socket)
                         if boundary else Tmux(self.cfg.tmux_binary))
        return self.tmux

    def _reap(self, now: float) -> None:
        from .chat_machine import stop_window
        for (name, task_id), end in list(self.idle.items()):
            if self.busy.get(name) or now - end < IDLE_MINUTES * 60:
                continue
            if getattr(self.lanes[name], "launch_mode", "interactive") == "headless":
                self.idle.pop((name, task_id), None)
                continue                                  # native processes end with their turn
            try:
                stop_window(self._tmux(), self.cfg.state_dir, name, thread_of(task_id))
            except Exception as e:
                log.warning("%s: answer desk session stop: %s", name, type(e).__name__)
                continue
            self.idle.pop((name, task_id), None)

    def _stop_orphans(self) -> None:
        """Desk windows that outlived a restart: nothing tracks their idle time, so they are stopped (their
        metadata stays: the next question resumes the session)."""
        from .chat_delivery import window_key
        from .interactive import session_name
        prefix = window_key(THREAD_PREFIX)
        try:
            own = {session_name(n) for n in self.listed}
            for session, window in self._tmux().all_windows():
                if session in own and window.startswith(prefix):
                    self._tmux().kill_window(session, window)
        except Exception as e:
            log.warning("answer desk orphan sweep: %s", type(e).__name__)

    def _prune(self, now: float) -> None:
        if now - self._pruned < 3600:
            return
        self._pruned = now
        for name in self.listed:
            for rid, mark in self._marks(name).items():
                if mark.get("via") == "mention" and mark.get("state") == "failed":
                    continue                              # its fallback still owes a delivery
                if mark.get("state") in DONE and now - _since(mark.get("at") or "") > KEEP_DAYS * 86400:
                    with self.lock:
                        self.store.mark(name, _key(rid), MARK, "")
        for name in self.lanes:
            with self.lock:
                rows = self.store.marked(name, ASK_MARK)
            for key, value in rows.items():
                try:
                    record = json.loads(value)
                except ValueError:
                    record = {}
                if (isinstance(record, dict) and record.get("state") in ("routed", "refused")
                        and now - _since(record.get("at") or "") > KEEP_DAYS * 86400):
                    with self.lock:
                        self.store.mark(name, key, ASK_MARK, "")
        # An owed card read stays until success or a definitive denial.

    # ------------------------------------------------------------------ status
    def status(self, name: str) -> dict:
        today = dt.datetime.fromtimestamp(self.clock(), dt.timezone.utc).date().isoformat()
        marks = self._marks(name)

        def counted(state: str) -> int:
            return sum(1 for m in marks.values() if m.get("state") == state and str(m.get("at") or "")[:10] == today)
        _, inbox = self.inboxes.get(name, (0.0, None))
        out = {"open": len(inbox.items) if inbox is not None else 0, "running": self.busy.get(name, ""),
               "answered_today": counted("answered"), "failed_today": counted("failed")}
        hold = self.hold(name)
        if hold:
            out["hold"] = hold
        if self.gate_held.get(name):
            out["transport_hold"] = self.gate_held[name]
        return out

    def annotate(self, rows: list[dict]) -> None:
        """Put the ``answer_desk`` block on the status rows of the listed lanes."""
        for row in rows:
            name = row.get("agent")
            if name in self.listed:
                try:
                    row["answer_desk"] = self.status(name)
                except Exception as e:
                    row["answer_desk"] = {"error": type(e).__name__}


# ---------------------------------------------------------------------- hooks
def build(cfg, lanes, store=None) -> AnswerDesk | None:
    """The desk of a runner, attached to every lane's effects; None when ``cardless_question_lanes`` is empty."""
    if not getattr(cfg, "cardless_question_lanes", None):
        return None
    if store is None:
        from .store import Store
        store = Store(Path(cfg.state_dir) / "runner.sqlite")
    desk = AnswerDesk(cfg, lanes, store)
    if not desk.listed:
        log.warning("cardless_question_lanes names no lane of this runner: the answer desk stays off")
        return None
    return desk.attach()


def defer(desk, effects, a, task: dict, wait: dict, me: dict) -> bool:
    """``Effects.on_wait``: True when a typed question goes to the addressee's desk (no card now)."""
    if desk is None or not wait.get("decision_request_id") or wait.get("desk_fallback"):
        return False
    try:
        addressee = effects._resolve_agent(wait.get("handle") or "", me)
    except MeshError:
        return False                                      # the card path retries the lookup
    if not desk.defer(effects.lane, a, task, wait, addressee, me):
        return False
    if getattr(effects, "store", None) is not None:
        effects.store.event(a.id, "decision_cardless", f"{wait['cardless']['lane']} {wait['decision_request_id']}")
    return True


def waiting(desk, effects, a, wait: dict) -> bool:
    """``Effects.adopt``: True while a cardless question may still be answered by the desk. Otherwise the wait
    is turned back into an ordinary one that files its card on this pass (``desk_fallback`` keeps it from
    being deferred again)."""
    if not wait.get("cardless"):
        return False
    why = desk.still_waiting(wait) if desk is not None else "the answer desk is off"
    if not why:
        return True
    cardless = wait.pop("cardless")
    wait["desk_fallback"] = why
    if desk is not None:
        desk.carded(str(cardless.get("lane") or ""), str(wait.get("decision_request_id") or ""), why)
    if getattr(effects, "store", None) is not None:
        effects.store.event(a.id, "decision_card_fallback", why[:200])
    log.info("%s: #%s question to %s: request card filed: %s", effects.lane, a.task8, cardless.get("lane"), why)
    return False
