"""Minimal Mesh REST client for one agent identity.

Only the agent API is used (``X-Agent-Key``), so the runner works on any Mesh
instance without extension-specific endpoints. Keys are never logged.
"""
from __future__ import annotations

import base64
import datetime
import email.utils
import json
from http.client import HTTPException
import logging
import math
import random
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Any

from . import checkout_fence, coalesced_http, progress
from . import observation_budget as budget
from .coalesced_http import SafeRedirectHandler as SafeRedirectHandler

log = logging.getLogger("mesh_runner")

DEFAULT_TIMEOUT = 30
DECISION_INBOX_MAX_PAGE = 200
# a GET is safe to repeat: a lone transport failure (timeout, TLS handshake, DNS) is retried
# before the tick is failed; an unkeyed write is never repeated here
GET_RETRY_DELAYS = (1.0, 3.0)
# 429 from the rate-limit middleware (it sends Retry-After) is answered before any handler runs, so
# repeating is safe. Sleep Retry-After (capped) plus jitter; a separate budget from transport retries.
RATE_LIMIT_RETRIES = 3
RATE_LIMIT_MAX_SLEEP = 30.0
RATE_LIMIT_DEFAULT_SLEEP = 2.0
# producer the Runner declares on POST /tasks/:id/move (activity_log.source)
MOVE_SOURCE = "mesh-runner"

# The runner's own notes open with this prefix and carry ``metadata.source`` = RUNNER_NOTE_SOURCE.
# Mesh reads a comment whose source is anything but api/ui/mcp as automation, so a note that lands
# on a card someone else has just closed (a reviewer lane's completion line) does not open a
# follow-up card. Text the runner relays for others (mail, questions) does not open with the
# prefix and stays unlabelled. ``source`` only: readers deciding whether a comment needs
# attention key on ``informational``, and runner notes must stay visible to them.
RUNNER_NOTE_PREFIX = "[runner]"
RUNNER_NOTE_SOURCE = "mesh-runner"
# ``metadata.source`` values Mesh reads as an actor writing (any other label marks automation).
ACTOR_COMMENT_SOURCES = frozenset({"", "api", "ui", "mcp"})


def _unique_json_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON object key")
        obj[key] = value
    return obj


def _reject_json_constant(value):
    raise ValueError(f"invalid JSON constant: {value}")


_STRICT_JSON = json.JSONDecoder(object_pairs_hook=_unique_json_object, parse_constant=_reject_json_constant)


def automation_comment(c: dict) -> bool:
    """Written by a program under an agent's key, not by that agent's session: a runner note
    (``[runner]`` prefix) or a comment labelled ``metadata.source`` other than api/ui/mcp (the
    runner's own notes, a census or report script). The label is self-declared: read it only
    where a false label costs its author, never to grant anything."""
    if str(c.get("body") or "").lstrip().startswith(RUNNER_NOTE_PREFIX):
        return True
    metadata = c.get("metadata")
    source = metadata.get("source") if isinstance(metadata, dict) else None
    return isinstance(source, str) and source.strip().lower() not in ACTOR_COMMENT_SOURCES
# Idempotency-Key of a spend report: uuid5 of the report id under this namespace, so the same report
# carries the same key on every send (a 429 repeat, a settle that runs again) and another report a new one
SESSION_REPORT_KEY_NS = uuid.UUID("5b0c6f1e-2f7d-4c55-9a51-0d8e3b6a7c42")


def session_report_key(report_id: str) -> str:
    """Idempotency-Key for one spend report: stable for ``report_id``, different for any other."""
    return str(uuid.uuid5(SESSION_REPORT_KEY_NS, report_id))


# Idempotency-Key of the Runner's other writes (its comments): uuid5 of the kind of write and what
# names it (the attempt, the turn, the task), never of the body, so a write rebuilt after a restart
# with other text still carries the key of the first send and Mesh refuses it instead of posting twice
WRITE_KEY_NS = uuid.UUID("0f3c2a9e-6b1d-4e8a-a4f7-2c5d9e1b7a30")
# a keyed write whose answer was lost (status 0: timeout, reset) is sent again with the same key;
# Mesh answers the repeat from the stored first answer and writes nothing more
LOST_ANSWER_DELAYS = (1.0, 3.0)
IDEMPOTENCY_KEY_REUSED = "idempotency_key_reused"
IDEMPOTENCY_IN_PROGRESS = "idempotency_request_in_progress"


def write_key(kind: str, *parts: str) -> str:
    """Idempotency-Key for one Runner write: the same ``kind`` and ``parts`` give the same key."""
    return str(uuid.uuid5(WRITE_KEY_NS, "|".join([kind, *(str(p) for p in parts)])))


def error_code(e: "MeshError") -> str:
    """The machine-readable ``error_code`` of a Mesh refusal, '' when it has none."""
    return str(e.body.get("error_code") or "") if isinstance(e.body, dict) else ""


def _parse_retry_after(value: Any) -> float | None:
    """Seconds to wait from a Retry-After header: delta-seconds or an HTTP-date; None if absent/invalid."""
    if value is None:
        return None
    try:
        secs = float(value)
    except (TypeError, ValueError):
        try:
            dt = email.utils.parsedate_to_datetime(str(value))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            secs = (dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
        except (TypeError, ValueError, IndexError):
            return None
    return max(0.0, secs) if math.isfinite(secs) else None


class MeshError(Exception):
    def __init__(self, status: int, message: str, body: Any = None, retry_after: float | None = None,
                 endpoint: str = "", kind: str = "", stage: str = "", cause: str = ""):
        super().__init__(f"HTTP {status}: {message}" + (f" [{endpoint}]" if endpoint else "")
                         + (f" retry-after={retry_after:g}s" if retry_after is not None else ""))
        self.status = status
        self.body = body
        self.retry_after = retry_after
        self.endpoint = endpoint
        # timeout/transport/parse/http; a status-0 error without a named cause is a transport fault
        self.kind = kind or ("http" if status else "transport")
        self.stage = stage
        self.cause = cause                  # exception class and errno name of a transport fault, no message


@dataclass
class Checkout:
    task_id: str
    token: str
    generation: int | None
    expires_at: str
    session_id: str
    request_id: str


@dataclass(frozen=True)
class DecisionInbox:
    items: list[dict]
    complete: bool


class MeshClient:
    def __init__(self, base_url: str, agent_key: str, timeout: int = DEFAULT_TIMEOUT, opener=None,
                 basic_auth: str = "", bearer=None, *, strict_json: bool = False):
        self.base = base_url.rstrip("/") + "/api/v1"
        self._key = agent_key
        # [runner] idempotency_keys: false sends no Idempotency-Key and repeats no lost write (rollback)
        self.idempotency_keys = True
        # a self-hosted Mesh behind an HTTP basic-auth gate: "user:pass" in Authorization,
        # the agent key stays in X-Agent-Key, so the two never collide
        self._basic = ("Basic " + base64.b64encode(basic_auth.encode()).decode()) if basic_auth else ""
        # an extension actor token (``ext_...``): a callable, so a rotated token is read at once
        self._bearer = bearer
        self.timeout = timeout
        self._open = opener or coalesced_http.urlopen
        self._strict_json = strict_json
        # The checkout fence (checkout_fence.py). ``fence_for(task_id)`` returns the headers naming the
        # lock this lane holds on the task ({} when it holds none); ``on_fence_refused(task_id, code, body)``
        # hears a 409 Mesh gave a fenced write. Both unset: the writes go out unfenced, as before.
        self.fence_for = None
        self.on_fence_refused = None

    def __repr__(self) -> str:  # never show the key
        return f"MeshClient({self.base!r})"

    # -- transport -------------------------------------------------------------
    def request(self, method: str, path: str, body: Any = None, query: dict | None = None,
                headers: dict | None = None, idem_key: str = "", *, max_bytes: int | None = None,
                expected_status: int | tuple[int, ...] | None = None,
                retry: bool = True, strict_json: bool = False, return_status: bool = False) -> Any:
        """One API call. ``idem_key`` (a write) is sent as ``Idempotency-Key`` unless keys are off;
        a keyed write whose answer was lost is then sent again with the same key, and a repeat that
        finds the first send still running waits its Retry-After.
        With ``return_status``, return the successful HTTP status and parsed body as a pair.
        """
        strict_json = strict_json or self._strict_json
        keyed = bool(idem_key) and self.idempotency_keys and method != "GET"
        if keyed:
            headers = {**(headers or {}), "Idempotency-Key": idem_key}
        delays = list(GET_RETRY_DELAYS) if method == "GET" else list(LOST_ANSWER_DELAYS) if keyed else []
        limited = 0
        while True:
            progress.beat()                        # a tick of many Mesh reads shows its lane is alive
            try:
                options = {} if max_bytes is None else {"max_bytes": max_bytes}
                if expected_status is not None:
                    options["expected_status"] = expected_status
                if strict_json:
                    options["strict_json"] = True
                if return_status:
                    options["return_status"] = True
                return self._request(method, path, body, query, headers=headers, **options)
            except MeshError as e:
                if not retry:
                    raise
                # a write is repeated only when the server named a Retry-After: that header comes from
                # the rate-limit middleware, a handler-level 429 might have applied side effects; a
                # keyed write also when Mesh says the same key is still being processed
                in_progress = keyed and e.status == 409 and error_code(e) == IDEMPOTENCY_IN_PROGRESS
                if in_progress and (e.retry_after or 0) > RATE_LIMIT_MAX_SLEEP:
                    raise                          # never repeat before the server's Retry-After
                if ((e.status == 429 or in_progress) and limited < RATE_LIMIT_RETRIES
                        and (method == "GET" or e.retry_after is not None)):
                    limited += 1
                    wait = e.retry_after if e.retry_after is not None else RATE_LIMIT_DEFAULT_SLEEP
                    wait = min(wait, RATE_LIMIT_MAX_SLEEP)
                    pause = wait + random.uniform(0, 0.5 + wait * 0.1)
                    if not budget.sleep_allowed(pause):
                        raise                      # the last real cause, not a synthetic timeout
                    time.sleep(pause)
                elif e.status == 0 and e.kind != "response_bound" and delays:
                    if not budget.sleep_allowed(delays[0]):
                        raise
                    time.sleep(delays.pop(0))
                else:
                    raise

    @staticmethod
    def _spent(method: str, path: str) -> "MeshError":
        return MeshError(0, "observation budget spent", kind="timeout", stage=budget.stage_of(method, path))

    def bounded_get(self, path: str, *, timeout: float) -> Any:
        """One diagnostic GET, never transport/429 retries or sleeps.

        A reaped child isolates DNS and response reads behind the residual wall
        deadline. Credentials travel only on stdin, never argv or error output.
        """
        if not math.isfinite(timeout) or timeout <= 0:
            raise MeshError(0, "diagnostic deadline")
        deadline = time.monotonic() + timeout
        # Reserve cleanup time inside the caller's shared diagnostic budget.
        if timeout <= .1:
            raise MeshError(0, "diagnostic deadline")
        try:
            bearer = self._bearer() if self._bearer else ""
        except (OSError, RuntimeError):
            raise MeshError(0, "diagnostic credential unavailable") from None
        payload = json.dumps({"base": self.base[:-7], "key": self._key,
                              "basic": self._basic, "bearer": bearer, "path": path,
                              "timeout": min(timeout - .1, self.timeout)}).encode()
        try:
            child = subprocess.Popen([sys.executable, "-m", "mesh_runner.diagnostic_get"],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.DEVNULL)
        except OSError:
            raise MeshError(0, "diagnostic process unavailable") from None
        try:
            remaining = deadline - time.monotonic() - .1
            if remaining <= 0:
                raise subprocess.TimeoutExpired(child.args, timeout)
            output, _ = child.communicate(payload, timeout=remaining)
        except (subprocess.TimeoutExpired, OSError):
            raise MeshError(0, "diagnostic deadline") from None
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=.05)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()             # reap; never leave a diagnostic writer behind
            for stream in (child.stdin, child.stdout):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        if time.monotonic() >= deadline or child.returncode or len(output) > 1048640:
            raise MeshError(0, "diagnostic response unavailable")
        try:
            result = json.loads(output)
            if result["status"] != 200:
                raise MeshError(int(result["status"]), "diagnostic GET failed")
            return result["body"]
        except (ValueError, KeyError, TypeError, RecursionError):
            raise MeshError(0, "diagnostic response unavailable") from None

    def _bounded_get_request(self, path: str, timeout: float) -> Any:
        """Child-only, single socket request; parent enforces the wall deadline."""
        return self._request("GET", path, timeout=timeout, max_bytes=1024 * 1024)

    def _request(self, method: str, path: str, body: Any = None, query: dict | None = None,
                 *, timeout: float | None = None, max_bytes: int | None = None,
                 headers: dict | None = None, expected_status: int | tuple[int, ...] | None = None,
                 strict_json: bool = False, return_status: bool = False) -> Any:
        url = self.base + path
        if query:
            url += "?" + urllib.parse.urlencode({k: v for k, v in query.items() if v is not None})
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Accept": "application/json",
            **({"X-Agent-Key": self._key} if not self._bearer else {}),
            **({"Authorization": "Bearer " + self._bearer()} if self._bearer
               else {"Authorization": self._basic} if self._basic else {}),
            **({"Content-Type": "application/json"} if data is not None else {}),
            **(headers or {}),
        })
        try:
            allowed = budget.cap(self.timeout if timeout is None else timeout, method, path)
        except budget.Exhausted:
            raise self._spent(method, path) from None
        try:
            with budget.urlopen(self._open, req, allowed) as resp:
                statuses = (expected_status,) if isinstance(expected_status, int) else expected_status
                if statuses is not None and resp.status not in statuses:
                    raise MeshError(resp.status, "unexpected response status", endpoint=f"{method} {path}")
                if return_status:
                    status = resp.status
                raw = budget.read(resp, None if max_bytes is None else max_bytes + 1)
                if max_bytes is not None and len(raw) > max_bytes:
                    raise MeshError(0, "diagnostic response bound", kind="response_bound")
        except urllib.error.HTTPError as e:
            try:
                raw = budget.read(e, None if max_bytes is None else max_bytes + 1) or b""
            except (budget.Exhausted, HTTPException, OSError) as exc:
                if e.code == 409:
                    raise MeshError(409, "conflict response body unavailable", endpoint=f"{method} {path}") from None
                if isinstance(exc, budget.Exhausted):
                    raise self._spent(method, path) from None
                raise
            try:
                parsed = _STRICT_JSON.decode(raw.decode("utf-8")) if strict_json else json.loads(raw)
            except (ValueError, RecursionError):
                parsed = None if strict_json else raw.decode(errors="replace")[:500]
            if strict_json and parsed is None:
                msg = "response is not JSON"
            else:
                msg = parsed.get("message") if isinstance(parsed, dict) else str(parsed)[:200]
            retry_after = _parse_retry_after(e.headers.get("Retry-After") if e.headers else None)
            raise MeshError(e.code, msg or e.reason, parsed, retry_after=retry_after,
                            endpoint=f"{method} {path}") from None
        except budget.Exhausted:
            raise self._spent(method, path) from None
        except (OSError, ValueError) as e:      # URLError, timeouts, resets
            raise MeshError(0, f"{type(e).__name__}: {str(e)[:200]}", kind=budget.classify(e) or "parse",
                            stage=budget.stage_of(method, path), cause=budget.cause_of(e)) from None
        try:
            if strict_json:
                result = _STRICT_JSON.decode(raw.decode("utf-8"))
            else:
                result = json.loads(raw) if raw else None
        except (ValueError, RecursionError):
            raise MeshError(0, "response is not JSON", kind="parse",
                            stage=budget.stage_of(method, path)) from None
        return (status, result) if return_status else result

    # -- agent -------------------------------------------------------------------
    def me(self) -> dict:
        return self.request("GET", "/agents/me")

    def report_runtime(self, fields: dict) -> None:
        """The harness (``agent_type``) and ``model`` the agent runs on, on its profile. The heartbeat
        route writes only these columns (PATCH /agents/me writes the whole row back from a snapshot and
        could undo a concurrent presence update); ``model`` "" clears it."""
        self.request("POST", "/agents/heartbeat", fields)

    def my_tasks(self, status_category: str) -> list[dict]:
        out: list[dict] = []
        page = 1
        while True:
            res = self.request("GET", "/agents/me/tasks",
                               query={"status_category": status_category, "page": page, "page_size": 100})
            items = _items(res)
            out.extend(items)
            if not (isinstance(res, dict) and res.get("has_more")) or not items:
                return out
            page += 1

    def decision_requests(self, state: str = "open", limit: int = 100) -> DecisionInbox:
        """Walk the recipient's workspace inbox in Mesh's oldest-first order.

        A full page without cursor support can confirm which requests it contains, but cannot prove absence.
        """
        path = "/agents/me/decision-requests"
        query = {"state": state, "limit": limit}
        seen_cursors: set[str] = set()
        items = []
        while True:
            response = self.request("GET", path, query=query)
            page = response.get("items") if isinstance(response, dict) else response
            if not isinstance(page, list) or any(
                not isinstance(item, dict) or not item.get("id") for item in page
            ):
                raise MeshError(0, "invalid decision inbox items", endpoint=path, kind="parse")
            items.extend(item for item in page if item.get("state", state) == state)
            if not isinstance(response, dict) or "next_cursor" not in response:
                if seen_cursors:
                    raise MeshError(0, "decision inbox continuation disappeared", endpoint=path, kind="parse")
                return DecisionInbox(items, complete=len(page) < min(limit, DECISION_INBOX_MAX_PAGE))
            cursor = response["next_cursor"]
            if cursor is None:
                return DecisionInbox(items, complete=True)
            if not page or not isinstance(cursor, str) or not cursor or cursor in seen_cursors:
                raise MeshError(0, "invalid decision inbox continuation", endpoint=path, kind="parse")
            seen_cursors.add(cursor)
            query["cursor"] = cursor

    def answer_decision(self, request_id: str, answer: str, comment_id: str = "") -> dict:
        """Record the addressee's desk reply through Mesh's normal answer/wake transaction."""
        return self.request("POST", f"/decision-requests/{request_id}/answer", {"answer": answer},
                            idem_key=write_key("desk-answer", request_id, comment_id))

    # -- tasks -------------------------------------------------------------------
    def task(self, task_id: str) -> dict:
        return self.request("GET", f"/tasks/{task_id}")

    def comments(self, task_id: str, limit: int = 40) -> list[dict]:
        """At least the newest ``limit`` comments, oldest first. Mesh pages
        comments oldest-first, so the newest live on the last page; a short last
        page is topped up from the one before it."""
        def page(n: int) -> dict:
            res = self.request("GET", f"/tasks/{task_id}/comments",
                               query={"limit": limit, "page_size": limit, "page": n})
            return res if isinstance(res, dict) else {"items": res or []}
        first = page(1)
        pages = int(first.get("total_pages") or 1)
        if pages <= 1:
            items = _items(first)
        else:
            items = _items(page(pages))
            if len(items) < limit and pages > 1:
                items = _items(page(pages - 1)) + items
        return sorted(items, key=lambda c: c.get("created_at") or "")

    def comments_since(self, task_id: str, since: str, page_size: int = 100) -> list[dict]:
        """EVERY comment of the card created at or after ``since`` (RFC 3339), oldest first, however long its
        history: Mesh pages comments oldest-first, so the pages are read from the last one back until a page
        starts before ``since`` (or the first page is read). Comments added meanwhile land after the pages read."""
        cutoff = _stamp(since)

        def page(n: int) -> dict:
            res = self.request("GET", f"/tasks/{task_id}/comments",
                               query={"limit": page_size, "page_size": page_size, "page": n})
            return res if isinstance(res, dict) else {"items": res or []}
        first = page(1)
        n = int(first.get("total_pages") or 1)
        items: list[dict] = []
        while n >= 1:
            got = _items(first if n == 1 else page(n))
            items = got + items
            if n == 1 or not got or min(_stamp(c.get("created_at") or "") for c in got) < cutoff:
                break
            n -= 1
        return sorted((c for c in items if _stamp(c.get("created_at") or "") >= cutoff),
                      key=lambda c: c.get("created_at") or "")

    def comments_all(self, task_id: str, page_size: int = 100, max_pages: int = 100,
                     *, max_bytes: int | None = None) -> list[dict]:
        """EVERY comment of the card, oldest first (a receipt must be found however old it is)."""
        items: list[dict] = []
        page_shape = None
        seen_ids = set()
        page = 1
        while page <= max_pages:
            res = self.request("GET", f"/tasks/{task_id}/comments",
                               query={"limit": page_size, "page_size": page_size, "page": page},
                               **({"expected_status": 200} if self._strict_json else {}),
                               **({} if max_bytes is None else {"max_bytes": max_bytes}))
            if self._strict_json:
                shape, comments = self._protected_comment_page(res, task_id, page, page_size, seen_ids)
                if page_shape is not None and shape != page_shape:
                    raise MeshError(0, "invalid comment history pagination", kind="parse")
                page_shape = shape
                items.extend(comments)
                if page >= shape[2]:
                    return sorted(items, key=lambda c: c["created_at"])
                page += 1
                continue
            res = res if isinstance(res, dict) else {"items": res or []}
            items += _items(res)
            if page >= int(res.get("total_pages") or 1):
                return sorted(items, key=lambda c: c.get("created_at") or "")
            page += 1
        raise MeshError(0, "comment history exceeds the page bound")      # fail closed, never a partial read

    @staticmethod
    def _protected_comment_page(response, task_id, page, limit, seen_ids):
        error = "invalid comment history response"
        try:
            if not isinstance(response, dict):
                raise ValueError(error)
            current, size, total, pages = (response[key] for key in ("page", "page_size", "total_count", "total_pages"))
            if (not all(type(n) is int for n in (current, size, total, pages))
                    or current != page or not 1 <= size <= limit or total < 0
                    or pages < 0 or (page > pages and total != 0)):
                raise ValueError(error)
            counted_pages = (total + size - 1) // size
            expected_items = min(size, max(0, total - (page - 1) * size))
            comments = response["items"]
            if ((pages != counted_pages and not (total == 0 and pages == 1))
                    or response["has_more"] is not (page < pages)
                    or not isinstance(comments, list) or len(comments) != expected_items):
                raise ValueError(error)
            for item in comments:
                if (not isinstance(item, dict) or item.get("task_id") != task_id
                        or not isinstance(item.get("body"), str)
                        or not isinstance(item.get("created_at"), str) or not item["created_at"]):
                    raise ValueError(error)
                comment_id, author_id = item["id"], item["author_id"]
                if (not isinstance(comment_id, str) or str(uuid.UUID(comment_id)) != comment_id
                        or not isinstance(author_id, str) or str(uuid.UUID(author_id)) != author_id
                        or comment_id in seen_ids):
                    raise ValueError(error)
                seen_ids.add(comment_id)
        except (KeyError, ValueError):
            raise MeshError(0, error, kind="parse") from None
        return (total, size, pages), comments

    def add_comment(self, task_id: str, body: str, key: str = "") -> dict:
        """Post a comment. ``key`` names this write (kind, attempt, turn); it becomes the request's
        Idempotency-Key, so a repeat after a lost answer or a restart posts nothing new. A key
        already used for another body means this write happened before: nothing is posted and
        ``{"idempotent_reused": True}`` is returned. A card this lane holds gets its fence too.
        A runner note (``[runner]`` prefix) is labelled automation: see RUNNER_NOTE_SOURCE."""
        try:
            payload: dict[str, Any] = {"body": body}
            if body.lstrip().startswith(RUNNER_NOTE_PREFIX):
                payload["metadata"] = {"source": RUNNER_NOTE_SOURCE}
            return self._fenced("POST", task_id, f"/tasks/{task_id}/comments", payload,
                                idem_key=write_key("comment", task_id, key) if key else "")
        except MeshError as e:
            if key and self.idempotency_keys and e.status == 409 and error_code(e) == IDEMPOTENCY_KEY_REUSED:
                log.info("comment on #%s already written under key %s; not posted again", task_id[:8], key)
                return {"idempotent_reused": True}
            raise

    def _fenced(self, method: str, task_id: str, path: str, body: Any, idem_key: str = "", **options) -> Any:
        """A result write on ``task_id``: with the fence of the lock this lane holds on it, if any."""
        fence = (self.fence_for(task_id) if self.fence_for else None) or {}
        try:
            return self.request(method, path, body, headers=fence or None, idem_key=idem_key, **options)
        except MeshError as e:
            if fence and e.status == 409 and self.on_fence_refused is not None:
                code = checkout_fence.refusal_code(e.body)
                if code:
                    self.on_fence_refused(task_id, code, e.body)
            raise

    def dependencies(self, task_id: str) -> dict:
        return self.request("GET", f"/tasks/{task_id}/dependencies") or {}

    def turn_outcomes(self, task_id: str, limit: int = 5) -> list[dict]:
        """Typed turn outcomes of the task (Mesh turn commands), newest first."""
        out = self.request("GET", f"/tasks/{task_id}/turn-outcomes", query={"limit": limit})
        return out if isinstance(out, list) else list((out or {}).get("items") or [])

    def handoff(self, task_id: str, to: str, why: str, checkout: dict, *, turn_id: str) -> None:
        """One typed handoff under the supplied live token. Never retry a turn command."""
        if not checkout.get("token") or not checkout.get("session_id") or not turn_id:
            raise ValueError("handoff requires a checkout and turn identity")
        self.request("POST", f"/tasks/{task_id}/handoff",
                     {"to": to, "why": why, "session_id": checkout["session_id"], "turn_id": turn_id},
                     headers=checkout_fence.headers(checkout), retry=False, strict_json=True)

    def active_wait(self, task_id: str, agent_id: str) -> dict | None:
        """The agent's active typed wait on the task; None when it has none."""
        try:
            out = self.request("GET", f"/tasks/{task_id}/wait", query={"agent_id": agent_id})
        except MeshError as e:
            if e.status == 404:
                return None
            raise
        return out if isinstance(out, dict) else None

    def wait_for(self, task_id: str, body: dict) -> dict:
        """POST /tasks/:id/wait: declare a typed wait for this agent (the turn command ``wait_for``). Mesh
        takes it only from the agent holding the card's live checkout and releases that checkout in the
        same transaction; the answer is the turn result (``wait`` is the stored wait row)."""
        return self.request("POST", f"/tasks/{task_id}/wait", body) or {}

    def wait_receipt(self, task_id: str, wait_id: str) -> dict:
        """Read this source card's exact wait, including a server resolution."""
        return self.request("GET", f"/tasks/{task_id}/wait", query={"wait_id": wait_id})

    def resolve_wait(self, task_id: str, wait_id: str, resolution: str, cause: str) -> dict:
        """End the agent's typed wait on Mesh: ``resolution`` met or cancelled (expired and invalid are
        Mesh's too), ``cause`` 1-200 characters. 200 also for a repeat of the same resolution; 409 when
        the wait already ended another way, 404 when there is no such wait."""
        body = {"resolution": resolution, "cause": (cause or resolution)[:200]}
        return self.request("POST", f"/tasks/{task_id}/waits/{wait_id}/resolve", body) or {}

    def resolve_named_result(self, task_id: str, wait_id: str, claim: dict, resolution: str = "met") -> dict:
        """Seal v1: server atomically checks source revision and receiver before delivery."""
        body = {"resolution": resolution, "cause": "named result claimed", "result_claim": claim}
        return self.request("POST", f"/tasks/{task_id}/waits/{wait_id}/resolve", body) or {}

    @staticmethod
    def _shared_result_wait_path(task_id: str, wait_id: str) -> str:
        from .named_result_wait import uuid as valid_uuid, wait_id as valid_wait_id
        if not valid_uuid(task_id):
            raise ValueError("shared-result receiver task must be a UUID")
        return f"/tasks/{task_id}/waits/{valid_wait_id(wait_id)}"

    def resolve_shared_result(self, task_id: str, wait_id: str, claim: dict, resolution: str = "met") -> dict:
        """Seal a disclosed result; legacy result_claim never substitutes for consent."""
        from .shared_result_wait import canonical_digest, MAX_BYTES
        path = self._shared_result_wait_path(task_id, wait_id)
        if not self.idempotency_keys:
            raise ValueError("shared-result writes require idempotency keys")
        body = {"resolution": resolution, "cause": "shared result claimed", "shared_result_claim": claim}
        return self.request("POST", path + "/resolve", body, max_bytes=MAX_BYTES,
                            idem_key=write_key("shared-result-claim", path, canonical_digest(body))) or {}

    def deliver_shared_result(self, task_id: str, wait_id: str, release: dict) -> dict:
        """Reauthorize disclosure after sealing, including every recovery attempt."""
        path = self._shared_result_wait_path(task_id, wait_id)
        if not self.idempotency_keys:
            raise ValueError("shared-result writes require idempotency keys")
        # A cached HTTP replay cannot authorize disclosure after revocation. Each
        # call has a fresh key and no transport retry; the durable outbox and the
        # server's unique release ledger deduplicate its logical delivery.
        return self._request("POST", path + "/delivery", release, max_bytes=3 * 1024 * 1024,
                             headers={"Idempotency-Key": str(uuid.uuid4())}) or {}

    def shared_result_capabilities(self) -> dict:
        return self.request("GET", "/shared-result-capabilities", max_bytes=4096)

    def shared_result_receipt(self, task_id: str, wait_id: str) -> dict:
        self._shared_result_wait_path(task_id, wait_id)
        return self.request("GET", f"/tasks/{task_id}/wait", query={"wait_id": wait_id},
                            max_bytes=1024 * 1024)

    def shared_result_readback_capabilities(self) -> dict:
        return self.request("GET", "/shared-result-readback-capabilities", max_bytes=4096)

    def shared_result_readback_authorization(self, task_id: str, wait_id: str) -> dict:
        """Discover exact C without bytes; this never authorizes a native resume."""
        path = self._shared_result_wait_path(task_id, wait_id)
        return self.request("GET", path + "/readback-authorization", max_bytes=16384)

    def readback_shared_result(self, task_id: str, wait_id: str, body: dict, *, checkout: dict) -> dict:
        """One physical fresh readback under a mandatory current live fence.

        This path deliberately bypasses optional fence flags and transport
        retries. A lost answer requires a new authorization, never cached bytes.
        """
        from .shared_result_readback import request as readback_request
        from .shared_result_wait import positive_int, text
        path = self._shared_result_wait_path(task_id, wait_id)
        sent = readback_request(body)
        if not self.idempotency_keys:
            raise ValueError("shared-result readback requires idempotency keys")
        if (not isinstance(checkout, dict) or not positive_int(checkout.get("generation"))
                or not text(checkout.get("session_id"), 200)
                or checkout["generation"] != sent["current_checkout_generation"]
                or checkout["session_id"] != sent["receiver_session_id"]):
            raise ValueError("shared-result readback requires matching current checkout")
        token = checkout.get("token")
        if token is not None and not isinstance(token, str):
            raise ValueError("invalid shared-result readback checkout token")
        headers = checkout_fence.headers(checkout)
        if not headers:
            raise ValueError("shared-result readback requires checkout headers")
        sent["request_id"] = str(uuid.uuid4())
        headers["Idempotency-Key"] = sent["request_id"]
        return self._request("POST", path + "/readback", sent, headers=headers,
                             max_bytes=3 * 1024 * 1024) or {}

    def next_action(self, task_id: str) -> dict:
        return self.request("GET", f"/tasks/{task_id}/next-action") or {}

    def patch_task(self, task_id: str, fields: dict) -> dict:
        return self.request("PATCH", f"/tasks/{task_id}", fields)

    def compare_clear_start_after(self, task_id: str, *, expected_start_after: str, expected_version: int,
                                  idempotency_key: str, expected_origin: str | None = None,
                                  schedule_receipt_id: str | None = None, reason: str | None = None) -> dict:
        """Clear start_after only if it is still exactly the schedule that was read (the only way an
        agent removes one). 200 with the receipt (``replayed`` for a repeated key); 409 ``cas_conflict``
        with the current values when the card changed since, nothing written; 403 for a date a person
        set. An agent names the origin and, unless that is ``legacy_unknown``, the receipt."""
        body = {"expected_start_after": expected_start_after, "expected_version": int(expected_version),
                "idempotency_key": idempotency_key}
        for key, value in (("expected_origin", expected_origin), ("schedule_receipt_id", schedule_receipt_id),
                           ("reason", reason)):
            if value is not None:
                body[key] = value
        return self.request("POST", f"/tasks/{task_id}/start-after/compare-clear", body) or {}

    def statuses(self, project_id: str) -> list[dict]:
        return _items(self.request("GET", f"/projects/{project_id}/statuses"))

    def move(self, task_id: str, status_id: str, expected_version: int | None = None,
             expected_status_id: str | None = None) -> dict:
        """Move a task. With ``expected_*`` the server writes only if the card is still as read
        (atomic; otherwise 409 cas_conflict and no write). ``source`` names the Runner as the
        producer in Mesh's activity_log; without it the move reads as a plain ``api`` call."""
        body = {"status_id": status_id, "source": MOVE_SOURCE}
        if expected_version is not None:
            body["expected_version"] = int(expected_version)
        if expected_status_id:
            body["expected_status_id"] = expected_status_id
        return self._fenced("POST", task_id, f"/tasks/{task_id}/move", body)

    def session_report(self, task_id: str, tokens_in: int | None, tokens_out: int | None, model: str, cost: float | None,
                       report_id: str = "", turn: dict | None = None) -> None:
        """Spend of one turn on the agent's Mesh record (POST /agents/me/sessions/report).

        ``report_id`` names the report (the turn it accounts for). It becomes the request's
        ``Idempotency-Key``: a repeat of the same report sends the same key, so a Mesh that honours
        it applies the report once; another report gets another key. A Mesh that does not know the
        header ignores it.

        ``turn`` holds the turn fields (turn_usage.turn_fields): sent only by a runner configured for a
        Mesh that accepts them; its ``unknown`` names are added after the report's own."""
        # None is missing evidence, while an observed zero is a known value. Mesh's
        # unknown-measures contract keeps that distinction in its totals.
        # Keep the existing complete-report wire order for retries spanning an upgrade.
        body = {"tokens_in": int(tokens_in) if tokens_in is not None else None,
                "tokens_out": int(tokens_out) if tokens_out is not None else None,
                "model": model or "",
                "estimated_cost": round(float(cost), 4) if cost is not None else None}
        unknown = [name for name in ("tokens_in", "tokens_out", "estimated_cost") if body[name] is None]
        for name in unknown:
            del body[name]
        if turn:
            extra = dict(turn)
            unknown += [n for n in extra.pop("unknown", ()) or () if n not in unknown and n not in extra]
            body.update({k: v for k, v in extra.items() if k not in body})
        if unknown:
            body["unknown"] = unknown
        if task_id:
            body["task_id"] = task_id
        self.request("POST", "/agents/me/sessions/report", body,
                     idem_key=session_report_key(report_id) if report_id else "")

    def vcs_links(self, task_id: str) -> list[dict]:
        """Merge requests, commits and branches linked to the task. Mesh keeps each
        link's state current from provider webhooks: ``status`` (open/merged/closed)
        with ``status_synced_at``, ``pipeline_status`` with ``pipeline_updated_at``."""
        res = self.request("GET", f"/tasks/{task_id}/vcs-links")
        return _visible_vcs_links(res)

    def vcs_links_for_checkout(self, task_id: str) -> tuple[list[dict], bool]:
        """Return visible links for preflight and whether they establish the full scope."""
        res = self.request("GET", f"/tasks/{task_id}/vcs-links")
        visible = _visible_vcs_links(res)
        links = [row for row in visible if isinstance(row, dict)]
        if isinstance(res, list):
            return links, len(links) == len(res)
        if not isinstance(res, dict):
            return links, False
        keys = [key for key in ("vcs_links", "items", "data") if key in res]
        total = res.get("total_count")
        complete = (len(keys) == 1 and res[keys[0]] is visible and len(links) == len(visible)
                    and res.get("has_more", False) is False
                    and not res.get("next_cursor") and not res.get("next_page")
                    and res.get("total_pages") in (None, 0, 1)
                    and (total is None or type(total) is int and total == len(links)))
        return links, complete

    def add_merged_gitlab_link(self, task_id: str, iid: str, url: str) -> dict:
        return self._fenced("POST", task_id, f"/tasks/{task_id}/vcs-links", {
            "provider": "gitlab", "link_type": "pr", "external_id": iid, "url": url, "status": "merged",
        }) or {}

    def sync_vcs_link(self, task_id: str, link_id: str) -> dict:
        response = self._fenced("POST", task_id, f"/tasks/{task_id}/vcs-links/{link_id}/sync", None)
        return (response.get("link") or {}) if isinstance(response, dict) else {}

    def patch_vcs_delivery(self, task_id: str, link_id: str, patch: dict) -> dict:
        return self._fenced("PATCH", task_id, f"/tasks/{task_id}/vcs-links/{link_id}/metadata", patch) or {}

    def put_runtime_state(self, task_id: str, state: dict) -> None:
        self.request("PUT", f"/tasks/{task_id}/runtime-state", state)

    def delete_runtime_state(self, task_id: str) -> None:
        try:
            self.request("DELETE", f"/tasks/{task_id}/runtime-state")
        except MeshError as e:
            if e.status not in (403, 404, 409, 422):   # closed or no longer ours: nothing to clear
                raise

    def add_dependency(self, task_id: str, depends_on: str, condition: str | None = None) -> dict:
        body = {"depends_on_task_id": depends_on, "dependency_type": "blocks"}
        if condition:
            body["condition"] = condition        # absent: Mesh's default, task_done
        return self.request("POST", f"/tasks/{task_id}/dependencies", body) or {}

    def delete_dependency(self, task_id: str, edge_id: str) -> None:
        try:
            self.request("DELETE", f"/tasks/{task_id}/dependencies/{edge_id}")
        except MeshError as e:
            if e.status not in (404, 410):
                raise

    def delete_wait_dependency(self, task_id: str, edge_id: str, generation: int, wait_id: str) -> None:
        """Compare-delete a typed wait's exact edge; 409 preserves a changed owner/version.

        Keep this separate from legacy deletion so no caller can accidentally
        drop either ownership predicate while retiring a decision request wait.
        """
        if type(generation) is not int or generation < 0 or not wait_id:
            raise ValueError("a wait dependency requires its generation and owner wait")
        self.request("DELETE", f"/tasks/{task_id}/dependencies/{edge_id}",
                     query={"expected_generation": generation, "expected_owner_wait_id": wait_id})

    def task_by_short(self, short: str) -> dict:
        t = self.request("GET", f"/tasks/by-short-id/{short}")
        return t.get("task", t) if isinstance(t, dict) else {}

    def create_task(self, project_id: str, fields: dict) -> dict:
        t = self.request("POST", f"/projects/{project_id}/tasks", fields) or {}
        return t.get("task", t) if isinstance(t, dict) else {}

    def find_tasks(self, project_id: str, search: str) -> list[dict]:
        """Cards of a project whose title or description contains ``search`` (any status)."""
        return _items(self.request("GET", f"/projects/{project_id}/tasks",
                                   query={"search": search, "page_size": 50}))

    def find_tasks_all(self, project_id: str, search: str, page_size: int = 50, max_pages: int = 100) -> list[dict]:
        """EVERY card of a project matching ``search``: follows pagination, fails closed (never a
        silent partial result) when the result set exceeds the page bound."""
        items: list[dict] = []
        for page in range(1, max_pages + 1):
            res = self.request("GET", f"/projects/{project_id}/tasks",
                               query={"search": search, "page_size": page_size, "page": page})
            res = res if isinstance(res, dict) else {"items": res or []}
            items += _items(res)
            if page >= int(res.get("total_pages") or 1):
                return items
        raise MeshError(0, "search result exceeds the page bound")

    def assign(self, task_id: str, agent_id: str) -> None:
        self.request("POST", f"/tasks/{task_id}/assign",
                     {"assignee_id": agent_id, "assignee_type": "agent", "source": "rule"})

    def mentions(self, workspace_id: str) -> list[dict]:
        """Unseen @-mentions of this agent in task comments (GET /me/mentions), newest
        100; older ones come once these are marked seen."""
        q = {"workspace_id": workspace_id, "seen": "false", "limit": 100}
        return _items(self.request("GET", "/me/mentions", query=q))

    def mention_seen(self, comment_id: str) -> None:
        self.request("POST", f"/me/mentions/{comment_id}/seen")

    def workspace_recipients(self, workspace_id: str, handle: str) -> list[dict]:
        """Authoritative mention identities, one GET with a five-second wall bound.

        A full result may conceal a collision beyond the search limit. Neither a
        truncated nor a malformed response proves that a recipient is unique.
        """
        if not workspace_id:
            raise MeshError(0, "recipient workspace unavailable")
        query = urllib.parse.urlencode({"q": handle, "limit": 50})
        rows = self.bounded_get(f"/workspaces/{workspace_id}/mentionables?{query}", timeout=5)
        if (not isinstance(rows, list) or len(rows) >= 50
                or any(not isinstance(row, dict)
                       or any(not isinstance(row.get(field), str) or not row[field]
                              for field in ("id", "kind", "slug")) for row in rows)):
            raise MeshError(0, "recipient roster incomplete")
        return rows

    def workspace_agents(self, workspace_id: str) -> list[dict]:
        out, page = [], 1
        while True:
            res = self.request("GET", f"/workspaces/{workspace_id}/agents", query={"page": page, "page_size": 200})
            items = _items(res)
            out += items
            more = isinstance(res, dict) and (res.get("has_more") or page < int(res.get("total_pages") or 1))
            if not items or not more:
                return out
            page += 1

    def subtasks(self, task_id: str) -> list[dict]:
        return _items(self.request("GET", f"/tasks/{task_id}/subtasks"))

    # -- checkout (single writer per task) ----------------------------------------
    def checkout(self, task_id: str, session_id: str, request_id: str, ttl_minutes: int = 120) -> Checkout:
        res = self.request("POST", f"/tasks/{task_id}/checkout",
                           {"session_id": session_id, "request_id": request_id, "ttl_minutes": ttl_minutes})
        token = (res or {}).get("checkout_token")
        if not token:
            raise MeshError(0, "checkout returned no token", res)
        gen = res.get("generation")
        return Checkout(task_id, token, int(gen) if gen is not None else None,
                        res.get("expires_at", ""), session_id, request_id)

    def heartbeat(self, co: Checkout, ttl_minutes: int = 120) -> str | None:
        body = {"checkout_token": co.token, "session_id": co.session_id, "ttl_minutes": ttl_minutes}
        if co.generation is not None:
            body["generation"] = co.generation
        result = self.request("PATCH", f"/tasks/{co.task_id}/checkout", body)
        expiry = result.get("expires_at") if isinstance(result, dict) else None
        return expiry if isinstance(expiry, str) else None

    def release(self, co: Checkout) -> None:
        body = {"checkout_token": co.token, "session_id": co.session_id}
        if co.generation is not None:
            body["generation"] = co.generation
        try:
            self.request("DELETE", f"/tasks/{co.task_id}/checkout", body)
        except MeshError as e:
            if e.status not in (403, 404, 409):  # already released or taken over
                raise


def _stamp(value: str) -> float:
    """An RFC 3339 stamp as epoch seconds; one that does not parse counts as newest (kept, never a stop)."""
    try:
        t = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return math.inf
    if t.tzinfo is None:
        t = t.replace(tzinfo=datetime.timezone.utc)
    return t.timestamp()


def _visible_vcs_links(res: Any) -> list[dict]:
    if isinstance(res, dict) and isinstance(res.get("vcs_links"), list):
        return res["vcs_links"]
    return _items(res)


def _items(res: Any) -> list[dict]:
    if isinstance(res, list):
        return res
    if isinstance(res, dict):
        for key in ("items", "tasks", "comments", "statuses", "data"):
            if isinstance(res.get(key), list):
                return res[key]
    return []
