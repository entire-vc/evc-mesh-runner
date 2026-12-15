"""The chat session token file: written by the controller (never the model), 0600, atomic rename,
renewed at ttl-60s while the turn streams, removed when the turn ends. The token value is
never logged and never leaves this file."""
from __future__ import annotations

import logging
import os
import tempfile
import threading
import time
from pathlib import Path

from .chat_protocol import ChatClient, ChatError

log = logging.getLogger(__name__)

RENEW_MARGIN = 60.0
STOP_JOIN = 0.25
CHAT_TOKEN_READY = "_mesh_chat_token_ready"


def write_token(path: Path, token: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, tmp = tempfile.mkstemp(prefix=".session-token-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as fh:
            fh.write(token)
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


class TokenKeeper:
    def __init__(self, client: ChatClient, turn: dict, path: Path, epoch: int, ttl: float = 300.0,
                 wait=None):
        self.client, self.turn, self.path, self.epoch, self.ttl = client, turn, Path(path), epoch, ttl
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.error = ""
        self._lock = threading.Lock()                # write vs. final removal: a late renewal never revives the file
        self._wait = wait or self.stop_event.wait

    def issue(self) -> float:
        res = self.client.session_token(self.turn["turn_id"], self.turn["claim_token"], self.epoch)
        token = res["token"]
        if not isinstance(token, str) or not token.strip():
            raise ValueError("empty chat session token")
        with self._lock:
            if self.stop_event.is_set():             # stop() returned while this response was in flight
                return RENEW_MARGIN
            write_token(self.path, token)
        self.epoch = int(res.get("execution_epoch") or self.epoch)
        return max(5.0, self.ttl_of(res) - RENEW_MARGIN)

    def ttl_of(self, res: dict) -> float:
        return float(res.get("ttl_seconds") or self.ttl)

    def start(self, first_wait: float | None = None) -> bool:
        """Start issuance and renewal. Return whether the first token was written within the wait.
        A caller that allows late issuance can proceed while the first request is still in flight."""
        first = threading.Event()
        issued = False

        def run() -> None:
            nonlocal issued
            t0 = time.monotonic()
            try:
                delay = self.issue()
                issued = True
            except ChatError as e:
                self.error = e.error_code
                self.remove()
                return
            except (KeyError, OSError, ValueError) as e:
                self.error = type(e).__name__
                self.remove()
                return
            finally:
                took = time.monotonic() - t0
                if took > 1.0:                       # where a turn's missing seconds went
                    log.info("chat turn %s: session-token issue took %.1fs",
                             str(self.turn.get("turn_id"))[:8], took)
                first.set()
            while not self._wait(delay):
                try:
                    delay = self.issue()
                except ChatError as e:
                    self.error = e.error_code
                    self.remove()                # a refused renewal ends the rights, at once
                    return
                except Exception as e:           # any other failure also ends the rights: no stale file
                    self.error = type(e).__name__
                    self.remove()
                    return
        self.thread = threading.Thread(target=run, daemon=True, name="chat-token")
        self.thread.start()
        return first.wait(first_wait) and issued

    def remove(self) -> None:
        with self._lock:
            self._unlink()

    def _unlink(self) -> None:
        for p in (self.path, self.path.with_name(self.path.name + ".tmp")):
            p.unlink(missing_ok=True)

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread:                              # a request in flight cannot revive the file (stop_event, under the lock): the turn's end waits for it only briefly
            self.thread.join(timeout=STOP_JOIN)
        self.remove()                                # a renewal still in flight sees stop_event under the lock
