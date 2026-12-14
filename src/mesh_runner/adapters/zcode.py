"""ZCode agent CLI adapter (``zai-org/ZCode``, binary ``zcode``): one headless session per task,
resumed by id.

    zcode --output-format stream-json --mode yolo --cwd <cwd> ... --prompt=<prompt>
    zcode --output-format stream-json --mode yolo --cwd <cwd> ... --resume <sess_…> --prompt=<prompt>

The prompt is taken only as an argument: a POSIX shell reads the runner's stdin and hands it over
as one ``--prompt=`` argument. ``--mode yolo`` skips permission prompts (there is no approval
client in a headless run); ZCode has no ``--add-dir``, and yolo does not confine tools to the
cwd, so the task's worktrees are reachable by path.

Like the Kimi adapter it has no ``interactive_argv``: a GLM Coding Plan key is the same quota
in the TUI and in a headless prompt, so ``interactive.wrap`` keeps it headless in every mode.

Stream (NDJSON on stdout): ``{"type": "turn.started" | "model.streaming" | "tool.updated" |
"session.updated" | "turn.completed" | "turn.failed" | …, "sessionId": "sess_…", "payload": {…}}``
and, after a completed turn, one ``{"type": "result", "sessionId", "response", "usage", …}`` line.
A failed turn has ``turn.failed`` (``payload.error``: code, message, attribution with the provider's
status and business code), no result line, ``Error: …`` on stderr and exit 1.
"""
from __future__ import annotations

import datetime as dt
import math
import re
import sqlite3
from pathlib import Path
from urllib.parse import quote

from .base import Adapter, TurnResult, classify_quota, read_events

_SHELL = 'prompt=$(/bin/cat); exec "$0" "$@" "--prompt=$prompt"'
ERROR_RE = re.compile(r"^Error: (.*)$", re.M)
# Z.ai business codes of the plan's rate and quota windows (1308: 5-hour, 1310: weekly/monthly)
LIMIT_CODES = {"1302", "1303", "1304", "1305", "1308", "1310"}
# Tools that change files, run commands or start other agents: removed whole for a read-only turn.
READ_ONLY_DENIED = ("Bash", "Write", "Edit", "ApplyPatch", "Agent", "Workflow", "CreateSession",
                    "SendToSession", "ForkSession", "CronCreate", "CronUpdate", "CronDelete", "OffPeakCreate")


def _usage(raw: dict) -> dict:
    """ZCode reports camelCase usage (inputTokens, outputTokens, cacheReadTokens, ...); the
    completion line and cost tools read the Anthropic-style keys. Both are kept."""
    out = dict(raw)
    for src, dst in (("inputTokens", "input_tokens"), ("outputTokens", "output_tokens"),
                     ("cacheReadTokens", "cache_read_input_tokens"),
                     ("cacheWriteTokens", "cache_creation_input_tokens")):
        v = raw.get(src)
        if type(v) is int and dst not in out:
            out[dst] = v
    return out


class ZCodeAdapter(Adapter):
    name = "zcode"

    def __init__(self, binary: str = "zcode", extra_args: list[str] | None = None, shell: str = "/bin/sh"):
        super().__init__(binary, extra_args)
        self.shell = shell

    @property
    def wrapper_prefix(self) -> list[str]:
        return [self.shell, "-c", _SHELL, self.binary]

    def _argv(self, cwd: Path, session: str = "") -> list[str]:
        argv = [*self.wrapper_prefix, "--output-format", "stream-json",
                "--mode", "yolo", "--cwd", str(cwd)]
        if session:
            argv += ["--resume", session]
        return argv + self.extra_args

    def start_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv(cwd)

    def resume_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv(cwd, session_id)

    def with_read_only(self, argv: list[str]) -> list[str]:
        """The write and command tools are removed for this run (``--disallowed-tools``): they are
        not registered, so the model cannot call them; Mesh MCP tools stay available."""
        out, i = [], 0
        while i < len(argv):                   # drop a configured denylist, then name ours
            if argv[i] in ("--disallowed-tools", "--disallowedTools"):
                i += 2
                continue
            out.append(argv[i])
            i += 1
        return out + ["--disallowed-tools", " ".join(READ_ONLY_DENIED)]

    def with_slot_confined(self, argv: list[str]) -> list[str]:
        raise NotImplementedError("no sandbox: writes cannot be confined to the slot")

    def parse(self, log_path: Path) -> TurnResult:
        r = TurnResult()
        worked = False
        provider = {}                          # the last failed model request: status, business code
        for ev in read_events(log_path):
            kind = ev.get("type", "")
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if ev.get("sessionId"):
                r.session_id = str(ev["sessionId"])
            if model := self._event_model(ev, payload):
                r.model = model
            if kind == "tool.updated":
                worked = True
            elif kind == "session.updated" and payload.get("type") == "model_request_failed":
                provider = payload
            elif kind == "turn.completed":
                worked = True
                if isinstance(payload.get("response"), str) and payload["response"].strip():
                    r.final_text = payload["response"]
                r.usage = _usage(payload.get("usage")) if isinstance(payload.get("usage"), dict) else r.usage
            elif kind == "turn.failed":
                err = payload.get("error") if isinstance(payload.get("error"), dict) else {}
                attr = err.get("attribution") if isinstance(err.get("attribution"), dict) else {}
                r.finished = r.is_error = True
                detail, is_quota = self._failure_info(err, attr, provider)
                r.error_details = detail
                r.quota_limited, r.quota_reason = classify_quota(detail, matched=is_quota)
                r.auth_failed = attr.get("reason") == "auth_failed" or attr.get("statusCode") in (401, 403)
            elif kind == "result":
                r.finished = True
                if isinstance(ev.get("response"), str):
                    r.final_text = ev["response"]
                r.usage = _usage(ev.get("usage")) if isinstance(ev.get("usage"), dict) else r.usage
        if not r.finished:
            try:
                stderr = log_path.with_suffix(".stderr").read_text(errors="replace")
            except OSError:
                stderr = ""
            failed = ERROR_RE.findall(stderr)
            if failed:                         # the process refused before a turn (unknown session, bad flag)
                r.finished = r.is_error = True
                r.error_details = failed[-1].strip()
        if r.is_error:
            r.error = r.error_details[:300] or "turn failed"
            r.auth_only = r.auth_failed and not worked
        return r

    @staticmethod
    def _event_model(ev: dict, payload: dict) -> str:
        for src in (payload, ev):
            for key in ("model", "modelId"):
                val = src.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
        return ""

    @staticmethod
    def observed_context(session_id: str, env: dict[str, str] | None = None,
                         started_at: str = "") -> dict:
        """Read ZCode's own SQLite model_usage table read-only for the current turn."""
        if not session_id or not started_at:
            return {}
        try:
            since = dt.datetime.fromisoformat(str(started_at).strip().replace("Z", "+00:00"))
        except ValueError:
            return {}
        if since.tzinfo is None:
            since = since.replace(tzinfo=dt.timezone.utc)
        since_ms = round(since.timestamp() * 1000)
        env = env or {}
        base = str(env.get("ZCODE_DATA_BASE_DIR") or "").strip()
        if base:
            db_path = Path(base) / "cli" / "db" / "db.sqlite"
        elif home := str(env.get("HOME") or "").strip():
            db_path = Path(home) / ".zcode" / "cli" / "db" / "db.sqlite"
        else:
            return {}
        if not db_path.is_file():
            return {}
        uri = f"file:{quote(str(db_path))}?mode=ro"
        conn = None
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=0.5)
            conn.execute("PRAGMA query_only = ON")
            cols = {row[1] for row in conn.execute("PRAGMA table_info(model_usage)")}
            if not {"session_id", "model_id", "started_at", "status"}.issubset(cols):
                return {}
            row = conn.execute(
                "SELECT model_id, started_at FROM model_usage WHERE session_id = ? "
                "AND status = 'completed' "
                "AND started_at IS NOT NULL AND typeof(started_at) IN ('integer', 'real') "
                "AND started_at >= ? "
                "AND model_id IS NOT NULL AND TRIM(model_id) != '' "
                "ORDER BY started_at DESC, rowid DESC LIMIT 1",
                (session_id, since_ms),
            ).fetchone()
        except (sqlite3.Error, OSError):
            return {}
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
        if (not row or not isinstance(row[0], str) or not row[0].strip()
                or not isinstance(row[1], (int, float)) or isinstance(row[1], bool)
                or not math.isfinite(float(row[1])) or float(row[1]) < since_ms):
            return {}
        return {
            "model": row[0].strip(),
            "at": dt.datetime.fromtimestamp(float(row[1]) / 1000.0, tz=dt.timezone.utc).isoformat(
                timespec="milliseconds"),
        }

    @staticmethod
    def _failure_info(err: dict, attr: dict, provider: dict) -> tuple[str, bool]:
        code = str(attr.get("providerErrorCode") or provider.get("providerErrorCode") or err.get("code") or "")
        status = attr.get("statusCode") or provider.get("statusCode")
        message = str(err.get("message") or provider.get("providerErrorMessage") or provider.get("message") or "")
        reason = str(attr.get("reason") or provider.get("reason") or "")
        text = " ".join(x for x in (f"[{code}]" if code else "", f"HTTP {status}" if status else "",
                                    reason, message) if x)
        is_quota = bool(code in LIMIT_CODES or status == 429 or "rate" in reason)
        return (text or "turn failed"), is_quota

    @classmethod
    def _failure(cls, err: dict, attr: dict, provider: dict) -> str:
        return cls._failure_info(err, attr, provider)[0]
