"""Reconcile service cards in the assigned feed, including those from earlier runners."""
import datetime as dt
import logging
import re
import time

from . import marks, store
from .mesh import MeshError
from .selection import parse_time

log = logging.getLogger("mesh_runner")
TTL = dt.timedelta(hours=48)
NOTE = marks.MarkKey("queue_cleanup_note", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
RECHECK_SECONDS = 120
MAX_CHECKS = 10
REQUESTS = {"decision-request", "mention-request"}
LEGACY_FIXTURE = re.compile(r"^\[(?:mini-no-runner-smoke|(?:runner-|test-)?fixture(?:-\d+)?|smoke)\]", re.I)
SOURCE = re.compile(
    r" on task #([0-9a-f]{8}) «.*» \(([0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12})\)"
    r"(?:\.|, which is not yours\.)$"
)
TERMINAL_REASON = "source task is terminal"


def source_id(card: dict) -> str:
    """Only the generated header identifies the source. The quoted question may link other cards."""
    labels = REQUESTS.intersection(card.get("labels") or ())
    if len(labels) != 1:
        return ""
    label = labels.pop()
    kind = label.removesuffix("-request")
    title = card.get("title") or ""
    marker, _, body = (card.get("description") or "").partition("\n")
    if not title.startswith(f"[{kind}] ") or not marker.startswith(f"[runner {label}:") or not marker.endswith("]"):
        return ""
    if kind == "decision":
        for field in ("decision-key", "decision-create"):
            if body.startswith(f"[runner {field}:"):
                body = body.partition("\n")[2]
    if not (match := SOURCE.search(body.partition("\n")[0])):
        return ""
    short, tid = match.groups()
    if (tid[:8] != short or not title.endswith(f"(#{short})") or tid == card["id"]
            or card.get("parent_task_id") not in (None, "", tid)):
        return ""
    return tid


def source_reason(mesh, tid: str) -> str:
    return f"{TERMINAL_REASON} ({mesh.base.removesuffix('/api/v1')}/t/{tid})"


def expired(card: dict, clock: dt.datetime) -> bool:
    labels = card.get("labels") or ()
    if "access-request" in labels or REQUESTS.intersection(labels):
        return False
    if not ("fixture" in labels or "smoke" in labels or LEGACY_FIXTURE.match(card.get("title") or "")):
        return False
    created = parse_time(card.get("created_at"))
    return created is not None and clock - created >= TTL


def protected(card: dict) -> bool:
    return bool(card.get("human_gate") or card.get("checked_out_by") or card.get("access_gate"))


def note(runner, tid: str, key: str, body: str) -> None:
    """Keep the comment receipt across retries, even when Mesh idempotency is disabled."""
    receipts = runner._marks()
    if receipts.get(NOTE, tid) != key:
        runner.mesh.add_comment(tid, f"[runner] {body}", key=key)
        receipts.set(NOTE, key, tid)


class QueueCleanup:
    def __init__(self):
        self.checked: dict[str, tuple[int | None, float, bool]] = {}

    def filter(self, runner, tasks: list[dict]) -> list[dict]:
        """Use the ordinary feed even when all slots are busy. Limit extra reads on large boards."""
        clock = store.now()
        tick = time.monotonic()
        checked = {}
        remaining = []
        budget = MAX_CHECKS
        for task in tasks:
            if (task.get("_mode") not in ("work", "review") or protected(task)
                    or not (REQUESTS.intersection(task.get("labels") or ()) or expired(task, clock))):
                remaining.append(task)
                continue
            tid = task["id"]
            version = task.get("version")
            last, until, keep = self.checked.get(tid, (None, 0, True))
            if last != version or tick >= until:
                if not budget:
                    continue
                budget -= 1
                try:
                    keep = self._reconcile(runner, task, clock)
                except MeshError as exc:
                    log.warning("%s: queue cleanup #%s: HTTP %s", runner.agent.name, tid[:8], exc.status)
                    keep = False
                until = tick + RECHECK_SECONDS
            checked[tid] = (version, until, keep)
            if keep:
                remaining.append(task)
        self.checked = checked
        return remaining

    def _reconcile(self, runner, task: dict, clock: dt.datetime) -> bool:
        tid = task["id"]
        card = runner._task(tid)
        if not runner._still_ours(card, task["_mode"]):
            return False
        if protected(card):
            return True
        labels = card.get("labels") or ()
        if "access-request" in labels:
            return True
        if REQUESTS.intersection(labels):
            origin = source_id(card)
            if not origin:
                return True
            source = runner._task(origin)
            if not source or source.get("id") != origin or source.get("project_id") != card["project_id"]:
                return True
            if runner.cats.category(source) not in ("done", "cancelled"):
                return True
            reason = source_reason(runner.mesh, origin)
            key = f"request-closed|{tid}"
            self._close(runner, card, "done", key, reason)
            return False
        if not expired(card, clock):
            return True
        if "fixture" in labels and self._close(runner, card, "cancelled", f"fixture-ttl|{tid}",
                                              "fixture reached its 48-hour TTL"):
            return False
        note(runner, tid, f"fixture-notice|{tid}|{runner.agent_id}",
             f"@{runner.agent.name} this fixture is at least 48 hours old. Please close it if the test is over.")
        return True

    @staticmethod
    def _close(runner, card: dict, category: str, key: str, reason: str) -> bool:
        tid = card["id"]
        if card.get("version") is None or not card.get("status_id"):
            return False
        target = next((s["id"] for s in runner.mesh.statuses(card["project_id"])
                       if s.get("category") == category), None)
        if not target:
            return False
        note(runner, tid, key, f"closing: {reason}")
        runner.mesh.move(tid, target, expected_version=card["version"], expected_status_id=card["status_id"])
        return True
