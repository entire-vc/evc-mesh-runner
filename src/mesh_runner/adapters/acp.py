"""ACP turns use the installed evc-cli and Runner's normal detached spawn journal."""

import re
from pathlib import Path

from ..acp_bridge import GitLabPublishTarget, is_mr_head, mesh_mcp_url, require_lane
from .base import Adapter, TurnResult, read_events

_SESSION_ID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")


class ACPAdapter(Adapter):
    name = "acp"
    session_id_known_upfront = True

    def __init__(self, agent):
        require_lane(agent.acp, agent.binary, agent.launch_mode, agent.args, agent.chat, agent.alt, agent.api_optin)
        super().__init__(agent.binary)
        self.config = agent.acp

    def start_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        if len(add_dirs) != 1 or not add_dirs[0].is_absolute():
            raise ValueError("ACP requires exactly one issued Git workspace")
        if not _SESSION_ID.fullmatch(session_id):
            raise ValueError("ACP requires the Runner session UUID")
        return self.config.argv(self.binary, add_dirs[0], session_id)

    def resume_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self.start_argv(session_id, cwd, add_dirs)

    def bind_turn(self, argv: list[str], state_dir: Path, log_path: Path, attempt, mesh_url: str,
                  *, fence_path: Path | None = None,
                  gitlab_target: GitLabPublishTarget | None = None,
                  publish_gitlab: bool = True) -> list[str]:
        if not _SESSION_ID.fullmatch(attempt.id) or not _SESSION_ID.fullmatch(attempt.task_id):
            raise ValueError("ACP requires the Runner attempt and task UUIDs")
        fence = []
        if self.config.mesh_checkout_fence:
            if fence_path is None or not fence_path.is_absolute() or fence_path.name != f"{attempt.task_id}.json":
                raise ValueError("ACP requires the current Runner checkout fence path")
            fence = ["--acp-checkout-fence-file", str(fence_path)]
        if self.config.gitlab_publish and gitlab_target is None:
            raise ValueError("ACP GitLab publication requires an authorized leased repository")
        gitlab = gitlab_target.argv() if self.config.gitlab_publish and publish_gitlab else []
        return [*argv, "--acp-state-dir", str(state_dir.resolve()), "--acp-turn", str(attempt.turns + 1),
                "--acp-mesh-url", mesh_mcp_url(mesh_url), "--acp-mesh-task", attempt.task_id,
                "--acp-mesh-attempt", attempt.id, *fence, *gitlab,
                "--trace-out", str(log_path.with_suffix(".trace.jsonl")),
                "--envelope-out", str(log_path.with_suffix(".eval.json"))]

    def route_resume_argv(self, argv: list[str], attempt, routing_head: tuple[str, str] | None) -> list[str]:
        verdict = attempt.wait.get("acp_routing_verdict")
        if (attempt.turns <= 0 or not routing_head or not is_mr_head(routing_head[1]) or not isinstance(verdict, dict)
                or verdict.get("turn") != attempt.turns + 1
                or routing_head != (verdict.get("target"), verdict.get("sha"))):
            return argv
        if verdict.get("job") in self.config.verifier_jobs:
            return [*argv, "--routing-verdict", "verifier_failed"]
        if verdict.get("reviewer") in self.config.routing_reviewer_ids:
            return [*argv, "--routing-verdict", "review_failed"]
        return argv

    def delivery_verdict(self, events: list[dict], intent: dict, journal: dict) -> tuple[str, str]:
        terminal = self.result_event(events)
        if not terminal or terminal["status"] == "delivery_unknown":
            return "headless-native-result-incomplete", ""
        if terminal["session_id"] != intent.get("session_id") or terminal["turn"] != intent.get("turn"):
            return "headless-native-session-mismatch", ""
        code = journal.get("returncode")
        if (journal.get("phase") != "native-exited" or type(code) is not int
                or code < 0 or (terminal["status"] == "passed") != (code == 0)):
            return "headless-native-exit-mismatch", ""
        return "completed", "headless.bound-terminal"

    def session_receipt_verified(self, log_path: Path, session_id: str, turn: int) -> bool:
        row = self.result_event(read_events(log_path))
        if row.get("session_id") != session_id or row.get("turn") != turn:
            return False
        if row["status"] == "telemetry_failed":
            # The sidecar closed the trace before attempting export. The CLI
            # separately verifies the private turn journal before session/load.
            trace = read_events(log_path.with_suffix(".trace.jsonl"))
            return bool(trace) and trace[-1].get("event") == "run_finish" and trace[-1].get("status") == "passed"
        return row["status"] == "passed"

    def parse(self, log_path: Path) -> TurnResult:
        row = self.result_event(read_events(log_path))
        if not row:
            return TurnResult(is_error=True, error="acp_result_unavailable")
        status = row["status"]
        usage = row.get("usage")
        if not isinstance(usage, dict):
            usage = {}
        return TurnResult(
            session_id=row["session_id"], finished=True, is_error=status != "passed",
            error="" if status == "passed" else status, provider_status=status,
            usage={k: usage[k] for k in ("input_tokens", "cache_read_input_tokens", "output_tokens",
                                        "reasoning_tokens") if type(usage.get(k)) is int and 0 <= usage[k] <= 10**12},
        )

    @staticmethod
    def result_event(events: list[dict]) -> dict:
        rows = [e for e in events if isinstance(e, dict) and e.get("type") == "acp_result"]
        if len(rows) != 1:
            return {}
        row = rows[0]
        sid, status = row.get("session_id"), row.get("status")
        if (type(row.get("version")) is not int or row["version"] != 1
                or type(row.get("turn")) is not int or row["turn"] < 1
                or not isinstance(sid, str) or not _SESSION_ID.fullmatch(sid)
                or not isinstance(status, str) or not re.fullmatch(r"[a-z_]{1,48}", status)):
            return {}
        return row
