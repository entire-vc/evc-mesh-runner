"""Programmatic limit routing; no configuration or subprocess authority bridge."""
from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class ReleasedAdmission:
    """Profile and eligibility observed at reserve/admit for the released turn."""

    profile_id: str
    work_intake: bool


@dataclass(frozen=True)
class LimitRequest:
    """Original turn scope and a short-lived check of stopped/released writer state.

    A consumer must call ``writer_stopped`` again inside its route commit guard.
    The callback expires when the router returns; retaining or serializing the
    other fields does not retain permission to commit. A successful route still
    needs ordinary fresh selection and admission before the next launch.
    """
    agent: str
    task_id: str
    attempt_id: str
    turn: int
    harness: str
    mode: str
    evidence: tuple[tuple[str, str], ...]
    writer_stopped: Callable[[], bool]
    admission: ReleasedAdmission | None = None


LimitRouter = Callable[[LimitRequest], bool]
