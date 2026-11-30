"""Jobs, their priorities, and how they move between states."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

ALLOWED_GPUS = (1, 2, 4, 8)


class Priority(str, Enum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"

    @property
    def rank(self) -> int:
        """A higher rank is scheduled first."""
        ranks = {Priority.LOW: 0, Priority.NORMAL: 1, Priority.HIGH: 2}
        return ranks[self]


class JobState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_final(self) -> bool:
        return self in (JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED)


# States that are not listed here are final, so a job cannot leave them.
TRANSITIONS = {
    JobState.QUEUED: {JobState.RUNNING, JobState.CANCELLED},
    JobState.RUNNING: {
        JobState.SUCCEEDED,
        JobState.FAILED,
        JobState.CANCELLED,
        JobState.QUEUED,  # its node was lost, so the job has to run again
    },
}


class InvalidTransition(Exception):
    pass


@dataclass
class Job:
    job_id: str
    team: str
    gpus: int
    estimated_minutes: int
    priority: Priority
    submitted_at: int  # all times are in simulated seconds
    idempotency_key: str | None = None

    state: JobState = JobState.QUEUED
    node_id: str | None = None
    started_at: int | None = None
    finished_at: int | None = None
    first_started_at: int | None = None  # not cleared on requeue, used for wait time
    attempts: int = 0

    # Only the simulation uses these. The scheduler must not look at them.
    actual_minutes: int | None = None
    outcome: JobState | None = None

    def __post_init__(self) -> None:
        if self.gpus not in ALLOWED_GPUS:
            raise ValueError(f"gpus must be one of {ALLOWED_GPUS}, got {self.gpus}")
        if self.estimated_minutes <= 0:
            raise ValueError("estimated_minutes must be positive")
        if self.actual_minutes is not None and self.actual_minutes <= 0:
            raise ValueError("actual_minutes must be positive")
        if self.outcome is not None and not self.outcome.is_final:
            raise ValueError("outcome must be succeeded, failed or cancelled")

    def move_to(self, new_state: JobState, now: int) -> None:
        if new_state not in TRANSITIONS.get(self.state, set()):
            raise InvalidTransition(f"{self.job_id}: {self.state.value} -> {new_state.value}")

        if new_state == JobState.RUNNING:
            self.attempts += 1
            self.started_at = now
            if self.first_started_at is None:
                self.first_started_at = now
        elif new_state == JobState.QUEUED:
            self.node_id = None
            self.started_at = None
        else:
            self.finished_at = now

        self.state = new_state

    def wait_seconds(self) -> int | None:
        """Time from submit to the first start, or None if it never started."""
        if self.first_started_at is None:
            return None
        return self.first_started_at - self.submitted_at

    def run_seconds(self) -> int:
        """How long the job runs. Only used to schedule its end event."""
        minutes = self.actual_minutes or self.estimated_minutes
        return minutes * 60
