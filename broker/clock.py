"""Simulated clock with an event queue.

No real sleeping. Events are kept in a heap sorted by time; the simulator
pops the next one and jumps the clock straight to it.

    clock = SimClock(start=0)
    clock.schedule(420, "node_ready", {"node_id": "node-00001"})
    clock.schedule(60, "job_arrives", {"job_id": "j1"})
    clock.run_until(3600, handler)   # handler(event) called in time order
"""

from __future__ import annotations

import heapq
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class Event:
    at: int
    seq: int  # tie-breaker: same time -> first scheduled runs first
    kind: str = field(compare=False)
    data: dict[str, Any] = field(compare=False, default_factory=dict)


class SimClock:
    def __init__(self, start: int = 0) -> None:
        self.t = start
        self._heap: list[Event] = []
        self._next_seq = 0

    def now(self) -> int:
        return self.t

    __call__ = now  # so the clock itself can be passed as `now=clock`

    def schedule(self, at: int, kind: str, data: dict[str, Any] | None = None) -> Event:
        if at < self.t:
            raise ValueError(f"cannot schedule in the past: {at} < {self.t}")
        ev = Event(at, self._next_seq, kind, data or {})
        self._next_seq += 1
        heapq.heappush(self._heap, ev)
        return ev

    def schedule_in(self, seconds: int, kind: str, data: dict[str, Any] | None = None) -> Event:
        return self.schedule(self.t + seconds, kind, data)

    def snapshot(self) -> dict[str, Any]:
        """Everything needed to rebuild the clock after a restart (JSON-safe)."""
        events = [[e.at, e.seq, e.kind, e.data] for e in sorted(self._heap)]
        return {"t": self.t, "next_seq": self._next_seq, "events": events}

    @classmethod
    def restore(cls, snap: dict[str, Any]) -> SimClock:
        clock = cls(start=snap["t"])
        clock._next_seq = snap["next_seq"]
        clock._heap = [Event(at, seq, kind, data) for at, seq, kind, data in snap["events"]]
        heapq.heapify(clock._heap)
        return clock

    def peek(self) -> Event | None:
        return self._heap[0] if self._heap else None

    def pending(self) -> int:
        return len(self._heap)

    def run_until(self, until: int, handler: Callable[[Event], None]) -> int:
        """Process every event with at <= until, then set the clock to `until`.

        The handler may schedule new events; they are processed in the same run
        if they fall inside the window. Returns the number of events handled.
        """
        handled = 0
        while self._heap and self._heap[0].at <= until:
            ev = heapq.heappop(self._heap)
            self.t = ev.at
            handler(ev)
            handled += 1
        self.t = max(self.t, until)
        return handled

    def run_all(self, handler: Callable[[Event], None], max_events: int = 10_000_000) -> int:
        """Process events until the queue is empty (guarded against endless loops)."""
        handled = 0
        while self._heap:
            if handled >= max_events:
                raise RuntimeError("too many events: possible endless loop")
            ev = heapq.heappop(self._heap)
            self.t = ev.at
            handler(ev)
            handled += 1
        return handled
