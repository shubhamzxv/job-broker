"""Fake cloud provider for the Job Broker simulation.

It behaves like a real (unreliable) cloud:
- nodes take 4-8 minutes to become ready
- ~3% of launches never become ready (reported failed after 15 minutes)
- launches can fail with CapacityUnavailable, in bursts (outages)
- billing is per second with a 10-minute minimum
- at most 10 nodes alive at once
- optional interruptible nodes at 35% of the price, which can be taken back

Time is never read from the real clock. The provider is given a `now()`
function by the simulator, so a whole week can run in seconds.
All times are integer seconds of simulated time.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum

MINUTE = 60
HOUR = 3600

# Node catalogue from the brief: type -> (gpus, price per hour)
NODE_TYPES: dict[str, tuple[int, float]] = {
    "gpu-s": (1, 1.00),
    "gpu-m": (4, 4.50),
    "gpu-l": (8, 8.50),
}

INTERRUPTIBLE_DISCOUNT = 0.35
MIN_BILLED_SECONDS = 10 * MINUTE
MAX_ALIVE_NODES = 10


class CapacityUnavailable(Exception):
    """The provider has no capacity right now (comes in bursts)."""


class QuotaExceeded(Exception):
    """Already 10 nodes alive."""


class NodeState(str, Enum):
    PENDING = "pending"  # launched, not ready yet (billing!)
    READY = "ready"  # can run jobs
    FAILED = "failed"  # never became ready
    PREEMPTED = "preempted"  # interruptible node taken back
    TERMINATED = "terminated"  # we gave it back


@dataclass
class Node:
    node_id: str
    node_type: str
    gpus: int
    price_per_hour: float
    interruptible: bool
    launched_at: int
    ready_at: int | None  # None if this launch will never be ready
    failed_at: int | None  # set if this launch is a dud
    preempt_at: int | None = None  # interruptible only: when it is taken back
    terminated_at: int | None = None

    def state(self, now: int) -> NodeState:
        """State is computed from timestamps, so it survives a restart."""
        if self.terminated_at is not None and now >= self.terminated_at:
            return NodeState.TERMINATED
        if self.failed_at is not None and now >= self.failed_at:
            return NodeState.FAILED
        if self.preempt_at is not None and now >= self.preempt_at:
            return NodeState.PREEMPTED
        if self.ready_at is not None and now >= self.ready_at:
            return NodeState.READY
        return NodeState.PENDING

    def ended_at(self) -> int | None:
        """When billing stopped (the earliest end event), or None if still billing."""
        ends = [t for t in (self.terminated_at, self.failed_at, self.preempt_at) if t is not None]
        return min(ends) if ends else None

    def cost(self, now: int) -> float:
        """Per-second billing from launch, 10-minute minimum."""
        end = self.ended_at()
        end = now if end is None or end > now else end
        seconds = max(end - self.launched_at, MIN_BILLED_SECONDS)
        return seconds * self.price_per_hour / HOUR


@dataclass
class FakeProvider:
    now: Callable[[], int]  # simulated clock, injected
    seed: int = 42
    dud_rate: float = 0.03  # launches that never become ready
    outage_start_prob: float = 0.02  # chance a launch starts an outage
    outage_minutes: tuple[int, int] = (10, 40)
    interrupt_rate_per_hour: float = 0.05  # ~5% of interruptible node-hours lost

    nodes: dict[str, Node] = field(default_factory=dict)
    outage_until: int = 0
    _counter: int = 0

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)  # fixed seed = same run every time

    # ---- public API (what the broker calls) ---------------------------------

    def launch_node(self, node_type: str, interruptible: bool = False) -> Node:
        if node_type not in NODE_TYPES:
            raise ValueError(f"unknown node type {node_type!r}")
        t = self.now()

        if self.alive_count() >= MAX_ALIVE_NODES:
            raise QuotaExceeded(f"{MAX_ALIVE_NODES} nodes already alive")

        # Burst failures: once an outage starts, every launch fails until it ends.
        if t < self.outage_until:
            raise CapacityUnavailable(f"outage until t={self.outage_until}")
        if self.rng.random() < self.outage_start_prob:
            self.outage_until = t + self.rng.randint(*self.outage_minutes) * MINUTE
            raise CapacityUnavailable(f"outage started, until t={self.outage_until}")

        gpus, price = NODE_TYPES[node_type]
        if interruptible:
            price *= INTERRUPTIBLE_DISCOUNT

        self._counter += 1
        node_id = f"node-{self._counter:05d}"

        if self.rng.random() < self.dud_rate:
            ready_at, failed_at = None, t + 15 * MINUTE  # never ready
        else:
            ready_at, failed_at = t + self.rng.randint(4 * MINUTE, 8 * MINUTE), None

        preempt_at = None
        if interruptible and ready_at is not None:
            # Exponential lifetime: mean 1/rate hours -> about 5% lost per node-hour.
            hours = self.rng.expovariate(self.interrupt_rate_per_hour)
            preempt_at = ready_at + int(hours * HOUR)

        node = Node(
            node_id,
            node_type,
            gpus,
            price,
            interruptible,
            launched_at=t,
            ready_at=ready_at,
            failed_at=failed_at,
            preempt_at=preempt_at,
        )
        self.nodes[node_id] = node
        return node

    def terminate_node(self, node_id: str) -> None:
        node = self.nodes[node_id]
        # Idempotent: a node that already ended is left alone. Check the state at
        # `now`, not ended_at(): an interruptible node has a preempt_at in the future.
        if node.state(self.now()) in (NodeState.PENDING, NodeState.READY):
            node.terminated_at = self.now()

    def describe(self, node_id: str) -> NodeState:
        return self.nodes[node_id].state(self.now())

    def preemption_notice_at(self, node_id: str) -> int | None:
        """The 2-minute warning time for an interruptible node."""
        p = self.nodes[node_id].preempt_at
        return None if p is None else p - 2 * MINUTE

    def alive_count(self) -> int:
        t = self.now()
        return sum(
            1 for n in self.nodes.values() if n.state(t) in (NodeState.PENDING, NodeState.READY)
        )

    def total_cost(self) -> float:
        t = self.now()
        return sum(n.cost(t) for n in self.nodes.values())
