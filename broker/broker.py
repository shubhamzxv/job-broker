"""Broker core: queue, placement, node lifecycle, idle reaper and cost report.

Everything is driven by the simulated clock. Each public method takes the lock,
changes state, runs a scheduling pass, and saves a snapshot to the store.

How a job runs:
1. submit() adds it to the queue.
2. The scheduler goes through the queue in order. Each job goes to its team's
   ready node with the least free GPUs that still fits it.
3. If no ready or booting node has room, a new node is launched for that team.
4. A node with no jobs is closed after `idle_minutes`, but not before the
   10 minutes we have already paid for. It can close sooner if all 10 node
   slots are in use and a waiting job needs one.

Security rule: a node only ever runs jobs from the team it was launched for.
"""

from __future__ import annotations

import logging
import threading
from collections import Counter, defaultdict, deque
from dataclasses import asdict, dataclass, field
from typing import Any

from broker.clock import Event, SimClock
from broker.models import Job, JobState, Priority
from broker.provider import (
    HOUR,
    MAX_ALIVE_NODES,
    MIN_BILLED_SECONDS,
    MINUTE,
    NODE_TYPES,
    CapacityUnavailable,
    FakeProvider,
    Node,
    NodeState,
    QuotaExceeded,
)
from broker.store import Store

log = logging.getLogger("broker")

POLL_SECONDS = 30  # how often a booting node is checked
BACKOFF_START = 60  # first wait after CapacityUnavailable
BACKOFF_MAX = 10 * MINUTE
QUOTA_HEADROOM = 3  # with this many node slots left or fewer, launch only the largest type
TYPES_BY_SIZE = sorted(NODE_TYPES, key=lambda t: NODE_TYPES[t][0])
MAX_NODE_GPUS = max(gpus for gpus, _ in NODE_TYPES.values())


@dataclass
class Policy:
    name: str = "fair"
    idle_minutes: int = 5
    spot_for_low: bool = False  # run low-priority jobs on interruptible nodes
    aging_minutes: int = 60  # a waiting job moves up one level this often (0 = off)
    fifo: bool = False  # oldest job first, with no priority, aging or fairness


@dataclass
class NodeInfo:
    """What the broker tracks about a node, on top of the provider's record."""

    node_id: str
    team: str  # the owner, which never changes
    ready_seen: bool = False
    draining: bool = False  # it will be taken back soon, so it gets no new jobs
    closed: bool = False  # failed, preempted or terminated
    idle_since: int | None = None
    jobs: list[str] = field(default_factory=list)


@dataclass
class Segment:
    """One run of a job on a node. Cost per team is worked out from these."""

    job_id: str
    team: str
    node_id: str
    gpus: int
    start: int
    end: int | None = None


class IdempotencyConflict(Exception):
    """Same idempotency key reused with a different job."""


class JobNotFound(Exception):
    pass


def job_to_dict(job: Job) -> dict[str, Any]:
    d = asdict(job)
    d["priority"] = job.priority.value
    d["state"] = job.state.value
    d["outcome"] = job.outcome.value if job.outcome else None
    return d


def job_from_dict(d: dict[str, Any]) -> Job:
    d = dict(d)
    d["priority"] = Priority(d["priority"])
    d["state"] = JobState(d["state"])
    d["outcome"] = JobState(d["outcome"]) if d["outcome"] else None
    return Job(**d)


class Broker:
    def __init__(
        self,
        store: Store | None = None,
        policy: Policy | None = None,
        seed: int = 42,
        provider_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self.lock = threading.RLock()
        self.store = store
        self.policy = policy or Policy()
        self.clock = SimClock()
        self.provider = FakeProvider(now=self.clock, seed=seed, **(provider_kwargs or {}))
        self.jobs: dict[str, Job] = {}
        self.idem: dict[tuple[str, str], str] = {}
        self.nodes: dict[str, NodeInfo] = {}
        self.segments: list[Segment] = []
        self.open_segment: dict[str, int] = {}  # job_id -> index into segments
        self.launch_blocked_until = 0
        self.backoff = BACKOFF_START
        self.retry_at: int | None = None
        self.job_counter = 0
        self.stats: Counter[str] = Counter()
        self._needs_pass = False
        # rows already saved in a state that can no longer change
        self._saved_final_jobs: set[str] = set()
        self._saved_closed_nodes: set[str] = set()
        self._saved_ended_segments: set[int] = set()
        if store is not None and store.has_state():
            self._load()

    # ---- public API -------------------------------------------------------

    def now(self) -> int:
        return self.clock.now()

    def submit(
        self,
        team: str,
        gpus: int,
        estimated_minutes: int,
        priority: str | Priority = Priority.NORMAL,
        idempotency_key: str | None = None,
        actual_minutes: int | None = None,
        outcome: str | JobState | None = None,
    ) -> tuple[Job, bool]:
        """Queue a job. Returns (job, created). A repeated key returns the first job."""
        with self.lock:
            job, created = self._submit(
                team, gpus, estimated_minutes, priority, idempotency_key, actual_minutes, outcome
            )
            self._run_pass()
            self._save()
            return job, created

    def cancel(self, job_id: str) -> Job:
        """Cancel a queued or running job. Cancelling a finished job changes nothing."""
        with self.lock:
            job = self.get(job_id)
            if not job.state.is_final:
                if job.state is JobState.RUNNING:
                    self._release(job)
                job.move_to(JobState.CANCELLED, self.now())
                self.stats["jobs_cancelled_by_user"] += 1
                log.info("job cancelled job=%s team=%s", job.job_id, job.team)
                self._needs_pass = True
                self._run_pass()
                self._save()
            return job

    def get(self, job_id: str) -> Job:
        try:
            return self.jobs[job_id]
        except KeyError:
            raise JobNotFound(job_id) from None

    def advance(self, seconds: int) -> int:
        """Move the simulated clock forward, handling every event on the way."""
        if seconds < 0:
            raise ValueError("cannot go back in time")
        with self.lock:
            handled = self.clock.run_until(self.now() + seconds, self._handle)
            self._run_pass()
            self._save()
            return handled

    def run_all(self) -> int:
        """Handle events until nothing is left (all jobs done, all nodes reaped)."""
        with self.lock:
            handled = self.clock.run_all(self._handle)
            self._save()
            return handled

    def queue(self) -> list[Job]:
        """Queued jobs in the order the scheduler will try them."""
        with self.lock:
            return self._order([j for j in self.jobs.values() if j.state is JobState.QUEUED])

    def effective_rank(self, job: Job) -> int:
        """The job's priority rank after aging. It never goes above high."""
        if self.policy.fifo or self.policy.aging_minutes <= 0:
            return job.priority.rank
        waited = self.now() - job.submitted_at
        levels_up = waited // (self.policy.aging_minutes * MINUTE)
        return min(job.priority.rank + levels_up, Priority.HIGH.rank)

    def node_view(self, include_closed: bool = False) -> list[dict[str, Any]]:
        with self.lock:
            now = self.now()
            out = []
            for info in self.nodes.values():
                if info.closed and not include_closed:
                    continue
                node = self.provider.nodes[info.node_id]
                out.append(
                    {
                        "node_id": node.node_id,
                        "team": info.team,
                        "node_type": node.node_type,
                        "state": node.state(now).value,
                        "interruptible": node.interruptible,
                        "draining": info.draining,
                        "gpus": node.gpus,
                        "free_gpus": self._free_gpus(info) if not info.closed else 0,
                        "jobs": list(info.jobs),
                        "price_per_hour": round(node.price_per_hour, 4),
                        "launched_at": node.launched_at,
                        "idle_since": info.idle_since,
                        "cost_so_far": round(node.cost(now), 4),
                    }
                )
            return out

    def cost_report(self, frm: int | None = None, to: int | None = None) -> dict[str, Any]:
        """GPU-hours and cost per team in the window [frm, to] of simulated seconds.

        A node has one owner, and the owner pays its whole bill. `direct_cost` is
        the part used by jobs (gpus used / node gpus). The rest is `idle_cost`:
        boot time, idle time, unused GPUs, duds and the 10-minute minimum. Nothing
        is shared between teams, so team totals add up to the bill.
        """
        with self.lock:
            now = self.now()
            frm = 0 if frm is None else frm
            to = now if to is None else min(to, now)
            if to < frm:
                raise ValueError("'to' must not be before 'from'")

            gpu_hours: dict[str, float] = defaultdict(float)
            direct: dict[str, float] = defaultdict(float)
            bills: dict[str, float] = defaultdict(float)

            # What each team's jobs used.
            for seg in self.segments:
                start = max(seg.start, frm)
                end = min(now if seg.end is None else seg.end, to)
                if end <= start:
                    continue
                node = self.provider.nodes[seg.node_id]
                seconds = end - start
                share_of_node = seg.gpus / node.gpus
                gpu_hours[seg.team] += seconds * seg.gpus / HOUR
                direct[seg.team] += seconds * share_of_node * node.price_per_hour / HOUR

            # What each team pays: the whole bill for every node it owns.
            for info in self.nodes.values():
                node = self.provider.nodes[info.node_id]
                billed = _billed_in_window(node, frm, to, now)
                if billed:
                    bills[info.team] += billed

            submitted = Counter(j.team for j in self.jobs.values() if frm <= j.submitted_at <= to)
            teams = {
                team: {
                    "jobs_submitted": submitted[team],
                    "gpu_hours": round(gpu_hours[team], 3),
                    "direct_cost": round(direct[team], 2),
                    "idle_cost": round(max(bills[team] - direct[team], 0.0), 2),
                    "total_cost": round(bills[team], 2),
                }
                for team in sorted(set(bills) | set(direct) | set(submitted))
            }
            total = sum(bills.values())
            total_direct = sum(direct.values())
            return {
                "from": frm,
                "to": to,
                "gpu_hours": round(sum(gpu_hours.values()), 3),
                "direct_cost": round(total_direct, 2),
                "idle_cost": round(max(total - total_direct, 0.0), 2),
                "total_cost": round(total, 2),
                "utilization": round(total_direct / total, 3) if total else None,
                "teams": teams,
            }

    def summary(self) -> dict[str, Any]:
        with self.lock:
            states = Counter(j.state.value for j in self.jobs.values())
            return {
                "now": self.now(),
                "jobs": dict(states),
                "alive_nodes": self.provider.alive_count(),
                "launch_blocked_until": self.launch_blocked_until or None,
                "total_cost": round(self.provider.total_cost(), 2),
                "counters": dict(self.stats),
                "policy": asdict(self.policy),
            }

    # ---- events -----------------------------------------------------------

    def _handle(self, ev: Event) -> None:
        d = ev.data
        if ev.kind == "poll_node":
            self._poll_node(d["node_id"])
        elif ev.kind == "job_end":
            self._job_end(d["job_id"], d["attempt"])
        elif ev.kind == "preempt_notice":
            self._preempt_notice(d["node_id"])
        elif ev.kind == "idle_check":
            self._idle_check(d["node_id"], d["since"])
        elif ev.kind == "retry_launch":
            self.retry_at = None
            self._needs_pass = True
        elif ev.kind == "arrive":  # trace replay feeds jobs this way
            try:
                self._submit(**d)
            except (ValueError, IdempotencyConflict) as e:
                log.warning("replayed job rejected: %s", e)
        else:
            log.error("unknown event kind %r", ev.kind)
        self._run_pass()

    def _poll_node(self, node_id: str) -> None:
        info = self.nodes[node_id]
        if info.closed:
            return
        state = self.provider.describe(node_id)
        if state is NodeState.PENDING:
            self.clock.schedule_in(POLL_SECONDS, "poll_node", {"node_id": node_id})
        elif state is NodeState.READY:
            if not info.ready_seen:
                info.ready_seen = True
                node = self.provider.nodes[node_id]
                log.info(
                    "node ready node=%s type=%s boot=%ss",
                    node_id,
                    node.node_type,
                    self.now() - node.launched_at,
                )
                self._mark_idle(info)
                notice = self.provider.preemption_notice_at(node_id)
                if notice is not None:
                    self.clock.schedule(
                        max(notice, self.now()), "preempt_notice", {"node_id": node_id}
                    )
                self._needs_pass = True
        else:
            self._close(node_id, state)

    def _preempt_notice(self, node_id: str) -> None:
        info = self.nodes[node_id]
        if info.closed:
            return
        info.draining = True  # its jobs keep running until the node is taken back
        log.warning("preemption notice node=%s jobs=%s", node_id, info.jobs)
        preempt_at = self.provider.nodes[node_id].preempt_at
        self.clock.schedule(max(preempt_at, self.now()), "poll_node", {"node_id": node_id})
        if not info.jobs:
            self._terminate(node_id, "draining")

    def _job_end(self, job_id: str, attempt: int) -> None:
        job = self.jobs[job_id]
        if job.state is not JobState.RUNNING or job.attempts != attempt:
            return  # this event is from an earlier run, or the job was cancelled
        final = job.outcome or JobState.SUCCEEDED
        self._release(job)
        job.move_to(final, self.now())
        log.info("job %s job=%s team=%s", final.value, job.job_id, job.team)

    def _idle_check(self, node_id: str, since: int) -> None:
        info = self.nodes[node_id]
        if info.closed or info.jobs or info.idle_since != since:
            return
        self._terminate(node_id, "idle")
        self.stats["nodes_reaped_idle"] += 1

    # ---- scheduling -------------------------------------------------------

    def _run_pass(self) -> None:
        # A pass can itself free capacity, so repeat until nothing changes. The flag
        # is not saved: if it were still set at save time, a restart would lose it.
        while self._needs_pass:
            self._needs_pass = False
            self._schedule()

    def _order(self, queued: list[Job]) -> list[Job]:
        """Put the queue in order: priority (with aging), then fairness between
        teams, then oldest first. This only decides which job starts next. A
        running job is never stopped for a higher-priority one."""
        oldest_first = sorted(queued, key=lambda j: (j.submitted_at, j.job_id))
        if self.policy.fifo:
            return oldest_first

        gpus_used: Counter[str] = Counter()
        for job in self.jobs.values():
            if job.state is JobState.RUNNING:
                gpus_used[job.team] += job.gpus

        by_rank: dict[int, list[Job]] = defaultdict(list)
        for job in oldest_first:
            by_rank[self.effective_rank(job)].append(job)

        ordered = []
        for rank in sorted(by_rank, reverse=True):
            ordered += self._take_turns(by_rank[rank], gpus_used)
        return ordered

    def _take_turns(self, jobs: list[Job], gpus_used: Counter[str]) -> list[Job]:
        """Order jobs of the same rank. The team using the fewest GPUs goes next.

        After each turn, the job's GPUs are added to its team's total as if it
        had started. This stops one team from taking every turn. The totals
        carry over to the next rank.
        """
        by_team: dict[str, deque[Job]] = defaultdict(deque)
        for job in jobs:
            by_team[job.team].append(job)

        ordered = []
        while by_team:
            team = min(by_team, key=lambda t: (gpus_used[t], by_team[t][0].submitted_at, t))
            job = by_team[team].popleft()
            if not by_team[team]:
                del by_team[team]
            gpus_used[team] += job.gpus
            ordered.append(job)
        return ordered

    def _allowed_on(self, job: Job, node: Node) -> bool:
        if self.nodes[node.node_id].team != job.team:
            return False  # security rule: teams never share a machine
        return not node.interruptible or self._spot_ok(job)

    def _spot_ok(self, job: Job) -> bool:
        """Only low-priority jobs may use interruptible nodes. This checks the
        original priority, so aging does not change it."""
        return self.policy.spot_for_low and job.priority is Priority.LOW

    def _best_fit(self, job: Job, free: dict[str, int]) -> str | None:
        best = None
        for node_id, gpus_free in free.items():
            if gpus_free < job.gpus or not self._allowed_on(job, self.provider.nodes[node_id]):
                continue
            if best is None or gpus_free < free[best]:
                best = node_id
        return best

    def _free_gpus(self, info: NodeInfo) -> int:
        used = sum(self.jobs[j].gpus for j in info.jobs)
        return self.provider.nodes[info.node_id].gpus - used

    def _schedule(self) -> None:
        queued = [j for j in self.jobs.values() if j.state is JobState.QUEUED]
        if not queued:
            return
        free = {
            info.node_id: self._free_gpus(info)
            for info in self.nodes.values()
            if info.ready_seen and not info.closed and not info.draining
        }
        unplaced = []
        for job in self._order(queued):
            node_id = self._best_fit(job, free)
            if node_id is None:
                unplaced.append(job)
            else:
                self._start(job, node_id)
                free[node_id] -= job.gpus
        self._plan_launches(unplaced)

    def _start(self, job: Job, node_id: str) -> None:
        info = self.nodes[node_id]
        job.node_id = node_id
        job.move_to(JobState.RUNNING, self.now())
        info.jobs.append(job.job_id)
        info.idle_since = None
        self.open_segment[job.job_id] = len(self.segments)
        self.segments.append(Segment(job.job_id, job.team, node_id, job.gpus, self.now()))
        self.clock.schedule_in(
            job.run_seconds(), "job_end", {"job_id": job.job_id, "attempt": job.attempts}
        )
        log.info(
            "job started job=%s team=%s gpus=%s node=%s wait=%ss",
            job.job_id,
            job.team,
            job.gpus,
            node_id,
            self.now() - job.submitted_at,
        )

    def _plan_launches(self, unplaced: list[Job]) -> None:
        waiting = self._without_booting_space(unplaced)
        if not waiting:
            return
        if self.now() < self.launch_blocked_until:
            self._ensure_retry()
            return

        while waiting:
            if not self._make_room():
                return  # all 10 nodes are busy, so wait for one to free up

            # The first job decides who gets the node. Only jobs of the same team
            # (and the same kind of node) can share it.
            first = waiting[0]
            group = [
                j
                for j in waiting
                if j.team == first.team and self._spot_ok(j) == self._spot_ok(first)
            ]
            node = self._launch_for(group)
            if node is None:
                return

            space = node.gpus
            covered = set()
            for job in group:
                if job.gpus <= space:
                    space -= job.gpus
                    covered.add(job.job_id)
            waiting = [j for j in waiting if j.job_id not in covered]

    def _without_booting_space(self, jobs: list[Job]) -> list[Job]:
        """Leave out jobs that will fit on nodes that are already booting."""
        booting = {
            info.node_id: self.provider.nodes[info.node_id].gpus
            for info in self.nodes.values()
            if not info.ready_seen and not info.closed
        }
        waiting = []
        for job in jobs:
            node_id = self._best_fit(job, booting)
            if node_id is None:
                waiting.append(job)
            else:
                booting[node_id] -= job.gpus
        return waiting

    def _launch_for(self, group: list[Job]) -> Node | None:
        """Launch one node for these jobs, which are all from one team."""
        team = group[0].team
        interruptible = self._spot_ok(group[0])
        gpus_needed = sum(job.gpus for job in group)
        node_type = self._launch_type(group[0].gpus, gpus_needed)
        try:
            node = self.provider.launch_node(node_type, interruptible=interruptible)
        except CapacityUnavailable as e:
            self.stats["launch_capacity_errors"] += 1
            self.launch_blocked_until = self.now() + self.backoff
            log.warning("launch failed: %s; retry in %ss", e, self.backoff)
            self.backoff = min(self.backoff * 2, BACKOFF_MAX)
            self._ensure_retry()
            return None
        except QuotaExceeded:
            return None

        self.backoff = BACKOFF_START
        self.stats["nodes_launched"] += 1
        self.nodes[node.node_id] = NodeInfo(node.node_id, team)
        self.clock.schedule_in(POLL_SECONDS, "poll_node", {"node_id": node.node_id})
        log.info(
            "node launched node=%s team=%s type=%s interruptible=%s gpus_needed=%s",
            node.node_id,
            team,
            node_type,
            interruptible,
            gpus_needed,
        )
        return node

    def _launch_type(self, first_gpus: int, gpus_needed: int) -> str:
        """Pick a node big enough for the waiting jobs, up to the largest type.

        When few node slots are left, always use the largest type. Otherwise a
        burst of small jobs would fill all 10 slots with 1-GPU nodes.
        """
        if self.provider.alive_count() >= MAX_ALIVE_NODES - QUOTA_HEADROOM:
            return TYPES_BY_SIZE[-1]
        target = max(first_gpus, min(gpus_needed, MAX_NODE_GPUS))
        return next(t for t in TYPES_BY_SIZE if NODE_TYPES[t][0] >= target)

    def _make_room(self) -> bool:
        """Return True if there is a free node slot. If all 10 are in use, close
        the node that has been idle the longest. No waiting job fits on it, or
        the job would already be running there."""
        if self.provider.alive_count() < MAX_ALIVE_NODES:
            return True
        idle = [i for i in self.nodes.values() if i.ready_seen and not i.closed and not i.jobs]
        if not idle:
            return False
        oldest = min(idle, key=lambda i: (i.idle_since, i.node_id))
        self._terminate(oldest.node_id, "quota")
        self.stats["nodes_reaped_for_quota"] += 1
        return True

    def _ensure_retry(self) -> None:
        if self.retry_at is None or self.retry_at > self.launch_blocked_until:
            self.retry_at = max(self.launch_blocked_until, self.now())
            self.clock.schedule(self.retry_at, "retry_launch")

    # ---- node and job bookkeeping ----------------------------------------

    def _mark_idle(self, info: NodeInfo) -> None:
        info.idle_since = self.now()
        node = self.provider.nodes[info.node_id]
        idle_limit = self.now() + self.policy.idle_minutes * MINUTE
        paid_until = node.launched_at + MIN_BILLED_SECONDS
        close_at = max(idle_limit, paid_until)
        self.clock.schedule(close_at, "idle_check", {"node_id": info.node_id, "since": self.now()})

    def _release(self, job: Job) -> None:
        """Take a running job off its node and close its run segment."""
        info = self.nodes[job.node_id]
        info.jobs.remove(job.job_id)
        self.segments[self.open_segment.pop(job.job_id)].end = self.now()
        self._needs_pass = True
        if not info.jobs and not info.closed:
            if info.draining:
                self._terminate(info.node_id, "draining")
            else:
                self._mark_idle(info)

    def _terminate(self, node_id: str, reason: str) -> None:
        self.provider.terminate_node(node_id)
        self.nodes[node_id].closed = True
        self._needs_pass = True
        log.info("node terminated node=%s reason=%s", node_id, reason)

    def _close(self, node_id: str, state: NodeState) -> None:
        """The node failed, was preempted, or was terminated outside the broker."""
        info = self.nodes[node_id]
        info.closed = True
        self.stats[f"nodes_{state.value}"] += 1
        for job_id in list(info.jobs):
            job = self.jobs[job_id]
            self._release(job)
            job.move_to(JobState.QUEUED, self.now())
            self.stats["jobs_requeued"] += 1
            log.warning("job requeued job=%s reason=node %s", job_id, state.value)
        log.warning("node lost node=%s state=%s", node_id, state.value)
        self._needs_pass = True

    def _submit(
        self,
        team: str,
        gpus: int,
        estimated_minutes: int,
        priority: str | Priority = Priority.NORMAL,
        idempotency_key: str | None = None,
        actual_minutes: int | None = None,
        outcome: str | JobState | None = None,
    ) -> tuple[Job, bool]:
        team = team.strip()
        if not team:
            raise ValueError("team must not be empty")
        priority = Priority(priority)
        if (team, idempotency_key) in self.idem:
            job = self.jobs[self.idem[team, idempotency_key]]
            same_job = (
                job.gpus == gpus
                and job.estimated_minutes == estimated_minutes
                and job.priority == priority
            )
            if not same_job:
                raise IdempotencyConflict(
                    f"idempotency key {idempotency_key!r} was used for {job.job_id} "
                    "with different parameters"
                )
            return job, False

        # Job checks the GPUs and minutes, so do this before saving anything.
        job = Job(
            job_id=f"job-{self.job_counter + 1:06d}",
            team=team,
            gpus=gpus,
            estimated_minutes=estimated_minutes,
            priority=priority,
            submitted_at=self.now(),
            idempotency_key=idempotency_key,
            actual_minutes=actual_minutes,
            outcome=JobState(outcome) if outcome else None,
        )
        self.job_counter += 1
        self.jobs[job.job_id] = job
        if idempotency_key is not None:
            self.idem[(team, idempotency_key)] = job.job_id
        self._needs_pass = True
        log.info(
            "job submitted job=%s team=%s gpus=%s priority=%s",
            job.job_id,
            team,
            gpus,
            priority.value,
        )
        return job, True

    # ---- persistence ------------------------------------------------------

    def _save(self) -> None:
        if self.store is None:
            return
        jobs = [
            job_to_dict(j) for j in self.jobs.values() if j.job_id not in self._saved_final_jobs
        ]
        nodes = [
            {"node": asdict(self.provider.nodes[i.node_id]), "info": asdict(i)}
            for i in self.nodes.values()
            if i.node_id not in self._saved_closed_nodes
        ]
        segments = [
            (idx, asdict(s))
            for idx, s in enumerate(self.segments)
            if idx not in self._saved_ended_segments
        ]
        self.store.save(jobs, nodes, segments, self._other_state())

        # These can no longer change, so later saves can skip them.
        self._saved_final_jobs.update(j["job_id"] for j in jobs if JobState(j["state"]).is_final)
        self._saved_closed_nodes.update(n["info"]["node_id"] for n in nodes if n["info"]["closed"])
        self._saved_ended_segments.update(i for i, s in segments if s["end"] is not None)

    def _other_state(self) -> dict[str, Any]:
        """Everything else needed to continue exactly where we stopped."""
        version, numbers, gauss = self.provider.rng.getstate()
        return {
            "clock": self.clock.snapshot(),
            "provider": {
                "outage_until": self.provider.outage_until,
                "counter": self.provider._counter,
                "rng": [version, list(numbers), gauss],  # JSON has no tuples
            },
            "launch_blocked_until": self.launch_blocked_until,
            "backoff": self.backoff,
            "retry_at": self.retry_at,
            "job_counter": self.job_counter,
            "stats": dict(self.stats),
        }

    def _load(self) -> None:
        state = self.store.load()
        meta = state["meta"]

        # Time continues from where it stopped, and the provider uses the same clock.
        self.clock = SimClock.restore(meta["clock"])
        self.provider.now = self.clock
        saved = meta["provider"]
        self.provider.outage_until = saved["outage_until"]
        self.provider._counter = saved["counter"]
        version, numbers, gauss = saved["rng"]
        self.provider.rng.setstate((version, tuple(numbers), gauss))

        for d in state["jobs"]:
            job = job_from_dict(d)
            self.jobs[job.job_id] = job
            if job.idempotency_key is not None:
                self.idem[(job.team, job.idempotency_key)] = job.job_id
            if job.state.is_final:
                self._saved_final_jobs.add(job.job_id)

        # The same nodes are still alive, with the same owners.
        for d in state["nodes"]:
            node, info = Node(**d["node"]), NodeInfo(**d["info"])
            self.provider.nodes[node.node_id] = node
            self.nodes[info.node_id] = info
            if info.closed:
                self._saved_closed_nodes.add(info.node_id)

        for idx, d in enumerate(state["segments"]):
            seg = Segment(**d)
            self.segments.append(seg)
            if seg.end is None:
                self.open_segment[seg.job_id] = idx
            else:
                self._saved_ended_segments.add(idx)

        self.launch_blocked_until = meta["launch_blocked_until"]
        self.backoff = meta["backoff"]
        self.retry_at = meta["retry_at"]
        self.job_counter = meta["job_counter"]
        self.stats = Counter(meta["stats"])
        log.info(
            "state restored now=%s jobs=%s nodes=%s events=%s",
            self.now(),
            len(self.jobs),
            len(self.nodes),
            self.clock.pending(),
        )


def _billed_in_window(node: Node, frm: int, to: int, now: int) -> float:
    """Part of a node's bill that falls inside [frm, to]."""
    end = node.ended_at()
    end = now if end is None or end > now else end
    start, stop = max(node.launched_at, frm), min(end, to)
    cost = max(stop - start, 0) * node.price_per_hour / HOUR
    # The 10-minute minimum top-up is billed at the moment the node ends.
    short = MIN_BILLED_SECONDS - (end - node.launched_at)
    if short > 0 and frm <= end <= to:
        cost += short * node.price_per_hour / HOUR
    return cost
