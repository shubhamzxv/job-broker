"""Replay the trace through the broker and compare scheduling policies.

    python -m replay.run_trace data/01a_trace.csv
    python -m replay.run_trace data/01a_trace.csv --json out/replay.json

Steps:
1. Load the CSV and parse timestamps to UTC (some rows use +01:00 / -07:00).
2. Drop exact duplicate rows; round 3 GPUs up to 4; reject counts no node can
   hold (16). Every dropped, changed or rejected row is logged.
3. Sort by submit time (the file is not in order).
4. Feed each job into the broker at its submit time on the simulated clock.
   Every job, also failed and cancelled ones, runs for actual_minutes and then
   ends with the trace's outcome, so it counts toward waits and cost. The
   scheduler never sees actual_minutes; it only sets the end event.
5. Report p50/p95/max wait, % of jobs started within 10 minutes, GPU-hours and
   cost per team, plus total and idle cost, for two policies: fair (the
   default) and fifo (oldest job first, no priority, aging or team fairness).
   Node handling is the same in both.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from broker.broker import Broker, Policy
from broker.models import ALLOWED_GPUS, JobState, Priority

log = logging.getLogger("replay")

START_TARGET_MIN = 10  # the ML engineers' "start within 10 minutes"


@dataclass
class TraceJob:
    row: int  # line number in the CSV (header is line 1)
    t: int  # seconds after the first submit
    team: str
    gpus: int
    estimated_minutes: int
    actual_minutes: int
    priority: str
    outcome: str


@dataclass
class CleaningReport:
    rows_read: int = 0
    duplicates_dropped: int = 0
    gpus_rounded_up: int = 0
    rejected: int = 0
    timezones_converted: int = 0
    out_of_order: int = 0
    start_utc: str = ""

    def lines(self) -> list[str]:
        return [
            f"rows read            {self.rows_read}",
            f"duplicates dropped   {self.duplicates_dropped}",
            f"GPUs rounded up      {self.gpus_rounded_up}",
            f"rows rejected        {self.rejected}",
            f"timezones converted  {self.timezones_converted}",
            f"rows out of order    {self.out_of_order}",
        ]


def parse_time(raw: str) -> datetime:
    """ISO 8601 to an aware UTC datetime. Python 3.10 cannot parse a 'Z' suffix."""
    dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"timestamp without timezone: {raw!r}")
    return dt.astimezone(timezone.utc)


def load_trace(path: str | Path) -> tuple[list[TraceJob], CleaningReport]:
    report = CleaningReport()
    seen: set[tuple[str, ...]] = set()
    parsed: list[tuple[datetime, int, dict[str, str]]] = []
    with open(path, newline="", encoding="utf-8") as f:
        for line_no, row in enumerate(csv.DictReader(f), start=2):
            report.rows_read += 1
            key = tuple(v.strip() for v in row.values())
            if key in seen:
                report.duplicates_dropped += 1
                log.info("line %d dropped: exact duplicate", line_no)
                continue
            seen.add(key)
            try:
                ts = parse_time(row["submitted_at"])
                gpus = int(row["gpus"])
                est = int(row["estimated_minutes"])
                actual = int(row["actual_minutes"])
                Priority(row["priority"].strip())
                outcome = JobState(row["outcome"].strip())
                if not outcome.is_final or est <= 0 or actual <= 0 or not row["team"].strip():
                    raise ValueError("bad outcome, minutes or team")
            except (ValueError, KeyError) as e:
                report.rejected += 1
                log.warning("line %d rejected: %s", line_no, e)
                continue
            if not row["submitted_at"].strip().endswith("Z"):
                report.timezones_converted += 1
            if gpus not in ALLOWED_GPUS:
                bigger = [g for g in ALLOWED_GPUS if g > gpus]
                if gpus <= 0 or not bigger:
                    report.rejected += 1
                    log.warning("line %d rejected: %d GPUs does not fit any node", line_no, gpus)
                    continue
                log.info("line %d: %d GPUs rounded up to %d", line_no, gpus, bigger[0])
                report.gpus_rounded_up += 1
                row["gpus"] = str(bigger[0])
            parsed.append((ts, line_no, row))

    report.out_of_order = sum(1 for a, b in zip(parsed, parsed[1:], strict=False) if b[0] < a[0])
    parsed.sort(key=lambda p: (p[0], p[1]))
    if not parsed:
        return [], report
    t0 = parsed[0][0]
    report.start_utc = t0.isoformat()
    jobs = [
        TraceJob(
            row=line_no,
            t=int((ts - t0).total_seconds()),
            team=row["team"].strip(),
            gpus=int(row["gpus"]),
            estimated_minutes=int(row["estimated_minutes"]),
            actual_minutes=int(row["actual_minutes"]),
            priority=row["priority"].strip(),
            outcome=row["outcome"].strip(),
        )
        for ts, line_no, row in parsed
    ]
    return jobs, report


def percentile(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(math.ceil(p / 100 * len(ordered)) - 1, 0)]


def pct_on_time(waits_min: list[float], jobs: int) -> float | None:
    """% of all jobs that started within the target. A job that never started counts as late."""
    if not jobs:
        return None
    return 100 * sum(1 for w in waits_min if w <= START_TARGET_MIN) / jobs


def simulate(jobs: list[TraceJob], policy: Policy, seed: int = 42) -> dict:
    broker = Broker(policy=policy, seed=seed)
    for j in jobs:
        broker.clock.schedule(
            j.t,
            "arrive",
            {
                "team": j.team,
                "gpus": j.gpus,
                "estimated_minutes": j.estimated_minutes,
                "priority": j.priority,
                "idempotency_key": f"trace-line-{j.row}",
                "actual_minutes": j.actual_minutes,
                "outcome": j.outcome,
            },
        )
    broker.run_all()

    done = list(broker.jobs.values())
    unfinished = [j.job_id for j in done if not j.state.is_final]
    if unfinished:
        raise RuntimeError(f"replay ended with unfinished jobs: {unfinished[:5]}")

    def waits(sel) -> list[float]:
        return [j.wait_seconds() / 60 for j in done if sel(j) and j.wait_seconds() is not None]

    def stats(sel) -> dict:
        w = waits(sel)
        jobs_n = sum(1 for j in done if sel(j))
        return {
            "jobs": jobs_n,
            "started_within_10_min_pct": _r(pct_on_time(w, jobs_n)),
            "wait_p50_min": _r(percentile(w, 50)),
            "wait_p95_min": _r(percentile(w, 95)),
            "wait_max_min": _r(max(w) if w else None),
        }

    teams = sorted({j.team for j in done})
    cost = broker.cost_report()
    return {
        "policy": asdict(policy),
        "seed": seed,
        "sim_hours": round(broker.now() / 3600, 1),
        "total_cost": cost["total_cost"],
        "idle_cost": cost["idle_cost"],
        "gpu_hours": cost["gpu_hours"],
        "utilization": cost["utilization"],
        "overall": stats(lambda j: True),
        "by_priority": {p.value: stats(lambda j, p=p: j.priority is p) for p in Priority},
        "by_team": {
            t: stats(lambda j, t=t: j.team == t)
            | {k: cost["teams"][t][k] for k in ("gpu_hours", "idle_cost", "total_cost")}
            for t in teams
        },
        "counters": dict(sorted(broker.stats.items())),
    }


def _r(x: float | None) -> float | None:
    return None if x is None else round(x, 1)


def print_results(results: list[dict]) -> None:
    names = [r["policy"]["name"] for r in results]
    w = max(14, *(len(n) for n in names))

    def row(label: str, values: list) -> None:
        print(f"  {label:<28}" + "".join(f"{_fmt(v):>{w + 2}}" for v in values))

    print("\nPolicy comparison")
    row("", names)
    row("total cost ($)", [r["total_cost"] for r in results])
    row("idle cost ($)", [r["idle_cost"] for r in results])
    row("GPU-hours used", [r["gpu_hours"] for r in results])
    row("GPU utilization", [r["utilization"] for r in results])
    row(
        "started within 10 min (%)",
        [r["overall"]["started_within_10_min_pct"] for r in results],
    )
    row("wait p50 (min)", [r["overall"]["wait_p50_min"] for r in results])
    row("wait p95 (min)", [r["overall"]["wait_p95_min"] for r in results])
    row("wait max (min)", [r["overall"]["wait_max_min"] for r in results])
    for p in ("high", "normal", "low"):
        row(f"wait p95, {p} (min)", [r["by_priority"][p]["wait_p95_min"] for r in results])
    for key in ("nodes_launched", "launch_capacity_errors", "nodes_failed", "nodes_preempted"):
        row(key.replace("_", " "), [r["counters"].get(key, 0) for r in results])
    row("jobs requeued", [r["counters"].get("jobs_requeued", 0) for r in results])

    for r in results:
        print(f"\nPer team, policy {r['policy']['name']}")
        print(
            f"  {'team':<10}{'jobs':>6}{'p50 min':>10}{'p95 min':>10}{'max min':>10}"
            f"{'<=10min %':>11}{'GPU-hours':>11}{'idle $':>10}{'total $':>10}"
        )
        for team, s in r["by_team"].items():
            print(
                f"  {team:<10}{s['jobs']:>6}{_fmt(s['wait_p50_min']):>10}"
                f"{_fmt(s['wait_p95_min']):>10}{_fmt(s['wait_max_min']):>10}"
                f"{_fmt(s['started_within_10_min_pct']):>11}"
                f"{_fmt(s['gpu_hours']):>11}{_fmt(s['idle_cost']):>10}{_fmt(s['total_cost']):>10}"
            )


def _fmt(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:,.2f}" if abs(v) >= 1 or v == 0 else f"{v:.3f}"
    return str(v)


POLICIES = {
    "fair": Policy(name="fair"),
    "fifo": Policy(name="fifo", fifo=True, aging_minutes=0),
    "spot-for-low": Policy(name="spot-for-low", spot_for_low=True),  # optional extra
}
COMPARED = ["fair", "fifo"]


def main(argv: list[str] | None = None) -> list[dict]:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("path", nargs="?", default="data/01a_trace.csv")
    ap.add_argument("--policy", choices=[*POLICIES, "both"], default="both")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--idle-minutes", type=int, default=5)
    ap.add_argument("--json", help="also write the results to this file")
    ap.add_argument("-v", "--verbose", action="store_true", help="log every broker decision")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("broker").setLevel(logging.INFO if args.verbose else logging.WARNING + 1)

    jobs, report = load_trace(args.path)
    print(f"\nTrace {args.path} (starts {report.start_utc})")
    for line in report.lines():
        print(f"  {line}")
    print(f"  jobs replayed        {len(jobs)}")

    chosen = COMPARED if args.policy == "both" else [args.policy]
    results = []
    for name in chosen:
        p = POLICIES[name]
        policy = Policy(**(asdict(p) | {"idle_minutes": args.idle_minutes}))
        results.append(simulate(jobs, policy, seed=args.seed))
    print_results(results)

    if args.json:
        Path(args.json).parent.mkdir(parents=True, exist_ok=True)
        out = {"trace": args.path, "cleaning": asdict(report), "results": results}
        Path(args.json).write_text(json.dumps(out, indent=2))
        print(f"\nwrote {args.json}")
    return results


if __name__ == "__main__":
    main()
