# Job Broker

A small service that accepts ML jobs from teams, places them on cloud GPU nodes,
starts and stops nodes to control cost, and reports GPU-hours and cost per team.
Each node only ever runs one team's jobs.
Everything runs on a **simulated clock**, so a week of traffic replays in seconds.

## Quick start

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[dev]"

make test        # run tests
make lint        # ruff
make run         # API on http://localhost:8000  (docs at /docs)
make replay      # replay data/01a_trace.csv and compare two policies
```

Without `make` (e.g. on Windows): `pytest -q`, `ruff check .`,
`uvicorn broker.api:app --reload --port 8000`, `python -m replay.run_trace data/01a_trace.csv`.

With Docker:

```bash
docker compose up --build
curl localhost:8000/healthz
```

Try it (times are simulated; nothing happens until you advance the clock):

```bash
curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: train-42' \
     -d '{"team": "nlp", "gpus": 4, "estimated_minutes": 60, "priority": "high"}'
curl -X POST 'localhost:8000/sim/advance?minutes=15'
curl localhost:8000/nodes
curl -X POST 'localhost:8000/sim/advance?minutes=90'
curl localhost:8000/cost
```

The API guide is in [docs/plan/06-api.md](docs/plan/06-api.md), the design is in
[docs/plan/03-architecture.md](docs/plan/03-architecture.md), and day-to-day operation is in
[docs/runbook.md](docs/runbook.md).

## Layout

```
broker/
  config.py     settings from environment variables
  clock.py      simulated clock + event queue (snapshot/restore for restarts)
  provider.py   fake cloud provider (slow starts, duds, burst outages, billing)
  models.py     Job, priorities, lifecycle state machine
  broker.py     queue, one-team nodes, placement, launches, idle reaper, costs
  store.py      SQLite snapshots for restart safety
  api.py        FastAPI app
replay/         trace cleaning, replay and policy comparison
tests/          pytest (unit, API, restart, full-trace replay)
data/           01a_trace.csv (synthetic, from the exercise)
docs/           plan (requirements, cases, architecture, setup, API) and runbook
```

## Status

| # | Requirement | How |
|---|---|---|
| 1 | Submit job (idempotent) | `POST /jobs`; key from body or `Idempotency-Key` header, scoped per team. Same key + same job returns the original (200); same key + different job is 409. Survives restarts. |
| 2 | Scheduling | Best-fit packing onto ready nodes **owned by the same team**. Jobs that fit nowhere (counting their team's booting nodes) trigger launches sized for that team's waiting jobs. `CapacityUnavailable` backs off 1, 2, 4, 8, 10 min. The scheduler never sees the actual run time. |
| 3 | Idle reaper | A node with no jobs for `BROKER_IDLE_MINUTES` (5) is terminated, but never before its paid 10-minute minimum is used up. At the 10-node quota an idle node is given back at once if a waiting job needs a different node. |
| 4 | Job lifecycle | queued → running → succeeded / failed / cancelled; running → queued when a node is preempted. Stale end events from an earlier run are ignored. |
| 5 | Priority and fairness | Queue order: priority, then the team with the fewest GPUs running, then oldest first. High priority goes first in the queue but never stops running jobs. Aging lifts a job one level per hour of waiting. Known limit: a team that keeps all 10 nodes busy can block other teams (see below). |
| 6 | Cost report | `GET /cost?from=&to=` gives GPU-hours, direct, idle and total cost per team. The node's owner pays its whole bill, including boot time, idle time, unused GPUs, failed nodes and the minimum. Team totals add up to the provider bill, apart from rounding. |
| 7 | Restart safety | After every operation that changes it, the whole state is saved in one SQLite transaction: simulated time, pending events, jobs, run segments, provider nodes and their owners, and the provider's random state. Time continues from where it stopped, and nodes are still alive and billing. Tests check this, and that a run with five restarts matches a run with none. |
| 8 | Trace replay | `make replay`: cleans the trace and compares fair with FIFO. It prints p50/p95/max wait, % of jobs started within 10 minutes, GPU-hours, idle and total cost per team, plus overall totals. |
| 9 | Security | A node belongs to one team from launch until it closes, even when empty. No other team's jobs ever run on it. |
| 10 | HTTP API | Documented with examples in [docs/plan/06-api.md](docs/plan/06-api.md). |
| - | Packaging / CI | Dockerfile, compose, GitHub Actions (lint, tests on 3.10 and 3.12, container smoke test). |

## Replay results

`python -m replay.run_trace data/01a_trace.csv` (seed 42, idle 5 min).
Trace cleaning: 494 rows read, 13 exact duplicates dropped, 15 timezones converted
to UTC, 1 row with 3 GPUs rounded up to 4, 1 row with 16 GPUs rejected; 480 jobs replayed.

| | fair | FIFO |
|---|---:|---:|
| total cost | $3,481 | $3,492 |
| idle cost (included in the total) | $1,235 | $1,246 |
| GPU-hours used by jobs | 2,097 | 2,097 |
| **jobs started within 10 min** | **67.5%** | **69.0%** |
| wait p50 / p95 / max (min) | 6.5 / 89.1 / 99.7 | 6.0 / 67.8 / 82.0 |

Per team, fair:

| Team | Started within 10 min | Wait p50 / p95 / max (min) | GPU-hours | Idle cost | Total cost |
|---|---:|---:|---:|---:|---:|
| forecast | 96.9% | 0.0 / 8.0 / 22.0 | 167.6 | $214 | $393 |
| nlp | 90.1% | 3.5 / 23.0 / 34.5 | 369.3 | $261 | $658 |
| platform | 91.7% | 0.0 / 11.0 / 12.0 | 192.9 | $371 | $581 |
| speech | 92.9% | 6.0 / 16.0 / 64.1 | 985.6 | $103 | $1,153 |
| vision | 45.1% | 30.9 / 95.0 / 99.7 | 381.4 | $285 | $696 |

Per team, FIFO:

| Team | Started within 10 min | Wait p50 / p95 / max (min) | GPU-hours | Idle cost | Total cost |
|---|---:|---:|---:|---:|---:|
| forecast | 96.9% | 0.0 / 8.0 / 22.0 | 167.6 | $214 | $393 |
| nlp | 91.4% | 3.5 / 23.0 / 34.5 | 369.3 | $261 | $658 |
| platform | 87.5% | 0.0 / 60.0 / 61.0 | 192.9 | $371 | $581 |
| speech | 92.9% | 6.0 / 16.0 / 37.0 | 985.6 | $103 | $1,153 |
| vision | 47.8% | 25.2 / 74.2 / 82.0 | 381.4 | $296 | $707 |

The averages below are over seeds 42 and 1-4.

**Starting within 10 minutes, against cost.** With fair scheduling, at least 90% of
jobs start within 10 minutes for every team except vision. Vision is at 45%; it sends
about 170 one-GPU jobs in one burst around hour 52. Keeping idle nodes for longer
(`--idle-minutes`) helps only a little:

| Idle nodes kept for | Started within 10 min | Total cost |
|---|---:|---:|
| **5 min (default)** | **67.9%** | **$3,455** |
| 15 min | 67.7% | $3,619 (+5%) |
| 30 min | 69.4% | $3,774 (+9%) |
| 60 min | 70.2% | $4,151 (+20%) |

Paying 20% more adds only 2.3 percentage points overall, and vision only goes from 45%
to 48%. So the default stays at 5 minutes, and 10 minutes is a target that is measured,
not a promise.

**Fair against FIFO.** Fair scheduling protects the small platform team: its p95 wait is
25 minutes, against 64 with FIFO. It varies by seed, though: with seed 3 it is 74 minutes
with fair and 69 with FIFO. Vision waits longer with fair, so the overall p95 is worse:
80 minutes against 73. Both start about 67-68% of jobs within 10 minutes, and cost is
about the same.

**Other measured choices:**
- **One team per node** raised cost 14%, from $3,036 to $3,455. Overall p95 wait went
  from 78 to 80 minutes, and high-priority p95 from 10 to 22 minutes. This is the price
  of the security rule.
- **Only 8-GPU nodes when 3 or fewer slots are left** cuts the overall p95 wait from 160
  to 80 minutes, and raises starts within 10 minutes from 60% to 68%. It costs 15% more
  ($2,992 to $3,455). The node's owner pays for its unused GPUs.
- **Interruptible nodes for low-priority jobs** (`--policy spot-for-low`) cost about 6%
  less ($3,252 against $3,455), with about the same share of jobs started within 10
  minutes (68%).

**Known limit.** Nodes are not shared between teams. In a test where one team kept all
10 nodes busy, another team's job had not started after 12 hours.

**Bug fixed.** `terminate_node` on an interruptible node did nothing, because its future
`preempt_at` counted as "already ended". Idle interruptible nodes kept billing for days,
and looked 30% *more* expensive than normal nodes. There is now a test for this.

## Assumptions

- Time is integer seconds of simulated time. The provider never reads the real clock.
- A node that never becomes ready (about 3%) is billed from launch until the provider
  reports the failure at 15 minutes (10-minute minimum applies).
- `CapacityUnavailable` is modelled as outages: once one starts, every launch fails for
  10-40 simulated minutes.
- Interruptible node lifetime, counted from when the node is ready, is exponential with rate
  0.05/hour (about 5% of node-hours lost).
- The broker learns about nodes by polling `describe` every 30 s, so it notices a ready node
  up to 30 s late. Preemption comes with a 2-minute notice; the broker then stops placing
  jobs on that node. A preempted job starts again from scratch (no checkpoints).
- A job runs for `actual_minutes` (trace) or `estimated_minutes` (API) and ends with the trace's
  outcome. A trace job marked `cancelled` is treated as cancelled by its owner after running
  `actual_minutes`. Failed jobs are not retried by the broker.
- A job runs on one node, so 8 GPUs is the largest job. Trace rows asking for 3 GPUs are rounded
  up to 4; rows asking for 16 are rejected and logged.
- Only exact duplicate rows are dropped. Two identical jobs submitted at the same minute are
  assumed to be a double submit, since the trace has no job id.
- Idempotency keys are scoped per team: two teams may use the same key.
- Only low-priority jobs go on interruptible nodes (when `BROKER_SPOT_FOR_LOW` is on).
  Low jobs may also use spare space on their own team's on-demand nodes. Normal and high jobs never use
  interruptible nodes.
- Wait time is from submit to the *first* start, so a preempted job's restart does not count
  as a new wait.
- A node belongs to one team from launch until it closes. It is never passed to another
  team, even when empty, because the last job's data may still be on it.
- The node's owner pays its idle cost. Finance asked who is accountable, and only the
  owner's jobs can use the node. The downside is that teams also pay for failed nodes
  and for the larger nodes launched near the quota.
- High priority goes first in the queue but never stops running jobs. Jobs have no
  checkpoints, so stopping one would waste its work.
- The scheduler never sees `actual_minutes`; it only sets when a job ends. The scheduler
  may use `estimated_minutes`, but currently has no rule that needs it.
- Simulated time stops while the broker is off. After a restart, time continues from
  where it stopped, and the same nodes are still alive and billing.
- The API has no login, so the team name in each request is trusted.
- The API runs one broker in one process. SQLite is the source of truth; running several
  replicas would need a real database and leader election.

## Start and finish time

I started at 7:00 a.m. and finished at 10:20 a.m.

## Hours worked

I worked approximately 2 hours and 30 minutes. I spent most of that time planning
the project and understanding the requirements.

## AI tools used

I used Claude to plan the project, create test cases, review the code, and help
with fixes.
