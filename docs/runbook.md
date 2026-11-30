# Job Broker runbook

For whoever runs the broker day to day: how to start it, what the API does, what to
watch, and what to do when something goes wrong.

## Run it

| How | Command |
|---|---|
| Docker (normal way) | `docker compose up -d --build` |
| Local | `uvicorn broker.api:app --port 8000` |
| Check it is up | `curl localhost:8000/healthz` returns `{"status":"ok"}` |

State lives in SQLite at `BROKER_DB_PATH`. In Docker that is `/data/broker.db` on the
`broker-data` volume, so it survives container restarts and rebuilds.

## Settings

All settings come from environment variables. There are no secrets.

| Variable | Default | Meaning |
|---|---|---|
| `BROKER_DB_PATH` | `broker.db` (`/data/broker.db` in Docker) | SQLite file. `:memory:` keeps nothing. |
| `BROKER_IDLE_MINUTES` | `5` | Terminate a node after this long with no jobs. |
| `BROKER_SPOT_FOR_LOW` | `false` | Run low-priority jobs on interruptible nodes (35% of the price). |
| `BROKER_AGING_MINUTES` | `60` | Each this many minutes of waiting raises a job one priority level. `0` turns aging off. |
| `BROKER_SEED` | `42` | Seed for the fake provider. Only used when the database is new. |
| `BROKER_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`. |

Settings are read at start. Changing a policy setting and restarting keeps all jobs and
nodes; the new policy applies from then on.

## API

All times are simulated seconds since the broker's database was created. The clock only
moves on `POST /sim/advance`. Interactive docs are at `/docs`. Request and response
examples are in [plan/06-api.md](plan/06-api.md).

| Call | What it does |
|---|---|
| `POST /jobs` | Submit `{team, gpus (1/2/4/8), estimated_minutes, priority (low/normal/high)}`. 201 = new job. Send an idempotency key (`idempotency_key` field or `Idempotency-Key` header): a retry with the same key returns the same job with 200. The same key with different parameters returns 409. |
| `GET /jobs?team=&state=` | List jobs, optionally filtered. |
| `GET /jobs/{id}` | One job: state, node, attempts, wait time. |
| `POST /jobs/{id}/cancel` | Cancel a queued or running job. Cancelling a finished job changes nothing. |
| `GET /queue` | Waiting jobs in the order the scheduler will try them, with `effective_priority` after aging. |
| `GET /nodes?include_closed=` | Nodes with their owner team, state, free GPUs (for that team only), jobs and cost so far. |
| `GET /cost?from=&to=` | GPU-hours, direct, idle and total cost per team for a window, plus utilization. Each team pays the full bill for its own nodes. |
| `POST /sim/advance?minutes=` | Move the simulated clock forward (1 to 10080 minutes). |
| `GET /sim` | Clock, job counts by state, alive nodes, total cost, counters. |

For testing, `simulate_actual_minutes` and `simulate_outcome` on `POST /jobs` set how
long the job really runs and how it ends.

## What to watch

`GET /sim` returns `counters`, and every decision is logged with `key=value` fields.

| Signal | Normal | Act when |
|---|---|---|
| `alive_nodes` | under 10 | At 10 for a long time with a growing queue: the quota is the bottleneck. Raise the quota with the provider. |
| `GET /queue` length and oldest `submitted_at` | short, minutes old | Jobs waiting over an hour outside a known burst. |
| `launch_capacity_errors`, `launch_blocked_until` | a few per day | `launch_blocked_until` keeps moving forward: the provider has a long outage. See below. |
| `nodes_failed` | about 3% of `nodes_launched` | Much higher: the provider has a problem with that node type. |
| `jobs_requeued` | low, spot only | High: interruptible nodes are being taken back often. Turn `BROKER_SPOT_FOR_LOW` off. |
| `utilization` in `/cost` | about 0.65 | Below 0.5: check each team's `idle_cost`. Its nodes are idle or half empty. Lower `BROKER_IDLE_MINUTES`. |

Log lines to look for: `launch failed`, `node lost`, `job requeued`, `preemption notice`.

## When things go wrong

**The provider has no capacity (`CapacityUnavailable`).** The broker backs off by
itself: it waits 1, 2, 4, 8, then 10 minutes between launch attempts, and goes back to
normal after the first launch that succeeds. Jobs stay queued; nothing is lost. Nothing
to do unless the outage lasts hours. In that case, tell the teams, since their waits will grow.

**A node never becomes ready.** The provider reports it failed after 15 minutes. The
broker drops it and launches another for the waiting jobs. Each dud costs 15 minutes of
that node's price, shown as `idle_cost` for the team it was launched for.

**An interruptible node is taken back.** On the 2-minute notice the broker stops placing
jobs there. When the node goes, its jobs go back in the queue and start again from
scratch (`attempts` goes up). Only low-priority jobs run there.

**A job waits while another team's node has free GPUs.** This is correct: teams never
share a node. If all 10 nodes are in use, the job waits for a slot. **Known limit:** a
busy team can keep reusing its nodes, so another team may wait a long time. Aging does
not fix this. Ask the busy team to cancel some waiting jobs, so a node goes idle and
its slot is freed, or raise the quota with the provider.

**The broker crashes or is restarted.** Just start it again. The last saved state is
loaded, including simulated time, pending events and the provider's nodes. Time
continues from where it stopped, and the same nodes are still alive and billing. Clients can safely resend submits with the same idempotency key. The log line
`state restored now=... jobs=... nodes=... events=...` confirms the load.

**The database is corrupt or must be reset.** Stop the broker, then move the file
away (do not delete it, it is the cost record): `mv broker.db broker.db.bad`. Start
again with an empty database. Jobs and cost history from before are then only in the old
file. Nodes that were alive are not known to the new broker; with the real cloud you would
terminate them by hand.

**Backups.** Copy the database while the broker runs with
`sqlite3 /data/broker.db ".backup /backup/broker-$(date +%F).db"`. It is safe with WAL mode.

## Replay and policy check

`python -m replay.run_trace data/01a_trace.csv` cleans the trace, replays it under the
fair and FIFO policies. It prints p50/p95/max wait, % of jobs started within
10 minutes, GPU-hours, idle and total cost per team, plus overall totals. Use
`--policy spot-for-low` to see the effect of interruptible nodes. Run it before changing a policy setting:

```bash
python -m replay.run_trace data/01a_trace.csv --idle-minutes 10 --json out/idle10.json
python -m replay.run_trace data/01a_trace.csv --seed 3 -v   # -v logs every decision
```

Every dropped, changed or rejected trace row is logged with its line number.

## Limits

- One broker process. SQLite is the single source of truth, so do not run two replicas
  against the same file.
- The 8-GPU node is the largest, so jobs over 8 GPUs are rejected.
- Preempted jobs restart from zero; there is no checkpointing.
