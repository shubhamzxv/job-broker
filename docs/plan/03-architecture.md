# 3. Architecture

## Overview

```mermaid
flowchart LR
    Client[Teams / operators] --> API[api.py]
    Trace[Trace CSV] --> Replay[run_trace.py]
    API --> Broker[broker.py]
    Replay --> Broker
    Broker --> Clock[clock.py]
    Broker --> Provider[provider.py]
    Broker --> Store[store.py]
    Store --> DB[(SQLite)]
```

| Part | Responsibility |
|---|---|
| `api.py`, `config.py` | HTTP requests and settings. No scheduling logic. |
| `broker.py` | Queue, placement, node launches and shutdown, costs, saving and loading state |
| `models.py` | Job data and valid state changes |
| `clock.py` | Simulated time and the event queue |
| `provider.py` | Fake cloud: boot times, failures, quota and billing |
| `store.py` | Saves and loads state in SQLite. Replay runs without it. |
| `run_trace.py` | Cleans the trace, replays it and compares fair with FIFO |

## How a job runs

1. `submit` checks the idempotency key and queues the job.
2. The scheduler sorts the queue by priority (with aging), team usage, then age.
3. Each job goes to its team's ready node with the least free space that still fits it.
4. Jobs that fit nowhere are matched to their team's booting nodes. The rest trigger
   launches, sized for that team's waiting jobs. When 3 or fewer of the 10 node slots
   are left, only 8-GPU nodes are launched.
5. If the quota is full, an idle node is closed to free a slot. If there is no idle
   node, the job waits.
6. When a job ends or a node becomes ready, the scheduler runs again.

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    queued --> cancelled
    running --> succeeded
    running --> failed
    running --> cancelled
    running --> queued: node lost
```

## Main decisions

| Decision | Reason | Trade-off |
|---|---|---|
| **One team per node, until it closes** | One team's data never shares a machine with another team's job. An empty node may still hold data, so it is closed, not passed on. | More unused GPUs. If one team keeps all 10 nodes busy, other teams have to wait. |
| **The node's owner pays its whole bill** | Finance asked who is accountable. Only the owner can use the node, so other teams should not pay for it. | Owners also pay for failed launches and for larger nodes launched near the quota. |
| **High priority never stops running jobs** | There are no checkpoints, so stopping a job wastes its work. | Urgent jobs may have to wait. |
| **The scheduler never sees actual run times** | They are not known when a real job starts. `actual_minutes` only sets the end event. Best-fit placement does not need the estimate either. | Cannot plan around when jobs will finish. |
| **Idle nodes close after 5 minutes** | Keeping idle nodes longer costs more. The replay measures whether it helps more jobs start within 10 minutes. | Some jobs wait for a new node to boot. |
| **FIFO as the second policy** | It is a simple baseline that changes only the queue order. | Does not compare launch or idle rules. |
| **SQLite and one broker process** | Simple and transactional. | Does not scale to several replicas. |

The API has no login, so the single-team rule relies on each request giving the correct team.

## Cost

- **GPU-hours:** GPUs used by jobs x hours run, including failed, cancelled and
  preempted runs.
- **Direct cost:** the part of the node price used by those jobs.
- **Idle cost:** the rest of the bill: boot time, idle time, unused GPUs, failed nodes
  and the 10-minute minimum.
- **Total cost:** direct cost + idle cost. Team totals add up to the provider bill,
  apart from rounding.

## Restart

After each operation that changes state, one transaction saves:

- simulated time and pending events
- jobs, idempotency keys, run records and counters
- every provider node, with its owner, timings and price
- the provider's random state and outage end time, and the launch retry state

Time does not move while the broker is off. After a restart, it continues from where
it stopped. The same nodes are alive, and billing continues as time moves forward.

If the broker crashes before a save, everything goes back to the last save together.
Clients can safely resend a submit with the same key. If `POST /sim/advance` gets no
reply, check `now` with `GET /sim` before retrying.
