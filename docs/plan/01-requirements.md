# 1. Project requirements

## Goal

Accept ML jobs from several teams, place them on cloud GPU nodes, start and stop nodes
to control cost, and report GPU-hours and cost per team. Time is simulated, so a week
of traffic replays in seconds.


## Requirements

| ID | Requirement | Done when |
|---|---|---|
| R1 | Idempotent submit | Same team, key and job returns the original job. A different job with that key is refused. |
| R2 | Scheduling | Jobs are packed onto ready nodes **owned by the same team**. Jobs that fit nowhere trigger launches, with backoff when the provider has no capacity. The scheduler never sees the actual run time. |
| R3 | Idle reaper | An idle node is terminated after 5 minutes by default, but not before its paid 10-minute minimum ends, unless the quota needs the slot. |
| R4 | Job lifecycle | Only valid state changes are allowed. Jobs on a lost node go back to the queue. |
| R5 | Priority and fairness | Priority comes first, then the team using the fewest GPUs, then the oldest job. Waiting jobs move up one level per hour. **High priority goes first in the queue but never stops running jobs.** |
| R6 | Cost report | **GPU-hours and cost per team** for a time window. The node's owner pays its whole bill, with idle cost shown separately. |
| R7 | Restart safety | **Simulated time continues from where it stopped. The provider's nodes are still alive and billing.** No jobs are lost or duplicated. |
| R8 | Trace replay | For **fair** and **FIFO**, report p50/p95/max wait, **% of jobs started within 10 min**, GPU-hours and cost per team, plus total and idle cost. |
| R9 | Security | **A node belongs to one team from launch until it closes. Only that team's jobs run on it.** |
| R10 | HTTP API | Submit, get and cancel jobs; list the queue and nodes; get the cost report; move time forward. See [06-api.md](06-api.md). |

## Replay rules (R8)

- **Fair (default)** uses the queue order in R5. **FIFO** puts the oldest job first, with
  no priority, aging or team fairness. Everything else is the same.
- In both, a later job may start first if an earlier one does not fit on a free node.
- `actual_minutes` only sets when a job ends.
- Failed and cancelled rows also run for `actual_minutes`. They count toward wait,
  GPU-hours and cost.
- Wait is the time from submit to first start.
- **% started within 10 min** = jobs with a wait of 10 minutes or less / all replayed
  jobs. It is compared with cost to weigh the ML engineers' "start within 10 minutes"
  against spending. It is a measurement, not a guarantee: a new node alone takes 4-8
  minutes to boot.

## Provider rules

| Rule | Value |
|---|---|
| Node types | `gpu-s`: 1 GPU, $1.00/h; `gpu-m`: 4 GPUs, $4.50/h; `gpu-l`: 8 GPUs, $8.50/h |
| Boot time | 4-8 minutes |
| Failed launches (duds) | About 3%, reported after 15 minutes and still billed |
| Capacity outages | 10-40 minutes; every launch fails during an outage |
| Quota | 10 nodes alive at once |
| Billing | Per second from launch, with a 10-minute minimum |
| Interruptible nodes | 35% of the normal price; can be taken back after a 2-minute notice |
| Interruptible node loss | About 5% of node-hours. When a node launches, its lifetime after becoming ready is drawn from an exponential distribution with a rate of 0.05 per hour (mean 20 hours), using the seeded random generator. The chance of losing a running node in any hour is about 4.9%, whatever its age. |

## Known limit

Teams do not share nodes. If one team keeps all 10 nodes busy, another team can wait
for as long as that continues.

## Out of scope

Real cloud calls, authentication, jobs across several nodes, checkpointing, and running
more than one broker replica.
