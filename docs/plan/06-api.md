# 6. HTTP API

Base URL: `http://localhost:8000`. Requests and responses use JSON. With the API
running, interactive docs are at `/docs`.

## Rules for all calls

- **Time is simulated.** Every time value is in seconds since the database was created.
  Time moves only when you call `POST /sim/advance`. Submitting a job can launch a node,
  but the node does not become ready until you advance time.
- There is no login. Authentication is out of scope, so `team` is trusted as sent. Run
  the API only on a trusted network.

| Error code | Meaning | Body |
|---|---|---|
| 404 | No job with that ID | `{"detail": "no job job-999999"}` |
| 409 | Idempotency key already used for a different job | `{"detail": "idempotency key ..."}` |
| 422 | Invalid input | `{"detail": ...}`: a message, or a list with one entry per invalid field |

## Endpoints

| Task | Method and path | Request | Success response |
|---|---|---|---|
| Submit a job | `POST /jobs` | Job body, optional `Idempotency-Key` header | 201 and the new [job](#job); 200 and the original job for a repeat |
| Get a job | `GET /jobs/{job_id}` | - | 200, [job](#job) |
| List jobs | `GET /jobs` | Optional query: `team`, `state` | 200, list of [jobs](#job) |
| Cancel a job | `POST /jobs/{job_id}/cancel` | No body | 200, [job](#job) |
| List the queue | `GET /queue` | - | 200, waiting [jobs](#job) in scheduling order, each with a `position` |
| List nodes | `GET /nodes` | Optional query: `include_closed` (default `false`) | 200, list of [nodes](#node) |
| Get the cost report | `GET /cost` | Optional query: `from`, `to`, in simulated seconds | 200, [cost report](#cost-report) |
| Move time forward | `POST /sim/advance` | Required query: `minutes` (1-10080) | 200, `{"now": 900, "events_handled": 30}` |
| Get a summary | `GET /sim` | - | 200, [summary](#summary) |
| Health check | `GET /healthz` | - | 200, `{"status": "ok"}` |
| Get the version | `GET /version` | - | 200, `{"version": "0.1.0", "idle_minutes": 5}` |

## Submit a job

| Field | Required | Values |
|---|---|---|
| `team` | Yes | 1-64 characters |
| `gpus` | Yes | 1, 2, 4 or 8 |
| `estimated_minutes` | Yes | 1-10080. The expected run time. The scheduler may use it, but currently has no rule that needs it. It sets when the job ends if no actual time is given. |
| `priority` | No | `low`, `normal` (default) or `high` |
| `idempotency_key` | No | 1-128 characters. Used instead of the header if both are sent. |
| `simulate_actual_minutes` | No | 1-10080. How long the job really runs (default: the estimate). It only sets when the job ends; the scheduler never sees it. |
| `simulate_outcome` | No | `succeeded` (default), `failed` or `cancelled`. The job gets this result when its run ends. |

**Idempotency:** keys belong to a team, so two teams can use the same key. A repeat
matches if it has the same `gpus`, `estimated_minutes` and `priority`. The
`simulate_` fields are not compared. Keys still work after a restart.

**Priority:** high-priority jobs go first in the queue but never stop running jobs.
Waiting jobs move up one level per hour by default.

```bash
curl -X POST localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: train-42' \
  -d '{"team": "nlp", "gpus": 4, "estimated_minutes": 60, "priority": "high"}'
```

### Job

The response to the request above (201):

```json
{
  "job_id": "job-000001",
  "team": "nlp",
  "gpus": 4,
  "estimated_minutes": 60,
  "priority": "high",
  "effective_priority": 2,
  "state": "queued",
  "node_id": null,
  "attempts": 0,
  "idempotency_key": "train-42",
  "submitted_at": 0,
  "started_at": null,
  "finished_at": null,
  "wait_seconds": null
}
```

- Sending the same request again returns this job with 200. Changing `gpus` to 8 but
  keeping the key returns 409.
- `state` is `queued`, `running`, `succeeded`, `failed` or `cancelled`.
- `effective_priority` is the level after aging: 0 low, 1 normal, 2 high. It is `null`
  once the job leaves the queue.
- `wait_seconds` is the time from submit to the **first** start.
- `attempts` goes up each time the job starts. It can be more than 1 if a node is lost.

## Cancel a job

This works for queued and running jobs. A running job's GPUs are freed, but the time it
used still counts toward cost. Cancelling a finished job changes nothing and returns
200, so check `state` in the response.

```bash
curl -X POST localhost:8000/jobs/job-000001/cancel
```

## Move time forward

This handles every event up to the new time, such as nodes becoming ready and jobs
ending. Each call moves time again, so a repeated call is not ignored.

```bash
curl -X POST 'localhost:8000/sim/advance?minutes=15'
```

```json
{"now": 900, "events_handled": 30}
```

## List nodes

```bash
curl localhost:8000/nodes
```

### Node

This is the result at 15 minutes, with a new database and the default seed (42). The
first node never became ready, so the broker has just launched this replacement:

```json
[
  {
    "node_id": "node-00002",
    "team": "nlp",
    "node_type": "gpu-m",
    "state": "pending",
    "interruptible": false,
    "draining": false,
    "gpus": 4,
    "free_gpus": 4,
    "jobs": [],
    "price_per_hour": 4.5,
    "launched_at": 900,
    "idle_since": null,
    "cost_so_far": 0.75
  }
]
```

- `team` owns the node until it is closed. Only that team's jobs run on it, and that
  team pays its whole bill. Free GPUs are available only to that team.
- `state` is `pending`, `ready`, `failed`, `preempted` or `terminated`.
- `draining` is true after the provider's 2-minute notice. The node gets no new jobs.
- `cost_so_far` includes the 10-minute minimum.

## Get the cost report

Without `from` and `to`, the report covers all time up to now. A `to` in the future is
treated as now. If `to` is before `from`, the API returns 422.

```bash
curl localhost:8000/cost
curl 'localhost:8000/cost?from=0&to=3600'
```

### Cost report

This is the first call, after advancing another 90 minutes:

```json
{
  "from": 0,
  "to": 6300,
  "gpu_hours": 4.0,
  "direct_cost": 4.5,
  "idle_cost": 2.06,
  "total_cost": 6.56,
  "utilization": 0.686,
  "teams": {
    "nlp": {
      "jobs_submitted": 1,
      "gpu_hours": 4.0,
      "direct_cost": 4.5,
      "idle_cost": 2.06,
      "total_cost": 6.56
    }
  }
}
```

| Field | Meaning |
|---|---|
| `gpu_hours` | GPUs used by jobs x hours run. Includes failed, cancelled and preempted runs. |
| `direct_cost` | The part of the node price used by those jobs |
| `idle_cost` | The rest of the team's own node bills: boot time, idle time, unused GPUs, failed nodes and the 10-minute minimum |
| `total_cost` | The full bill for the team's nodes. Team totals add up to the provider bill, apart from rounding. |
| `utilization` | `direct_cost / total_cost`, or `null` if nothing was billed |
| `jobs_submitted` | Jobs the team submitted in the window |

Here, `nlp` pays $4.50 for its job and $2.06 in idle cost. The idle cost includes the
first node, which never became ready.

## Get a summary

```bash
curl localhost:8000/sim
```

### Summary

```json
{
  "now": 6300,
  "jobs": {"succeeded": 1},
  "alive_nodes": 0,
  "launch_blocked_until": null,
  "total_cost": 6.56,
  "counters": {"nodes_launched": 2, "nodes_failed": 1, "nodes_reaped_idle": 1},
  "policy": {
    "name": "fair",
    "idle_minutes": 5,
    "spot_for_low": false,
    "aging_minutes": 60,
    "fifo": false
  }
}
```

`launch_blocked_until` is when the broker will next try to launch a node after a
provider outage. A counter appears only once its event has happened. FIFO can be used
only in the trace replay; the API always uses fair scheduling.
