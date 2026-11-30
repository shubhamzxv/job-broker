# 2. Use cases and edge cases

Each case maps to a requirement in [01-requirements.md](01-requirements.md). The test
files are added with the features they test.

## Main use cases

| ID | Case | Expected result | Req. | Test file |
|---|---|---|---|---|
| U1 | A team submits a job | It is queued, starts when a node is ready, then finishes | R1, R2, R4 | `test_broker.py` |
| U2 | A team cancels a job | A queued or running job is cancelled and its GPUs are freed | R4 | `test_broker.py` |
| U3 | Finance asks for costs | They get GPU-hours, direct, idle and total cost per team | R6 | `test_broker.py`, `test_api.py` |
| U4 | An operator compares fair and FIFO | They get waits, % started within 10 min and costs for both | R8 | `test_replay.py` |

## Edge cases

| ID | Case | Expected result | Req. | Test file |
|---|---|---|---|---|
| E1 | A key is used again | Same job: the original is returned. Different job: refused. | R1 | `test_broker.py`, `test_api.py` |
| E2 | Invalid GPU count, duration, team or priority | Refused | R1 | `test_broker.py`, `test_api.py` |
| E3 | Team B's job is waiting and team A's node has free GPUs | **It never runs on team A's node**, even if the node is empty | R9 | `test_broker.py` |
| E4 | Two teams' small jobs are waiting together | Each team gets its own node | R9 | `test_broker.py` |
| E5 | Provider has no capacity | Retries after 1, 2, 4, 8, then 10 minutes | R2 | `test_broker.py` |
| E6 | Node never becomes ready | Marked failed after 15 minutes and replaced; its owner pays | R2, R6 | `test_broker.py` |
| E7 | More work than 10 nodes can hold | Never more than 10 alive; the rest wait | R2 | `test_broker.py` |
| E8 | Interruptible node is taken back | Its jobs go back to the queue and start again | R4 | `test_broker.py` |
| E9 | High-priority job arrives while every node is full | It goes first in the queue, but running jobs finish | R5 | `test_broker.py` |
| E10 | Low-priority job waits a long time | It moves up one level per hour, up to high | R5 | `test_broker.py` |
| E11 | Node is idle or only partly used | Its owner pays for the unused part | R6 | `test_broker.py` |
| E12 | Broker restarts several times | Same result as with no restart: time continues, and the same nodes stay alive and billing | R7 | `test_restart.py` |
| E13 | Client resends a job after a restart | The original job is returned | R1, R7 | `test_restart.py` |
| E14 | Trace has duplicates, mixed time zones, or rows asking for 3 or 16 GPUs | Duplicates are dropped, times become UTC, 3 GPUs become 4, and 16 is rejected; every change except time zone conversion is logged | R8 | `test_replay.py` |
| E15 | Trace row failed or was cancelled, or its estimate was wrong | It runs for `actual_minutes` and is counted; the scheduler never sees that time | R2, R8 | `test_replay.py`, `test_broker.py` |
