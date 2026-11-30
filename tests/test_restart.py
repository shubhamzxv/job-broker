"""Restart safety: a broker rebuilt from its database continues exactly as if
it had never stopped."""

import pytest

from broker.broker import Broker, job_to_dict
from broker.store import Store

MIN = 60

# (minute, team, gpus, estimated_minutes, priority)
WORKLOAD = [
    (0, "nlp", 4, 90, "normal"),
    (3, "vision", 1, 20, "high"),
    (5, "vision", 1, 25, "low"),
    (12, "speech", 8, 60, "normal"),
    (30, "nlp", 2, 45, "normal"),
    (31, "forecast", 1, 15, "low"),
    (70, "vision", 2, 30, "high"),
    (95, "speech", 4, 120, "normal"),
]


def drive(path: str, restart_at_minutes: set[int]) -> tuple[list[dict], float, dict]:
    broker = Broker(Store(path), seed=7)
    t = 0
    for i, (minute, team, gpus, est, prio) in enumerate(WORKLOAD):
        broker.advance((minute - t) * MIN)
        t = minute
        if minute in restart_at_minutes:
            broker.store.close()
            broker = Broker(Store(path), seed=999)  # seed must come from the db, not here
        broker.submit(team, gpus, est, priority=prio, idempotency_key=f"req-{i}")
    for _ in range(12):
        broker.advance(30 * MIN)
        if broker.now() // MIN in restart_at_minutes:
            broker.store.close()
            broker = Broker(Store(path), seed=999)
    jobs = [job_to_dict(j) for j in broker.jobs.values()]
    return jobs, broker.provider.total_cost(), broker.cost_report()


def test_restart_gives_the_same_result(tmp_path):
    straight = drive(str(tmp_path / "a.db"), set())
    restarted = drive(str(tmp_path / "b.db"), {12, 31, 95, 155, 305})
    assert straight == restarted
    assert all(j["state"] in ("succeeded", "failed", "cancelled") for j in straight[0])


def test_resubmit_after_restart_is_idempotent(tmp_path):
    path = str(tmp_path / "c.db")
    first = Broker(Store(path))
    job, _ = first.submit("nlp", 1, 30, idempotency_key="abc")
    first.store.close()
    second = Broker(Store(path))
    again, created = second.submit("nlp", 1, 30, idempotency_key="abc")
    assert not created and again.job_id == job.job_id
    assert len(second.jobs) == 1


def test_time_continues_and_nodes_keep_billing_after_restart(tmp_path):
    path = str(tmp_path / "d.db")
    calm = {"outage_start_prob": 0.0, "dud_rate": 0.0}
    first = Broker(Store(path), provider_kwargs=calm)
    job, _ = first.submit("nlp", 8, 120)
    first.advance(30 * MIN)
    before = first.node_view()
    nodes, cost = dict(first.provider.nodes), first.provider.total_cost()
    first.store.close()

    second = Broker(Store(path), provider_kwargs=calm)
    assert second.now() == 30 * MIN  # time does not reset or jump
    assert second.node_view() == before  # same nodes, owners and running jobs
    assert second.provider.nodes == nodes and second.provider.alive_count() == 1
    assert second.provider.total_cost() == cost

    second.advance(30 * MIN)
    assert second.provider.total_cost() == pytest.approx(cost + 8.50 / 2)  # gpu-l, half an hour
    assert second.stats["nodes_launched"] == 1
    assert second.get(job.job_id).attempts == 1
