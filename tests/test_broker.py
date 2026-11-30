import pytest

from broker.broker import Broker, IdempotencyConflict, Policy
from broker.models import JobState
from broker.provider import MAX_ALIVE_NODES, NodeState

MIN = 60


def calm(policy: Policy | None = None, **kw) -> Broker:
    """Broker on a provider with no outages and no duds."""
    return Broker(policy=policy, provider_kwargs={"outage_start_prob": 0.0, "dud_rate": 0.0, **kw})


def test_job_runs_once_node_is_ready_then_node_is_reaped():
    b = calm()
    job, created = b.submit("nlp", gpus=1, estimated_minutes=30)
    assert created and job.state is JobState.QUEUED
    [node] = b.node_view()
    assert node["node_type"] == "gpu-s" and node["state"] == "pending"

    b.advance(9 * MIN)  # boot takes 4-8 minutes, polled every 30 s
    assert job.state is JobState.RUNNING and job.node_id == node["node_id"]

    b.advance(30 * MIN)
    assert job.state is JobState.SUCCEEDED
    assert b.provider.describe(node["node_id"]) is NodeState.READY  # still inside idle window

    b.advance(6 * MIN)
    assert b.provider.describe(node["node_id"]) is NodeState.TERMINATED
    assert b.stats["nodes_reaped_idle"] == 1
    assert b.node_view() == []


def test_submit_is_idempotent_per_team_and_key():
    b = calm()
    a, created_a = b.submit("nlp", 2, 30, idempotency_key="k1")
    again, created_again = b.submit("nlp", 2, 30, idempotency_key="k1")
    other_team, _ = b.submit("vision", 2, 30, idempotency_key="k1")
    assert created_a and not created_again and again is a
    assert other_team.job_id != a.job_id
    with pytest.raises(IdempotencyConflict):
        b.submit("nlp", 4, 30, idempotency_key="k1")
    assert len(b.jobs) == 2


def test_invalid_jobs_are_rejected():
    b = calm()
    for bad in [dict(gpus=3), dict(gpus=16), dict(estimated_minutes=0), dict(team="  ")]:
        args = dict(team="nlp", gpus=1, estimated_minutes=10) | bad
        with pytest.raises(ValueError):
            b.submit(**args)
    assert b.jobs == {}


def test_small_jobs_are_packed_onto_a_free_node():
    b = calm()
    first, _ = b.submit("nlp", gpus=2, estimated_minutes=120)
    assert b.node_view()[0]["node_type"] == "gpu-m"  # 4 GPUs for a 2-GPU job
    b.advance(9 * MIN)
    second, _ = b.submit("nlp", gpus=2, estimated_minutes=60)
    assert second.state is JobState.RUNNING and second.node_id == first.node_id
    assert b.stats["nodes_launched"] == 1


def test_waiting_demand_is_grouped_into_one_launch():
    b = calm()
    b.submit("nlp", gpus=8, estimated_minutes=60)
    b.advance(9 * MIN)  # the gpu-l is busy now
    b.provider.outage_until = b.now() + 5 * MIN  # hold launches so jobs pile up
    for _ in range(3):
        b.submit("vision", gpus=2, estimated_minutes=30)
    b.advance(12 * MIN)  # outage ends, the backoff retry launches once
    launched = [n["node_type"] for n in b.node_view()]
    assert sorted(launched) == ["gpu-l", "gpu-l"]  # one 8-GPU node for 3 x 2 GPUs


def test_queue_order_priority_then_fairness_then_age():
    b = calm()
    b.provider.outage_until = 10**9  # nothing can launch: everything stays queued
    a1, _ = b.submit("alpha", 1, 10, priority="normal")
    a2, _ = b.submit("alpha", 1, 10, priority="normal")
    low, _ = b.submit("beta", 1, 10, priority="low")
    a3, _ = b.submit("alpha", 1, 10, priority="normal")
    b1, _ = b.submit("beta", 1, 10, priority="normal")
    high, _ = b.submit("gamma", 1, 10, priority="high")
    order = [j.job_id for j in b.queue()]
    # high first; among normal, beta gets a turn before alpha's 2nd and 3rd job
    assert order == [high.job_id, a1.job_id, b1.job_id, a2.job_id, a3.job_id, low.job_id]


def test_team_already_using_gpus_goes_after_a_team_using_none():
    b = calm()
    running, _ = b.submit("alpha", 1, 120)
    b.advance(9 * MIN)
    assert running.state is JobState.RUNNING

    b.provider.outage_until = 10**9
    alpha, _ = b.submit("alpha", 1, 10)
    beta, _ = b.submit("beta", 1, 10)
    assert b.queue() == [beta, alpha]  # alpha's job is older, but alpha is using a GPU


def test_aging_lifts_waiting_jobs():
    b = calm(Policy(aging_minutes=60))
    b.provider.outage_until = 10**9
    low, _ = b.submit("nlp", 1, 10, priority="low")
    assert b.effective_rank(low) == 0
    b.advance(61 * MIN)
    assert b.effective_rank(low) == 1
    b.advance(60 * MIN)
    assert b.effective_rank(low) == 2  # capped at high


def test_cancel_queued_and_running_jobs():
    b = calm()
    running, _ = b.submit("nlp", 1, 60)
    b.advance(9 * MIN)
    b.provider.outage_until = 10**9
    queued, _ = b.submit("nlp", 4, 60)
    b.cancel(queued.job_id)
    b.cancel(running.job_id)
    assert queued.state is running.state is JobState.CANCELLED
    assert b.cancel(running.job_id).state is JobState.CANCELLED  # second cancel is a no-op
    b.advance(120 * MIN)  # the old job_end event must not revive it
    assert running.state is JobState.CANCELLED
    assert b.provider.alive_count() == 0  # freed node was reaped


def test_outage_backs_off_and_retries():
    b = Broker(provider_kwargs={"outage_start_prob": 1.0, "outage_minutes": (10, 10)})
    job, _ = b.submit("nlp", 1, 10)
    assert b.stats["launch_capacity_errors"] == 1 and b.launch_blocked_until == 60
    b.provider.outage_start_prob = 0.0
    b.provider.dud_rate = 0.0
    b.advance(30 * MIN)
    assert b.stats["launch_capacity_errors"] >= 2  # retries during the outage
    assert job.state in (JobState.RUNNING, JobState.SUCCEEDED)


def test_backoff_doubles_up_to_ten_minutes():
    b = calm()
    b.provider.outage_until = 60 * MIN
    b.submit("nlp", 1, 10)
    retry_times = [b.launch_blocked_until // MIN]
    while len(retry_times) < 6:
        b.advance(b.launch_blocked_until - b.now())
        retry_times.append(b.launch_blocked_until // MIN)
    # waits of 1, 2, 4, 8, 10 and 10 minutes
    assert retry_times == [1, 3, 7, 15, 25, 35]


def test_idle_node_is_kept_until_the_paid_minimum_ends():
    b = calm(Policy(idle_minutes=1))
    job, _ = b.submit("nlp", 1, 60)
    b.cancel(job.job_id)  # the node is still booting and has nothing to run
    b.advance(10 * MIN - 1)
    assert b.provider.alive_count() == 1
    b.advance(1)
    assert b.provider.alive_count() == 0


def test_idle_node_is_closed_when_another_team_needs_the_slot():
    b = calm(Policy(idle_minutes=60))
    b.submit("idle-team", 8, 1)
    for _ in range(MAX_ALIVE_NODES - 1):
        b.submit("busy-team", 8, 120)
    b.advance(15 * MIN)
    [idle] = [n for n in b.node_view() if n["team"] == "idle-team"]
    assert idle["jobs"] == [] and b.provider.alive_count() == MAX_ALIVE_NODES

    job, _ = b.submit("new-team", 1, 10)
    assert b.provider.describe(idle["node_id"]) is NodeState.TERMINATED
    assert b.provider.alive_count() == MAX_ALIVE_NODES
    b.advance(9 * MIN)
    assert job.state is JobState.RUNNING and job.node_id != idle["node_id"]
    assert b.stats["nodes_reaped_for_quota"] == 1


def test_dud_node_is_replaced():
    b = Broker(provider_kwargs={"outage_start_prob": 0.0, "dud_rate": 1.0})
    job, _ = b.submit("nlp", 1, 10)
    b.provider.dud_rate = 0.0
    b.advance(14 * MIN)
    assert job.state is JobState.QUEUED
    b.advance(10 * MIN)  # dud reported at 15 min, replacement boots
    assert b.stats["nodes_failed"] == 1 and b.stats["nodes_launched"] == 2
    assert job.state in (JobState.RUNNING, JobState.SUCCEEDED)


def test_preempted_job_is_requeued_and_finishes():
    b = calm(Policy(spot_for_low=True), interrupt_rate_per_hour=20.0)  # mean life 3 min
    job, _ = b.submit("nlp", 4, 120, priority="low")
    [node] = b.node_view()
    assert node["interruptible"]
    b.provider.interrupt_rate_per_hour = 1e-6  # the replacement lives long
    b.advance(6 * 60 * MIN)
    assert b.stats["nodes_preempted"] == 1 and b.stats["jobs_requeued"] == 1
    assert job.state is JobState.SUCCEEDED and job.attempts == 2


def test_node_gets_no_new_jobs_after_its_notice():
    b = calm(Policy(spot_for_low=True))
    first, _ = b.submit("nlp", 2, 120, priority="low")  # leaves 2 GPUs free
    [view] = b.node_view()
    node_id = view["node_id"]
    b.provider.nodes[node_id].preempt_at = 60 * MIN

    b.advance(57 * MIN)
    before, _ = b.submit("nlp", 1, 120, priority="low")
    assert before.node_id == node_id  # no notice yet, so it can be used

    b.advance(1 * MIN)  # the notice comes 2 minutes before the node is taken back
    after, _ = b.submit("nlp", 1, 120, priority="low")
    assert after.state is JobState.QUEUED  # there is a free GPU, but not for new jobs
    assert first.state is before.state is JobState.RUNNING

    b.advance(2 * MIN)
    assert b.provider.describe(node_id) is NodeState.PREEMPTED
    assert b.stats["jobs_requeued"] == 2
    assert first.node_id != node_id and before.node_id != node_id


def test_normal_jobs_never_run_on_interruptible_nodes():
    b = calm(Policy(spot_for_low=True))
    low, _ = b.submit("nlp", 1, 600, priority="low")
    b.advance(9 * MIN)
    normal, _ = b.submit("nlp", 1, 60)
    b.advance(9 * MIN)
    assert b.provider.nodes[low.node_id].interruptible
    assert not b.provider.nodes[normal.node_id].interruptible


def test_never_more_than_ten_nodes():
    b = calm()
    jobs = [b.submit("vision", 8, 30)[0] for _ in range(15)]
    peak = 0
    for _ in range(40):
        b.advance(5 * MIN)
        peak = max(peak, b.provider.alive_count())
    assert peak == MAX_ALIVE_NODES
    assert all(j.state is JobState.SUCCEEDED for j in jobs)


def test_cost_report_adds_up_to_the_bill():
    b = calm()
    b.submit("nlp", 4, 90)
    b.submit("vision", 1, 30)
    b.submit("vision", 2, 45)
    b.advance(4 * 60 * MIN)
    r = b.cost_report()
    assert r["total_cost"] == pytest.approx(b.provider.total_cost(), abs=0.01)
    assert sum(t["total_cost"] for t in r["teams"].values()) == pytest.approx(
        r["total_cost"], abs=0.05
    )
    assert r["teams"]["nlp"]["gpu_hours"] == pytest.approx(6.0)
    # two halves of the window add up to the whole
    half = b.now() // 2
    first, second = b.cost_report(0, half), b.cost_report(half, b.now())
    assert first["total_cost"] + second["total_cost"] == pytest.approx(r["total_cost"], abs=0.02)


def test_trace_outcomes_are_respected():
    b = calm()
    failed, _ = b.submit("nlp", 1, 60, actual_minutes=5, outcome="failed")
    b.advance(20 * MIN)
    assert failed.state is JobState.FAILED
    assert failed.finished_at - failed.started_at == 5 * MIN


def test_job_never_lands_on_another_teams_node():
    b = calm()
    a, _ = b.submit("team-a", gpus=2, estimated_minutes=120)  # gpu-m: 2 GPUs stay free
    b.advance(9 * MIN)
    other, _ = b.submit("team-b", gpus=1, estimated_minutes=30)
    assert other.state is JobState.QUEUED  # team-a's free GPUs are not an option
    b.advance(9 * MIN)
    assert other.state is JobState.RUNNING and other.node_id != a.node_id
    assert {n["node_id"]: n["team"] for n in b.node_view()} == {
        a.node_id: "team-a",
        other.node_id: "team-b",
    }


def test_launches_and_empty_nodes_are_not_shared_between_teams():
    b = calm()
    b.provider.outage_until = 5 * MIN  # both jobs wait, then launch in one pass
    b.submit("team-a", gpus=1, estimated_minutes=10)
    b.submit("team-b", gpus=1, estimated_minutes=60)
    b.advance(8 * MIN)
    assert sorted(n["team"] for n in b.node_view()) == ["team-a", "team-b"]

    b = calm(Policy(idle_minutes=60))
    a, _ = b.submit("team-a", gpus=1, estimated_minutes=5)
    b.advance(20 * MIN)
    assert a.state is JobState.SUCCEEDED and b.node_view()[0]["free_gpus"] == 1
    later, _ = b.submit("team-b", gpus=1, estimated_minutes=5)
    assert later.state is JobState.QUEUED  # an empty node still belongs to team-a


def test_busy_mixed_workload_never_mixes_teams_on_a_node():
    b = Broker(seed=5)  # with outages and duds
    for i in range(120):
        b.submit(f"team-{i * 7 % 4}", (1, 2, 4, 8)[i % 4], 20 + i % 50)
        b.advance(2 * MIN)
        for node in b.node_view():
            assert {b.jobs[j].team for j in node["jobs"]} <= {node["team"]}
    b.run_all()
    assert all(j.state is JobState.SUCCEEDED for j in b.jobs.values())
    teams_on_node: dict[str, set[str]] = {}
    for seg in b.segments:
        teams_on_node.setdefault(seg.node_id, set()).add(seg.team)
    assert all(len(teams) == 1 for teams in teams_on_node.values())


def test_high_priority_never_stops_a_running_job():
    b = calm()
    running = [b.submit("nlp", 8, 60, priority="low")[0] for _ in range(MAX_ALIVE_NODES)]
    b.advance(9 * MIN)
    assert all(j.state is JobState.RUNNING for j in running)
    waiting, _ = b.submit("nlp", 8, 10, priority="normal")
    high, _ = b.submit("nlp", 8, 10, priority="high")
    assert [j.job_id for j in b.queue()] == [high.job_id, waiting.job_id]
    b.advance(40 * MIN)
    assert high.state is JobState.QUEUED  # it waits, even though only low jobs are running
    b.run_all()
    assert all(j.state is JobState.SUCCEEDED and j.attempts == 1 for j in running)
    assert high.started_at <= waiting.started_at


def test_scheduler_never_uses_the_actual_run_time():
    def decisions(actual: int) -> tuple:
        b = calm()
        for i in range(15):
            b.submit(f"team-{i % 3}", (1, 4, 8)[i % 3], 60, actual_minutes=actual)
        b.advance(20 * MIN)  # nodes are running, but no job has ended yet
        return b.node_view(), [j.job_id for j in b.queue()]

    assert decisions(30) == decisions(600)


def test_fifo_ignores_priority_and_team_usage():
    b = calm(Policy(name="fifo", fifo=True))
    b.provider.outage_until = 10**9
    jobs = [
        b.submit("alpha", 1, 10, priority="low")[0],
        b.submit("alpha", 1, 10, priority="normal")[0],
        b.submit("beta", 1, 10, priority="high")[0],
    ]
    b.advance(3 * 60 * MIN)
    assert b.queue() == jobs
    assert b.effective_rank(jobs[0]) == 0  # no aging


def test_idle_cost_is_charged_to_the_node_owner():
    b = calm()
    a, _ = b.submit("team-a", gpus=2, estimated_minutes=60)  # half of a gpu-m
    c, _ = b.submit("team-b", gpus=1, estimated_minutes=60)
    b.run_all()
    r = b.cost_report()
    for job in (a, c):
        node = b.provider.nodes[job.node_id]
        team = r["teams"][job.team]
        assert team["total_cost"] == pytest.approx(node.cost(b.now()), abs=0.01)
        assert team["gpu_hours"] == pytest.approx(job.gpus)
    # team-a used half of its node for an hour; the rest of that node's bill is its own
    assert r["teams"]["team-a"]["direct_cost"] == pytest.approx(2.25)
    assert r["teams"]["team-a"]["idle_cost"] > 2.25
    assert r["teams"]["team-b"]["idle_cost"] < 0.5
    assert r["gpu_hours"] == pytest.approx(3.0)
    assert r["total_cost"] == pytest.approx(r["direct_cost"] + r["idle_cost"], abs=0.02)


def test_dud_node_is_charged_to_the_team_it_was_launched_for():
    b = Broker(provider_kwargs={"outage_start_prob": 0.0, "dud_rate": 1.0})
    job, _ = b.submit("nlp", 1, 10)
    b.cancel(job.job_id)
    b.advance(20 * MIN)
    team = b.cost_report()["teams"]["nlp"]
    assert team["gpu_hours"] == 0 and team["direct_cost"] == 0
    assert team["idle_cost"] == team["total_cost"] == pytest.approx(0.25)  # 15 min of gpu-s
