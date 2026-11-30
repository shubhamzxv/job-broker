import pytest

from broker.provider import (
    MAX_ALIVE_NODES,
    CapacityUnavailable,
    FakeProvider,
    NodeState,
    QuotaExceeded,
)


class Clock:
    def __init__(self) -> None:
        self.t = 0

    def __call__(self) -> int:
        return self.t


def calm_provider(clock: Clock, **kw) -> FakeProvider:
    """Provider with no outages and no duds, for deterministic tests."""
    return FakeProvider(now=clock, outage_start_prob=0.0, dud_rate=0.0, **kw)


def test_node_becomes_ready_after_4_to_8_minutes():
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-m")
    assert node.gpus == 4
    assert 4 * 60 <= node.ready_at <= 8 * 60
    assert p.describe(node.node_id) == NodeState.PENDING
    clock.t = node.ready_at
    assert p.describe(node.node_id) == NodeState.READY


def test_billing_has_10_minute_minimum():
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-m")  # 4.50 per hour
    clock.t = 60
    p.terminate_node(node.node_id)
    assert node.cost(clock.t) == pytest.approx(600 * 4.50 / 3600)  # 0.75


def test_billing_is_per_second_after_minimum():
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-s")  # 1.00 per hour
    clock.t = 3600
    p.terminate_node(node.node_id)
    clock.t = 99999  # time after terminate is not billed
    assert node.cost(clock.t) == pytest.approx(1.00)


def test_terminate_is_idempotent():
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-s")
    clock.t = 700
    p.terminate_node(node.node_id)
    clock.t = 900
    p.terminate_node(node.node_id)
    assert node.terminated_at == 700


def test_max_ten_nodes_alive():
    clock = Clock()
    p = calm_provider(clock)
    for _ in range(MAX_ALIVE_NODES):
        p.launch_node("gpu-s")
    with pytest.raises(QuotaExceeded):
        p.launch_node("gpu-s")


def test_outage_blocks_launches_until_it_ends():
    clock = Clock()
    p = FakeProvider(now=clock, outage_start_prob=1.0, outage_minutes=(20, 20))
    with pytest.raises(CapacityUnavailable):
        p.launch_node("gpu-s")
    p.outage_start_prob = 0.0
    clock.t = 19 * 60
    with pytest.raises(CapacityUnavailable):
        p.launch_node("gpu-s")  # still inside the burst
    clock.t = 20 * 60
    p.launch_node("gpu-s")  # outage over


def test_dud_node_fails_after_15_minutes():
    clock = Clock()
    p = FakeProvider(now=clock, outage_start_prob=0.0, dud_rate=1.0)
    node = p.launch_node("gpu-l")
    clock.t = 14 * 60
    assert p.describe(node.node_id) == NodeState.PENDING
    clock.t = 15 * 60
    assert p.describe(node.node_id) == NodeState.FAILED
    assert node.cost(10**6) == pytest.approx(15 * 60 * 8.50 / 3600)


def test_interruptible_is_cheaper_and_gets_notice():
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-l", interruptible=True)
    assert node.price_per_hour == pytest.approx(8.50 * 0.35)
    assert p.preemption_notice_at(node.node_id) == node.preempt_at - 120


def test_same_seed_gives_same_run():
    def run(seed: int) -> list:
        clock = Clock()
        p = FakeProvider(now=clock, seed=seed)
        out = []
        for i in range(50):
            clock.t = i * 600
            try:
                out.append(p.launch_node("gpu-s").ready_at)
            except (CapacityUnavailable, QuotaExceeded) as e:
                out.append(type(e).__name__)
        return out

    assert run(7) == run(7)


def test_terminating_interruptible_node_stops_billing():
    # Regression: preempt_at lies in the future, which used to make terminate a no-op.
    clock = Clock()
    p = calm_provider(clock)
    node = p.launch_node("gpu-l", interruptible=True)
    clock.t = node.ready_at + 600
    p.terminate_node(node.node_id)
    assert node.terminated_at == clock.t
    assert p.describe(node.node_id) == NodeState.TERMINATED
    assert p.alive_count() == 0
