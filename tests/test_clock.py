import pytest

from broker.clock import SimClock


def test_events_run_in_time_order():
    clock = SimClock()
    seen = []
    clock.schedule(300, "b")
    clock.schedule(100, "a")
    clock.schedule(300, "c")  # same time as "b": runs after it
    clock.run_until(1000, lambda ev: seen.append((clock.now(), ev.kind)))
    assert seen == [(100, "a"), (300, "b"), (300, "c")]
    assert clock.now() == 1000


def test_handler_can_schedule_more_events():
    clock = SimClock()
    seen = []

    def handler(ev):
        seen.append(ev.kind)
        if ev.kind == "launch":
            clock.schedule_in(420, "ready")

    clock.schedule(0, "launch")
    clock.run_until(3600, handler)
    assert seen == ["launch", "ready"]


def test_events_after_window_wait():
    clock = SimClock()
    clock.schedule(5000, "later")
    assert clock.run_until(3600, lambda ev: None) == 0
    assert clock.pending() == 1


def test_cannot_schedule_in_the_past():
    clock = SimClock(start=100)
    with pytest.raises(ValueError):
        clock.schedule(50, "x")
