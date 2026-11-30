import pytest

from broker.broker import Policy
from replay.run_trace import TraceJob, load_trace, main, pct_on_time, percentile, simulate

HEADER = "submitted_at,team,gpus,estimated_minutes,actual_minutes,priority,outcome\n"


def write(tmp_path, rows: str):
    p = tmp_path / "t.csv"
    p.write_text(HEADER + rows)
    return p


def test_cleaning(tmp_path):
    path = write(
        tmp_path,
        "2025-03-03T02:00:00Z,nlp,1,10,5,normal,succeeded\n"
        "2025-03-03T02:00:00Z,nlp,1,10,5,normal,succeeded\n"  # exact duplicate
        "2025-03-03T02:30:00+01:00,vision,3,10,5,low,failed\n"  # = 01:30 UTC, 3 -> 4 GPUs
        "2025-03-03T03:00:00Z,speech,16,10,5,high,succeeded\n"  # no 16-GPU node
        "2025-03-02T20:00:00-07:00,forecast,2,10,5,normal,cancelled\n"  # = 03:00 UTC
        "not-a-date,nlp,1,10,5,normal,succeeded\n",
    )
    jobs, report = load_trace(path)
    assert [(j.team, j.t) for j in jobs] == [("vision", 0), ("nlp", 1800), ("forecast", 5400)]
    assert jobs[0].gpus == 4
    assert report.duplicates_dropped == 1
    assert report.gpus_rounded_up == 1
    assert report.rejected == 2
    assert report.timezones_converted == 2
    assert report.start_utc == "2025-03-03T01:30:00+00:00"


def test_percentile_nearest_rank():
    assert percentile([], 50) is None
    assert percentile([5, 1, 3, 2, 4], 50) == 3
    assert percentile(list(range(1, 101)), 95) == 95


def test_full_trace_replays_to_completion():
    jobs, report = load_trace("data/01a_trace.csv")
    assert len(jobs) == 480 and report.rows_read == 494
    result = simulate(jobs, Policy(), seed=42)
    assert result["overall"]["jobs"] == 480
    assert result["total_cost"] > 0
    assert set(result["by_team"]) == {"forecast", "nlp", "platform", "speech", "vision"}


def test_failed_and_cancelled_jobs_count_toward_wait_and_cost():
    for outcome in ("succeeded", "failed", "cancelled"):
        job = TraceJob(2, 0, "nlp", 4, 10, 90, "normal", outcome)
        result = simulate([job], Policy(), seed=1)
        team = result["by_team"]["nlp"]
        assert team["gpu_hours"] == 6.0  # 4 GPUs for the actual 90 minutes
        assert team["wait_max_min"] > 0
        assert team["total_cost"] == result["total_cost"] > 6.75


def test_share_of_jobs_started_within_10_minutes():
    assert pct_on_time([0, 10, 10.1, 60], jobs=4) == 50  # exactly 10 minutes is on time
    assert pct_on_time([5], jobs=2) == 50  # one job never started
    assert pct_on_time([], jobs=0) is None


def test_cli_compares_fair_and_fifo_by_default(capsys):
    results = main(["data/01a_trace.csv"])
    assert [r["policy"]["name"] for r in results] == ["fair", "fifo"]
    for r in results:
        assert 0 < r["idle_cost"] < r["total_cost"]
        assert sum(t["total_cost"] for t in r["by_team"].values()) == pytest.approx(
            r["total_cost"], abs=0.05
        )
        for t in r["by_team"].values():
            assert 0 <= t["started_within_10_min_pct"] <= 100
            assert t["wait_p50_min"] <= t["wait_p95_min"] <= t["wait_max_min"]
    out = capsys.readouterr().out
    assert all(
        text in out for text in ("idle cost", "max min", "<=10min %", "GPU-hours", "policy fifo")
    )


def test_cli_writes_json(tmp_path, capsys):
    out = tmp_path / "r.json"
    main(["data/01a_trace.csv", "--policy", "fair", "--json", str(out)])
    assert out.exists()
    assert "Policy comparison" in capsys.readouterr().out
