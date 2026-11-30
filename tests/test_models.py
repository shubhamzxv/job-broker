import pytest

from broker.models import InvalidTransition, Job, JobState, Priority


def make_job(**changes) -> Job:
    values = {
        "job_id": "job-1",
        "team": "nlp",
        "gpus": 4,
        "estimated_minutes": 60,
        "priority": Priority.NORMAL,
        "submitted_at": 0,
    }
    values.update(changes)
    return Job(**values)


def test_job_runs_and_succeeds():
    job = make_job(submitted_at=100)
    assert job.wait_seconds() is None

    job.move_to(JobState.RUNNING, now=400)
    job.move_to(JobState.SUCCEEDED, now=4000)

    assert job.state == JobState.SUCCEEDED
    assert job.wait_seconds() == 300
    assert job.finished_at == 4000


def test_queued_job_can_be_cancelled():
    job = make_job()
    job.move_to(JobState.CANCELLED, now=10)
    assert job.state == JobState.CANCELLED
    assert job.wait_seconds() is None  # it never started


def test_running_job_can_be_cancelled():
    job = make_job()
    job.move_to(JobState.RUNNING, now=10)
    job.move_to(JobState.CANCELLED, now=20)
    assert job.state == JobState.CANCELLED
    assert job.finished_at == 20


def test_queued_job_cannot_skip_running():
    job = make_job()
    with pytest.raises(InvalidTransition):
        job.move_to(JobState.SUCCEEDED, now=10)
    assert job.state == JobState.QUEUED
    assert job.finished_at is None


@pytest.mark.parametrize("final", [JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED])
def test_finished_job_cannot_change_state(final):
    job = make_job()
    job.move_to(JobState.RUNNING, now=10)
    job.move_to(final, now=20)
    for state in JobState:
        with pytest.raises(InvalidTransition):
            job.move_to(state, now=30)


def test_requeued_job_keeps_its_first_start_time():
    job = make_job(node_id="node-1")
    job.move_to(JobState.RUNNING, now=100)

    job.move_to(JobState.QUEUED, now=500)
    assert job.node_id is None
    assert job.started_at is None

    job.move_to(JobState.RUNNING, now=900)
    assert job.started_at == 900
    assert job.wait_seconds() == 100
    assert job.attempts == 2


def test_run_time_uses_the_estimate_if_there_is_no_actual_time():
    assert make_job(estimated_minutes=60).run_seconds() == 60 * 60
    assert make_job(estimated_minutes=60, actual_minutes=5).run_seconds() == 5 * 60


@pytest.mark.parametrize("gpus", [1, 2, 4, 8])
def test_valid_gpu_counts(gpus):
    assert make_job(gpus=gpus).gpus == gpus


@pytest.mark.parametrize(
    "bad_value",
    [
        {"gpus": 0},
        {"gpus": 3},
        {"gpus": 16},
        {"estimated_minutes": 0},
        {"actual_minutes": 0},
        {"outcome": JobState.RUNNING},
    ],
)
def test_invalid_values_are_rejected(bad_value):
    with pytest.raises(ValueError):
        make_job(**bad_value)


def test_priority_order():
    assert Priority.HIGH.rank > Priority.NORMAL.rank > Priority.LOW.rank
