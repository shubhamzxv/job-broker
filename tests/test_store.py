"""Tests for broker/store.py: the SQLite layer on its own, without a Broker."""

import sqlite3

import pytest

from broker.store import Store


def job(job_id: str, team: str = "nlp", key: str | None = None, state: str = "queued") -> dict:
    """The smallest job dict the store needs (it only reads job_id, team, idempotency_key)."""
    return {"job_id": job_id, "team": team, "idempotency_key": key, "state": state}


def node(node_id: str, closed: bool = False) -> dict:
    return {"node": {"node_id": node_id}, "info": {"node_id": node_id, "closed": closed}}


META = {"clock": {"t": 0}, "backoff": 60}


# ---- has_state -------------------------------------------------------------


def test_new_database_has_no_state():
    store = Store(":memory:")
    assert store.has_state() is False


def test_has_state_after_first_save():
    store = Store(":memory:")
    store.save(jobs=[], nodes=[], segments=[], meta=META)
    assert store.has_state() is True  # meta alone counts, even with no jobs


def test_jobs_without_meta_do_not_count_as_state():
    # Only the meta row means "a save finished". Rows written another way don't.
    store = Store(":memory:")
    store.conn.execute(
        "INSERT INTO jobs (job_id, team, idem_key, data) VALUES ('j1', 'nlp', NULL, '{}')"
    )
    assert store.has_state() is False


def test_has_state_survives_reopening_the_file(tmp_path):
    path = str(tmp_path / "broker.db")
    first = Store(path)
    assert first.has_state() is False
    first.save([], [], [], META)
    first.close()

    second = Store(path)  # schema runs again: must not wipe anything
    assert second.has_state() is True


# ---- save and load ---------------------------------------------------------


def test_load_on_empty_database():
    data = Store(":memory:").load()
    assert data == {"jobs": [], "nodes": [], "segments": [], "meta": None}


def test_save_then_load_gives_the_same_data():
    store = Store(":memory:")
    jobs = [job("job-000001", key="k1"), job("job-000002", team="vision")]
    nodes = [node("node-00001"), node("node-00002", closed=True)]
    segments = [(0, {"job_id": "job-000001", "start": 0, "end": None})]
    store.save(jobs, nodes, segments, META)

    data = store.load()
    assert data["jobs"] == jobs
    assert data["nodes"] == nodes
    assert data["segments"] == [segments[0][1]]
    assert data["meta"] == META


def test_saving_again_updates_rows_instead_of_adding():
    store = Store(":memory:")
    store.save([job("job-000001")], [], [(0, {"end": None})], META)
    store.save(
        [job("job-000001", state="running")], [], [(0, {"end": 600})], META | {"backoff": 120}
    )

    data = store.load()
    assert [j["state"] for j in data["jobs"]] == ["running"]
    assert data["segments"] == [{"end": 600}]
    assert data["meta"]["backoff"] == 120


def test_rows_load_in_creation_order_even_after_updates():
    # Updating job 1 must not move it behind job 2 (the broker relies on this order).
    store = Store(":memory:")
    store.save([job("job-000001"), job("job-000002")], [], [], META)
    store.save([job("job-000001", state="running")], [], [], META)
    assert [j["job_id"] for j in store.load()["jobs"]] == ["job-000001", "job-000002"]


def test_rows_not_in_a_save_are_kept():
    # The broker skips rows that can't change any more; the store must keep them.
    store = Store(":memory:")
    store.save([job("job-000001", state="succeeded")], [], [], META)
    store.save([job("job-000002")], [], [], META)
    assert len(store.load()["jobs"]) == 2


# ---- idempotency index -----------------------------------------------------


def test_same_key_twice_in_one_team_is_refused():
    store = Store(":memory:")
    store.save([job("job-000001", key="k1")], [], [], META)
    with pytest.raises(sqlite3.IntegrityError):
        store.save([job("job-000002", key="k1")], [], [], META)


def test_same_key_in_different_teams_is_allowed():
    store = Store(":memory:")
    store.save([job("job-000001", "nlp", "k1"), job("job-000002", "vision", "k1")], [], [], META)
    assert len(store.load()["jobs"]) == 2


def test_many_jobs_without_a_key_are_allowed():
    store = Store(":memory:")
    store.save([job(f"job-{i:06d}") for i in range(5)], [], [], META)
    assert len(store.load()["jobs"]) == 5


# ---- all or nothing --------------------------------------------------------


def test_failed_save_changes_nothing():
    store = Store(":memory:")
    store.save([job("job-000001", key="k1")], [], [], META)

    # job-000002 is fine, job-000003 breaks the unique key: the whole save must roll back
    with pytest.raises(sqlite3.IntegrityError):
        store.save(
            [job("job-000002"), job("job-000003", key="k1")], [], [], META | {"backoff": 999}
        )

    data = store.load()
    assert [j["job_id"] for j in data["jobs"]] == ["job-000001"]
    assert data["meta"]["backoff"] == 60  # meta from the failed save was not written
    store.save([job("job-000004")], [], [], META)  # and the store still works afterwards


def test_file_database_uses_wal(tmp_path):
    store = Store(str(tmp_path / "broker.db"))
    mode = store.conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert mode == "wal"
