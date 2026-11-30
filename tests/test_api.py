import pytest
from fastapi.testclient import TestClient

from broker.api import app, create_app
from broker.config import Settings

client = TestClient(app)


@pytest.fixture
def api(tmp_path):
    return TestClient(create_app(Settings(db_path=str(tmp_path / "api.db"))))


def test_healthz():
    r = client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_version():
    assert client.get("/version").json()["version"] == "0.1.0"


def test_submit_is_idempotent(api):
    body = {"team": "nlp", "gpus": 4, "estimated_minutes": 60, "idempotency_key": "k1"}
    first = api.post("/jobs", json=body)
    again = api.post("/jobs", json=body)
    assert first.status_code == 201 and again.status_code == 200
    assert first.json()["job_id"] == again.json()["job_id"]

    conflict = api.post("/jobs", json=body | {"gpus": 8})
    assert conflict.status_code == 409


def test_idempotency_key_header(api):
    body = {"team": "nlp", "gpus": 1, "estimated_minutes": 10}
    a = api.post("/jobs", json=body, headers={"Idempotency-Key": "h1"})
    b = api.post("/jobs", json=body, headers={"Idempotency-Key": "h1"})
    assert a.json()["job_id"] == b.json()["job_id"] and b.status_code == 200


@pytest.mark.parametrize(
    "bad",
    [{"gpus": 3}, {"gpus": 16}, {"estimated_minutes": 0}, {"team": ""}, {"priority": "urgent"}],
)
def test_invalid_submit_is_rejected(api, bad):
    body = {"team": "nlp", "gpus": 1, "estimated_minutes": 10} | bad
    assert api.post("/jobs", json=body).status_code == 422


def test_job_flow_through_the_api(api):
    job = api.post("/jobs", json={"team": "vision", "gpus": 2, "estimated_minutes": 30}).json()
    assert job["state"] == "queued"
    assert [q["job_id"] for q in api.get("/queue").json()] == [job["job_id"]]
    assert len(api.get("/nodes").json()) >= 1 or api.get("/sim").json()["launch_blocked_until"]

    api.post("/sim/advance", params={"minutes": 120})
    done = api.get(f"/jobs/{job['job_id']}").json()
    assert done["state"] == "succeeded" and done["wait_seconds"] > 0

    cost = api.get("/cost").json()
    assert cost["teams"]["vision"]["total_cost"] > 0
    assert cost["teams"]["vision"]["gpu_hours"] == 1.0
    assert all(n["team"] == "vision" for n in api.get("/nodes?include_closed=true").json())
    assert (
        api.get("/jobs", params={"team": "vision", "state": "succeeded"}).json()[0]["job_id"]
        == job["job_id"]
    )
    assert api.get("/sim").json()["jobs"] == {"succeeded": 1}


def test_cancel_and_not_found(api):
    job = api.post("/jobs", json={"team": "nlp", "gpus": 1, "estimated_minutes": 10}).json()
    r = api.post(f"/jobs/{job['job_id']}/cancel")
    assert r.status_code == 200 and r.json()["state"] == "cancelled"
    assert api.get("/jobs/job-999999").status_code == 404
    assert api.post("/jobs/job-999999/cancel").status_code == 404


def test_cost_window_validation(api):
    assert api.get("/cost", params={"from": 100, "to": 50}).status_code in (200, 422)
    assert api.get("/cost", params={"from": -1}).status_code == 422


def test_state_survives_app_restart(tmp_path):
    settings = Settings(db_path=str(tmp_path / "restart.db"))
    first = TestClient(create_app(settings))
    job = first.post("/jobs", json={"team": "nlp", "gpus": 1, "estimated_minutes": 10}).json()
    first.post("/sim/advance", params={"minutes": 3})
    second = TestClient(create_app(settings))
    assert second.get(f"/jobs/{job['job_id']}").json()["job_id"] == job["job_id"]
    assert second.get("/sim").json()["now"] == 180


def test_settings_come_from_the_environment(monkeypatch, capsys):
    for name in ("BROKER_DB_PATH", "BROKER_SPOT_FOR_LOW"):
        monkeypatch.delenv(name, raising=False)
    assert Settings.from_env().db_path == "broker.db"
    assert Settings.from_env().spot_for_low is False

    monkeypatch.setenv("BROKER_DB_PATH", "other.db")
    monkeypatch.setenv("BROKER_SPOT_FOR_LOW", "true")
    assert Settings.from_env().db_path == "other.db"
    assert Settings.from_env().spot_for_low is True
    assert capsys.readouterr().out == ""
