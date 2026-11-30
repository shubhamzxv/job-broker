"""HTTP API.

    GET  /healthz                  liveness probe
    GET  /version
    POST /jobs                     submit; idempotent via idempotency_key or Idempotency-Key
    GET  /jobs?team=&state=
    GET  /jobs/{id}
    POST /jobs/{id}/cancel
    GET  /queue                    queued jobs in scheduling order
    GET  /nodes?include_closed=
    GET  /cost?from=&to=           GPU-hours and cost per team
    POST /sim/advance?minutes=     move the simulated clock forward
    GET  /sim                      clock, counters, totals

All times are simulated seconds since the broker's first start.
"""

from __future__ import annotations

import logging
import threading
from typing import Any, Literal

from fastapi import FastAPI, Header, HTTPException, Query, Response
from pydantic import BaseModel, Field

from broker import __version__
from broker.broker import Broker, IdempotencyConflict, JobNotFound, Policy
from broker.config import Settings
from broker.models import Job, JobState, Priority
from broker.store import Store


class JobIn(BaseModel):
    team: str = Field(min_length=1, max_length=64, examples=["vision"])
    gpus: Literal[1, 2, 4, 8] = Field(examples=[4])
    estimated_minutes: int = Field(gt=0, le=7 * 24 * 60, examples=[60])
    priority: Priority = Priority.NORMAL
    idempotency_key: str | None = Field(None, min_length=1, max_length=128)
    # Simulation only: how the job really behaves. Defaults: runs for
    # estimated_minutes and succeeds.
    simulate_actual_minutes: int | None = Field(None, gt=0, le=7 * 24 * 60)
    simulate_outcome: Literal["succeeded", "failed", "cancelled"] | None = None


def job_out(job: Job, broker: Broker) -> dict[str, Any]:
    return {
        "job_id": job.job_id,
        "team": job.team,
        "gpus": job.gpus,
        "estimated_minutes": job.estimated_minutes,
        "priority": job.priority.value,
        "effective_priority": broker.effective_rank(job) if job.state is JobState.QUEUED else None,
        "state": job.state.value,
        "node_id": job.node_id,
        "attempts": job.attempts,
        "idempotency_key": job.idempotency_key,
        "submitted_at": job.submitted_at,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "wait_seconds": job.wait_seconds(),
    }


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    app = FastAPI(title="Job Broker", version=__version__)
    holder: dict[str, Broker] = {}
    init_lock = threading.Lock()

    def broker() -> Broker:
        # Built on first use, so importing the app (tests, healthz) does not open the database.
        if "b" not in holder:
            with init_lock:
                if "b" not in holder:
                    policy = Policy(
                        name="spot-for-low" if settings.spot_for_low else "fair",
                        idle_minutes=settings.idle_minutes,
                        spot_for_low=settings.spot_for_low,
                        aging_minutes=settings.aging_minutes,
                    )
                    holder["b"] = Broker(Store(settings.db_path), policy, seed=settings.seed)
        return holder["b"]

    app.state.broker = broker

    @app.get("/healthz")
    def healthz() -> dict:
        """Liveness/readiness probe for Docker and Kubernetes."""
        return {"status": "ok"}

    @app.get("/version")
    def version() -> dict:
        return {"version": __version__, "idle_minutes": settings.idle_minutes}

    @app.post("/jobs", status_code=201)
    def submit_job(
        body: JobIn,
        response: Response,
        idempotency_key_header: str | None = Header(None, alias="Idempotency-Key"),
    ) -> dict:
        """Submit a job. Repeating a request with the same idempotency key
        returns the original job (200) instead of creating a new one (201)."""
        b = broker()
        key = body.idempotency_key or idempotency_key_header
        try:
            job, created = b.submit(
                team=body.team,
                gpus=body.gpus,
                estimated_minutes=body.estimated_minutes,
                priority=body.priority,
                idempotency_key=key,
                actual_minutes=body.simulate_actual_minutes,
                outcome=body.simulate_outcome,
            )
        except IdempotencyConflict as e:
            raise HTTPException(409, str(e)) from None
        except ValueError as e:
            raise HTTPException(422, str(e)) from None
        if not created:
            response.status_code = 200
        return job_out(job, b)

    @app.get("/jobs")
    def list_jobs(team: str | None = None, state: JobState | None = None) -> list[dict]:
        b = broker()
        with b.lock:
            return [
                job_out(j, b)
                for j in b.jobs.values()
                if (team is None or j.team == team) and (state is None or j.state is state)
            ]

    @app.get("/jobs/{job_id}")
    def get_job(job_id: str) -> dict:
        b = broker()
        try:
            return job_out(b.get(job_id), b)
        except JobNotFound:
            raise HTTPException(404, f"no job {job_id}") from None

    @app.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: str) -> dict:
        b = broker()
        try:
            return job_out(b.cancel(job_id), b)
        except JobNotFound:
            raise HTTPException(404, f"no job {job_id}") from None

    @app.get("/queue")
    def queue() -> list[dict]:
        b = broker()
        return [job_out(j, b) | {"position": i + 1} for i, j in enumerate(b.queue())]

    @app.get("/nodes")
    def nodes(include_closed: bool = False) -> list[dict]:
        return broker().node_view(include_closed)

    @app.get("/cost")
    def cost(
        frm: int | None = Query(None, alias="from", ge=0),
        to: int | None = Query(None, ge=0),
    ) -> dict:
        try:
            return broker().cost_report(frm, to)
        except ValueError as e:
            raise HTTPException(422, str(e)) from None

    @app.post("/sim/advance")
    def advance(minutes: int = Query(..., ge=1, le=7 * 24 * 60)) -> dict:
        b = broker()
        handled = b.advance(minutes * 60)
        return {"now": b.now(), "events_handled": handled}

    @app.get("/sim")
    def sim() -> dict:
        return broker().summary()

    return app


app = create_app()
