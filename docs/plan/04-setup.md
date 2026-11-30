# 4. Setup

These are the commands for the finished project.

## You need

- Python 3.10 or later
- Docker with Compose (optional)
- `make` (optional)

## Install

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

Linux or macOS:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Run and check

| Task | Command |
|---|---|
| Tests | `pytest -q` |
| Lint | `ruff check .` |
| Format check | `ruff format --check .` |
| API | `uvicorn broker.api:app --reload --port 8000` |
| Trace replay | `python -m replay.run_trace data/01a_trace.csv` |
| Docker | `docker compose up --build` |

With the API running, open `http://localhost:8000/docs`.

## Settings

| Variable | Purpose |
|---|---|
| `BROKER_DB_PATH` | SQLite file. Set it explicitly, for example to `broker.db`. |
| `BROKER_IDLE_MINUTES` | Idle time before a node is terminated (default 5) |
| `BROKER_SPOT_FOR_LOW` | Use interruptible nodes for low-priority jobs (default false) |
| `BROKER_AGING_MINUTES` | Waiting time that raises priority one level (default 60; 0 turns it off) |
| `BROKER_SEED` | Seed for the fake provider (default 42; used only with a new database) |
| `BROKER_LOG_LEVEL` | Log level (default INFO) |

Do not commit databases, `.env` files or virtual environments.
