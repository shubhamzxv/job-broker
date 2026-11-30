# 5. Folder structure

This is the layout of the finished project.

```text
job-broker/
|-- .github/workflows/ci.yml   lint, tests and container smoke test
|-- broker/
|   |-- __init__.py            package version
|   |-- api.py                 HTTP API
|   |-- broker.py              scheduling, node management, costs, recovery
|   |-- clock.py               simulated clock and events
|   |-- config.py              settings
|   |-- models.py              jobs and their states
|   |-- provider.py            fake cloud provider
|   `-- store.py               SQLite storage
|-- data/01a_trace.csv         trace to replay
|-- docs/
|   |-- plan/                  these planning documents, including the API guide
|   `-- runbook.md             operating guide
|-- replay/
|   |-- __init__.py
|   `-- run_trace.py           trace cleaning and policy comparison
|-- tests/
|   |-- test_api.py
|   |-- test_broker.py
|   |-- test_clock.py
|   |-- test_models.py
|   |-- test_provider.py
|   |-- test_replay.py
|   |-- test_restart.py
|   `-- test_store.py
|-- .dockerignore
|-- .gitignore
|-- Dockerfile
|-- docker-compose.yml
|-- Makefile
|-- pyproject.toml
`-- README.md
```

Generated files are not part of the source: `.venv/`, caches, `*.egg-info/`, `out/`
and local databases.

Dependencies point one way: the API and replay use the broker, and the broker uses the
clock, provider, models and store. Those four never import the broker.
