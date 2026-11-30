.PHONY: install test lint fmt run replay docker

install:
	pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff format .
	ruff check --fix .

run:
	uvicorn broker.api:app --reload --port 8000

replay:
	python -m replay.run_trace data/01a_trace.csv --json out/replay.json

docker:
	docker build -t job-broker:dev .
