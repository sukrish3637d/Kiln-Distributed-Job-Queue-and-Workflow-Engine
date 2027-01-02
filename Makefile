COMPOSE_FILE := deploy/compose/docker-compose.yml

.PHONY: install up down logs migrate migrate-check proto run run-dispatch run-scheduler lint test bench helm-lint docker-build build-sdk

install:
	uv sync

up:
	docker compose -f $(COMPOSE_FILE) up -d

down:
	docker compose -f $(COMPOSE_FILE) down

logs:
	docker compose -f $(COMPOSE_FILE) logs -f

migrate:
	uv run alembic -c alembic.ini upgrade head

migrate-check:
	uv run alembic -c alembic.ini upgrade head
	uv run alembic -c alembic.ini downgrade base
	uv run alembic -c alembic.ini upgrade head

proto:
	uv run python -m grpc_tools.protoc -I proto --python_out=. --pyi_out=. --grpc_python_out=. proto/kiln/v1/dispatcher.proto
	uv run --no-sync python scripts/sync_sdk_proto.py

run:
	uv run uvicorn kiln.api.app:app --host 0.0.0.0 --port 8000 --loop auto --http httptools

run-dispatch:
	uv run python -m kiln.dispatch.server

run-scheduler:
	uv run python -m kiln.scheduler.runner

lint:
	uv run ruff check .
	uv run mypy kiln sdk/kiln_sdk

test:
	uv run pytest -v

bench:
	uv run --no-sync python benchmarks/bench_kiln.py

helm-lint:
	helm lint deploy/helm/kiln --strict

docker-build:
	docker build -t kiln:local-check .

build-sdk:
	uv build --no-sources --clear sdk
