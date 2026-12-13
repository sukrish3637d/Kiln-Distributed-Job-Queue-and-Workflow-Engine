COMPOSE_FILE := deploy/compose/docker-compose.yml

.PHONY: install up down logs migrate migrate-check run lint test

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

run:
	uv run uvicorn kiln.api.app:app --host 0.0.0.0 --port 8000 --loop auto --http httptools

lint:
	uv run ruff check .
	uv run mypy kiln

test:
	uv run pytest -v
