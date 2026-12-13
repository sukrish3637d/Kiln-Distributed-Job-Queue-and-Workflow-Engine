# Kiln

Distributed job queue and DAG workflow engine in Python 3.12 on PostgreSQL 16.

## Prerequisites

- Python 3.12+ and [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose
- GNU `make`

## Stage 0 Quick Start

1. Create a local environment file from the template:

   ```bash
   cp .env.example .env
   ```

   *(On Windows PowerShell: `Copy-Item .env.example .env`)*

2. Install Python dependencies into `.venv`:

   ```bash
   make install
   ```

3. Start the local infrastructure stack (PostgreSQL 16, Redis 7, OpenTelemetry Collector, Prometheus, Grafana):

   ```bash
   make up
   ```

4. Apply database migrations:

   ```bash
   make migrate
   ```

5. Run the API server locally:

   ```bash
   make run
   ```

6. Run linting, strict type-checking, and the unit + integration test suite:

   ```bash
   make lint
   make test
   ```

## Architecture Decisions

- [ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM](docs/adr/ADR-001-python-asyncpg-no-orm.md)
