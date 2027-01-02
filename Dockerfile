# syntax=docker/dockerfile:1

FROM ghcr.io/astral-sh/uv:0.6.14 AS uv

FROM python:3.12-slim AS builder

COPY --from=uv /uv /uvx /bin/

WORKDIR /app

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

COPY pyproject.toml uv.lock alembic.ini ./
COPY kiln ./kiln
COPY sdk ./sdk
COPY migrations ./migrations

RUN uv sync --frozen --no-dev --no-editable


FROM python:3.12-slim AS runtime

RUN groupadd --gid 10001 kiln \
    && useradd --uid 10001 --gid 10001 --create-home --home-dir /home/kiln --shell /usr/sbin/nologin kiln

WORKDIR /app

COPY --from=builder --chown=10001:10001 /app/.venv /app/.venv
COPY --from=builder --chown=10001:10001 /app/kiln /app/kiln
COPY --from=builder --chown=10001:10001 /app/sdk /app/sdk
COPY --from=builder --chown=10001:10001 /app/migrations /app/migrations
COPY --from=builder --chown=10001:10001 /app/alembic.ini /app/alembic.ini

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app:/app/sdk" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER 10001:10001

EXPOSE 8000 50051 9101 9102

CMD ["uvicorn", "kiln.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
