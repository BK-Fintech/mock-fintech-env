# Build from monorepo root: docker build -f mock-order-db/Dockerfile -t mock-fintech-order-db:latest .
FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim AS builder

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY mock-order-db ./mock-order-db
COPY mock-payment-api/pyproject.toml ./mock-payment-api/pyproject.toml

RUN uv sync --frozen --no-dev --package mock-fintech-database
RUN uv run --no-sync --package mock-fintech-database generate-seed --output-dir /init-db

FROM postgres:16-alpine

COPY --from=builder /init-db/*.sql /docker-entrypoint-initdb.d/
