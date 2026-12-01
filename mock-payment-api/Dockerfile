# Build from monorepo root: docker build -f mock-payment-api/Dockerfile -t mock-payment-api:latest .
FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY mock-order-db ./mock-order-db
COPY mock-payment-api ./mock-payment-api

RUN uv sync --frozen --no-dev --package mock-payment-api

FROM python:3.11-slim

RUN useradd --create-home --shell /bin/bash appuser
WORKDIR /app

COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /app/mock-order-db /app/mock-order-db
COPY --from=builder /app/mock-payment-api /app/mock-payment-api

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

USER appuser
EXPOSE 8000

CMD ["uvicorn", "mock_payment_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
