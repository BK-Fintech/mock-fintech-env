# mock-fintech-env (Private Instructor Repo)

Monorepo quản lý bằng `uv` workspaces để build Docker images cho hạ tầng giả lập khóa học Data Engineering (`Module 1`):

- `mock-order-db/`: Package `mock-fintech-database` sinh dữ liệu seed deterministic và build image PostgreSQL (`postgres:16-alpine` kèm bảng `public.orders` đã seed sẵn).
- `mock-payment-api/`: Package `mock-payment-api` (FastAPI) giả lập Payment Gateway REST API với phân trang, múi giờ `GMT+7`, lỗi `500`/`429`/`400` và các ca dữ liệu đối soát.

## Phát triển & Kiểm thử local

```bash
uv sync --all-packages
uv run pytest
```

## Build Docker images

```bash
# Build cả 2 images (order-db và mock-payment-api)
docker compose -f compose.build.yml build

# Hoặc build từng image riêng
docker build -f mock-order-db/Dockerfile -t ghcr.io/bk-fintech/mock-fintech-order-db:v1.0 .
docker build -f mock-payment-api/Dockerfile -t ghcr.io/bk-fintech/mock-payment-api:v1.0 .
```

## Chạy thử cả 2 service

```bash
docker compose -f compose.build.yml up -d
curl http://localhost:8000/health
curl "http://localhost:8000/api/v1/payments?date=2026-11-20&page=1&limit=10"
```
