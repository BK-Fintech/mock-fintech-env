# Spec chuẩn bị tài nguyên Module 1: Data Engineering Foundation

Tài liệu này chốt đặc tả hạ tầng `mock-fintech-env` và bộ starter scaffold cho Module 1 dựa trên [outline.md](outline.md) và [final-project.md](final-project.md), làm chuẩn gốc để đội ngũ chuẩn bị môi trường và biên soạn slide, bài tập thực hành.

## 1. Sản phẩm cần bàn giao

1. Môi trường Docker (`mock-fintech-env`): `compose.yml`, thư mục `init-db/` chứa SQL seed cho PostgreSQL, và mã nguồn hoặc image dựng sẵn của `mock-payment-api`. Toàn bộ đóng gói sẵn trong starter scaffold để học viên chạy ngay từ Buổi 1 bằng `docker compose up -d`.
2. Bộ starter scaffold (`fintech-de-template`): khung thư mục `ingestion/`, `pyproject.toml`, `.gitignore`, `.env.example`, `README.md` mẫu, `Dockerfile` mẫu, `.dockerignore`, script kiểm tra môi trường Buổi 1 và bộ `pytest` cho từng buổi (từ Buổi 2 đến Buổi 7).
3. Bản code mẫu hoàn chỉnh (`v1.0`): giữ nội bộ cho giảng viên đối chiếu khi chữa bài.

## 2. Hạ tầng Docker (`compose.yml` và `.env.example`)

### 2.1. Các service trong `compose.yml`

| Service | Image / Build | Ports (Host:Container) | Volume | Healthcheck và ghi chú |
| :--- | :--- | :--- | :--- | :--- |
| `postgres` | `postgres:16-alpine` | `5432:5432` | `pg_data:/var/lib/postgresql/data` + mount script seed vào `/docker-entrypoint-initdb.d` | `pg_isready -U ${POSTGRES_USER:-admin} -d ${POSTGRES_DB:-ecommerce}` |
| `rustfs` | `rustfs/rustfs:latest` | `9000:9000` (S3 API)<br>`9001:9001` (Console) | `rustfs_data:/data` | S3-compatible storage; tài khoản mặc định khớp `.env.example` |
| `mock-payment-api` | Build local (`./mock_api`) hoặc image dựng sẵn | `8000:8000` | Không có | `GET /health` trả `200 OK`; `depends_on: postgres` nếu cần đồng bộ ID |
| `ingestion` | Build `./ingestion/Dockerfile` | Không có | Không có | Gắn `profiles: ["batch"]` để không tự chạy khi `docker compose up -d`; gọi `postgres:5432`, `rustfs:9000`, `http://mock-payment-api:8000` |

Trong bản `compose.yml` phát cho học viên ở Buổi 1, phần `ingestion` có thể comment sẵn hoặc đặt trong `profiles: ["batch"]` (học viên hoàn thiện `ingestion/Dockerfile` ở Buổi 8).

### 2.2. Biến môi trường chuẩn (`.env.example`)

Cấu hình biến môi trường chuẩn dùng chung cho Module 1:

```dotenv
# PostgreSQL (Order DB)
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_USER=admin
POSTGRES_PASSWORD=admin123
POSTGRES_DB=ecommerce

# RustFS / S3-compatible Object Storage
S3_ENDPOINT_URL=http://localhost:9000
S3_ACCESS_KEY=rustfsadmin
S3_SECRET_KEY=rustfsadmin
S3_BUCKET=datalake

# Mock Payment Gateway API
PAYMENT_API_URL=http://localhost:8000
```

Khi chạy container `ingestion` qua `docker compose run --rm ingestion`, override trong `compose.yml` thành `POSTGRES_HOST=postgres`, `S3_ENDPOINT_URL=http://rustfs:9000`, `PAYMENT_API_URL=http://mock-payment-api:8000`.

## 3. Nguồn dữ liệu 1: Order DB (PostgreSQL)

### 3.1. Schema bảng `public.orders`

```sql
CREATE TABLE IF NOT EXISTS public.orders (
    order_id        VARCHAR(32) PRIMARY KEY,
    customer_id     VARCHAR(32) NOT NULL,
    customer_email  VARCHAR(255),          -- Phục vụ bài toán PII Masking ở M4
    customer_phone  VARCHAR(32),           -- Phục vụ bài toán PII Masking ở M4
    amount          NUMERIC(18, 2) NOT NULL,
    currency        VARCHAR(10) NOT NULL DEFAULT 'VND',
    status          VARCHAR(20) NOT NULL,  -- PENDING | PAID | FAILED | CANCELLED | REFUNDED
    created_at      TIMESTAMPTZ NOT NULL,  -- Lưu chuẩn UTC
    updated_at      TIMESTAMPTZ NOT NULL   -- Cột dùng để pull incremental theo --date
);
```

### 3.2. Dữ liệu seed trong PostgreSQL

Dữ liệu cần phủ ít nhất 4 ngày liên tiếp (ví dụ `2026-11-19`, `2026-11-20`, `2026-11-21`, `2026-11-22`) để học viên chạy incremental 3 ngày ở M1 (`2026-11-20` đến `2026-11-22`) và có thêm ngày kế tiếp để kiểm tra SCD Type 2 ở M2. Mỗi ngày seed khoảng 100 đến 300 dòng, đủ nhẹ cho laptop sinh viên nhưng vẫn test được chunking và pagination.

Cần cài sẵn 4 nhóm dữ liệu sau trong `orders`:

1. Dữ liệu hợp lệ chiếm khoảng 90%, có `amount > 0`, `currency = 'VND'`, `updated_at` theo UTC (`+00:00`).
2. Dữ liệu đổi trạng thái qua ngày (dùng cho SCD Type 2 ở M2): ít nhất 5 đến 10 `order_id` tạo ngày `2026-11-20` với `status = 'PENDING'`, sang ngày `2026-11-21` đổi thành `PAID` (cập nhật `updated_at` sang `2026-11-21`), và một số đơn chuyển sang `REFUNDED` ở ngày `2026-11-22`.
3. Dữ liệu lỗi cấu trúc (dùng cho Quarantine `orders` ở M1 và PII Masking ở M4): ít nhất 3 đến 5 dòng mỗi ngày vi phạm rule Pydantic nhưng vẫn điền `customer_email` và `customer_phone` giả lập, ví dụ `amount <= 0` (`-50000.00` hoặc `0.00`), `currency = 'XYZ'`, `customer_id` rỗng hoặc `status` ngoài danh sách cho phép.
4. Đơn thiếu bên Payment Gateway (`MISSING_IN_GATEWAY` ở M2): ít nhất 3 đến 5 đơn có `status = 'PAID'` trong `orders` nhưng không có giao dịch thành công tương ứng bên `mock-payment-api`.

## 4. Nguồn dữ liệu 2: Mock Payment Gateway (REST API)

### 4.1. Endpoints

- `GET /health` trả về `{"status": "ok"}` (`200 OK`).
- `GET /api/v1/payments` nhận các query params:
  - `date` (bắt buộc, định dạng `YYYY-MM-DD`): lọc giao dịch phát sinh trong ngày theo giờ địa phương của Gateway (`GMT+7`).
  - `page` (tùy chọn, mặc định `1`, `>= 1`).
  - `limit` (tùy chọn, mặc định `50` hoặc `100`, tối đa `200`).

Mẫu response `200 OK`:

```json
{
  "data": [
    {
      "txn_id": "TXN-20261120-0001",
      "order_id": "ORD-20261120-0001",
      "amount": "250000.00",
      "currency": "VND",
      "payment_method": "MOMO",
      "status": "SUCCESS",
      "paid_at": "2026-11-20T14:35:10+07:00"
    }
  ],
  "pagination": {
    "page": 1,
    "limit": 50,
    "total_items": 135,
    "total_pages": 3,
    "has_next": true
  }
}
```

Trường `amount` trả dạng string `"250000.00"` (hoặc JSON number giữ đúng 2 chữ số thập phân) để Python parse thẳng sang `Decimal` mà không mất độ chính xác.

### 4.2. Lỗi giả lập và edge cases cần cài trong API

1. Lệch múi giờ: toàn bộ `paid_at` trả theo ISO-8601 với offset `+07:00` (GMT+7), khác với UTC của Order DB. Nên có vài giao dịch sát ranh giới ngày (`2026-11-20T23:55:00+07:00` tức `16:55 UTC`, hoặc `00:15+07:00` tức `17:15 UTC` hôm trước) để học viên xử lý khi chuẩn hóa ở M2.
2. Lỗi mạng tạm thời: giả lập HTTP `500 Internal Server Error` và `429 Too Many Requests` (kèm header `Retry-After: 1`) ở một số request nhất định (ví dụ lần đầu gọi `page=2` trả `500`, lần hai trả `429`, lần ba trả `200`), đủ ổn định để `pytest` và chạy thật đều tái hiện được mà không treo vô hạn. Nếu thiếu hoặc sai định dạng `date`, trả `400 Bad Request` để học viên phân biệt lỗi vĩnh viễn không retry.
3. Các ca dữ liệu cần có trong `payments`:
   - Trùng `txn_id` khi phân trang: 2 đến 3 giao dịch lặp lại giữa cuối trang `k` và đầu trang `k+1` (phục vụ dedup ở M2).
   - Quan hệ 1 đơn hàng nhiều lần thanh toán: ít nhất 3 đến 5 `order_id` có 2 đến 3 giao dịch `status = 'FAILED'` trước khi có 1 giao dịch `status = 'SUCCESS'`.
   - Lệch tiền (`AMOUNT_MISMATCH`): ít nhất 3 đến 5 giao dịch `SUCCESS` có `amount` lệch với `orders.amount` (ví dụ lệch `10000.00` VND).
   - Thanh toán mồ côi (`ORPHAN_PAYMENT`): ít nhất 2 đến 3 giao dịch `SUCCESS` có `order_id` không tồn tại trong `orders` (hoặc `order_id = null`).
   - Dữ liệu lỗi cấu trúc (Quarantine `payments`): ít nhất 3 đến 5 bản ghi mỗi ngày có `amount = -50000`, `order_id` rỗng hoặc `null`, `currency = "INVALID"`, hoặc `paid_at = "not-a-date"`.

## 5. Bộ Starter Scaffold (`fintech-de-template`)

### 5.1. Cấu trúc thư mục phát cho học viên

```text
fintech-de-template/
├── .dockerignore
├── .env.example
├── .gitignore                 # Chặn .env, .venv/, __pycache__/, *.pyc, *.parquet, *.jsonl, *.log
├── compose.yml                # Dùng image GHCR từ mock-fintech-env (postgres, mock-payment-api) + rustfs
├── pyproject.toml             # Khai báo dependencies + cấu hình pytest/ruff/pyrefly
├── README.md                  # Hướng dẫn fork repo, khởi chạy và sync upstream
├── scripts/
│   └── check_env.py           # Script kiểm tra kết nối Postgres, RustFS, Mock API (Buổi 1)
└── ingestion/
    ├── __init__.py
    ├── Dockerfile             # Dockerfile mẫu (chú thích sẵn các bước cho Buổi 8)
    ├── config.py              # Khung Settings(BaseSettings) cho Buổi 2
    ├── logger.py              # Hoàn thiện sẵn với loguru (format: timestamp | level | module:func:line | msg)
    ├── extractors/
    │   ├── __init__.py
    │   ├── order_extractor.py # Khung hàm + docstring cho Buổi 4
    │   └── payment_extractor.py # Khung hàm + docstring cho Buổi 5
    ├── validators/
    │   ├── __init__.py
    │   └── schemas.py         # Khung Pydantic model cho Buổi 6
    ├── loaders/
    │   ├── __init__.py
    │   └── s3_writer.py       # Khung hàm build_partition_key(), write_parquet(), write_jsonl() cho Buổi 3
    ├── run.py                 # Khung CLI (--source, --date) cho Buổi 7
    └── tests/                 # Bộ pytest phân theo buổi (test_buoi2.py .. test_buoi7.py)
```

### 5.2. Interface khung trong Scaffold

Để bộ `pytest` chấm bài chạy khớp, các file khung cần định nghĩa sẵn chữ ký hàm:

- `ingestion/config.py`: `class Settings(BaseSettings)` và `settings = Settings()` với các thuộc tính lowercase khớp `.env.example`: `postgres_host`, `postgres_port`, `postgres_user`, `postgres_password`, `postgres_db`, `s3_endpoint_url`, `s3_access_key`, `s3_secret_key`, `s3_bucket`, `payment_api_url`.
- `ingestion/loaders/s3_writer.py`:
  - `build_partition_key(source: str, run_date: date, layer: str = "raw", filename: str | None = None) -> str` trả về `raw/{source}/year=YYYY/month=MM/day=DD/{source}.parquet` hoặc `quarantine/{source}/year=YYYY/month=MM/day=DD/errors.jsonl`.
  - `write_parquet(records: list[dict], schema: pa.Schema, s3_key: str) -> int` (trả về số byte hoặc số dòng).
  - `write_jsonl(records: list[dict], s3_key: str) -> int`.
- `ingestion/validators/schemas.py`:
  - `OrderRecord(BaseModel)` và `PaymentRecord(BaseModel)` dùng `Decimal` cho `amount` (`gt=0`), giữ nguyên múi giờ gốc ở tầng `raw/`.
  - `validate_records(raw_records: list[dict], model_cls) -> tuple[list[dict], list[dict]]` trả về `(valid_records, quarantine_records)`, mỗi phần tử quarantine gồm `raw_record` và `error_reason`.
- `ingestion/run.py`:
  - Hỗ trợ `python -m ingestion.run --source {orders|payments|all} --date YYYY-MM-DD`.
  - `Dockerfile` dùng `ENTRYPOINT ["python", "-m", "ingestion.run"]` để `docker compose run --rm ingestion --source all --date 2026-11-20` chạy thẳng.

### 5.3. Bộ `pytest` theo từng buổi

- Buổi 2: `Settings` đọc được từ `.env`, không hardcode secret, kết nối được PostgreSQL và đọc thử 10 dòng.
- Buổi 3: `build_partition_key` zero-padding đúng (`month=05`, `day=09`), đọc và ghi Parquet giữ nguyên kiểu `pa.decimal128(18, 2)`.
- Buổi 4: `order_extractor` lọc đúng cửa sổ `--date` theo `updated_at`, không ép `amount` sang `float`.
- Buổi 5: mock HTTP `500` và `429` để kiểm tra `payment_extractor` retry thành công, dừng ngay với `400`, và kéo đủ tất cả trang.
- Buổi 6: `validate_records` tách đúng bản ghi âm tiền, thiếu `order_id` hoặc sai ngày sang quarantine kèm `error_reason`, không làm sập luồng hợp lệ.
- Buổi 7: kiểm tra tham số CLI và tính idempotent (ghi đè cùng partition key không làm tăng số file hay số dòng).
