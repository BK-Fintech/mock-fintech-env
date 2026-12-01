# Final Project: Hệ thống xử lý & đối soát dữ liệu giao dịch

## 1. Mô tả

- **Bài toán:** Khi khách hàng mua hàng trên sàn E-commerce và thanh toán qua cổng thanh toán/ví điện tử, dữ liệu nằm ở 2 hệ thống độc lập: Order Service (database) và Payment Gateway (API). Do lỗi mạng, timeout, bug, v.v., dữ liệu 2 bên thường bị lệch (khách bị trừ tiền nhưng đơn hàng báo chưa thanh toán, hoặc hệ thống ghi nhận 2 lần cùng 1 giao dịch,...).
- **Nhiệm vụ:** Xây dựng pipeline gom dữ liệu về, chuẩn hoá, lưu vết lịch sử (Audit trail), đối soát tự động để tạo ra dữ liệu sạch phục vụ các hệ thống vận hành phía sau (kế toán, hoàn tiền tự động,...); bổ sung luồng xử lý realtime để cảnh báo tức thời và tích hợp AI để kiểm soát chất lượng pipeline cũng như chẩn đoán sự cố.

---

## 2. Kiến trúc tổng thể

Toàn bộ dự án trong cả khoá học được đóng gói vào **1 Git repository duy nhất**:

```text
[NGUỒN DỮ LIỆU GIẢ LẬP (Giảng viên cung cấp sẵn Docker)]
├── 1. Order DB (PostgreSQL) ───────────────┐
├── 2. Payment Gateway (Mock REST API) ─────┼──► (Batch: M1 -> M2)
└── 3. Transaction Event Stream (Kafka) ────┴──► (Realtime: M3)
        │
        ▼
[MODULE 1: BATCH INGESTION SERVICE (Python + Docker) - 8 buổi]
├── Pull Incremental (Time-window theo --date) + Retry + Validate Schema (Pydantic)
├── Bản ghi lỗi cấu trúc ──► Dead-Letter Queue (RustFS /quarantine)
└── Bản ghi hợp lệ ────────► Data Lake (RustFS /raw - định dạng Parquet)
        │
        ▼
[MODULE 2: BATCH TRANSFORMATION & RECONCILIATION (dbt Core + DuckDB) - 8 buổi]
├── Silver Layer: Làm sạch, Khử trùng (Dedup), Chuẩn hóa UTC & DECIMAL(18,2)
├── Audit Layer : dbt Snapshot (SCD Type 2) lưu lịch sử đổi trạng thái đơn hàng
├── Gold Layer  : Bảng Đối soát (reconciled_transactions) phân loại lệnh lệch
└── Data Quality: Bộ dbt tests tự động chặn dữ liệu bẩn/lệch chuẩn
        │
        ▼
[MODULE 3: REALTIME DATA PROCESSING (Apache Kafka) - 6 buổi | Chốt chi tiết sau M2]
├── Chuyển bài toán thu thập & phát hiện bất thường sang xử lý thời gian thực
├── Cô lập sự kiện lỗi (Dead-Letter Topic)
└── Cảnh báo tức thời khi phát hiện giao dịch lệch/treo tiền
        │
        ▼
[MODULE 4: AI-NATIVE DE LAYER (Dev-time & Run-time AI) - 8 buổi | Chốt chi tiết sau M2]
├── Dev-time AI : Quy chuẩn code cho AI Agent & kiểm tra chất lượng tự động trên CI
└── Run-time AI : Hỗ trợ đọc log lỗi, che giấu PII (PII Masking) & gợi ý chẩn đoán sự cố (có Fallback)
```

---

## 3. Input / Output

### A. Input (Giảng viên chuẩn bị sẵn)

1. **Order DB (PostgreSQL):** Bảng `orders` chứa thông tin đơn hàng (có kèm các cột thông tin khách hàng giả lập như `customer_email`, `customer_phone` để phục vụ bài toán PII Masking ở Module 4).
2. **Payment Gateway (Mock REST API):** Cố tình thiết kế múi giờ khác với DB để học viên chuẩn hoá, thỉnh thoảng trả lỗi HTTP `500`/`429` để ép viết logic retry, trả trùng `txn_id` để xử lý dedup,...
3. **Transaction Event Stream (Kafka):** Bộ Event Producer giả lập trong `mock-fintech-env` tự động bắn sự kiện đơn hàng & thanh toán vào Kafka theo thời gian thực.

### B. Output (Học viên cần tạo được)

- **Bảng đối soát (`reconciled_transactions`):** Khớp nối 2 nguồn và gắn nhãn trạng thái kỹ thuật cho từng giao dịch.
- **Bảng Audit Trail (`dim_orders_history` - SCD Type 2):** Lưu toàn bộ dấu vết thời gian giữa các lần chuyển trạng thái của 1 đơn hàng.
- **Dead-Letter Queue / Topic:** Lưu các bản ghi rác/sai kèm lý do bị loại để kiểm tra sau, tránh pipeline sập vì vài dòng dữ liệu lỗi.
- **Cảnh báo Realtime & AI Triage:** Phát hiện lệch/treo tiền tức thời qua Kafka và báo cáo phân tích lỗi tự động bằng AI.

---

## 4. Các project con

Project chia thành 4 phần incremental, là output của từng module (cùng nằm trong 1 Git repo):

### Module 1 (8 buổi — Output: PR / tag `v1.0`)

Học viên bắt đầu từ bộ starter scaffold cung cấp sẵn (giảm dần hỗ trợ qua các module) và hoàn thiện thư mục `ingestion/` đạt đầy đủ các tiêu chí sau:

- **Cách chạy (CLI & Docker):** Chạy được bằng 1 lệnh duy nhất (hỗ trợ chạy từng nguồn hoặc tất cả theo ngày):
  ```bash
  docker compose run --rm ingestion --source all --date 2026-11-20
  ```
- **Đầu ra trên RustFS (Data Lake):**
  - Dữ liệu hợp lệ:
    - `s3://datalake/raw/orders/year=2026/month=11/day=20/orders.parquet`
    - `s3://datalake/raw/payments/year=2026/month=11/day=20/payments.parquet`
  - Dữ liệu lỗi (sai kiểu, thiếu trường bắt buộc, số tiền âm) cách ly tại:
    - `s3://datalake/quarantine/{source}/year=2026/month=11/day=20/errors.jsonl` cho cả `orders` và `payments` (chứa cả raw record — bao gồm các trường PII ở `orders` phục vụ Module 4 — và thông báo lỗi từ Pydantic).
- **Tiêu chí kỹ thuật bắt buộc (Checklist chấm điểm):**
  - **Không hardcode:** Toàn bộ DB credentials, API URL, RustFS keys đọc từ biến môi trường (`.env`).
  - **Chịu lỗi API:** Vượt qua được các lỗi HTTP `500`/`429` giả lập từ Mock Payment API nhờ Retry + Backoff, kéo đủ tất cả các trang.
  - **Chuẩn kiểu dữ liệu Fintech & Tách lớp Bronze:** Cột số tiền trong file Parquet **bắt buộc** phải là kiểu `DECIMAL` (tuyệt đối không dùng `Float` hoặc `String`); kiểm tra định dạng ngày giờ hợp lệ nhưng **giữ nguyên múi giờ gốc của nguồn** ở tầng `raw/` (Bronze) để Module 2 chuẩn hóa toàn bộ sang UTC ở tầng Silver.
  - **Idempotent:** Chạy lại lệnh cho cùng 1 ngày 3 lần liên tiếp thì số file và số dòng trong phân vùng ngày đó trên RustFS không thay đổi.
  - **Logging & Testing:** Có log rõ ràng (tổng số dòng đọc được, số dòng hợp lệ, số dòng đẩy vào quarantine, thời gian chạy) và có tối thiểu 3–5 unit test chạy xanh với `pytest`.

### Module 2 (8 buổi — Output: tag `v2.0`)

Học viên bắt đầu từ khung `dbt_project` tối giản cấp sẵn (giảm dần scaffold so với Module 1), hoàn thiện `sql_exploration/` (Buổi 1–2) và `dbt_project/` trong cùng Git Repository với Module 1 đạt các yêu cầu sau:

- **Cách chạy (Dockerized dbt & Batch Orchestration):**
  ```bash
  docker compose run --rm dbt build
  ```
  _(Lưu ý: Khóa học chủ đích lược bỏ các công cụ Orchestrator nặng như Airflow để sinh viên tập trung vào core DE; các batch service `ingestion`/`dbt` dùng Docker Compose `profiles: ["batch"]` để không tự chạy khi `up -d`, và luồng nối Batch M1 -> M2 được chạy tuần tự qua `scripts/run_batch.sh`.)_
- **Đầu ra bắt buộc (Trong DuckDB & Xuất ra RustFS tầng `/gold`):**
  - **Tầng Silver:** `stg_orders`, `stg_payments` (đã khử trùng `txn_id`, chuẩn hóa UTC, kiểu `DECIMAL(18, 2)`).
  - **Tầng Audit Trail:** `dim_orders_history` (SCD Type 2 từ dbt snapshot, ghi nhận đầy đủ lịch sử chuyển trạng thái đơn hàng).
  - **Tầng Gold (Serving Layer):** `reconciled_transactions` (xử lý Incremental trong DuckDB với khóa surrogate `reconciliation_id` và export bản snapshot sạch ra `s3://datalake/gold/reconciled_transactions.parquet` cùng `s3://datalake/gold/dim_orders_history.parquet` trên RustFS) chứa đầy đủ trạng thái đối soát: `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_GATEWAY`, `ORPHAN_PAYMENT`.
- **Tiêu chí kỹ thuật bắt buộc:**
  - **Lưu trữ bền vững & Đọc/Ghi trực tiếp RustFS:** Mount Docker volume cho file `.duckdb` (để giữ state cho SCD Type 2 và Incremental khi chạy `docker compose run --rm`); kết nối DuckDB với RustFS qua S3 API, không copy file Parquet thủ công vào máy. Trong `profiles.yml`, đặt giá trị mặc định cho `env_var(..., 'dummy')` để CI `dbt parse` ở Module 4 chạy được không cần credentials thật.
  - **Không nhân bản dữ liệu:** Xử lý đúng trường hợp 1 đơn hàng có nhiều lần thanh toán (thất bại rồi thành công) khi đối soát.
  - **Incremental & Idempotent:** Chạy `dbt build` nhiều lần liên tiếp cho cùng dữ liệu đầu vào không làm trùng lặp bản ghi; dùng `unique_key='reconciliation_id'` (hỗ trợ cả `ORPHAN_PAYMENT` thiếu `order_id`) và xử lý được giao dịch vắt ngày (cross-day late-arriving payment).
  - **Data Contracts & Testing:** Bật `contract: enforced: true` cho bảng Gold; có đầy đủ Generic tests (`unique`, `not_null`, `accepted_values`) và tối thiểu 2 Singular tests kiểm tra logic đối soát tài chính.
  - **Documentation:** Chạy được `dbt docs generate`, có mô tả rõ ràng cho các bảng và cột chính trong file YAML.

### Module 3 (6 buổi — Output: tag `v3.0`)

> _(Phạm vi định hướng — Yêu cầu kỹ thuật chi tiết & checklist chấm điểm sẽ được chốt sau khi kết thúc Module 2 dựa trên tốc độ tiếp thu của lớp)_

Học viên mở rộng repo hiện có với luồng xử lý thời gian thực (thư mục dự kiến `streaming/`) nhằm chuyển bài toán xử lý & phát hiện lệch dữ liệu từ Batch (Module 1–2) sang Realtime:

- **Mục tiêu cốt lõi:**
  - **Consume event stream (Kafka):** Đọc và xử lý sự kiện đơn hàng & thanh toán theo thời gian thực ngay khi phát sinh.
  - **Chịu lỗi an toàn (DLT):** Tách các sự kiện lỗi cấu trúc/sai schema sang Dead-Letter Topic để pipeline không bị gián đoạn.
  - **Cảnh báo tức thời & Độ tin cậy:** Phát hiện sớm các giao dịch bất thường (lệch tiền, lỗi thanh toán lặp, đơn treo) và đảm bảo xử lý tin cậy (tránh mất dữ liệu hoặc bắn trùng cảnh báo khi khởi động lại).

### Module 4 (8 buổi — Output: tag `v4.0`)

> _(Phạm vi định hướng — Yêu cầu kỹ thuật chi tiết & checklist chấm điểm sẽ được chốt sau khi kết thúc Module 2 dựa trên tốc độ tiếp thu của lớp)_

Học viên hoàn thiện lớp AI-Ops (thư mục dự kiến `ai_ops/`) và đóng gói tài liệu Capstone cho **2 buổi thuyết trình cuối**:

- **Mục tiêu cốt lõi:**
  - **Dev-time AI & CI Quality Checks:** Thiết lập bộ quy chuẩn kỹ thuật Fintech DE cho AI (`AGENTS.md`) và quy trình kiểm tra chất lượng code tự động trên GitHub Actions khi mở Pull Request.
  - **Run-time AI (Incident Triage):** Xây dựng công cụ AI tự đọc log/dữ liệu lỗi từ pipeline Batch & Realtime, bắt buộc qua bước **PII Masking & Secret Redaction** trước khi gửi tới LLM và có cơ chế **Fallback** an toàn khi LLM lỗi.
  - **Đóng gói Capstone:** Hoàn thiện `README.md` gồm kiến trúc End-to-End, hướng dẫn chạy hệ thống và kịch bản demo sự cố trước hội đồng.
- **Phần mở rộng (Bonus / Optional):** Có thể bổ sung AI PR Reviewer trên CI hoặc Read-Only MCP Server tùy theo năng lực và tiến độ lớp.

---

## 5. Cấu trúc folder mẫu

```text
fintech-de-template/
├── compose.yml                # Chạy Postgres, RustFS, Mock API (profiles: ["batch"] cho M1/M2 & volume DuckDB; mở rộng Kafka ở M3)
├── scripts/
│   └── run_batch.sh           # (M2) Bash script chạy tuần tự Batch M1 -> M2
├── ingestion/                 # (M1) Code Python kéo dữ liệu + Pydantic validation
├── sql_exploration/           # (M2 Buổi 1-2) Script SQL khám phá & làm sạch trên DuckDB
├── dbt_project/               # (M2) Models (Silver/Gold), Snapshots (SCD2), Tests
├── streaming/                 # (M3 - Dự kiến) Xử lý luồng realtime (chốt chi tiết sau M2)
├── ai_ops/                    # (M4 - Dự kiến) AI Incident Triage & Dev-time AI (chốt chi tiết sau M2)
├── AGENTS.md                  # (M4 - Dự kiến) Bộ quy chuẩn code Fintech DE cho AI Agent
├── .github/workflows/ci.yml   # (M4 - Dự kiến) CI quality checks
└── README.md                  # Sơ đồ kiến trúc & hướng dẫn chạy hệ thống
```
