# Final Project: Hệ thống xử lý & đối soát dữ liệu giao dịch

## 1. Mô tả bài toán

Một sàn thương mại điện tử sử dụng hai hệ thống để xử lý việc mua hàng. **Hệ thống đơn hàng** ghi nhận khách đã đặt gì, số tiền cần thu và trạng thái của đơn. **Cổng thanh toán** xử lý việc thu tiền và ghi nhận kết quả của từng lần thanh toán. Để xác nhận một đơn đã được thanh toán đúng, sàn cần kiểm tra khoản tiền đã thu có thuộc về đơn đó và có khớp với số tiền cần thu hay không. Quá trình kiểm tra này gọi là **đối soát**.

Hai hệ thống cập nhật dữ liệu độc lập. Nếu thông báo kết quả đến chậm hoặc bị gián đoạn, cổng thanh toán có thể đã thu tiền trong khi hệ thống đơn hàng vẫn hiển thị *Chờ thanh toán*. Khách hàng cũng có thể thử lại sau khi thanh toán thất bại, khiến một đơn hàng có nhiều bản ghi thanh toán. Khi phát sinh chênh lệch, bộ phận vận hành cần biết đơn nào đã thu đúng tiền, trường hợp nào cần kiểm tra và có thể tra cứu lịch sử xử lý ở đâu.

### Nhiệm vụ của học viên

- **Thu thập dữ liệu** đơn hàng từ cơ sở dữ liệu và dữ liệu giao dịch từ API của cổng thanh toán.
- **Kiểm tra dữ liệu đầu vào.** Lưu riêng các bản ghi thiếu trường hoặc sai định dạng, kèm lý do để có thể kiểm tra lại.
- **Chuẩn hóa dữ liệu** về cùng múi giờ và kiểu dữ liệu số tiền. Loại bỏ bản ghi bị lặp và giữ thông tin về từng lần thanh toán của một đơn hàng.
- **Đối soát và lập bảng kết quả.** Xác định giao dịch nào khớp, giao dịch nào lệch số tiền, đơn nào chưa tìm thấy bản ghi thanh toán và khoản thanh toán nào chưa tìm thấy đơn hàng tương ứng.
- **Lưu lịch sử thay đổi trạng thái đơn hàng** để người vận hành biết trạng thái đã thay đổi ra sao và vào thời điểm nào.
- **Theo dõi sự kiện theo thời gian thực.** Phát cảnh báo khi phát hiện giao dịch lệch số tiền, thanh toán thất bại nhiều lần hoặc đơn hàng chờ thanh toán quá thời gian quy định.
- **Tích hợp AI để hỗ trợ kiểm tra mã nguồn và chẩn đoán sự cố.** Khi luồng xử lý gặp lỗi, hệ thống che thông tin nhạy cảm trước khi gửi nhật ký và mẫu dữ liệu cho AI để tổng hợp sự cố, nêu nguyên nhân có khả năng xảy ra và đề xuất bước kiểm tra.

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
[MODULE 1: BATCH INGESTION SERVICE (Python + Docker)]
├── Pull Incremental (Watermark) + Retry + Validate Schema (Pydantic)
├── Bản ghi lỗi cấu trúc ──► Dead-Letter Queue (RustFS /quarantine)
└── Bản ghi hợp lệ ────────► Data Lake (RustFS /raw - định dạng Parquet)
        │
        ▼
[MODULE 2: BATCH TRANSFORMATION & RECONCILIATION (dbt Core + DuckDB)]
├── Silver Layer: Làm sạch, Khử trùng (Dedup), Chuẩn hóa UTC & DECIMAL(18,2)
├── Audit Layer : dbt Snapshot (SCD Type 2) lưu lịch sử đổi trạng thái đơn hàng
├── Gold Layer  : Bảng Đối soát (reconciled_transactions) phân loại lệnh lệch
└── Data Quality: Bộ dbt tests tự động chặn dữ liệu bẩn/lệch chuẩn
        │
        ▼
[MODULE 3: REALTIME DATA PLATFORM (Apache Kafka + Docker)]
├── Tiêu thụ & xử lý sự kiện giao dịch thời gian thực (Order & Payment Events)
├── Dead-Letter Topic (DLT) cho sự kiện lỗi cấu trúc
└── Cảnh báo tức thời về Slack/Telegram/Discord khi phát hiện lệch/treo tiền
        │
        ▼
[MODULE 4: AI-NATIVE DE LAYER (Dev-time & Run-time AI)]
├── Dev-time AI : Bộ Rules (AGENTS.md) + AI PR Reviewer trên GitHub Actions
└── Run-time AI : AI Incident Triage Bot + Read-Only MCP Server (Python + LLM API)
                  Tự đọc Log lỗi Batch/Kafka + Schema + Mẫu dữ liệu lỗi (đã PII Masking)
                  ──► Gửi Báo cáo Nguyên nhân gốc rễ & Gợi ý sửa code về Slack/Telegram/GitHub
```

---

## 3. Input / Output

### A. Input (Giảng viên chuẩn bị sẵn)
1. **Order DB (PostgreSQL):** Bảng `orders` chứa thông tin đơn hàng (có kèm các cột thông tin khách hàng giả lập như `customer_email`, `customer_phone` để phục vụ bài toán PII Masking ở Module 4).
2. **Payment Gateway (Mock REST API):** Cố tình thiết kế múi giờ khác với DB để học viên chuẩn hoá, thỉnh thoảng trả lỗi HTTP `500`/`429` để ép viết logic retry, trả trùng `txn_id` để xử lý dedup,...
3. **Transaction Event Stream (Kafka):** Bộ Event Producer giả lập trong `mock-fintech-env` tự động bắn sự kiện đơn hàng & thanh toán vào Kafka theo thời gian thực.

### B. Output (Học viên cần tạo được và nộp)

- **Pipeline nạp dữ liệu (M1):** Dữ liệu đơn hàng và thanh toán hợp lệ ở dạng Parquet theo ngày tại RustFS `/raw`. Bản ghi lỗi và lý do bị loại được lưu tại `/quarantine` để kiểm tra.
- **Dữ liệu đối soát batch (M2):** Các bảng Silver `stg_orders` và `stg_payments` đã làm sạch và chuẩn hóa. Bảng lịch sử `dim_orders_history` (SCD Type 2) ghi nhận các lần đổi trạng thái đơn hàng. Bảng Gold `reconciled_transactions` trong DuckDB và bản xuất Parquet ở RustFS ghi kết quả đối soát theo bốn trạng thái: `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_GATEWAY` và `ORPHAN_PAYMENT`.
- **Xử lý giao dịch realtime (M3):** Cảnh báo khi phát hiện giao dịch bất thường, gửi qua kênh thông báo hoặc lưu vào `realtime_alerts`. Sự kiện thanh toán sai cấu trúc vào `payments.dlt` kèm lý do.
- **Kiểm tra mã nguồn và chẩn đoán sự cố bằng AI (M4):** Quy chuẩn dự án, workflow kiểm tra và review PR, MCP chỉ đọc để tra cứu, cùng báo cáo chẩn đoán tự động dựa trên dữ liệu đã che thông tin nhạy cảm. Khi LLM không khả dụng, hệ thống vẫn gửi cảnh báo sự cố.
- **Bộ nộp Final Project:** Một Git repository tích hợp cả bốn module, có mã nguồn, cấu hình Docker Compose, bộ kiểm thử và `README.md` hướng dẫn chạy hệ thống và demo. Học viên nộp **bộ slide thuyết trình theo template chính thức do khóa học cung cấp** cùng bộ nộp Final Project và sử dụng slide trong buổi bảo vệ.

---

## 4. Các project con
Project chia thành 4 phần incremental, là output của từng module (cùng nằm trong 1 Git repo):

### Module 1 (Output: PR / tag `v1.0`)
Học viên hoàn thành thư mục `ingestion/` đạt đầy đủ các tiêu chí sau:

- **Cách chạy (CLI & Docker):** Chạy được bằng 1 lệnh duy nhất (hỗ trợ chạy từng nguồn hoặc tất cả theo ngày):
  ```bash
  docker compose run --rm ingestion --source all --date 2026-11-20
  ```
- **Đầu ra trên RustFS (Data Lake):**
  - Dữ liệu hợp lệ:
    - `s3://datalake/raw/orders/year=2026/month=11/day=20/orders.parquet`
    - `s3://datalake/raw/payments/year=2026/month=11/day=20/payments.parquet`
  - Dữ liệu lỗi (sai kiểu, thiếu trường bắt buộc, số tiền âm) cách ly tại:
    - `s3://datalake/quarantine/payments/year=2026/month=11/day=20/errors.jsonl` (chứa cả raw record và thông báo lỗi từ Pydantic).
- **Tiêu chí kỹ thuật bắt buộc (Checklist chấm điểm):**
  - **Không hardcode:** Toàn bộ DB credentials, API URL, RustFS keys đọc từ biến môi trường (`.env`).
  - **Chịu lỗi API:** Vượt qua được các lỗi HTTP `500`/`429` giả lập từ Mock Payment API nhờ Retry + Backoff, kéo đủ tất cả các trang.
  - **Chuẩn kiểu dữ liệu Fintech:** Cột số tiền trong file Parquet phải là kiểu `Decimal` (hoặc string giữ nguyên độ chính xác), tuyệt đối không dùng `Float`.
  - **Idempotent:** Chạy lại lệnh cho cùng 1 ngày 3 lần liên tiếp thì số file và số dòng trong phân vùng ngày đó trên RustFS không thay đổi.
  - **Logging & Testing:** Có log rõ ràng (tổng số dòng đọc được, số dòng hợp lệ, số dòng đẩy vào quarantine, thời gian chạy) và có tối thiểu 3–5 unit test chạy xanh với `pytest`.

### Module 2 (Output: tag `v2.0`)
Học viên hoàn thiện thư mục `dbt_project/` trong cùng Git Repository với Project 1 đạt các yêu cầu sau:

- **Cách chạy (Dockerized dbt & Batch Orchestration):**
  ```bash
  docker compose run --rm dbt build
  ```
  *(Lưu ý: Khóa học chủ đích lược bỏ các công cụ Orchestrator nặng như Airflow để sinh viên tập trung vào core DE; luồng nối Batch M1 -> M2 được chạy tuần tự qua bash script.)*
- **Đầu ra bắt buộc (Trong DuckDB & Xuất ra RustFS tầng `/gold`):**
  - **Tầng Silver:** `stg_orders`, `stg_payments` (đã khử trùng `txn_id`, chuẩn hóa UTC, kiểu `DECIMAL(18, 2)`).
  - **Tầng Audit Trail:** `dim_orders_history` (SCD Type 2 từ dbt snapshot, ghi nhận đầy đủ lịch sử chuyển trạng thái đơn hàng).
  - **Tầng Gold (Serving Layer):** `reconciled_transactions` (xử lý Incremental trong DuckDB và export bản snapshot sạch ra `s3://datalake/gold/reconciled_transactions.parquet` trên RustFS) chứa đầy đủ trạng thái đối soát: `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_GATEWAY`, `ORPHAN_PAYMENT`.
- **Tiêu chí kỹ thuật bắt buộc:**
  - **Đọc/Ghi trực tiếp RustFS:** Kết nối DuckDB với RustFS qua S3 API, không copy file Parquet thủ công vào máy.
  - **Không nhân bản dữ liệu:** Xử lý đúng trường hợp 1 đơn hàng có nhiều lần thanh toán (thất bại rồi thành công) khi đối soát.
  - **Incremental & Idempotent:** Chạy `dbt build` nhiều lần liên tiếp cho cùng dữ liệu đầu vào không làm trùng lặp bản ghi.
  - **Data Contracts & Testing:** Bật `contract: enforced: true` cho bảng Gold; có đầy đủ Generic tests (`unique`, `not_null`, `accepted_values`) và tối thiểu 2 Singular tests kiểm tra logic đối soát tài chính.
  - **Documentation:** Chạy được `dbt docs generate`, có mô tả rõ ràng cho các bảng và cột chính trong file YAML.

### Module 3 (Output: tag `v3.0`)
> *(Outline chi tiết do giảng viên phụ trách Module 3 biên soạn)*

Học viên hoàn thiện thư mục `streaming/` trong cùng Git Repository và tích hợp vào `compose.yml` đạt các yêu cầu sau:

- **Cách chạy (Dockerized Streaming):**
  ```bash
  docker compose up -d kafka streaming-processor
  ```
- **Đầu ra bắt buộc (Kafka Topics & Realtime Alerting):**
  - **Input Topics:** `orders.events`, `payments.events` (dùng `order_id` làm Partition Key để đảm bảo thứ tự sự kiện theo từng đơn hàng).
  - **Dead-Letter Topic (DLT):** `payments.dlt` chứa các sự kiện lỗi cấu trúc/sai schema kèm thông báo lỗi để kiểm tra sau.
  - **Realtime Alerting:** Phát hiện tức thời (trong vài giây) các giao dịch bất thường (lệch số tiền giữa event Order & Payment, thanh toán `FAILED` nhiều lần, hoặc đơn hàng treo quá thời gian chờ) và đẩy cảnh báo về Slack/Telegram/Discord (hoặc lưu vào `realtime_alerts`).
- **Tiêu chí kỹ thuật bắt buộc (Checklist chấm điểm):**
  - **Không hardcode:** Toàn bộ Kafka bootstrap servers, tên topic, webhook URLs đọc từ biến môi trường (`.env`).
  - **Độ tin cậy & Thứ tự:** Tắt auto-commit; chỉ commit offset sau khi xử lý xong (*At-least-once*) kết hợp kiểm tra trùng lặp (*Idempotent*) để tránh bắn trùng cảnh báo khi consumer khởi động lại.
  - **Chịu lỗi an toàn (DLT):** Khi gặp message hỏng JSON hoặc vi phạm Pydantic schema, consumer không bị crash loop mà đẩy sang `payments.dlt` và tiếp tục chạy bình thường.
  - **Testing:** Có tối thiểu 3 unit/integration test cho logic validate sự kiện và phát hiện bất thường chạy xanh với `pytest`.

### Module 4 (Output: tag `v4.0`)
> *(Outline chi tiết do giảng viên phụ trách Module 4 biên soạn)*

Học viên hoàn thiện thư mục `ai_ops/`, bộ quy chuẩn AI, workflow CI/CD và tài liệu Capstone để chuẩn bị cho **2 buổi thuyết trình cuối**, đạt đầy đủ các tiêu chí sau:

- **Dev-time AI Layer:**
  - File `AGENTS.md` (generic, không khóa vào 1 công cụ/IDE cụ thể) ghi rõ quy chuẩn kỹ thuật Fintech DE của dự án (`DECIMAL`, chuẩn UTC, idempotent, partition key Kafka, không commit secrets).
  - Workflow `.github/workflows/ai_pr_reviewer.yml` hoạt động thực tế trên GitHub Actions: tự động chạy quality checks (`ruff`, `sqlfluff`, `pytest`, `dbt parse`) và dùng OpenAI-compatible LLM API đọc `git diff` để comment bắt lỗi tư duy DE trên Pull Request (`FLOAT`, thiếu UTC, thiếu `is_incremental()`, hardcode ngày/secrets).
  - Một **Read-Only MCP Server** nhẹ (`ai_ops/mcp_server.py`) kết nối an toàn (chỉ đọc) với DuckDB/PostgreSQL & RustFS phục vụ tra cứu schema và debug dữ liệu.
- **Run-time AI Layer (AI Incident Triage Bot):**
  - Dịch vụ/script (`ai_ops/triage_bot.py`) tự động chạy khi pipeline Batch (M1/M2) gặp lỗi hoặc khi Kafka Consumer Lag / `payments.dlt` vượt ngưỡng (M3).
  - Bắt buộc đi qua bộ lọc **PII Masking & Secret Redaction** (ẩn SĐT, email, số tài khoản, API keys, mật khẩu) trước khi gửi log lỗi, schema và mẫu dữ liệu lỗi lên LLM API.
  - Trả về báo cáo chẩn đoán có cấu trúc (Mức độ nghiêm trọng, Phân loại lỗi, Nguyên nhân gốc rễ, Bảng/Service bị ảnh hưởng, Đề xuất sửa code theo chuẩn *Human-in-the-Loop*) gửi về Slack/Telegram/Discord.
  - **Cơ chế Fallback an toàn:** Nếu LLM API lỗi hoặc timeout, hệ thống vẫn gửi được cảnh báo lỗi gốc (raw alert) để không bỏ sót sự cố.
- **Đóng gói Capstone hoàn chỉnh (phục vụ 2 buổi thuyết trình):**
  - File `README.md` đầy đủ: Sơ đồ kiến trúc End-to-End (Batch + Realtime + AI-Ops), hướng dẫn khởi chạy toàn bộ hệ thống bằng `docker compose up -d` và kịch bản tái hiện từng loại sự cố để demo trước hội đồng.
  - **Slide thuyết trình bắt buộc:** Sử dụng template chính thức do khóa học cung cấp, giữ bố cục và các mục bắt buộc của mẫu. Trình bày bài toán, kiến trúc end-to-end (Batch + Realtime + AI-Ops), kết quả của các luồng xử lý và kịch bản demo. Minh họa bằng kết quả chạy thực tế của dự án, chẳng hạn bản ghi đối soát, lịch sử đổi trạng thái, cảnh báo realtime hoặc báo cáo AI đã che thông tin nhạy cảm.

---

## 5. Cấu trúc folder mẫu

```text
fintech-ai-native-de-platform/
├── AGENTS.md                  # (M4) Bộ quy chuẩn code Fintech DE cho AI Agent
├── .github/workflows/
│   └── ai_pr_reviewer.yml     # (M4) AI tự động review Pull Request & CI check
├── compose.yml                # Chạy Postgres, RustFS, Kafka, Mock API, Streaming
├── ingestion/                 # (M1) Code Python kéo dữ liệu + Pydantic validation
├── dbt_project/               # (M2) Models (Silver/Gold), Snapshots (SCD2), Tests
├── streaming/                 # (M3) Kafka Consumer, Stream Processor & Realtime Alerting
├── ai_ops/                    # (M4) Code AI Incident Triage Bot & Read-only MCP Server
└── README.md                  # Sơ đồ kiến trúc & hướng dẫn chạy hệ thống
```
