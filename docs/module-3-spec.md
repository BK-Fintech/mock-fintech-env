# Spec chuẩn bị tài nguyên Module 3: Realtime Data Processing với Apache Kafka

Tài liệu này chốt phần hạ tầng Streaming (`kafka` và `mock-event-producer`) cùng cách tích hợp vào repo Final Project cho Module 3. Hạ tầng được tách riêng để không làm nặng máy khi học viên chạy Module 1 và 2; còn độ khó bài tập trong `streaming/` sẽ do giảng viên chọn phương án phù hợp sau khi kết thúc Module 2.

## 1. Sản phẩm cần bàn giao

1. Cấu hình Docker mở rộng (`compose.kafka.yml` hoặc `profiles: ["realtime"]` trong `compose.yml`) gồm:
   - Cụm Apache Kafka chạy chế độ KRaft (không dùng Zookeeper) để tiết kiệm RAM trên laptop 8-16GB.
   - Kafka UI (`provectuslabs/kafka-ui` hoặc `redpandadata/console`) để học viên theo dõi Topics, Partitions, Consumer Groups, Offsets và Dead-Letter Topic.
   - Service `mock-event-producer` tự tạo topic và bắn sự kiện đơn hàng, thanh toán liên tục.
2. Hướng dẫn bật/tắt luồng dữ liệu và chỉnh tốc độ bắn event hoặc tỉ lệ lỗi qua biến môi trường.
3. Bộ khung gợi ý cho `streaming/` (`streaming/Dockerfile` mẫu và các thư viện cần thêm vào `pyproject.toml` như `confluent-kafka` hoặc `kafka-python-ng`, `pydantic`), giữ lại để phát tùy mức độ sau Module 2.

## 2. Hạ tầng Docker cho Kafka (`compose.kafka.yml` / `compose.yml`)

### 2.1. Các service cần bổ sung

| Service | Image khuyến nghị | Ports (Host:Container) | Volume | Ghi chú kỹ thuật |
| :--- | :--- | :--- | :--- | :--- |
| `kafka` | `apache/kafka:3.8.0` (KRaft mode) | `9092:9092` (hoặc `29092:29092` cho host, `9092` nội bộ) | `kafka_data:/var/lib/kafka/data` | Cấu hình đủ 2 listener (`INTERNAL://kafka:9092` cho container và `EXTERNAL://localhost:29092` cho máy thật) để tránh lỗi `advertised.listeners` |
| `kafka-ui` | `provectuslabs/kafka-ui:latest` (hoặc Redpanda Console) | `8080:8080` | Không có | Trỏ tới `kafka:9092`, `depends_on: kafka (service_healthy)` |
| `mock-event-producer` | Build local (`./mock_producer`) hoặc image dựng sẵn | Không có | Không có | Gắn `profiles: ["realtime"]`; tự tạo topic nếu chưa có trước khi bắn message |
| `streaming-processor` | Build `./streaming/Dockerfile` | Không có | `streaming_state:/app/state` (nếu dùng state file/SQLite) | Service do học viên hoàn thiện trong thư mục `streaming/`, kết nối `kafka:9092` |

Khi học viên chạy `docker compose up -d` ở Module 1 và 2, cụm Kafka không được tự khởi chạy (dùng `profiles: ["realtime"]` hoặc tách thành `docker compose -f compose.yml -f compose.kafka.yml up -d`).

### 2.2. Biến môi trường bổ sung (`.env.example`)

```dotenv
# Apache Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:29092   # Override thành kafka:9092 bên trong Docker network
KAFKA_ORDERS_TOPIC=orders.events
KAFKA_PAYMENTS_TOPIC=payments.events
KAFKA_DLT_TOPIC=payments.dlt
KAFKA_CONSUMER_GROUP=fintech-reconcile-realtime

# Mock Event Producer Config
PRODUCER_EVENTS_PER_SEC=2
PRODUCER_ERROR_RATE=0.10                  # 10% sự kiện lỗi cấu trúc / bất thường

# Alerting (Optional webhook hoặc lưu local/DB)
ALERT_WEBHOOK_URL=
```

## 3. Topics và Payload Schema của `mock-event-producer`

### 3.1. Danh sách Topics khởi tạo sẵn

| Topic Name | Partitions | Partition Key | Mục đích |
| :--- | :--- | :--- | :--- |
| `orders.events` | `3` | `order_id` | Luồng sự kiện tạo mới và cập nhật trạng thái đơn hàng |
| `payments.events` | `3` | `order_id` | Luồng sự kiện giao dịch từ cổng thanh toán |
| `payments.dlt` | `1` | `order_id` (nếu có) | Dead-Letter Topic chứa sự kiện lỗi JSON hoặc vi phạm schema |

Việc đặt `partitions >= 3` và dùng `order_id` làm Partition Key giúp mọi sự kiện của cùng một đơn hàng đi vào cùng một partition (giữ đúng thứ tự `ORDER_CREATED`, `PAYMENT_FAILED`, `PAYMENT_SUCCESS`) và cho phép giảng viên demo scale nhiều Consumer trong cùng một Consumer Group.

### 3.2. Schema chuẩn của Events (JSON)

Topic `orders.events`:

```json
{
  "event_id": "EVT-ORD-99102",
  "event_type": "ORDER_CREATED",
  "order_id": "ORD-RT-0001",
  "customer_id": "CUST-042",
  "amount": "350000.00",
  "currency": "VND",
  "status": "PENDING",
  "event_time": "2026-11-20T10:15:00Z"
}
```

- `event_type`: `ORDER_CREATED` hoặc `ORDER_UPDATED`.
- `amount`: String biểu diễn `DECIMAL(18, 2)` (không dùng float).
- `event_time`: ISO-8601 UTC (`Z`).

Topic `payments.events`:

```json
{
  "event_id": "EVT-PAY-55201",
  "event_type": "PAYMENT_PROCESSED",
  "txn_id": "TXN-RT-0001",
  "order_id": "ORD-RT-0001",
  "amount": "350000.00",
  "currency": "VND",
  "payment_method": "VNPAY",
  "status": "SUCCESS",
  "event_time": "2026-11-20T17:15:05+07:00"
}
```

- `status`: `SUCCESS` hoặc `FAILED`.
- Giữ múi giờ `+07:00` từ Payment Gateway để đồng nhất bài toán chuẩn hóa UTC với Module 1 và 2.

## 4. Các kịch bản dữ liệu Producer cần sinh ra

`mock-event-producer` cần chạy được ở 2 chế độ: chế độ liên tục (`continuous`) với tỉ lệ lỗi chỉnh qua env, và chế độ kịch bản (`scenario`) để tái hiện từng lỗi khi kiểm thử hoặc demo.

| # | Kịch bản | Hành vi Producer | Mục đích |
| :--- | :--- | :--- | :--- |
| 1 | Giao dịch chuẩn (`Happy Path`) | Bắn `orders.events` (`amount = 350000.00`), sau 1-3 giây bắn `payments.events` (`status = SUCCESS`, `amount = 350000.00`) cùng `order_id`. | Kiểm tra luồng bình thường không phát cảnh báo giả. |
| 2 | Lệch số tiền (`AMOUNT_MISMATCH`) | Bắn `orders.events` (`500000.00`) và `payments.events` (`450000.00`, `SUCCESS`). | Phát hiện lệch tiền tức thời. |
| 3 | Thanh toán lỗi lặp (`REPEATED_FAILURE`) | Cùng `order_id` bắn liên tiếp 3 event `payments.events` với `status = FAILED` trong 10 giây. | Phát hiện giao dịch bất thường hoặc thanh toán lỗi liên tục. |
| 4 | Đơn treo quá hạn (`PAYMENT_TIMEOUT`) | Bắn `orders.events` (`PENDING`) nhưng không bắn `payments.events`, hoặc bắn trễ quá 30 giây. | Minh họa theo dõi trạng thái theo thời gian nếu lớp đi hướng nâng cao. |
| 5 | Dữ liệu lỗi cấu trúc (`Poison Pill`) | Bắn chuỗi JSON hỏng (`"{broken_json"`) hoặc JSON có `amount = "-10000.00"` hay thiếu `order_id` vào `payments.events`. | Kiểm tra Consumer không bị crash loop mà đẩy sang `payments.dlt`. |
| 6 | Bắn trùng lặp (`DUPLICATE_EVENT`) | Gửi lại nguyên vẹn một `event_id` hoặc `txn_id` đã gửi trước đó. | Kiểm tra Consumer xử lý idempotent, không bắn trùng cảnh báo. |

## 5. Hai phương án triển khai bài tập (chọn sau Module 2)

Thiết kế Producer ở mục 3 và 4 dùng được cho cả 2 mức độ dạy mà không cần sửa lại hạ tầng Docker:

- Phương án A (cơ bản, khi lớp tiếp thu vừa hoặc chậm): tập trung vào Kafka Core gồm Producer/Consumer, Partition Key, Manual Commit (At-least-once), Pydantic validation, đẩy lỗi sang `payments.dlt` và bắt các rule đơn giản trên từng stream (như `FAILED` lặp lại hoặc `amount` bất thường), có thể tra cứu đối chiếu nhẹ với bảng `orders` trong PostgreSQL.
- Phương án B (nâng cao, khi lớp tiếp thu nhanh): viết Stream Processor có trạng thái (dùng SQLite, Postgres hoặc state store nội bộ) để join 2 topic `orders.events` và `payments.events` theo `order_id`, bắt đủ cả `AMOUNT_MISMATCH` và `PAYMENT_TIMEOUT` theo thời gian thực, kèm kiểm tra trùng lặp khi consumer khởi động lại.

## 6. Tiêu chí nghiệm thu hạ tầng

1. Lệnh `docker compose -f compose.yml -f compose.kafka.yml up -d` (hoặc `--profile realtime up -d`) khởi động sạch `kafka`, `kafka-ui`, `mock-event-producer` dưới 30 giây, tổng RAM tiêu thụ cụm Kafka và Producer dưới 1.5 GB.
2. Mở `http://localhost:8080` (Kafka UI) thấy đủ 3 topic (`orders.events`, `payments.events`, `payments.dlt`), message chảy liên tục vào đúng partition theo `order_id`.
3. Lệnh `docker compose up -d` mặc định (không bật profile hoặc file Kafka) vẫn giữ nguyên hành vi nhẹ nhàng của Module 1 và 2.
