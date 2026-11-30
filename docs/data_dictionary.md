# Đặc tả Workload kiểm tải & Cấu trúc lưu trữ kỹ thuật

> Tài liệu mô tả cấu trúc tối thiểu của dữ liệu kiểm tải (`2019-Oct.csv`) và các bảng/đường dẫn kỹ thuật phục vụ triển khai lưu trữ, đồng bộ JDBC và kiểm chứng vận hành hệ thống.

---

## 1. Workload nguồn (`data/2019-Oct.csv`)

| Cột | Kiểu | Mô tả | Ghi chú kỹ thuật |
|---|---|---|---|
| `event_time` | string → timestamp | Thời điểm sự kiện, dạng `2019-10-01 00:00:00 UTC` | Bỏ hậu tố ` UTC` khi parse sang timestamp |
| `event_type` | string | `view`, `cart`, `purchase` (hoặc `remove_from_cart`) | Dùng phân luồng nguồn |
| `product_id` | bigint | Mã sản phẩm | |
| `category_id` | bigint | Mã ngành hàng | |
| `category_code` | string | Chuỗi ngành hàng | |
| `brand` | string | Nhãn hiệu | |
| `price` | double | Giá tại thời điểm sự kiện | |
| `user_id` | bigint | Mã người dùng | |
| `user_session` | string (UUID) | Mã phiên | |

**Đặc điểm dữ liệu sau [`scripts/prepare.py`](../scripts/prepare.py):**
- `data/orders.csv`: các dòng `event_type=purchase`, **CÓ header**, ~549.5k dòng (~80 MB).
- `data/logs/clickstream_*.log`: các dòng còn lại, **KHÔNG có header**, 27 file (~3.45 GB, 1 triệu dòng/file).
- `prepare.py` đã lọc bỏ các dòng thiếu cột hoặc có trường rỗng; hỗ trợ đặt `max_valid_rows` để tạo bộ mẫu nhỏ khi kiểm thử nhanh.

> **Lưu ý bắt buộc:** Vì file `.log` không có header, Spark phải khai báo `StructType` tường minh và **không** dùng `header=true`.

---

## 2. Cơ sở dữ liệu PostgreSQL (`ecommerce`)

Định nghĩa trong `postgres/init/01_schema.sql` (Phase 1):

### 2.1. `public.orders_raw` (nguồn cấu trúc cho Spark JDBC)

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `event_time` | timestamptz | |
| `event_type` | text | |
| `product_id` | bigint | |
| `category_id` | bigint | |
| `category_code` | text | |
| `brand` | text | |
| `price` | numeric(12,2) | |
| `user_id` | bigint | |
| `user_session` | text | |
| `ingested_at` | timestamptz | `DEFAULT now()` |

### 2.2. `public.pipeline_audit` (nhật ký vận hành hệ thống)

Dùng chung cho script đối soát lưu trữ (`verify_storage.py`) và Airflow DAG (`bigdata_ops_pipeline.py`):

| Cột | Kiểu | Mô tả |
|---|---|---|
| `id` | serial / bigserial | Khóa chính tự tăng |
| `run_id` | text | ID lần chạy (Airflow `run_id` hoặc manual run) |
| `stage` | text | Tên bước (`ingest_verify`, `raw_to_parquet`, `sync_postgres`, `distributed_summary`, ...) |
| `target` | text | Đường dẫn HDFS hoặc tên bảng đích |
| `rows_in` | bigint | Số bản ghi đầu vào (nếu có) |
| `rows_out` | bigint | Số bản ghi đầu ra / kiểm đếm |
| `duration_sec` | double precision | Thời gian xử lý (giây) |
| `status` | text | `SUCCESS` / `FAILED` |
| `note` | text | Ghi chú dung lượng, số file, hoặc thông điệp lỗi |
| `created_at` | timestamptz | `DEFAULT now()` |

### 2.3. `public.pipeline_summary` (đối soát ghi ngược JDBC từ Spark)

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_date` | date | Ngày sự kiện |
| `event_type` | text | Loại sự kiện |
| `event_count` | bigint | Tổng số sự kiện |
| `total_amount` | numeric(16,2) | Tổng `price` theo nhóm |
| `updated_at` | timestamptz | Thời điểm Spark cập nhật |

---

## 3. Lưu trữ phân tán HDFS & Hive Catalog (`bigdata.*`)

### 3.1. Raw Zone — `/raw/clickstream/`
- Định dạng: CSV log gốc (không header), do Apache NiFi đẩy trực tiếp từ `data/logs/`.
- Dùng để kiểm chứng khả năng ingest, dung lượng thô và số lượng block HDFS.

### 3.2. Warehouse Zone — Parquet nén Snappy & Hive Tables

| Bảng Hive | Đường dẫn HDFS | Định dạng & Partition | Nguồn & Mục đích kỹ thuật |
|---|---|---|---|
| `bigdata.clickstream_events` | `/warehouse/clickstream_parquet/` | Parquet (Snappy), partition `event_date` | Chuyển đổi 3.45 GB CSV sang định dạng cột nén, tối ưu dung lượng & tốc độ đọc |
| `bigdata.orders` | `/warehouse/orders_parquet/` | Parquet (Snappy) | Đồng bộ dữ liệu từ PostgreSQL `orders_raw` qua JDBC vào HDFS/Hive |
| `bigdata.daily_summary` | `/warehouse/daily_summary/` | Parquet (Snappy) | Kết quả tổng hợp phân tán theo `(event_date, event_type)`, dùng đối soát với `pipeline_summary` |

---

## 4. Quy ước kỹ thuật

- **Tương thích Spark 3.5.3 ↔ Hive 2.3.2**: Đặt `spark.sql.parquet.outputTimestampType=INT96` khi ghi Parquet từ Spark để HiveServer2 (`beeline`) đọc chuẩn kiểu `timestamp`.
- **Idempotency**: Bật `spark.sql.sources.partitionOverwriteMode=dynamic` trên Spark và dùng cơ chế `overwrite` / `truncate` an toàn khi ghi `pipeline_summary`.
- **Múi giờ**: Mọi timestamp lưu theo UTC.
