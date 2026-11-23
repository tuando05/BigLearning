# Từ điển dữ liệu

## 1. Nguồn: `data/2019-Oct.csv`

| Cột | Kiểu | Mô tả | Ghi chú |
|---|---|---|---|
| `event_time` | string → timestamp | Thời điểm sự kiện, dạng `2019-10-01 00:00:00 UTC` | Bỏ hậu tố ` UTC` khi parse |
| `event_type` | string | `view`, `cart`, `purchase` (và có thể `remove_from_cart`) | Khóa phân loại hành vi |
| `product_id` | bigint | Mã sản phẩm | |
| `category_id` | bigint | Mã ngành hàng | |
| `category_code` | string | Đường dẫn ngành hàng, vd `electronics.smartphone` | Có thể rỗng |
| `brand` | string | Nhãn hiệu | Có thể rỗng |
| `price` | double | Giá tại thời điểm sự kiện | |
| `user_id` | bigint | Mã người dùng | |
| `user_session` | string (UUID) | Mã phiên | |

**Đặc điểm dữ liệu sau `prepare.py`:**
- `orders.csv`: các dòng `event_type=purchase`, **có header**, ~549.5k dòng, 80 MB.
- `data/logs/clickstream_*.log`: các dòng còn lại, **KHÔNG có header**, 27 file, ~3.45 GB.
- `prepare.py` loại bỏ dòng thiếu cột hoặc có bất kỳ trường rỗng (kể cả `brand`/`category_code`).

> Vì log không có header, Spark **bắt buộc** khai báo schema tường minh và không dùng `header=true`.

## 2. Nguồn: PostgreSQL `ecommerce.orders_raw`

Schema dự kiến (chốt ở Phase 1, file `postgres/init/01_schema.sql`):

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `event_time` | timestamptz | |
| `event_type` | text | luôn là `purchase` |
| `product_id` | bigint | |
| `category_id` | bigint | |
| `category_code` | text | nullable |
| `brand` | text | nullable |
| `price` | numeric(12,2) | |
| `user_id` | bigint | |
| `user_session` | text | |
| `ingested_at` | timestamptz | default now() |

Bảng phụ:
- `etl_audit(run_id, layer, table_name, rows_in, rows_out, started_at, finished_at, status, note)`

## 3. Bronze `bronze.events`

Giữ nguyên cột nguồn + metadata:

| Cột thêm | Kiểu | Mô tả |
|---|---|---|
| `ingest_ts` | timestamp | Thời điểm Spark đọc |
| `source_file` | string | Tên file log gốc |
| `event_date` | date | Dẫn xuất từ `event_time`, dùng làm partition |

Định dạng: Parquet, partition `event_date`.

## 4. Silver `silver.fact_events`

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_time` | timestamp | Đã bỏ ` UTC` |
| `event_date` | date | partition |
| `event_type` | string | `view` / `cart` / `purchase` / khác |
| `product_id` | bigint | |
| `category_id` | bigint | |
| `category_code` | string | |
| `category_l1` | string | phần tử 1 của `category_code` |
| `category_l2` | string | phần tử 2 |
| `category_l3` | string | phần tử 3 |
| `brand` | string | lowercase, trim |
| `price` | double | > 0 |
| `user_id` | bigint | |
| `user_session` | string | |
| `is_purchase` | boolean | `event_type = 'purchase'` |

Khóa dedupe: `(user_session, product_id, event_time, event_type)`.

`silver.dim_product`: `product_id, category_id, category_code, brand, last_price, last_seen`.

## 5. Gold (PostgreSQL schema `gold`)

| Bảng | Cột chính | Grain |
|---|---|---|
| `revenue_by_day` | `event_date, orders, revenue, avg_order_value, users` | ngày |
| `funnel_by_category` | `category_l1, views, carts, purchases, view_to_cart_rate, cart_to_purchase_rate, view_to_purchase_rate` | ngành hàng |
| `top_products` | `product_id, brand, category_l1, purchases, revenue, rank` | sản phẩm |
| `session_stats` | `event_date, sessions, events, avg_events_per_session, sessions_with_purchase, conversion_rate` | ngày |
| `brand_performance` | `brand, views, purchases, revenue, conversion_rate` | brand |

## 6. Quy ước

- Thời gian lưu UTC; dashboard hiển thị theo timezone cấu hình.
- `price` là giá tại thời điểm sự kiện, **không** phải giá niêm yết hiện tại.
- Doanh thu chỉ tính trên `event_type = 'purchase'`.
- Không có khóa ngoại cứng giữa các lớp; ràng buộc chất lượng kiểm soát bằng task `data_quality`.
