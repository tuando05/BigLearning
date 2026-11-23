# Kiến trúc hệ thống

## 1. Mục tiêu

Xây dựng pipeline batch end-to-end cho dữ liệu hành vi & đơn hàng thương mại điện tử:

1. Thu thập dữ liệu bán cấu trúc (log CSV) và dữ liệu giao dịch (PostgreSQL).
2. Lưu trữ tập trung trên HDFS, phân vùng theo ngày.
3. Xử lý theo mô hình Medallion: bronze (raw) → silver (clean) → gold (KPI).
4. Điều phối tự động, có retry, kiểm tra chất lượng dữ liệu, idempotent.
5. Phục vụ KPI qua dashboard.

## 2. Sơ đồ thành phần

```mermaid
flowchart LR
    subgraph SRC[Nguồn dữ liệu]
        LOG[clickstream_*.log<br/>3.45 GB]
        ORD[orders.csv<br/>~549.5k dòng]
    end

    subgraph ING[Thu thập]
        NIFI[Apache NiFi<br/>ListFile → PutHDFS]
        PG[(PostgreSQL<br/>orders_raw)]
    end

    subgraph STO[Lưu trữ]
        HDFS[(HDFS<br/>/raw /warehouse)]
    end

    subgraph PROC[Xử lý]
        SPARK[Apache Spark 3.5.3<br/>master + worker]
        HMS[Hive Metastore<br/>+ HiveServer2]
    end

    subgraph ORC[Điều phối]
        AF[Apache Airflow]
    end

    subgraph SRV[Phục vụ]
        GOLD[(PostgreSQL<br/>gold.*)]
        DASH[Dashboard<br/>Superset / Metabase]
    end

    LOG --> NIFI --> HDFS
    ORD --> PG --> SPARK
    HDFS --> SPARK
    SPARK --> HDFS
    SPARK --- HMS
    SPARK --> GOLD --> DASH

    AF -. điều khiển .-> NIFI
    AF -. điều khiển .-> SPARK
    AF -. điều khiển .-> DASH
```

## 3. Vai trò từng thành phần

| Thành phần | Vai trò | Lý do chọn |
|---|---|---|
| **HDFS** (NameNode + DataNode) | Lưu trữ phân tán, nơi chứa raw + warehouse | Chuẩn Hadoop, tách storage khỏi compute, dễ thêm DataNode |
| **Apache NiFi** | Thu thập file log, theo dõi thư mục, ghi HDFS, có UI + provenance | Có sẵn giao diện, retry/backpressure, không cần viết code ingest |
| **PostgreSQL** | Nguồn dữ liệu đơn hàng + serving gold | ACID, dễ kết nối JDBC, dashboard hỗ trợ tốt |
| **Apache Spark 3.5.3** | Xử lý phân tán bronze → silver → gold | In-memory, xử lý 3.45 GB nhanh, API DataFrame/SQL |
| **Hive Metastore + HiveServer2** | Catalog bảng + lớp truy vấn SQL | Chuẩn lakehouse, Spark và công cụ khác dùng chung metadata |
| **Apache Airflow** | Lập lịch, phụ thuộc task, retry, audit | Chuẩn orchestration, DAG rõ ràng, UI theo dõi |
| **Dashboard** | Trực quan KPI | Đầu ra phục vụ báo cáo/demo (Phase 4) |

## 4. Luồng dữ liệu chi tiết

1. **Ingest**
   - NiFi đọc `data/logs/clickstream_*.log`, ghi vào `/raw/clickstream/year=YYYY/month=MM/day=DD/`.
   - `orders.csv` được nạp vào `orders_raw` (bulk load hoặc NiFi JDBC — chốt ở Phase 1).
2. **Bronze**
   - Spark đọc raw (schema tường minh vì log không có header), giữ nguyên nội dung,
     thêm metadata (`ingest_ts`, `source_file`) và ghi Parquet vào `/warehouse/bronze/events`.
3. **Silver**
   - Chuẩn hóa timestamp, tách `category_code` thành 3 cấp, chuẩn hóa brand, lọc giá ≤ 0,
     dedupe theo `(user_session, product_id, event_time, event_type)`,
     tạo `fact_events` và `dim_product`.
4. **Gold**
   - Tổng hợp KPI: doanh thu theo ngày, funnel theo ngành hàng, top sản phẩm,
     thống kê session, hiệu quả brand.
   - Ghi Parquet + đăng ký bảng Hive; publish bảng nhỏ sang PostgreSQL.
5. **Serving**
   - Dashboard đọc PostgreSQL `gold.*`.

## 5. Phân vùng & mô hình dữ liệu

```
/raw/clickstream/year=2019/month=10/day=01/...
/raw/orders/...
/warehouse/bronze/events/event_date=2019-10-01/...
/warehouse/silver/fact_events/event_date=2019-10-01/...
/warehouse/gold/revenue_by_day/...
```

| Lớp | Định dạng | Ghi chú |
|---|---|---|
| Raw | log gốc (CSV không header) | schema-on-read |
| Bronze | Parquet | giữ nguyên + metadata |
| Silver | Parquet | sạch, dedupe, phân vùng ngày |
| Gold | Parquet + PostgreSQL | bảng tổng hợp nhỏ, phục vụ BI |

## 6. Nguyên tắc thiết kế

- **Idempotent**: ghi đè partition (`spark.sql.sources.partitionOverwriteMode=dynamic`);
  chạy lại DAG không nhân đôi dữ liệu.
- **Tách storage/compute**: dữ liệu nằm trên HDFS, container Spark có thể tạo lại bất cứ lúc nào.
- **Catalog tập trung**: mọi bảng silver/gold đăng ký qua Hive Metastore.
- **Cấu hình ngoài code**: cổng/tài khoản trong `.env`, đường dẫn HDFS trong `hadoop.env`.
- **Quan sát được**: healthcheck từng service, log tập trung qua `docker compose logs`, audit bảng `etl_audit`.
- **Mở rộng ngang**: thêm `spark-worker` bằng `--scale`; thêm DataNode khi cần.

## 7. Thay đổi của Phase 0

- Sửa mount sai `./hadoop-conf` → `./hadoop_conf` cho NiFi và Spark.
- Spark dùng `HADOOP_CONF_DIR=/opt/spark/hadoop-conf` (không đè `/opt/spark/conf`).
- Thêm healthcheck + `depends_on.condition` cho các service phụ thuộc.
- Thêm named volume cho NiFi (flow/repository), Airflow logs, và `hive_metastore_data`.
- Sửa cấu hình Hive metastore: dùng `HIVE_SITE_CONF_javax_jdo_option_*` (image bde2020 không đọc `HIVE_CORE_CONF_*`).
- NiFi healthcheck dùng `$(hostname)` vì web server bind vào hostname container, không phải localhost.
- Mount `./spark:/opt/spark-apps` để chạy job từ host.
- Tham số hóa cổng/tài khoản qua `.env`.
- Thêm `.gitignore`, README, docs, Makefile, `scripts/dev.ps1`.

## 8. Ghi chú phi chức năng

- **Quy mô demo**: 1 NameNode, 1 DataNode, 1 worker; replication = 1.
- **Tài nguyên**: tổng `mem_limit` ~14 GB (cap, không reservation); khuyến nghị cấp 10–12 GB cho Docker/WSL2.
- **Bảo mật**: chỉ dành cho môi trường học tập; mật khẩu mặc định, HDFS tắt permission.
  Khi triển khai thật cần Kerberos/TLS, mật khẩu mạnh, mạng riêng.
- **Độ bền**: dữ liệu HDFS/Postgres/NiFi nằm trong named volume; `down` không mất, `down -v` mới xóa.
