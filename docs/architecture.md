# Kiến trúc hệ thống

## 1. Mục tiêu

Xây dựng và vận hành nền tảng Big Data end-to-end trên Docker Compose, tập trung vào **kiến trúc tích hợp công cụ, lưu trữ phân tán, xử lý song song và điều phối tự động**:

1. Triển khai hạ tầng đa container đồng nhất, có healthcheck, resource limits và named volumes bền vững.
2. Thu thập dữ liệu workload lớn (~3.45 GB log bằng Apache NiFi) và dữ liệu cấu trúc (~80 MB qua PostgreSQL).
3. Lưu trữ tập trung trên HDFS (`/raw`, `/warehouse`) và tối ưu định dạng lưu trữ (Parquet nén Snappy, phân vùng).
4. Xử lý phân tán với Apache Spark Standalone kết hợp Hive Metastore + HiveServer2 làm lớp catalog & truy vấn SQL.
5. Điều phối tự động bằng Apache Airflow (`LocalExecutor`), có retry, idempotent, audit vận hành và kiểm chứng khả năng chịu lỗi / mở rộng ngang (`--scale spark-worker=2`).

## 2. Sơ đồ thành phần

```mermaid
flowchart LR
    subgraph SRC["Workload kiểm tải"]
        LOG["clickstream_*.log<br/>~3.45 GB"]
        ORD["orders.csv<br/>~549.5k dòng"]
    end

    subgraph ING["Thu thập & Nguồn cấu trúc"]
        NIFI["Apache NiFi 1.25.0<br/>ListFile -> FetchFile -> PutHDFS"]
        PG[("PostgreSQL 15<br/>orders_raw / pipeline_audit / pipeline_summary")]
    end

    subgraph STO["Lưu trữ phân tán"]
        HDFS[("HDFS<br/>/raw & /warehouse")]
    end

    subgraph PROC["Xử lý phân tán & Catalog"]
        SPARK["Apache Spark 3.5.3<br/>master + worker x N"]
        HMS["Hive Metastore 9083<br/>+ HiveServer2 10000"]
    end

    subgraph ORC["Điều phối vận hành"]
        AF["Apache Airflow 2.9.3<br/>LocalExecutor"]
    end

    LOG --> NIFI --> HDFS
    ORD --> PG
    PG <-- "JDBC 2 chiều" --> SPARK
    HDFS --> SPARK
    SPARK --> HDFS
    SPARK --- HMS

    AF -. "check / verify" .-> HDFS
    AF -. "spark-submit" .-> SPARK
    AF -. "ghi audit" .-> PG
```

## 3. Vai trò từng thành phần

| Thành phần | Vai trò | Lý do chọn |
|---|---|---|
| **HDFS** (`namenode` + `datanode`) | Lưu trữ phân tán, tách storage khỏi compute | Chuẩn hệ sinh thái Hadoop, quản lý block, dễ kiểm tra qua NameNode UI/CLI |
| **Apache NiFi** | Thu thập file log lớn từ local vào HDFS theo batch | Có UI trực quan, queue backpressure, provenance theo dõi luồng, không cần viết code ingest thủ công |
| **PostgreSQL 15** | Lưu nguồn giao dịch `orders_raw`, bảng `pipeline_audit` và `pipeline_summary` | ACID, hỗ trợ JDBC ổn định cho Spark đọc/ghi 2 chiều |
| **Apache Spark 3.5.3** | Xử lý phân tán, chuyển Raw → Parquet Snappy, đồng bộ JDBC & tổng hợp cụm | Xử lý in-memory trên cụm Master/Worker, hỗ trợ scale ngang bằng `--scale spark-worker=N` |
| **Hive Metastore + HiveServer2** | Catalog bảng tập trung (`bigdata.*`) + cổng truy vấn SQL (`beeline`) | Tách metadata khỏi engine xử lý, cho phép truy vấn trực tiếp dữ liệu Parquet trên HDFS |
| **Apache Airflow 2.9.3** | Điều phối DAG vận hành, health check, retry, ghi audit | Chuẩn orchestration, hỗ trợ `LocalExecutor` chạy song song và theo dõi trạng thái qua UI |

## 4. Luồng vận hành chi tiết

1. **Thu thập & Lưu trữ thô (Phase 1)**
   - NiFi đọc `data/logs/clickstream_*.log` theo batch (`ListFile → FetchFile → PutHDFS`), ghi vào `/raw/clickstream/`.
   - `orders.csv` được nạp vào `orders_raw` qua init script PostgreSQL (`postgres/init/01_schema.sql`).
   - `scripts/verify_storage.py` kiểm tra số file, số dòng, dung lượng/block HDFS và ghi kết quả vào `pipeline_audit`.
2. **Chuyển đổi & Xử lý phân tán (Phase 2)**
   - `ingest_to_parquet.py`: Spark đọc `/raw/clickstream/*.log` với **schema tường minh** (log không header), ghi Parquet nén Snappy phân vùng theo `event_date` vào `/warehouse/clickstream_parquet` và đăng ký bảng Hive `bigdata.clickstream_events`.
   - `sync_postgres_to_hive.py`: Spark đọc `orders_raw` từ PostgreSQL qua JDBC (`postgresql-42.7.14.jar`), ghi Parquet vào `/warehouse/orders_parquet` và đăng ký bảng Hive `bigdata.orders`.
   - `distributed_summary.py`: Spark chạy phép tổng hợp phân tán theo `(event_date, event_type)` kiểm chứng Shuffle/Executor, ghi `/warehouse/daily_summary` (`bigdata.daily_summary`) và đồng bộ ngược ra PostgreSQL `pipeline_summary`.
3. **Điều phối & Kiểm chứng (Phase 3 & 4)**
   - Airflow (`LocalExecutor`) chạy DAG `bigdata_ops_pipeline` kiểm tra sức khỏe cụm, xác nhận raw HDFS, gọi `spark-submit` qua Docker socket, kiểm chứng Hive/Postgres và ghi `pipeline_audit`.
   - Thực hiện Clean Rebuild (`docker compose down -v`), Fault-tolerance tests và đo benchmark (CSV vs Parquet, 1 vs 2 Spark workers).

## 5. Quy hoạch lưu trữ trên HDFS & Định dạng

```
/raw/clickstream/                    # 27 file log gốc từ NiFi (không header)
/warehouse/clickstream_parquet/      # Parquet Snappy, partition event_date (bigdata.clickstream_events)
/warehouse/orders_parquet/           # Parquet Snappy (bigdata.orders)
/warehouse/daily_summary/            # Parquet Snappy (bigdata.daily_summary)
```

| Vị trí | Định dạng | Ghi chú |
|---|---|---|
| `/raw/clickstream/` | Raw CSV log | Giữ nguyên dữ liệu gốc từ NiFi, schema-on-read |
| `/warehouse/*` | Parquet (Snappy) | Lưu trữ dạng cột tối ưu dung lượng & I/O, quản lý metadata qua Hive |
| PostgreSQL (`ecommerce`) | Quan hệ (ACID) | `orders_raw` (nguồn JDBC), `pipeline_audit` (log vận hành), `pipeline_summary` (đối soát 2 chiều) |

## 6. Nguyên tắc thiết kế & vận hành

- **Idempotent**: Spark bật `spark.sql.sources.partitionOverwriteMode=dynamic`; chạy lại job hoặc DAG nhiều lần không làm nhân đôi dữ liệu.
- **Tách storage/compute**: Toàn bộ dữ liệu nằm trên HDFS (`hadoop_namenode`, `hadoop_datanode`) và Postgres; container Spark có thể tái tạo bất cứ lúc nào.
- **Catalog tập trung**: Các bảng Parquet trên HDFS được đăng ký qua Hive Metastore (`thrift://hive-metastore:9083`) và truy vấn qua HiveServer2 (`jdbc:hive2://localhost:10000`).
- **Cấu hình ngoài code**: Cổng, tài khoản, dung lượng RAM/CPU worker/NiFi cấu hình qua `.env`, đường dẫn HDFS trong `hadoop.env`.
- **Quan sát được & Chịu lỗi**: Healthcheck trên từng service, log tập trung qua `docker compose logs`, lịch sử chạy lưu trong `pipeline_audit`, quy trình xử lý sự cố chuẩn hóa trong [`docs/runbook.md`](runbook.md).
- **Mở rộng ngang**: `spark-worker` không đặt `container_name`, sẵn sàng chạy `docker compose up -d --scale spark-worker=2`.

## 7. Thay đổi của Phase 0

- Sửa mount sai `./hadoop-conf` → `./hadoop_conf` cho NiFi và Spark.
- Spark dùng `HADOOP_CONF_DIR=/opt/spark/hadoop-conf` (không đè `/opt/spark/conf`).
- Thêm healthcheck + `depends_on.condition` cho các service phụ thuộc.
- Thêm named volume cho NiFi (flow/repository), Airflow logs, và `hive_metastore_data`.
- Sửa cấu hình Hive metastore: dùng `HIVE_SITE_CONF_javax_jdo_option_*` (image bde2020 không đọc `HIVE_CORE_CONF_*`).
- NiFi healthcheck dùng `$(hostname)` vì web server bind vào hostname container, không phải localhost.
- Mount `./spark:/opt/spark-apps` để chạy job và nạp JDBC driver từ host.
- Tham số hóa cổng/tài khoản qua `.env`.
- Thêm `.gitignore`, README, docs, Makefile, `scripts/dev.ps1`.

## 8. Ghi chú phi chức năng

- **Quy mô demo**: 1 NameNode, 1 DataNode, 1+ Spark Worker; replication = 1.
- **Tài nguyên**: Tổng `mem_limit` ~14 GB (cap, không reservation); khuyến nghị cấp 10–12 GB RAM cho Docker/WSL2.
- **Bảo mật**: Dành cho môi trường học tập/demo; mật khẩu mặc định, HDFS tắt permission. Khi triển khai thực tế cần Kerberos/TLS, mật khẩu mạnh và mạng cô lập.
- **Độ bền**: Dữ liệu HDFS/Postgres/NiFi/Hive nằm trong named volume; `down` không mất, `down -v` mới xóa.
