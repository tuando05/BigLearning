# KẾ HOẠCH XÂY DỰNG & VẬN HÀNH HỆ THỐNG BIG DATA
## Triển khai nền tảng lưu trữ, xử lý phân tán và điều phối dữ liệu lớn

> Ngày lập: 23/11/2026 · Cập nhật định hướng: 30/11/2026
> Phạm vi: **Tập trung sử dụng các công cụ và môi trường Big Data** (`Docker Compose`, `HDFS`, `Apache NiFi`, `PostgreSQL`, `Apache Spark`, `Apache Hive`, `Apache Airflow`) để triển khai lưu trữ, xử lý phân tán, điều phối, giám sát và vận hành hệ thống — **không đi sâu vào phân tích nghiệp vụ hay BI Dashboard**.
>
> **Trạng thái hiện tại:** Phase 0 đã hoàn thành và verify ngày 23/11/2026 (10/10 container Up, 9/9 healthcheck healthy, SparkPi pass, Spark → HDFS → Hive Metastore → HiveServer2 pass). Chi tiết: [`README.md`](../README.md) mục 9.

---

## 1. ĐỊNH HƯỚNG & ĐÁNH GIÁ HIỆN TRẠNG

### 1.1. Định hướng trọng tâm của dự án

Dữ liệu nguồn `data/2019-Oct.csv` (~3.45 GB clickstream + ~80 MB `orders.csv`) đóng vai trò là **bộ dữ liệu kiểm tải thực tế (realistic workload)** để kiểm chứng năng lực của hạ tầng Big Data:

- **Trong phạm vi (Trọng tâm chấm điểm):**
  - Kiến trúc hạ tầng đa dịch vụ trên Docker Compose (`bigdata-net`, healthcheck, resource limits, named volumes, `.env`).
  - Lưu trữ phân tán trên **HDFS** (`/raw`, `/warehouse`) và luồng thu thập dữ liệu dung lượng lớn qua **Apache NiFi** (batching, backpressure, provenance, persist flow + template).
  - Xử lý phân tán trên **Apache Spark 3.5.3 Standalone** (Master + Worker(s), tách storage/compute, ghi Parquet nén Snappy phân vùng, đọc/ghi JDBC PostgreSQL) kết hợp **Hive Metastore + HiveServer2** (catalog tập trung, truy vấn `beeline`).
  - Điều phối vận hành tự động bằng **Apache Airflow** (`LocalExecutor`, tách metadata DB, retry, idempotency, ghi nhận audit vận hành).
  - Khả năng tái lập (`docker compose down -v`), chịu lỗi (fault tolerance), mở rộng ngang (`--scale spark-worker=2`), đo hiệu năng kỹ thuật (benchmark CSV vs Parquet, 1 vs 2 workers) và Runbook vận hành.
- **Ngoài phạm vi / giữ tối giản:**
  - Không đi sâu vào phân tích hành vi người dùng hay mô hình hóa KPI kinh doanh phức tạp (Funnel, AOV, Brand Performance, Top Products).
  - Không triển khai thêm BI Dashboard (Superset/Metabase) gây nặng RAM và làm phân tán trọng tâm kiến trúc/vận hành.

### 1.2. Những gì đã hoàn thành (Phase 0 — Đã verify 23/11/2026)

| Hạng mục | Trạng thái |
|---|---|
| `docker-compose.yml` + `.env.example` | ✅ 10/10 container Up, 9/9 service có healthcheck đều `healthy` |
| `hadoop_conf/` (`core-site.xml`, `hdfs-site.xml`) | ✅ Mount chuẩn vào NiFi (`/opt/nifi/hadoop-conf`) & Spark (`/opt/spark/hadoop-conf`) |
| Named volumes | ✅ Giữ dữ liệu HDFS, Postgres, Hive Metastore (`hive_metastore_data`), NiFi flow/repo, Airflow logs qua `down/up` |
| Hive Metastore ↔ Spark 3.5.3 | ✅ Đã sửa `HIVE_SITE_CONF_*` (tránh fallback Derby) và pass `smoke_test.py` + `beeline` |
| Bộ dữ liệu kiểm tải (`scripts/prepare.py`) | ✅ Đã tách sẵn `data/orders.csv` (~80 MB, có header) và 27 file `data/logs/clickstream_*.log` (~3.45 GB, không header) |
| Công cụ vận hành khung | ✅ Có `Makefile`, `scripts/dev.ps1`, `README.md`, `docs/runbook.md` |

### 1.3. Các hạng mục kỹ thuật còn cần hoàn thiện

| # | Mức | Vấn đề hiện tại | Mục tiêu xử lý |
|---|---|---|---|
| 1 | **P0** | Chưa có script khởi tạo thư mục HDFS và schema PostgreSQL (`orders_raw`, `pipeline_audit`, `pipeline_summary`) | Tạo `scripts/init_hdfs.sh` và `postgres/init/01_schema.sql` |
| 2 | **P0** | Chưa có flow NiFi thu thập 27 file log lên HDFS và bản export version hóa | Dựng flow `ListFile → FetchFile → PutHDFS`, export `nifi/templates/ecommerce_ingest.xml` |
| 3 | **P0** | Chưa có bộ Spark jobs xử lý dữ liệu phân tán (Parquet + Hive + JDBC Postgres) | Xây dựng `ingest_to_parquet.py`, `sync_postgres_to_hive.py`, `distributed_summary.py`, `spark-defaults.conf` |
| 4 | **P0** | File `data/postgresql-42.7.14.jar` chưa được mount vào Spark container | Copy/mount vào `spark/jars/postgresql-42.7.14.jar` (`/opt/spark-apps/jars/...`) |
| 5 | **P1** | Airflow đang dùng `SequentialExecutor` + chưa có Docker CLI/provider để submit Spark | Nâng cấp sang `LocalExecutor` + Postgres metadata riêng, viết `dags/bigdata_ops_pipeline.py` |
| 6 | **P1** | Chưa có kiểm thử tái lập từ đầu (`down -v`), test chịu lỗi, benchmark và sơ đồ `draw.io` | Thực hiện ở Phase 4, xuất `docs/architecture.png` và `docs/benchmark.md` |

---

## 2. KIẾN TRÚC MỤC TIÊU & NGUYÊN TẮC VẬN HÀNH

### 2.1. Sơ đồ kiến trúc 5 tầng (Công cụ & Vận hành)

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│ TẦNG 1: HẠ TẦNG & MÔI TRƯỜNG (Docker Compose · bigdata-net · .env · Named Volumes)  │
└─────────────────────────────────────────────────────────────────────────────────────┘

  Workload kiểm tải (./data)
  ├── data/logs/clickstream_*.log (27 file, ~3.45 GB, không header)
  └── data/orders.csv (~80 MB, ~549.5k dòng, có header)
          │                                       │
          ▼                                       ▼
┌───────────────────────────┐           ┌───────────────────────────┐
│ Apache NiFi 1.25.0        │           │ PostgreSQL 15             │
│ ListFile→FetchFile→PutHDFS│           │ orders_raw / audit / sum  │
└─────────────┬─────────────┘           └─────────────┬─────────────┘
              │                                       │ JDBC
              ▼                                       ▼
┌─────────────────────────────────────────────────────────────────────────────────────┐
│ TẦNG 2: LƯU TRỮ PHÂN TÁN — HDFS (namenode:9000 + datanode)                          │
│   /raw/clickstream/          (log gốc từ NiFi)                                      │
│   /warehouse/clickstream_parquet/  /warehouse/orders_parquet/  /warehouse/daily_summary/ │
└─────────────────────────────────────────┬───────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────┐
│ TẦNG 3: XỬ LÝ PHÂN TÁN & CATALOG                                                    │
│   Apache Spark 3.5.3 (spark-master + spark-worker x N)                              │
│     ├── ingest_to_parquet.py     (Raw Log → Parquet Snappy + Partition)             │
│     ├── sync_postgres_to_hive.py (Postgres orders_raw → Parquet + Hive)             │
│     └── distributed_summary.py   (Tổng hợp phân tán + ghi ngược pipeline_summary)   │
│   Hive Metastore (9083) + HiveServer2 (10000 / beeline)                             │
└─────────────────────────────────────────┬───────────────────────────────────────────┘
                                          ▲ điều phối (docker exec / spark-submit)
┌─────────────────────────────────────────┴───────────────────────────────────────────┐
│ TẦNG 4: ĐIỀU PHỐI VẬN HÀNH — Apache Airflow 2.9.3 (LocalExecutor)                   │
│   DAG bigdata_ops_pipeline: health check → verify raw → Spark jobs → audit log      │
└─────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────┐
│ TẦNG 5: KIỂM CHỨNG VẬN HÀNH — Clean Rebuild · Fault Tolerance · Benchmark · Runbook │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### 2.2. Quy hoạch lưu trữ trên HDFS & Hive

| Đường dẫn HDFS | Định dạng & Nén | Bảng Hive (`bigdata.*`) | Mục đích vận hành |
|---|---|---|---|
| `/raw/clickstream/` | Raw CSV log (không header) | — | Dữ liệu thô do NiFi đẩy vào, kiểm chứng năng lực ingest file lớn |
| `/warehouse/clickstream_parquet/` | Parquet (Snappy), partition `event_date` | `bigdata.clickstream_events` | Chuyển đổi định dạng cột nén, minh họa tối ưu lưu trữ & partition pruning |
| `/warehouse/orders_parquet/` | Parquet (Snappy) | `bigdata.orders` | Minh họa đồng bộ dữ liệu có cấu trúc từ PostgreSQL (JDBC) vào Data Lake |
| `/warehouse/daily_summary/` | Parquet (Snappy) | `bigdata.daily_summary` | Bảng tổng hợp kỹ thuật theo ngày/loại sự kiện để kiểm chứng tính toán phân tán & ghi ngược Postgres `pipeline_summary` |

### 2.3. Nguyên tắc thiết kế & vận hành hệ thống

- **Tách Compute / Storage:** Spark đọc/ghi trực tiếp HDFS và Hive Metastore; có thể xóa/tạo lại container Spark bất cứ lúc nào mà không mất dữ liệu.
- **Idempotent (An toàn khi chạy lại):** Mọi Spark job bật `spark.sql.sources.partitionOverwriteMode=dynamic`; chạy lại DAG nhiều lần không làm nhân đôi dữ liệu.
- **Persistence & Reproducibility:** Dữ liệu bền vững qua named volumes; toàn bộ cấu hình hạ tầng (`.env.example`), flow NiFi (`nifi/templates/`), SQL init và DAG được version hóa để dựng lại hoàn toàn từ `docker compose down -v`.
- **Horizontal Scaling:** Không gán `container_name` cho `spark-worker`, sẵn sàng mở rộng `docker compose up -d --scale spark-worker=2` để kiểm chứng chia tải thực thi.
- **Observability & Runbook:** Mỗi service có healthcheck; trạng thái chạy pipeline ghi vào bảng `pipeline_audit`; mọi sự cố hạ tầng (safe mode, Derby fallback, NiFi hostname/heap, Spark OOM) được chuẩn hóa quy trình xử lý trong [`docs/runbook.md`](runbook.md).

---

## 3. LỘ TRÌNH TRIỂN KHAI THEO GIAI ĐOẠN (PHASE 0 → PHASE 4)

### Phase 0 — Chuẩn hóa hạ tầng & tự động hóa vận hành (`✅ Đã xong khung cơ bản 23/11/2026`)

**Mục tiêu:** Mọi container khởi động khỏe, cấu hình đồng nhất qua `.env`, có bộ lệnh vận hành và backup/restore volume.

Việc tiếp tục chuẩn hóa:
1. Chuẩn bị vị trí JDBC driver `postgresql-42.7.14.jar` trong `spark/jars/` (để container Spark nhìn thấy tại `/opt/spark-apps/jars/postgresql-42.7.14.jar`).
2. Bổ sung script/lệnh tiện ích trong `Makefile` và `scripts/dev.ps1`: `init-hdfs`, `verify`, `spark-submit`, `beeline`, `backup`, `stats`.
3. Viết script sao lưu & khôi phục volume (`scripts/backup_volumes.ps1`) cho HDFS/Postgres/Hive Metastore.
4. Giữ tùy chọn tạo workload mẫu nhanh trong `scripts/prepare.py` (`max_valid_rows`) để test luồng trước khi chạy full 3.45 GB.

---

### Phase 1 — Lưu trữ phân tán HDFS & Thu thập dữ liệu lớn với Apache NiFi

**Mục tiêu:** Tổ chức thư mục HDFS, khởi tạo bảng PostgreSQL, vận hành flow NiFi đẩy 27 file log (~3.45 GB) lên HDFS ổn định, không tràn heap và tái lập được.

Việc cần làm:
1. `scripts/init_hdfs.sh`: Tạo `/raw/clickstream`, `/warehouse`, `/user/hive/warehouse`, `/tmp` trên HDFS và cấp quyền `777` (demo).
2. `postgres/init/01_schema.sql`:
   - Tạo bảng `orders_raw` (nạp `orders.csv` ~549.5k dòng qua `COPY` idempotent).
   - Tạo bảng `pipeline_audit(run_id, stage, target, rows_in, rows_out, duration_sec, status, note, created_at)`.
   - Tạo bảng `pipeline_summary(event_date, event_type, event_count, total_amount, updated_at)` để Spark ghi ngược kiểm chứng kết nối 2 chiều.
3. Flow Apache NiFi (`https://localhost:8443/nifi`):
   - `ListFile` (`/opt/nifi/data-input/logs`, xử lý theo batch) → `FetchFile` → `PutHDFS` (`/raw/clickstream`) → `UpdateAttribute` / `LogAttribute`.
   - Trỏ `Hadoop Configuration Resources = /opt/nifi/hadoop-conf/core-site.xml,/opt/nifi/hadoop-conf/hdfs-site.xml`.
   - Cấu hình queue backpressure hợp lý, tránh `SplitText` làm tràn `NIFI_JVM_HEAP_MAX=1g`.
   - **Bắt buộc:** Export template ra `nifi/templates/ecommerce_ingest.xml` (và/hoặc backup `flow.json.gz`).
4. `scripts/verify_storage.py`: Đối soát số lượng file, số dòng giữa `data/logs/` và HDFS `/raw/clickstream`, kiểm tra dung lượng & block HDFS (`hdfs fsck` / `hdfs dfs -du`), đối soát số dòng `orders_raw` và ghi vào `pipeline_audit`.

**Nghiệm thu Phase 1:**
- [ ] 27/27 file (~3.45 GB) nằm trên HDFS `/raw/clickstream`, khớp số file & số dòng.
- [ ] `orders_raw` trong PostgreSQL có ~549.5k dòng khớp `orders.csv`.
- [ ] Xóa container NiFi (`docker compose rm -sf nifi && docker compose up -d nifi`) không mất flow; template import lại chạy được.

---

### Phase 2 — Xử lý phân tán Apache Spark & Catalog Hive

**Mục tiêu:** Chuyển đổi raw log sang Parquet nén phân vùng, đồng bộ JDBC từ PostgreSQL lên Data Lake, đăng ký bảng Hive và truy vấn được qua HiveServer2.

Cấu trúc code:
```
spark/
├── conf/spark-defaults.conf
├── jars/postgresql-42.7.14.jar
└── jobs/
    ├── common.py                 # SparkSession factory, schema tường minh, logging
    ├── ingest_to_parquet.py      # /raw/clickstream -> /warehouse/clickstream_parquet + Hive
    ├── sync_postgres_to_hive.py  # Postgres orders_raw (JDBC) -> /warehouse/orders_parquet + Hive
    └── distributed_summary.py    # Tổng hợp phân tán -> Hive daily_summary + Postgres pipeline_summary
hive/
└── init/01_databases.sql         # CREATE DATABASE IF NOT EXISTS bigdata
```

Việc cần làm:
1. `spark/conf/spark-defaults.conf` & `spark/jobs/common.py`:
   - `spark.master=spark://spark-master:7077`
   - `spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse`
   - `spark.hadoop.fs.defaultFS=hdfs://namenode:9000`
   - `hive.metastore.uris=thrift://hive-metastore:9083`
   - `spark.sql.sources.partitionOverwriteMode=dynamic`
   - `spark.sql.parquet.outputTimestampType=INT96` (tương thích Hive 2.3.2)
   - `spark.sql.parquet.compression.codec=snappy`
2. `ingest_to_parquet.py`: Đọc `/raw/clickstream/*.log` với **schema tường minh** (`header=false`), parse `event_time` thành timestamp và `event_date`, ghi Parquet phân vùng `event_date` vào `/warehouse/clickstream_parquet` và đăng ký bảng `bigdata.clickstream_events`.
3. `sync_postgres_to_hive.py`: Đọc `orders_raw` từ PostgreSQL qua JDBC (`--jars /opt/spark-apps/jars/postgresql-42.7.14.jar`, hỗ trợ phân vùng đọc `partitionColumn` nếu cần), ghi Parquet vào `/warehouse/orders_parquet` và đăng ký `bigdata.orders`.
4. `distributed_summary.py`: Tính thống kê kỹ thuật theo `(event_date, event_type)` (số bản ghi, tổng giá trị) để kiểm chứng Spark Shuffle/Aggregation trên cluster, ghi `/warehouse/daily_summary` (`bigdata.daily_summary`) và đồng bộ ra bảng `pipeline_summary` trong PostgreSQL.
5. Kiểm tra bằng `beeline -u jdbc:hive2://localhost:10000` (`SHOW TABLES IN bigdata;`, `SELECT count(*) ...`) và theo dõi Stage/Executor trên Spark Master UI (`http://localhost:8081`).

**Nghiệm thu Phase 2:**
- [ ] Cả 3 job chạy thành công qua `spark-submit` trên full workload 3.45 GB, không OOM.
- [ ] Chạy lại job lần 2 cho kết quả số dòng giống hệt lần 1 (idempotent).
- [ ] HiveServer2 (`beeline`) truy vấn được cả 3 bảng `bigdata.clickstream_events`, `bigdata.orders`, `bigdata.daily_summary`.
- [ ] Số dòng bảng `pipeline_summary` trong PostgreSQL khớp với `bigdata.daily_summary` trong Hive.

---

### Phase 3 — Điều phối tự động & Quản trị lỗi với Apache Airflow

**Mục tiêu:** Nâng cấp Airflow lên `LocalExecutor` + metadata DB riêng, triển khai 1 DAG vận hành end-to-end có kiểm tra sức khỏe cụm, retry và audit log.

Việc cần làm:
1. Tạo `airflow/Dockerfile` & `airflow/requirements.txt` (base `apache/airflow:2.9.3-python3.11`, cài Docker CLI / `apache-airflow-providers-docker` dùng socket `/var/run/docker.sock` đã mount sẵn để gọi `docker exec spark-master /opt/spark/bin/spark-submit ...`).
2. Chuyển Airflow trong Compose từ `SequentialExecutor` + SQLite sang `LocalExecutor` kết nối database metadata riêng trên PostgreSQL (`airflow` DB).
3. Xây dựng DAG `dags/bigdata_ops_pipeline.py` (TaskFlow API, `retries=2`, `retry_delay=timedelta(minutes=2)`, `catchup=False`, `max_active_runs=1`) gồm 6 task vận hành:
   1. `check_cluster_health`: kiểm tra HDFS NameNode/DataNode, PostgreSQL, Hive Metastore, Spark Master sẵn sàng.
   2. `verify_hdfs_raw`: kiểm tra sự tồn tại và ngưỡng kích thước dữ liệu nguồn trong `/raw/clickstream` & `orders_raw`.
   3. `spark_raw_to_parquet`: chạy `ingest_to_parquet.py`.
   4. `spark_sync_postgres`: chạy `sync_postgres_to_hive.py`.
   5. `spark_distributed_summary`: chạy `distributed_summary.py`.
   6. `verify_hive_and_audit`: đối soát nhanh số bảng/số dòng Hive & Postgres, ghi bản ghi hoàn tất vào `pipeline_audit`.
4. Kiểm thử kịch bản lỗi (giả lập fail 1 task để verify cơ chế retry và log) và kịch bản chạy lại DAG lần 2 (idempotent).

**Nghiệm thu Phase 3:**
- [ ] Airflow UI (`http://localhost:8080`) nhận diện DAG `bigdata_ops_pipeline`, không có import error.
- [ ] DAG chạy xanh toàn trình `< 30 phút` với full dataset 3.45 GB.
- [ ] Test fail 1 task xác nhận `retries=2` hoạt động và log lỗi hiển thị rõ ràng.
- [ ] Bảng `pipeline_audit` ghi nhận đầy đủ thời gian, số dòng và trạng thái từng lần chạy.

---

### Phase 4 — Kiểm thử vận hành, Đo hiệu năng & Hồ sơ Kiến trúc

**Mục tiêu:** Chứng minh hệ thống triển khai sạch, chịu lỗi tốt, đo đạc được hiệu năng kiến trúc và hoàn thiện tài liệu kỹ thuật/runbook để bảo vệ.

Việc cần làm:
1. **Sơ đồ kiến trúc (`draw.io`):** Vẽ lại kiến trúc 5 tầng kèm cổng kết nối, named volumes, luồng điều khiển và luồng dữ liệu; lưu `docs/architecture.drawio` và `docs/architecture.png`.
2. **Clean Rebuild Test (Bắt buộc):** Chạy `docker compose down -v`, sau đó dựng lại từ đầu hoàn toàn theo `README.md` (`up -d` → `init_hdfs.sh` → NiFi template → Airflow DAG → verify Hive & Postgres), tổng thời gian `< 45 phút`.
3. **Fault-Tolerance Tests (Kiểm thử chịu lỗi & phục hồi):**
   - Test 1: Recreate container `nifi` → xác nhận flow vẫn giữ nguyên.
   - Test 2: Mô phỏng fail 1 task trong Airflow → xác nhận retry & phục hồi không trùng dữ liệu.
   - Test 3: Thử nghiệm backup/restore volume PostgreSQL/HDFS hoặc xử lý HDFS safe mode theo `docs/runbook.md`.
4. **Benchmark kỹ thuật (`docs/benchmark.md`):**
   - So sánh dung lượng lưu trữ & số file/block trên HDFS: Raw CSV (~3.45 GB) vs Parquet Snappy.
   - Đo thời gian chạy từng công đoạn (NiFi ingest, Spark Parquet, Spark JDBC Sync, Spark Summary).
   - So sánh thời gian thực thi khi chạy **1 Spark worker** vs **2 Spark workers** (`docker compose up -d --scale spark-worker=2`).
   - Ghi nhận mức tiêu thụ RAM/CPU từng container qua `docker stats`.
5. **Hoàn thiện tài liệu & Kịch bản demo:** Cập nhật `README.md`, `docs/runbook.md`, chuẩn bị kịch bản demo trực tiếp trên các UI (`9870`, `8443`, `8081`, `10002`, `8080`).

---

## 4. CẤU TRÚC THƯ MỤC ĐÍCH

```
BigLearning/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── Makefile
├── README.md
├── hadoop.env
├── hadoop_conf/{core-site.xml,hdfs-site.xml}
├── nifi/
│   └── templates/ecommerce_ingest.xml
├── postgres/init/01_schema.sql
├── hive/init/01_databases.sql
├── spark/
│   ├── conf/spark-defaults.conf
│   ├── jars/postgresql-42.7.14.jar
│   └── jobs/
│       ├── smoke_test.py
│       ├── common.py
│       ├── ingest_to_parquet.py
│       ├── sync_postgres_to_hive.py
│       └── distributed_summary.py
├── airflow/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dags/ (hoặc ./dags/bigdata_ops_pipeline.py)
├── scripts/
│   ├── prepare.py
│   ├── dev.ps1
│   ├── init_hdfs.sh
│   ├── verify_storage.py
│   └── backup_volumes.ps1
├── docs/
│   ├── architecture.md / architecture.drawio / architecture.png
│   ├── KE_HOACH_XAY_DUNG.md
│   ├── PHAN_CHIA_CONG_VIEC.md
│   ├── benchmark.md
│   ├── runbook.md
│   ├── data_dictionary.md
│   └── HUONG_DAN_CHAY.md
└── data/                                  # KHÔNG commit dữ liệu lớn & file .jar
    ├── 2019-Oct.csv
    ├── orders.csv
    └── logs/
```

---

## 5. TIÊU CHÍ NGHIỆM THU TOÀN DỰ ÁN

- [ ] Dựng lại từ `docker compose down -v` trên máy trắng (chỉ cần Docker) → 100% service `healthy`, pipeline hoàn tất trong `< 45 phút`.
- [ ] Apache NiFi ingest đủ 27 file (~3.45 GB) lên HDFS `/raw/clickstream`, không tràn heap, có template tái lập được.
- [ ] Spark chuyển đổi dữ liệu sang Parquet nén Snappy phân vùng trên HDFS, đồng bộ JDBC 2 chiều với PostgreSQL và đăng ký bảng Hive truy vấn được qua `beeline`.
- [ ] Airflow (`LocalExecutor`) điều phối toàn trình DAG `bigdata_ops_pipeline`, có retry, idempotent và ghi nhật ký vào `pipeline_audit`.
- [ ] Có kết quả đo hiệu năng (`docs/benchmark.md`: CSV vs Parquet, 1 vs 2 Spark workers, `docker stats`) và minh chứng kiểm thử chịu lỗi.
- [ ] Đầy đủ sơ đồ kiến trúc (`docs/architecture.png`), `README.md`, `docs/runbook.md` và kịch bản demo vận hành 5 Web UI.

---

## 6. RỦI RO HẠ TẦNG & PHƯƠNG ÁN DỰ PHÒNG

| Rủi ro | Khả năng | Ảnh hưởng | Phương án xử lý |
|---|---|---|---|
| Spark 3.5.3 không đọc/ghi được Hive Metastore 2.3.2 | ~~Trung bình~~ **Đã loại trừ** | Cao | Đã verify pass 23/11/2026; giữ `spark.sql.parquet.outputTimestampType=INT96` và `HIVE_SITE_CONF_*` |
| Docker Desktop hết RAM trên máy cá nhân (exit code 137) | Cao | Cao | Cấp 10–12 GB cho WSL2, chỉnh `mem_limit` và `SPARK_WORKER_MEMORY`, tắt NiFi sau khi ingest nếu cần |
| NiFi 1 GB heap bị nghẽn với file log ~130–140 MB | Trung bình | Trung bình | Dùng `ListFile → FetchFile → PutHDFS` theo batch, không dùng `SplitText`, tăng `NIFI_JVM_HEAP_MAX=2g` nếu cần |
| Bind mount Windows I/O chậm khi đọc 3.45 GB | Cao | Trung bình | Chấp nhận khi ingest 1 lần vào HDFS hoặc copy vào volume nội bộ; dev/test nhanh dùng `max_valid_rows` trong `prepare.py` |
| Xung đột cổng trên Windows (`5432`, `8080`, `8081`) | Trung bình | Thấp | Tham số hóa toàn bộ cổng qua `.env` |
| Thiếu JDBC driver khi `spark-submit` | Trung bình | Cao | Thống nhất đặt `postgresql-42.7.14.jar` trong `spark/jars/` và truyền `--jars /opt/spark-apps/jars/postgresql-42.7.14.jar` |
