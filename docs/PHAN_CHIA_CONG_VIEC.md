# PHÂN CHIA CÔNG VIỆC NHÓM — DỰ ÁN BIGLEARNING (5 THÀNH VIÊN)
## Trọng tâm: Kiến trúc hệ thống, Công cụ lưu trữ – xử lý phân tán & Vận hành Big Data

> Tài liệu phân công được căn chỉnh theo [`docs/KE_HOACH_XAY_DUNG.md`](KE_HOACH_XAY_DUNG.md) và hiện trạng [`docker-compose.yml`](../docker-compose.yml).
> Dự án tập trung vào **triển khai, tích hợp công cụ, tối ưu lưu trữ/xử lý phân tán, tự động hóa điều phối và vận hành chịu lỗi** — không đi sâu vào phân tích nghiệp vụ dữ liệu hay dựng BI Dashboard.

---

## 1. Bối cảnh & Trạng thái hiện tại

Tính đến **23/11/2026**, **Phase 0 (khung cơ bản)** đã hoàn thành và được kiểm chứng:
- Hạ tầng Docker Compose gồm 10 container (`namenode`, `datanode`, `postgres-db`, `nifi`, `hive-metastore-postgresql`, `hive-metastore`, `hive-server`, `spark-master`, `spark-worker`, `airflow`) đã `Up` và các service có healthcheck đều `healthy`.
- Đã verify luồng `Spark → HDFS → Hive Metastore → HiveServer2` qua [`spark/jobs/smoke_test.py`](../spark/jobs/smoke_test.py).
- Bộ dữ liệu kiểm tải thực tế đã tách sẵn qua [`scripts/prepare.py`](../scripts/prepare.py):
  - `data/logs/clickstream_1.log` … `clickstream_27.log`: **27 file (~3.45 GB), KHÔNG có header**.
  - `data/orders.csv`: **~549.5k dòng (~80 MB), CÓ header**.

Toàn bộ khối lượng triển khai và vận hành hệ thống được chia thành **5 công việc chính** tương ứng cho **5 thành viên**:

---

## 2. Bảng tổng quan phân công 5 thành viên

| Thành viên | Vai trò | Công việc chính | Công nghệ / Thành phần phụ trách | Đầu ra chính (Deliverables) |
|---|---|---|---|---|
| **TV1** — `[Điền tên]` | Infrastructure & Platform Ops | **1. Hạ tầng Docker, Môi trường & Tự động hóa vận hành** (Phase 0 hoàn thiện + Git Ops) | Docker Compose, `.env`, WSL2/RAM tuning, `Makefile`, PowerShell, Volume backup | `docker-compose.yml` chuẩn hóa (mount JDBC jar, merge Airflow `LocalExecutor`), `.env.example`, `Makefile`, `scripts/dev.ps1`, `scripts/backup_volumes.ps1` |
| **TV2** — `[Điền tên]` | Storage & Ingestion Engineer | **2. Lưu trữ phân tán HDFS & Thu thập dữ liệu với Apache NiFi** (Phase 1) | HDFS (`namenode`/`datanode`), Apache NiFi 1.25.0, PostgreSQL 15 | `scripts/init_hdfs.sh`, `postgres/init/01_schema.sql`, flow NiFi + `nifi/templates/ecommerce_ingest.xml`, `scripts/verify_storage.py` |
| **TV3** — `[Điền tên]` | Distributed Compute & Catalog Engineer | **3. Xử lý phân tán Apache Spark & Quản lý Catalog Hive** (Phase 2) | Apache Spark 3.5.3 (Master + Worker), Parquet/Snappy, Hive Metastore & HiveServer2 (`beeline`), JDBC | `spark/conf/spark-defaults.conf`, `hive/init/01_databases.sql`, `spark/jobs/{common,ingest_to_parquet,sync_postgres_to_hive,distributed_summary}.py` |
| **TV4** — `[Điền tên]` | Orchestration & Resilience Engineer | **4. Điều phối tự động & Quản trị lỗi với Apache Airflow** (Phase 3) | Apache Airflow 2.9.3, `LocalExecutor`, Docker CLI / Provider, TaskFlow API | `airflow/Dockerfile`, `airflow/requirements.txt`, cấu hình Airflow `LocalExecutor`, `dags/bigdata_ops_pipeline.py` (retry, idempotent, audit log) |
| **TV5** — `[Điền tên]` | QA, Benchmark & Architecture Lead | **5. Kiểm thử vận hành, Đo hiệu năng hệ thống & Tài liệu Kiến trúc/Runbook** (Phase 4) | `docker compose down -v`, `docker stats`, Spark scaling (`--scale`), `draw.io`, Runbook | Clean Rebuild Test (`< 45 phút`), Fault-tolerance tests, `docs/benchmark.md`, `docs/architecture.drawio` & `.png`, `README.md`, `docs/runbook.md`, kịch bản demo 5 UI |

---

## 3. Chi tiết từng công việc (TV1 → TV5)

### Thành viên 1 (`[Điền tên]`) — Hạ tầng Docker, Môi trường & Tự động hóa vận hành

#### Mục tiêu
Đảm bảo nền tảng Docker Compose chạy ổn định, tối ưu tài nguyên trên máy cá nhân (Windows/WSL2), chuẩn hóa bộ công cụ CLI vận hành (`dev.ps1`, `Makefile`), cơ chế sao lưu/khôi phục volume và quản lý tích hợp hạ tầng cho cả nhóm.

#### File / Thư mục phụ trách
- `docker-compose.yml`, `.env.example`, `.gitignore`, `hadoop.env`, `hadoop_conf/`
- `Makefile`, `scripts/dev.ps1`, `scripts/backup_volumes.ps1`, `scripts/prepare.py`

#### Danh sách đầu việc
- [ ] Xử lý mount JDBC driver `postgresql-42.7.14.jar` cho Spark: đưa vào `spark/jars/postgresql-42.7.14.jar` (qua volume `./spark:/opt/spark-apps` đang mount sẵn) và cập nhật `.gitignore` không commit file `.jar` nhị phân nặng nếu không cần thiết (hoặc ghi rõ hướng dẫn lấy file trong `README.md`).
- [ ] Phối hợp với TV4 rà soát, review và ghép cấu hình **Airflow `LocalExecutor` + Postgres metadata riêng** vào `docker-compose.yml` và `.env.example` mà không gây xung đột port/volume/network.
- [ ] Tối ưu giới hạn tài nguyên (`mem_limit`, `SPARK_WORKER_MEMORY`, `SPARK_WORKER_CORES`, `NIFI_JVM_HEAP_MAX`) trong `.env.example` và `docker-compose.yml` để chạy mượt trên máy 10–12 GB RAM.
- [ ] Mở rộng `Makefile` và `scripts/dev.ps1` thêm các lệnh vận hành nhanh: `init-hdfs`, `verify`, `beeline`, `spark-submit`, `stats` (`docker stats --no-stream`), `backup`.
- [ ] Viết `scripts/backup_volumes.ps1` sao lưu và khôi phục nhanh named volumes (`postgres_data`, `hive_metastore_data`, `hadoop_namenode`).
- [ ] Hỗ trợ chế độ sinh dữ liệu mẫu nhỏ trong `scripts/prepare.py` (`max_valid_rows`) giúp TV2/TV3/TV4 test nhanh trước khi chạy full 3.45 GB.

#### Tiêu chí nghiệm thu (Definition of Done)
- `docker compose config` hợp lệ; mọi thay đổi `.env.example` và `docker-compose.yml` đều clean và chạy được ngay sau `Copy-Item .env.example .env`.
- `.\scripts\dev.ps1` và `Makefile` hoạt động đầy đủ các lệnh vận hành/kiểm tra sức khỏe.
- Chạy thành công backup và restore thử ít nhất 1 volume (`postgres_data` hoặc `hive_metastore_data`).

#### Lưu ý kỹ thuật & Rủi ro cần tránh
- **Quyền giữ nhánh `main`**: TV1 chịu trách nhiệm review mọi thay đổi liên quan đến `docker-compose.yml` và `.env.example` để tránh đụng port (`5432`, `8080`, `8081`, `8443`, `9000`, `9083`, `10000`) hoặc mất cấu hình `HIVE_SITE_CONF_*`.
- **Không đặt `container_name` cho `spark-worker`**: Giữ nguyên thiết kế hiện tại để TV5 có thể chạy `docker compose up -d --scale spark-worker=2` khi test mở rộng ngang.

---

### Thành viên 2 (`[Điền tên]`) — Lưu trữ phân tán HDFS & Thu thập dữ liệu với Apache NiFi (Phase 1)

#### Mục tiêu
Khởi tạo cấu trúc lưu trữ phân tán trên HDFS và schema lưu trữ nguồn/audit trên PostgreSQL; xây dựng luồng Apache NiFi thu thập ổn định 27 file log (~3.45 GB) lên HDFS, đảm bảo bền vững flow khi recreate container và có công cụ đối soát dung lượng/block tự động.

#### File / Thư mục phụ trách
- `scripts/init_hdfs.sh`
- `postgres/init/01_schema.sql`
- `nifi/templates/ecommerce_ingest.xml` (và/hoặc bản export `flow.json.gz`)
- `scripts/verify_storage.py`

#### Danh sách đầu việc
- [ ] Viết `scripts/init_hdfs.sh` tạo cấu trúc thư mục HDFS: `/raw/clickstream`, `/warehouse`, `/user/hive/warehouse`, `/tmp` và đặt quyền phù hợp (`hdfs dfs -chmod -R 777`).
- [ ] Viết `postgres/init/01_schema.sql` (chạy tự động qua `/docker-entrypoint-initdb.d`):
  - Tạo bảng `orders_raw` + index và lệnh nạp `orders.csv` (~549.5k dòng) từ `/data/orders.csv`.
  - Tạo bảng `pipeline_audit(run_id, stage, target, rows_in, rows_out, duration_sec, status, note, created_at)` dùng chung cho đối soát (TV2) và DAG Airflow (TV4).
  - Tạo bảng `pipeline_summary(event_date, event_type, event_count, total_amount, updated_at)` làm đích kiểm chứng ghi ngược từ Spark (TV3).
- [ ] Cấu hình luồng Apache NiFi (`https://localhost:8443/nifi`):
  - Luồng `ListFile` (đọc `/opt/nifi/data-input/logs`, xử lý theo batch) → `FetchFile` → `PutHDFS` (ghi vào `/raw/clickstream`) → `UpdateAttribute` / `LogAttribute`.
  - Trỏ `Hadoop Configuration Resources = /opt/nifi/hadoop-conf/core-site.xml,/opt/nifi/hadoop-conf/hdfs-site.xml`.
  - Thiết lập Backpressure trên các connection để bảo vệ bộ nhớ khi ingest liên tục 27 file (~130–140 MB/file).
- [ ] Export flow NiFi ra `nifi/templates/ecommerce_ingest.xml` để version hóa và kiểm chứng thao tác import lại flow.
- [ ] Viết `scripts/verify_storage.py` kiểm tra và ghi vào `pipeline_audit`:
  - Số file và tổng số dòng trên HDFS `/raw/clickstream` so với `data/logs/`.
  - Dung lượng HDFS và trạng thái block (`hdfs dfs -du -h /raw`, `hdfs fsck /raw -files -blocks`).
  - Số dòng `orders_raw` so với `data/orders.csv`.

#### Tiêu chí nghiệm thu (Definition of Done)
- 27/27 file (~3.45 GB) được NiFi đẩy lên HDFS `/raw/clickstream` thành công, không báo lỗi `OutOfMemoryError` hay bulletin đỏ.
- Bảng `orders_raw` có đủ ~549.5k dòng; `scripts/verify_storage.py` pass 100%.
- Xóa và tạo lại container NiFi (`docker compose rm -sf nifi && docker compose up -d nifi`) không làm mất flow; template trong `nifi/templates/` import lại chạy được.

#### Lưu ý kỹ thuật & Rủi ro cần tránh
- **Tránh `SplitText` trong NiFi**: Chia nhỏ file 140 MB thành từng dòng FlowFile sẽ làm NiFi 1 GB heap bị treo hoặc chậm; phải giữ nguyên file theo batch bằng `ListFile → FetchFile → PutHDFS`.
- **Healthcheck NiFi**: Giữ nguyên cơ chế kiểm tra qua `$(hostname)` trong Compose; không xóa các named volume của NiFi khi đang giữ flow chưa export.

---

### Thành viên 3 (`[Điền tên]`) — Xử lý phân tán Apache Spark & Quản lý Catalog Hive (Phase 2)

#### Mục tiêu
Triển khai tầng xử lý phân tán bằng Apache Spark 3.5.3 trên cụm Standalone (`spark-master` + `spark-worker`), thực hiện đọc dữ liệu phi cấu trúc trên HDFS và dữ liệu cấu trúc từ PostgreSQL qua JDBC, chuyển đổi sang định dạng tối ưu **Parquet (nén Snappy, phân vùng)**, đồng bộ catalog lên **Hive Metastore 2.3.2** và truy vấn được qua **HiveServer2 (`beeline`)**.

#### File / Thư mục phụ trách
- `spark/conf/spark-defaults.conf`
- `hive/init/01_databases.sql`
- `spark/jobs/common.py`
- `spark/jobs/ingest_to_parquet.py`
- `spark/jobs/sync_postgres_to_hive.py`
- `spark/jobs/distributed_summary.py`

#### Danh sách đầu việc
- [ ] Cấu hình `spark/conf/spark-defaults.conf` và viết `spark/jobs/common.py`:
  - SparkSession factory kết nối `spark://spark-master:7077`, `fs.defaultFS=hdfs://namenode:9000`, `hive.metastore.uris=thrift://hive-metastore:9083`.
  - Bật `spark.sql.sources.partitionOverwriteMode=dynamic` (idempotent), `spark.sql.parquet.outputTimestampType=INT96` (tương thích Hive 2.3.2), `spark.sql.parquet.compression.codec=snappy`.
  - Định nghĩa schema tường minh (`StructType`) cho log clickstream vì file log **không có header**.
- [ ] Tạo `hive/init/01_databases.sql` khởi tạo database `bigdata` trong Hive.
- [ ] Viết `spark/jobs/ingest_to_parquet.py`:
  - Đọc 27 file log từ `/raw/clickstream/*.log` (`header=false`), parse `event_time` (bỏ ` UTC`), dẫn xuất `event_date`.
  - Ghi Parquet phân vùng `event_date` vào `/warehouse/clickstream_parquet` và đăng ký bảng Hive `bigdata.clickstream_events`.
- [ ] Viết `spark/jobs/sync_postgres_to_hive.py`:
  - Đọc `orders_raw` từ PostgreSQL qua JDBC (`--jars /opt/spark-apps/jars/postgresql-42.7.14.jar`).
  - Ghi Parquet vào `/warehouse/orders_parquet` và đăng ký bảng Hive `bigdata.orders`.
- [ ] Viết `spark/jobs/distributed_summary.py`:
  - Thực hiện phép tổng hợp phân tán gọn theo `(event_date, event_type)` (`count`, `sum(price)`) trên Spark Cluster để kiểm chứng Shuffle/Executor.
  - Lưu Parquet `/warehouse/daily_summary` (`bigdata.daily_summary`) và ghi ngược ra bảng `pipeline_summary` trong PostgreSQL qua JDBC (`overwrite` + `truncate`).
- [ ] Kiểm thử chạy tất cả job bằng `spark-submit`, theo dõi Executor/Task trên Spark Master UI (`http://localhost:8081`) và truy vấn kiểm chứng qua `beeline -u jdbc:hive2://localhost:10000`.

#### Tiêu chí nghiệm thu (Definition of Done)
- 3 job Spark chạy thành công trên full workload 3.45 GB không bị OOM hay lỗi kết nối driver/worker.
- Chạy lại từng job 2 lần liên tiếp cho kết quả số dòng không đổi (idempotent).
- `beeline` truy vấn được cả 3 bảng `bigdata.clickstream_events`, `bigdata.orders`, `bigdata.daily_summary`.
- Dữ liệu `pipeline_summary` trong PostgreSQL khớp 100% với `bigdata.daily_summary` trong Hive.

#### Lưu ý kỹ thuật & Rủi ro cần tránh
- **Không dùng `header=true`**: File clickstream không có header; đọc thiếu schema sẽ làm lệch hoặc mất dòng dữ liệu đầu.
- **Không mount đè `/opt/spark/conf`**: Giữ nguyên `HADOOP_CONF_DIR=/opt/spark/hadoop-conf` trong Compose; truyền config Spark qua `spark-defaults.conf` hoặc tham số trong `common.py` / `spark-submit --properties-file`.
- **Bộ nhớ Spark Worker**: Với mặc định `SPARK_WORKER_MEMORY=2G`, cân chỉnh `spark.sql.shuffle.partitions` hợp lý (ví dụ `32`–`64` thay vì `200` mặc định) để giảm overhead tạo file nhỏ trên HDFS.

---

### Thành viên 4 (`[Điền tên]`) — Điều phối tự động & Quản trị lỗi với Apache Airflow (Phase 3)

#### Mục tiêu
Nâng cấp Apache Airflow từ `SequentialExecutor` (SQLite) lên `LocalExecutor` (PostgreSQL metadata riêng) để chạy tác vụ ổn định và song song được; xây dựng DAG vận hành toàn trình điều phối kiểm tra cụm, kiểm tra dữ liệu HDFS, chạy chuỗi Spark jobs, kiểm chứng Hive/Postgres và ghi log vận hành.

#### File / Thư mục phụ trách
- `airflow/Dockerfile` & `airflow/requirements.txt`
- Cấu hình service Airflow (`airflow-init`, `airflow-webserver`, `airflow-scheduler` hoặc `standalone` dùng `LocalExecutor`) bàn giao cho TV1 ghép vào `docker-compose.yml`
- `dags/bigdata_ops_pipeline.py`

#### Danh sách đầu việc
- [ ] Thiết kế `airflow/Dockerfile` & `airflow/requirements.txt`:
  - Base `apache/airflow:2.9.3-python3.11`, cài Docker CLI (hoặc `apache-airflow-providers-docker`) để gọi `docker exec spark-master /opt/spark/bin/spark-submit ...` qua `/var/run/docker.sock` (đã mount sẵn trong Compose).
- [ ] Chuyển cấu hình Airflow sang `LocalExecutor` sử dụng database metadata riêng trên PostgreSQL (thay SQLite của `SequentialExecutor`).
- [ ] Thiết lập Airflow Connections / Variables (`postgres_ecommerce`, `hdfs_namenode`, `spark_master`).
- [ ] Xây dựng DAG `dags/bigdata_ops_pipeline.py` (TaskFlow API, `retries=2`, `retry_delay=timedelta(minutes=2)`, `catchup=False`, `max_active_runs=1`) gồm 6 task vận hành:
  1. `check_cluster_health`: kiểm tra HDFS, Postgres, Hive Metastore, Spark Master sẵn sàng.
  2. `verify_hdfs_raw`: kiểm tra thư mục `/raw/clickstream` có đủ dữ liệu và bảng `orders_raw` không rỗng.
  3. `spark_raw_to_parquet`: chạy `ingest_to_parquet.py` trên cụm Spark.
  4. `spark_sync_postgres`: chạy `sync_postgres_to_hive.py` trên cụm Spark.
  5. `spark_distributed_summary`: chạy `distributed_summary.py` trên cụm Spark.
  6. `verify_hive_and_audit`: kiểm tra HiveServer2 truy vấn thành công, đối chiếu `pipeline_summary` và ghi trạng thái vào `pipeline_audit`.
- [ ] Viết callback / logic ghi nhật ký vận hành (`run_id`, `stage`, `duration_sec`, `status`, `note`) vào bảng `pipeline_audit` khi task thành công hoặc thất bại.
- [ ] Chạy thử kịch bản lỗi (cố tình ngắt kết nối hoặc sai đường dẫn tạm thời ở 1 task) để chứng minh cơ chế `retries=2` và khả năng chạy lại không trùng dữ liệu.

#### Tiêu chí nghiệm thu (Definition of Done)
- Airflow UI (`http://localhost:8080`) hiển thị DAG `bigdata_ops_pipeline` sạch lỗi import; chạy song song được các nhánh độc lập (`spark_raw_to_parquet` và `spark_sync_postgres` nếu thiết kế chạy song song).
- Toàn bộ DAG chạy xanh end-to-end `< 30 phút` với full dataset 3.45 GB.
- Kiểm chứng retry khi fail và idempotent khi chạy lại DAG lần 2.
- Bảng `pipeline_audit` lưu đầy đủ lịch sử thực thi của các lần chạy.

#### Lưu ý kỹ thuật & Rủi ro cần tránh
- **Quyền truy cập Docker socket**: Khi container `airflow` chạy dưới user `airflow` (UID 50000), cần cấu hình đúng quyền group/socket để gọi được `docker exec spark-master ...` hoặc sử dụng Airflow Docker/HTTP/SSH connection phù hợp.
- **Healthcheck port `8080`**: Sau khi chuyển sang `LocalExecutor`, kiểm tra lại `http://localhost:8080/health` và phối hợp chặt với TV1 để merge sạch vào `docker-compose.yml`.

---

### Thành viên 5 (`[Điền tên]`) — Kiểm thử vận hành, Đo hiệu năng hệ thống & Tài liệu Kiến trúc/Runbook (Phase 4)

#### Mục tiêu
Đứng ở góc độ kiểm thử hệ thống và kiến trúc: kiểm chứng khả năng dựng lại hoàn toàn từ trạng thái trắng (`down -v`), kiểm thử chịu lỗi và phục hồi, đo đạc hiệu năng lưu trữ/xử lý phân tán (CSV vs Parquet, 1 vs 2 Spark workers), vẽ sơ đồ kiến trúc `draw.io`, hoàn thiện tài liệu vận hành (`README.md`, `runbook.md`) và kịch bản demo các UI.

#### File / Thư mục phụ trách
- `docs/architecture.drawio`, `docs/architecture.png`, `docs/architecture.md`
- `docs/benchmark.md`
- `README.md`, `docs/runbook.md`, `docs/HUONG_DAN_CHAY.md`

#### Danh sách đầu việc
- [ ] Vẽ sơ đồ kiến trúc kỹ thuật chi tiết bằng **draw.io / diagrams.net** (thể hiện đủ 5 tầng công cụ, cổng mạng, named volumes, luồng dữ liệu HDFS/JDBC/Parquet/Hive và luồng điều khiển Airflow), xuất `docs/architecture.png` + lưu file nguồn `docs/architecture.drawio`.
- [ ] Thực hiện **Clean Rebuild Test (Bắt buộc)**:
  - Chạy `docker compose down -v` để xóa sạch toàn bộ container & volume.
  - Dựng lại từ đầu theo đúng hướng dẫn trong `README.md` (`up -d` → `init_hdfs.sh` → import/chạy template NiFi → trigger DAG Airflow → kiểm tra `beeline` & Postgres).
  - Đo tổng thời gian từ lúc gõ `up -d` đến khi hoàn tất (mục tiêu `< 45 phút`).
- [ ] Thực hiện bộ **Fault-Tolerance Tests (Kiểm thử chịu lỗi & phục hồi)**:
  - Thử nghiệm recreate container `nifi` → xác nhận giữ nguyên flow.
  - Thử nghiệm dừng `datanode` hoặc giả lập fail task Airflow → xác nhận log, retry và khả năng chạy lại an toàn.
  - Kiểm tra quy trình rời `namenode` safe mode và restore volume từ bản backup của TV1.
- [ ] Đo **Benchmark hệ thống (`docs/benchmark.md`)**:
  - So sánh dung lượng & số block HDFS giữa **Raw CSV log** (`~3.45 GB`) và **Parquet nén Snappy** (`/warehouse/clickstream_parquet`).
  - Ghi nhận thời gian thực thi từng công đoạn (Ingest NiFi, Spark Parquet, Spark JDBC Sync, Spark Summary).
  - Chạy thử nghiệm **Horizontal Scaling** (`docker compose up -d --scale spark-worker=2`), so sánh thời gian chạy Spark với **1 worker vs 2 workers** kèm thông số `docker stats` (RAM/CPU).
- [ ] Hoàn thiện `README.md`, cập nhật [`docs/runbook.md`](runbook.md) với các lỗi thực tế nhóm gặp phải, đồng bộ [`docs/architecture.md`](architecture.md) và lập kịch bản demo trực tiếp 5 Web UI (`9870`, `8443`, `8081`, `10002`, `8080`) cho buổi bảo vệ.

#### Tiêu chí nghiệm thu (Definition of Done)
- Bài test `docker compose down -v` dựng lại thành công 100% theo `README.md` trong `< 45 phút`.
- `docs/benchmark.md` có đầy đủ số liệu đo thực tế (dung lượng CSV vs Parquet, thời gian từng stage, 1 vs 2 Spark workers, RAM/CPU `docker stats`).
- Có minh chứng (ảnh chụp/log) của các bài test chịu lỗi và 5 Web UI hoạt động ổn định.
- Bộ tài liệu (`README.md`, `docs/architecture.png`, `docs/runbook.md`) thống nhất 100% với code chạy thật.

#### Lưu ý kỹ thuật & Rủi ro cần tránh
- **Điều kiện chạy test scale 2 workers**: Khi chạy `--scale spark-worker=2`, lưu ý tổng `mem_limit` tăng thêm ~`3g` (theo `SPARK_WORKER_MEM_LIMIT`); cần đóng các ứng dụng nặng khác trên Windows hoặc cấp đủ RAM cho WSL2 (12 GB+) để tránh kernel kill container (exit 137).
- **Không tự viết lại số liệu ước đoán**: Mọi thông số trong `docs/benchmark.md` phải là kết quả đo thực tế sau khi code của TV2/TV3/TV4 đã hoàn thiện.

---

## 4. Phụ thuộc giữa các thành viên & Hợp đồng giao tiếp (Interface Contracts)

### 4.1. Sơ đồ luồng phối hợp

```mermaid
flowchart LR
    TV1["TV1: Infra & Platform Ops<br/>(Compose + Scripts + Backup)"]
    TV2["TV2: Storage & Ingestion<br/>(HDFS + NiFi + Postgres Raw)"]
    TV3["TV3: Compute & Catalog<br/>(Spark + Parquet + Hive)"]
    TV4["TV4: Orchestration<br/>(Airflow LocalExecutor + Retry)"]
    TV5["TV5: QA, Benchmark & Docs<br/>(Rebuild + Scale + Runbook)"]

    TV1 -. "Hạ tầng, .env, JDBC jar & Review PR" .- TV2
    TV1 -.-> TV3
    TV1 -.-> TV4
    TV2 -- "HDFS /raw/clickstream & orders_raw" --> TV3
    TV3 -- "Spark jobs & Hive bigdata.*" --> TV4
    TV4 -- "Pipeline hoàn chỉnh & pipeline_audit" --> TV5
    TV2 -. "Template & Verify" .-> TV5
    TV3 -. "Spark UI & Scale Test" .-> TV5
```

### 4.2. Hợp đồng giao tiếp (Interface Contracts) để làm việc song song

| Giao diện giữa | Tài nguyên / Đường dẫn / Bảng | Quy ước cố định (Contract) | Cách làm song song không cần chờ |
|---|---|---|---|
| **TV1 → TV3** | JDBC driver cho Spark | `spark/jars/postgresql-42.7.14.jar` (trong container là `/opt/spark-apps/jars/postgresql-42.7.14.jar`) | TV3 viết sẵn tham số `--jars` theo đường dẫn cố định này |
| **TV2 → TV3** | HDFS raw clickstream | `/raw/clickstream/*.log` (**không header**, 9 cột chuẩn của `2019-Oct.csv`) | TV3 dùng `hdfs dfs -put` đưa trước 1 file `data/logs/clickstream_1.log` lên `/raw/clickstream/` để code & test Spark ngay |
| **TV2 → TV3** | PostgreSQL bảng nguồn & kết quả | DB `ecommerce`: `public.orders_raw`, `public.pipeline_summary`, `public.pipeline_audit` | Chốt DDL `01_schema.sql` ở ngày 1 để TV2, TV3, TV4 dùng chung |
| **TV3 → TV4** | Lệnh gọi Spark jobs | `/opt/spark-apps/jobs/{ingest_to_parquet,sync_postgres_to_hive,distributed_summary}.py` (chạy idempotent) | TV4 dựng trước DAG bằng `smoke_test.py` (đã có sẵn), sau đó chỉ đổi tên file `.py` khi TV3 xong |
| **All → TV1** | File hạ tầng dùng chung | `docker-compose.yml`, `.env.example`, `hadoop_conf/` | Mọi chỉnh sửa (như Airflow `LocalExecutor`) mở PR để TV1 review & merge tránh xung đột |

---

## 5. Lộ trình phối hợp đề xuất & Quy ước Git

### 5.1. Lộ trình 4 chặng (~5–6 ngày làm việc)

| Chặng | Thời gian | Nội dung thực hiện song song | Điểm đồng bộ (Milestone) |
|---|---|---|---|
| **Chặng 1 — Chốt Hạ tầng & Contract** | Ngày 1 | • **TV1**: Chuẩn hóa JDBC jar cho Spark, bổ sung `dev.ps1`/`Makefile`, script backup.<br>• **TV2**: `init_hdfs.sh`, `01_schema.sql`, nạp `orders_raw`, dựng flow NiFi.<br>• **TV3**: `spark-defaults.conf`, `common.py`, `01_databases.sql`, test `ingest_to_parquet.py` trên 1 file log mẫu.<br>• **TV4**: Viết `airflow/Dockerfile`, cấu hình `LocalExecutor`, dựng khung DAG với `smoke_test.py`.<br>• **TV5**: Khởi tạo khung `docs/architecture.drawio` và danh sách test case benchmark/fault-tolerance. | **Sync 1**: Chốt xong DDL `01_schema.sql`, đường dẫn JDBC jar và PR ghép Airflow `LocalExecutor` vào `docker-compose.yml`. |
| **Chặng 2 — Hoàn thiện Storage, NiFi & Spark** | Ngày 2 – 3 | • **TV2**: Chạy NiFi full 27 file lên HDFS, export template, chạy `verify_storage.py`.<br>• **TV3**: Hoàn thiện cả 3 Spark job trên full 3.45 GB, verify Hive `beeline` & `pipeline_summary`.<br>• **TV4**: Hoàn thiện logic `check_cluster_health`, `verify_hdfs_raw`, ghi `pipeline_audit`.<br>• **TV1**: Hỗ trợ tinh chỉnh RAM/WSL2 và test backup/restore volume. | **Sync 2**: Dữ liệu thật đã chạy thông từ NiFi → HDFS → Spark → Hive & PostgreSQL. |
| **Chặng 3 — Tích hợp Orchestration & Fault Test** | Ngày 4 | • **TV4**: Ghép 3 Spark job của TV3 vào DAG `bigdata_ops_pipeline`, test chạy toàn trình + test fail/retry + test idempotent.<br>• **TV2 & TV3**: Hỗ trợ tối ưu `shuffle.partitions`, backpressure hoặc sửa lỗi khi chạy qua Airflow.<br>• **TV5**: Thực hiện bộ Fault-tolerance tests & bắt đầu đo benchmark. | **Sync 3**: DAG Airflow chạy xanh toàn trình `< 30 phút`, các bài test chịu lỗi đạt yêu cầu. |
| **Chặng 4 — Clean Rebuild, Benchmark & Bảo vệ** | Ngày 5 – 6 | • **TV5** chủ trì cùng **TV1** và cả nhóm: chạy `docker compose down -v` dựng lại từ đầu `< 45 phút`; đo benchmark CSV vs Parquet & scale `--scale spark-worker=2`; hoàn thiện `README.md`, `runbook.md`, `architecture.png`, `benchmark.md` và tổng duyệt demo 5 UI. | **Sync 4 (Final)**: Đạt toàn bộ tiêu chí mục 5 trong `docs/KE_HOACH_XAY_DUNG.md`, sẵn sàng bảo vệ. |

### 5.2. Quy ước Git & Quản lý xung đột

1. **Quy ước nhánh (Branching):** Không push trực tiếp lên `main`. Mỗi thành viên dùng 1 nhánh riêng:
   - TV1: `feat/infra-platform-ops`
   - TV2: `feat/phase1-storage-nifi`
   - TV3: `feat/phase2-spark-hive`
   - TV4: `feat/phase3-airflow-ops`
   - TV5: `feat/phase4-qa-benchmark-docs`
2. **Quy tắc chỉnh sửa file dùng chung:** Mọi thay đổi ở `docker-compose.yml`, `.env.example`, `hadoop_conf/` phải qua PR để **TV1** review & merge, tránh xung đột port, volume hoặc biến môi trường.
3. **Vệ sinh Repository (`.gitignore`):** Tuyệt đối không commit `.env`, `data/*.csv`, `data/logs/`, file `*.jar`, `__pycache__/`, hoặc dữ liệu volume tạm. NiFi chỉ commit template nhẹ trong `nifi/templates/`.
