# BigLearning — Nền tảng Lưu trữ, Xử lý Phân tán & Vận hành Big Data

Dự án triển khai hệ thống Big Data end-to-end trên Docker Compose, tập trung vào **kiến trúc tích hợp công cụ, lưu trữ phân tán, xử lý song song và vận hành tự động** với bộ công cụ: **HDFS, Apache NiFi, PostgreSQL, Apache Spark, Apache Hive và Apache Airflow**.

> Dữ liệu thương mại điện tử (`2019-Oct.csv` ~3.45 GB clickstream + `orders.csv` ~80 MB) được sử dụng làm **workload kiểm tải thực tế** để kiểm chứng lưu trữ, nén Parquet, đồng bộ JDBC, điều phối và benchmark hệ thống.
>
> **Mới bắt đầu?** Đọc [`docs/HUONG_DAN_CHAY.md`](docs/HUONG_DAN_CHAY.md) — hướng dẫn chạy từng bước.
> Kế hoạch triển khai: [`docs/KE_HOACH_XAY_DUNG.md`](docs/KE_HOACH_XAY_DUNG.md) · Phân công nhóm: [`docs/PHAN_CHIA_CONG_VIEC.md`](docs/PHAN_CHIA_CONG_VIEC.md)
> Kiến trúc: [`docs/architecture.md`](docs/architecture.md) · Vận hành: [`docs/runbook.md`](docs/runbook.md) · Đặc tả lưu trữ: [`docs/data_dictionary.md`](docs/data_dictionary.md)

---

## 1. Trạng thái hiện tại

| Phase | Nội dung | Trạng thái |
|---|---|---|
| 0 | Nền tảng Docker Compose, healthcheck, volume, git, tài liệu khung | ✅ Hoàn thành & đã verify 23/11/2026 |
| 1 | Lưu trữ phân tán HDFS + schema Postgres + flow NiFi + đối soát (`verify_storage.py`) | ⬜ Chưa làm |
| 2 | Xử lý phân tán Spark (Parquet Snappy + JDBC Postgres) + Catalog Hive (`bigdata.*`) | ⬜ Chưa làm |
| 3 | Điều phối vận hành Airflow (`LocalExecutor`, DAG `bigdata_ops_pipeline`, retry, audit) | ⬜ Chưa làm |
| 4 | Kiểm thử vận hành (`down -v`, fault-tolerance), benchmark (CSV vs Parquet, scale worker) & hồ sơ kiến trúc | ⬜ Chưa làm |

---

## 2. Kiến trúc tóm tắt (5 tầng công cụ & vận hành)

```
Workload kiểm tải (clickstream_*.log ~3.45 GB + orders.csv ~80 MB)
        │
        ├── Apache NiFi 1.25.0 ──► HDFS /raw/clickstream
        └── PostgreSQL 15      ──► orders_raw / pipeline_audit / pipeline_summary
                                          │
                            HDFS (namenode:9000 + datanode)
                                          │
                      Apache Spark 3.5.3 (master + worker x N)
                  Parquet (Snappy, partition) + đồng bộ JDBC 2 chiều
                                          │
                        ┌─────────────────┴─────────────────┐
                Hive Metastore (9083)                PostgreSQL (pipeline_summary)
                HiveServer2 (10000 / beeline)
        Điều phối & phục hồi lỗi: Apache Airflow 2.9.3 (LocalExecutor)
```

Chi tiết kiến trúc & nguyên tắc vận hành: [`docs/architecture.md`](docs/architecture.md).

---

## 3. Yêu cầu môi trường

- Docker Desktop (WSL2 backend) đang chạy, cấp **≥ 10 GB RAM** cho WSL2 (khuyến nghị 10–12 GB).
- Docker Compose v2 (`docker compose version`).
- Git (khuyến nghị).
- Dữ liệu workload (không commit):
  - `data/2019-Oct.csv` — file gốc
  - `data/orders.csv` — sinh bởi `python scripts/prepare.py`
  - `data/logs/clickstream_*.log` — sinh bởi `python scripts/prepare.py`
- JDBC driver cho Spark: đặt `postgresql-42.7.14.jar` trong `spark/jars/` (được mount vào `/opt/spark-apps/jars/postgresql-42.7.14.jar`).

> Nếu chưa có `orders.csv` / `logs/`, chạy `python scripts/prepare.py` trước.

---

## 4. Chạy nhanh

```powershell
# 1) Tạo file cấu hình
Copy-Item .env.example .env

# 2) Bật toàn bộ hệ thống
docker compose up -d

# 3) Theo dõi trạng thái (chờ tất cả "healthy")
docker compose ps

# 4) Xem log khi có service lỗi
docker compose logs -f namenode
```

Hoặc dùng script tiện ích:

```powershell
.\scripts\dev.ps1 up
.\scripts\dev.ps1 health
.\scripts\dev.ps1 hdfs
.\scripts\dev.ps1 psql
```

---

## 5. Địa chỉ truy cập

| Thành phần | URL | Tài khoản |
|---|---|---|
| HDFS NameNode UI | http://localhost:9870 | — |
| HDFS DataNode UI | http://localhost:9864 | — |
| Apache NiFi | https://localhost:8443/nifi | `admin` / `adminpassword123` |
| Spark Master UI | http://localhost:8081 | — |
| HiveServer2 | `jdbc:hive2://localhost:10000` | — |
| HiveServer2 UI | http://localhost:10002 | — |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL | `localhost:5432` / db `ecommerce` | `admin` / `adminpassword` |

Tất cả tài khoản/cổng đổi được trong `.env`.

---

## 6. Cấu trúc thư mục

```
BigLearning/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── Makefile
├── hadoop.env
├── hadoop_conf/            # core-site.xml, hdfs-site.xml dùng chung
├── nifi/
│   └── templates/          # Template flow NiFi (Phase 1)
├── postgres/init/          # DDL khởi tạo orders_raw, pipeline_audit, pipeline_summary (Phase 1)
├── hive/init/              # DDL database Hive (Phase 2)
├── spark/
│   ├── conf/               # spark-defaults.conf (Phase 2)
│   ├── jars/               # postgresql-42.7.14.jar (không commit)
│   └── jobs/               # smoke_test.py và các Spark job (Phase 2)
├── airflow/                # Dockerfile, requirements.txt cho LocalExecutor (Phase 3)
├── dags/                   # Airflow DAG bigdata_ops_pipeline.py (Phase 3)
├── scripts/
│   ├── prepare.py          # tách dữ liệu workload
│   └── dev.ps1             # lệnh tắt cho Windows
├── docs/
│   ├── HUONG_DAN_CHAY.md   # hướng dẫn chạy từng bước
│   ├── KE_HOACH_XAY_DUNG.md
│   ├── PHAN_CHIA_CONG_VIEC.md
│   ├── architecture.md
│   ├── runbook.md
│   └── data_dictionary.md
└── data/                   # KHÔNG commit dữ liệu lớn
```

---

## 7. Lệnh thường dùng

```powershell
docker compose ps                          # trạng thái + health
docker compose logs -f spark-master        # log 1 service
docker compose exec namenode hdfs dfs -ls / # duyệt HDFS
docker compose exec postgres-db psql -U admin -d ecommerce
docker compose exec spark-master /opt/spark/bin/spark-submit --version
docker compose up -d --scale spark-worker=2 # mở rộng thêm worker Spark
docker compose down                        # dừng, giữ dữ liệu
docker compose down -v                     # XÓA toàn bộ volume (reset sạch)
```

---

## 8. Lưu ý

- Dữ liệu workload ~3.45 GB đặt trong `./data` (bind mount). Trên Windows, I/O qua bind mount chậm; nếu ingest quá lâu, có thể copy log vào volume nội bộ trước hoặc dùng `max_valid_rows` trong `scripts/prepare.py` khi test luồng.
- `Hive 2.3.2 ↔ Spark 3.5.3`: **đã kiểm chứng tương thích** ngày 23/11/2026 (xem mục 9).
- Không commit `.env`, `data/*.csv`, `data/logs`, file `*.jar`.

## 9. Kết quả kiểm chứng Phase 0 (23/11/2026)

| Hạng mục | Kết quả |
|---|---|
| `docker compose config` | ✅ hợp lệ |
| Trạng thái service | ✅ 10/10 Up, 9/9 service có healthcheck đều `healthy` |
| HDFS ghi/đọc (`put` + `cat`) | ✅ thành công |
| Spark standalone cluster | ✅ SparkPi chạy qua `spark://spark-master:7077` |
| Spark → HDFS → Hive Metastore | ✅ tạo bảng `smoke_db.probe`, đọc lại 2 dòng |
| HiveServer2 truy vấn bảng do Spark tạo | ✅ `beeline` trả về đúng dữ liệu |
| Dọn dẹp dữ liệu test | ✅ đã drop database/bảng smoke test |

**Lỗi phát hiện thêm trong lúc verify và đã sửa:**

1. Image `bde2020/hive` chỉ đọc biến `HIVE_SITE_CONF_*` để ghi `hive-site.xml`.
   Dùng `HIVE_CORE_CONF_*` khiến metastore rơi về Derby → đã đổi sang `HIVE_SITE_CONF_*`.
2. NiFi bind web server vào **hostname container** chứ không phải `localhost`
   → healthcheck đổi sang `https://$(hostname):8443/...`.
3. `hive-metastore-postgresql` trước đây dùng anonymous volume → thêm named volume
   `hive_metastore_data` để giữ schema qua `down/up`.
4. Spark cần thư mục job → thêm mount `./spark:/opt/spark-apps` cho master và worker.
