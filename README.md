# BigLearning — E-commerce Clickstream & Orders Pipeline

Dự án Big Data end-to-end: thu thập hành vi người dùng và đơn hàng thương mại điện tử,
xử lý theo kiến trúc **Medallion (bronze → silver → gold)** trên Hadoop/Spark,
điều phối bằng Airflow và trực quan hóa bằng dashboard.

> **Mới bắt đầu?** Đọc [`docs/HUONG_DAN_CHAY.md`](docs/HUONG_DAN_CHAY.md) — hướng dẫn chạy từng bước.
> Tài liệu kế hoạch đầy đủ: [`docs/KE_HOACH_XAY_DUNG.md`](docs/KE_HOACH_XAY_DUNG.md)
> Kiến trúc: [`docs/architecture.md`](docs/architecture.md) · Vận hành: [`docs/runbook.md`](docs/runbook.md) · Từ điển dữ liệu: [`docs/data_dictionary.md`](docs/data_dictionary.md)

---

## 1. Trạng thái hiện tại

| Phase | Nội dung | Trạng thái |
|---|---|---|
| 0 | Sửa nền tảng compose, healthcheck, volume, git, tài liệu khung | ✅ Hoàn thành & đã verify 23/11/2026 |
| 1 | Init HDFS + schema Postgres + flow NiFi + đối soát | ⬜ Chưa làm |
| 2 | Spark bronze/silver/gold + Hive + publish Postgres | ⬜ Chưa làm |
| 3 | Airflow DAG + data quality | ⬜ Chưa làm |
| 4 | Dashboard (Superset/Metabase) | ⬜ Chưa làm |
| 5 | Sơ đồ, test dựng lại, đo hiệu năng | ⬜ Chưa làm |

---

## 2. Kiến trúc tóm tắt

```
Nguồn (log clickstream 3.45 GB + orders.csv)
        │
        ├── Apache NiFi ──► HDFS /raw/clickstream
        └── PostgreSQL  ──► bảng orders_raw
                                  │
                    HDFS (namenode:9000)
                                  │
              Apache Spark 3.5.3 (master + worker)
              bronze → silver → gold (Parquet + Hive)
                                  │
                ┌─────────────────┴──────────────────┐
        Hive Metastore / HiveServer2        PostgreSQL (gold.*)
                                                    │
                                            Dashboard KPI
        Điều phối toàn bộ: Apache Airflow
```

Chi tiết + quyết định thiết kế: [`docs/architecture.md`](docs/architecture.md).

---

## 3. Yêu cầu môi trường

- Docker Desktop (WSL2 backend) đang chạy, cấp **≥ 10 GB RAM** cho WSL2.
- Docker Compose v2 (`docker compose version`).
- Git (khuyến nghị).
- Dữ liệu nguồn (không commit):
  - `data/2019-Oct.csv` — file gốc
  - `data/orders.csv` — sinh bởi `python scripts/prepare.py`
  - `data/logs/clickstream_*.log` — sinh bởi `python scripts/prepare.py`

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
├── hadoop.env
├── hadoop_conf/            # core-site.xml, hdfs-site.xml dùng chung
├── dags/                   # Airflow DAG (Phase 3)
├── postgres/init/          # DDL khởi tạo (Phase 1)
├── scripts/
│   ├── prepare.py          # tách dữ liệu nguồn
│   └── dev.ps1             # lệnh tắt cho Windows
├── docs/
│   ├── HUONG_DAN_CHAY.md   # hướng dẫn chạy từng bước
│   ├── KE_HOACH_XAY_DUNG.md
│   ├── architecture.md
│   ├── runbook.md
│   └── data_dictionary.md
├── Makefile
└── data/                   # KHÔNG commit dữ liệu lớn
```

---

## 7. Lệnh thường dùng

```powershell
docker compose ps                          # trạng thái + health
docker compose logs -f spark-master        # log 1 service
docker compose exec namenode hdfs dfs -ls / # duyệt HDFS
docker compose exec postgres-db psql -U admin -d ecommerce
docker compose exec spark-master spark-submit --version
docker compose down                        # dừng, giữ dữ liệu
docker compose down -v                     # XÓA toàn bộ volume (reset sạch)
```

---

## 8. Lưu ý

- Dữ liệu nguồn ~3.45 GB đặt trong `./data` (bind mount). Trên Windows, I/O qua bind mount chậm;
  nếu ingest quá lâu, copy log vào volume nội bộ trước (xem runbook).
- `Hive 2.3.2 ↔ Spark 3.5.3`: **đã kiểm chứng tương thích** ngày 23/11/2026 (xem mục 9).
- Không commit `.env`, `data/*.csv`, `data/logs`, file jar.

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
