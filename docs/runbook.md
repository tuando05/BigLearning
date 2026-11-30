# Runbook vận hành

## 1. Chuẩn bị lần đầu

```powershell
Copy-Item .env.example .env
docker compose up -d
docker compose ps
```

Trạng thái mong đợi: tất cả service `Up ... (healthy)`.
Lần đầu có thể mất 3–5 phút (NiFi và Hive khởi động chậm).

Kiểm tra nhanh:

```powershell
docker compose exec namenode hdfs dfs -ls /
docker compose exec spark-master /opt/spark/bin/spark-submit --version
docker compose exec postgres-db pg_isready -U admin -d ecommerce
```

## 2. Kiểm tra sức khỏe

```powershell
.\scripts\dev.ps1 health
# hoặc
docker compose ps
docker inspect --format '{{.Name}} {{.State.Health.Status}}' namenode datanode postgres-db nifi hive-metastore hive-server spark-master airflow
```

| Service | Cách kiểm tra thủ công |
|---|---|
| namenode | http://localhost:9870 |
| datanode | http://localhost:9864 |
| nifi | https://localhost:8443/nifi (chứng chỉ tự ký → chọn "Advanced") |
| spark-master | http://localhost:8081 |
| hive-server | `docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -e 'show databases;'` |
| airflow | http://localhost:8080/health |
| postgres | `docker compose exec postgres-db psql -U admin -d ecommerce -c '\dt'` |

## 3. Vòng đời

```powershell
docker compose up -d                 # bật
docker compose stop                  # dừng, giữ container + volume
docker compose down                  # xóa container, GIỮ volume
docker compose down -v               # xóa container + volume (reset sạch)
docker compose up -d --scale spark-worker=2   # scale worker
```

Reset sạch rồi dựng lại (bài test bắt buộc ở Phase 4):

```powershell
docker compose down -v
docker compose up -d
```

> Sau `down -v`, PostgreSQL init script chạy lại, HDFS format lại, NiFi mất flow cũ.
> Luôn export flow NiFi ra `nifi/templates/` trước khi reset.

## 4. Sự cố thường gặp

### 4.1. `port is already allocated`
- Nguyên nhân: cổng bị app khác chiếm (rất hay gặp: 5432, 8080, 8081 trên Windows).
- Xử lý: đổi cổng trong `.env`, ví dụ `POSTGRES_PORT=55432`, `AIRFLOW_PORT=8088` rồi `docker compose up -d`.
- Kiểm tra: `netstat -ano | findstr :8080`.

### 4.2. Docker Desktop hết RAM / container bị kill
- Triệu chứng: Spark worker, NiFi hoặc Airflow restart liên tục, exit code 137.
- Xử lý: tăng RAM cho WSL2 trong `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=12GB
processors=4
swap=4GB
```

  sau đó `wsl --shutdown` và mở lại Docker Desktop.
- Giảm tải: sửa `SPARK_WORKER_MEMORY`, `NIFI_JVM_HEAP_MAX` trong `.env`/compose.

### 4.3. NameNode không healthy
```powershell
docker compose logs --tail=100 namenode
```
- Nếu volume cũ hỏng định dạng: `docker compose down -v` rồi `up -d` (mất dữ liệu HDFS).
- Kiểm tra `CLUSTER_NAME` trong `.env` khớp `hadoop.env`.
- NameNode có thể đang ở safe mode: `docker compose exec namenode hdfs dfsadmin -safemode leave`.

### 4.4. DataNode không kết nối được NameNode
- `docker compose logs datanode`; thường do NameNode chưa sẵn sàng.
- Chỉ cần `docker compose restart datanode`.

### 4.5. Hive metastore fail / schema version mismatch
```powershell
docker compose logs --tail=100 hive-metastore
```
- Nếu `hive-metastore-postgresql` chưa sẵn sàng: `docker compose restart hive-metastore`.
- Nếu schema cũ: `docker compose down -v` (xóa volume metastore) rồi dựng lại.
- Lưu ý tương thích Spark 3.5.3 ↔ Hive 2.3.2: nếu Spark báo lỗi metastore,
  xem phương án nâng `apache/hive:3.1.3` ở mục 6 kế hoạch.

### 4.6. NiFi không thấy HDFS
- Kiểm tra mount bên trong container:
  `docker compose exec nifi ls -l /opt/nifi/hadoop-conf`
- Trong processor `PutHDFS`, đặt **Hadoop Configuration Resources** =
  `/opt/nifi/hadoop-conf/core-site.xml,/opt/nifi/hadoop-conf/hdfs-site.xml`.
- Kiểm tra `HADOOP_CONF_DIR=/opt/nifi/hadoop-conf` trong `docker compose exec nifi env`.

### 4.7. NiFi hết heap / chậm
- Tăng `NIFI_JVM_HEAP_MAX` (ví dụ 2g) và `mem_limit` tương ứng.
- Dùng `ListFile` theo batch thay vì `GetFile` từng file 140 MB.
- Theo dõi bulletin trên UI; xóa provenance cũ nếu phình to.

### 4.8. Spark job ghi ra `file://` thay vì HDFS
- `docker compose exec spark-master env | findstr HADOOP_CONF_DIR` phải là `/opt/spark/hadoop-conf`.
- Kiểm tra `core-site.xml` có `fs.defaultFS=hdfs://namenode:9000`.
- Trong job đặt tường minh `spark.hadoop.fs.defaultFS=hdfs://namenode:9000`.

### 4.9. Airflow không thấy DAG
- `docker compose exec airflow airflow dags list`
- Kiểm tra file nằm trong `dags/`, không có lỗi import: `docker compose logs airflow | findstr ERROR`.
- Chờ 30–60 giây để scheduler quét lại.

### 4.10. Metastore chạy Derby thay vì PostgreSQL
- Triệu chứng: log `Version information not found in metastore`; `schematool -info` báo
  `jdbc:derby:;databaseName=metastore_db`.
- Nguyên nhân: image `bde2020/hive` chỉ đọc biến `HIVE_SITE_CONF_*`; `HIVE_CORE_CONF_*` bị bỏ qua.
- Kiểm tra: `docker compose exec hive-metastore grep -A2 ConnectionURL /opt/hive/conf/hive-site.xml`.
- Xử lý: giữ đúng tiền tố `HIVE_SITE_CONF_javax_jdo_option_ConnectionURL` (đã cấu hình trong compose).

### 4.11. NiFi báo unhealthy dù UI mở được
- Nguyên nhân: NiFi bind web server vào hostname container, không bind `localhost`.
- Kiểm tra: `docker exec nifi sh -c 'curl -fk -s -o /dev/null -w "%{http_code}" https://$(hostname):8443/nifi-api/access/config'`
  phải trả `200`.
- Healthcheck trong compose đã dùng `$(hostname)`; không đổi thành `localhost`.

### 4.12. Spark worker không kết nối được driver (Phase 3)
- Driver chạy trong container Airflow → worker phải truy cập được `airflow:port`.
- Đặt `spark.driver.host=airflow`, `spark.driver.bindAddress=0.0.0.0`,
  `spark.driver.port` cố định và mở dải `spark.blockManager.port`.
- Đơn giản hơn: chạy `spark-submit` trong `spark-master` bằng `docker exec` (client mode).

### 4.13. Spark báo `ClassNotFoundException: org.postgresql.Driver`
- Nguyên nhân: thiếu JDBC driver hoặc truyền sai đường dẫn `--jars` khi `spark-submit`.
- Kiểm tra file bên trong container Spark:
  `docker compose exec spark-master ls -l /opt/spark-apps/jars/postgresql-42.7.14.jar`
- Nếu chưa có, copy `data/postgresql-42.7.14.jar` sang `spark/jars/postgresql-42.7.14.jar` và truyền `--jars /opt/spark-apps/jars/postgresql-42.7.14.jar` khi chạy `spark-submit`.

### 4.14. Airflow không gọi được `docker exec` qua `/var/run/docker.sock`
- Nguyên nhân: image Airflow mặc định chưa cài `docker` CLI hoặc user `airflow` (UID 50000) thiếu quyền truy cập socket `/var/run/docker.sock`.
- Kiểm tra trong `airflow/Dockerfile` đã cài `docker-ce-cli` (hoặc dùng `apache-airflow-providers-docker`) và cấp quyền/group socket phù hợp.
- Kiểm tra nhanh từ container Airflow: `docker compose exec airflow docker ps`.

## 5. Sao lưu / khôi phục

| Dữ liệu | Vị trí |
|---|---|
| HDFS | volume `biglearning_hadoop_namenode`, `..._datanode` |
| PostgreSQL | volume `biglearning_postgres_data` |
| Hive metastore schema | volume `biglearning_hive_metastore_data` |
| NiFi flow | volume `biglearning_nifi_conf` (flow.xml.gz) + template export |
| Airflow log | volume `biglearning_airflow_logs` |

Export flow NiFi: UI → `Operate` → `Templates` / hoặc tải `flow.json.gz` từ
`/opt/nifi/nifi-current/conf/flow.json.gz` (NiFi 1.25 dùng `flow.json.gz`).

Sao lưu nhanh:

```powershell
docker run --rm -v biglearning_postgres_data:/data -v ${PWD}:/backup alpine tar czf /backup/pg_backup.tgz -C /data .
```
