#!/usr/bin/env bash
# Khoi tao cau truc thu muc HDFS cho du an BigLearning (idempotent).
set -euo pipefail

echo "[init_hdfs] Cho NameNode thoat safe mode..."
hdfs dfsadmin -safemode wait

DIRS=(
  "/raw"
  "/raw/clickstream"
  "/warehouse"
  "/warehouse/clickstream_parquet"
  "/warehouse/orders_parquet"
  "/warehouse/daily_summary"
  "/user"
  "/user/hive"
  "/user/hive/warehouse"
  "/tmp"
)

echo "[init_hdfs] Tao cac thu muc HDFS..."
hdfs dfs -mkdir -p "${DIRS[@]}"

echo "[init_hdfs] Cap quyen 777 cho moi truong demo..."
hdfs dfs -chmod -R 777 /raw /warehouse /user/hive/warehouse /tmp

echo "[init_hdfs] Kiem tra lai cay thu muc:"
hdfs dfs -ls / /raw /warehouse
echo "[init_hdfs] Hoan tat!"
