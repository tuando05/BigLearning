"""Smoke test Phase 0/2: kiểm tra Spark -> HDFS -> Hive Metastore.

Chạy:
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark-apps/jobs/smoke_test.py

Kỳ vọng:
  - in ra ROW_COUNT=2
  - tạo database smoke_db, bảng smoke_db.probe trong Hive Metastore
  - dữ liệu Parquet nằm trên HDFS tại /user/hive/warehouse/smoke_db.db/probe
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("smoke-test")
    .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
    .config("hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .config("spark.sql.parquet.outputTimestampType", "INT96")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE DATABASE IF NOT EXISTS smoke_db")
spark.sql("DROP TABLE IF EXISTS smoke_db.probe")

df = spark.createDataFrame([(1, "view"), (2, "purchase")], "id int, event_type string")
df.write.mode("overwrite").saveAsTable("smoke_db.probe")

count = spark.table("smoke_db.probe").count()
print(f"ROW_COUNT={count}")
print("TABLES=" + ",".join(t.name for t in spark.catalog.listTables("smoke_db")))
spark.stop()
