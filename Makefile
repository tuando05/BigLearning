# Lệnh tắt cho dự án (cần GNU Make; trên Windows khuyến nghị dùng scripts/dev.ps1)
COMPOSE := docker compose
POSTGRES_USER ?= admin
POSTGRES_DB ?= ecommerce

.PHONY: help up down reset ps logs health config hdfs psql spark-version init-hdfs init-pg setup-nifi verify beeline stats

help:
	@echo "up            - khoi dong toan bo he thong"
	@echo "down          - dung va xoa container (giu volume)"
	@echo "reset         - XOA toan bo volume roi khoi dong lai"
	@echo "ps            - trang thai cac service"
	@echo "logs          - theo doi log (tat ca)"
	@echo "health        - trang thai health"
	@echo "config        - validate docker-compose.yml"
	@echo "hdfs          - liet ke thu muc goc HDFS"
	@echo "psql          - mo psql cua database ecommerce"
	@echo "spark-version - kiem tra Spark"
	@echo "init-hdfs     - khoi tao thu muc HDFS Phase 1"
	@echo "init-pg       - khoi tao bang & nap orders_raw Phase 1"
	@echo "setup-nifi    - tao, export template va chay flow NiFi"
	@echo "verify        - doi soat du lieu HDFS & Postgres Phase 1"
	@echo "beeline       - mo HiveServer2 CLI"
	@echo "stats         - xem RAM/CPU cac container"

up:
	$(COMPOSE) up -d
	$(COMPOSE) ps

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v
	$(COMPOSE) up -d

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=200

health:
	docker inspect --format "{{.Name}} {{.State.Health.Status}}" \
		namenode datanode postgres-db nifi hive-metastore hive-server spark-master airflow

config:
	$(COMPOSE) config --quiet && echo "OK: docker-compose.yml hop le"

hdfs:
	$(COMPOSE) exec namenode hdfs dfs -ls /

psql:
	$(COMPOSE) exec postgres-db psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

spark-version:
	$(COMPOSE) exec spark-master /opt/spark/bin/spark-submit --version

init-hdfs:
	$(COMPOSE) exec -T namenode bash /scripts/init_hdfs.sh

init-pg:
	$(COMPOSE) exec -T postgres-db psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -v ON_ERROR_STOP=1 < postgres/init/01_schema.sql

setup-nifi:
	python scripts/setup_nifi_flow.py --start

verify:
	python scripts/verify_storage.py

beeline:
	$(COMPOSE) exec hive-server beeline -u jdbc:hive2://localhost:10000

stats:
	docker stats --no-stream
