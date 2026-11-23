# Lệnh tắt cho dự án (cần GNU Make; trên Windows khuyến nghị dùng scripts/dev.ps1)
COMPOSE := docker compose
POSTGRES_USER ?= admin
POSTGRES_DB ?= ecommerce

.PHONY: help up down reset ps logs health config hdfs psql spark-version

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
