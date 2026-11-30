<#
.SYNOPSIS
    Lệnh tắt quản lý môi trường BigLearning trên Windows.

.EXAMPLE
    .\scripts\dev.ps1 up
    .\scripts\dev.ps1 health
    .\scripts\dev.ps1 logs airflow
    .\scripts\dev.ps1 reset -Yes
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet("up", "down", "reset", "ps", "health", "logs", "config", "hdfs", "psql", "spark", "urls", "init-hdfs", "init-pg", "setup-nifi", "verify", "beeline", "stats")]
    [string]$Action = "up",

    # Tên service khi dùng action "logs" (vd: namenode, nifi, airflow)
    [Parameter(Position = 1)]
    [string]$Service,

    [switch]$Yes
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    if (-not (Test-Path ".env")) {
        if (-not (Test-Path ".env.example")) {
            throw "Không tìm thấy .env.example"
        }
        Copy-Item ".env.example" ".env"
        Write-Host "Đã tạo .env từ .env.example" -ForegroundColor Yellow
    }

    # Đọc .env để lấy thông tin Postgres
    $envMap = @{}
    Get-Content ".env" | ForEach-Object {
        if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
            $envMap[$matches[1].Trim()] = $matches[2].Trim()
        }
    }
    $pgUser = if ($envMap.ContainsKey("POSTGRES_USER")) { $envMap["POSTGRES_USER"] } else { "admin" }
    $pgDb = if ($envMap.ContainsKey("POSTGRES_DB")) { $envMap["POSTGRES_DB"] } else { "ecommerce" }

    function Get-EnvOrDefault($map, $key, $default) {
        if ($map.ContainsKey($key) -and $map[$key]) { return $map[$key] }
        return $default
    }

    switch ($Action) {
        "up" {
            docker compose up -d
            if ($LASTEXITCODE -ne 0) { throw "docker compose up thất bại" }
            docker compose ps
        }
        "down" {
            docker compose down
        }
        "reset" {
            if (-not $Yes) {
                $answer = Read-Host "CẢNH BÁO: sẽ XÓA toàn bộ volume (HDFS, Postgres, NiFi flow). Gõ 'yes' để tiếp tục"
                if ($answer -ne "yes") {
                    Write-Host "Đã hủy."
                    return
                }
            }
            docker compose down -v
            docker compose up -d
            docker compose ps
        }
        "ps" {
            docker compose ps
        }
        "health" {
            docker compose ps
            Write-Host ""
            Write-Host "Nếu cột STATUS chưa 'healthy', xem log: .\scripts\dev.ps1 logs <service>"
        }
        "logs" {
            if ($Service) {
                docker compose logs -f --tail=200 $Service
            }
            else {
                docker compose logs -f --tail=200
            }
        }
        "config" {
            docker compose config --quiet
            if ($LASTEXITCODE -eq 0) {
                Write-Host "OK: docker-compose.yml hợp lệ" -ForegroundColor Green
            }
            else {
                throw "docker-compose.yml KHÔNG hợp lệ"
            }
        }
        "hdfs" {
            docker compose exec namenode hdfs dfs -ls /
        }
        "psql" {
            docker compose exec postgres-db psql -U $pgUser -d $pgDb
        }
        "spark" {
            docker compose exec spark-master /opt/spark/bin/spark-submit --version
        }
        "urls" {
            $nnPort = Get-EnvOrDefault $envMap "NAMENODE_WEB_PORT" "9870"
            $nifiPort = Get-EnvOrDefault $envMap "NIFI_PORT" "8443"
            $sparkPort = Get-EnvOrDefault $envMap "SPARK_MASTER_WEB_PORT" "8081"
            $hivePort = Get-EnvOrDefault $envMap "HIVE_WEB_PORT" "10002"
            $airflowPort = Get-EnvOrDefault $envMap "AIRFLOW_PORT" "8080"
            $pgPort = Get-EnvOrDefault $envMap "POSTGRES_PORT" "5432"
            Write-Host "HDFS NameNode : http://localhost:$nnPort"
            Write-Host "NiFi          : https://localhost:$nifiPort/nifi"
            Write-Host "Spark Master  : http://localhost:$sparkPort"
            Write-Host "Hive UI       : http://localhost:$hivePort"
            Write-Host "Airflow       : http://localhost:$airflowPort"
            Write-Host "PostgreSQL    : localhost:$pgPort (db: $pgDb, user: $pgUser)"
        }
        "init-hdfs" {
            docker compose exec -T namenode bash /scripts/init_hdfs.sh
        }
        "init-pg" {
            Get-Content "postgres\init\01_schema.sql" -Raw | docker compose exec -T postgres-db psql -U $pgUser -d $pgDb -v ON_ERROR_STOP=1
        }
        "setup-nifi" {
            python scripts\setup_nifi_flow.py --start
        }
        "verify" {
            python scripts\verify_storage.py
        }
        "beeline" {
            docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000
        }
        "stats" {
            docker stats --no-stream
        }
    }
}
finally {
    Pop-Location
}
