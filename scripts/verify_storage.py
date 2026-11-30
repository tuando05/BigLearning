#!/usr/bin/env python3
"""Doi soat luu tru Phase 1 (HDFS /raw/clickstream & PostgreSQL orders_raw).

Kiem tra:
  1. Danh sach file va kich thuoc tung byte giua `data/logs/` va HDFS `/raw/clickstream`.
  2. Dung luong luu tru + tinh trang block HDFS qua `hdfs fsck`.
  3. So dong `data/orders.csv` (bo header) vs `public.orders_raw` trong PostgreSQL.
  4. Ghi ket qua kiem tra vao bang `public.pipeline_audit`.

Chay:
    python scripts/verify_storage.py
    python scripts/verify_storage.py --check-lines
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
HDFS_RAW_DIR = "/raw/clickstream"
LOCAL_LOGS_DIR = ROOT_DIR / "data" / "logs"
LOCAL_ORDERS_FILE = ROOT_DIR / "data" / "orders.csv"


def load_env(env_path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if not env_path.exists():
        return env
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        env[key.strip()] = val.strip().strip('"').strip("'")
    return env


def run_cmd(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=ROOT_DIR,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Lenh that bai ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDERR: {proc.stderr.strip()}"
        )
    return proc


def get_hdfs_files() -> dict[str, int]:
    """Lay map {ten_file: kich_thuoc_byte} trong /raw/clickstream."""
    proc = run_cmd(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-ls", HDFS_RAW_DIR]
    )
    files: dict[str, int] = {}
    # Dinh dang `hdfs dfs -ls`: perms repl user group size date time path
    line_re = re.compile(r"^-.*\s+(\d+)\s+\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}\s+(.+)$")
    for line in proc.stdout.splitlines():
        m = line_re.match(line.strip())
        if not m:
            continue
        size = int(m.group(1))
        name = m.group(2).strip().rsplit("/", 1)[-1]
        if name.endswith(".log"):
            files[name] = size
    return files


def count_local_lines(paths: list[Path]) -> int:
    total = 0
    for p in paths:
        with p.open("rb") as fh:
            for chunk in iter(lambda: fh.read(8 * 1024 * 1024), b""):
                total += chunk.count(b"\n")
    return total


def insert_audit(
    pg_user: str,
    pg_db: str,
    run_id: str,
    stage: str,
    target: str,
    rows_in: int | None,
    rows_out: int | None,
    duration_sec: float,
    status: str,
    note: str,
) -> None:
    safe_note = note.replace("'", "''")
    sql = (
        "INSERT INTO public.pipeline_audit "
        "(run_id, stage, target, rows_in, rows_out, duration_sec, status, note) "
        f"VALUES ('{run_id}', '{stage}', '{target}', "
        f"{'NULL' if rows_in is None else rows_in}, "
        f"{'NULL' if rows_out is None else rows_out}, "
        f"{duration_sec:.3f}, '{status}', '{safe_note}');"
    )
    run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres-db",
            "psql",
            "-U",
            pg_user,
            "-d",
            pg_db,
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            sql,
        ]
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Doi soat du lieu Phase 1 (HDFS & Postgres)")
    parser.add_argument(
        "--check-lines",
        action="store_true",
        help="Doi soat them tong so dong giua local logs va HDFS (ton thoi gian hon)",
    )
    parser.add_argument(
        "--no-audit",
        action="store_true",
        help="Khong ghi ket qua vao bang public.pipeline_audit",
    )
    args = parser.parse_args()

    env = load_env(ROOT_DIR / ".env")
    pg_user = env.get("POSTGRES_USER", "admin")
    pg_db = env.get("POSTGRES_DB", "ecommerce")
    run_id = f"verify_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"

    all_ok = True

    # ------------------------------------------------------------------
    # 1. Kiem tra HDFS /raw/clickstream
    # ------------------------------------------------------------------
    t0 = time.monotonic()
    local_logs = sorted(LOCAL_LOGS_DIR.glob("clickstream_*.log"))
    local_map = {p.name: p.stat().st_size for p in local_logs}
    local_bytes = sum(local_map.values())

    hdfs_map = get_hdfs_files()
    hdfs_bytes = sum(hdfs_map.values())

    missing_on_hdfs = sorted(set(local_map) - set(hdfs_map))
    size_mismatches = sorted(
        name for name in set(local_map) & set(hdfs_map) if local_map[name] != hdfs_map[name]
    )

    du_proc = run_cmd(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-du", "-s", "-h", HDFS_RAW_DIR]
    )
    fsck_proc = run_cmd(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "fsck", HDFS_RAW_DIR, "-files", "-blocks"]
    )
    fsck_healthy = "HEALTHY" in fsck_proc.stdout
    blocks_match = re.search(r"Total blocks \(validated\):\s*(\d+)", fsck_proc.stdout)
    total_blocks = blocks_match.group(1) if blocks_match else "?"

    hdfs_ok = (
        len(local_map) > 0
        and not missing_on_hdfs
        and not size_mismatches
        and fsck_healthy
    )

    line_note = ""
    if args.check_lines and hdfs_ok:
        local_lines = count_local_lines(local_logs)
        wc_proc = run_cmd(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "namenode",
                "sh",
                "-c",
                f"hdfs dfs -cat '{HDFS_RAW_DIR}/clickstream_*.log' | wc -l",
            ]
        )
        hdfs_lines = int(wc_proc.stdout.strip())
        if local_lines != hdfs_lines:
            hdfs_ok = False
        line_note = f", lines local={local_lines:,}/hdfs={hdfs_lines:,}"

    hdfs_duration = time.monotonic() - t0
    if not hdfs_ok:
        all_ok = False

    print("=== 1. KIEM TRA HDFS (/raw/clickstream) ===")
    print(f"- Local files : {len(local_map)} file ({local_bytes / (1024**3):.2f} GiB)")
    print(f"- HDFS files  : {len(hdfs_map)} file ({hdfs_bytes / (1024**3):.2f} GiB)")
    print(f"- hdfs dfs -du: {du_proc.stdout.strip()}")
    print(f"- hdfs fsck   : {'HEALTHY' if fsck_healthy else 'UNHEALTHY'} (blocks={total_blocks})")
    if missing_on_hdfs:
        print(f"- THIEU tren HDFS ({len(missing_on_hdfs)}): {', '.join(missing_on_hdfs[:5])} ...")
    if size_mismatches:
        print(f"- LECH kich thuoc ({len(size_mismatches)}): {', '.join(size_mismatches[:5])} ...")
    if line_note:
        print(f"- So dong     : {line_note.lstrip(', ')}")
    print(f"=> Ket qua HDFS: {'PASS' if hdfs_ok else 'FAIL'}\n")

    # ------------------------------------------------------------------
    # 2. Kiem tra PostgreSQL orders_raw & schema
    # ------------------------------------------------------------------
    t1 = time.monotonic()
    if not LOCAL_ORDERS_FILE.exists():
        raise RuntimeError(f"Khong tim thay {LOCAL_ORDERS_FILE}")
    orders_csv_rows = max(0, count_local_lines([LOCAL_ORDERS_FILE]) - 1)

    tbl_proc = run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres-db",
            "psql",
            "-U",
            pg_user,
            "-d",
            pg_db,
            "-tAc",
            (
                "SELECT "
                "(to_regclass('public.orders_raw') IS NOT NULL)::int || ',' || "
                "(to_regclass('public.pipeline_audit') IS NOT NULL)::int || ',' || "
                "(to_regclass('public.pipeline_summary') IS NOT NULL)::int;"
            ),
        ]
    )
    tbl_flags = tbl_proc.stdout.strip().split(",")
    tables_ok = tbl_flags == ["1", "1", "1"]

    pg_rows = 0
    if tables_ok:
        cnt_proc = run_cmd(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "postgres-db",
                "psql",
                "-U",
                pg_user,
                "-d",
                pg_db,
                "-tAc",
                "SELECT count(*) FROM public.orders_raw;",
            ]
        )
        pg_rows = int(cnt_proc.stdout.strip())

    pg_ok = tables_ok and pg_rows > 0 and pg_rows == orders_csv_rows
    pg_duration = time.monotonic() - t1
    if not pg_ok:
        all_ok = False

    print("=== 2. KIEM TRA POSTGRESQL (ecommerce) ===")
    print(f"- Bang (orders_raw, pipeline_audit, pipeline_summary): {'OK' if tables_ok else 'THIEU'}")
    print(f"- orders.csv  : {orders_csv_rows:,} dong (khong tinh header)")
    print(f"- orders_raw  : {pg_rows:,} dong")
    print(f"=> Ket qua Postgres: {'PASS' if pg_ok else 'FAIL'}\n")

    # ------------------------------------------------------------------
    # 3. Ghi ket qua vao pipeline_audit
    # ------------------------------------------------------------------
    if not args.no_audit and tables_ok:
        hdfs_note = (
            f"files={len(hdfs_map)}/{len(local_map)}, bytes={hdfs_bytes}, "
            f"blocks={total_blocks}, fsck={'HEALTHY' if fsck_healthy else 'UNHEALTHY'}{line_note}"
        )
        insert_audit(
            pg_user,
            pg_db,
            run_id,
            "phase1_verify_hdfs",
            HDFS_RAW_DIR,
            len(local_map),
            len(hdfs_map),
            hdfs_duration,
            "SUCCESS" if hdfs_ok else "FAILED",
            hdfs_note,
        )
        insert_audit(
            pg_user,
            pg_db,
            run_id,
            "phase1_verify_postgres",
            "public.orders_raw",
            orders_csv_rows,
            pg_rows,
            pg_duration,
            "SUCCESS" if pg_ok else "FAILED",
            f"csv_rows={orders_csv_rows}, pg_rows={pg_rows}",
        )
        print(f"Da ghi audit log vao public.pipeline_audit (run_id={run_id}).")

    return 0 if all_ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as err:
        print(f"[verify_storage] LOI: {err}", file=sys.stderr)
        sys.exit(1)
