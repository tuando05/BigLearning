#!/usr/bin/env python3
"""Tu dong tao, quan ly va export flow Apache NiFi cho Phase 1 (BigLearning).

Chay sau khi `docker compose up -d` va container `nifi` dat trang thai healthy:
    python scripts/setup_nifi_flow.py --start
"""

from __future__ import annotations

import argparse
import json
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
PROCESS_GROUP_NAME = "BigLearning Clickstream Ingest"
TEMPLATE_NAME = "ecommerce_ingest"
TEMPLATE_PATH = ROOT_DIR / "nifi" / "templates" / f"{TEMPLATE_NAME}.xml"


def load_env(env_path: Path) -> dict[str, str]:
    """Doc file .env thanh dict don gian."""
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


class NiFiClient:
    """Client toi gian giao tiep NiFi REST API (chi dung Python stdlib)."""

    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.token: str | None = None
        self.ssl_ctx = ssl._create_unverified_context()

    def _request(
        self,
        method: str,
        path: str,
        data: Any = None,
        content_type: str = "application/json",
        expect_json: bool = True,
    ) -> Any:
        url = f"{self.base_url}{path}"
        headers: dict[str, str] = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        body: bytes | None = None
        if data is not None:
            if content_type == "application/json":
                body = json.dumps(data).encode("utf-8")
                headers["Content-Type"] = "application/json"
            elif isinstance(data, bytes):
                body = data
                headers["Content-Type"] = content_type
            else:
                body = str(data).encode("utf-8")
                headers["Content-Type"] = content_type

        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, context=self.ssl_ctx, timeout=30) as resp:
                raw = resp.read()
                if not raw:
                    return None
                text = raw.decode("utf-8")
                return json.loads(text) if expect_json else text
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"NiFi API {method} {path} -> HTTP {exc.code}: {detail}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(
                f"Khong ket noi duoc toi NiFi tai {self.base_url}: {exc.reason}. "
                "Hay kiem tra Docker Desktop va container `nifi` da healthy chua."
            ) from exc

    def login(self) -> None:
        payload = urllib.parse.urlencode(
            {"username": self.username, "password": self.password}
        )
        token = self._request(
            "POST",
            "/nifi-api/access/token",
            data=payload,
            content_type="application/x-www-form-urlencoded",
            expect_json=False,
        )
        if not token:
            raise RuntimeError("Khong nhan duoc access token tu NiFi.")
        self.token = token.strip()

    def get(self, path: str, expect_json: bool = True) -> Any:
        return self._request("GET", path, expect_json=expect_json)

    def post(self, path: str, data: Any, expect_json: bool = True) -> Any:
        return self._request("POST", path, data=data, expect_json=expect_json)

    def put(self, path: str, data: Any) -> Any:
        return self._request("PUT", path, data=data, expect_json=True)

    def delete(self, path: str) -> Any:
        return self._request("DELETE", path, expect_json=True)


def get_bundle_map(client: NiFiClient) -> dict[str, dict[str, str]]:
    """Tra cuu bundle version thuc te cua cac processor trong NiFi."""
    resp = client.get("/nifi-api/flow/processor-types")
    bundles: dict[str, dict[str, str]] = {}
    for item in resp.get("processorTypes", []):
        ptype = item.get("type")
        bundle = item.get("bundle")
        if ptype and bundle and ptype not in bundles:
            bundles[ptype] = bundle
    return bundles


def find_process_group(client: NiFiClient, root_id: str, name: str) -> dict[str, Any] | None:
    flow = client.get(f"/nifi-api/flow/process-groups/{root_id}")
    for pg in flow["processGroupFlow"]["flow"].get("processGroups", []):
        if pg["component"]["name"] == name:
            return pg
    return None


def stop_and_delete_pg(client: NiFiClient, pg_id: str) -> None:
    print(f"[setup_nifi] Dang dung va xoa Process Group cu ({pg_id})...")
    client.put(
        f"/nifi-api/flow/process-groups/{pg_id}",
        {"id": pg_id, "state": "STOPPED"},
    )
    time.sleep(1.5)

    # Drop tat ca FlowFile ton dong trong cac queue truoc khi xoa PG
    drop_req = client.post(
        f"/nifi-api/process-groups/{pg_id}/empty-all-queues-requests",
        data={},
    )
    req_id = drop_req["dropRequest"]["id"]
    for _ in range(30):
        status = client.get(
            f"/nifi-api/process-groups/{pg_id}/empty-all-queues-requests/{req_id}"
        )
        if status["dropRequest"].get("finished"):
            break
        time.sleep(0.5)
    client.delete(f"/nifi-api/process-groups/{pg_id}/empty-all-queues-requests/{req_id}")

    pg_detail = client.get(f"/nifi-api/process-groups/{pg_id}")
    version = pg_detail["revision"]["version"]
    client.delete(f"/nifi-api/process-groups/{pg_id}?version={version}")


def create_processor(
    client: NiFiClient,
    pg_id: str,
    bundle_map: dict[str, dict[str, str]],
    ptype: str,
    name: str,
    x: float,
    y: float,
    properties: dict[str, str],
    scheduling_period: str = "0 sec",
) -> dict[str, Any]:
    if ptype not in bundle_map:
        raise RuntimeError(f"Khong tim thay processor type trong NiFi: {ptype}")

    payload = {
        "revision": {"version": 0},
        "component": {
            "type": ptype,
            "bundle": bundle_map[ptype],
            "name": name,
            "position": {"x": x, "y": y},
            "config": {
                "schedulingPeriod": scheduling_period,
                "properties": properties,
            },
        },
    }
    return client.post(f"/nifi-api/process-groups/{pg_id}/processors", payload)


def update_auto_terminated(
    client: NiFiClient,
    proc: dict[str, Any],
    routed_relationships: set[str],
) -> None:
    """Tu dong auto-terminate cac relationship khong duoc noi day."""
    all_rels = {r["name"] for r in proc["component"].get("relationships", [])}
    to_terminate = sorted(all_rels - routed_relationships)
    if not to_terminate:
        return
    pid = proc["id"]
    latest = client.get(f"/nifi-api/processors/{pid}")
    client.put(
        f"/nifi-api/processors/{pid}",
        {
            "revision": latest["revision"],
            "component": {
                "id": pid,
                "config": {
                    "autoTerminatedRelationships": to_terminate,
                },
            },
        },
    )


def create_connection(
    client: NiFiClient,
    pg_id: str,
    source_id: str,
    dest_id: str,
    relationships: list[str],
) -> dict[str, Any]:
    payload = {
        "revision": {"version": 0},
        "component": {
            "source": {"id": source_id, "groupId": pg_id, "type": "PROCESSOR"},
            "destination": {"id": dest_id, "groupId": pg_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
            "backPressureObjectThreshold": 50,
            "backPressureDataSizeThreshold": "512 MB",
        },
    }
    return client.post(f"/nifi-api/process-groups/{pg_id}/connections", payload)


def build_ingest_flow(client: NiFiClient, root_id: str) -> str:
    """Tao Process Group `BigLearning Clickstream Ingest` day du 5 processor."""
    print(f"[setup_nifi] Dang tao Process Group '{PROCESS_GROUP_NAME}'...")
    pg = client.post(
        f"/nifi-api/process-groups/{root_id}/process-groups",
        {
            "revision": {"version": 0},
            "component": {
                "name": PROCESS_GROUP_NAME,
                "position": {"x": 200.0, "y": 180.0},
                "comments": "BigLearning Phase 1: ListFile -> FetchFile -> PutHDFS (/raw/clickstream)",
            },
        },
    )
    pg_id = pg["id"]
    bundles = get_bundle_map(client)

    list_file = create_processor(
        client,
        pg_id,
        bundles,
        "org.apache.nifi.processors.standard.ListFile",
        "ListFile (Clickstream Logs)",
        100.0,
        100.0,
        properties={
            "Input Directory": "/opt/nifi/data-input/logs",
            "File Filter": r"clickstream_.*\.log",
            "Recurse Subdirectories": "false",
        },
        scheduling_period="10 sec",
    )

    fetch_file = create_processor(
        client,
        pg_id,
        bundles,
        "org.apache.nifi.processors.standard.FetchFile",
        "FetchFile (Keep Source)",
        100.0,
        300.0,
        properties={
            "File to Fetch": "${absolute.path}/${filename}",
            "Completion Strategy": "None",
        },
    )

    put_hdfs = create_processor(
        client,
        pg_id,
        bundles,
        "org.apache.nifi.processors.hadoop.PutHDFS",
        "PutHDFS (/raw/clickstream)",
        100.0,
        500.0,
        properties={
            "Hadoop Configuration Resources": "/opt/nifi/hadoop-conf/core-site.xml,/opt/nifi/hadoop-conf/hdfs-site.xml",
            "Directory": "/raw/clickstream",
            "Conflict Resolution Strategy": "replace",
        },
    )

    log_success = create_processor(
        client,
        pg_id,
        bundles,
        "org.apache.nifi.processors.standard.LogAttribute",
        "LogAttribute (Success)",
        100.0,
        700.0,
        properties={
            "Log Level": "info",
            "Attributes to Log": "filename,file.size,path",
        },
    )

    log_errors = create_processor(
        client,
        pg_id,
        bundles,
        "org.apache.nifi.processors.standard.LogAttribute",
        "LogAttribute (Errors)",
        520.0,
        400.0,
        properties={
            "Log Level": "warn",
            "Attributes to Log": "filename,path",
        },
    )

    # Noi day theo dung luong thu thap + nhanh loi
    create_connection(client, pg_id, list_file["id"], fetch_file["id"], ["success"])
    create_connection(client, pg_id, fetch_file["id"], put_hdfs["id"], ["success"])
    create_connection(client, pg_id, put_hdfs["id"], log_success["id"], ["success"])

    fetch_err_rels = [
        r["name"]
        for r in fetch_file["component"].get("relationships", [])
        if r["name"] in {"failure", "not.found", "permission.denied"}
    ]
    if fetch_err_rels:
        create_connection(client, pg_id, fetch_file["id"], log_errors["id"], fetch_err_rels)

    create_connection(client, pg_id, put_hdfs["id"], log_errors["id"], ["failure"])

    # Auto-terminate cac relationship con lai
    update_auto_terminated(client, list_file, {"success"})
    update_auto_terminated(client, fetch_file, {"success", *fetch_err_rels})
    update_auto_terminated(client, put_hdfs, {"success", "failure"})
    update_auto_terminated(client, log_success, set())
    update_auto_terminated(client, log_errors, set())

    print("[setup_nifi] Da tao xong flow 5 processor + backpressure.")
    return pg_id


def export_template(client: NiFiClient, root_id: str, pg_id: str) -> None:
    """Tao template tren NiFi va tai XML ve nifi/templates/ecommerce_ingest.xml."""
    existing = client.get("/nifi-api/flow/templates")
    for tpl in existing.get("templates", []):
        if tpl["template"]["name"] == TEMPLATE_NAME:
            tid = tpl["id"]
            print(f"[setup_nifi] Xoa template cu '{TEMPLATE_NAME}' ({tid})...")
            client.delete(f"/nifi-api/templates/{tid}")

    pg_detail = client.get(f"/nifi-api/process-groups/{pg_id}")
    snippet_resp = client.post(
        "/nifi-api/snippets",
        {
            "snippet": {
                "parentGroupId": root_id,
                "processGroups": {pg_id: pg_detail["revision"]},
            }
        },
    )
    snippet_id = snippet_resp["snippet"]["id"]

    created_tpl = client.post(
        f"/nifi-api/process-groups/{root_id}/templates",
        {
            "name": TEMPLATE_NAME,
            "description": "BigLearning Phase 1: Clickstream ingest to HDFS /raw/clickstream",
            "snippetId": snippet_id,
        },
    )
    template_id = created_tpl["template"]["id"]
    xml_text = client.get(f"/nifi-api/templates/{template_id}/download", expect_json=False)

    TEMPLATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    TEMPLATE_PATH.write_text(xml_text, encoding="utf-8")
    print(f"[setup_nifi] Da export template ra: {TEMPLATE_PATH.relative_to(ROOT_DIR)}")


def print_status(client: NiFiClient, pg_id: str) -> None:
    pg = client.get(f"/nifi-api/process-groups/{pg_id}")
    snap = pg["status"]["aggregateSnapshot"]
    print(
        f"[setup_nifi] Process Group '{PROCESS_GROUP_NAME}': "
        f"Running={pg.get('runningCount', 0)}, "
        f"Stopped={pg.get('stoppedCount', 0)}, "
        f"Invalid={pg.get('invalidCount', 0)}, "
        f"Queued={snap.get('queued', '0 (0 bytes)')}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Setup & export NiFi flow (Phase 1)")
    parser.add_argument("--recreate", action="store_true", help="Xoa Process Group cu va tao lai")
    parser.add_argument("--start", action="store_true", help="Bat chay Process Group sau khi tao")
    parser.add_argument("--stop", action="store_true", help="Dung Process Group")
    parser.add_argument("--status", action="store_true", help="Chi xem trang thai Process Group")
    parser.add_argument(
        "--no-export-template",
        action="store_true",
        help="Khong export file XML ve nifi/templates/",
    )
    args = parser.parse_args()

    env = load_env(ROOT_DIR / ".env")
    port = env.get("NIFI_PORT", "8443")
    username = env.get("NIFI_USERNAME", "admin")
    password = env.get("NIFI_PASSWORD", "adminpassword123")

    client = NiFiClient(f"https://localhost:{port}", username, password)
    client.login()

    root_flow = client.get("/nifi-api/flow/process-groups/root")
    root_id = root_flow["processGroupFlow"]["id"]

    existing_pg = find_process_group(client, root_id, PROCESS_GROUP_NAME)

    if args.status:
        if not existing_pg:
            print(f"[setup_nifi] Chua tim thay Process Group '{PROCESS_GROUP_NAME}'.")
            return 1
        print_status(client, existing_pg["id"])
        return 0

    if existing_pg and args.recreate:
        stop_and_delete_pg(client, existing_pg["id"])
        existing_pg = None

    if existing_pg:
        pg_id = existing_pg["id"]
        print(f"[setup_nifi] Da co san Process Group '{PROCESS_GROUP_NAME}' ({pg_id}).")
    else:
        pg_id = build_ingest_flow(client, root_id)

    if not args.no_export_template:
        export_template(client, root_id, pg_id)

    if args.stop:
        client.put(f"/nifi-api/flow/process-groups/{pg_id}", {"id": pg_id, "state": "STOPPED"})
        print("[setup_nifi] Da dung Process Group.")
    elif args.start:
        client.put(f"/nifi-api/flow/process-groups/{pg_id}", {"id": pg_id, "state": "RUNNING"})
        print("[setup_nifi] Da bat chay Process Group! Theo doi tien do tai UI hoac `--status`.")

    print_status(client, pg_id)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as err:
        print(f"[setup_nifi] LOI: {err}", file=sys.stderr)
        sys.exit(1)
