"""Provision the local Metabase demo. Run from the repository root with Python 3."""
import hashlib
import json
import secrets
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from reports import REPORTS

BASE = "http://127.0.0.1:3000"
EMAIL = "admin@ecommerce.local"
PASSWORD_FILE = Path(__file__).with_name(".admin-password")
HEADERS = {"Content-Type": "application/json"}


def api(path, body=None, method=None):
    data = None if body is None else json.dumps(body).encode()
    request = Request(BASE + "/api/" + path, data, HEADERS, method=method)
    try:
        with urlopen(request, timeout=60) as response:
            return json.loads(response.read() or b"null")
    except HTTPError as error:
        if path == "health" and error.code == 503:
            return {"status": "starting"}
        message = error.read().decode(errors="replace")
        try:
            details = json.loads(message)
            message = details.get("message") or details.get("errors") or error.reason
        except (ValueError, AttributeError):
            message = error.reason
        raise SystemExit(f"{path} failed ({error.code}): {message}") from None


def login():
    for attempt in range(90):
        try:
            if api("health")["status"] == "ok":
                break
        except (URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(2)
    else:
        raise SystemExit("Check docker compose logs metabase")
    properties = api("session/properties")
    token = None if properties.get("has-user-setup") else properties.get("setup-token")
    if token and not PASSWORD_FILE.exists():
        with PASSWORD_FILE.open("x") as password:
            password.write(secrets.token_urlsafe(24) + "9aA!")
    if not PASSWORD_FILE.exists():
        raise SystemExit("Metabase was already initialized. Restore dashboards/.admin-password for the demo admin.")
    password = PASSWORD_FILE.read_text().strip()
    if token:
        api("setup", {"token": token, "user": {"first_name": "Store", "last_name": "Analytics",
            "email": EMAIL, "password": password},
            "prefs": {"site_name": "Commerce Analytics", "allow_tracking": False}})
    HEADERS["X-Metabase-Session"] = api("session", {"username": EMAIL, "password": password})["id"]


def connect():
    name = "Commerce warehouse"
    for db in api("database")["data"]:
        if db["name"] == name:
            return db["id"]
    # Only the reporting schemas are exposed. dbt can replace its tables on every build.
    secret = secrets.token_hex(24)
    role = "bi_" + hashlib.sha256(secret.encode()).hexdigest()[:12]
    sql = f"""
        BEGIN;
        CREATE ROLE {role} LOGIN PASSWORD '{secret}';
        GRANT USAGE ON SCHEMA marts, live TO {role};
        GRANT SELECT ON ALL TABLES IN SCHEMA marts TO {role};
        ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO {role};
        GRANT SELECT ON live.event_counts_per_minute TO {role};
        COMMIT;
    """
    subprocess.run(["docker", "compose", "exec", "-T", "warehouse-postgres", "psql",
                    "-X", "-v", "ON_ERROR_STOP=1", "-U", "warehouse_user", "-d", "ecommerce_warehouse"],
                   input=sql, text=True, check=True)
    return api("database", {"engine": "postgres", "name": name, "details": {
        "host": "warehouse-postgres", "port": 5432, "dbname": "ecommerce_warehouse",
        "user": role, "password": secret, "ssl": False, "tunnel-enabled": False,
        "schema-filters-type": "inclusion", "schema-filters-patterns": "marts,live"
    }})["id"]


def publish(database):
    existing = {d["name"]: d for d in api("dashboard")}
    for name, (description, rows) in REPORTS.items():
        dashboard = existing.get(name) or api("dashboard", {"name": name, "description": description})
        path = f"dashboard/{dashboard['id']}"
        saved = api(path)["dashcards"]
        if not saved:
            layout = []
            top = 0
            for row, height in zip(rows, (3, 6, 8)):
                width = 24 // len(row)
                for index, (title, sql, display, settings) in enumerate(row):
                    card = api("card", {"name": title, "display": display,
                        "visualization_settings": settings, "dataset_query": {
                            "database": database, "type": "native", "native": {"query": sql}}})
                    layout.append({"id": -1-len(layout), "card_id": card["id"], "row": top,
                                   "col": index*width, "size_x": width, "size_y": height,
                                   "parameter_mappings": [], "visualization_settings": {}})
                top += height
            api(path, {"dashcards": layout}, "PUT")
            saved = api(path)["dashcards"]
        if len(saved) != sum(map(len, rows)):
            raise SystemExit(f"Check the existing layout of {name} before making changes.")
        for panel in saved:
            result = api(f"card/{panel['card_id']}/query", {})
            if result["status"] != "completed":
                raise SystemExit(result.get("error", "Query failed"))
            print(panel["card"]["name"], result["row_count"], "rows")
        print(name, BASE + "/" + path + ("#refresh=30" if name.startswith("Click") else ""))


if __name__ == "__main__":
    login()
    try:
        publish(connect())
    finally:
        api("session", method="DELETE")
