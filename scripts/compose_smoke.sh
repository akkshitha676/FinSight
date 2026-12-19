#!/usr/bin/env bash
# Run only with a local daemon and free loopback ports. Never reuse a project.
set -euo pipefail
cd "$(dirname "$0")/.."
project="finsightaudit$(openssl rand -hex 8)"
export POSTGRES_PASSWORD="$(openssl rand -hex 32)"
export READER_PASSWORD="$(openssl rand -hex 32)"
export FINSIGHT_VIEWER_TOKEN="$(openssl rand -hex 32)"
export FINSIGHT_ANALYST_TOKEN="$(openssl rand -hex 32)"
export FINSIGHT_ADMINISTRATOR_TOKEN="$(openssl rand -hex 32)"
dc() { docker compose --env-file /dev/null -p "$project" "$@"; }
dc config -q
trap 'dc down --volumes --rmi local' EXIT
dc up --build -d --wait --wait-timeout 300
dc ps
python3 - <<'PY'
import json
import os
import urllib.request as http
from urllib.error import HTTPError

opener = http.build_opener(http.ProxyHandler({}))
def api(path, role="ANALYST"):
    token = os.environ[f"FINSIGHT_{role}_TOKEN"]
    req = http.Request("http://127.0.0.1:8765/" + path, headers={"Authorization":"Bearer "+token})
    with opener.open(req, timeout=15) as response:
        return json.load(response)

assert api("me")["source"] == "postgres"
assert len(api("dates")["dates"]) == 7
day = "?day=2026-12-18"
assert api("summary"+day)["transactions"] == 10000
assert api("reports"+day)["totals"]["exceptions"] == 50
assert api("anomalies"+day)["items"]
assert api("benchmarks/models")["experiments"]
try:
    api("transactions"+day, "VIEWER")
except HTTPError as error:
    assert error.code == 403
else:
    raise AssertionError("Viewer received transaction details")
with opener.open("http://127.0.0.1:8501/_stcore/health", timeout=10) as response:
    assert response.status == 200
print("Compose database, API, controls, authorization and dashboard health verified")
PY
