"""Generate the isolated operations demo. No remote warehouse or API key is used."""
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

from finsight.financial_report import publish
from finsight.workflow import STAGES, execute

ROOT = Path("data/operations").resolve()
END = date(2026, 12, 18)
ROLES = ("viewer", "analyst", "administrator")


def prepare_demo(root=ROOT):
    config = dict(count=10000, engine="pandas", anomalies=True,
                  max_reject_rate=0.01, min_settlement_ratio=0.95)
    for offset in reversed(range(7)):
        day = (END - timedelta(days=offset)).isoformat()
        print("Checking synthetic data", day, flush=True)
        for stage in STAGES:
            if stage == "anomaly_detection":
                break
            execute(stage, root, day, config)
        if offset == 0:
            folder = root / "experiments" / day / "seed-42"
            if not all((folder / name).exists() for name in ("scores.parquet", "metrics.json")):
                from finsight.anomaly import experiment
                experiment(root, day, existing=True)
        packet = publish(root, day, include_scores=offset == 0)
        if json.loads((packet / "report.json").read_text())["controls"] != "PASSED":
            raise ValueError("Invalid demo packet")


def services(keys, root, api_port=8765, ui_port=8501):
    for port in (api_port, ui_port):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1",port))
    local = build_opener(ProxyHandler({}))
    base = f"http://127.0.0.1:{api_port}"
    api_env = dict(os.environ, FINSIGHT_WEB_ROOT=str(root), FINSIGHT_WEB_BACKEND="sqlite",
                   **{f"FINSIGHT_{role.upper()}_TOKEN": key for role, key in keys.items()})
    api = subprocess.Popen([sys.executable, "-m", "uvicorn", "finsight.web.api:app",
                            "--host", "127.0.0.1", "--port", str(api_port), "--no-access-log"], env=api_env)
    ui = None
    try:
        for _ in range(100):
            if api.poll() is not None:
                raise RuntimeError("API failed to start. Check the port.")
            try:
                with local.open(base + "/health", timeout=1) as response:
                    if response.status == 200:
                        break
            except OSError:
                time.sleep(.2)
        else:
            raise RuntimeError("API readiness timed out")
        ui_env = {k: v for k, v in os.environ.items() if not k.startswith("FINSIGHT_")}
        ui_env.update(FINSIGHT_API_URL=base)
        ui = subprocess.Popen([sys.executable, "-m", "streamlit", "run", "dashboard/app.py",
                               "--server.address=127.0.0.1", f"--server.port={ui_port}",
                               "--server.headless=true", "--browser.gatherUsageStats=false",
                               "--server.fileWatcherType=none"], env=ui_env)
        yield api, ui
    finally:
        for child in (ui, api):
            if child and child.poll() is None:
                child.terminate()
                child.wait(timeout=10)


def main():
    from contextlib import contextmanager
    prepare_demo()
    if "--prepare-only" in sys.argv:
        return
    keys = {role: secrets.token_urlsafe(32) for role in ROLES}
    with contextmanager(services)(keys, ROOT) as (api, ui):
        print("Dashboard http://127.0.0.1:8501    API http://127.0.0.1:8765/docs")
        print("Private session tokens. Use one to sign in. Stop both servers with Ctrl+C.")
        for role, key in keys.items():
            print(role, key, flush=True)
        try:
            while api.poll() is None and ui.poll() is None:
                time.sleep(1)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
