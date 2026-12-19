"""Run after preparing the demo. Uses private short-lived keys and loopback only."""
import secrets
import time
from contextlib import contextmanager
from pathlib import Path

import requests
from playwright.sync_api import sync_playwright
from finsight.web.demo import ROOT, ROLES, END, services


def exercise(page, keys, session):
    output = Path("docs/screenshots")
    output.mkdir(exist_ok=True,parents=True)
    page.set_default_timeout(8000)
    page.goto("http://127.0.0.1:18501")
    def click(name):
        page.get_by_role("button").filter(has_text=name).first.click()

    def check(value):
        page.get_by_text(value,exact=True).first.wait_for()
        page.wait_for_timeout(380)
        assert not page.locator('[data-testid="stException"]').count()
        print("Verified",value,flush=True)

    def login(role):
        page.get_by_label("Session token",exact=True).fill(keys[role])
        click("Sign in")
        check("Payment flows")

    def snap(name):
        page.screenshot(path=output/(name+".png"))

    def choose(label,value):
        page.get_by_role("combobox",name=label).click()
        page.get_by_role("option",name=value,exact=True).click()

    login("administrator")
    page.locator(".js-plotly-plot").nth(1).wait_for()
    page.wait_for_timeout(650)
    assert page.locator(".js-plotly-plot").first.evaluate("e=>e.data.length")==2
    snap("overview")
    choose("Business date","17 Dec 2026")
    page.wait_for_function("document.querySelector('.js-plotly-plot')?.data?.[0].x.length===6")
    choose("Business date","18 Dec 2026")
    page.wait_for_function("document.querySelector('.js-plotly-plot')?.data?.[0].x.length===7")
    click("Transactions")
    check("Payment status")
    click("Next")
    check("Rows 11–20")
    choose("Payment status","DECLINED")
    check("Declined")
    first = page.locator("tbody td").first.inner_text()
    search = page.get_by_label("Transaction ID",exact=True)
    search.fill(first)
    search.press("Enter")
    page.wait_for_timeout(900)
    check(first)
    assert all(first in v for v in page.locator("tbody td:first-child").all_inner_texts())
    page.get_by_text("Rolling account totals",exact=True).click()
    check("Trailing seven days")
    click("Reconciliation")
    check("Exception type")
    choose("Exception type","AMOUNT_MISMATCH")
    check("AMOUNT_MISMATCH")
    assert page.locator("tbody tr").count()==10
    snap("reconciliation")
    click("Data Quality")
    check("Quarantine volume")
    click("Anomaly Detection")
    check("Daily review queue")
    check("Flagged only")
    page.locator(".js-plotly-plot").first.wait_for()
    page.wait_for_timeout(600)
    snap("anomalies")
    click("Pipeline Monitoring")
    check("Airflow task durations")
    click("Financial Reports")
    check("Explanation evidence")
    for fmt in ["csv","json"]:
        with page.expect_download() as event:
            click("Download "+fmt.upper())
        data = event.value.path().read_bytes()
        assert data==session.get(f"http://127.0.0.1:18765/reports/download?day={END}&format={fmt}").content
        print(fmt,len(data))
    snap("reports")
    click("Benchmarks")
    check("Local ETL duration")
    click("Governance")
    check("Recent API activity")
    click("Sign out")
    login("viewer")
    click("Transactions")
    check("An analyst token is required for transaction and account details.")
    phone = page.context.browser.new_page(viewport={"width":390,"height":844})
    phone.goto("http://127.0.0.1:18501")
    phone.get_by_label("Session token",exact=True).fill(keys["viewer"])
    phone.get_by_role("button",name="Sign in").click()
    phone.locator(".js-plotly-plot").nth(1).wait_for(timeout=15000)
    phone.wait_for_timeout(1000)
    assert phone.locator(".tile").count()==4
    assert phone.evaluate("""Array.from(document.querySelectorAll('.tile,.js-plotly-plot'))
        .every(el=>el.getBoundingClientRect().width>100 && el.getBoundingClientRect().right<=391)""")
    print("Verified narrow viewport cards and charts")
    phone.close()


def main():
    keys = {r:secrets.token_urlsafe(32) for r in ROLES}
    with contextmanager(services)(keys, ROOT,18765,18501) as (api,ui), requests.Session() as s:
        s.trust_env=False
        base="http://127.0.0.1:18765"
        assert s.get(base+"/dates").status_code==401
        for role in ROLES:
            s.headers["Authorization"]="Bearer "+keys[role]
            assert s.get(base+"/audit").status_code==(200 if role=="administrator" else 403)
            assert s.get(base+f"/transactions?day={END}").status_code==(403 if role=="viewer" else 200)
        assert s.get(base+"/summary?day=invalid").status_code==422
        assert s.get(base+f"/summary?day={END}").json()["transactions"]==10000
        for _ in range(60):
            assert ui.poll() is None and api.poll() is None
            try:
                if s.get("http://127.0.0.1:18501/_stcore/health",headers={"Authorization":None}).ok:
                    break
            except requests.ConnectionError:
                time.sleep(.25)
        with sync_playwright() as pw:
            browser=pw.chromium.launch(channel="msedge",headless=True)
            print("Edge",browser.version)
            page=browser.new_page(viewport={"width":1440,"height":960})
            try:
                exercise(page,keys,s)
            finally:
                browser.close()


if __name__=="__main__":
    main()
