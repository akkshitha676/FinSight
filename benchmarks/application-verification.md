# Local operations verification · December 19, 2026

Windows, Python 3.13.15, SQLite, FastAPI/Uvicorn and Streamlit. The daily demo ran locally with offline explanations. Repeating preparation left seven JSON report packets across seven dates. On December 18 the warehouse contained 10,000 transactions and 10,000 settlement postings. Approved amounts totaled 2,304,557,073 paise. Posted amounts totaled 2,307,904,452 paise. The 50 exceptions had a signed variance of 3,347,379 paise and an absolute variance of 8,439,587 paise.

| Check | Observed |
| --- | --- |
| Existing Windows regression suite | 49 collected, 41 passed, eight skips across three Airflow, three PostgreSQL and two Spark tests |
| Separate web suite | 10 passed, including two mocked remote query checks |
| Loopback HTTP | Missing authentication returned 401. Viewer detail and non-admin audit requests returned 403. Authorized reads returned 200. Invalid date returned 422. |
| Edge 159.0.4402.55 via Playwright | All nine pages opened. Changed business date and checked two Plotly series and the change from seven to six points. Paginated payments, filtered declined records, searched an ID, opened rolling accounts and filtered amount mismatches. |
| Downloads | CSV 1,280 bytes and JSON 3,566 bytes each matched their API response byte for byte. |
| Role switch | Signed out as administrator, signed in as viewer and confirmed restricted detail messaging. |

The browser runner used headless Edge at 1440 by 960 with temporary services on loopback. [Screenshots](../docs/screenshots/) were captured directly from the running app. File sizes may vary with regenerated reports. Starlette emitted a TestClient deprecation warning about httpx. No live PostgreSQL, BigQuery, Gemini, WSL, scheduled Airflow or production deployment verification was performed during the initial application checks.

## Subsequent engineering audit

The Windows core run again passed 41 checks with eight skips. The web suite grew to 11 passing tests after adding rejection of a modified companion CSV for both export formats. Edge repeated the desktop workflow and verified that all four cards and both overview charts fit inside a 390 by 844 viewport. This viewport check used browser emulation. The separate audit also exercised local PostgreSQL and WSL engines as described in the [technical report](../docs/TECHNICAL_REPORT.md).
