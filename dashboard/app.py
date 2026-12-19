"""FinSight operations console. No direct warehouse or model access."""
from datetime import date
from pathlib import Path

import plotly.graph_objects as go
import streamlit as st
from components import BRAND, TEAL, BLUE, GOLD, ApiError, box, chart, get, money, paged, table, tiles, title

st.set_page_config(page_title="FinSight | Operations", layout="wide", initial_sidebar_state="auto")
st.html("<style>" + Path(__file__).with_name("style.css").read_text(encoding="utf8") + "</style>")


def breaks(day):
    return [r for r in get("/reconciliation", day=day) if r["outcome"] not in ("MATCHED", "NOT_APPLICABLE")]


def overview(day, role):
    s = get("/summary", day=day)
    rows = breaks(day)
    tiles(("Transactions", f"{s['transactions']:,}", f"{s['approvals']/max(s['transactions'],1):.2%} approved"),
          ("Approved value", money(s["approved_paise"]), f"{s['approvals']:,} payments"),
          ("Settled value", money(s["posted_paise"]), f"{s['settlements']:,} postings"),
          ("Exceptions", sum(r["records"] for r in rows), money(s["net_paise"]) + " net variance"))
    left, right = st.columns([1.5,1])
    with left, box("volume"):
        title("Payment flows", "Approved and settled amounts · trailing seven days")
        trend = get("/trend", day=day)
        fig = go.Figure()
        for k, name, color in [("approved_paise","Approved",BLUE), ("posted_paise","Settled",TEAL)]:
            fig.add_scatter(x=[r["business_date"] for r in trend], y=[r[k]/100 for r in trend],
                            name=name, line=dict(color=color,width=3),mode="lines+markers",
                            marker_size=8,hovertemplate="%{x|%d %b} · ₹%{y:,.2f}")
        fig.update_yaxes(tickprefix="₹", tickformat=".3s")
        fig.update_xaxes(type="date", tickformat="%d %b", dtick=86400000)
        chart(fig)
    with right, box("leaders"):
        title("Leading merchants", "Top six by approved value")
        top = get("/merchants", day=day,limit=6)["items"][::-1]
        fig = go.Figure(go.Bar(y=[r["merchant_id"] for r in top], x=[r["volume_paise"]/100 for r in top],
                               orientation="h",marker_color=[BLUE]*5+[TEAL],width=.52,
                               texttemplate="₹%{x:,.0f}",textposition="outside",cliponaxis=False))
        fig.update_xaxes(visible=False,range=[0,max([r["volume_paise"] for r in top] or [1])*.014])
        chart(fig)
    with box("exceptions"):
        title("Settlement exceptions", "Posted less expected · absolute differences before netting")
        table([dict(r, outcome=r["outcome"].replace("_"," ").title()) for r in rows],
              dict(outcome="Exception type", records="Records",net_paise="Net variance",absolute_paise="Absolute variance"))


def transactions(day, role):
    if role=="viewer":
        st.info("An analyst token is required for transaction and account details.")
        return
    if st.radio("Explore", ["Payments","Rolling account totals"],horizontal=True)=="Payments":
        a,b,c,d = st.columns(4)
        q = a.text_input("Transaction ID",max_chars=64)
        status = b.selectbox("Payment status", ["All","APPROVED","DECLINED"])
        merchant = c.text_input("Merchant ID",max_chars=64)
        minimum = d.number_input("Minimum amount (₹)",0,1000000000)
        paged("/transactions",dict(transaction_id="Transaction",account_id="Masked account",
              merchant_id="Merchant",status="Status",amount_paise="Amount"),day=day,q=q.strip(),
              status=None if status=="All" else status,merchant=merchant.strip(),min_paise=minimum*100)
    else:
        paged("/accounts/rolling",dict(account_id="Masked account",daily_paise="Daily approved",
              seven_day_paise="Trailing seven days"),day=day)


def reconciliation(day, role):
    rows = breaks(day)
    tiles(("Exceptions",sum(r["records"] for r in rows),"All categories"),
          ("Net variance",money(sum(r["net_paise"] for r in rows)),"Posted less expected"),
          ("Absolute variance",money(sum(r["absolute_paise"] for r in rows)),"Before netting"))
    if role=="viewer":
        table(rows,dict(outcome="Category",records="Count"))
        return
    choice = st.selectbox("Exception type",["All"]+[r["outcome"] for r in rows])
    paged("/exceptions",dict(transaction_id="Transaction",outcome="Category",postings="Postings",
          expected_paise="Expected",posted_paise="Posted",variance_paise="Variance"),
          day=day,outcome=None if choice=="All" else choice)


def quality(day, role):
    rows = get("/quality",day=day)
    with box("quality"):
        title("Quarantine volume","Rows excluded from curated datasets")
        chart(go.Figure(go.Bar(x=[r["dataset"] for r in rows],y=[r["rejected"] for r in rows],
                               marker_color=GOLD,width=.4)),220)
        for r in rows:
            r["rate"] = f'{r["rejected"]/max(1,r["accepted"]+r["rejected"]):.3%}'
        table(rows,dict(dataset="Dataset",accepted="Accepted",rejected="Rejected",rate="Rejection rate"))


def anomalies(day, role):
    runs = get("/benchmarks/models")["experiments"]
    i = st.selectbox("Held-out synthetic experiment", range(len(runs)),format_func=lambda i:f"Seed {runs[i]['seed']}")
    methods = runs[i]["methods"]
    names = {"rules":"Statistical baseline","isolation_forest":"Isolation Forest"}
    a,b = st.columns([1.35,1])
    with a, box("metrics"):
        title("Model comparison","Historical evaluation · synthetic scenarios only")
        fig = go.Figure()
        for key,color in zip(names,[TEAL,BLUE]):
            fig.add_bar(x=["Precision","Recall","F1","PR-AUC"], name=names[key],marker_color=color,
                        y=[methods[key][m] for m in ["precision","recall","f1","pr_auc"]],texttemplate="%{y:.3f}")
        chart(fig,290)
    with b, box("matrix"):
        title("Confusion matrices","Rows show actual classes. Columns show predictions.")
        for key,name in names.items():
            matrix = methods[key]["confusion_matrix"]
            table([dict(label=l,normal=x,flagged=y) for l,(x,y) in zip(["Normal","Anomaly"],matrix)],
                  dict(label=name,normal="Normal",flagged="Flagged"))
    if role!="viewer":
        title("Daily review queue","Synthetic review signals only. Scores require a held-out batch for the selected date.")
        a,b = st.columns(2)
        method = a.selectbox("Filter flags by",list(names),format_func=names.get)
        flagged = b.checkbox("Flagged only",True)
        paged("/anomalies",dict(transaction_id="Transaction",rules_score="Baseline",rules_flag="Flag",
              isolation_forest_score="Forest",isolation_forest_flag="Flag"),day=day,method=method,flagged=flagged)


def pipeline(day, role):
    title("Warehouse batch history","All dates · newest first")
    paged("/batches",dict(business_date="Business date",batch_id="Batch fingerprint"),)
    runs = get("/benchmarks/airflow")["runs"]
    title("Airflow task durations","Recorded DAG tests in seconds · separate from scheduled execution")
    run = runs[st.selectbox("Test case",range(len(runs)),format_func=lambda i:runs[i]["case"])]
    tasks = list(run["tasks"].values())
    st.caption(run["data_interval_start"]+" · "+run["state"])
    chart(go.Figure(go.Bar(x=[t["task_id"] for t in tasks],y=[t["seconds"] for t in tasks],
                           marker_color=[TEAL if t["state"]=="success" else GOLD for t in tasks])))
    table(tasks,dict(task_id="Task",state="State",seconds="Seconds"))


def reports(day, role):
    p = get("/reports",day=day)
    t = p["totals"]
    tiles(("Controls",p["controls"],"Report v"+str(p["report_version"])),
          ("Human review",p["human_review"],"Manual decision required"),
          ("Posted",money(t["posted_paise"]),"INR"),("Exceptions",t["exceptions"],"Settlement review"))
    st.caption(p["notice"])
    with box("evidence"):
        title("Explanation evidence",p["explanation"]["provider"]+" · verified aggregates")
        table(p["explanation"]["statements"],dict(text="Statement",evidence="Source metric"))
    st.write("**Control flags**",", ".join(k.replace("_"," ") for k,v in p["flags"].items() if v) or "None")
    st.caption(f'{p["source"]} · {p["engine"]} · {p["created_utc"]}')
    st.code("Batch  "+p["batch_id"]+"\nRules  "+p["rules_sha256"])
    for col,fmt in zip(st.columns(2),["csv","json"]):
        col.download_button("Download "+fmt.upper(), get("/reports/download",raw=True,day=day,format=fmt),
                            f"finsight-{day}.{fmt}",mime="text/csv" if fmt=="csv" else "application/json",
                            on_click="ignore",type="primary")
    with st.expander("Report rules and audit metadata"):
        st.json(p)


def benchmarks(day, role):
    spark = get("/benchmarks/spark")
    runs = spark["runs"]
    with box("spark"):
        title("Local ETL duration","WSL2 · PySpark local[2] · elapsed seconds")
        fig = go.Figure()
        for k,c in [("pandas",TEAL),("pyspark",BLUE)]:
            fig.add_bar(x=[f'{r["transactions"]:,}' for r in runs],y=[r[k]["total_s"] for r in runs],
                        name=k,marker_color=c,texttemplate="%{y:.4f}")
        fig.update_xaxes(type="category")
        chart(fig)
        st.caption(spark["methodology"])
    pg = get("/benchmarks/postgres")
    title("PostgreSQL "+pg["postgres"],"Measured local warehouse loads")
    table(pg["runs"],dict(transactions="Transactions",ingestion_seconds="Load (s)",replay_seconds="Replay (s)"))
    with st.expander("BigQuery Sandbox verification"):
        st.json(get("/benchmarks/sandbox"))


def governance(day, role):
    title("Access policy","Read-only local demonstration · privileges are cumulative")
    table([dict(role=k,scope=v) for k,v in [
        ("Viewer","Aggregates, batch history and benchmark results"),
        ("Analyst","Masked details, scores and report exports"),
        ("Administrator","Recent API audit events")]],dict(role="Role",scope="Additional access"))
    st.info("Account aliases rotate with the API process. Access is shared by role. This local demonstration has no production security certification.")
    if role=="administrator":
        title("Recent API activity","UTC · latest 500 events")
        paged("/audit",dict(at="Time",role="Role",method="Method",endpoint="Endpoint",status="HTTP",request_id="Request ID"))


GROUPS = {"Operations":[("Overview","grid_view",overview),("Transactions","receipt_long",transactions),
                        ("Reconciliation","compare_arrows",reconciliation),("Data Quality","verified",quality)],
          "Analysis":[("Anomaly Detection","radar",anomalies),("Pipeline Monitoring","account_tree",pipeline),
                      ("Financial Reports","description",reports)],
          "Workspace":[("Benchmarks","speed",benchmarks),("Governance","shield",governance)]}


def main():
    state = st.session_state
    if not state.get("token"):
        with st.columns([1,1.4,1])[1], st.form("login",clear_on_submit=True):
            st.html('<div style="background:#102942;border-radius:12px;padding:18px 10px 4px">'+BRAND+'</div>')
            title("Financial operations","Paste a temporary role token from the local demo terminal.")
            token = st.text_input("Session token",type="password")
            if st.form_submit_button("Sign in", type="primary",width="stretch"):
                state.token = token.strip()
                st.rerun()
        if state.pop("invalid",False):
            st.error("Invalid session. Use a token from the current demo terminal.")
        return
    me = get("/me")
    role = me["role"]
    if "day" in state:
        state.day = state.day
    page = state.setdefault("page","Overview")
    with st.sidebar:
        st.html(BRAND)
        for group,tabs in GROUPS.items():
            st.html(f'<div class="navgroup">{group}</div>')
            for name,icon,func in tabs:
                active = name==page
                if active:
                    render = func
                st.button(name,icon=f":material/{icon}:",type="primary" if active else "secondary",
                          width="stretch",on_click=state.update,args=({"page":name},))
        st.html(f'<div class="sidefoot"><span class="dot"></span>{me["source"].upper()} connected<br>{role.title()} · Read only</div>')
        st.button("Sign out",icon=":material/logout:",on_click=state.clear)
    a,b = st.columns([4,1])
    a.html(f'<div class="eyebrow">Financial operations &nbsp; / &nbsp; Synthetic data</div><div class="heading">{page}</div>')
    day = None
    if render not in (benchmarks,governance,pipeline):
        dates = get("/dates")["dates"]
        if not dates:
            st.info("No batches found. Run the local demo to prepare the warehouse.")
            return
        day = b.selectbox("Business date",dates,key="day",format_func=lambda d:date.fromisoformat(d).strftime("%d %b %Y"))
    render(day,role)


try:
    main()
except ApiError as exc:
    if exc.code==401:
        st.session_state.clear()
        st.session_state.invalid=True
        st.rerun()
    st.warning({403:"An analyst or administrator token is required for this view.",
                404:"No verified data for this date. Select another business date.",
                422:"Check the ID and filter values, then try again."}.get(exc.code,
                "Cannot read the API. Check the local demo terminal, warehouse files and API port."))
    st.button("Retry")
    st.button("Reset session",on_click=st.session_state.clear)
