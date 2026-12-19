"""Shared rendering. Every financial value comes from the HTTP service."""
import os
from html import escape

import requests
import streamlit as st

API = os.getenv("FINSIGHT_API_URL", "http://127.0.0.1:8765")
TEAL, BLUE, NAVY, GOLD = "#09978c", "#5486ca", "#183d62", "#e1a045"
BRAND = """<div class="brand"><span style="color:#0d3046;background:#2dd4bf;padding:0 7px;border-radius:8px">▥</span>FinSight</div>"""


class ApiError(Exception):
    def __init__(self, code):
        self.code = code


def get(path, raw=False, **params):
    try:
        with requests.Session() as client:
            client.trust_env = False
            response = client.get(API + path, params=params, timeout=(2, 24), allow_redirects=False,
                                  headers={"Authorization": "Bearer " + st.session_state.token})
            if response.status_code != 200:
                raise ApiError(response.status_code)
            return response.content if raw else response.json()
    except (requests.RequestException, ValueError):
        raise ApiError(503) from None


def money(value):
    value = int(value)
    whole, cents = divmod(abs(value), 100)
    return ("−" if value < 0 else "") + f"₹{whole:,}.{cents:02}"


def title(name, subtitle=""):
    st.html(f'<div class="title">{escape(name)}</div><div class="sub">{escape(subtitle)}</div>')


def box(name):
    return st.container(border=True, key="box_" + name)


def tiles(*items):
    icons = ["≡", "↗", "✓", "!"]
    for i, (col, (label, value, note)) in enumerate(zip(st.columns(len(items)), items)):
        color = ("blue", "", "", "gold")[i]
        col.html(f"""<div class="tile"><div class="label">{escape(label)}
        <span class="glyph {color}">{icons[i]}</span></div><div class="value">{escape(str(value))}</div>
        <div class="note">{escape(note)}</div></div>""")


def chart(fig, height=255, key=None):
    fig.update_layout(template="plotly_white", paper_bgcolor="white", plot_bgcolor="white",
                      height=height, margin=dict(t=15,b=15,l=10,r=18),
                      font=dict(family="Arial, sans-serif", size=12, color="#536d86"),
                      legend=dict(orientation="h", y=1.17), hoverlabel=dict(bgcolor=NAVY,font_color="white"))
    fig.update_xaxes(showgrid=False, automargin=True)
    fig.update_yaxes(gridcolor="#eaf0f5", zeroline=False, automargin=True)
    st.plotly_chart(fig, theme=None, width="stretch", key=key,
                    config={"displayModeBar":False, "scrollZoom":False})


def table(rows, cols):
    if not rows:
        st.info("No matching records. Try another date or broaden your filters.")
        return
    def cell(key, val):
        if val is None:
            return "—"
        if key.endswith("_paise"):
            return money(val)
        if isinstance(val, bool):
            return "Yes" if val else "No"
        if isinstance(val, int):
            return f"{val:,}"
        if isinstance(val, float):
            return f"{val:.4f}"
        txt = escape(str(val))
        if key in ("status", "state", "controls"):
            color = "" if txt in ("APPROVED","success","PASSED","200") else "warn"
            return f'<span class="badge {color}">{txt.replace("_"," ").title()}</span>'
        return txt
    head = "".join(f"<th>{escape(c)}</th>" for c in cols.values())
    body = "".join("<tr>"+"".join(f"<td>{cell(k,row.get(k))}</td>" for k in cols)+"</tr>" for row in rows)
    st.html(f'<div class="fintable"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')


def paged(path, cols, **params):
    key = "page_" + path
    signature = str(params)
    if st.session_state.get(key+"_filter") != signature:
        st.session_state[key+"_filter"] = signature
        st.session_state[key] = 0
    start = st.session_state.get(key, 0)
    size = 10
    data = get(path, limit=size, offset=start, **params)
    table(data["items"], cols)
    if data["items"] or start:
        a, b, c = st.columns([5,1,1])
        a.caption(f"Rows {start+1}–{start+len(data['items'])}")
        def change(delta):
            st.session_state[key] = start + delta
        b.button("Previous", key=key+"prev", disabled=start==0, on_click=change, args=(-size,))
        c.button("Next", key=key+"next", disabled=not data["has_more"], on_click=change, args=(size,))
