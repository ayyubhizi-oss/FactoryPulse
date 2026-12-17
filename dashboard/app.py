"""FactoryPulse manufacturing analytics."""

import os

import pandas as pd
import plotly.express as px
import streamlit as st
from data import demo, downtime, frame, load, metrics

st.set_page_config(page_title="FactoryPulse | Operations", page_icon="🏭", layout="wide")
st.markdown(
    """<style>
[data-testid=stSidebar]{background:#10263c}
[data-testid=stSidebar] p,[data-testid=stSidebar] h2{color:#eef8ff}
[data-testid=stSidebar] button p{color:white}
[data-testid=stMetric]{background:white;border:1px solid #dfe7ef;border-radius:12px;padding:14px}
[data-testid=stMetricValue]{color:#006d71}
.block-container{padding-top:3rem}
</style>""",
    unsafe_allow_html=True,
)
pages = [
    "Executive overview",
    "Production analytics",
    "Machine performance",
    "Quality control",
    "Order tracking",
    "Data quality",
    "Pipeline monitoring",
]
with st.sidebar:
    st.image("docs/factorypulse.svg", width=210)
    st.caption("MANUFACTURING  /  OPERATIONS")
    page = st.radio("Workspace", pages)
    mode = st.radio("Data", ["Offline demo", "Databricks snapshot"])
    st.button("Refresh data", type="primary")
st.caption("FACTORYPULSE   /   " + mode.upper())
st.title(page)
try:
    data = (
        demo()
        if mode == "Offline demo"
        else load(os.getenv("FACTORYPULSE_SNAPSHOT", "snapshots/current.json"))
    )
    df = frame(data)
except (ValueError, TypeError, KeyError, OSError, AttributeError, OverflowError):
    st.error(
        "Snapshot missing or invalid. Export a complete snapshot to snapshots/current.json and refresh."
    )
    st.stop()
st.caption(str(data["exported_at"]) + "  ·  UTC")
colors = ["#07847e", "#3369c2", "#e58b39", "#c34050"]


def chart(series, title, line=False):
    if series.empty:
        st.info("No matching records for " + title)
        return
    fig = (px.line if line else px.bar)(
        series.reset_index(name="value"),
        x=series.index.name,
        y="value",
        color_discrete_sequence=["#bb433f"] if "fail" in title.lower() else colors,
        labels={"value": title},
    )
    fig.update_layout(
        title=title,
        height=320,
        margin=dict(l=58, r=24, t=54, b=60),
        plot_bgcolor="white",
        paper_bgcolor="white",
        font_color="#19364e",
    )
    fig.update_yaxes(title=None, rangemode="tozero", gridcolor="#edf2f7", automargin=True)
    fig.update_xaxes(title=None, automargin=True)
    if series.index.name in ("machine_id", "shift_id"):
        fig.update_xaxes(
            type="category",
            tickprefix="Machine " if series.index.name == "machine_id" else "Shift ",
        )
    if line:
        fig.update_traces(mode="lines+markers", fill="tozeroy")
    st.plotly_chart(fig, width="stretch", theme=None)


def table(out, label):
    st.subheader(label)
    if out.empty:
        st.info("No records available in this dataset.")
        return
    st.dataframe(out, hide_index=True, width="stretch")
    out = out.copy()
    for col in out.select_dtypes(include=["object", "string"]):
        out[col] = out[col].map(
            lambda v: (
                "'" + v if isinstance(v, str) and v.lstrip().startswith(("=", "+", "-", "@")) else v
            )
        )
    st.download_button(
        "Download CSV",
        out.to_csv(index=False).encode(),
        label.replace(" ", "_") + ".csv",
        "text/csv",
        key=label,
    )


if page == pages[6]:
    runs = pd.DataFrame(data.get("runs", []))
    if not runs.empty:
        runs["rows_per_second"] = runs.rows / runs.seconds.replace(0, float("nan"))
        chart(runs.groupby("stage").seconds.mean(), "Mean duration (seconds)")
        failed = runs[runs.status == "failed"]
        if len(failed):
            st.warning(f"{len(failed)} failed stage attempts")
        else:
            st.success("All recorded stages succeeded")
    table(runs, "Execution history")
    st.stop()
if page == pages[5]:
    rejects = pd.DataFrame(data.get("rejects", []))
    for col, name, val in zip(
        st.columns(3),
        ["Silver events", "Rejected rows", "Duplicates"],
        [len(df), len(rejects), data.get("duplicates")],
    ):
        col.metric(name, val if val is not None else "N/A")
    if len(rejects):
        st.warning("Review quarantined input before refreshing Gold.")
        chart(rejects.groupby("error").size(), "Rejections by reason")
    table(rejects, "Rejection reasons")
    st.stop()
if df.empty:
    st.info("No events available.")
    st.stop()
dates = st.date_input(
    "Event dates", (df.day.min(), df.day.max()), min_value=df.day.min(), max_value=df.day.max()
)
if len(dates) != 2:
    st.stop()
view = df[df.day.between(*dates)]


def narrow(rows, field):
    choice = st.multiselect(
        field.replace("_id", "").title(), sorted(rows[field].dropna().astype(int).unique().tolist())
    )
    return rows[rows[field].isin(choice)] if choice else rows


if page in pages[1:4]:
    view = narrow(view, "machine_id")
if page == pages[1]:
    view = narrow(view[view.kind == "production_completed"], "shift_id")
if page == pages[4]:
    states = {
        "order_created": "planned",
        "production_started": "running",
        "production_completed": "completed",
        "order_cancelled": "cancelled",
    }
    life = view[view.kind.isin(states)].copy()
    ambiguous = life[life.duplicated(["order_id", "time"], keep=False)].order_id
    latest = life[~life.order_id.isin(ambiguous)].drop_duplicates("order_id", keep="last").copy()
    latest["status"] = latest.kind.map(states)
    chosen = st.multiselect("Order status", list(states.values()))
    if chosen:
        latest = latest[latest.status.isin(chosen)]
    chart(latest.groupby("status").size(), "Orders by last observed state")
    table(latest[["order_id", "time", "status"]], "Last observed in selected period")
    history = pd.DataFrame(data.get("cdc", []))
    if not history.empty:
        current = history.sort_values("version").drop_duplicates("order_id", keep="last")
        table(current[~current.deleted], "Active orders from CDC")
    table(history, "CDC history across the snapshot")
    st.stop()
if view.empty:
    st.info("No events match these filters.")
    st.stop()
units, checks, failed, rate = metrics(view)
if page == pages[0]:
    for col, label, value in zip(
        st.columns(4),
        ["Units completed", "Quality checks", "Failed checks", "Failure rate"],
        [units, checks, failed, f"{rate:.1%}" if rate is not None else "N/A"],
    ):
        col.metric(label, value)
if page in pages[:2]:
    completed = view[view.kind == "production_completed"]
    chart(completed.groupby("day").quantity.sum(), "Daily production (units)", True)
    left, right = st.columns(2)
    with left:
        chart(completed.groupby("machine_id").quantity.sum(), "Units by machine")
    with right:
        chart(completed.groupby("shift_id").quantity.sum(), "Units by shift")
elif page == pages[2]:
    intervals = downtime(view)
    c1, c2 = st.columns(2)
    c1.metric("Machine failures", int(view.kind.eq("machine_failure").sum()))
    c2.metric(
        "Closed downtime (hours)",
        round(intervals.minutes.sum() / 60, 2) if len(intervals) else "N/A",
    )
    chart(view[view.kind == "machine_failure"].groupby("machine_id").size(), "Machine failures")
    table(intervals, "Closed downtime intervals")
    st.stop()
else:
    quality = view[view.kind == "quality_recorded"]
    left, right, ratio = st.columns(3)
    left.metric("Passed", checks - failed)
    right.metric("Failed", failed)
    ratio.metric("Failure rate", f"{rate:.1%}" if rate is not None else "N/A")
    chart(
        quality.assign(failure=quality.passed.eq(False)).groupby("day").failure.mean() * 100,
        "Daily failure rate (%)",
        True,
    )
    view = quality
table(view.dropna(axis=1, how="all"), "Selected events")
