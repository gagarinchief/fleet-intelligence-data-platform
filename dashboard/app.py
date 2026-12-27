from datetime import UTC, datetime

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.kpi import divide, fleet_metrics, fmt
from src.warehouse.db import connect

st.set_page_config(page_title="Fleet Intelligence", layout="wide", page_icon="🛣️")
st.markdown(
    """<style>
header[data-testid="stHeader"]{display:none}
.block-container{max-width:1530px;padding:1.75rem 3.2rem 3rem}
[data-testid="stMetric"],[class*="st-key-panel_"]{
 background:white;border:1px solid #dfe7ef!important;border-radius:13px!important}
[data-testid="stMetric"],[class*="st-key-panel_"]{padding:14px 16px}
[data-testid="stMetricValue"]{font-size:clamp(18px,2.1vw,31px);font-weight:650;letter-spacing:-.04em}
[data-testid="stMetricLabel"] p{color:#486178;font-size:14px}
[data-baseweb="tab-list"]{gap:2rem}
[data-baseweb="tab"] p{font-size:16px;font-weight:600}
[data-testid="stVerticalBlock"]{gap:0.9rem}
h1{font-size:2rem!important;letter-spacing:-.045em;padding:0!important}
h3{font-size:1.13rem!important;padding:0!important}
.eyebrow{color:#00796f;font-size:.73rem;font-weight:700;letter-spacing:.15em;margin-bottom:3px}
@media(max-width:760px){.block-container{padding:1rem} [data-baseweb="tab-list"]{gap:1rem}}
</style>""",
    unsafe_allow_html=True,
)


def query(sql, params=()):
    with connect() as db:
        cursor = db.execute(sql, params)
        return pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])


def cards(items):
    for col, (label, value) in zip(st.columns(len(items)), items.items(), strict=True):
        col.metric(label, fmt(*value) if isinstance(value, tuple) else fmt(value))


def chart(slot, title, df, x, y, kind="line", color=None, unit="", key=None):
    with slot.container(border=False, key="panel_" + title.split()[0] + y):
        st.subheader(title)
        if df.empty:
            st.caption("Awaiting processed records in this selection.")
            return
        colors = ["#008578", "#4866c7", "#e3983a", "#b4556f"]
        fig = getattr(px, kind)(
            df,
            x=x,
            y=y,
            color=color,
            color_discrete_sequence=colors,
            **({"markers": True} if kind == "line" else {}),
        )
        fig.update_layout(
            height=245,
            margin=dict(l=55, t=12, b=55 if color else 42, r=18),
            font=dict(size=12, color="#526780"),
            plot_bgcolor="white",
            paper_bgcolor="white",
            hovermode="x unified",
            legend=dict(orientation="h", y=-0.18, title=None),
            bargap=0.38,
        )
        fig.update_yaxes(
            title=None, automargin=True, ticksuffix=unit, gridcolor="#e8eef3", zeroline=False
        )
        fig.update_xaxes(title=None, automargin=True, showgrid=False)
        st.plotly_chart(
            fig,
            use_container_width=True,
            theme=None,
            key=key or title,
            config={"displayModeBar": False},
        )


left, right = st.columns([5, 1], vertical_alignment="center")
left.markdown(
    '<div class="eyebrow">OPERATIONS &nbsp; / &nbsp; SYNTHETIC FLEET</div><h1>Fleet Intelligence</h1>',
    unsafe_allow_html=True,
)
right.button("↻  Refresh data", use_container_width=True)
fleet, quality, ops = st.tabs(["Fleet analytics", "Data quality", "Pipeline observability"])


def analytics():
    bounds = query("select min(day),max(day) from fact_vehicle_day").iloc[0]
    if bounds.iloc[0] is None:
        st.info("No published fleet days yet. Run the sample or a daily batch, then refresh.")
        return
    lo, hi = bounds
    periods = {"All published dates": (lo, hi), "Latest fleet day": (hi, hi)}
    sample = query(
        "select min(day),max(day) from fact_vehicle_day where day between '2026-01-05' and '2026-01-18'"
    ).iloc[0]
    if sample.iloc[0] is not None:
        periods = {"January sample window": tuple(sample), **periods}
    a, b, c = st.columns([1.2, 1.35, 1])
    period = a.selectbox("Reporting period", list(periods))
    dates = b.date_input("Operating dates", periods[period], min_value=lo, max_value=hi, key=period)
    group = c.selectbox(
        "Fleet group",
        ["All groups", *query("select fleet_group from dim_fleet_group order by 1").fleet_group],
    )
    if len(dates) != 2:
        return
    clause = " from fleet_daily where day between %s and %s"
    params = tuple(dates)
    if group != "All groups":
        clause += " and fleet_group=%s"
        params += (group,)
    totals = query(
        """select count(distinct vehicle_id) vehicles,count(distinct vehicle_id) filter(where trips>0) active,
        count(*) days,count(*) filter(where trips>0) active_days,sum(miles) miles,sum(gallons) gallons,
        sum(on_time) on_time,sum(due) due,sum(downtime) downtime"""
        + clause,
        params,
    ).iloc[0]
    if not totals.days:
        st.info("No vehicle-days in this range.")
        return
    cards(fleet_metrics(totals))
    trend = query(
        """select day, round(100*avg((trips>0)::int),1)::float utilization,
        sum(cost)::float cost"""
        + clause
        + " group by 1 order by 1",
        params,
    )
    groups = query(
        "select fleet_group,sum(miles)/nullif(sum(gallons),0) mpg"
        + clause
        + " group by 1 order by 2 desc",
        params,
    )
    a, b = st.columns([1.65, 1])
    chart(a, "Daily fleet utilization", trend, "day", "utilization", unit="%")
    chart(b, "Fuel economy by group", groups, "fleet_group", "mpg", kind="bar")
    a, b = st.columns(2)
    chart(a, "Maintenance cost · USD", trend, "day", "cost", "bar")
    vehicles = query(
        "select distinct vehicle_id" + clause + " order by 1 limit 2000", params
    ).vehicle_id
    vehicle = b.selectbox("Vehicle trend · first 2,000 IDs", vehicles)
    series = query(
        "select day,miles" + clause + " and vehicle_id=%s order by day", (*params, vehicle)
    )
    chart(b, "Daily distance · miles", series, "day", "miles")
    st.caption(
        "Active means at least one trip. Utilization counts active vehicle-days. PM measures on-time preventive service. Downtime is hours per vehicle-day."
    )
    with st.expander("Diagnostic events and high temperatures"):
        st.dataframe(
            query(
                """select day,vehicle_id,diagnostic_code,severity from fact_diagnostic_event
        join dim_vehicle using(vehicle_sk,vehicle_id) where day between %s and %s and (%s='All groups' or fleet_group=%s) order by day desc limit 200""",
                (*dates, group, group),
            ),
            hide_index=True,
        )
        st.dataframe(
            query(
                """select day,vehicle_id,peak_temperature,late from fact_vehicle_telemetry_daily
        join dim_vehicle using(vehicle_sk,vehicle_id) where day between %s and %s and (%s='All groups' or fleet_group=%s)
        and peak_temperature>105 order by peak_temperature desc limit 200""",
                (*dates, group, group),
            ),
            hide_index=True,
        )


with fleet:
    analytics()
    if query("select to_regclass('analytics.service_priorities') is not null as ready").iloc[0, 0]:
        with st.expander("Service priorities and live work orders"):
            st.caption(
                "All groups · 30 days through the most recent dbt mart date. Work orders show the latest CDC state."
            )
            st.dataframe(
                query("""select * from analytics.service_priorities
                order by missed_jobs desc,downtime_hours desc limit 100"""),
                use_container_width=True,
                hide_index=True,
            )
            st.dataframe(
                query("""select order_id,vehicle_id,status,observed_at from current_work_orders
                where status='OPEN' order by observed_at desc limit 100"""),
                use_container_width=True,
                hide_index=True,
            )

    if query("""select to_regclass('analytics.fleet_cost_30d') is not null
        and to_regclass('analytics.vehicle_reliability') is not null as ready""").iloc[0, 0]:
        with st.expander("Maintenance costs and reliability"):
            st.caption(
                "All groups / 30 calendar days through the latest published day. Missing days have no weight."
            )
            st.dataframe(
                query("""select day, fleet_group, observed_days, service_cost, miles,
                    maintenance_per_mile, utilization
                from analytics.fleet_cost_30d
                where day=(select max(day) from analytics.fleet_cost_30d)
                order by fleet_group"""),
                hide_index=True,
                use_container_width=True,
            )
            st.caption("Top 20 vehicles by downtime. Repair hours use completed repair jobs only.")
            st.dataframe(
                query("""select * from analytics.vehicle_reliability
                order by downtime_rank,vehicle_id limit 20"""),
                hide_index=True,
                use_container_width=True,
            )

runs = query("select * from operations order by started desc limit 250")
with quality:
    st.caption(
        "Latest 250 executions · all sources · UTC  /  Quarantine inventory covers all runs."
    )
    dq = query("""select d.*,p.pipeline,p.started from fact_data_quality d join
        (select * from pipeline_run order by started desc limit 250) p using(run_id) order by started""")
    if dq.empty:
        st.info("Waiting for a validation run.")
    else:
        totals = query(
            "select count(*) records, count(*) filter(where resolved_at is null) unresolved from quarantine"
        ).iloc[0]
        cards(
            {
                "Checks passed": (divide(dq.passed.sum(), dq.evaluated.sum(), 100), ".2f", "%"),
                "Blocking failures": (dq.status == "FAIL").sum(),
                "Rejected rows": runs.rejected.sum(),
                "Duplicates": runs.duplicates.sum(),
                "Quarantined": totals.records,
                "Unresolved": totals.unresolved,
            }
        )
        trend = dq.groupby(["started", "pipeline"], as_index=False)[["passed", "evaluated"]].sum()
        trend["pass rate"] = trend.passed * 100 / trend.evaluated
        a, b = st.columns(2)
        chart(a, "Validation pass rate", trend, "started", "pass rate", color="pipeline", unit="%")
        errors = (
            dq[dq.failed > 0]
            .groupby("rule_name", as_index=False)
            .failed.sum()
            .sort_values("failed", ascending=False)
        )
        chart(b, "Failed checks by rule", errors, "rule_name", "failed", "bar")
        st.subheader("Validation register")
        scope = st.selectbox("Rule filter", ["Findings", "Reconciliation", "All checks"])
        display = (
            dq[dq.failed > 0]
            if scope == "Findings"
            else dq[dq.rule_name == "reconciliation"]
            if scope == "Reconciliation"
            else dq
        )
        st.dataframe(
            display[
                [
                    "executed",
                    "dataset",
                    "rule_name",
                    "severity",
                    "status",
                    "evaluated",
                    "failed",
                    "failure_pct",
                    "threshold_pct",
                ]
            ].iloc[::-1],
            hide_index=True,
            use_container_width=True,
        )
        st.subheader("Freshness and quarantine")
        st.caption(
            "Age is measured from the newest accepted event or batch day at midnight UTC. Queue and validation time are measured only for Kafka."
        )
        st.dataframe(
            query("select * from dataset_health"),
            hide_index=True,
            use_container_width=True,
        )
        st.dataframe(
            query(
                "select origin,dataset,reason,processed_at,resolved_at from quarantine order by processed_at desc limit 100"
            ),
            hide_index=True,
            use_container_width=True,
        )

with ops:
    st.caption(
        "Latest 250 executions · UTC  /  Stream throughput covers the complete validation and write callback."
    )
    if runs.empty:
        st.info("Waiting for a pipeline execution.")
    else:
        ordered = runs.sort_values("started")
        stream = ordered[ordered.pipeline == "stream"]
        batch = ordered[ordered.pipeline == "batch"]

        def last(df, col):
            values = df.loc[df.status == "SUCCESS", col].dropna()
            return values.iloc[-1] if len(values) else None

        cards(
            {
                "Runs": len(runs),
                "Failures": (runs.status == "FAILED").sum(),
                "Rows processed": runs.processed.sum(),
                "Last batch": (last(batch, "seconds"), ".1f", " s"),
                "Last stream": (last(stream, "rows_per_second"), ".1f", " /s"),
                "Max event age¹": (last(stream, "freshness_seconds"), ",.0f", " s"),
            }
        )
        a, b = st.columns(2)
        chart(a, "Stream throughput · rows/s", stream, "started", "rows_per_second")
        chart(b, "Rows processed", ordered, "started", "processed", "bar", color="pipeline")
        st.subheader("Last successful execution")
        st.dataframe(
            query(
                "select pipeline,max(ended) last_success from pipeline_run where status='SUCCESS' group by 1"
            ),
            use_container_width=True,
            hide_index=True,
        )
        st.subheader("Execution history")
        st.dataframe(
            runs[
                [
                    "started",
                    "pipeline",
                    "window_id",
                    "status",
                    "seconds",
                    "received",
                    "processed",
                    "written",
                    "rejected",
                    "quality_seconds",
                    "error",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )
        st.caption(
            "¹ Largest producer-time minus event-time difference in the last successful micro-batch. Includes deliberate delays."
        )
        st.subheader("Kafka publication to validation · seconds")
        st.dataframe(
            query("""select measured_at,dataset,round(mean_publish_to_check_s::numeric,2) mean_seconds
            from dataset_observation where mean_publish_to_check_s is not null order by measured_at desc limit 30"""),
            hide_index=True,
            use_container_width=True,
        )
        with st.expander("OpenLineage · latest 50 events"):
            st.dataframe(
                query("""select recorded_at,body->'job'->>'name' as pipeline,event_type,run_id,
               jsonb_path_query_array(body,'$.inputs[*].name')::text as inputs,
               jsonb_path_query_array(body,'$.outputs[*].name')::text as outputs
               from lineage_event order by recorded_at desc limit 50"""),
                hide_index=True,
                use_container_width=True,
            )
        st.subheader("Five-minute event windows")
        st.dataframe(
            query("select * from event_window order by starts desc limit 100"),
            hide_index=True,
            use_container_width=True,
        )
st.caption(f"PostgreSQL  /  Refreshed {datetime.now(UTC):%Y-%m-%d %H:%M:%S} UTC")
