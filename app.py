"""SewerWatch live dashboard. Reads only from Postgres (never Kafka); refreshes every 5 s.

    streamlit run app.py        # or: make dashboard

DATABASE_URL comes from st.secrets first (Streamlit Cloud / .streamlit/secrets.toml),
then the environment / .env.
"""

import os

import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st
from dotenv import load_dotenv

st.set_page_config(page_title="SewerWatch: live sewer flow", page_icon=":material/water:", layout="wide")

LOCAL_TZ = "America/New_York"          # Durham, NC
GPM_TO_MGD = 1440 / 1_000_000
ALERT_RATIO = 1.5                      # matches consumer_rdii.py

# Fixed sewershed -> color, so a shed keeps its color in every chart (validated categorical slots 1-5).
SHED_COLORS = {
    "Ellerbe": "#257de0",
    "Third Fork": "#f47230",
    "Northeast Creek": "#00b894",
    "Little Lick": "#f2a600",
    "New Hope": "#ee7fac",
}
NEUTRAL = "#8a8a8a"


def database_url() -> str:
    try:
        if "DATABASE_URL" in st.secrets:
            return st.secrets["DATABASE_URL"]
    except Exception:          # no secrets.toml at all
        pass
    load_dotenv()
    url = os.getenv("DATABASE_URL")
    if not url:
        st.error("Set DATABASE_URL in Streamlit secrets or in your .env file.")
        st.stop()
    return url


@st.cache_resource(show_spinner=False)
def get_conn(url: str) -> psycopg.Connection:
    # connect_timeout: a suspended Neon compute takes a few seconds to wake.
    # prepare_threshold=None: no server-side prepared statements, so Neon's -pooler URL works too.
    return psycopg.connect(url, autocommit=True, connect_timeout=10, prepare_threshold=None)


def query(sql: str) -> pd.DataFrame:
    url = database_url()
    for attempt in range(2):
        try:
            with get_conn(url).cursor() as cur:
                cur.execute(sql)
                cols = [d.name for d in cur.description]
                return pd.DataFrame(cur.fetchall(), columns=cols)
        except (psycopg.OperationalError, psycopg.InterfaceError):
            get_conn.clear()   # stale connection (DB restart, Neon idle timeout): reconnect once
            if attempt:
                raise
    raise AssertionError("unreachable")


def to_local(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, utc=True).dt.tz_convert(LOCAL_TZ).dt.tz_localize(None)


# ---------------------------------------------------------------- queries

SQL_SUMMARY = """
WITH latest AS (
    SELECT DISTINCT ON (meter_id) meter_id, flow_gpm
    FROM flow_readings
    WHERE ts > now() - interval '1 minute'
    ORDER BY meter_id, ts DESC
)
SELECT (SELECT count(*) FROM latest)                                          AS meters,
       (SELECT coalesce(sum(flow_gpm), 0) FROM latest)                        AS total_gpm,
       (SELECT count(*) FROM rdii_alerts WHERE ts > now() - interval '10 minutes') AS alerts_10m,
       (SELECT max(ts) FROM flow_readings)                                    AS last_ts,
       EXISTS (SELECT 1 FROM flow_readings WHERE ts > now() - interval '30 minutes') AS has_recent
"""

# 30-second buckets over the last 30 min. Only complete buckets, so the newest point never dips.
SQL_FLOW = """
WITH per_meter AS (
    SELECT date_bin('30 seconds', ts, timestamptz '2000-01-01') AS bucket,
           sewershed, meter_id, avg(flow_gpm) AS flow_gpm, avg(rain_in_hr) AS rain_in_hr
    FROM flow_readings
    WHERE ts >= date_bin('30 seconds', now() - interval '30 minutes', timestamptz '2000-01-01')
      AND ts <  date_bin('30 seconds', now(), timestamptz '2000-01-01')
    GROUP BY 1, 2, 3
)
SELECT bucket, sewershed, sum(flow_gpm) AS flow_gpm, avg(rain_in_hr) AS rain_in_hr
FROM per_meter
GROUP BY 1, 2
ORDER BY 1
"""

SQL_METERS = """
WITH latest AS (
    SELECT DISTINCT ON (meter_id) meter_id, sewershed, flow_gpm
    FROM flow_readings
    WHERE ts > now() - interval '1 minute'
    ORDER BY meter_id, ts DESC
),
base AS (
    SELECT meter_id, percentile_cont(0.5) WITHIN GROUP (ORDER BY flow_gpm) AS baseline_gpm
    FROM flow_readings
    WHERE weather = 'dry' AND ts > now() - interval '30 minutes'
    GROUP BY meter_id
)
SELECT l.meter_id, l.sewershed, l.flow_gpm, b.baseline_gpm,
       l.flow_gpm / nullif(b.baseline_gpm, 0) AS ratio
FROM latest l LEFT JOIN base b USING (meter_id)
"""

SQL_ALERTS_1H = """
SELECT ts, meter_id, sewershed, flow_gpm, baseline_gpm, ratio, rain_in_hr
FROM rdii_alerts
WHERE ts > now() - interval '60 minutes'
ORDER BY ts
"""

SQL_ALERTS_LATEST = """
SELECT ts, meter_id, sewershed, flow_gpm, baseline_gpm, ratio, rain_in_hr
FROM rdii_alerts
ORDER BY ts DESC
LIMIT 15
"""


# ---------------------------------------------------------------- findings (chart titles)

def flow_finding(flow: pd.DataFrame) -> str:
    last = flow[flow["bucket"] == flow["bucket"].max()].set_index("sewershed")
    median = flow.groupby("sewershed")["flow_gpm"].median()
    up = (last["flow_gpm"] / median - 1).dropna()
    raining = last[last["rain_in_hr"] > 0]
    if not raining.empty:
        shed = up.loc[raining.index].idxmax()
        return (f"{shed} flow is {up[shed]:+.0%} vs its 30-min median, "
                f"with {raining.loc[shed, 'rain_in_hr']:.2f} in/hr of rain falling")
    if (flow["rain_in_hr"] > 0).any():
        shed = up.idxmax()
        if up[shed] > 0.2:
            return f"Rain has stopped, but {shed} is still {up[shed]:.0%} above its 30-min median"
        return "Rain has stopped and flow is back near normal"
    total = last["flow_gpm"].sum() * GPM_TO_MGD
    return f"No rain in the last 30 min: {total:.1f} MGD total, following the daily cycle"


def meter_finding(m: pd.DataFrame) -> str:
    if m.empty:
        return "No meter has reported in the last minute"
    m = m.dropna(subset=["ratio"])
    if m.empty:
        return "Building dry-weather baselines"
    top = m.iloc[0]
    above = int((m["ratio"] > ALERT_RATIO).sum())
    if above:
        more = f", {above - 1} more above {ALERT_RATIO}×" if above > 1 else ""
        return f"{top.meter_id} is running {top.ratio:.1f}× its dry baseline{more}"
    return f"Every meter is within {top.ratio:.2f}× of its dry baseline"


def alert_finding(a: pd.DataFrame) -> str:
    if a.empty:
        return "No RDII alerts in the last hour"
    shed = a["sewershed"].value_counts().idxmax()
    n = len(a)
    return f"{n} RDII alert{'s' if n != 1 else ''} in the last hour, most in {shed}"


# ---------------------------------------------------------------- charts

def flow_chart(flow: pd.DataFrame) -> go.Figure:
    flow = flow.assign(t=to_local(flow["bucket"]), mgd=flow["flow_gpm"] * GPM_TO_MGD)
    fig = go.Figure()
    max_rain = flow["rain_in_hr"].max()
    for shed, color in SHED_COLORS.items():
        d = flow[flow["sewershed"] == shed]
        if d.empty:
            continue
        fig.add_trace(go.Scatter(
            x=d["t"], y=d["mgd"], name=shed, mode="lines", legendgroup=shed,
            line=dict(color=color, width=2),
            hovertemplate=f"{shed}: %{{y:.2f}} MGD<extra></extra>"))
        if d["rain_in_hr"].max() > 0:
            fig.add_trace(go.Bar(
                x=d["t"], y=d["rain_in_hr"], name=f"{shed} rain", legendgroup=shed, showlegend=False,
                marker=dict(color=color, opacity=0.45), yaxis="y2",
                hovertemplate=f"{shed} rain: %{{y:.2f}} in/hr<extra></extra>"))
    fig.update_layout(
        height=380, margin=dict(t=10, b=10, l=10, r=10), hovermode="x unified", barmode="group",
        legend=dict(orientation="h", y=-0.15),
        yaxis=dict(title="Flow (MGD)", rangemode="tozero"),
        # Rain hangs from the top (hyetograph convention), so bars don't cover the flow lines.
        yaxis2=dict(title="Rain (in/hr)", overlaying="y", side="right", showgrid=False,
                    range=[max(max_rain, 0.5) * 3, 0]),
    )
    return fig


def meter_chart(m: pd.DataFrame) -> go.Figure:
    m = m.iloc[::-1]     # highest ratio at the top of a horizontal chart
    labels = [f"{r:.2f}×" if pd.notna(r) else "warming up" for r in m["ratio"]]
    fig = go.Figure()
    fig.add_trace(go.Bar(
        y=m["meter_id"], x=m["flow_gpm"], orientation="h", name="Current flow",
        marker=dict(color=[SHED_COLORS.get(s, NEUTRAL) for s in m["sewershed"]]),
        text=labels, textposition="outside", cliponaxis=False,
        customdata=m[["sewershed", "baseline_gpm"]],
        hovertemplate="%{y} (%{customdata[0]})<br>now %{x:,.0f} gpm"
                      "<br>baseline %{customdata[1]:,.0f} gpm<extra></extra>"))
    fig.add_trace(go.Scatter(
        y=m["meter_id"], x=m["baseline_gpm"], mode="markers", name="Dry baseline (30-min median)",
        marker=dict(symbol="line-ns-open", size=22, line=dict(width=3, color=NEUTRAL)),
        hovertemplate="%{y} baseline %{x:,.0f} gpm<extra></extra>"))
    fig.update_layout(
        height=60 + 30 * len(m), margin=dict(t=10, b=10, l=10, r=60),
        xaxis=dict(title="Flow (gpm)", rangemode="tozero"), yaxis=dict(type="category"),
        legend=dict(orientation="h", y=-0.12 if len(m) > 6 else -0.3), bargap=0.35)
    return fig


def alert_chart(a: pd.DataFrame, meters: list[str]) -> go.Figure:
    a = a.assign(t=to_local(a["ts"]))
    fig = go.Figure()
    for shed, color in SHED_COLORS.items():
        d = a[a["sewershed"] == shed]
        if d.empty:
            continue
        fig.add_trace(go.Scatter(
            x=d["t"], y=d["meter_id"], mode="markers", name=shed,
            marker=dict(color=color, size=8 + 6 * d["ratio"].clip(upper=4), line=dict(width=2, color="white")),
            customdata=d[["ratio", "flow_gpm", "rain_in_hr"]],
            hovertemplate="%{y} at %{x|%H:%M:%S}<br>%{customdata[0]:.2f}× baseline, "
                          "%{customdata[1]:,.0f} gpm<br>rain %{customdata[2]:.2f} in/hr<extra></extra>"))
    now = pd.Timestamp.now(tz=LOCAL_TZ).tz_localize(None)
    fig.update_layout(
        height=60 + 24 * len(meters), margin=dict(t=10, b=10, l=10, r=10),
        xaxis=dict(range=[now - pd.Timedelta(minutes=60), now]),
        yaxis=dict(type="category", categoryorder="array", categoryarray=meters[::-1]),
        legend=dict(orientation="h", y=-0.2), showlegend=True)
    return fig


# ---------------------------------------------------------------- page

st.title("SewerWatch", anchor=False)
st.caption("Live sewer flow and rain-derived infiltration/inflow (RDII) for Durham, NC sewersheds. "
           "Times are Eastern; refreshes every 5 s.")


@st.fragment(run_every="5s")
def live() -> None:
    try:
        s = query(SQL_SUMMARY).iloc[0]
    except psycopg.errors.UndefinedTable:
        # Fresh database (e.g. a new Neon branch) with no schema yet.
        st.info("Waiting for data", icon=":material/hourglass_empty:")
        st.caption("The tables don't exist yet. Run `make init-db`, then start the producer and consumers.")
        return
    except psycopg.Error as e:
        st.error(f"Can't reach the database. Retrying every 5 s.\n\n`{type(e).__name__}: {e}`",
                 icon=":material/cloud_off:")
        return

    if not s["has_recent"]:
        st.info("Waiting for data", icon=":material/hourglass_empty:")
        hint = ("Start the producer (`make produce`) and the storage consumer (`make store`).")
        if pd.notna(s["last_ts"]):
            hint = f"Last reading was at {to_local(pd.Series([s['last_ts']]))[0]:%Y-%m-%d %H:%M}. " + hint
        st.caption(hint)
        return

    # 1. Quiet summary row
    st.markdown(
        f"**{s['meters']}** :gray[meters reporting in the last minute]"
        f"&emsp;·&emsp;**{s['alerts_10m']}** :gray[RDII alerts in the last 10 min]"
        f"&emsp;·&emsp;**{float(s['total_gpm']) * GPM_TO_MGD:.2f} MGD** :gray[total flow now]")

    # 2. Flow by sewershed + rain
    flow = query(SQL_FLOW)
    with st.container(border=True):
        if flow.empty:
            st.markdown("**Flow by sewershed**")
            st.caption("Not enough readings yet for a 30-second bucket.")
        else:
            title = flow_finding(flow)
            st.markdown(f"**{title}**")
            st.caption("Total flow per sewershed over the last 30 min (lines, left axis); "
                       "rainfall hangs from the top (bars, right axis).")
            st.plotly_chart(flow_chart(flow), key="flow", alt=title)

    # 3. Current flow vs baseline per meter
    meters = query(SQL_METERS).sort_values("ratio", ascending=False, na_position="last")
    with st.container(border=True):
        title = meter_finding(meters)
        st.markdown(f"**{title}**")
        st.caption("Latest reading per meter (bar) vs its dry-weather baseline: the median of its dry "
                   f"readings in the last 30 min (gray tick). Sorted by ratio; RDII alerts fire above {ALERT_RATIO}×.")
        if not meters.empty:
            st.plotly_chart(meter_chart(meters), key="meters", alt=title)

    # 4. Alert timeline
    alerts = query(SQL_ALERTS_1H)
    all_meters = sorted(meters["meter_id"]) if not meters.empty else sorted(alerts["meter_id"].unique())
    with st.container(border=True):
        title = alert_finding(alerts)
        st.markdown(f"**{title}**")
        st.caption("Each dot is one RDII alert from the detector; bigger dots are further above baseline.")
        st.plotly_chart(alert_chart(alerts, all_meters), key="alerts", alt=title)

    # 5. Latest alerts table
    latest = query(SQL_ALERTS_LATEST)
    with st.container(border=True):
        st.markdown("**Latest 15 RDII alerts**")
        if latest.empty:
            st.caption("No alerts yet. They appear when a storm pushes a meter above "
                       f"{ALERT_RATIO}× its baseline for 3 readings in a row.")
        else:
            latest["ts"] = to_local(latest["ts"])
            st.dataframe(
                latest, hide_index=True, key="alert_table",
                alt=f"Latest {len(latest)} RDII alerts, newest first",
                column_config={
                    "ts": st.column_config.DatetimeColumn("Time", format="MMM D, HH:mm:ss"),
                    "meter_id": "Meter",
                    "sewershed": "Sewershed",
                    "flow_gpm": st.column_config.NumberColumn("Flow (gpm)", format="%.0f"),
                    "baseline_gpm": st.column_config.NumberColumn("Baseline (gpm)", format="%.0f"),
                    "ratio": st.column_config.NumberColumn("× baseline", format="%.2f×"),
                    "rain_in_hr": st.column_config.NumberColumn("Rain (in/hr)", format="%.2f"),
                })


live()
