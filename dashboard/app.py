"""SkyPulse live dashboard (Streamlit) - reads the Silver and Gold Iceberg tables through Trino.

Open http://localhost:8501 . Refreshes every 60 s.
"""
from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import trino

TRINO_HOST = os.environ.get("TRINO_HOST", "trino")
TRINO_PORT = int(os.environ.get("TRINO_PORT", "8080"))
REFRESH_SECONDS = int(os.environ.get("DASHBOARD_REFRESH_SECONDS", "60"))

# Validated categorical palette (fixed order, never cycled) + neutral for "everything else"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
NEUTRAL = "#9c9c9c"
REGION_ORDER = ["Europe", "Morocco", "North Africa (other)", "Atlantic / other"]
REGION_COLORS = dict(zip(REGION_ORDER, SERIES))   # color follows the entity, not its rank

st.set_page_config(page_title="SkyPulse", page_icon="✈️", layout="wide")


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def q(sql: str) -> pd.DataFrame:
    conn = trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="dashboard", catalog="iceberg")
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    finally:
        conn.close()


def safe(sql: str) -> pd.DataFrame:
    try:
        return q(sql)
    except Exception as exc:  # tables appear after the first dbt run
        st.info(f"Waiting for data ({type(exc).__name__}). The first dbt run happens a few minutes after start-up.")
        return pd.DataFrame()


def style(fig: go.Figure, height: int = 340) -> go.Figure:
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8, b=8), hovermode="x unified",
                      legend=dict(orientation="h", y=1.08, x=0, title=None))
    fig.update_xaxes(showgrid=False, title=None)
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.18)", zeroline=False, title=None)
    return fig


st.title("✈️ SkyPulse: live airspace over Morocco and Europe")
st.caption("CDC lakehouse: OpenSky → PostgreSQL → Debezium → Kafka → Iceberg (MinIO) → dbt/Trino. "
           f"Auto-refresh every {REFRESH_SECONDS} s.")


@st.fragment(run_every=REFRESH_SECONDS)
def dashboard() -> None:
    # ---- headline numbers (stat tiles, not charts) -------------------------------------
    kpi = safe("SELECT period, flights, aircraft, landed, lost_signal_pct, morocco_flights "
               "FROM iceberg.gold.kpi_periods ORDER BY sort_order")
    live = safe("""
        WITH last AS (SELECT max(position_ts) AS t FROM iceberg.silver.positions)
        SELECT count(DISTINCT icao24) AS airborne,
               count(DISTINCT CASE WHEN region = 'Morocco' THEN icao24 END) AS over_morocco
        FROM iceberg.silver.positions, last
        WHERE position_ts > last.t - INTERVAL '5' MINUTE AND NOT on_ground""")
    if not kpi.empty and not live.empty:
        day = kpi[kpi.period == "last 24 hours"].iloc[0]
        c = st.columns(5)
        c[0].metric("Airborne now", f"{int(live.airborne[0]):,}")
        c[1].metric("Over Morocco now", f"{int(live.over_morocco[0]):,}")
        c[2].metric("Flights, last 24 h", f"{int(day.flights):,}")
        c[3].metric("Morocco flights, 24 h", f"{int(day.morocco_flights):,}")
        c[4].metric("Signal lost, 24 h", f"{day.lost_signal_pct or 0:.1f} %")

    # ---- map: latest position of every aircraft ----------------------------------------
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Aircraft positions (last 5 minutes)")
        focus = st.radio("Zoom", ["Morocco", "Europe + North Africa"], horizontal=True,
                         label_visibility="collapsed")
        pos = safe("""
            WITH last AS (SELECT max(position_ts) AS t FROM iceberg.silver.positions)
            SELECT icao24, max_by(callsign, position_ts) AS callsign,
                   max_by(latitude, position_ts) AS lat, max_by(longitude, position_ts) AS lon,
                   max_by(altitude_ft, position_ts) AS altitude_ft, max_by(region, position_ts) AS region
            FROM iceberg.silver.positions, last
            WHERE position_ts > last.t - INTERVAL '5' MINUTE AND NOT on_ground
            GROUP BY icao24""")
        if not pos.empty:
            # Two categories only on a map (dense overlapping marks): Morocco vs. everything else
            pos["where"] = pos.region.where(pos.region == "Morocco", "Elsewhere")
            center, zoom = ((31.8, -7.0), 4.3) if focus == "Morocco" else ((42.0, 8.0), 3.0)
            fig = px.scatter_map(pos, lat="lat", lon="lon", color="where",
                                 color_discrete_map={"Morocco": SERIES[0], "Elsewhere": NEUTRAL},
                                 category_orders={"where": ["Morocco", "Elsewhere"]},
                                 hover_name="callsign", hover_data={"altitude_ft": True, "icao24": True,
                                                                    "lat": False, "lon": False, "where": False},
                                 zoom=zoom, center={"lat": center[0], "lon": center[1]},
                                 map_style="open-street-map")
            fig.update_traces(marker=dict(size=8, opacity=0.85))
            fig.update_layout(height=470, margin=dict(l=0, r=0, t=0, b=0),
                              legend=dict(orientation="h", y=1.02, x=0, title=None),
                              map=dict(uirevision="keep"))
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"{len(pos):,} aircraft in the air · blue = over Morocco")

    with right:
        st.subheader("Busiest Moroccan airports (7 days)")
        ap = safe("""SELECT coalesce(city, airport) AS airport, sum(departures) AS departures,
                            sum(arrivals) AS arrivals, sum(movements) AS movements
                     FROM iceberg.gold.airport_daily
                     WHERE country = 'MA' AND day > current_date - INTERVAL '7' DAY
                     GROUP BY 1 ORDER BY movements DESC LIMIT 8""")
        if not ap.empty:
            fig = px.bar(ap.sort_values("movements"), x="movements", y="airport", orientation="h",
                         color_discrete_sequence=[SERIES[0]],
                         hover_data={"departures": True, "arrivals": True})
            fig.update_traces(marker_line_width=0, marker_cornerradius=4)
            fig.update_layout(bargap=0.35, hovermode="closest")
            st.plotly_chart(style(fig, 90 + 38 * len(ap)), use_container_width=True)
        else:
            st.caption("No completed take-off or landing at a Moroccan airport yet.")

    # ---- traffic over time --------------------------------------------------------------
    st.subheader("Airborne aircraft per hour, by region (last 48 hours)")
    th = safe("""SELECT hour_ts, region, airborne_aircraft
                 FROM iceberg.gold.traffic_hourly
                 WHERE hour_ts > (SELECT max(hour_ts) FROM iceberg.gold.traffic_hourly) - INTERVAL '48' HOUR
                 ORDER BY hour_ts""")
    if not th.empty:
        fig = px.line(th, x="hour_ts", y="airborne_aircraft", color="region",
                      color_discrete_map=REGION_COLORS, category_orders={"region": REGION_ORDER},
                      markers=True)
        fig.update_traces(line=dict(width=2), marker=dict(size=8))
        fig.update_xaxes(tickformat="%d %b %H:%M")
        if th.hour_ts.nunique() < 3:   # too few points for a sensible auto-range
            last = pd.to_datetime(th.hour_ts.max())
            fig.update_xaxes(range=[last - pd.Timedelta(hours=6), last + pd.Timedelta(hours=1)])
        st.plotly_chart(style(fig), use_container_width=True)
        with st.expander("Table view"):
            st.dataframe(th.pivot(index="hour_ts", columns="region", values="airborne_aircraft"),
                         use_container_width=True)

    # ---- airlines + routes --------------------------------------------------------------
    a, b = st.columns(2)
    with a:
        st.subheader("Top airlines (last 24 hours)")
        al = safe("""SELECT coalesce(max(airline_name), airline_icao) AS airline, sum(flights) AS flights
                     FROM iceberg.gold.airline_daily WHERE day >= current_date - INTERVAL '1' DAY
                     GROUP BY airline_icao ORDER BY flights DESC LIMIT 10""")
        if not al.empty:
            fig = px.bar(al.sort_values("flights"), x="flights", y="airline", orientation="h",
                         color_discrete_sequence=[SERIES[0]])
            fig.update_traces(marker_line_width=0, marker_cornerradius=4)
            fig.update_layout(bargap=0.35, hovermode="closest")
            st.plotly_chart(style(fig, 90 + 30 * len(al)), use_container_width=True)
    with b:
        st.subheader("Morocco routes (last 7 days)")
        rt = safe("""SELECT departure_city || ' → ' || arrival_city AS route, morocco_segment AS segment,
                            sum(flights) AS flights, round(avg(avg_duration_min)) AS avg_min
                     FROM iceberg.gold.route_daily
                     WHERE morocco_segment <> 'Other' AND day > current_date - INTERVAL '7' DAY
                     GROUP BY 1, 2 ORDER BY flights DESC LIMIT 12""")
        if not rt.empty:
            st.dataframe(rt, use_container_width=True, hide_index=True, height=340)
        else:
            st.caption("No completed Morocco route yet (needs a full take-off → landing).")

    # ---- KPI periods + emergencies -------------------------------------------------------
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("KPIs by period")
        if not kpi.empty:
            st.dataframe(kpi, use_container_width=True, hide_index=True)
    with c2:
        st.subheader("🚨 Emergency squawks")
        em = safe("""SELECT callsign, squawk, meaning, first_seen, last_region
                     FROM iceberg.gold.emergency_events ORDER BY first_seen DESC LIMIT 10""")
        if em.empty:
            st.caption("No emergency squawk recorded.")
        else:
            st.dataframe(em, use_container_width=True, hide_index=True)


dashboard()
