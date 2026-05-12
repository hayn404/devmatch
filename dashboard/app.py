"""
DevMatch Streamlit Dashboard
==============================
Live dashboard that reads from data/devmatch.db (written by the streaming
consumer) and auto-refreshes every 5 seconds.

Panels:
  1. Stream Health  — events/s, avg latency, malformed rate, batch count
  2. Top Recommendations — personalised repo recommendations per user
  3. Trending Repos   — repos gaining momentum right now
  4. Live Alerts      — viral repos, bots, language surges
  5. Language Trends  — bar chart of event volume per language
  6. Latency Timeline — rolling latency chart across last 20 batches

Run:
    streamlit run dashboard/app.py
"""

import os
import sqlite3
import sys
import time
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs.spark_config import DB_PATH

# ─── Page config ──────────────────────────────────────────────────────────────

st.set_page_config(
    page_title = "DevMatch — Real-Time GitHub Recommender",
    page_icon  = "⚡",
    layout     = "wide",
    initial_sidebar_state = "expanded",
)

# ─── Custom CSS ───────────────────────────────────────────────────────────────

st.markdown("""
<style>
    .main { background: #0d1117; }
    .block-container { padding-top: 1rem; }
    .metric-card {
        background: #161b22;
        border: 1px solid #30363d;
        border-radius: 8px;
        padding: 16px;
        text-align: center;
    }
    .alert-critical { color: #ff4444; font-weight: bold; }
    .alert-high     { color: #ff8800; font-weight: bold; }
    .alert-medium   { color: #ffdd00; }
    .alert-low      { color: #88c0d0; }
    .section-header {
        color: #58a6ff;
        font-size: 1.1rem;
        border-bottom: 1px solid #30363d;
        margin-bottom: 0.5rem;
        padding-bottom: 0.25rem;
    }
</style>
""", unsafe_allow_html=True)

# ─── DB helpers ───────────────────────────────────────────────────────────────

@st.cache_resource
def get_db_path() -> str:
    return DB_PATH

def query_db(sql: str, params=()) -> pd.DataFrame:
    """Execute a read query against SQLite, return empty DataFrame on error."""
    db = get_db_path()
    if not os.path.exists(db):
        return pd.DataFrame()
    try:
        con = sqlite3.connect(db, check_same_thread=False)
        df  = pd.read_sql_query(sql, con, params=params)
        con.close()
        return df
    except Exception:
        return pd.DataFrame()

# ─── Data loaders ─────────────────────────────────────────────────────────────

def load_stream_metrics() -> pd.DataFrame:
    return query_db(
        "SELECT * FROM stream_metrics ORDER BY batch_id DESC LIMIT 30"
    )

def load_trending(n: int = 15) -> pd.DataFrame:
    return query_db(
        f"SELECT * FROM trending_repos ORDER BY trending_score DESC LIMIT {n}"
    )

def load_alerts(n: int = 20) -> pd.DataFrame:
    return query_db(
        f"SELECT * FROM alerts ORDER BY alert_time DESC LIMIT {n}"
    )

def load_recommendations(actor_id: int | None = None, n: int = 10) -> pd.DataFrame:
    if actor_id:
        return query_db(
            f"SELECT * FROM recommendations WHERE actor_id=? ORDER BY score DESC LIMIT {n}",
            params=(actor_id,)
        )
    return query_db(
        f"SELECT * FROM recommendations ORDER BY score DESC LIMIT {n}"
    )

def load_language_trends() -> pd.DataFrame:
    return query_db(
        "SELECT language, SUM(event_count) as total_events "
        "FROM language_trends GROUP BY language ORDER BY total_events DESC LIMIT 12"
    )

def load_top_users(n: int = 10) -> pd.DataFrame:
    return query_db(
        f"SELECT actor_id, COUNT(DISTINCT repo_id) as repos_recommended, "
        f"AVG(score) as avg_score FROM recommendations "
        f"GROUP BY actor_id ORDER BY repos_recommended DESC LIMIT {n}"
    )

# ─── Header ───────────────────────────────────────────────────────────────────

st.title("⚡ DevMatch — Real-Time GitHub Developer Tool Recommender")
st.caption(
    f"Apache Spark + Kafka + ALS  |  Auto-refresh every 5s  |  "
    f"Last update: {datetime.now().strftime('%H:%M:%S')}"
)

# ─── Sidebar controls ──────────────────────────────────────────────────────────

with st.sidebar:
    st.header("⚙️ Controls")
    refresh_rate = st.slider("Refresh interval (s)", 3, 30, 5)
    n_trending   = st.slider("Trending repos to show", 5, 30, 10)
    actor_input  = st.text_input("Filter recommendations by actor_id", value="")
    actor_id_filter = int(actor_input) if actor_input.isdigit() else None

    st.divider()
    st.subheader("📊 Dataset Info")
    db_size = os.path.getsize(DB_PATH) / 1024 if os.path.exists(DB_PATH) else 0
    st.metric("SQLite DB size", f"{db_size:.1f} KB")

    st.divider()
    st.markdown("""
    **Pipeline:**
    ```
    GH Archive
       ↓
    Kafka Producer
       ↓ devmatch-events (6 partitions)
    Spark Structured Streaming
       ↓ watermark: 10 min
    ALS Model (foreachBatch)
       ↓
    SQLite ← Dashboard
    ```
    """)

# ─── Load all data ─────────────────────────────────────────────────────────────

metrics_df  = load_stream_metrics()
trending_df = load_trending(n_trending)
alerts_df   = load_alerts()
recs_df     = load_recommendations(actor_id_filter)
lang_df     = load_language_trends()

# ─── Section 1: Stream Health KPIs ────────────────────────────────────────────

st.markdown('<p class="section-header">📡 Stream Health</p>', unsafe_allow_html=True)

if not metrics_df.empty:
    latest       = metrics_df.iloc[0]
    total_events = int(metrics_df["events_processed"].sum())
    total_recs   = int(metrics_df["recommendations"].sum())
    avg_lat      = float(metrics_df["avg_latency_ms"].mean())
    mal_rate     = float(metrics_df["malformed_count"].sum() / max(total_events, 1) * 100)

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Total Events",      f"{total_events:,}")
    k2.metric("Total Recs",        f"{total_recs:,}")
    k3.metric("Avg Latency",       f"{avg_lat:.0f} ms")
    k4.metric("Malformed Rate",    f"{mal_rate:.1f}%")
    k5.metric("Batches Processed", f"{len(metrics_df)}")
else:
    st.info("⏳ Waiting for stream data … Start the Kafka producer and streaming consumer.")

# ─── Section 2: Recommendations + Trending ────────────────────────────────────

col_rec, col_trend = st.columns([1, 1])

with col_rec:
    st.markdown('<p class="section-header">🎯 Live Recommendations</p>',
                unsafe_allow_html=True)
    if not recs_df.empty:
        display_cols = [c for c in ["actor_id","repo_name","language","score","source","rec_time"]
                        if c in recs_df.columns]
        st.dataframe(
            recs_df[display_cols].rename(columns={"rec_time": "generated_at"}),
            use_container_width=True,
            height=300,
        )
        source_counts = recs_df["source"].value_counts().reset_index()
        source_counts.columns = ["source", "count"]
        fig_src = px.pie(
            source_counts, names="source", values="count",
            title="Recommendation Source (ALS vs Popularity Fallback)",
            color_discrete_map={"als": "#58a6ff", "popularity": "#3fb950"},
            template="plotly_dark",
        )
        fig_src.update_layout(height=220, margin=dict(t=40, b=10, l=10, r=10))
        st.plotly_chart(fig_src, use_container_width=True)
    else:
        st.info("No recommendations yet.")

with col_trend:
    st.markdown('<p class="section-header">🔥 Trending Repos</p>',
                unsafe_allow_html=True)
    if not trending_df.empty:
        fig_trend = px.bar(
            trending_df.head(10),
            x="trending_score",
            y="repo_name",
            color="language",
            orientation="h",
            title="Top 10 Trending Repos (current window)",
            template="plotly_dark",
            color_discrete_sequence=px.colors.qualitative.Prism,
        )
        fig_trend.update_layout(
            height=380, yaxis=dict(autorange="reversed"),
            margin=dict(t=40, b=10, l=10, r=10),
        )
        st.plotly_chart(fig_trend, use_container_width=True)
    else:
        st.info("No trending data yet.")

# ─── Section 3: Language Trends ───────────────────────────────────────────────

col_lang, col_lat = st.columns([1, 1])

with col_lang:
    st.markdown('<p class="section-header">💻 Language Activity</p>',
                unsafe_allow_html=True)
    if not lang_df.empty:
        fig_lang = px.bar(
            lang_df,
            x="language",
            y="total_events",
            color="language",
            title="GitHub Events by Programming Language",
            template="plotly_dark",
            color_discrete_sequence=px.colors.qualitative.Safe,
        )
        fig_lang.update_layout(
            height=300, showlegend=False,
            margin=dict(t=40, b=10, l=10, r=10),
        )
        st.plotly_chart(fig_lang, use_container_width=True)
    else:
        st.info("No language data yet.")

with col_lat:
    st.markdown('<p class="section-header">⏱ Latency Timeline</p>',
                unsafe_allow_html=True)
    if not metrics_df.empty and "avg_latency_ms" in metrics_df.columns:
        lat_plot = metrics_df[["batch_id","avg_latency_ms","max_latency_ms"]]\
                   .sort_values("batch_id").tail(20)
        fig_lat = go.Figure()
        fig_lat.add_trace(go.Scatter(
            x=lat_plot["batch_id"], y=lat_plot["avg_latency_ms"],
            mode="lines+markers", name="Avg Latency",
            line=dict(color="#58a6ff", width=2),
        ))
        fig_lat.add_trace(go.Scatter(
            x=lat_plot["batch_id"], y=lat_plot["max_latency_ms"],
            mode="lines", name="Max Latency",
            line=dict(color="#f85149", width=1, dash="dash"),
        ))
        fig_lat.update_layout(
            template="plotly_dark",
            title="End-to-End Latency (ms) — Last 20 Batches",
            xaxis_title="Batch ID",
            yaxis_title="Latency (ms)",
            height=300,
            margin=dict(t=40, b=10, l=10, r=10),
        )
        st.plotly_chart(fig_lat, use_container_width=True)
    else:
        st.info("No latency data yet.")

# ─── Section 4: Alerts ────────────────────────────────────────────────────────

st.markdown('<p class="section-header">🚨 Live Alerts</p>', unsafe_allow_html=True)

if not alerts_df.empty:
    severity_icon = {"CRITICAL": "🚨", "HIGH": "🔴", "MEDIUM": "⚠️", "LOW": "ℹ️"}
    severity_order = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}
    alerts_df["_order"] = alerts_df["severity"].map(severity_order).fillna(4)
    alerts_df = alerts_df.sort_values("_order").drop(columns=["_order"])

    for _, row in alerts_df.iterrows():
        icon = severity_icon.get(row.get("severity", ""), "•")
        ts   = row.get("alert_time", "")[:19].replace("T", " ")
        with st.expander(
            f"{icon} [{row.get('severity','')}] {row.get('alert_type','')} — {ts}"
        ):
            st.write(row.get("message", ""))
            c1, c2, c3 = st.columns(3)
            c1.metric("Metric Value", f"{row.get('metric_value', 0):.2f}")
            c2.metric("Threshold",    f"{row.get('threshold', 0):.2f}")
            c3.metric("Language",     row.get("language") or "—")
else:
    st.success("✅ No alerts — system operating normally.")

# ─── Section 5: Batch metrics table ───────────────────────────────────────────

with st.expander("📋 Raw Batch Metrics"):
    if not metrics_df.empty:
        st.dataframe(metrics_df, use_container_width=True)
    else:
        st.write("No batch data yet.")

# ─── Auto-refresh ─────────────────────────────────────────────────────────────

time.sleep(refresh_rate)
st.rerun()
