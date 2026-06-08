"""
UPI Fraud Detection — Streamlit Dashboard
Connects to MinIO via DuckDB to display fraud analytics and Iceberg time-travel.
"""

import os
import duckdb
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

# ── Page Config ────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="UPI Fraud Detection Dashboard",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── MinIO / S3 Configuration ───────────────────────────────────────────────────
MINIO_ENDPOINT    = os.getenv("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "")
MINIO_ACCESS_KEY  = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY  = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

# Actual MinIO paths (Iceberg warehouse=s3a://lakehouse/ + namespace lakehouse)
GOLD_TABLE_PATH   = "s3://lakehouse/lakehouse/gold_transactions"
SILVER_TABLE_PATH = "s3://lakehouse/lakehouse/silver_transactions"


@st.cache_resource
def get_connection():
    """Create a DuckDB connection with S3/MinIO and Iceberg extensions."""
    conn = duckdb.connect(":memory:")
    conn.execute("INSTALL httpfs;  LOAD httpfs;")
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute(f"SET s3_endpoint='{MINIO_ENDPOINT}';")
    conn.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}';")
    conn.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}';")
    conn.execute("SET s3_url_style='path';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_region='';")
    conn.execute("SET unsafe_enable_version_guessing=true;")  # required for MinIO Iceberg
    return conn


def query(sql: str) -> pd.DataFrame:
    """Execute SQL and return DataFrame."""
    try:
        conn = get_connection()
        return conn.execute(sql).fetchdf()
    except Exception as e:
        st.error(f"Query failed: {e}")
        return pd.DataFrame()


# ── Custom CSS ─────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: linear-gradient(135deg, #1e3a5f 0%, #2d5a87 100%);
        border-radius: 12px; padding: 20px; text-align: center;
        color: white; box-shadow: 0 4px 15px rgba(0,0,0,0.2);
    }
    .metric-card h2 { margin: 0; font-size: 2.2rem; }
    .metric-card p  { margin: 5px 0 0; opacity: 0.85; font-size: 0.9rem; }
    .fraud-high   { background: linear-gradient(135deg, #c0392b 0%, #e74c3c 100%); }
    .fraud-medium { background: linear-gradient(135deg, #e67e22 0%, #f39c12 100%); }
    .fraud-low    { background: linear-gradient(135deg, #27ae60 0%, #2ecc71 100%); }
    .stTabs [data-baseweb="tab-list"] { gap: 8px; }
    .stTabs [data-baseweb="tab"] {
        border-radius: 8px 8px 0 0; padding: 10px 20px; font-weight: 600;
    }
</style>
""", unsafe_allow_html=True)

# ── Sidebar ────────────────────────────────────────────────────────────────────
with st.sidebar:
    st.image("https://img.icons8.com/fluency/96/shield.png", width=64)
    st.title("🛡️ UPI Fraud Detection")
    st.caption("Real-time fraud analytics powered by Apache Iceberg + DuckDB")
    st.divider()
    st.markdown("**Architecture:**")
    st.markdown("""
    ```
    Kafka → Spark → MinIO (Iceberg)
      → DuckDB → dbt → Streamlit
    ```
    """)
    st.divider()
    if st.button("🔄 Refresh Data", use_container_width=True):
        st.cache_resource.clear()
        st.rerun()

# ── Tabs ───────────────────────────────────────────────────────────────────────
tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
    "📊 Overview",
    "🏪 Fraud by Merchant",
    "👤 High Risk Users",
    "⏰ Hourly Patterns",
    "🗺️ City Heatmap",
    "⏪ Time Travel",
])


# ── Tab 1: Overview ────────────────────────────────────────────────────────────
with tab1:
    st.header("Pipeline Overview")

    overview = query(f"""
        SELECT
            COUNT(*)                                                        AS total_txns,
            SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)                    AS flagged_txns,
            ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)*100.0/COUNT(*),2) AS fraud_rate,
            ROUND(SUM(amount), 2)                                          AS total_volume,
            ROUND(AVG(fraud_score), 1)                                     AS avg_score
        FROM iceberg_scan('{GOLD_TABLE_PATH}')
    """)

    if not overview.empty:
        row = overview.iloc[0]
        c1, c2, c3, c4, c5 = st.columns(5)
        with c1:
            st.markdown(f"""<div class="metric-card">
                <h2>{int(row['total_txns']):,}</h2><p>Total Transactions</p>
            </div>""", unsafe_allow_html=True)
        with c2:
            st.markdown(f"""<div class="metric-card fraud-high">
                <h2>{int(row['flagged_txns']):,}</h2><p>Flagged (HIGH Risk)</p>
            </div>""", unsafe_allow_html=True)
        with c3:
            st.markdown(f"""<div class="metric-card fraud-medium">
                <h2>{row['fraud_rate']}%</h2><p>Fraud Rate</p>
            </div>""", unsafe_allow_html=True)
        with c4:
            st.markdown(f"""<div class="metric-card">
                <h2>₹{row['total_volume']:,.0f}</h2><p>Total Volume</p>
            </div>""", unsafe_allow_html=True)
        with c5:
            st.markdown(f"""<div class="metric-card fraud-low">
                <h2>{row['avg_score']}</h2><p>Avg Fraud Score</p>
            </div>""", unsafe_allow_html=True)

        st.markdown("---")

        risk_dist = query(f"""
            SELECT fraud_risk_level, COUNT(*) AS cnt
            FROM iceberg_scan('{GOLD_TABLE_PATH}')
            GROUP BY fraud_risk_level
        """)
        if not risk_dist.empty:
            col1, col2 = st.columns(2)
            with col1:
                fig = px.pie(
                    risk_dist, values="cnt", names="fraud_risk_level",
                    title="Risk Level Distribution",
                    color="fraud_risk_level",
                    color_discrete_map={"HIGH":"#e74c3c","MEDIUM":"#f39c12","LOW":"#2ecc71"},
                    hole=0.4,
                )
                fig.update_layout(template="plotly_dark")
                st.plotly_chart(fig, use_container_width=True)
            with col2:
                amount_dist = query(f"""
                    SELECT amount_category, COUNT(*) AS cnt
                    FROM iceberg_scan('{GOLD_TABLE_PATH}')
                    GROUP BY amount_category ORDER BY cnt DESC
                """)
                if not amount_dist.empty:
                    fig2 = px.bar(
                        amount_dist, x="amount_category", y="cnt",
                        title="Transaction Amount Distribution",
                        color="amount_category",
                        color_discrete_map={"low":"#2ecc71","medium":"#3498db",
                                            "high":"#f39c12","very_high":"#e74c3c"},
                    )
                    fig2.update_layout(template="plotly_dark", showlegend=False)
                    st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info("⏳ No data yet. Start the pipeline to see metrics.")


# ── Tab 2: Fraud by Merchant ───────────────────────────────────────────────────
with tab2:
    st.header("🏪 Fraud Rate by Merchant Category")

    merchant_df = query(f"""
        SELECT merchant_category,
               COUNT(*)                                                         AS total_txns,
               SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)                     AS flagged_txns,
               ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)*100.0/COUNT(*),2) AS fraud_rate_pct,
               ROUND(AVG(fraud_score), 1)                                       AS avg_fraud_score
        FROM iceberg_scan('{GOLD_TABLE_PATH}')
        GROUP BY merchant_category
        ORDER BY fraud_rate_pct DESC
    """)

    if not merchant_df.empty:
        fig = px.bar(
            merchant_df, x="merchant_category", y="fraud_rate_pct",
            color="fraud_rate_pct", color_continuous_scale="RdYlGn_r",
            title="Fraud Rate (%) by Merchant Category",
            labels={"fraud_rate_pct":"Fraud Rate %","merchant_category":"Category"},
            text="fraud_rate_pct",
        )
        fig.update_layout(template="plotly_dark", height=500)
        fig.update_traces(texttemplate='%{text}%', textposition='outside')
        st.plotly_chart(fig, use_container_width=True)
        st.subheader("Detailed Breakdown")
        st.dataframe(merchant_df, use_container_width=True, hide_index=True)
    else:
        st.info("⏳ No data available yet.")


# ── Tab 3: High Risk Users ─────────────────────────────────────────────────────
with tab3:
    st.header("👤 High Risk Users")
    st.caption("Users flagged 2+ times with repeated suspicious activity")

    users_df = query(f"""
        SELECT sender_upi, sender_name, city,
               COUNT(*)                                                          AS total_txns,
               SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)                      AS flagged_count,
               ROUND(AVG(fraud_score), 1)                                        AS avg_fraud_score,
               ROUND(SUM(CASE WHEN is_flagged THEN amount ELSE 0 END), 2)        AS flagged_amount
        FROM iceberg_scan('{GOLD_TABLE_PATH}')
        GROUP BY sender_upi, sender_name, city
        HAVING SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END) >= 2
        ORDER BY avg_fraud_score DESC
        LIMIT 50
    """)

    if not users_df.empty:
        c1, c2 = st.columns([1, 2])
        with c1:
            st.metric("🚨 High Risk Users",    len(users_df))
            st.metric("💰 Total Flagged Amount", f"₹{users_df['flagged_amount'].sum():,.0f}")
        with c2:
            fig = px.scatter(
                users_df, x="total_txns", y="avg_fraud_score",
                size="flagged_count", color="city",
                hover_data=["sender_name", "sender_upi"],
                title="User Risk Profile",
                labels={"total_txns":"Total Transactions","avg_fraud_score":"Avg Fraud Score"},
            )
            fig.update_layout(template="plotly_dark", height=400)
            st.plotly_chart(fig, use_container_width=True)
        st.subheader("User Details")
        st.dataframe(users_df, use_container_width=True, hide_index=True)
    else:
        st.info("⏳ No high-risk users detected yet.")


# ── Tab 4: Hourly Patterns ─────────────────────────────────────────────────────
with tab4:
    st.header("⏰ Fraud Patterns by Hour of Day")

    hourly_df = query(f"""
        SELECT txn_hour,
               COUNT(*)                                                          AS total_txns,
               SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)                      AS fraud_count,
               ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)*100.0/COUNT(*),2) AS fraud_rate_pct
        FROM iceberg_scan('{GOLD_TABLE_PATH}')
        GROUP BY txn_hour
        ORDER BY txn_hour
    """)

    if not hourly_df.empty:
        fig = go.Figure()
        fig.add_trace(go.Bar(
            x=hourly_df["txn_hour"], y=hourly_df["total_txns"],
            name="Total Txns", marker_color="#3498db", opacity=0.6,
        ))
        fig.add_trace(go.Scatter(
            x=hourly_df["txn_hour"], y=hourly_df["fraud_rate_pct"],
            name="Fraud Rate %", yaxis="y2",
            line=dict(color="#e74c3c", width=3), mode="lines+markers",
        ))
        fig.update_layout(
            title="Transaction Volume & Fraud Rate by Hour",
            xaxis_title="Hour of Day",
            yaxis_title="Transaction Count",
            yaxis2=dict(title="Fraud Rate %", overlaying="y", side="right"),
            template="plotly_dark", height=500,
            legend=dict(x=0.01, y=0.99),
        )
        st.plotly_chart(fig, use_container_width=True)
        st.subheader("Hourly Breakdown")
        st.dataframe(hourly_df, use_container_width=True, hide_index=True)
    else:
        st.info("⏳ No data available yet.")


# ── Tab 5: City Heatmap ────────────────────────────────────────────────────────
with tab5:
    st.header("🗺️ City Risk Heatmap")

    city_df = query(f"""
        SELECT city,
               COUNT(*)                                                          AS total_txns,
               SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)                      AS fraud_count,
               ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)*100.0/COUNT(*),2) AS fraud_rate_pct,
               ROUND(AVG(fraud_score), 1)                                        AS avg_fraud_score,
               ROUND(SUM(amount), 2)                                             AS total_amount
        FROM iceberg_scan('{GOLD_TABLE_PATH}')
        GROUP BY city
        ORDER BY fraud_rate_pct DESC
    """)

    if not city_df.empty:
        col1, col2 = st.columns(2)
        with col1:
            fig = px.bar(
                city_df, x="fraud_rate_pct", y="city", orientation="h",
                color="fraud_rate_pct", color_continuous_scale="RdYlGn_r",
                title="Fraud Rate by City",
                labels={"fraud_rate_pct":"Fraud Rate %"},
                text="fraud_rate_pct",
            )
            fig.update_layout(template="plotly_dark", height=500,
                              yaxis=dict(autorange="reversed"))
            fig.update_traces(texttemplate='%{text}%', textposition='outside')
            st.plotly_chart(fig, use_container_width=True)
        with col2:
            fig2 = px.treemap(
                city_df, path=["city"], values="total_txns",
                color="fraud_rate_pct", color_continuous_scale="RdYlGn_r",
                title="Transaction Volume by City (colored by fraud rate)",
            )
            fig2.update_layout(template="plotly_dark", height=500)
            st.plotly_chart(fig2, use_container_width=True)
        st.subheader("City Details")
        st.dataframe(city_df, use_container_width=True, hide_index=True)
    else:
        st.info("⏳ No data available yet.")


# ── Tab 6: Time Travel ─────────────────────────────────────────────────────────
with tab6:
    st.header("⏪ Iceberg Time Travel")
    st.caption("Query historical snapshots of the Gold table — a key Iceberg feature")

    try:
        snapshots = query(f"""
            SELECT * FROM iceberg_snapshots('{GOLD_TABLE_PATH}')
            ORDER BY sequence_number DESC
        """)

        if not snapshots.empty:
            st.subheader("📸 Available Snapshots")
            st.dataframe(snapshots, use_container_width=True, hide_index=True)

            st.markdown("---")
            st.subheader("🔍 Compare Snapshots")

            if len(snapshots) >= 2:
                col1, col2 = st.columns(2)
                with col1:
                    snap_old = st.selectbox("Older Snapshot",
                        snapshots["snapshot_id"].tolist(),
                        index=min(1, len(snapshots)-1))
                with col2:
                    snap_new = st.selectbox("Newer Snapshot",
                        snapshots["snapshot_id"].tolist(), index=0)

                if st.button("Compare Snapshots", type="primary"):
                    old_count = query(f"""
                        SELECT COUNT(*) AS cnt
                        FROM iceberg_scan('{GOLD_TABLE_PATH}', allow_moved_paths=true)
                    """)
                    st.metric("Current Row Count",
                        f"{int(old_count.iloc[0]['cnt']):,}" if not old_count.empty else "N/A")
                    st.info("💡 Snapshot metadata above shows the full history "
                            "of schema & data evolution.")
            else:
                st.info("Need at least 2 snapshots for comparison. Run the pipeline a few times.")
        else:
            st.info("⏳ No snapshots found. Run the pipeline to create Iceberg snapshots.")

    except Exception as e:
        st.warning(f"Time-travel query error: {e}")


# ── Footer ─────────────────────────────────────────────────────────────────────
st.markdown("---")
st.markdown(
    "<p style='text-align:center; opacity:0.6;'>"
    "Built with ❤️ by Arun Reddy | "
    "Kafka → Spark → Iceberg (MinIO) → DuckDB → dbt → Streamlit"
    "</p>",
    unsafe_allow_html=True,
)
