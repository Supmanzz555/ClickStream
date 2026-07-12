"""Streamlit dashboard showing meaningful e-commerce analytics."""

import os
import time
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st


DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "warehouse"),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
}


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def query_df(query):
    with get_conn() as conn:
        return pd.read_sql(query, conn)


st.set_page_config(page_title="Clickstream Analytics", layout="wide")
st.title("E-Commerce Clickstream Analytics")
st.markdown("Real-time pipeline: Redpanda → PySpark → PostgreSQL → dbt → Here")

placeholder = st.empty()
refresh_rate = 5

while True:
    with placeholder.container():
        try:
            metrics = query_df("SELECT * FROM public.realtime_metrics ORDER BY metric_time DESC LIMIT 1")
            sessions = query_df("""
                SELECT DATE(session_start) AS day,
                       COUNT(*) AS sessions,
                       COUNT(DISTINCT user_id) AS users,
                       COALESCE(AVG(session_duration_ms) / 1000, 0) AS avg_duration_sec,
                       SUM(purchases) AS total_purchases,
                       COALESCE(SUM(CASE WHEN purchases > 0 THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 0) AS conv_rate
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '1 hour'
                GROUP BY DATE(session_start)
            """)

            channel_df = query_df("""
                SELECT channel, COUNT(*) AS sessions,
                       SUM(purchases) AS purchases
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '1 hour'
                GROUP BY channel
            """)

            category_totals = query_df("""
                SELECT r.category, COUNT(*) AS views
                FROM public.raw_events r
                WHERE r.timestamp::timestamp > NOW() - INTERVAL '30 minutes'
                  AND r.bot = false
                  AND r.category != 'unknown'
                GROUP BY r.category
                ORDER BY views DESC
            """)

            tier_stats = query_df("""
                SELECT user_tier,
                       COUNT(*) AS sessions,
                       COALESCE(AVG(session_duration_ms) / 1000, 0) AS avg_duration_sec,
                       COALESCE(AVG(unique_pages), 0) AS avg_pages,
                       SUM(purchases) AS purchases
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '30 minutes'
                  AND user_tier IS NOT NULL
                GROUP BY user_tier
            """)

            device_stats = query_df("""
                SELECT device,
                       COUNT(*) AS sessions,
                       SUM(purchases) AS purchases
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '30 minutes'
                GROUP BY device
            """)

            hourly_traffic = query_df("""
                SELECT EXTRACT(HOUR FROM session_start)::int AS hour,
                       COUNT(*) AS sessions
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '24 hours'
                GROUP BY hour
                ORDER BY hour
            """)

            col1, col2, col3, col4, col5 = st.columns(5)
            if not metrics.empty:
                m = metrics.iloc[0]
                col1.metric("Active Users", int(m.get("active_users", 0)))
                col2.metric("Sessions (last 15m)", int(m.get("total_sessions", 0)))
                avg_dur = m.get("avg_session_duration_ms", 0)
                col3.metric("Avg Session", f"{float(avg_dur) / 1000:.1f}s" if avg_dur else "N/A")

                if not sessions.empty and sessions["total_purchases"].iloc[0] is not None:
                    conv = sessions["conv_rate"].iloc[0]
                    col4.metric("Conversion Rate", f"{conv:.1f}%")
                revenue_val = m.get("total_revenue", 0)
                col5.metric("Revenue (last 15m)", f"${float(revenue_val):.2f}" if revenue_val else "$0")
            else:
                col5.metric("Status", "Waiting for data...")

            revenue_over_time = query_df("""
                SELECT DATE(session_start) AS day,
                       SUM(revenue) AS revenue,
                       SUM(purchases) AS purchases
                FROM public.sessions
                WHERE session_start > NOW() - INTERVAL '2 hours'
                GROUP BY DATE(session_start)
                ORDER BY day
            """)

            ml_features = query_df("""
                SELECT user_id, total_events, total_sessions, total_revenue,
                       ROUND(avg_events_per_session::numeric, 1) AS avg_events_per_session,
                       ROUND(purchase_propensity::numeric, 4) AS purchase_propensity,
                       purchases, cart_adds, devices_used,
                       first_event_at, last_event_at, computed_at
                FROM public.user_features
                ORDER BY purchase_propensity DESC
                LIMIT 500
            """)

            tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs(
                ["Revenue", "Conversion Funnel", "Hourly Traffic",
                 "Segments & Channels", "Category Analysis", "ML Features"]
            )

            with tab1:
                st.subheader("Revenue Overview")
                if not revenue_over_time.empty:
                    rev_col, stats_col = st.columns([2, 1])
                    with rev_col:
                        fig = px.bar(revenue_over_time, x="day", y="revenue",
                                     labels={"day": "Time", "revenue": "Revenue ($)"},
                                     color="revenue", color_continuous_scale="Greens")
                        fig.update_layout(height=350)
                        st.plotly_chart(fig, use_container_width=True)
                    with stats_col:
                        total_rev = revenue_over_time["revenue"].sum()
                        total_purch = revenue_over_time["purchases"].sum()
                        st.metric("Total Revenue (2h)", f"${total_rev:.2f}")
                        st.metric("Total Purchases", int(total_purch))
                        if total_purch > 0:
                            st.metric("Avg Revenue/Order", f"${total_rev / total_purch:.2f}")
                else:
                    st.info("Collecting revenue data...")

            with tab6:
                st.subheader("ML Features — User Data for Model Training")
                if not ml_features.empty:
                    desc = ml_features[["purchase_propensity", "total_events",
                                        "total_sessions", "total_revenue",
                                        "avg_events_per_session"]].describe()
                    st.dataframe(desc, use_container_width=True)

                    col_a, col_b, col_c = st.columns(3)

                    with col_a:
                        fig = px.histogram(ml_features, x="purchase_propensity",
                                           nbins=30, title="Purchase Propensity Distribution",
                                           color_discrete_sequence=["#2ecc71"])
                        fig.update_layout(height=280)
                        st.plotly_chart(fig, use_container_width=True)

                    with col_b:
                        fig = px.histogram(ml_features, x="avg_events_per_session",
                                           nbins=30, title="Avg Events per Session",
                                           color_discrete_sequence=["#3498db"])
                        fig.update_layout(height=280)
                        st.plotly_chart(fig, use_container_width=True)

                    with col_c:
                        fig = px.histogram(ml_features, x="total_sessions",
                                           nbins=30, title="Total Sessions per User",
                                           color_discrete_sequence=["#9b59b6"])
                        fig.update_layout(height=280)
                        st.plotly_chart(fig, use_container_width=True)

                    st.subheader("Top Users by Purchase Propensity")
                    top = ml_features.head(10)[["user_id", "purchase_propensity",
                                                "total_sessions", "purchases",
                                                "total_revenue", "avg_events_per_session"]]
                    st.dataframe(top, use_container_width=True)

                    st.caption("Data scientists can query `user_features` table "
                               "to train models on real-time user behavior data. "
                               f"Last computed: {ml_features['computed_at'].iloc[0]}")
                else:
                    st.info("Computing ML features...")

            with tab2:
                st.subheader("Conversion Funnel")
                funnel_data = query_df("""
                    SELECT
                        (SELECT COUNT(*) FROM public.raw_events WHERE bot = false) AS page_views,
                        (SELECT COUNT(*) FROM public.raw_events WHERE action = 'add_to_cart') AS cart_adds,
                        (SELECT COUNT(*) FROM public.raw_events WHERE page LIKE '%checkout%') AS checkouts,
                        (SELECT COUNT(*) FROM public.raw_events WHERE action = 'purchase') AS purchases
                """)
                if not funnel_data.empty and funnel_data["page_views"].iloc[0] > 0:
                    f = funnel_data.iloc[0]
                    views = int(f["page_views"])
                    adds = int(f["cart_adds"])
                    checks = int(f["checkouts"])
                    buys = int(f["purchases"])
                    max_val = max(views, 1)
                    funnel_col, info_col = st.columns([2, 1])
                    with funnel_col:
                        fig = go.Figure(go.Funnel(
                            y=["Page Views", "Add to Cart", "Checkout", "Purchases"],
                            x=[views, adds, checks, buys],
                            textinfo="value+percent initial",
                        ))
                        fig.update_layout(height=400)
                        st.plotly_chart(fig, use_container_width=True)
                    with info_col:
                        st.metric("Page Views", f"{views:,}")
                        st.metric("Add to Cart Rate", f"{adds/max_val*100:.1f}%")
                        st.metric("Checkout Rate", f"{checks/max_val*100:.1f}%")
                        st.metric("Conversion Rate", f"{buys/max_val*100:.3f}%")

            with tab3:
                st.subheader("Traffic by Hour (24h)")
                if not hourly_traffic.empty:
                    fig = px.bar(hourly_traffic, x="hour", y="sessions",
                                 labels={"hour": "Hour of Day", "sessions": "Sessions"},
                                 color="sessions", color_continuous_scale="Blues")
                    fig.update_layout(height=350)
                    st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info("Gathering 24h data...")

            with tab4:
                seg_col, ch_col = st.columns(2)
                with seg_col:
                    st.subheader("User Segments")
                    if not tier_stats.empty:
                        fig = px.bar(tier_stats, x="user_tier",
                                     y=["avg_duration_sec", "avg_pages"],
                                     barmode="group",
                                     labels={"value": "Average", "variable": "Metric"})
                        fig.update_layout(height=300)
                        st.plotly_chart(fig, use_container_width=True)

                with ch_col:
                    st.subheader("Traffic by Channel")
                    if not channel_df.empty:
                        fig = px.pie(channel_df, values="sessions", names="channel", hole=0.4)
                        fig.update_layout(height=300)
                        st.plotly_chart(fig, use_container_width=True)

            with tab5:
                st.subheader("Top Categories (Last 30m)")
                if not category_totals.empty:
                    col_left, col_right = st.columns(2)
                    with col_left:
                        fig = px.bar(category_totals.head(7),
                                     x="category", y="views",
                                     color="views", color_continuous_scale="Greens")
                        fig.update_layout(height=350)
                        st.plotly_chart(fig, use_container_width=True)
                    with col_right:
                        st.subheader("Device Split")
                        if not device_stats.empty:
                            fig = px.pie(device_stats, values="sessions", names="device", hole=0.4)
                            fig.update_layout(height=300)
                            st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info("Waiting for category data...")

        except Exception as e:
            st.warning(f"Waiting for pipeline data: {e}")

    time.sleep(refresh_rate)
