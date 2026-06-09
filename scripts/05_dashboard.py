import os
import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px

st.set_page_config(page_title="Human Population Tracker", layout="wide")
st.title("🌍 Human Population Tracker")

INSIDE_DOCKER = os.path.exists("/duckdb/")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000" if INSIDE_DOCKER else "localhost:9000")


@st.cache_resource(ttl=30)
def get_duckdb_conn():
    db_path = "/duckdb/population_tracker.duckdb" if INSIDE_DOCKER else "volumes/duckdb/population_tracker.duckdb"
    
    # FIX: Add read_only=True here
    conn = duckdb.connect(db_path, read_only=True) 
    
    try:
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        conn.execute(f"SET s3_endpoint='{MINIO_ENDPOINT}';")
        conn.execute("SET s3_access_key_id='minioadmin';")
        conn.execute("SET s3_secret_access_key='minioadmin123';")
        conn.execute("SET s3_url_style='path';")
        conn.execute("SET s3_use_ssl=false;")
    except Exception as e:
        st.sidebar.warning(f"S3 HTTPFS Extension config error: {e}")
    return conn


conn = get_duckdb_conn()

st.sidebar.markdown("### Architecture")
st.sidebar.markdown("- **Kafka**: Population events")
st.sidebar.markdown("- **Flink**: 30-sec window counts")
st.sidebar.markdown("- **MinIO S3**: Data lake")
st.sidebar.markdown("- **Spark**: Batch joins + gold parquet")
st.sidebar.markdown("- **dbt**: SQL analytics into DuckDB")
st.sidebar.markdown("- **DuckDB**: Live OLAP")

tab1, tab2, tab3 = st.tabs([
    "🔴 Live Stream (Kafka → Flink → MinIO)",
    "🟠 Spark Gold Layer",
    "🟢 dbt Analytics (DuckDB)",
])

with tab1:
    try:
        df_stream = conn.execute(
            "SELECT * FROM read_json_auto('s3://population-lake/raw/stream_counts/*.json')"
        ).df()
        if not df_stream.empty:
            df_stream["window_end"] = pd.to_datetime(df_stream["window_end"])
            st.subheader("Live Window Counts (30s)")

            trend = df_stream.groupby(["window_end", "event_type"], as_index=False)["event_count"].sum()
            fig = px.line(
                trend.sort_values("window_end"),
                x="window_end",
                y="event_count",
                color="event_type",
                markers=True,
                title="Births vs Deaths Over Time",
            )
            st.plotly_chart(fig, use_container_width=True)

            st.subheader("Latest Window Events")
            st.dataframe(df_stream.sort_values(by="window_end", ascending=False).head(50), use_container_width=True)
        else:
            st.warning("No live stream data yet.")
    except Exception:
        st.info("Waiting for Flink to write windowed counts to the MinIO `population-lake` bucket...")

with tab2:
    try:
        df_gold = conn.execute(
            "SELECT * FROM read_parquet('s3://population-lake/gold/population_summary.parquet/*.parquet')"
        ).df()
        if not df_gold.empty:
            st.subheader("Spark Batch Summary (Gold Layer)")
            st.dataframe(df_gold, use_container_width=True)
        else:
            st.warning("No gold parquet files found. Run the Spark job!")
    except Exception:
        st.info("Waiting for Spark to build the `gold` parquet dataset...")

with tab3:
    try:
        df_dbt = conn.execute("SELECT * FROM fct_population_summary").df()
        if not df_dbt.empty:
            st.subheader("dbt Population Summary")

            total_births = int(df_dbt["births"].sum())
            total_deaths = int(df_dbt["deaths"].sum())
            net_change = int(df_dbt["net_change"].sum())

            col1, col2, col3 = st.columns(3)
            col1.metric("Total Births (session)", total_births)
            col2.metric("Total Deaths (session)", total_deaths)
            col3.metric("Net Change", net_change)

            fig_net = px.bar(
                df_dbt.sort_values("net_change", ascending=False),
                x="country",
                y="net_change",
                color="continent",
                title="Net Population Change by Country",
            )
            st.plotly_chart(fig_net, use_container_width=True)

            fig_stack = px.bar(
                df_dbt,
                x="country",
                y=["births", "deaths"],
                title="Births vs Deaths by Country",
                barmode="group",
            )
            st.plotly_chart(fig_stack, use_container_width=True)

            fig_scatter = px.scatter(
                df_dbt,
                x="gdp_per_capita",
                y="net_change",
                color="continent",
                size="births",
                hover_name="country",
                title="GDP vs Net Change (sized by births)",
            )
            st.plotly_chart(fig_scatter, use_container_width=True)

            st.subheader("Analytical Table")
            st.dataframe(df_dbt.sort_values(by="net_change", ascending=False), use_container_width=True)
        else:
            st.warning("Table `fct_population_summary` is empty.")
    except Exception as e:
        st.info(f"Waiting for dbt to build the models in DuckDB... ({e})")
