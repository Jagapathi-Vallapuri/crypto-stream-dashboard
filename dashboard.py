import os
import time

import altair as alt
import pandas as pd
import streamlit as st

DEFAULT_DATA_DIR = os.path.join(os.getcwd(), ".output", "crypto_agg")
DATA_DIR = os.environ.get("DASHBOARD_DATA_DIR", DEFAULT_DATA_DIR)
REFRESH_SECONDS = int(os.environ.get("DASHBOARD_REFRESH_SECONDS", "5"))

st.set_page_config(page_title="Crypto Stream Dashboard", layout="wide")

st.title("Crypto Stream Dashboard")
st.caption(
    "Spark writes windowed aggregates to Parquet; this dashboard polls the latest output."
)

if "last_good_df" not in st.session_state:
    st.session_state["last_good_df"] = pd.DataFrame()

with st.sidebar:
    st.header("Settings")
    st.write(f"Data dir: `{DATA_DIR}`")
    refresh = st.number_input(
        "Refresh (seconds)", min_value=1, max_value=60, value=REFRESH_SECONDS, step=1
    )

    metric = st.selectbox(
        "Chart metric",
        options=[
            "avg_price",
            "last_price",
            "return_pct",
            "stddev_price",
            "avg_spread",
            "tick_count",
        ],
        index=0,
    )

    normalize_prices = st.checkbox(
        "Normalize price metrics (%)",
        value=True,
        help="For price metrics, plot % change from the first point per symbol to make small moves visible.",
    )


def load_latest_aggregates(data_dir: str) -> pd.DataFrame:
    if not os.path.exists(data_dir):
        return pd.DataFrame()

    # Spark writes by overwriting the output directory, so there can be a brief
    # moment where readers see an incomplete/empty dataset. Retry a few times.
    last_exc: Exception | None = None
    for _ in range(3):
        try:
            df = pd.read_parquet(data_dir)
            last_exc = None
            break
        except Exception as exc:
            last_exc = exc
            time.sleep(0.25)
    else:
        df = pd.DataFrame()

    if last_exc is not None and df.empty:
        return pd.DataFrame()

    if df.empty:
        return df

    if "window_start" in df.columns:
        df["window_start"] = pd.to_datetime(df["window_start"], errors="coerce")
    if "window_end" in df.columns:
        df["window_end"] = pd.to_datetime(df["window_end"], errors="coerce")

    # Backward compatible: Spark may write a `window` struct column (start/end)
    if "window_end" not in df.columns and "window" in df.columns:
        sample = df.loc[df.index[0], "window"]
        if isinstance(sample, dict) and "start" in sample and "end" in sample:
            # Spark often encodes timestamps as epoch-nanos in Parquet when read by pandas
            df["window_start"] = pd.to_datetime(
                df["window"].apply(lambda w: w.get("start")), unit="ns", errors="coerce"
            )
            df["window_end"] = pd.to_datetime(
                df["window"].apply(lambda w: w.get("end")), unit="ns", errors="coerce"
            )

    # Prefer sorting by window_end if available
    sort_cols = [c for c in ["window_end", "window_start"] if c in df.columns]
    if sort_cols:
        df = df.sort_values(sort_cols)

    return df


placeholder = st.empty()

df = load_latest_aggregates(DATA_DIR)

if df.empty and not st.session_state["last_good_df"].empty:
    st.warning("Latest Parquet snapshot is temporarily unavailable; showing last good data.")
    df = st.session_state["last_good_df"]
elif not df.empty:
    st.session_state["last_good_df"] = df

with placeholder.container():
    if df.empty:
        st.info(
            "No aggregate data found yet. Start Spark (`crypto_proces.py`) and ensure it is writing to the output directory."
        )
    else:
        st.subheader("Latest window per symbol")
        sort_col = "window_end" if "window_end" in df.columns else None
        if sort_col:
            latest = df.sort_values(["symbol", sort_col]).groupby("symbol", as_index=False).tail(1)
        else:
            latest = df.groupby("symbol", as_index=False).tail(1)

        cols = [
            c
            for c in [
                "symbol",
                "window_start",
                "window_end",
                "tick_count",
                "avg_price",
                "last_price",
                "min_price",
                "max_price",
                "stddev_price",
                "median_price",
                "avg_spread",
                "return_pct",
            ]
            if c in latest.columns
        ]
        st.dataframe(latest[cols], use_container_width=True)

        st.subheader(f"{metric} over time")
        if "window_end" in df.columns and metric in df.columns:
            chart_df = df[["window_end", "symbol", metric]].dropna().copy()
            chart_df = chart_df.sort_values(["symbol", "window_end"])

            metric_col = metric
            if normalize_prices and metric in {"avg_price", "last_price"}:
                # % change from first point per symbol
                first_vals = chart_df.groupby("symbol")[metric].transform("first")
                chart_df["metric_norm"] = ((chart_df[metric] / first_vals) - 1.0) * 100.0
                metric_col = "metric_norm"

            y_title = metric_col
            y = alt.Y(f"{metric_col}:Q", title=y_title, scale=alt.Scale(zero=False))
            chart = (
                alt.Chart(chart_df)
                .mark_line()
                .encode(
                    x=alt.X("window_end:T", title="window_end"),
                    y=y,
                    color=alt.Color("symbol:N"),
                    tooltip=["window_end:T", "symbol:N", alt.Tooltip(metric_col + ":Q")],
                )
            )
            st.altair_chart(chart, use_container_width=True)
        else:
            st.warning(
                "Window timestamps not available for charting yet, or the selected metric is missing."
            )


# Auto-refresh without requiring a manual browser reload
time.sleep(int(refresh))
try:
    st.rerun()
except Exception:
    st.experimental_rerun()
