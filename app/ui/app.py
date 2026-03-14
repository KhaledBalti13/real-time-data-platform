import os
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

RAW_DIR = os.getenv("DATA_DIR", "/data/raw")
CLEAN_DIR = os.getenv("CLEAN_DIR", "/data/clean")
GOLD_DIR = os.getenv("GOLD_DIR", "/data/gold")
DEFAULT_MODE = os.getenv("DEFAULT_MODE", "clean").lower()


def list_parquet_files(base_dir: str) -> list[Path]:
    base = Path(base_dir)
    if not base.exists():
        return []
    return sorted(base.rglob("*.parquet"))


def latest_files(files: list[Path], n: int) -> list[Path]:
    files = sorted(files, key=lambda p: p.stat().st_mtime, reverse=True)
    return files[:n]


def read_parquets(files: list[Path]) -> pd.DataFrame:
    if not files:
        return pd.DataFrame()

    dfs = []
    for f in files:
        try:
            dfs.append(pq.read_table(str(f)).to_pandas())
        except Exception:
            continue

    if not dfs:
        return pd.DataFrame()

    return pd.concat(dfs, ignore_index=True)


def fmt_utc_from_mtime(p: Path) -> str:
    ts = p.stat().st_mtime
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


st.set_page_config(page_title="Real-time GitHub Events", layout="wide")
st.sidebar.title("Controls")

mode = st.sidebar.selectbox(
    "Dataset",
    ["raw", "clean", "gold"],
    index={"raw": 0, "clean": 1, "gold": 2}.get(DEFAULT_MODE, 1),
)

window_files = st.sidebar.slider("Window (latest parquet files)", 5, 400, 120, step=5)
auto_refresh = st.sidebar.toggle("Auto refresh (5s)", value=True)

base_dir = {"raw": RAW_DIR, "clean": CLEAN_DIR, "gold": GOLD_DIR}[mode]
st.caption(f"Data dir: `{base_dir}`")

files = list_parquet_files(base_dir)
file_count = len(files)
latest = max(files, key=lambda p: p.stat().st_mtime) if files else None
latest_time_utc = fmt_utc_from_mtime(latest) if latest else "N/A"
latest_name = latest.name if latest else "N/A"

c1, c2, c3, c4 = st.columns(4)
c1.metric("Parquet files", f"{file_count}")
c2.metric("Latest file UTC", latest_time_utc)
c3.metric("Latest file", latest_name)
c4.metric("Mode", mode)

st.divider()

use_files = latest_files(files, window_files)
df = read_parquets(use_files)

if mode in ["raw", "clean"]:
    cols = ["event_id", "type", "repo", "actor", "created_at"]
    for c in cols:
        if c not in df.columns:
            df[c] = None
    df = df[cols]

    left, right = st.columns([2, 1])

    with left:
        st.subheader("Latest events")
        if not df.empty:
            df_show = df.copy().sort_values("created_at", ascending=False, na_position="last")
            st.dataframe(df_show.head(50), use_container_width=True)
        else:
            st.info("No data found in this directory yet.")

    with right:
        st.subheader("Top repos (latest window)")
        if not df.empty:
            top = df["repo"].fillna("unknown").value_counts().head(15).reset_index()
            top.columns = ["repo", "count"]
            st.bar_chart(top.set_index("repo")["count"])
        else:
            st.info("No data to chart.")

else:
    st.subheader("Gold aggregates (events per repo and type)")
    if df.empty:
        st.info("No gold aggregates found yet. Wait for the aggregator to write /data/gold.")
    else:
        needed = ["repo", "type", "events", "partition"]
        for c in needed:
            if c not in df.columns:
                df[c] = None
        df = df[needed].sort_values("events", ascending=False, na_position="last")
        st.dataframe(df.head(100), use_container_width=True)

if auto_refresh:
    import time
    time.sleep(5)
    st.rerun()
