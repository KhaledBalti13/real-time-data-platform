import os
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

CLEAN_DIR = os.getenv("CLEAN_DIR", "/data/clean")
GOLD_DIR = os.getenv("GOLD_DIR", "/data/gold")
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", "60"))

STATE_PATH = os.path.join(GOLD_DIR, "_state.json")


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_state() -> dict:
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"processed_partitions": {}, "updated_at": utc_now_iso()}


def save_state(state: dict) -> None:
    state["updated_at"] = utc_now_iso()
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    os.replace(tmp, STATE_PATH)


def list_clean_files() -> list[Path]:
    base = Path(CLEAN_DIR)
    return sorted(base.rglob("*.parquet"))


def partition_from_path(p: Path) -> str:
    parts = p.parts
    dt_part = next((x for x in parts if x.startswith("dt=")), None)
    hour_part = next((x for x in parts if x.startswith("hour=")), None)
    if not dt_part or not hour_part:
        return "unknown"
    return f"{dt_part}/{hour_part}"


def gold_path_for_partition(partition: str) -> str:
    out_dir = os.path.join(GOLD_DIR, partition)
    ensure_dir(out_dir)
    return os.path.join(out_dir, "agg.parquet")


def aggregate_partition(files: list[Path], partition: str) -> pd.DataFrame:
    dfs = []
    for f in files:
        try:
            dfs.append(pq.read_table(str(f)).to_pandas())
        except Exception:
            continue

    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)
    if "repo" not in df.columns:
        df["repo"] = None
    if "type" not in df.columns:
        df["type"] = None

    out = (
        df.assign(repo=df["repo"].fillna("unknown"), type=df["type"].fillna("unknown"))
        .groupby(["repo", "type"], as_index=False)
        .size()
        .rename(columns={"size": "events"})
        .sort_values("events", ascending=False)
    )
    out["partition"] = partition
    return out


def main() -> None:
    ensure_dir(GOLD_DIR)
    state = load_state()

    print(f"[aggregator] watching CLEAN_DIR={CLEAN_DIR} -> GOLD_DIR={GOLD_DIR} every {INTERVAL_SECONDS}s", flush=True)

    while True:
        files = list_clean_files()
        buckets = {}
        for f in files:
            part = partition_from_path(f)
            buckets.setdefault(part, []).append(f)

        did_work = False
        for part, part_files in buckets.items():
            if part == "unknown":
                continue

            latest_mtime = max(p.stat().st_mtime for p in part_files)
            prev = state["processed_partitions"].get(part, {}).get("latest_mtime", 0)
            if latest_mtime <= prev:
                continue

            df_agg = aggregate_partition(part_files, part)
            if df_agg.empty:
                continue

            out_path = gold_path_for_partition(part)
            table = pa.Table.from_pandas(df_agg, preserve_index=False)
            pq.write_table(table, out_path, compression="snappy")

            state["processed_partitions"][part] = {
                "latest_mtime": float(latest_mtime),
                "files": int(len(part_files)),
                "rows": int(len(df_agg)),
                "written_at": utc_now_iso(),
                "gold_file": out_path,
            }
            save_state(state)

            print(f"[aggregator] {part} -> {out_path} (files={len(part_files)} rows={len(df_agg)})", flush=True)
            did_work = True

        if not did_work:
            print("[aggregator] no new partitions. sleeping...", flush=True)

        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
