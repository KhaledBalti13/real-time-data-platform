import os
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

RAW_DIR = os.getenv("RAW_DIR", "/data/raw")
CLEAN_DIR = os.getenv("CLEAN_DIR", "/data/clean")
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", "60"))

STATE_PATH = os.path.join(CLEAN_DIR, "_state.json")

BASE_COLS = ["event_id", "type", "repo", "actor", "created_at"]


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_state() -> dict:
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"processed_files": {}, "updated_at": utc_now_iso()}


def save_state(state: dict) -> None:
    state["updated_at"] = utc_now_iso()
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    os.replace(tmp, STATE_PATH)


def list_raw_parquets() -> list[str]:
    base = Path(RAW_DIR)
    return sorted([str(p) for p in base.rglob("*.parquet")])


def raw_to_clean_path(raw_file: str) -> str:
    rel = os.path.relpath(raw_file, RAW_DIR)
    rel_dir = os.path.dirname(rel)
    raw_name = os.path.basename(raw_file)

    clean_dir = os.path.join(CLEAN_DIR, rel_dir)
    ensure_dir(clean_dir)

    out_name = raw_name.replace("part-", "clean-")
    return os.path.join(clean_dir, out_name)


def split_repo(df: pd.DataFrame) -> pd.DataFrame:
    owner = df["repo"].fillna("").astype("string").str.split("/", n=1, expand=True)
    if owner.shape[1] == 2:
        df["repo_owner"] = owner[0].replace("", None)
        df["repo_name"] = owner[1].replace("", None)
    else:
        df["repo_owner"] = None
        df["repo_name"] = None
    return df


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    for c in BASE_COLS:
        if c not in df.columns:
            df[c] = None

    df = df[BASE_COLS].copy()

    for c in BASE_COLS:
        df[c] = df[c].astype("string")

    ts = pd.to_datetime(df["created_at"], errors="coerce", utc=True)
    df["created_at_ts"] = ts
    df["event_date"] = ts.dt.strftime("%Y-%m-%d")
    df["event_hour"] = ts.dt.hour.astype("Int32")

    df = split_repo(df)
    df = df.drop_duplicates(subset=["event_id"], keep="last")
    return df


def process_one(raw_file: str, state: dict) -> bool:
    processed = state["processed_files"]
    if raw_file in processed:
        return False

    try:
        table = pq.read_table(raw_file)
        df = table.to_pandas()
        df_clean = normalize_df(df)

        out_path = raw_to_clean_path(raw_file)
        out_table = pa.Table.from_pandas(df_clean, preserve_index=False)
        pq.write_table(out_table, out_path, compression="snappy")

        processed[raw_file] = {
            "clean_file": out_path,
            "rows_in": int(len(df)),
            "rows_out": int(len(df_clean)),
            "processed_at": utc_now_iso(),
        }
        save_state(state)

        print(f"[cleaner] {raw_file} -> {out_path} (in={len(df)} out={len(df_clean)})", flush=True)
        return True

    except Exception as e:
        print(f"[cleaner] ERROR processing {raw_file}: {e}", flush=True)
        return False


def main() -> None:
    ensure_dir(CLEAN_DIR)
    state = load_state()

    print(f"[cleaner] watching RAW_DIR={RAW_DIR} -> CLEAN_DIR={CLEAN_DIR} every {INTERVAL_SECONDS}s", flush=True)

    while True:
        raw_files = list_raw_parquets()
        did_work = False

        for f in raw_files:
            did_work = process_one(f, state) or did_work

        if not did_work:
            print("[cleaner] no new raw files. sleeping...", flush=True)

        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
