import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "github_events_raw")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "github-events-consumer")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "latest")

OUT_DIR = os.getenv("OUT_DIR", "/data/raw")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "30"))
FLUSH_SECONDS = int(os.getenv("FLUSH_SECONDS", "30"))

COLS = ["event_id", "type", "repo", "actor", "created_at"]


def ensure_dir(p: str) -> None:
    os.makedirs(p, exist_ok=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def partition_dir(base: str, dt: datetime) -> str:
    d = dt.strftime("%Y-%m-%d")
    h = dt.strftime("%H")
    return os.path.join(base, f"dt={d}", f"hour={h}")


def write_parquet(rows: List[Dict[str, Any]], out_base: str) -> str:
    dt = now_utc()
    out_dir = partition_dir(out_base, dt)
    ensure_dir(out_dir)

    ts = dt.strftime("%Y%m%dT%H%M%S")
    suffix = f"{int(time.time() * 1_000_000) % 1_000_000:06d}"
    out_path = os.path.join(out_dir, f"part-{ts}-{suffix}.parquet")

    df = pd.DataFrame(rows)
    for c in COLS:
        if c not in df.columns:
            df[c] = None
    df = df[COLS]

    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, out_path, compression="snappy")
    return out_path


def main() -> None:
    ensure_dir(OUT_DIR)

    print(
        f"[consumer] reading {KAFKA_TOPIC} -> {OUT_DIR} (batch={BATCH_SIZE}, flush={FLUSH_SECONDS}s, offset={AUTO_OFFSET_RESET}, group={KAFKA_GROUP_ID})",
        flush=True,
    )

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset=AUTO_OFFSET_RESET,
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        api_version_auto_timeout_ms=5000,
    )

    batch: List[Dict[str, Any]] = []
    last_flush = time.time()

    while True:
        msg_pack = consumer.poll(timeout_ms=1000, max_records=200)

        for _, msgs in msg_pack.items():
            for m in msgs:
                v = m.value
                batch.append({k: v.get(k) for k in COLS})

        should_flush = (len(batch) >= BATCH_SIZE) or (time.time() - last_flush >= FLUSH_SECONDS)

        if should_flush and batch:
            out_path = write_parquet(batch, OUT_DIR)
            print(f"[consumer] wrote {len(batch)} rows -> {out_path}", flush=True)
            batch.clear()
            last_flush = time.time()


if __name__ == "__main__":
    main()
