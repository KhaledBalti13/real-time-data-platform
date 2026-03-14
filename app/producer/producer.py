import json
import os
import time
from typing import Any, Dict, List, Optional

import requests
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "github_events_raw")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "7"))

GITHUB_USER_AGENT = os.getenv("GITHUB_USER_AGENT", "realtime-data-platform")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")

GITHUB_EVENTS_URL = "https://api.github.com/events"


def build_headers() -> Dict[str, str]:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": GITHUB_USER_AGENT,
    }
    if GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return headers


def extract_minimal(event: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "event_id": str(event.get("id")),
        "type": event.get("type"),
        "repo": (event.get("repo") or {}).get("name"),
        "actor": (event.get("actor") or {}).get("login"),
        "created_at": event.get("created_at"),
        "raw": event,
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=50,
        acks="all",
    )

    last_etag: Optional[str] = None

    print(f"[producer] publishing to {KAFKA_TOPIC} via {KAFKA_BOOTSTRAP_SERVERS}", flush=True)

    while True:
        try:
            headers = build_headers()
            if last_etag:
                headers["If-None-Match"] = last_etag

            r = requests.get(GITHUB_EVENTS_URL, headers=headers, timeout=15)

            if r.status_code == 304:
                print("[producer] no new events (304).", flush=True)
                time.sleep(POLL_SECONDS)
                continue

            if r.status_code == 403 and "X-RateLimit-Remaining" in r.headers:
                reset = r.headers.get("X-RateLimit-Reset")
                print(f"[producer] rate limited. reset={reset}", flush=True)
                time.sleep(POLL_SECONDS)
                continue

            r.raise_for_status()

            last_etag = r.headers.get("ETag") or last_etag

            data: List[Dict[str, Any]] = r.json()
            for ev in data:
                producer.send(KAFKA_TOPIC, extract_minimal(ev))

            producer.flush(timeout=10)
            print(f"[producer] fetched={len(data)} sent={len(data)}", flush=True)

        except Exception as e:
            print(f"[producer] ERROR: {e}", flush=True)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
