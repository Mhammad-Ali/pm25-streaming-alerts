"""Replay real hourly PM2.5 readings from the Spark data lake as a live Kafka stream.

    python -m producer.replay --speed 6

One event per station per hour, in time order. --speed is simulated hours per second.
To test the pipeline, a share of events is sent twice (duplicates) and a share is held
back and sent 1-8 simulated hours late (out of order). Every event sent is logged to
data/sent_events.csv so the report can check what the pipeline kept and dropped.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import time
from collections import defaultdict
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LAKE = ROOT.parent / "south-asia-air-quality-lake" / "data" / "silver" / "hourly"
TOPIC = "pm25_readings"
LATE_DELAYS_H = [1, 2, 4, 8]


def load_events(lake: Path, start: str, end: str) -> pd.DataFrame:
    dataset = ds.dataset(str(lake), format="parquet", partitioning="hive")
    table = dataset.to_table(
        columns=["location_id", "name", "country", "hour_utc", "value", "parameter"],
        filter=(ds.field("parameter") == "pm25"),
    )
    df = table.to_pandas()
    df["hour_utc"] = pd.to_datetime(df["hour_utc"], utc=True)
    df = df[(df["hour_utc"] >= start) & (df["hour_utc"] < end)]
    # Several PM2.5 sensors at one station -> one station-hour value
    df = (df.groupby(["location_id", "name", "country", "hour_utc"], as_index=False)["value"].mean()
            .sort_values("hour_utc"))
    return df


def schedule(df: pd.DataFrame, p_late: float, p_dup: float, seed: int = 42):
    """Return {send_hour: [(row, delay_h, is_duplicate), ...]} in simulated time."""
    rng = random.Random(seed)
    plan = defaultdict(list)
    for row in df.itertuples(index=False):
        delay = rng.choice(LATE_DELAYS_H) if rng.random() < p_late else 0
        send_at = row.hour_utc + pd.Timedelta(hours=delay)
        plan[send_at].append((row, delay, False))
        if rng.random() < p_dup:
            plan[send_at].append((row, delay, True))
    return plan


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, default=DEFAULT_LAKE)
    parser.add_argument("--start", default="2025-11-01")
    parser.add_argument("--end", default="2025-12-01")
    parser.add_argument("--speed", type=float, default=6.0, help="simulated hours per second")
    parser.add_argument("--late", type=float, default=0.05, help="share of events sent late")
    parser.add_argument("--dup", type=float, default=0.02, help="share of events sent twice")
    parser.add_argument("--bootstrap", default="127.0.0.1:29092")
    args = parser.parse_args()

    df = load_events(args.lake, args.start, args.end)
    print(f"{len(df):,} station-hours from {df['location_id'].nunique()} stations, {args.start} to {args.end}")
    plan = schedule(df, args.late, args.dup)

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=20,
                             key_serializer=lambda k: str(k).encode(),
                             value_serializer=lambda v: json.dumps(v).encode())
    log_path = ROOT / "data" / "sent_events.csv"
    log_path.parent.mkdir(exist_ok=True)
    sent = 0
    with open(log_path, "w", newline="") as f:
        log = csv.writer(f)
        log.writerow(["station_id", "event_time", "delay_h", "duplicate"])
        for send_hour in sorted(plan):
            tick = time.time()
            for row, delay, dup in plan[send_hour]:
                event_time = row.hour_utc.strftime("%Y-%m-%dT%H:%M:%S")
                producer.send(TOPIC, key=row.location_id, value={
                    "station_id": int(row.location_id), "station": row.name, "country": row.country,
                    "event_time": event_time, "pm25": round(float(row.value), 2),
                    "sent_at": int(time.time() * 1000),
                })
                log.writerow([row.location_id, event_time, delay, int(dup)])
                sent += 1
            producer.flush()
            time.sleep(max(0.0, 1 / args.speed - (time.time() - tick)))
        # End-of-stream markers, one per partition, far in the future: they move the
        # watermark forward so Flink closes the last windows.
        last = max(plan) + pd.Timedelta(days=3)
        for p in range(3):
            producer.send(TOPIC, partition=p, key=-1, value={
                "station_id": -1, "station": "end", "country": "", "pm25": 0.0,
                "event_time": last.strftime("%Y-%m-%dT%H:%M:%S"), "sent_at": int(time.time() * 1000)})
        producer.flush()
    print(f"Sent {sent:,} events; log written to {log_path}")


if __name__ == "__main__":
    main()
