"""Run one full experiment: fresh topic -> start Flink job -> replay stream -> wait -> report.

    python -m pipeline.run_experiment --lateness 3
    python -m pipeline.run_experiment --lateness 1
    python -m pipeline.run_experiment --lateness 6

Each run uses the same data (same random seed), so runs differ only in how long the
pipeline waits for late events. Results are appended to docs/experiments.csv.
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path

import requests
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import UnknownTopicOrPartitionError

from pipeline.db import connect

ROOT = Path(__file__).resolve().parent.parent
FLINK = "http://127.0.0.1:8081"
KAFKA = "127.0.0.1:29092"


def kafka_admin() -> KafkaAdminClient:
    """Kafka takes 10-30 s to start after `docker compose up`, so retry for up to 2 minutes."""
    for attempt in range(24):
        try:
            return KafkaAdminClient(bootstrap_servers=KAFKA, request_timeout_ms=10000)
        except Exception:
            print(f"  waiting for Kafka... ({attempt + 1})")
            time.sleep(5)
    raise RuntimeError("Kafka did not start; check `docker compose logs kafka`")


def reset_topics() -> None:
    admin = kafka_admin()
    for topic in ["pm25_readings", "pm25_alerts"]:
        try:
            admin.delete_topics([topic])
        except UnknownTopicOrPartitionError:
            pass
    time.sleep(3)
    admin.create_topics([NewTopic("pm25_readings", 3, 1), NewTopic("pm25_alerts", 3, 1)])
    admin.close()


def submit_job(lateness: int, label: str) -> None:
    template = (ROOT / "sql" / "pipeline.sql.template").read_text()
    sql = template.replace("{{LATENESS_HOURS}}", str(lateness)).replace("{{RUN_LABEL}}", label)
    out = ROOT / "sql" / "rendered" / f"{label}.sql"
    out.parent.mkdir(exist_ok=True)
    out.write_text(sql)
    result = subprocess.run(["docker", "compose", "exec", "-T", "jobmanager", "./bin/sql-client.sh",
                             "-f", f"/opt/sql/rendered/{label}.sql"], cwd=ROOT, capture_output=True, text=True)
    print(result.stdout[-3000:])
    if "[ERROR]" in result.stdout or result.returncode != 0:
        print(result.stderr[-2000:])
        sys.exit("Flink rejected the SQL job; nothing was replayed.")
    time.sleep(5)
    if not running_jobs():
        sys.exit("The Flink job is not running; check http://127.0.0.1:8081")


def running_jobs() -> list[str]:
    jobs = requests.get(f"{FLINK}/jobs", timeout=10).json()["jobs"]
    return [j["id"] for j in jobs if j["status"] == "RUNNING"]


def cancel_all() -> None:
    for job in running_jobs():
        requests.patch(f"{FLINK}/jobs/{job}?mode=cancel", timeout=10)


def wait_until_stable(label: str, quiet_seconds: int = 30) -> None:
    conn = connect()
    last, still = -1, 0
    while still < quiet_seconds:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM hourly_pm25 WHERE run_label = %s", (label,))
            n = cur.fetchone()[0]
        still = still + 5 if n == last else 0
        last = n
        print(f"  {n:,} hourly results so far")
        time.sleep(5)
    conn.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lateness", type=int, required=True, help="hours to wait for late events")
    parser.add_argument("--speed", type=float, default=6.0)
    args = parser.parse_args()
    label = f"lateness_{args.lateness}h"

    print("Cancelling old jobs, clearing old results, resetting topics...")
    cancel_all()
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute("DELETE FROM hourly_pm25 WHERE run_label = %s", (label,))
        cur.execute("DELETE FROM alerts WHERE run_label = %s", (label,))
    conn.close()
    reset_topics()

    print(f"Starting Flink job ({label})...")
    submit_job(args.lateness, label)
    time.sleep(10)
    print("Replaying the stream...")
    subprocess.run([sys.executable, "-m", "producer.replay", "--speed", str(args.speed)], cwd=ROOT, check=True)
    print("Waiting for Flink to finish processing...")
    wait_until_stable(label)
    cancel_all()
    subprocess.run([sys.executable, "-m", "analysis.report", "--label", label, "--lateness", str(args.lateness)],
                   cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
