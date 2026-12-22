"""Check what the pipeline kept, dropped and alerted on for one run.

    python -m analysis.report --label lateness_3h --lateness 3
"""
import argparse
import json
import warnings
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd

from pipeline.db import connect

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")
ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--lateness", type=int, required=True)
    args = parser.parse_args()

    sent = pd.read_csv(ROOT / "data" / "sent_events.csv", parse_dates=["event_time"])
    conn = connect()
    hourly = pd.read_sql("SELECT * FROM hourly_pm25 WHERE run_label = %s", conn, params=(args.label,))
    alerts = pd.read_sql("SELECT * FROM alerts WHERE run_label = %s", conn, params=(args.label,))
    conn.close()

    originals = sent[sent["duplicate"] == 0]
    late = originals[originals["delay_h"] > 0]
    received = set(zip(hourly["station_id"], pd.to_datetime(hourly["window_start"])))
    originals = originals.assign(kept=[(s, t) in received for s, t in zip(originals["station_id"], originals["event_time"])])
    late_kept = originals[originals["delay_h"] > 0]

    # Wall-clock delay from the last event of a window being sent to the result being written
    # (as_unit("ms") matters: pandas 3 stores timestamps in microseconds, not nanoseconds)
    processed_ms = pd.to_datetime(hourly["processed_at"]).dt.as_unit("ms").astype("int64")
    lat_ms = processed_ms - hourly["last_sent_at"]

    by_delay = late_kept.groupby("delay_h")["kept"].mean().mul(100).round(1).to_dict()
    result = {
        "run": args.label,
        "lateness_hours": args.lateness,
        "events_sent": int(len(sent)),
        "station_hours": int(len(originals)),
        "duplicates_sent": int(sent["duplicate"].sum()),
        "duplicates_detected": int((hourly["n_events"] - 1).clip(lower=0).sum()),
        "late_events_sent": int(len(late)),
        "late_events_dropped": int((~late_kept["kept"]).sum()),
        "pct_late_dropped": round(100 * (~late_kept["kept"]).mean(), 1) if len(late) else 0.0,
        "pct_kept_by_delay_h": {int(k): v for k, v in by_delay.items()},
        "on_time_events_missing": int((~originals[originals["delay_h"] == 0]["kept"]).sum()),
        "hourly_results": int(len(hourly)),
        "alerts": int(len(alerts)),
        "stations_alerted": int(alerts["station_id"].nunique()) if len(alerts) else 0,
        "latency_p50_s": round(float(lat_ms.median()) / 1000, 1),
        "latency_p95_s": round(float(lat_ms.quantile(0.95)) / 1000, 1),
    }
    DOCS.mkdir(exist_ok=True)
    (DOCS / f"run_{args.label}.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))

    exp_path = DOCS / "experiments.csv"
    row = pd.DataFrame([{k: v for k, v in result.items() if k != "pct_kept_by_delay_h"}])
    if exp_path.exists():
        old = pd.read_csv(exp_path)
        row = pd.concat([old[old["run"] != args.label], row]).sort_values("lateness_hours")
    row.to_csv(exp_path, index=False)

    if len(alerts):
        daily = (alerts.assign(day=pd.to_datetime(alerts["window_end"]).dt.date)
                 .groupby(["day", "country"])["station_id"].nunique().unstack(fill_value=0))
        names = {"PK": "Pakistan", "IN": "India", "NP": "Nepal", "BD": "Bangladesh"}
        colors = {"PK": "#b45309", "IN": "#2563eb", "NP": "#059669", "BD": "#9ca3af"}
        fig, ax = plt.subplots(figsize=(9, 4))
        for c in daily.columns:
            ax.plot(pd.to_datetime(daily.index), daily[c], linewidth=1.8,
                    color=colors.get(c, "#111827"), label=names.get(c, c))
        ax.legend(frameon=False)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
        ax.set_ylabel("Stations in alert (24-h PM2.5 > 150)")
        ax.set_xlabel("")
        ax.set_title(f"Stations raising severe-smog alerts per day, November 2025 ({args.label})")
        ax.spines[["top", "right"]].set_visible(False)
        fig.tight_layout()
        fig.savefig(DOCS / f"alerts_per_day_{args.label}.png", dpi=150)

    exp = pd.read_csv(exp_path)
    if len(exp) > 1:
        fig, ax1 = plt.subplots(figsize=(7, 4))
        ax1.plot(exp["lateness_hours"], exp["pct_late_dropped"], marker="o", color="#b45309")
        ax1.set_xlabel("How long the pipeline waits for late events (hours)")
        ax1.set_ylabel("Late events dropped (%)", color="#b45309")
        ax2 = ax1.twinx()
        ax2.plot(exp["lateness_hours"], exp["latency_p50_s"], marker="s", color="#2563eb")
        ax2.set_ylabel("Median delay to result (seconds)", color="#2563eb")
        ax1.set_title("The trade-off: completeness vs speed")
        fig.tight_layout()
        fig.savefig(DOCS / "lateness_tradeoff.png", dpi=150)


if __name__ == "__main__":
    main()
