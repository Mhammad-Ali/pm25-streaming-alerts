# PM2.5 Streaming Alerts with Kafka and Flink

A streaming pipeline that raises a **severe-smog alert** when a monitoring station's 24-hour average PM2.5 goes above **150 µg/m³** (10× the WHO 24-hour guideline). Hourly readings from **933 stations** in Pakistan, India, Nepal and Bangladesh flow through **Kafka**, and **Flink SQL** computes hourly and rolling 24-hour averages and writes results and alerts to **PostgreSQL** and back to Kafka.

The stream is a replay of real data from November 2025, taken from my [South Asia air quality data lake](https://github.com/Mhammad-Ali/south-asia-air-quality-lake). To test the pipeline honestly, the replay adds **late, out-of-order readings** (5%) and **duplicates** (2%) on purpose, and logs every event it sends so the results can be checked against ground truth.

**The main finding:** waiting longer for late data keeps more readings but makes alerts slower, and for 24-hour smog alerts the extra waiting is barely worth it. Waiting 1 hour instead of 6 dropped **2.4× more late readings**, yet changed the alerts by only **1.2%**, and they arrived about **5 hours sooner** in stream time.

## Architecture

```mermaid
flowchart LR
    L[(Data lake<br/>silver Parquet)] --> P[replay.py<br/>Python producer<br/>+5% late, +2% duplicates]
    P --> K1[[Kafka topic<br/>pm25_readings]]
    K1 --> F1[Flink SQL<br/>1-hour tumbling window<br/>watermark = lateness]
    F1 --> PG1[(PostgreSQL<br/>hourly_pm25)]
    F1 --> F2[Flink SQL<br/>24-hour window,<br/>sliding every hour]
    F2 -->|24-h avg > 150 and<br/>at least 18 of 24 hours| PG2[(PostgreSQL<br/>alerts)]
    F2 --> K2[[Kafka topic<br/>pm25_alerts]]
```

Everything runs in Docker: Kafka 3.8 in KRaft mode (no ZooKeeper), Flink 1.20 with the Kafka and JDBC connectors, and PostgreSQL 16.

The job as Flink ran it, during the 1-hour experiment:

![Flink job graph](docs/flink_job_graph.png)

The source pre-aggregates each hour locally, the hourly results go to PostgreSQL, and the 24-hour window is built on top of the hourly window (a cascaded window). Alerts go to two sinks at once: PostgreSQL, and a Kafka topic that another service could react to. Every operator showed **0% backpressure** and was busy only **2–5%** of the time at about 4,000 events per second.

## How the pipeline handles messy data

| Problem | How it is handled |
|---|---|
| **Late, out-of-order readings** | A watermark tells Flink how long to wait for late data (the *lateness*). A window stays open until the watermark passes its end; readings that arrive later are dropped. |
| **Duplicates** | A duplicate carries the same value, so it does not change the hourly average. Each result also records how many events it received, so a count above 1 flags a duplicate. |
| **Missing hours** | An alert needs at least 18 of the 24 hours, so a station with a gap cannot trigger an alert from a few readings. |

## The experiment

The same stream (same random seed, same 477,570 events) was replayed three times, changing only how long Flink waits for late readings: **1, 3 and 6 hours**. Late readings were delayed by 1, 2, 4 or 8 hours. Because the producer logs every event, each run can be checked against exactly what was sent.

| Lateness setting | Late readings dropped | Duplicates detected | Alert-hours | Stations alerted | Median delay to result |
|---|---|---|---|---|---|
| 1 hour | 11,409 of 23,261 (49.0%) | 9,055 of 9,265 | 103,252 | 394 | 0.5 s (≈ 3.0 h) |
| 3 hours | 5,642 (24.3%) | 9,163 | 104,328 | 394 | 0.8 s (≈ 4.8 h) |
| 6 hours | 4,738 (20.4%) | 9,183 | 104,553 | 393 | 1.4 s (≈ 8.4 h) |

The replay runs at 6 simulated hours per real second, so the delay in brackets is what it would be in a live deployment. **No on-time reading was lost in any run.**

![The trade-off](docs/lateness_tradeoff.png)

Share of late readings kept, by how late they were:

| Lateness setting | 1 h late | 2 h late | 4 h late | 8 h late |
|---|---|---|---|---|
| 1 hour | 100% | 100% | 0.2% | 0.2% |
| 3 hours | 100% | 100% | 100% | 0.6% |
| 6 hours | 100% | 100% | 100% | 16.5% |

### What the results show

- **The watermark works as designed, with about one hour of extra tolerance.** A reading is kept if it is late by up to roughly *lateness + 1 hour*: the 1-hour setting still kept every 2-hour-late reading. The extra hour comes from the 1-hour window itself, since a window only closes once the watermark passes its end.
- **Going from 1 to 3 hours halves the dropped readings; going from 3 to 6 barely helps.** At 3 hours, the only readings left to drop are the 8-hour-late ones, and 6 hours is still not enough for those. The extra 3.6 hours of delay buys a 3.9-point improvement.
- **The alerts hardly change.** A 24-hour average over 18–24 readings is robust to losing a few of them, so the 1-hour setting raised only 1.2% fewer alert-hours than the 6-hour one, from the same 393–394 stations. For this use, **a short wait is the better choice**: people get warned hours earlier, at almost no cost in accuracy.
- **Duplicates were caught 98–99% of the time.** The missed ones were copies of late readings that were dropped anyway.
- **The 16.5% of 8-hour-late readings kept at 6 hours** is a side effect of the replay speed. Flink updates its watermark periodically (every 200 ms by default), and at 6 simulated hours per second that is about 1.2 hours of stream time, so some readings slip in before the watermark catches up. A real stream at real speed would not show this.

### What the alerts look like

![Stations in alert per day](docs/alerts_per_day_lateness_3h.png)

Pakistan's alerts climb through November 2025 and peak at about **165 stations in alert on one day** in the last week of the month. India stays around 75–90 stations for most of the month, while Nepal and Bangladesh have very few stations reporting.

## Lessons learned

- **Name your windows.** Building a 24-hour window on top of an hourly one failed at first because both produced columns called `window_start`. Renaming the hourly columns (`hour_start`, `hour_time`) fixed it, and it is the standard way to chain windows in Flink SQL.
- **Fail fast.** The first failed run still replayed two minutes of data into a pipeline that was not running. The runner now stops if Flink rejects the SQL or the job is not running.
- **`localhost` is not always 127.0.0.1.** On macOS, `localhost` can resolve to IPv6 first, while the containers listen on 127.0.0.1 only. Every client now connects to 127.0.0.1, and the runner waits for Kafka to start instead of failing.
- **Check the units of time.** The first latency figure was minus 57 years: pandas 3 stores timestamps in microseconds, not nanoseconds. A number that impossible is easy to catch; quieter unit bugs are worse.
- **Log the ground truth.** Because the producer writes every event it sends to a CSV, each run can be checked event by event. That is what makes the drop rates above exact, not estimates.

## Limitations

- **A replay, not a live feed.** The data is real, but the lateness and duplicates are simulated with a fixed pattern (delays of 1, 2, 4 or 8 hours). Real sensor networks have their own patterns, such as long outages after power cuts.
- **The replay is compressed** to 6 hours per second, which adds the watermark side effect described above. Latency is reported in both real and stream time for that reason.
- **One machine, parallelism 1.** The pipeline ran on a laptop with one task manager. It used under 5% of its capacity, but I have not tested it on a cluster or at higher event rates.
- **No exactly-once delivery to PostgreSQL.** The JDBC sink appends rows. If Flink restarted mid-run, some results could be written twice. Upserts on a primary key would fix that.

## How to run it

Requirements: Docker, Python 3.11+, and the silver layer of the [data lake project](https://github.com/Mhammad-Ali/south-asia-air-quality-lake) in a sibling folder.

```bash
docker compose up -d --build
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m pipeline.run_experiment --lateness 3
```

Each run takes about 5 minutes: it resets the Kafka topics, submits the Flink SQL job, replays November 2025, waits until Flink has finished, then writes a report to `docs/`. Repeat with `--lateness 1` and `--lateness 6` to reproduce the comparison. The Flink dashboard is at http://127.0.0.1:8081.

## Project structure

```
docker-compose.yml          Kafka, Flink jobmanager + taskmanager, PostgreSQL
flink/Dockerfile            Flink 1.20 with Kafka and JDBC connectors
postgres/01_tables.sql      result tables
producer/replay.py          replays the lake as a stream, adds late and duplicate events
sql/pipeline.sql.template   Flink SQL job (lateness filled in per run)
pipeline/run_experiment.py  one full experiment, end to end
analysis/report.py          checks results against what was sent; charts
docs/                       results, charts and the Flink job graph
```

## Data source

PM2.5 readings from [OpenAQ](https://openaq.org), cleaned in the data lake project.
