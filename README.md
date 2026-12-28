<p align="center">
  <img src="docs/assets/banner.svg" alt="IoT Data Analysis pipeline banner" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/actions/workflows/ci.yml">
    <img src="https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/actions/workflows/ci.yml/badge.svg" alt="CI" />
  </a>
  <a href="https://www.python.org/downloads/">
    <img src="https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white" alt="Python 3.10+" />
  </a>
  <a href="https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v1.0.0">
    <img src="https://img.shields.io/badge/release-v1.0.0-0B6E4F" alt="Release v1.0.0" />
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT License" />
  </a>
  <a href="https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v0.1.0-archive">
    <img src="https://img.shields.io/badge/archive-original%20submission-6E7781" alt="Original submission archive" />
  </a>
</p>

<p align="center">
  Generate a year of IoT sensor readings, run Monday-window batch analytics,<br/>
  and replay a 30-second snapshot stream — on a laptop, with Dask and Parquet.
</p>

---

## Why this repository exists

This project is the data plane for an IoT monitoring platform: synthetic historical readings, out-of-core batch analysis, and a clocked stream replay. The full-year workload is sized for **60 GB+** of sensor data and is designed to run on a machine with **16 GB RAM**.

The packaged demo runs the same modules on a small dataset, so the pipeline can be reviewed in a few minutes.

| Stage | What it does | Output |
| --- | --- | --- |
| **Generate** | 2,021 sensors, Gaussian values, nanosecond timestamps | `data/*.parquet` |
| **Batch** | Non-holiday Mondays, 09:30–12:30 UK, 10-minute mean/std | `outputs/batch/` |
| **Stream** | Replay the first 5 days and snapshot every sensor every 30s | `outputs/stream/` |

<p align="center">
  <img src="docs/assets/batch-flow.svg" alt="Animated Monday batch analytics flow" width="100%" />
</p>

<p align="center">
  <img src="docs/assets/stream-flow.svg" alt="Animated streaming snapshot flow" width="100%" />
</p>

The original assignment brief, source layout, and generated dumps are preserved in the [archive release](https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v0.1.0-archive). The working brief for this branch is [`docs/assignment.pdf`](docs/assignment.pdf).

## Pipeline

<p align="center">
  <img src="docs/assets/pipeline-flow.svg" alt="Animated flow from generation to Parquet, batch analytics, and streaming snapshots" width="920" />
</p>

```mermaid
flowchart LR
    subgraph ingest [Generation]
        S[Sensors field_0 .. field_2020] --> G[Dask delayed tasks]
        G --> P[(Parquet dataset)]
    end

    subgraph analytics [Historical analysis]
        P --> F[UK Monday windows]
        F --> A[10-minute mean and std]
        F --> V[Product mean plots]
    end

    subgraph live [Stream replay]
        P --> R[First 5 days]
        R --> K[Latest value per sensor]
        K --> N[Snapshot every 30s]
    end
```

```mermaid
sequenceDiagram
    participant CLI as iot-analytics
    participant Gen as Generation
    participant Disk as Parquet
    participant Batch as Batch analytics
    participant Stream as Stream replay

    CLI->>Gen: generate --year 2020 --sensors 2021
    Gen->>Disk: write partitioned readings
    CLI->>Batch: batch
    Disk-->>Batch: lazy Monday filters
    Batch-->>CLI: tables and plots
    CLI->>Stream: stream --days 5
    Disk-->>Stream: first five days
    Stream-->>CLI: snapshot CSVs
```

## Quick start

```bash
git clone https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis.git
cd IOT-Data-Analysis
./setup.sh
source .venv/bin/activate
iot-analytics demo
```

The demo writes a 14-day, 12-sensor dataset and then runs batch analytics plus a short snapshot replay:

```text
data/demo/
outputs/demo/batch/
outputs/demo/stream/
```

### Full-scale commands

```bash
iot-analytics generate --year 2020 --sensors 2021 --readings-per-hour 15 --seed 42
iot-analytics batch --data-glob "data/*.parquet"
iot-analytics stream --data-glob "data/*.parquet" --days 5
```

`setup.sh` still creates a virtual environment and installs the package, matching the original deliverable contract. Day-to-day work can also use:

```bash
make setup
make test
make demo
```

## Sample results

These plots and tables come from the original full-year run. The packaged batch job now plots sensors **10, 100, and 1000**; the archive run plotted **3, 30, and 300** after the `index % 3 == 0` filter.

<p align="center">
  <img src="docs/assets/avg_value_sensor_3.png" alt="Average value by product for sensor 3" width="32%" />
  <img src="docs/assets/avg_value_sensor_30.png" alt="Average value by product for sensor 30" width="32%" />
  <img src="docs/assets/avg_value_sensor_300.png" alt="Average value by product for sensor 300" width="32%" />
</p>

Across-day aggregation sample:

```text
window_start,mean_value,std_value,sensor
2020-01-06 09:30:00+00:00,8.8350,3.0821,field_0
2020-01-06 09:40:00+00:00,7.6439,4.3301,field_0
```

A 30-second snapshot stores the latest reading for every sensor that has reported so far. See [`docs/assets/sample_snapshot.csv`](docs/assets/sample_snapshot.csv).

Empty standard-deviation cells are expected when a 10-minute window contains a single reading.

## Repository layout

```text
IOT-Data-Analysis/
├── src/iot_analytics/     # Installable library and CLI
│   ├── generation.py      # Dask delayed sensor generation
│   ├── batch.py           # Monday windows, aggregations, plots
│   ├── streaming.py       # Event-ordered snapshot replay
│   ├── dataset.py         # Parquet load + timezone columns
│   └── cli.py             # generate | batch | stream | demo
├── tests/                 # Pytest coverage for the three stages
├── docs/
│   ├── architecture.md
│   ├── assignment.md
│   ├── assignment.pdf     # Task brief
│   └── assets/            # Banner, flow diagrams, plots
├── samples/               # Small extracts from the original full-year run
├── .github/workflows/     # CI on Python 3.11 and 3.12
├── pyproject.toml         # Package metadata and console script
├── setup.sh
├── Makefile
└── README.md
```

## Design choices

**Parquet over CSV.** A year of 15 readings/hour across 2,021 sensors is hundreds of millions of rows. Parquet keeps the working set compressed, typed, and splittable. Dask reads only the columns and row groups a stage needs.

**Dask delayed generation.** Each sensor is an independent pandas task. The driver never holds the full year in memory, which is the constraint that matters on a 16 GB laptop.

**One dataset, two consumers.** Batch analytics and stream replay share the same Parquet files. That keeps generation as the single source of truth.

**Forward-pass streaming.** Snapshots walk timestamp-ordered events once and keep a latest-value map, so each reading is visited a single time.

**Demo path for review.** Full-year generation is disk-heavy. `iot-analytics demo` exercises the same modules on a small, seeded dataset so the pipeline can be inspected without a 60 GB write.

More detail lives in [`docs/architecture.md`](docs/architecture.md).

## Assignment coverage

| Requirement | Status |
| --- | --- |
| 2,001+ sensors, Gaussian values, Parquet storage | Implemented |
| Non-holiday Monday windows in UK time | Implemented |
| Per-day and across-day 10-minute aggregations | Implemented |
| Product distribution plots | Implemented for sensors 10, 100, 1000 |
| Five-day stream replay and 30-second snapshots | Implemented |
| Pulse sensors `p_k` and live `c_k` alerts | Documented as follow-on work |

## Trade-offs

- Full-year generation is I/O bound and needs tens of gigabytes of free disk.
- Pulse sensors and the bonus anomaly rules from the original brief are left as the next increment; the archive notes the same time-box.
- Snapshots are still written as CSV for operator readability. A production sink would use Parquet or a message bus.

## Next increments

1. Add `p_k` jump/decay sensors and the `c_k` alert rules.
2. Partition Parquet by month to speed Monday and five-day filters.
3. Publish snapshot metrics to a dashboard instead of per-tick CSV files.

## Development

```bash
source .venv/bin/activate
ruff check src tests
pytest
```

CI runs the same lint and test commands on every push to `main`.

## Releases

| Tag | Purpose |
| --- | --- |
| [`v1.0.0`](https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v1.0.0) | Packaged library, CLI, tests, and demo path |
| [`v0.1.0-archive`](https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v0.1.0-archive) | Original assignment requirement, code, and generated outputs |

## License

MIT. See [LICENSE](LICENSE).
