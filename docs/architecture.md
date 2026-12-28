# Architecture

The pipeline is split into three stages that share one Parquet dataset.

```mermaid
flowchart LR
    A[iot-analytics generate] --> B[(Parquet dataset)]
    B --> C[iot-analytics batch]
    B --> D[iot-analytics stream]
    C --> E[outputs/batch]
    D --> F[outputs/stream]
```

## Generation

Each sensor is a Dask delayed pandas task. Tasks write a partitioned Parquet directory, so the full-year run never materializes the complete table in RAM.

## Batch analytics

1. Load Parquet lazily.
2. Convert `epoch_ns` to `Europe/London`.
3. Keep Mondays that are not England bank holidays, 09:30–12:30.
4. Aggregate sensors where `index % 3 == 0` into 10-minute mean and standard deviation tables.
5. Plot product-level means for sensors 10, 100, and 1000.

## Stream replay

The first five days of readings are sorted by timestamp. A single forward pass maintains the latest value per sensor and emits a snapshot every 30 simulated seconds.

## Why Parquet + Dask

- Columnar compression keeps a 60 GB-class year practical on a laptop disk.
- Predicate pushdown and partition reads keep Monday filters and five-day windows from loading unused columns and files.
- The same dataset feeds both historical aggregation and stream replay.
