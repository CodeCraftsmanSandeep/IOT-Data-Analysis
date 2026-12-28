"""Large-scale synthetic sensor generation with Dask delayed tasks."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import dask
import dask.dataframe as dd
import numpy as np
import pandas as pd

from iot_analytics.config import GenerationConfig
from iot_analytics.logging_utils import get_logger, timed_stage


def hours_in_range(start: datetime, end: datetime) -> int:
    """Return the number of whole hours between two naive datetimes."""
    return int((end - start).total_seconds() // 3600)


def generate_single_sensor(
    sensor_id: str,
    start: np.datetime64,
    end: np.datetime64,
    readings_per_hour: int,
    number_of_products: int,
    seed: int | None = None,
) -> pd.DataFrame:
    """Generate one sensor's readings as a pandas DataFrame.

    Values follow N(mean, std) with:
      mean = x/10 - 1 + product_id
      std  = log10(x + 1) + product_id
    """
    total_hours = int((end - start) / np.timedelta64(1, "h"))
    n = total_hours * readings_per_hour
    sensor_index = int(sensor_id.split("_")[1])
    rng = np.random.default_rng(None if seed is None else seed + sensor_index)

    base_ts = start.astype("datetime64[ns]").astype(np.int64)
    hour_offsets = np.repeat(np.arange(total_hours) * (3600 * 10**9), readings_per_hour)
    jitter = rng.integers(0, 3600 * 10**9, size=n, endpoint=False)
    timestamps_ns = base_ts + hour_offsets + jitter

    product_ids = rng.integers(0, number_of_products, size=n, endpoint=False)
    means = (sensor_index / 10 - 1) + product_ids
    stds = np.log10(sensor_index + 1) + product_ids
    values = rng.normal(loc=means, scale=stds)

    return pd.DataFrame(
        {
            "epoch_ns": timestamps_ns,
            "product_id": [f"id_{int(pid)}" for pid in product_ids],
            "sensor_id": sensor_id,
            "value": values,
        }
    )


def generate_readings(
    year: int,
    readings_per_hour_per_sensor: int,
    number_of_sensors: int,
    number_of_products: int,
    output_dir: str | Path,
    days: int | None = None,
    seed: int | None = None,
) -> int:
    """Generate sensor readings and write a Parquet dataset.

    When ``days`` is set, generation covers that many days from 1 January
    instead of the full year. This is used by the demo and test paths.
    """
    logger = get_logger()
    start_dt = datetime(year, 1, 1)
    end_dt = datetime(year + 1, 1, 1) if days is None else start_dt + timedelta(days=days)
    start = np.datetime64(start_dt.date().isoformat())
    end = np.datetime64(end_dt.date().isoformat())

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    sensors = [f"field_{i}" for i in range(number_of_sensors)]
    delayed_frames = [
        dask.delayed(generate_single_sensor)(
            sensor_id=sensor_id,
            start=start,
            end=end,
            readings_per_hour=readings_per_hour_per_sensor,
            number_of_products=number_of_products,
            seed=seed,
        )
        for sensor_id in sensors
    ]
    ddf = dd.from_delayed(delayed_frames)

    with timed_stage(f"write parquet to {output_path}"):
        ddf.to_parquet(output_path, write_index=False, engine="pyarrow", overwrite=True)

    total_hours = hours_in_range(start_dt, end_dt)
    total = total_hours * readings_per_hour_per_sensor * number_of_sensors
    logger.info(
        "Generated %s readings | sensors=%s hours=%s readings/hour=%s",
        f"{total:,}",
        number_of_sensors,
        total_hours,
        readings_per_hour_per_sensor,
    )
    return total


def generate_from_config(config: GenerationConfig) -> int:
    return generate_readings(
        year=config.year,
        readings_per_hour_per_sensor=config.readings_per_hour,
        number_of_sensors=config.sensors,
        number_of_products=config.products,
        output_dir=config.output_dir,
        days=config.days,
        seed=config.seed,
    )
