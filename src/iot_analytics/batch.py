"""Monday-window batch analytics over out-of-core Parquet readings."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dask.dataframe as dd
import holidays
import matplotlib.pyplot as plt
import pandas as pd

from iot_analytics.config import (
    AGGREGATION_MINUTES,
    WINDOW_END,
    WINDOW_START,
    BatchConfig,
)
from iot_analytics.dataset import load_readings
from iot_analytics.logging_utils import get_logger, timed_stage


def non_holiday_mondays(year: int) -> list[datetime]:
    """Return naive dates for Mondays in ``year`` that are not UK holidays."""
    uk_holidays = holidays.UK(years=[year], subdiv="England")
    mondays: list[datetime] = []
    cursor = datetime(year, 1, 1)
    while cursor.year == year:
        if cursor.weekday() == 0 and cursor.date() not in uk_holidays:
            mondays.append(cursor)
        cursor += timedelta(days=1)
    return mondays


def filter_monday_windows(
    df: dd.DataFrame,
    mondays: list[datetime],
    timezone: str,
) -> dd.DataFrame:
    """Keep readings inside 09:30–12:30 local time on the selected Mondays."""
    tz = ZoneInfo(timezone)
    parts = []
    for monday in mondays:
        start = datetime(monday.year, monday.month, monday.day, *WINDOW_START, tzinfo=tz)
        end = datetime(monday.year, monday.month, monday.day, *WINDOW_END, tzinfo=tz)
        part = df[(df["timestamp"] >= start) & (df["timestamp"] < end)]
        parts.append(part.assign(monday_date=monday.date()))
    if not parts:
        return df.head(0, npartitions=-1)
    return dd.concat(parts, ignore_index=True)


def filter_multiple_of_three(df: dd.DataFrame) -> dd.DataFrame:
    return df[df["sensor_index"] % 3 == 0]


def _label_sensors(frame: pd.DataFrame) -> pd.DataFrame:
    labeled = frame.copy()
    labeled["sensor"] = labeled["sensor_index"].map(lambda idx: f"field_{int(idx)}")
    return labeled.drop(columns=["sensor_index"])


def aggregate_per_day(df: dd.DataFrame, output_dir: Path) -> pd.DataFrame:
    windowed = df.assign(window_start=df["timestamp"].dt.floor(f"{AGGREGATION_MINUTES}min"))
    aggregated = (
        windowed.groupby(["monday_date", "window_start", "sensor_index"])
        .agg(mean_value=("value", "mean"), std_value=("value", "std"))
        .reset_index()
        .compute()
    )
    aggregated = _label_sensors(aggregated).sort_values(
        by=["sensor", "monday_date", "window_start"]
    )
    for monday, subset in aggregated.groupby("monday_date"):
        subset.to_csv(output_dir / f"per_day_{monday}.csv", index=False)
    return aggregated


def aggregate_across_days(df: dd.DataFrame, output_dir: Path) -> pd.DataFrame:
    windowed = df.assign(window_start=df["timestamp"].dt.floor(f"{AGGREGATION_MINUTES}min"))
    aggregated = (
        windowed.groupby(["window_start", "sensor_index"])
        .agg(mean_value=("value", "mean"), std_value=("value", "std"))
        .reset_index()
        .compute()
    )
    aggregated = _label_sensors(aggregated).sort_values(by=["sensor", "window_start"])
    aggregated.to_csv(output_dir / "across_all_days.csv", index=False)
    return aggregated


def plot_product_means(
    df: dd.DataFrame,
    sensor_ids: tuple[int, ...],
    output_dir: Path,
) -> list[Path]:
    """Bar plots of mean value by product for the requested sensors."""
    logger = get_logger()
    written: list[Path] = []
    for sensor_id in sensor_ids:
        subset = df[df["sensor_index"] == sensor_id]
        aggregated = subset.groupby("product_index")["value"].mean().reset_index().compute()
        if aggregated.empty:
            logger.warning("No rows for sensor %s; skipping plot", sensor_id)
            continue

        aggregated = aggregated.sort_values("product_index")
        figure, axis = plt.subplots(figsize=(10, 6))
        axis.bar(aggregated["product_index"].astype(str), aggregated["value"], color="#4C9BE8")
        axis.set_title(f"Average Value Across Selected Mondays — Sensor {sensor_id}")
        axis.set_xlabel("Product ID")
        axis.set_ylabel("Average Value")
        axis.tick_params(axis="x", rotation=45)
        figure.tight_layout()
        path = output_dir / f"avg_value_sensor_{sensor_id}.png"
        figure.savefig(path, dpi=120)
        plt.close(figure)
        written.append(path)
        logger.info("Wrote plot %s", path)
    return written


def run_batch_analysis(config: BatchConfig | None = None) -> dict[str, Path]:
    """Run the Monday batch pipeline and write tables plus plots."""
    cfg = config or BatchConfig()
    logger = get_logger()
    output_dir = Path(cfg.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    with timed_stage("load parquet"):
        readings = load_readings(cfg.data_glob, cfg.timezone)

    mondays = non_holiday_mondays(cfg.year)
    logger.info("Selected %s non-holiday Mondays in %s", len(mondays), cfg.year)

    with timed_stage("filter Monday windows"):
        windowed = filter_monday_windows(readings, mondays, cfg.timezone)

    analysis_subset = filter_multiple_of_three(windowed)

    with timed_stage("per-day aggregation"):
        aggregate_per_day(analysis_subset, output_dir)

    with timed_stage("across-day aggregation"):
        aggregate_across_days(analysis_subset, output_dir)

    with timed_stage("product distribution plots"):
        # Plots use the Monday window before the x % 3 filter so sensors
        # 10, 100, and 1000 remain available, matching the assignment brief.
        plot_product_means(windowed, cfg.plot_sensors, output_dir)

    logger.info("Batch outputs written to %s", output_dir)
    return {"output_dir": output_dir}
