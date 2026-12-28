"""Parquet loading and shared timestamp / identifier transforms."""

from __future__ import annotations

import dask.dataframe as dd


def load_readings(data_glob: str, timezone: str = "Europe/London") -> dd.DataFrame:
    """Load Parquet readings and attach timezone-aware analysis columns."""
    df = dd.read_parquet(data_glob)
    df["timestamp"] = dd.to_datetime(df["epoch_ns"], unit="ns", utc=True)
    df["timestamp"] = df["timestamp"].dt.tz_convert(timezone)
    df["sensor_index"] = df["sensor_id"].str.replace("field_", "", regex=False).astype("int64")
    df["product_index"] = df["product_id"].str.replace("id_", "", regex=False).astype("int64")
    return df
