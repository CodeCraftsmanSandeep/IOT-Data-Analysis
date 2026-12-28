from __future__ import annotations

from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from iot_analytics.generation import generate_single_sensor, hours_in_range


def test_hours_in_leap_year() -> None:
    assert hours_in_range(datetime(2020, 1, 1), datetime(2021, 1, 1)) == 8784


def test_single_sensor_schema_and_volume() -> None:
    frame = generate_single_sensor(
        sensor_id="field_3",
        start=np.datetime64("2020-01-01"),
        end=np.datetime64("2020-01-02"),
        readings_per_hour=2,
        number_of_products=4,
        seed=11,
    )
    assert list(frame.columns) == ["epoch_ns", "product_id", "sensor_id", "value"]
    assert len(frame) == 24 * 2
    assert set(frame["sensor_id"]) == {"field_3"}
    assert frame["product_id"].str.startswith("id_").all()
    assert frame["value"].dtype.kind == "f"


def test_generation_writes_parquet(demo_dataset: Path) -> None:
    parquet_files = list(demo_dataset.glob("*.parquet"))
    assert parquet_files
    sample = pd.read_parquet(parquet_files[0])
    assert {"epoch_ns", "product_id", "sensor_id", "value"} <= set(sample.columns)
