from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from iot_analytics.config import StreamConfig
from iot_analytics.streaming import iter_snapshots, run_streaming_simulation


def test_snapshot_keeps_latest_value_per_sensor() -> None:
    tz = ZoneInfo("Europe/London")
    frame = pd.DataFrame(
        {
            "timestamp": [
                datetime(2020, 1, 1, 0, 0, 1, tzinfo=tz),
                datetime(2020, 1, 1, 0, 0, 10, tzinfo=tz),
                datetime(2020, 1, 1, 0, 0, 20, tzinfo=tz),
            ],
            "sensor_index": [0, 0, 1],
            "sensor_id": ["field_0", "field_0", "field_1"],
            "product_id": ["id_0", "id_1", "id_2"],
            "value": [1.0, 2.0, 3.0],
            "product_index": [0, 1, 2],
        }
    )
    start = datetime(2020, 1, 1, 0, 0, 0, tzinfo=tz)
    end = start + timedelta(seconds=60)
    snapshots = list(iter_snapshots(frame, start, end, timedelta(seconds=30)))
    assert len(snapshots) == 1
    _, snapshot = snapshots[0]
    latest = dict(zip(snapshot["sensor_id"], snapshot["value"]))
    assert latest["field_0"] == 2.0
    assert latest["field_1"] == 3.0


def test_streaming_writes_limited_snapshots(demo_dataset: Path, tmp_path: Path) -> None:
    output_dir = tmp_path / "stream"
    result = run_streaming_simulation(
        StreamConfig(
            data_glob=str(demo_dataset / "*.parquet"),
            output_dir=output_dir,
            days=1,
            max_snapshots=3,
        )
    )
    files = sorted(output_dir.glob("snapshot_*.csv"))
    assert result["snapshots"] == 3
    assert len(files) == 3
