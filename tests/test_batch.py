from __future__ import annotations

from datetime import datetime
from pathlib import Path

from iot_analytics.batch import non_holiday_mondays, run_batch_analysis
from iot_analytics.config import BatchConfig


def test_non_holiday_mondays_skip_uk_bank_holidays() -> None:
    mondays = non_holiday_mondays(2020)
    monday_dates = {day.date() for day in mondays}
    assert datetime(2020, 1, 6).date() in monday_dates
    # Spring Bank Holiday 2020 fell on Monday 25 May.
    assert datetime(2020, 5, 25).date() not in monday_dates
    # In 2020 the Early May bank holiday was moved from 4 May to Friday 8 May.
    assert datetime(2020, 5, 4).date() in monday_dates
    assert all(day.weekday() == 0 for day in mondays)


def test_batch_pipeline_writes_tables_and_plots(demo_dataset: Path, tmp_path: Path) -> None:
    output_dir = tmp_path / "batch"
    run_batch_analysis(
        BatchConfig(
            data_glob=str(demo_dataset / "*.parquet"),
            output_dir=output_dir,
            year=2020,
            plot_sensors=(0, 3),
        )
    )
    assert (output_dir / "across_all_days.csv").exists()
    assert list(output_dir.glob("per_day_*.csv"))
    assert (output_dir / "avg_value_sensor_0.png").exists()
    assert (output_dir / "avg_value_sensor_3.png").exists()
