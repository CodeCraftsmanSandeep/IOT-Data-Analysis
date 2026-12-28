"""Runtime defaults for generation, batch analytics, and stream replay."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

UK_TIMEZONE = "Europe/London"
DEFAULT_YEAR = 2020
DEFAULT_SENSOR_COUNT = 2021  # field_0 .. field_2020
DEFAULT_PRODUCT_COUNT = 11  # id_0 .. id_10
DEFAULT_READINGS_PER_HOUR = 15
DEFAULT_DATA_DIR = Path("data")
DEFAULT_BATCH_OUTPUT_DIR = Path("outputs/batch")
DEFAULT_STREAM_OUTPUT_DIR = Path("outputs/stream")
DEFAULT_PLOT_SENSORS = (10, 100, 1000)
WINDOW_START = (9, 30)
WINDOW_END = (12, 30)
AGGREGATION_MINUTES = 10
STREAM_DAYS = 5
SNAPSHOT_SECONDS = 30


@dataclass(frozen=True)
class GenerationConfig:
    year: int = DEFAULT_YEAR
    sensors: int = DEFAULT_SENSOR_COUNT
    products: int = DEFAULT_PRODUCT_COUNT
    readings_per_hour: int = DEFAULT_READINGS_PER_HOUR
    output_dir: Path = DEFAULT_DATA_DIR
    days: int | None = None
    seed: int | None = None


@dataclass(frozen=True)
class BatchConfig:
    data_glob: str = "data/*.parquet"
    output_dir: Path = DEFAULT_BATCH_OUTPUT_DIR
    year: int = DEFAULT_YEAR
    timezone: str = UK_TIMEZONE
    plot_sensors: tuple[int, ...] = DEFAULT_PLOT_SENSORS


@dataclass(frozen=True)
class StreamConfig:
    data_glob: str = "data/*.parquet"
    output_dir: Path = DEFAULT_STREAM_OUTPUT_DIR
    year: int = DEFAULT_YEAR
    timezone: str = UK_TIMEZONE
    days: int = STREAM_DAYS
    snapshot_seconds: int = SNAPSHOT_SECONDS
    max_snapshots: int | None = None


@dataclass(frozen=True)
class DemoConfig:
    year: int = DEFAULT_YEAR
    sensors: int = 12
    products: int = DEFAULT_PRODUCT_COUNT
    readings_per_hour: int = 4
    days: int = 14
    seed: int = 42
    data_dir: Path = Path("data/demo")
    batch_output_dir: Path = Path("outputs/demo/batch")
    stream_output_dir: Path = Path("outputs/demo/stream")
    plot_sensors: tuple[int, ...] = (0, 3, 9)
    stream_days: int = 1
    max_snapshots: int = 6
    extra: dict[str, str] = field(default_factory=dict)
