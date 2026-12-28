from __future__ import annotations

import os
from pathlib import Path

import pytest

os.environ.setdefault("MPLBACKEND", "Agg")

from iot_analytics.config import GenerationConfig
from iot_analytics.generation import generate_from_config
from iot_analytics.logging_utils import configure_logging


@pytest.fixture(scope="session", autouse=True)
def _logging() -> None:
    configure_logging()


@pytest.fixture(scope="session")
def demo_dataset(tmp_path_factory: pytest.TempPathFactory) -> Path:
    data_dir = tmp_path_factory.mktemp("readings")
    generate_from_config(
        GenerationConfig(
            year=2020,
            sensors=6,
            products=4,
            readings_per_hour=2,
            output_dir=data_dir,
            days=14,
            seed=7,
        )
    )
    return data_dir
