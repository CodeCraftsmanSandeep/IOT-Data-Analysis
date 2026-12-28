"""Replay historical readings as a clocked stream and emit sensor snapshots."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from iot_analytics.config import StreamConfig
from iot_analytics.dataset import load_readings
from iot_analytics.logging_utils import get_logger, timed_stage


def load_stream_window(config: StreamConfig) -> pd.DataFrame:
    tz = ZoneInfo(config.timezone)
    start = datetime(config.year, 1, 1, tzinfo=tz)
    end = start + timedelta(days=config.days)
    readings = load_readings(config.data_glob, config.timezone)
    window = readings[(readings["timestamp"] >= start) & (readings["timestamp"] < end)]
    frame = window.compute()
    return frame.sort_values("timestamp").reset_index(drop=True)


def snapshot_frame(latest: dict[int, dict], sim_time: datetime) -> pd.DataFrame:
    if not latest:
        return pd.DataFrame()
    snapshot = pd.DataFrame(latest.values())
    snapshot["human_time"] = snapshot["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
    snapshot["snapshot_time"] = sim_time.isoformat()
    drop_cols = [col for col in ("epoch_ns",) if col in snapshot.columns]
    return snapshot.drop(columns=drop_cols)


def iter_snapshots(
    frame: pd.DataFrame,
    start: datetime,
    end: datetime,
    step: timedelta,
    max_snapshots: int | None = None,
):
    """Yield latest-value snapshots by walking sorted events once."""
    records = frame.to_dict("records")
    latest: dict[int, dict] = {}
    event_index = 0
    sim_time = start
    emitted = 0

    while sim_time < end:
        while event_index < len(records) and records[event_index]["timestamp"] <= sim_time:
            row = records[event_index]
            latest[int(row["sensor_index"])] = row
            event_index += 1

        snapshot = snapshot_frame(latest, sim_time)
        if not snapshot.empty:
            yield sim_time, snapshot
            emitted += 1
            if max_snapshots is not None and emitted >= max_snapshots:
                return
        sim_time += step


def run_streaming_simulation(config: StreamConfig | None = None) -> dict[str, int | Path]:
    cfg = config or StreamConfig()
    logger = get_logger()
    output_dir = Path(cfg.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    with timed_stage("load stream window"):
        frame = load_stream_window(cfg)
    logger.info("Rows in simulation window: %s", f"{len(frame):,}")

    tz = ZoneInfo(cfg.timezone)
    start = datetime(cfg.year, 1, 1, tzinfo=tz)
    end = start + timedelta(days=cfg.days)
    step = timedelta(seconds=cfg.snapshot_seconds)

    written = 0
    with timed_stage("replay stream and write snapshots"):
        for sim_time, snapshot in iter_snapshots(
            frame, start, end, step, max_snapshots=cfg.max_snapshots
        ):
            filename = sim_time.strftime("snapshot_%Y-%m-%dT%H-%M-%S.csv")
            snapshot.to_csv(output_dir / filename, index=False)
            written += 1
            if written == 1 or written % 100 == 0:
                logger.info("Wrote snapshot %s (%s)", filename, written)

    logger.info("Streaming complete: %s snapshots in %s", written, output_dir)
    return {"snapshots": written, "output_dir": output_dir}
