"""Command-line interface for generation, batch analytics, streaming, and demo."""

from __future__ import annotations

import argparse
from pathlib import Path

from iot_analytics.batch import run_batch_analysis
from iot_analytics.config import (
    BatchConfig,
    DemoConfig,
    GenerationConfig,
    StreamConfig,
)
from iot_analytics.generation import generate_from_config
from iot_analytics.logging_utils import configure_logging, get_logger
from iot_analytics.streaming import run_streaming_simulation


def _add_generate_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--year", type=int, default=2020)
    parser.add_argument("--sensors", type=int, default=2021)
    parser.add_argument("--products", type=int, default=11)
    parser.add_argument("--readings-per-hour", type=int, default=15)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--days", type=int, default=None, help="Limit generation to N days")
    parser.add_argument("--seed", type=int, default=None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="iot-analytics",
        description="Generate, analyze, and replay large IoT time-series datasets.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    generate = sub.add_parser("generate", help="Generate Parquet sensor readings")
    _add_generate_args(generate)

    batch = sub.add_parser("batch", help="Run Monday-window batch analytics")
    batch.add_argument("--data-glob", default="data/*.parquet")
    batch.add_argument("--output-dir", type=Path, default=Path("outputs/batch"))
    batch.add_argument("--year", type=int, default=2020)
    batch.add_argument(
        "--plot-sensors",
        type=int,
        nargs="+",
        default=[10, 100, 1000],
    )

    stream = sub.add_parser("stream", help="Replay readings and write snapshots")
    stream.add_argument("--data-glob", default="data/*.parquet")
    stream.add_argument("--output-dir", type=Path, default=Path("outputs/stream"))
    stream.add_argument("--year", type=int, default=2020)
    stream.add_argument("--days", type=int, default=5)
    stream.add_argument("--snapshot-seconds", type=int, default=30)
    stream.add_argument("--max-snapshots", type=int, default=None)

    demo = sub.add_parser("demo", help="Run a small end-to-end pipeline for review")
    demo.add_argument("--seed", type=int, default=42)

    return parser


def run_demo(seed: int = 42) -> None:
    logger = get_logger()
    demo = DemoConfig(seed=seed)
    logger.info("Running demo generation, batch analytics, and stream replay")

    generate_from_config(
        GenerationConfig(
            year=demo.year,
            sensors=demo.sensors,
            products=demo.products,
            readings_per_hour=demo.readings_per_hour,
            output_dir=demo.data_dir,
            days=demo.days,
            seed=demo.seed,
        )
    )
    run_batch_analysis(
        BatchConfig(
            data_glob=str(demo.data_dir / "*.parquet"),
            output_dir=demo.batch_output_dir,
            year=demo.year,
            plot_sensors=demo.plot_sensors,
        )
    )
    run_streaming_simulation(
        StreamConfig(
            data_glob=str(demo.data_dir / "*.parquet"),
            output_dir=demo.stream_output_dir,
            year=demo.year,
            days=demo.stream_days,
            max_snapshots=demo.max_snapshots,
        )
    )
    logger.info("Demo complete. Inspect outputs/demo/")


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "generate":
        total = generate_from_config(
            GenerationConfig(
                year=args.year,
                sensors=args.sensors,
                products=args.products,
                readings_per_hour=args.readings_per_hour,
                output_dir=args.output_dir,
                days=args.days,
                seed=args.seed,
            )
        )
        print(f"Generated {total:,} readings.")
        return 0

    if args.command == "batch":
        run_batch_analysis(
            BatchConfig(
                data_glob=args.data_glob,
                output_dir=args.output_dir,
                year=args.year,
                plot_sensors=tuple(args.plot_sensors),
            )
        )
        return 0

    if args.command == "stream":
        run_streaming_simulation(
            StreamConfig(
                data_glob=args.data_glob,
                output_dir=args.output_dir,
                year=args.year,
                days=args.days,
                snapshot_seconds=args.snapshot_seconds,
                max_snapshots=args.max_snapshots,
            )
        )
        return 0

    if args.command == "demo":
        run_demo(seed=args.seed)
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
