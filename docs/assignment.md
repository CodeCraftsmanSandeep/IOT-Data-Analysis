# Original assignment brief

The original take-home brief is archived with the first submission:

- Brief PDF, original scripts, and generated outputs: [v0.1.0-archive](https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v0.1.0-archive)
- File in that tag: `description.pdf`

## Problem

Build a laptop-scale pipeline that:

1. Generates a year of synthetic IoT readings for sensors `field_0` … `field_2000`.
2. Aggregates non-holiday Monday windows (09:30–12:30 UK) into 10-minute mean and standard deviation tables.
3. Replays the first five days as a stream and writes a snapshot of every sensor every 30 seconds.

The packaged `main` branch keeps that contract and adds installable modules, tests, and a small demo path.
