# Changelog

All notable changes to this project are documented in this file.

## [1.0.0] - 2026-12-28

### Added
- Installable `iot-analytics` package with a `src/` layout and CLI.
- Demo path that runs generation, batch analytics, and stream replay on a small dataset.
- Pytest coverage for generation, Monday filtering, batch outputs, and snapshots.
- GitHub Actions CI on Python 3.11 and 3.12.
- Architecture notes, sample outputs, and a packaged release.

### Changed
- Replaced root task scripts with library modules and `iot-analytics` commands.
- Moved generated CSV dumps out of the default branch; sample artifacts live in `docs/assets/`.
- Batch plots now target sensors 10, 100, and 1000 from the Monday window.
- Stream replay walks sorted events once instead of rescanning the window for every snapshot.

### Archived
- Original assignment brief, source, and generated outputs: [`v0.1.0-archive`](https://github.com/CodeCraftsmanSandeep/IOT-Data-Analysis/releases/tag/v0.1.0-archive).

## [0.1.0-archive] - 2026-03-14

- Original take-home submission: data generation, Monday batch analysis, and 30-second snapshots.
