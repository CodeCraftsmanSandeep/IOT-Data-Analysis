# Contributing

Thanks for taking a look at this repository.

## Development setup

```bash
./setup.sh
source .venv/bin/activate
```

## Checks

```bash
ruff check src tests
pytest
iot-analytics demo
```

## Pull requests

1. Keep pipeline behavior covered by tests.
2. Update `CHANGELOG.md` for user-facing changes.
3. Leave generated Parquet and snapshot dumps out of git; commit only small samples under `docs/assets/`.
