#!/usr/bin/env bash
set -euo pipefail

PYTHON_BIN="${PYTHON_BIN:-python3}"

echo "Creating virtual environment with ${PYTHON_BIN}..."
"${PYTHON_BIN}" -m venv .venv

# shellcheck disable=SC1091
source .venv/bin/activate

echo "Upgrading pip..."
python -m pip install --upgrade pip

echo "Installing package in editable mode..."
python -m pip install -e ".[dev]"

echo
echo "Setup complete."
echo "Activate with: source .venv/bin/activate"
echo "Run the demo with: iot-analytics demo"
