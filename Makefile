PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin

.PHONY: setup install test lint demo generate batch stream clean

setup:
	./setup.sh

install:
	$(PYTHON) -m pip install -e ".[dev]"

test:
	$(BIN)/pytest

lint:
	$(BIN)/ruff check src tests

demo:
	$(BIN)/iot-analytics demo

generate:
	$(BIN)/iot-analytics generate

batch:
	$(BIN)/iot-analytics batch

stream:
	$(BIN)/iot-analytics stream

clean:
	rm -rf data outputs .pytest_cache .ruff_cache dist build *.egg-info src/*.egg-info
