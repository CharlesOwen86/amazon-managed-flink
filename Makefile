PYTHON ?= python

.PHONY: help install test lint fmt run produce package

help:
	@echo "install  pip install requirements-dev.txt"
	@echo "test     pytest (no Flink / AWS)"
	@echo "lint     ruff check"
	@echo "fmt      ruff format"
	@echo "run      file source -> local sinks"
	@echo "produce  write generated JSONL into data/events"
	@echo "package  zip Python sources for MSF"

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements-dev.txt

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .

fmt:
	$(PYTHON) -m ruff format .

run:
	$(PYTHON) -m streaming.local_run

produce:
	$(PYTHON) -m producers.runner

package:
	$(PYTHON) scripts/package_pyflink.py
