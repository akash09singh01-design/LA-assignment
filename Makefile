SHELL := /bin/bash

# Dev defaults; override from the environment.
export DATABASE_URL ?= postgresql://dispatch:dispatch@127.0.0.1:5432/dispatch
export PROVIDER_URL ?= http://127.0.0.1:8080

PYTHON ?= python3.12
VENV := .venv
BIN := $(VENV)/bin
STAMP := $(VENV)/.installed
DEV_STAMP := $(VENV)/.installed-dev

.PHONY: venv venv-dev db-up db-down seed worker test test-contract check

venv: $(STAMP)

$(STAMP): requirements.txt pyproject.toml
	test -x $(BIN)/python || $(PYTHON) -m venv $(VENV)
	$(BIN)/pip install -q -r requirements.txt
	$(BIN)/pip install -q -e .
	touch $(STAMP)

venv-dev: $(DEV_STAMP)

$(DEV_STAMP): $(STAMP) requirements-dev.txt
	$(BIN)/pip install -q -r requirements-dev.txt
	touch $(DEV_STAMP)

db-up:
	docker compose up -d --wait

db-down:
	docker compose down -v

# The Python that runs seed and worker: .venv if it exists (`make venv`, `uv sync`), otherwise
# python3 with the requirements already installed (`pip install -r requirements.txt`). If neither
# has the dependencies, build .venv. `exec` keeps the worker in make's foreground process group.
RUN = py=python3; [ -x $(BIN)/python ] && py=$(BIN)/python; \
	$$py -c 'import httpx, psycopg' 2>/dev/null || { $(MAKE) -s venv && py=$(BIN)/python; }; \
	PYTHONPATH=src exec $$py -m

seed:
	@$(RUN) dispatcher.seed

worker:
	@$(RUN) dispatcher.worker

test: venv-dev
	$(BIN)/pytest

test-contract: venv-dev
	$(BIN)/pytest -m contract

check: venv-dev
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .
	$(BIN)/mypy --strict src
	$(MAKE) test
