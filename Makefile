.PHONY: up down scale logs lint fmt typecheck test test-int chaos bench

PYTHON ?= python

up:
	docker compose up -d

down:
	docker compose down -v

scale:
	docker compose up -d --scale worker=50

logs:
	docker compose logs -f

lint:
	ruff check src tests benchmarks

fmt:
	ruff format src tests benchmarks

typecheck:
	mypy src

test:
	pytest tests/unit

test-int:
	pytest tests/integration

chaos:
	pytest tests/chaos -v

bench:
	$(PYTHON) benchmarks/run_benchmark.py
