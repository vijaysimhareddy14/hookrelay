.PHONY: dev services test lint fmt security check migrate run worker load clean

dev:            ## install dev dependencies and git hooks
	pip install -e ".[dev]" && pre-commit install

services:       ## start Postgres + Redis only
	docker compose up -d postgres redis

test:           ## run the test suite with coverage
	pytest -q --cov

lint:           ## lint + format check
	ruff check . && ruff format --check .

fmt:            ## auto-fix lint and formatting
	ruff check --fix . && ruff format .

security:       ## static analysis + dependency audit
	bandit -q -r hookrelay && pip-audit --skip-editable

check: lint security test   ## everything CI runs before the build

migrate:        ## apply database migrations
	alembic upgrade head

run:            ## API with auto-reload
	uvicorn hookrelay.main:app --reload

worker:         ## delivery worker
	python -m hookrelay.worker

load:           ## load test (needs API, worker and bench receiver running; set KEY)
	python bench/loadtest.py --key "$$KEY" -n 2000 -c 50

clean:
	rm -rf .pytest_cache .ruff_cache .coverage coverage.xml build dist *.egg-info
