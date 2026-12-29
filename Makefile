# Shortcuts for the commands in the README. On Windows without make, copy them from there.
.PHONY: up down test load chaos bench

up:
	docker compose up -d --build --wait

down:
	docker compose down

test:
	docker compose run --build --rm tests

load:
	python scripts/load_test.py

chaos:
	python scripts/chaos_kill_worker.py

bench:
	python scripts/benchmark.py
