.PHONY: up down logs ps seed test test-unit test-integration chaos bench semantic-eval lint fmt

up:  ## build and start everything, wait until healthy
	docker compose up -d --build --wait
	@echo "Gateway: http://localhost:8000   Dashboard: http://localhost:8501"

down:  ## stop everything (keeps the Postgres and Redis volumes)
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

seed:  ## create the heavy / light / tiny-quota teams and print API keys
	uv run python -m gateway.seed

test: test-unit test-integration

test-unit:
	uv run pytest tests/unit -q

test-integration:  ## needs `make up` first
	uv run pytest tests/integration -q

chaos:  ## break things on purpose and check the system copes (needs `make up`)
	uv run python -m chaos.run_all

bench:  ## measure against the mock provider and write docs/benchmarks.md (needs `make up`)
	uv run python -m loadtest.bench

semantic-eval:  ## measure the semantic cache's false-hit rate -> docs/semantic-cache-eval.md
	uv run python -m loadtest.semantic_eval

lint:
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .
