.PHONY: up down logs ps test test-unit test-integration lint fmt

up:  ## build and start everything, wait until healthy
	docker compose up -d --build --wait

down:  ## stop everything (keeps the Postgres volume)
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

test: test-unit test-integration

test-unit:
	uv run pytest tests/unit -q

test-integration:  ## needs `make up` first
	uv run pytest tests/integration -q

lint:
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .
