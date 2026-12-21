COMPOSE_CORE = docker compose --env-file .env -f compose/core.yml

up-core:
	$(COMPOSE_CORE) up -d

down:
	$(COMPOSE_CORE) down

nuke:
	$(COMPOSE_CORE) down -v

ps:
	$(COMPOSE_CORE) ps

logs:
	$(COMPOSE_CORE) logs -f --tail=100

smoke-kafka:
	bash scripts/smoke_kafka.sh


smoke-minio:
	uv run python scripts/smoke_minio.py

smoke-postgres:
	uv run python scripts/smoke_postgres.py

smoke-spark:
	bash scripts/smoke_spark.sh