-include .env
export

COMPOSE_CORE = docker compose --env-file .env -f compose/core.yml
COMPOSE_ALL  = docker compose --env-file .env -f compose/core.yml -f compose/airflow.yml

.PHONY: up-core up-airflow up-all down nuke ps logs topics \
        smoke-kafka smoke-minio smoke-postgres smoke-spark smoke-grafana \
        smoke-airflow smoke-all \
        stream-bronze verify-bronze stream-silver verify-silver \
        load-dims sync-dims verify-dims stream-gold verify-gold \
        batch-gold batch-quality batch-reconcile maintenance verify-batch \
        evaluate-anti-cheat

up-core:
	$(COMPOSE_CORE) up -d --build

up-airflow:
	$(COMPOSE_ALL) up -d --build

up-all: up-core up-airflow

down:
	$(COMPOSE_ALL) down --remove-orphans

nuke:
	$(COMPOSE_ALL) down -v --remove-orphans

ps:
	$(COMPOSE_ALL) ps

logs:
	$(COMPOSE_ALL) logs -f --tail=100

topics:
	uv run python scripts/manage_topics.py $(if $(CHECK),--check,)

smoke-kafka:
	bash scripts/smoke_kafka.sh

smoke-minio:
	uv run python scripts/smoke_minio.py

smoke-postgres:
	uv run python scripts/smoke_postgres.py

smoke-spark:
	bash scripts/smoke_spark.sh

smoke-grafana:
	uv run python scripts/smoke_grafana.py

smoke-airflow:
	docker exec airflow-scheduler airflow dags list-import-errors
	docker exec airflow-scheduler airflow dags list | grep -E "gold_batch_daily|gold_batch_backfill|gold_maintenance_compaction"
	docker exec airflow-scheduler airflow dags test gold_maintenance_compaction

smoke-all: smoke-kafka smoke-minio smoke-postgres smoke-spark smoke-grafana smoke-airflow

stream-bronze:
	TOPIC="$(TOPIC)" ONCE="$(ONCE)" \
	MAX_OFFSETS_PER_TRIGGER="$(MAX_OFFSETS_PER_TRIGGER)" \
	TRIGGER_INTERVAL="$(TRIGGER_INTERVAL)" \
	bash scripts/stream_bronze.sh

verify-bronze:
	uv run python scripts/verify_bronze_recovery.py $(if $(CONFIG),--config "$(CONFIG)",)

stream-silver:
	TOPIC="$(TOPIC)" ONCE="$(ONCE)" \
	WATERMARK_DELAY="$(WATERMARK_DELAY)" \
	TRIGGER_INTERVAL="$(TRIGGER_INTERVAL)" \
	STARTING_VERSION="$(STARTING_VERSION)" \
	bash scripts/stream_silver.sh

verify-silver:
	uv run python scripts/verify_silver.py $(if $(CONFIG),--config "$(CONFIG)",)

load-dims:
	uv run python scripts/load_dims_postgres.py $(if $(CONFIG),--config "$(CONFIG)",)

sync-dims:
	bash scripts/sync_dims.sh

verify-dims:
	uv run python scripts/verify_dims.py $(if $(CONFIG),--config "$(CONFIG)",)

stream-gold:
	TARGET="$(TARGET)" ONCE="$(ONCE)" \
	WATERMARK_DELAY="$(WATERMARK_DELAY)" \
	TRIGGER_INTERVAL="$(TRIGGER_INTERVAL)" \
	STARTING_VERSION="$(STARTING_VERSION)" \
	WINDOW_DURATION="$(WINDOW_DURATION)" \
	FEATURE_WINDOW="$(FEATURE_WINDOW)" \
	SNAPSHOT_INTERVAL_SECONDS="$(SNAPSHOT_INTERVAL_SECONDS)" \
	MIN_DAMAGE_EVENTS="$(MIN_DAMAGE_EVENTS)" \
	AIM_ACCURACY_THRESHOLD="$(AIM_ACCURACY_THRESHOLD)" \
	AIM_HEADSHOT_RATE_THRESHOLD="$(AIM_HEADSHOT_RATE_THRESHOLD)" \
	REACTION_TIME_THRESHOLD_MS="$(REACTION_TIME_THRESHOLD_MS)" \
	INFO_PRE_AIM_RATIO_THRESHOLD="$(INFO_PRE_AIM_RATIO_THRESHOLD)" \
	MIN_REPORTS="$(MIN_REPORTS)" \
	bash scripts/stream_gold.sh

verify-gold:
	uv run python scripts/verify_gold.py

batch-gold:
	START_DATE="$(START_DATE)" END_DATE="$(END_DATE)" \
	SILVER_ROOT="$(SILVER_ROOT)" GOLD_ROOT="$(GOLD_ROOT)" \
	bash scripts/batch_gold.sh

batch-quality:
	START_DATE="$(START_DATE)" END_DATE="$(END_DATE)" \
	SCOPE="$(SCOPE)" SILVER_ROOT="$(SILVER_ROOT)" GOLD_ROOT="$(GOLD_ROOT)" \
	bash scripts/batch_quality.sh

batch-reconcile:
	START_DATE="$(START_DATE)" END_DATE="$(END_DATE)" \
	GOLD_ROOT="$(GOLD_ROOT)" TOLERANCE="$(TOLERANCE)" \
	bash scripts/batch_reconciliation.sh

maintenance:
	BRONZE_ROOT="$(BRONZE_ROOT)" SILVER_ROOT="$(SILVER_ROOT)" \
	GOLD_ROOT="$(GOLD_ROOT)" VACUUM_RETAIN_HOURS="$(VACUUM_RETAIN_HOURS)" \
	bash scripts/maintenance.sh

verify-batch:
	uv run python scripts/verify_batch.py

evaluate-anti-cheat:
	uv run python scripts/evaluate_anti_cheat.py \
		$(if $(SCENARIO),--scenario "$(SCENARIO)",) \
		$(if $(GOLD_ROOT),--gold-root "$(GOLD_ROOT)",) \
		$(if $(TUNE),--tune,) \
		$(if $(OUTPUT),--output "$(OUTPUT)",)
