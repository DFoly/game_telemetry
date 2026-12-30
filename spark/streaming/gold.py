"""Stream Silver Delta tables into live Gold metrics and Postgres serving."""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import TimestampType

from generators.contracts import (
    GAMEPLAY_TOPIC,
    MATCH_TOPIC,
    PURCHASES_TOPIC,
    REPORTS_TOPIC,
    SERVER_METRICS_TOPIC,
    SESSION_TOPIC,
)
from spark.gold_metrics import (
    aggregate_anti_cheat_features,
    aggregate_live_ccu,
    aggregate_live_matchmaking,
    aggregate_live_revenue,
    aggregate_server_health,
    enrich_anti_cheat_flags,
    enrich_live_matchmaking,
    enrich_server_health,
    normalize_anti_cheat_events,
)
from spark.streaming.gold_model import (
    ANTI_CHEAT_TABLE,
    AntiCheatThresholds,
    DEFAULT_CHECKPOINT_ROOT,
    DEFAULT_FEATURE_WINDOW,
    DEFAULT_GOLD_ROOT,
    DEFAULT_SILVER_ROOT,
    DEFAULT_SNAPSHOT_INTERVAL_SECONDS,
    DEFAULT_WATERMARK_DELAY,
    DEFAULT_WINDOW_DURATION,
    GOLD_COLUMNS,
    GOLD_PRIMARY_KEYS,
    GOLD_SCHEMAS,
    GOLD_STREAM_ID_FILE,
    GOLD_TABLES,
    LIVE_CCU_TABLE,
    LIVE_MATCHMAKING_TABLE,
    LIVE_REVENUE_TABLE,
    SERVING_CONFLICT_CONDITIONS,
    SERVING_PRIMARY_KEYS,
    SERVER_HEALTH_TABLE,
    GoldPaths,
    gold_paths,
)
from spark.streaming.silver_model import silver_paths
from spark.utils.checkpoints import load_or_create_stream_id
from spark.utils.delta import (
    DeltaTableSpec,
    delta_identifier,
    ensure_delta_table,
    read_delta,
)
from spark.utils.fs import path_exists
from spark.utils.postgres import (
    DEFAULT_SERVING_DDL_PATH,
    PostgresSettings,
    apply_schema_sql,
    upsert_rows,
)
from spark.utils.session import build_spark_session
from spark.utils.streaming import (
    DEFAULT_TRIGGER_INTERVAL,
    managed_streaming_queries,
    start_foreach_batch_query,
    stream_app_suffix,
    wait_for_queries,
)
from spark.utils.time import parse_duration_seconds

DimensionEnricher = Callable[[DataFrame, DataFrame | None], DataFrame]


@dataclass(frozen=True, slots=True)
class GoldTargetSpec:
    """Static description of one Silver-to-Gold target."""

    topics: tuple[str, ...]
    dimension_table: str | None = None
    enricher: DimensionEnricher | None = None


_TARGET_SPECS: dict[str, GoldTargetSpec] = {
    LIVE_CCU_TABLE: GoldTargetSpec(
        topics=(SESSION_TOPIC,),
    ),
    LIVE_MATCHMAKING_TABLE: GoldTargetSpec(
        topics=(MATCH_TOPIC,),
        dimension_table="game_modes",
        enricher=enrich_live_matchmaking,
    ),
    SERVER_HEALTH_TABLE: GoldTargetSpec(
        topics=(SERVER_METRICS_TOPIC,),
        dimension_table="servers",
        enricher=enrich_server_health,
    ),
    ANTI_CHEAT_TABLE: GoldTargetSpec(
        topics=(GAMEPLAY_TOPIC, REPORTS_TOPIC),
        dimension_table="players",
        enricher=enrich_anti_cheat_flags,
    ),
    LIVE_REVENUE_TABLE: GoldTargetSpec(
        topics=(PURCHASES_TOPIC,),
    ),
}


def _checkpoint_has_offsets(
    spark: SparkSession, checkpoint_path: str
) -> bool:
    return path_exists(spark, f"{checkpoint_path.rstrip('/')}/offsets")


def _read_silver_stream(
    spark: SparkSession,
    topic: str,
    *,
    checkpoint_path: str,
    starting_version: int,
    silver_root: str,
) -> DataFrame:
    """Open a Silver Delta stream, honoring startingVersion once."""

    path = silver_paths(topic, silver_root=silver_root).silver
    reader = spark.readStream.format("delta")
    if not _checkpoint_has_offsets(spark, checkpoint_path):
        reader = reader.option(
            "startingVersion", str(starting_version)
        )
    return reader.option("skipChangeCommits", "true").load(path)


def _read_current_dimension(
    spark: SparkSession, silver_root: str, table: str
) -> DataFrame | None:
    path = f"{silver_root.rstrip('/')}/dim_{table}"
    if not path_exists(spark, path):
        return None
    return read_delta(spark, path)


def _silver_sources(
    spark: SparkSession,
    table: str,
    paths: GoldPaths,
    args: argparse.Namespace,
) -> list[DataFrame]:
    """Open each Silver source for a target with the configured watermark."""

    spec = _TARGET_SPECS[table]
    sources: list[DataFrame] = []
    for topic in spec.topics:
        source = _read_silver_stream(
            spark,
            topic,
            checkpoint_path=paths.checkpoint,
            starting_version=args.starting_version,
            silver_root=args.silver_root,
        )
        sources.append(source.withWatermark("event_time", args.watermark_delay))
    return sources


def _enrich_batch(
    spark: SparkSession,
    batch_df: DataFrame,
    *,
    target: str,
    silver_root: str,
) -> DataFrame:
    """Attach current dimension context to one microbatch when required."""

    spec = _TARGET_SPECS[target]
    if spec.enricher is None:
        return batch_df
    if spec.dimension_table is None:
        raise ValueError(f"target {target!r} has an enricher but no dimension table")
    dimension = _read_current_dimension(
        spark, silver_root, spec.dimension_table
    )
    return spec.enricher(batch_df, dimension)


def merge_gold_rows(
    rows: DataFrame,
    path: str,
    table: str,
) -> None:
    """Upsert one Gold microbatch into its Delta table via natural keys."""

    view = f"_gold_merge_{table}_{uuid.uuid4().hex}"
    columns = GOLD_COLUMNS[table]
    keys = GOLD_PRIMARY_KEYS[table]
    target_columns = ", ".join(f"`{column}`" for column in columns)
    source_columns = ", ".join(
        f"source.`{column}`" for column in columns
    )
    on_clause = " AND ".join(
        f"target.`{key}` = source.`{key}`" for key in keys
    )
    updates = ", ".join(
        f"`{column}` = source.`{column}`"
        for column in columns
        if column not in keys
    )

    session = rows.sparkSession
    rows.createOrReplaceTempView(view)
    try:
        matched_clause = (
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            if updates
            else ""
        )
        session.sql(
            f"MERGE INTO {delta_identifier(path)} AS target "
            f"USING {view} AS source "
            f"ON {on_clause} "
            f"{matched_clause}"
            "WHEN NOT MATCHED THEN "
            f"INSERT ({target_columns}) VALUES ({source_columns})"
        )
    finally:
        try:
            session.catalog.dropTempView(view)
        except Exception:
            pass


def process_batch(
    spark: SparkSession,
    batch_df: DataFrame,
    *,
    target: str,
    paths: GoldPaths,
    silver_root: str,
    postgres_settings: PostgresSettings,
) -> None:
    """Merge enriched updates into Delta, then upsert them into Postgres."""

    write_time = datetime.now(UTC)
    rows = _enrich_batch(
        spark,
        batch_df,
        target=target,
        silver_root=silver_root,
    )
    rows = rows.withColumn(
        "updated_at", F.lit(write_time).cast(TimestampType())
    ).select(*[F.col(column) for column in GOLD_COLUMNS[target]])
    rows = rows.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        if rows.isEmpty():
            return
        # Delta is the durable analytical record; Postgres mirrors it second.
        merge_gold_rows(rows, paths.gold, target)
        collected = [
            tuple(row[column] for column in GOLD_COLUMNS[target])
            for row in rows.collect()
        ]
        upsert_rows(
            postgres_settings,
            table=target,
            columns=GOLD_COLUMNS[target],
            keys=SERVING_PRIMARY_KEYS[target],
            rows=collected,
            conflict_condition=SERVING_CONFLICT_CONDITIONS.get(target),
        )
    finally:
        rows.unpersist()


def _aggregate_updates(
    table: str,
    sources: list[DataFrame],
    args: argparse.Namespace,
) -> DataFrame:
    """Build the update-mode aggregation for one Gold target."""

    if table == LIVE_CCU_TABLE:
        return aggregate_live_ccu(
            sources[0], window_duration=args.window_duration
        )
    if table == LIVE_MATCHMAKING_TABLE:
        return aggregate_live_matchmaking(
            sources[0], window_duration=args.window_duration
        )
    if table == SERVER_HEALTH_TABLE:
        return aggregate_server_health(
            sources[0],
            window_duration=args.window_duration,
            snapshot_interval_seconds=args.snapshot_interval_seconds,
        )
    if table == ANTI_CHEAT_TABLE:
        features = normalize_anti_cheat_events(sources[0], sources[1])
        return aggregate_anti_cheat_features(
            features,
            feature_window=args.feature_window,
            thresholds=args.thresholds,
        )
    if table == LIVE_REVENUE_TABLE:
        return aggregate_live_revenue(
            sources[0], window_duration=args.window_duration
        )
    raise ValueError(f"unknown Gold target: {table!r}")


def _start_query(
    spark: SparkSession,
    target: str,
    paths: GoldPaths,
    args: argparse.Namespace,
    postgres_settings: PostgresSettings,
) -> StreamingQuery:
    """Start one update-mode Gold stream reading Silver and upserting rows."""

    sources = _silver_sources(spark, target, paths, args)
    updates = _aggregate_updates(target, sources, args)

    def write_batch(batch_df: DataFrame, _batch_id: int) -> None:
        process_batch(
            spark,
            batch_df,
            target=target,
            paths=paths,
            silver_root=args.silver_root,
            postgres_settings=postgres_settings,
        )

    return start_foreach_batch_query(
        updates,
        write_batch,
        checkpoint_location=paths.checkpoint,
        query_name=f"gold-{target}",
        once=args.once,
        trigger_interval=args.trigger_interval,
        output_mode="update",
    )


def _add_anti_cheat_arguments(
    parser: argparse.ArgumentParser, defaults: AntiCheatThresholds
) -> None:
    parser.add_argument(
        "--min-damage-events",
        type=int,
        default=defaults.min_damage_events,
    )
    parser.add_argument(
        "--aim-accuracy-threshold",
        type=float,
        default=defaults.aim_accuracy,
    )
    parser.add_argument(
        "--aim-headshot-rate-threshold",
        type=float,
        default=defaults.aim_headshot_rate,
    )
    parser.add_argument(
        "--reaction-time-threshold-ms",
        type=float,
        default=defaults.reaction_time_ms,
    )
    parser.add_argument(
        "--info-pre-aim-ratio-threshold",
        type=float,
        default=defaults.info_pre_aim_ratio,
    )
    parser.add_argument(
        "--min-reports",
        type=int,
        default=defaults.min_reports,
    )


def _add_postgres_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--postgres-host", default="postgres")
    parser.add_argument("--postgres-port", type=int, default=5432)
    parser.add_argument("--postgres-db", default=None)
    parser.add_argument("--postgres-user", default=None)
    parser.add_argument("--postgres-password", default=None)
    parser.add_argument(
        "--serving-schema-sql",
        default=str(DEFAULT_SERVING_DDL_PATH),
    )


def _thresholds_from_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> AntiCheatThresholds:
    if args.min_damage_events < 0:
        parser.error("--min-damage-events must be zero or greater")
    if args.min_reports < 0:
        parser.error("--min-reports must be zero or greater")
    for name in (
        "aim_accuracy_threshold",
        "aim_headshot_rate_threshold",
        "info_pre_aim_ratio_threshold",
    ):
        if not 0.0 <= getattr(args, name) <= 1.0:
            parser.error(f"--{name.replace('_', '-')} must be between 0 and 1")
    if args.reaction_time_threshold_ms < 0:
        parser.error(
            "--reaction-time-threshold-ms must be zero or greater"
        )
    return AntiCheatThresholds(
        min_damage_events=args.min_damage_events,
        aim_accuracy=args.aim_accuracy_threshold,
        aim_headshot_rate=args.aim_headshot_rate_threshold,
        reaction_time_ms=args.reaction_time_threshold_ms,
        info_pre_aim_ratio=args.info_pre_aim_ratio_threshold,
        min_reports=args.min_reports,
    )


def _validate_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    if not args.once and not args.trigger_interval.strip():
        parser.error("--trigger-interval must not be empty")
    if args.starting_version < 0:
        parser.error("--starting-version must be zero or greater")
    if args.snapshot_interval_seconds <= 0:
        parser.error("--snapshot-interval-seconds must be greater than zero")
    for name in ("window_duration", "feature_window"):
        try:
            seconds = parse_duration_seconds(getattr(args, name))
        except ValueError as exc:
            parser.error(str(exc))
        if seconds <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    try:
        parse_duration_seconds(args.watermark_delay)
    except ValueError as exc:
        parser.error(str(exc))


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    defaults = AntiCheatThresholds()
    parser = argparse.ArgumentParser(
        description=(
            "Stream Silver Delta tables into live Gold Delta tables and "
            "Postgres serving tables. With no --target, all five Gold "
            "products run as independent queries."
        )
    )
    parser.add_argument(
        "--target",
        action="append",
        choices=GOLD_TABLES,
        dest="targets",
        help="Gold table to build; may be repeated. Defaults to all tables.",
    )
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument(
        "--checkpoint-root", default=DEFAULT_CHECKPOINT_ROOT
    )
    parser.add_argument(
        "--trigger-interval", default=DEFAULT_TRIGGER_INTERVAL
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process everything currently available, then exit.",
    )
    parser.add_argument(
        "--starting-version",
        type=int,
        default=0,
        help="Silver Delta version to start a new read stream from.",
    )
    parser.add_argument(
        "--watermark-delay",
        default=DEFAULT_WATERMARK_DELAY,
        help="Event-time lateness allowance, for example '2 hours'.",
    )
    parser.add_argument(
        "--window-duration",
        default=DEFAULT_WINDOW_DURATION,
        help="Tumbling window for live metrics, for example '1 minute'.",
    )
    parser.add_argument(
        "--feature-window",
        default=DEFAULT_FEATURE_WINDOW,
        help="Tumbling feature window for anti-cheat, for example '1 hour'.",
    )
    parser.add_argument(
        "--snapshot-interval-seconds",
        type=float,
        default=DEFAULT_SNAPSHOT_INTERVAL_SECONDS,
        help="Seconds between server metric snapshots for degraded time.",
    )
    _add_anti_cheat_arguments(parser, defaults)
    _add_postgres_arguments(parser)

    args = parser.parse_args(argv)
    args.targets = list(dict.fromkeys(args.targets or GOLD_TABLES))
    _validate_args(parser, args)
    args.thresholds = _thresholds_from_args(parser, args)
    return args


def _prepare_targets(
    spark: SparkSession, args: argparse.Namespace
) -> list[tuple[str, GoldPaths]]:
    """Create Gold Delta tables first, then stable stream identities."""

    targets = [
        (
            table,
            gold_paths(
                table,
                gold_root=args.gold_root,
                checkpoint_root=args.checkpoint_root,
            ),
        )
        for table in args.targets
    ]
    for table, paths in targets:
        ensure_delta_table(
            spark,
            DeltaTableSpec(
                paths.gold,
                GOLD_SCHEMAS[table],
                append_only=False,
            ),
        )
    for _table, paths in targets:
        load_or_create_stream_id(
            spark,
            paths.checkpoint,
            identity_file=GOLD_STREAM_ID_FILE,
        )
    return targets


def run(args: argparse.Namespace) -> None:
    """Start all requested Gold streams and wait for them to finish."""

    suffix = stream_app_suffix(args.targets, GOLD_TABLES)
    spark = build_spark_session(f"gold-streaming-{suffix}")
    postgres_settings = PostgresSettings.from_env(
        host=args.postgres_host,
        port=args.postgres_port,
        dbname=args.postgres_db,
        user=args.postgres_user,
        password=args.postgres_password,
    )
    with managed_streaming_queries(spark) as queries:
        try:
            apply_schema_sql(
                postgres_settings, args.serving_schema_sql
            )
        except Exception as exc:
            raise RuntimeError(
                "failed to initialize Postgres serving schema at "
                f"{postgres_settings.host}:{postgres_settings.port}/"
                f"{postgres_settings.dbname}: {exc}"
            ) from exc

        targets = _prepare_targets(spark, args)
        for table, paths in targets:
            queries.append(
                _start_query(
                    spark,
                    table,
                    paths,
                    args,
                    postgres_settings,
                )
            )
            print(
                f"Started gold-{table}: "
                f"gold={paths.gold} "
                f"checkpoint={paths.checkpoint}",
                flush=True,
            )

        wait_for_queries(queries, expect_completion=args.once)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        run(args)
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
