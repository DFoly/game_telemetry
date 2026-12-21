"""CLI entry point for the synthetic telemetry generator."""

from __future__ import annotations

import argparse
import os
from collections.abc import Sequence

from .config import ScenarioConfig, load_config, parse_start_time
from .runner import run_simulation
from .sinks import FileSink, KafkaSink
from .smoke import run_kafka_smoke

DEFAULT_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")


def _add_common_simulation_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", help="YAML scenario path (default: bundled demo scenario)")
    parser.add_argument("--start", help="override start_time with ISO timestamp or 'now'")
    parser.add_argument("--duration-hours", type=float, help="override simulation duration")
    parser.add_argument("--warmup-minutes", type=int, help="override warm-up length")
    parser.add_argument("--seed", type=int, help="override RNG seed")
    parser.add_argument("--producer-id", help="override producer_id")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m generators")
    subparsers = parser.add_subparsers(dest="command", required=True)

    simulate = subparsers.add_parser("simulate", help="generate telemetry events")
    _add_common_simulation_options(simulate)
    simulate.add_argument("--sink", choices=("file", "kafka"), default="file")
    simulate.add_argument("--output-dir", default="data/raw", help="base directory for FileSink")
    simulate.add_argument("--run-id", help="FileSink run identifier (default: window + producer)")
    simulate.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    simulate.add_argument("--topic-prefix", default="", help="prefix for Kafka topic names")
    simulate.add_argument(
        "--speed",
        type=float,
        default=0.0,
        help="0 = as fast as possible; 1 = wall-clock speed; larger values accelerate",
    )

    smoke = subparsers.add_parser(
        "smoke-kafka", help="produce and consume a temporary Kafka topic end to end"
    )
    smoke.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    smoke.add_argument("--timeout-seconds", type=float, default=30.0)
    return parser


def _configured_scenario(args: argparse.Namespace) -> ScenarioConfig:
    config = load_config(args.config)
    overrides: dict[str, object] = {}
    if args.start is not None:
        overrides["start_time"] = parse_start_time(args.start)
    if args.duration_hours is not None:
        overrides["duration_hours"] = args.duration_hours
    if args.warmup_minutes is not None:
        overrides["warmup_minutes"] = args.warmup_minutes
    if args.seed is not None:
        overrides["seed"] = args.seed
    if args.producer_id is not None:
        overrides["producer_id"] = args.producer_id
    return config.with_overrides(**overrides) if overrides else config


def _simulate(args: argparse.Namespace) -> int:
    config = _configured_scenario(args)
    if args.sink == "file":
        run_id = args.run_id or f"{config.start_time:%Y%m%dT%H%M%SZ}-{config.producer_id}"
        sink = FileSink(args.output_dir, run_id=run_id)
        destination = args.output_dir
    else:
        sink = KafkaSink(
            args.bootstrap_servers,
            client_id=f"game-telemetry-{config.producer_id}",
            topic_prefix=args.topic_prefix,
        )
        destination = args.bootstrap_servers

    world = run_simulation(config, sink, speed=args.speed)
    delivered = getattr(sink, "delivered", getattr(sink, "published", 0))
    pacing = "max speed" if args.speed == 0 else f"{args.speed:g}x"
    print(
        f"simulation window {config.start_time.isoformat()} -> {config.end_time.isoformat()} "
        f"({pacing}); emitted {world.events_emitted}, delivered {delivered} to {destination}"
    )
    if world.events_suppressed:
        print(f"suppressed {world.events_suppressed} events outside the publish window")
    return 0


def _smoke(args: argparse.Namespace) -> int:
    delivered = run_kafka_smoke(args.bootstrap_servers, timeout_seconds=args.timeout_seconds)
    print(f"PASS: produced and consumed {delivered} session events via Kafka")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "simulate":
            return _simulate(args)
        if args.command == "smoke-kafka":
            return _smoke(args)
    except KeyboardInterrupt:
        return 130
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
