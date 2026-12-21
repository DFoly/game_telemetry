"""Wire configuration, world state, scheduler, pacing and a sink into one run."""

from __future__ import annotations

from .behavior import begin_region_schedule
from .clock import Pacer, Scheduler, SimulationClock
from .config import ScenarioConfig
from .dims import generate_dimensions
from .noise import DeliveryPolicy
from .servers import begin_server_metrics, init_servers
from .sinks import Sink
from .world import World


def run_simulation(config: ScenarioConfig, sink: Sink, *, speed: float = 0.0) -> World:
    """Run a scenario until its configured end time.

    ``speed=0`` runs as fast as possible. ``speed=1`` follows wall-clock time
    after the warm-up period. The sink is always closed before returning.
    """

    try:
        pacer = Pacer(config.start_time, speed)
        scheduler = Scheduler()
        clock = SimulationClock(now=config.warmup_start)
        world = World(
            config=config,
            dims=generate_dimensions(config),
            scheduler=scheduler,
            clock=clock,
            sink=sink,
            delivery=DeliveryPolicy.from_config(config),
            run_end=config.end_time,
        )
        init_servers(world)

        for region in config.regions:
            begin_region_schedule(world, region.name)
        begin_server_metrics(world)

        while scheduler:
            at, callback = scheduler.pop()
            if at >= config.end_time:
                break
            pacer.wait_until(at)
            clock.advance_to(at)
            callback()
        return world
    finally:
        sink.close()
