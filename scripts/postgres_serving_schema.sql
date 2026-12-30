CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS serving.live_ccu_1m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    region TEXT NOT NULL,
    platform TEXT NOT NULL,
    active_sessions BIGINT NOT NULL,
    active_players BIGINT NOT NULL,
    logins BIGINT NOT NULL,
    logouts BIGINT NOT NULL,
    heartbeats BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (window_start, region, platform)
);

CREATE TABLE IF NOT EXISTS serving.live_matchmaking_1m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    region TEXT NOT NULL,
    game_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    ranked BOOLEAN NOT NULL,
    max_team_size INTEGER,
    queue_joined BIGINT NOT NULL,
    matches_found BIGINT NOT NULL,
    matches_started BIGINT NOT NULL,
    matches_ended BIGINT NOT NULL,
    matches_in_progress BIGINT NOT NULL,
    queue_time_samples BIGINT NOT NULL,
    queue_time_p50_ms DOUBLE PRECISION,
    queue_time_p95_ms DOUBLE PRECISION,
    queue_time_max_ms DOUBLE PRECISION,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (window_start, region, game_id, mode)
);

CREATE TABLE IF NOT EXISTS serving.server_health_1m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    server_id TEXT NOT NULL,
    region TEXT NOT NULL,
    capacity INTEGER NOT NULL,
    snapshot_count BIGINT NOT NULL,
    ping_p95_ms DOUBLE PRECISION NOT NULL,
    tick_rate_avg_hz DOUBLE PRECISION NOT NULL,
    packet_loss_avg_pct DOUBLE PRECISION NOT NULL,
    cpu_avg_pct DOUBLE PRECISION NOT NULL,
    players_avg DOUBLE PRECISION NOT NULL,
    occupancy_pct DOUBLE PRECISION NOT NULL,
    active_matches_avg DOUBLE PRECISION NOT NULL,
    active_matches_max BIGINT NOT NULL,
    degraded_snapshots BIGINT NOT NULL,
    degraded_seconds DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (window_start, server_id)
);

CREATE TABLE IF NOT EXISTS serving.live_revenue_1m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    region TEXT NOT NULL,
    platform TEXT NOT NULL,
    currency TEXT NOT NULL,
    purchase_count BIGINT NOT NULL,
    refund_count BIGINT NOT NULL,
    gross_revenue_cents BIGINT NOT NULL,
    refund_amount_cents BIGINT NOT NULL,
    net_revenue_cents BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (window_start, region, platform, currency)
);

CREATE TABLE IF NOT EXISTS serving.anti_cheat_flags (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    player_id TEXT NOT NULL PRIMARY KEY,
    region TEXT NOT NULL,
    plan TEXT,
    damage_events BIGINT NOT NULL,
    shots_fired BIGINT NOT NULL,
    shots_hit BIGINT NOT NULL,
    accuracy DOUBLE PRECISION NOT NULL,
    kills BIGINT NOT NULL,
    deaths BIGINT NOT NULL,
    headshots BIGINT NOT NULL,
    headshot_rate DOUBLE PRECISION NOT NULL,
    pre_aimed BIGINT NOT NULL,
    pre_aim_ratio DOUBLE PRECISION NOT NULL,
    mean_reaction_ms DOUBLE PRECISION,
    reports_received BIGINT NOT NULL,
    flag_aim BOOLEAN NOT NULL,
    flag_info BOOLEAN NOT NULL,
    flag_reported BOOLEAN NOT NULL,
    flagged BOOLEAN NOT NULL,
    flag_reasons TEXT[] NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
