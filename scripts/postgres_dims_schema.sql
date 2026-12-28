CREATE SCHEMA IF NOT EXISTS dims;

CREATE TABLE IF NOT EXISTS dims.players (
    player_id TEXT PRIMARY KEY,
    region TEXT NOT NULL,
    country TEXT NOT NULL,
    platform TEXT NOT NULL,
    account_created_at TIMESTAMPTZ NOT NULL,
    birth_year_bucket TEXT NOT NULL,
    email_hash TEXT NOT NULL,
    plan TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dims.devices (
    device_id TEXT PRIMARY KEY,
    player_id TEXT NOT NULL REFERENCES dims.players(player_id) ON DELETE CASCADE,
    platform TEXT NOT NULL,
    operating_system TEXT NOT NULL,
    client_version TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS dims_devices_player_id_idx
    ON dims.devices (player_id);

CREATE TABLE IF NOT EXISTS dims.game_modes (
    game_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    max_team_size INTEGER NOT NULL CHECK (max_team_size > 0),
    ranked BOOLEAN NOT NULL,
    PRIMARY KEY (game_id, mode)
);

CREATE TABLE IF NOT EXISTS dims.servers (
    server_id TEXT PRIMARY KEY,
    region TEXT NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0)
);
