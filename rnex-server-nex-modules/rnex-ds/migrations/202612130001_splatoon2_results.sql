CREATE SCHEMA IF NOT EXISTS splatoon2;

CREATE TABLE IF NOT EXISTS splatoon2.battle_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    player_pid bigint NOT NULL,
    battle_type text NOT NULL CHECK (battle_type IN ('regular', 'gachi', 'league', 'x')),
    method_id smallint NOT NULL,
    payload bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS battle_results_player_received_idx
    ON splatoon2.battle_results (player_pid, received_at DESC);

CREATE TABLE IF NOT EXISTS splatoon2.festival_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    player_pid bigint NOT NULL,
    method_id smallint NOT NULL,
    payload bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS festival_results_player_received_idx
    ON splatoon2.festival_results (player_pid, received_at DESC);

CREATE TABLE IF NOT EXISTS splatoon2.coop_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    player_pid bigint NOT NULL,
    method_id smallint NOT NULL,
    payload bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS coop_results_player_received_idx
    ON splatoon2.coop_results (player_pid, received_at DESC);

CREATE TABLE IF NOT EXISTS splatoon2.time_attack_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    player_pid bigint NOT NULL,
    method_id smallint NOT NULL,
    payload bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS time_attack_results_player_received_idx
    ON splatoon2.time_attack_results (player_pid, received_at DESC);

CREATE TABLE IF NOT EXISTS splatoon2.play_logs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    player_pid bigint NOT NULL,
    prepare_payload bytea NOT NULL,
    object_key text UNIQUE,
    prepared_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS play_logs_player_prepared_idx
    ON splatoon2.play_logs (player_pid, prepared_at DESC);