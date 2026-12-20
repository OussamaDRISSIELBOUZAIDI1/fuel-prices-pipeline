-- Raw layer: data exactly as published, with no business logic.
-- {schema} is filled in by the loader: "raw" in production, a throwaway schema in tests.
-- Every statement is idempotent, so the script can run before every load.

create schema if not exists {schema};

-- One row per ingestion run: what was loaded, from which file, and how many rows were new.
create table if not exists {schema}.load_log (
    load_id                bigint generated always as identity primary key,
    source                 text        not null,  -- e.g. instantane, annee
    file_name              text        not null,
    as_of                  timestamp   not null,  -- point in time the file describes
    started_at             timestamptz not null default now(),
    finished_at            timestamptz,
    declarations_read      integer,
    declarations_inserted  integer,
    stations_read          integer
);

-- One row per price declaration, including same-price redeclarations.
-- The primary key makes loads idempotent: loading the same file twice adds nothing.
create table if not exists {schema}.price_declarations (
    station_id   bigint        not null,
    fuel_id      smallint      not null,
    fuel_name    text          not null,
    price        numeric(6, 3) not null,  -- euros per litre
    declared_at  timestamp     not null,  -- French local time (Europe/Paris), as published
    load_id      bigint        not null references {schema}.load_log (load_id),
    primary key (station_id, fuel_id, declared_at)
);

-- Latest known description of each station. Its history (SCD2) is built later by a dbt snapshot.
create table if not exists {schema}.stations (
    station_id   bigint primary key,
    postal_code  text,
    city         text,
    address      text,
    latitude     double precision,
    longitude    double precision,
    road_type    text,                 -- R = road, A = motorway
    as_of        timestamp not null,   -- an older file never overwrites a newer description
    load_id      bigint    not null references {schema}.load_log (load_id)
);
