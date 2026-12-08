-- One-time Snowflake setup for the NBA pipeline.
-- Run as a role that can create warehouses/databases (e.g. ACCOUNTADMIN or SYSADMIN).

create warehouse if not exists NBA_WH
  warehouse_size = 'XSMALL'
  auto_suspend = 60
  auto_resume = true
  initially_suspended = true;

create database if not exists NBA_DB;
create schema if not exists NBA_DB.RAW;        -- landing zone written by the Python extract
create schema if not exists NBA_DB.ANALYTICS;  -- dbt builds staging + marts here

create table if not exists NBA_DB.RAW.ESPN_NBA_EVENTS (
    event_id    varchar not null,   -- ESPN event (game) id
    game_date   date    not null,   -- US Eastern game date used in the API call
    raw         variant not null,   -- full event JSON from the scoreboard endpoint
    _loaded_at  timestamp_ntz not null
);

-- Quick sanity check after the first load
-- select game_date, count(*) from NBA_DB.RAW.ESPN_NBA_EVENTS group by 1 order by 1 desc;
