"""
Extract NBA games from ESPN's public scoreboard API and load them into Snowflake.

Each game (ESPN "event") is stored as one row of raw JSON in RAW.ESPN_NBA_EVENTS.
Loads use MERGE on event_id, so re-running a date is safe (idempotent): games that
were "in progress" or "scheduled" on an earlier run get overwritten with final scores.

Usage (from the repo root; Snowflake credentials are read from .env):
    # daily incremental (what Airflow runs): end date + 2 lookback days
    uv run python extract/espn_nba_extract.py --end-date 2026-12-07 --lookback-days 2

    # one-time backfill of the season so far
    uv run python extract/espn_nba_extract.py --start-date 2026-10-01 --end-date 2026-12-07

    # test the API without touching Snowflake
    uv run python extract/espn_nba_extract.py --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import date, datetime, timedelta

import requests
import snowflake.connector
from dotenv import load_dotenv

SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
RAW_TABLE = "ESPN_NBA_EVENTS"
BATCH_SIZE = 200

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("espn_nba_extract")


# ---------------------------------------------------------------- extract

def fetch_scoreboard(game_date: date, retries: int = 3) -> dict:
    """Call the ESPN scoreboard for one date (YYYYMMDD, US Eastern game date)."""
    params = {"dates": game_date.strftime("%Y%m%d"), "limit": 100}
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(SCOREBOARD_URL, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            log.warning("ESPN request failed for %s (attempt %d/%d): %s",
                        game_date, attempt, retries, exc)
            if attempt == retries:
                raise
            time.sleep(2 ** attempt)
    return {}


def parse_events(payload: dict, game_date: date) -> list[tuple[str, str, str]]:
    """Turn a scoreboard response into (event_id, game_date, event_json) rows."""
    rows = []
    for event in payload.get("events", []):
        event_id = event.get("id")
        if not event_id:
            continue
        rows.append((str(event_id), game_date.isoformat(), json.dumps(event)))
    return rows


def extract_range(start: date, end: date) -> list[tuple[str, str, str]]:
    rows: list[tuple[str, str, str]] = []
    day = start
    while day <= end:
        events = parse_events(fetch_scoreboard(day), day)
        log.info("%s: %d games", day, len(events))
        rows.extend(events)
        day += timedelta(days=1)
        time.sleep(0.3)  # be polite to an unofficial API
    return rows


# ---------------------------------------------------------------- load

def snowflake_auth_kwargs() -> dict:
    """Password-free Snowflake auth.

    Uses key-pair auth when SNOWFLAKE_PRIVATE_KEY_PATH is set, otherwise a
    programmatic access token (SNOWFLAKE_PAT), which drivers accept in place of a password.
    """
    key_path = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
    if key_path:
        kwargs = {
            "authenticator": "SNOWFLAKE_JWT",
            "private_key_file": os.path.expanduser(key_path),
        }
        if os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"):
            kwargs["private_key_file_pwd"] = os.environ["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"]
        return kwargs
    if os.getenv("SNOWFLAKE_PAT"):
        return {"password": os.environ["SNOWFLAKE_PAT"]}
    raise RuntimeError("Set SNOWFLAKE_PRIVATE_KEY_PATH (key pair) or SNOWFLAKE_PAT in .env")


def get_connection():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        **snowflake_auth_kwargs(),
        role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.getenv("SNOWFLAKE_RAW_SCHEMA", "RAW"),
    )


DDL = f"""
create table if not exists {RAW_TABLE} (
    event_id    varchar not null,
    game_date   date    not null,
    raw         variant not null,
    _loaded_at  timestamp_ntz not null
)
"""


def load_rows(rows: list[tuple[str, str, str]]) -> None:
    if not rows:
        log.info("No games to load.")
        return

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(DDL)
        cur.execute(f"create or replace temporary table {RAW_TABLE}_STAGE like {RAW_TABLE}")

        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i:i + BATCH_SIZE]
            values_sql = ", ".join(["(%s, %s, %s)"] * len(batch))
            params = [v for row in batch for v in row]
            # PARSE_JSON is not allowed inside VALUES, so select from VALUES instead
            cur.execute(
                f"""
                insert into {RAW_TABLE}_STAGE (event_id, game_date, raw, _loaded_at)
                select column1, to_date(column2), parse_json(column3), current_timestamp()::timestamp_ntz
                from values {values_sql}
                """,
                params,
            )

        cur.execute(f"""
            merge into {RAW_TABLE} t
            using {RAW_TABLE}_STAGE s
              on t.event_id = s.event_id
            when matched then update set
              game_date = s.game_date, raw = s.raw, _loaded_at = s._loaded_at
            when not matched then insert (event_id, game_date, raw, _loaded_at)
              values (s.event_id, s.game_date, s.raw, s._loaded_at)
        """)
        log.info("Merged %d games into %s (inserted/updated: %s)",
                 len(rows), RAW_TABLE, cur.fetchone())
    finally:
        conn.close()


# ---------------------------------------------------------------- cli

def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--end-date", default=date.today().isoformat(),
                        help="Last game date to pull (YYYY-MM-DD). Default: today.")
    parser.add_argument("--start-date", help="First game date (YYYY-MM-DD). Overrides --lookback-days.")
    parser.add_argument("--lookback-days", type=int, default=2,
                        help="Days before end date to re-pull, to catch late finals. Default: 2.")
    parser.add_argument("--dry-run", action="store_true", help="Extract only, skip Snowflake.")
    args = parser.parse_args()

    end = datetime.strptime(args.end_date, "%Y-%m-%d").date()
    start = (datetime.strptime(args.start_date, "%Y-%m-%d").date()
             if args.start_date else end - timedelta(days=args.lookback_days))

    rows = extract_range(start, end)
    log.info("Extracted %d games from %s to %s", len(rows), start, end)
    if args.dry_run:
        return
    load_rows(rows)


if __name__ == "__main__":
    main()
