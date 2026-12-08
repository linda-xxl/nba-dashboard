# NBA Season Pulse: an end-to-end data pipeline

Linda Lin

A daily-refreshing NBA analytics pipeline. Airflow pulls every game from ESPN's public scoreboard API, lands the raw JSON in Snowflake, transforms it with dbt, and serves a Streamlit dashboard showing standings, point differential, team trajectories and a daily scoreboard.

MLDS 430 Data Warehousing final project.

## Architecture

```mermaid
flowchart LR
    A[ESPN scoreboard API<br/>site.api.espn.com] -->|Python extract<br/>daily: run date + 2 prior days| B[(Snowflake RAW<br/>ESPN_NBA_EVENTS<br/>VARIANT JSON)]
    B -->|dbt staging views<br/>LATERAL FLATTEN| C[stg_nba__games<br/>stg_nba__team_games]
    C -->|dbt mart tables| D[fct_team_games<br/>dim_teams<br/>team_season_summary]
    D --> E[Streamlit app]
    F[Airflow DAG<br/>daily 4am CT] -.orchestrates.-> A
    F -.-> C
    F -.-> D
```

| Layer | Tool | What happens |
|---|---|---|
| Extract | Python + `requests` | Calls `.../basketball/nba/scoreboard?dates=YYYYMMDD` for each date. No API key needed. |
| Load | Snowflake | One row per game. The full event JSON goes in a `VARIANT` column. `MERGE` on `event_id` makes every load idempotent. |
| Transform | dbt (5 models, 24 tests) | Staging views flatten the nested JSON; mart tables compute results, running totals and standings. |
| Serve | Streamlit + Altair | Interactive dashboard reading the marts. |
| Orchestrate | Airflow | `extract_load → dbt source freshness → dbt run → dbt test`, daily. |

## Why this data source

The ESPN scoreboard endpoint is what ESPN's own site and apps use. It returns every game for a given date as nested JSON, including teams, scores, box-score stats, top performers, venue and attendance. Because new games happen almost every day of the season, the data changes daily, which is what makes scheduled orchestration meaningful. The `dates` parameter also makes a historical backfill trivial.

**Caveat:** the API is public but undocumented, so ESPN could change it. Landing the raw JSON untouched means a schema change only requires updating the staging models, not re-extracting.

## Data model

| Model | Type | Grain | Purpose |
|---|---|---|---|
| `stg_nba__games` | view | game | Game attributes: date, tip-off time, season type, status, venue, attendance |
| `stg_nba__team_games` | view | team × game | Flattens `competitors[]`, pivots `statistics[]` and `leaders[]` into columns |
| `fct_team_games` | table | team × game | Completed games only, with opponent score, win flag, point diff, running game number / wins / point diff |
| `dim_teams` | table | team | Latest team name, abbreviation, logo |
| `team_season_summary` | table | team × season | Standings: W-L, win %, PPG, opp PPG, home/away splits, last 10, current streak |

**Tests:** `unique`/`not_null` on keys, `accepted_values` (home/away, season type, win flag), `relationships` (team games → games, facts → dim_teams), a source freshness check (warn after 36h), plus three singular tests:
- `assert_one_row_per_team_per_game`: no duplicate team rows in a game
- `assert_completed_games_have_one_winner`: every game has exactly two teams and one winner
- `assert_standings_add_up`: wins + losses = games played, and 0 ≤ win % ≤ 1

## Dashboard

- **KPI row** for the focus team: record and league rank, win %, PPG, opponent PPG, average margin, last 10 and streak
- **Average point differential** for all 30 teams (diverging bars, focus team outlined)
- **Game-by-game margin** for the focus team (hover shows opponent, score, top scorer)
- **Cumulative wins race** comparing up to 4 teams
- **Offense vs defense** scatter with league-average reference lines
- **Scoreboard** for any date, plus a sortable **standings table** with team logos

Filters (season, focus team, comparison teams) sit in one row at the top; the scoreboard has its own date picker.

## Repo structure

```
nba_pipeline/
├── extract/espn_nba_extract.py     # API → Snowflake (extract + MERGE load)
├── sql/setup_snowflake.sql         # one-time warehouse / database / schema setup
├── nba_dbt/                        # dbt project
│   ├── dbt_project.yml             # staging = views, marts = tables
│   ├── models/staging/             # sources + staging views + tests
│   ├── models/marts/               # fact, dimension, summary tables + tests
│   ├── tests/                      # singular data tests
│   └── profiles.yml                # reads credentials from env vars (no secrets)
├── airflow/dags/nba_pipeline_dag.py  # daily DAG: extract → freshness → dbt run → dbt test
├── streamlit_app/app.py            # dashboard
├── pyproject.toml / uv.lock        # dependencies, managed with uv (single source of truth)
├── .python-version                 # 3.12, used by uv
└── .env.example                    # copy to .env (git-ignored) and fill in

Generated locally and git-ignored: .env, .venv/, nba_dbt/target/, nba_dbt/logs/, airflow_home/
```

## How to run it

Everything runs through [uv](https://docs.astral.sh/uv/): it installs Python 3.12, creates `.venv` and installs the exact locked dependencies. You never need pip, conda or `source .venv/bin/activate`; just prefix commands with `uv run`.

### Prerequisites

- macOS or Linux with `git` and `openssl`
- A Snowflake account and a role that can create a warehouse and database (`ACCOUNTADMIN` on a trial account)
- uv: `brew install uv` (or `curl -LsSf https://astral.sh/uv/install.sh | sh`)

### 1. Install

```bash
git clone <this-repo-url> nba_pipeline && cd nba_pipeline
uv sync                  # Python 3.12 + locked deps from pyproject.toml / uv.lock into .venv
cp .env.example .env     # filled in during step 2
```

Dependencies live only in `pyproject.toml` and `uv.lock`. To change them, use `uv add <package>` / `uv remove <package>` (this updates both files; commit both). dbt is pinned to 1.11 (`dbt-core` and `dbt-snowflake` `>=1.11,<1.12`) on purpose: 1.12 pulls in `dbt-core-experimental-parser`, whose install can fail with an SSL certificate error.

### 2. Snowflake key-pair auth (one time, no password)

Generate a key pair **outside** the repo, so it can never be committed:

```bash
mkdir -p ../snowflake_keys && cd ../snowflake_keys
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
grep -v "PUBLIC KEY" rsa_key.pub | tr -d '\n'; echo    # prints the key body to paste below
cd -
```

In a Snowsight worksheet (as `ACCOUNTADMIN`), register the public key on your user and check it:

```sql
alter user <your_user> set rsa_public_key = '<key body printed above>';
desc user <your_user>;   -- RSA_PUBLIC_KEY_FP should now show SHA256:...
```

Then fill in `.env`:

- `SNOWFLAKE_ACCOUNT`: your account identifier in `ORGNAME-ACCOUNTNAME` form (Snowsight → account menu → *Account details*)
- `SNOWFLAKE_USER`: your Snowflake login name
- `SNOWFLAKE_PRIVATE_KEY_PATH`: **absolute** path to `rsa_key.p8`. Keep the double quotes if the path has spaces, and don't use `~` (dbt does not expand it).

Alternatively, create a programmatic access token in Snowsight, comment out `SNOWFLAKE_PRIVATE_KEY_PATH`, and set `SNOWFLAKE_PAT` plus `DBT_TARGET=pat`.

### 3. Create the Snowflake objects

Run `sql/setup_snowflake.sql` in a Snowsight worksheet. It creates the `NBA_WH` warehouse, the `NBA_DB` database, the `RAW` and `ANALYTICS` schemas and the raw table. It only uses `create ... if not exists`, so re-running it is safe.

### 4. Load the credentials into your shell (every new terminal)

```bash
set -a && source .env && set +a
```

dbt and Airflow read credentials **only** from environment variables, so run this in each new terminal before steps 6 and 8. The extract and the Streamlit app also find `.env` on their own.

### 5. Backfill the season so far

From the repo root:

```bash
uv run python extract/espn_nba_extract.py --start-date 2026-10-01 --end-date 2026-12-07
```

This takes about a minute (one API call per day). Re-running it is safe because the load `MERGE`s on `event_id`. Preseason games are loaded but filtered out in the marts. Other useful forms:

```bash
uv run python extract/espn_nba_extract.py                          # today + the 2 previous days (the daily run)
uv run python extract/espn_nba_extract.py --dry-run                # call the API only, skip Snowflake
uv run python extract/espn_nba_extract.py --help
```

### 6. Build and test the dbt models

```bash
cd nba_dbt
set -a && source ../.env && set +a     # .env lives in the repo root, one level up (skip if you already did step 4 in this terminal)
uv run dbt debug --profiles-dir .      # must end with "All checks passed!"
uv run dbt build --profiles-dir .      # runs the 5 models and 24 tests in dependency order
uv run dbt source freshness --profiles-dir .                                         # optional: is RAW recent?
uv run dbt docs generate --profiles-dir . && uv run dbt docs serve --profiles-dir . --port 8081   # optional: lineage graph at http://localhost:8081 (8080 is Airflow's)
cd ..
```

`--profiles-dir .` tells dbt to use the `profiles.yml` in this repo (it holds no secrets, only `env_var()` lookups), so nothing needs to go in `~/.dbt/`.

### 7. Launch the dashboard

From the repo root:

```bash
uv run streamlit run streamlit_app/app.py     # opens http://localhost:8501
```

Query results are cached for an hour. After loading new data, use the app menu → *Clear cache* (or restart it) to see it.

### 8. Schedule it with Airflow (extra credit)

Airflow gets its own isolated uv tool environment, so its dependencies never clash with dbt's. The DAG tasks call `uv run`, so they use the project environment from step 1, and each task sources `.env` itself.

```bash
# one-time install (puts an `airflow` command on your PATH)
uv tool install "apache-airflow==2.10.5" --python 3.12 \
  --constraints "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"
```

Then, from the repo root, in every terminal where you use Airflow:

```bash
export AIRFLOW_HOME="$(pwd)/airflow_home"            # Airflow's DB, logs and config (git-ignored)
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow standalone      # first run creates the DB; UI at http://localhost:8080
```

Log in as `admin`. The password is printed in the terminal and saved in `airflow_home/standalone_admin_password.txt`. Turn on `nba_daily_pipeline` and click *Trigger DAG* to run it once. After that it runs every day at 10:00 UTC (4am Chicago standard time, 5am during daylight saving time): `extract_load → dbt source freshness → dbt run → dbt test`.

To run the whole DAG once from the terminal, without the UI:

```bash
airflow db migrate                                   # only needed once, if you never ran `airflow standalone`
airflow dags test nba_daily_pipeline 2026-12-07
```

### Troubleshooting

| Symptom | Fix |
|---|---|
| `JWT token is invalid` | The public key isn't registered on your user, or it is a different key. Compare `desc user <your_user>` → `RSA_PUBLIC_KEY_FP` with `openssl rsa -pubin -in rsa_key.pub -outform DER \| openssl dgst -sha256 -binary \| openssl enc -base64`. Also check that `SNOWFLAKE_USER` is your login name. |
| `Env var required but not provided: 'SNOWFLAKE_ACCOUNT'` (dbt) | You opened a new terminal: run step 4 again. |
| `source: no such file or directory: .env` | You are not in the repo root. `.env` lives in `nba_pipeline/`; from `nba_dbt/` use `source ../.env`. |
| `No such file or directory: '.../rsa_key.p8'` | `SNOWFLAKE_PRIVATE_KEY_PATH` must be an absolute path without `~`, in double quotes if it contains spaces. |
| The Streamlit app says "No data yet" | Run steps 5 and 6 first. |
| Airflow: `You need to initialize the database` | Run `airflow db migrate`, or start with `airflow standalone`. |
| Airflow: `nba_daily_pipeline` is missing from the UI | `AIRFLOW__CORE__DAGS_FOLDER` wasn't exported in the terminal that started Airflow. Stop it, export the 3 variables, and restart. |
| Airflow task: `uv: command not found` | Airflow can't see uv. Run `export UV_BIN="$(which uv)"` before starting Airflow (the DAG reads it when it is parsed, so setting it in `.env` doesn't help). |
| SSL certificate error while installing dbt | Something tried to install dbt 1.12. Keep the 1.11 pin and reinstall with `uv sync`. |

## Where each project requirement lives

| Requirement | Where |
|---|---|
| Extract from an API via Python | `extract/espn_nba_extract.py` (ESPN scoreboard API, retries, polite rate limit) |
| Load raw data into Snowflake | `sql/setup_snowflake.sql` + `load_rows()` in the extract (stage table + `MERGE` into `NBA_DB.RAW.ESPN_NBA_EVENTS`) |
| 2+ dbt models, each a Snowflake table | `nba_dbt/models/marts/`: `fct_team_games`, `dim_teams`, `team_season_summary` are tables; the 2 staging models are views |
| Tests | Generic tests in `_sources.yml`, `_staging.yml`, `_marts.yml`; singular tests in `nba_dbt/tests/`; source freshness check |
| Streamlit app, 2+ interactive components | `streamlit_app/app.py`: season / focus team / comparison / game-date filters, 4 Altair charts with tooltips, KPI tiles, 2 tables |
| Airflow orchestration (extra credit) | `airflow/dags/nba_pipeline_dag.py`: daily, re-pulling the last 3 days so late finals are caught and the data stays live |

## Design decisions

- **ELT, not ETL.** Raw JSON is stored untouched and all parsing happens in dbt, so transformations are versioned, tested and re-runnable without hitting the API again.
- **Idempotent loads.** A temporary stage table plus `MERGE` on `event_id` means re-running any date never creates duplicates.
- **Lookback window.** Each daily run re-pulls the run date plus the previous 2 days, which catches late West Coast finals and corrected scores.
- **Views for staging, tables for marts.** Staging stays cheap and always current; marts are materialized for fast dashboard queries.
- **Point differential first.** The dashboard leads with point differential because it predicts future wins better than win-loss record.
