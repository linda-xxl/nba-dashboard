"""
NBA Season Pulse: Streamlit dashboard on top of the dbt marts in Snowflake.

Run from the repo root (Snowflake credentials are read from .env):
    uv run streamlit run streamlit_app/app.py
"""

from __future__ import annotations

import os

import altair as alt
import pandas as pd
import snowflake.connector
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(page_title="NBA Season Pulse", page_icon="🏀", layout="wide")

# Validated categorical order (dataviz reference palette); win/loss use the diverging pair.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
POSITIVE, NEGATIVE, NEUTRAL = "#257de0", "#ec4647", "#bdbdbd"
SCHEMA = os.getenv("SNOWFLAKE_ANALYTICS_SCHEMA", "ANALYTICS")


# ---------------------------------------------------------------- data access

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


@st.cache_resource
def get_conn():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        **snowflake_auth_kwargs(),
        role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=SCHEMA,
    )


@st.cache_data(ttl=3600)
def run_query(sql: str) -> pd.DataFrame:
    cur = get_conn().cursor()
    try:
        cur.execute(sql)
        df = cur.fetch_pandas_all()
    finally:
        cur.close()
    df.columns = [c.lower() for c in df.columns]
    return df


standings = run_query(f"select * from {SCHEMA}.TEAM_SEASON_SUMMARY")
games = run_query(f"select * from {SCHEMA}.FCT_TEAM_GAMES where season_type_id = 2")

if standings.empty:
    st.warning("No data yet. Run the extract and `dbt build` first.")
    st.stop()

games["game_date"] = pd.to_datetime(games["game_date"])

# ---------------------------------------------------------------- header + filters

st.title("🏀 NBA Season Pulse")
st.caption(
    f"ESPN scoreboard API → Snowflake → dbt → Streamlit, refreshed daily by Airflow. "
    f"Data through **{games['game_date'].max():%b %d, %Y}**."
)

seasons = sorted(standings["season_year"].unique(), reverse=True)
teams = standings.sort_values("team_name")["team_name"].tolist()

f1, f2, f3 = st.columns([1, 2, 3])
season = f1.selectbox("Season", seasons, format_func=lambda y: f"{y - 1}-{str(y)[-2:]}")
team = f2.selectbox("Focus team", teams, index=teams.index("Chicago Bulls") if "Chicago Bulls" in teams else 0)
compare = f3.multiselect(
    "Compare cumulative wins (up to 4 teams)", teams,
    default=[team], max_selections=4,
)

season_standings = standings[standings["season_year"] == season].copy()
season_games = games[games["season_year"] == season].copy()
row = season_standings[season_standings["team_name"] == team].iloc[0]

# ---------------------------------------------------------------- KPI tiles

rank = int(season_standings["win_pct"].rank(ascending=False, method="min")[row.name])
k = st.columns(6)
k[0].metric("Record", f"{row.wins}-{row.losses}", f"#{rank} in league", delta_color="off")
k[1].metric("Win %", f"{row.win_pct:.3f}")
k[2].metric("Points / game", f"{row.points_per_game:.1f}")
k[3].metric("Opp. points / game", f"{row.opp_points_per_game:.1f}")
k[4].metric("Avg point diff", f"{row.avg_point_diff:+.1f}")
k[5].metric("Last 10 · Streak", f"{row.last10_record} · {row.current_streak}")

st.divider()

# ---------------------------------------------------------------- row 1: point diff ranking + team game log

c1, c2 = st.columns(2)

with c1:
    st.subheader("Who is actually good? Average point differential")
    st.caption("Point differential predicts future wins better than record. Focus team is outlined.")
    pdiff = season_standings.assign(
        direction=lambda d: d["avg_point_diff"].ge(0).map({True: "Outscoring", False: "Outscored"}),
        is_focus=lambda d: d["team_name"].eq(team),
    )
    bars = (
        alt.Chart(pdiff)
        .mark_bar(cornerRadiusEnd=4, height=12)
        .encode(
            y=alt.Y("team_abbr:N", sort="-x", title=None),
            x=alt.X("avg_point_diff:Q", title="Avg point differential"),
            color=alt.Color("direction:N", title=None,
                            scale=alt.Scale(domain=["Outscoring", "Outscored"], range=[POSITIVE, NEGATIVE]),
                            legend=alt.Legend(orient="top")),
            stroke=alt.condition("datum.is_focus", alt.value("#191919"), alt.value("transparent")),
            strokeWidth=alt.condition("datum.is_focus", alt.value(2), alt.value(0)),
            tooltip=[
                alt.Tooltip("team_name:N", title="Team"),
                alt.Tooltip("avg_point_diff:Q", title="Avg diff", format="+.1f"),
                alt.Tooltip("wins:Q", title="W"),
                alt.Tooltip("losses:Q", title="L"),
            ],
        )
        .properties(height=560)
    )
    st.altair_chart(bars, width="stretch")

with c2:
    st.subheader(f"{team}: game-by-game margin")
    st.caption("Each bar is one game. Blue = win, red = loss. Hover for opponent and top scorer.")
    log = season_games[season_games["team_name"] == team].sort_values("game_date").assign(
        result=lambda d: d["is_win"].map({1: "Win", 0: "Loss"}),
        matchup=lambda d: d.apply(
            lambda r: ("vs " if r.home_away == "home" else "@ ") + r.opponent_abbr, axis=1),
        score=lambda d: d["points_for"].astype(int).astype(str) + "-" + d["points_against"].astype(int).astype(str),
    )
    margin = (
        alt.Chart(log)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X("team_game_number:O", title="Game #", axis=alt.Axis(labelAngle=0, labelOverlap=True)),
            y=alt.Y("point_diff:Q", title="Point margin"),
            color=alt.Color("result:N", title=None,
                            scale=alt.Scale(domain=["Win", "Loss"], range=[POSITIVE, NEGATIVE]),
                            legend=alt.Legend(orient="top")),
            tooltip=[
                alt.Tooltip("game_date:T", title="Date", format="%b %d"),
                alt.Tooltip("matchup:N", title="Game"),
                alt.Tooltip("score:N", title="Score"),
                alt.Tooltip("top_scorer:N", title="Top scorer"),
                alt.Tooltip("top_scorer_points:Q", title="Pts"),
            ],
        )
        .properties(height=260)
    )
    st.altair_chart(margin, width="stretch")

    st.subheader("Race to the top: cumulative wins")
    race_teams = compare or [team]
    race = season_games[season_games["team_name"].isin(race_teams)]
    color_scale = alt.Scale(domain=race_teams, range=SERIES[: len(race_teams)])  # color follows selection order
    hover = alt.selection_point(fields=["team_game_number"], nearest=True, on="mouseover", empty=False)
    base = alt.Chart(race).encode(
        x=alt.X("team_game_number:Q", title="Game #"),
        y=alt.Y("cumulative_wins:Q", title="Wins"),
        color=alt.Color("team_name:N", title=None, scale=color_scale, legend=alt.Legend(orient="top")),
    )
    lines = base.mark_line(strokeWidth=2)
    points = base.mark_point(size=64, filled=True).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("team_name:N", title="Team"),
                 alt.Tooltip("team_game_number:Q", title="Game #"),
                 alt.Tooltip("cumulative_wins:Q", title="Wins")],
    ).add_params(hover)
    rule = alt.Chart(race).mark_rule(color=NEUTRAL).encode(x="team_game_number:Q").transform_filter(hover)
    st.altair_chart((lines + points + rule).properties(height=260), width="stretch")

st.divider()

# ---------------------------------------------------------------- row 2: offense vs defense + scoreboard

c3, c4 = st.columns(2)

with c3:
    st.subheader("Offense vs defense")
    st.caption("Top-left = scores a lot, allows little. Dashed lines are league averages.")
    od = season_standings.assign(is_focus=lambda d: d["team_name"].eq(team).map({True: team, False: "Other teams"}))
    scatter = (
        alt.Chart(od)
        .mark_circle(size=90, stroke="white", strokeWidth=2)
        .encode(
            x=alt.X("opp_points_per_game:Q", title="Points allowed / game (lower is better)",
                    scale=alt.Scale(zero=False)),
            y=alt.Y("points_per_game:Q", title="Points scored / game", scale=alt.Scale(zero=False)),
            color=alt.Color("is_focus:N", title=None,
                            scale=alt.Scale(domain=[team, "Other teams"], range=[SERIES[1], NEUTRAL]),
                            legend=alt.Legend(orient="top")),
            tooltip=[alt.Tooltip("team_name:N", title="Team"),
                     alt.Tooltip("points_per_game:Q", title="PPG", format=".1f"),
                     alt.Tooltip("opp_points_per_game:Q", title="Opp PPG", format=".1f")],
        )
    )
    labels = alt.Chart(od).mark_text(dy=-10, fontSize=10, color="#666666").encode(
        x="opp_points_per_game:Q", y="points_per_game:Q", text="team_abbr:N")
    avg_x = alt.Chart(od).mark_rule(strokeDash=[4, 4], color=NEUTRAL).encode(x="mean(opp_points_per_game):Q")
    avg_y = alt.Chart(od).mark_rule(strokeDash=[4, 4], color=NEUTRAL).encode(y="mean(points_per_game):Q")
    st.altair_chart((avg_x + avg_y + scatter + labels).properties(height=420), width="stretch")

with c4:
    st.subheader("Scoreboard")
    dates = sorted(season_games["game_date"].dt.date.unique(), reverse=True)
    picked = st.selectbox("Game date", dates, format_func=lambda d: d.strftime("%a %b %d, %Y"))
    day = season_games[(season_games["game_date"].dt.date == picked) & (season_games["home_away"] == "home")]
    board = pd.DataFrame({
        "Away": day["opponent_abbr"],
        "Score": day["points_against"].astype(int).astype(str) + " - " + day["points_for"].astype(int).astype(str),
        "Home": day["team_abbr"],
        "Top home scorer": day["top_scorer"] + " (" + day["top_scorer_points"].astype("Int64").astype(str) + ")",
        "Venue": day["venue_name"],
        "Attendance": day["attendance"],
    })
    st.dataframe(board, hide_index=True, width="stretch")

st.divider()

# ---------------------------------------------------------------- standings table

st.subheader("Standings")
table = season_standings.sort_values(["win_pct", "avg_point_diff"], ascending=False)[[
    "team_logo_url", "team_name", "wins", "losses", "win_pct", "points_per_game",
    "opp_points_per_game", "avg_point_diff", "home_record", "away_record",
    "last10_record", "current_streak",
]]
st.dataframe(
    table,
    hide_index=True,
    width="stretch",
    column_config={
        "team_logo_url": st.column_config.ImageColumn("", width="small"),
        "team_name": "Team",
        "wins": "W", "losses": "L",
        "win_pct": st.column_config.NumberColumn("Win %", format="%.3f"),
        "points_per_game": st.column_config.NumberColumn("PPG", format="%.1f"),
        "opp_points_per_game": st.column_config.NumberColumn("Opp PPG", format="%.1f"),
        "avg_point_diff": st.column_config.NumberColumn("Diff", format="%+.1f"),
        "home_record": "Home", "away_record": "Away",
        "last10_record": "L10", "current_streak": "Streak",
    },
)
