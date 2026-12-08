-- One row per team per regular season: record, scoring, home/away splits,
-- last-10 form and current streak. Powers the standings view in Streamlit.

with games as (

    select
        *,
        row_number() over (
            partition by team_id, season_year
            order by start_time_utc desc, game_id desc
        ) as rn_desc
    from {{ ref('fct_team_games') }}
    where season_type_id = 2

),

latest as (

    select team_id, season_year, is_win as last_result
    from games
    where rn_desc = 1

),

streaks as (

    -- streak length = games before the first result that differs from the latest one
    select
        g.team_id,
        g.season_year,
        l.last_result,
        coalesce(
            min(case when g.is_win <> l.last_result then g.rn_desc end),
            max(g.rn_desc) + 1
        ) - 1 as streak_length
    from games g
    inner join latest l
        on g.team_id = l.team_id and g.season_year = l.season_year
    group by 1, 2, 3

),

season as (

    select
        team_id,
        season_year,
        count(*)                                                   as games_played,
        sum(is_win)                                                as wins,
        count(*) - sum(is_win)                                     as losses,
        round(avg(points_for), 1)                                  as points_per_game,
        round(avg(points_against), 1)                              as opp_points_per_game,
        round(avg(point_diff), 1)                                  as avg_point_diff,
        sum(iff(home_away = 'home', is_win, 0))                    as home_wins,
        sum(iff(home_away = 'home', 1 - is_win, 0))                as home_losses,
        sum(iff(home_away = 'away', is_win, 0))                    as away_wins,
        sum(iff(home_away = 'away', 1 - is_win, 0))                as away_losses,
        sum(iff(rn_desc <= 10, is_win, 0))                         as last10_wins,
        sum(iff(rn_desc <= 10, 1 - is_win, 0))                     as last10_losses,
        round(avg(three_point_pct), 1)                             as avg_three_point_pct,
        max(game_date)                                             as last_game_date
    from games
    group by 1, 2

)

select
    s.season_year,
    s.team_id,
    t.team_abbr,
    t.team_name,
    t.team_logo_url,
    s.games_played,
    s.wins,
    s.losses,
    round(s.wins / nullif(s.games_played, 0), 3)                   as win_pct,
    s.points_per_game,
    s.opp_points_per_game,
    s.avg_point_diff,
    s.home_wins || '-' || s.home_losses                            as home_record,
    s.away_wins || '-' || s.away_losses                            as away_record,
    s.last10_wins || '-' || s.last10_losses                        as last10_record,
    iff(st.last_result = 1, 'W', 'L') || st.streak_length          as current_streak,
    s.avg_three_point_pct,
    s.last_game_date
from season s
inner join {{ ref('dim_teams') }} t
    on s.team_id = t.team_id
left join streaks st
    on s.team_id = st.team_id and s.season_year = st.season_year
