-- One row per team per COMPLETED regular-season or playoff game, with the opponent's
-- score attached and running season totals. Grain: game_id x team_id.

with team_games as (

    select * from {{ ref('stg_nba__team_games') }}

),

games as (

    select * from {{ ref('stg_nba__games') }}
    where is_completed
      and season_type_id in (2, 3)   -- 2 = regular season, 3 = postseason (drops preseason)

),

joined as (

    select
        tg.game_id,
        g.game_date,
        g.start_time_utc,
        g.season_year,
        g.season_type_id,
        g.season_type,
        tg.team_id,
        tg.team_abbr,
        tg.team_name,
        tg.home_away,
        opp.team_id                           as opponent_id,
        opp.team_abbr                         as opponent_abbr,
        tg.points                             as points_for,
        opp.points                            as points_against,
        tg.points - opp.points                as point_diff,
        iff(tg.points > opp.points, 1, 0)     as is_win,
        tg.rebounds,
        tg.assists,
        tg.field_goal_pct,
        tg.three_point_pct,
        tg.free_throw_pct,
        tg.top_scorer,
        tg.top_scorer_points,
        g.venue_name,
        g.attendance
    from team_games tg
    inner join team_games opp
        on tg.game_id = opp.game_id
       and tg.team_id <> opp.team_id
    inner join games g
        on tg.game_id = g.game_id

)

select
    *,
    row_number() over (
        partition by team_id, season_year, season_type_id
        order by start_time_utc, game_id
    )                                                   as team_game_number,
    sum(is_win) over (
        partition by team_id, season_year, season_type_id
        order by start_time_utc, game_id
        rows between unbounded preceding and current row
    )                                                   as cumulative_wins,
    sum(point_diff) over (
        partition by team_id, season_year, season_type_id
        order by start_time_utc, game_id
        rows between unbounded preceding and current row
    )                                                   as cumulative_point_diff
from joined
