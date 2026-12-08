-- One row per NBA team, using the most recent name/logo ESPN reported.

with team_games as (

    select
        tg.*,
        g.start_time_utc
    from {{ ref('stg_nba__team_games') }} tg
    inner join {{ ref('stg_nba__games') }} g
        on tg.game_id = g.game_id
    where g.season_type_id in (2, 3)

)

select
    team_id,
    team_abbr,
    team_name,
    team_location,
    team_logo_url
from team_games
qualify row_number() over (partition by team_id order by start_time_utc desc) = 1
