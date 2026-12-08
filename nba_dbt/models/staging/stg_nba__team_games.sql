-- One row per team per game: flattens competitors[], then pivots each team's
-- box-score statistics[] and game leaders[] into columns.

with source as (

    select * from {{ source('espn', 'espn_nba_events') }}

),

competitors as (

    select
        s.event_id                         as game_id,
        c.value                            as competitor
    from source s,
        lateral flatten(input => s.raw:competitions[0].competitors) c

),

stats as (

    select
        cp.game_id,
        cp.competitor:id::string                           as team_id,
        st.value:name::string                              as stat_name,
        try_to_double(st.value:displayValue::string)       as stat_value
    from competitors cp,
        lateral flatten(input => cp.competitor:statistics, outer => true) st

),

stats_pivot as (

    select
        game_id,
        team_id,
        max(case when stat_name = 'rebounds'      then stat_value end) as rebounds,
        max(case when stat_name = 'assists'       then stat_value end) as assists,
        max(case when stat_name = 'fieldGoalPct'  then stat_value end) as field_goal_pct,
        max(case when stat_name = 'threePointPct' then stat_value end) as three_point_pct,
        max(case when stat_name = 'freeThrowPct'  then stat_value end) as free_throw_pct
    from stats
    group by 1, 2

),

leaders as (

    select
        cp.game_id,
        cp.competitor:id::string as team_id,
        max(case when l.value:name::string = 'points'
                 then as_varchar(l.value:leaders[0].athlete.displayName) end)          as top_scorer,
        max(case when l.value:name::string = 'points'
                 then try_to_number(l.value:leaders[0].displayValue::string) end)      as top_scorer_points
    from competitors cp,
        lateral flatten(input => cp.competitor:leaders, outer => true) l
    group by 1, 2

),

teams as (

    select
        game_id,
        competitor:id::string                         as team_id,
        competitor:team.abbreviation::string          as team_abbr,
        competitor:team.displayName::string           as team_name,
        competitor:team.location::string              as team_location,
        competitor:team.logo::string                  as team_logo_url,
        competitor:homeAway::string                   as home_away,
        competitor:winner::boolean                    as is_winner,
        try_to_number(competitor:score::string)       as points
    from competitors

)

select
    t.game_id,
    t.team_id,
    t.team_abbr,
    t.team_name,
    t.team_location,
    t.team_logo_url,
    t.home_away,
    t.is_winner,
    t.points,
    s.rebounds,
    s.assists,
    s.field_goal_pct,
    s.three_point_pct,
    s.free_throw_pct,
    l.top_scorer,
    l.top_scorer_points
from teams t
left join stats_pivot s
    on t.game_id = s.game_id and t.team_id = s.team_id
left join leaders l
    on t.game_id = l.game_id and t.team_id = l.team_id
