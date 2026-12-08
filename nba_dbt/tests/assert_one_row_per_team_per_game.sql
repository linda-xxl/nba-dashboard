-- Fails if any team appears more than once in the same game.
select game_id, team_id, count(*) as n
from {{ ref('fct_team_games') }}
group by 1, 2
having count(*) > 1
