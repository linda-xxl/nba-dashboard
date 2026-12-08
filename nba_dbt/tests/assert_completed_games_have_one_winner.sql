-- Every completed game should have exactly two team rows and exactly one winner.
select game_id, count(*) as team_rows, sum(is_win) as winners
from {{ ref('fct_team_games') }}
group by 1
having count(*) <> 2 or sum(is_win) <> 1
