-- Wins + losses must equal games played, and win_pct must be between 0 and 1.
select *
from {{ ref('team_season_summary') }}
where wins + losses <> games_played
   or win_pct < 0
   or win_pct > 1
