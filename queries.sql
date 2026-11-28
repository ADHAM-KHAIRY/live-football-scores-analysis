-- The results. Run:  docker compose exec -T postgres psql -U football < queries.sql

\echo '1. Live scores (last 5 matches)'
SELECT match_date, home_team, home_goals, away_goals, away_team
FROM match_scores ORDER BY match_date DESC, match_id DESC LIMIT 5;

\echo '2. Goals, assists, cards and substitutions per team'
SELECT * FROM team_stats ORDER BY goals DESC;

\echo '3. Goal pattern: first half vs second half'
SELECT half, SUM(goals) AS goals FROM goal_intervals GROUP BY half ORDER BY half;

\echo '4. Goal pattern: every 15 minutes'
SELECT minute_interval, goals FROM goal_intervals ORDER BY minute_interval;

\echo '5. Home vs away: whole league'
SELECT venue, SUM(goals) AS goals, ROUND(SUM(goals) / SUM(matches), 2) AS goals_per_match
FROM home_away_stats GROUP BY venue ORDER BY venue DESC;

\echo '6. Home vs away: per team'
SELECT h.team, h.goals_per_match AS home, a.goals_per_match AS away
FROM home_away_stats h JOIN home_away_stats a ON a.team = h.team AND a.venue = 'away'
WHERE h.venue = 'home' ORDER BY h.team;

\echo '7. Scores over time: Liverpool goals per week'
SELECT week_start, goals FROM weekly_goals WHERE team = 'Liverpool' ORDER BY week_start LIMIT 8;
