-- Datasets for the AI/BI dashboard (Dashboards → Create → Data → "Create from SQL").
-- One query per dataset. All read from gold.

-- 1. kpi_totals → counter widgets: seasons, matches, players, upset share
SELECT
  (SELECT COUNT(DISTINCT season) FROM workspace.atp_silver.matches)        AS seasons,
  (SELECT SUM(wins) FROM workspace.atp_gold.player_career_summary)         AS matches_played,
  (SELECT COUNT(*) FROM workspace.atp_gold.player_career_summary)          AS players,
  (SELECT ROUND(SUM(upsets) * 100.0 / SUM(ranked_matches), 1) FROM workspace.atp_gold.upsets) AS upset_pct;

-- 2. top_players → table: best career win % (min 200 matches)
SELECT player_name, country, matches, wins, win_pct, titles, grand_slam_titles, best_rank, matches_as_no1
FROM workspace.atp_gold.player_career_summary
WHERE matches >= 200
ORDER BY win_pct DESC
LIMIT 20;

-- 3. surface_specialists → grouped bar: win % by surface for the top-15 players overall
SELECT s.player_name, s.surface, s.win_pct, s.matches
FROM workspace.atp_gold.player_surface_performance s
JOIN (SELECT player_id FROM workspace.atp_gold.player_career_summary
      WHERE matches >= 200 ORDER BY win_pct DESC LIMIT 15) top USING (player_id)
WHERE s.matches >= 20;

-- 4. elo_top → bar chart: highest peak Elo ratings
SELECT player_name, country, peak_elo, latest_elo, rated_matches
FROM workspace.atp_gold.elo_player_ratings
WHERE rated_matches >= 100
ORDER BY peak_elo DESC
LIMIT 15;

-- 5. elo_vs_ranking → line chart: season vs % of matches correctly predicted
SELECT season, elo_correct_pct, ranking_correct_pct, matches
FROM workspace.atp_gold.elo_vs_ranking_accuracy
ORDER BY season;

-- 6. upsets_by_round → heatmap or bar: round × surface, value = upset %
SELECT round, round_order, surface, SUM(ranked_matches) AS matches,
       ROUND(SUM(upsets) * 100.0 / SUM(ranked_matches), 1) AS upset_pct
FROM workspace.atp_gold.upsets
WHERE surface IS NOT NULL
GROUP BY round, round_order, surface
HAVING SUM(ranked_matches) >= 30
ORDER BY round_order;

-- 7. slam_champion_age → line chart: average age of Grand Slam champions per season
SELECT season, ROUND(AVG(champion_age), 1) AS avg_champion_age, COUNT(*) AS finals
FROM workspace.atp_gold.grand_slam_finals
GROUP BY season
ORDER BY season;

-- 8. rivalries → table: most-played head-to-heads
SELECT player_a, player_b, matches, player_a_wins, player_b_wins, finals, first_meeting, last_meeting
FROM workspace.atp_gold.head_to_head
ORDER BY matches DESC
LIMIT 15;

-- 9. data_health → table: latest data-quality and reconciliation results
SELECT 'data quality' AS kind, check_name, status, failed_rows AS value, checked_at
FROM workspace.atp_ops.dq_results
WHERE run_id = (SELECT run_id FROM workspace.atp_ops.dq_results ORDER BY checked_at DESC LIMIT 1)
UNION ALL
SELECT 'reconciliation', check_name, status, difference, checked_at
FROM workspace.atp_ops.recon_results
WHERE run_id = (SELECT run_id FROM workspace.atp_ops.recon_results ORDER BY checked_at DESC LIMIT 1);
