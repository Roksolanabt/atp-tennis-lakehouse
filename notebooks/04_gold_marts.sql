-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold: analytics-ready marts
-- MAGIC Each table answers one question. Dashboards and Genie read only from gold.
-- MAGIC Walkovers are excluded everywhere (no tennis was played).

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

-- MAGIC %md ## player_career_summary — who won the most, and how dominant were they?

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.player_career_summary AS
WITH pm AS (
  SELECT * FROM atp_silver.player_matches WHERE NOT is_walkover
)
SELECT
  pm.player_id,
  COALESCE(FIRST(p.full_name, true), FIRST(pm.player_name, true)) AS player_name,
  COALESCE(FIRST(p.ioc, true), FIRST(pm.player_ioc, true))     AS country,
  MIN(pm.season)                                               AS first_season,
  MAX(pm.season)                                               AS last_season,
  COUNT(*)                                                     AS matches,
  SUM(pm.won)                                                  AS wins,
  COUNT(*) - SUM(pm.won)                                       AS losses,
  ROUND(AVG(pm.won) * 100, 1)                                  AS win_pct,
  SUM(CASE WHEN pm.round = 'F' AND pm.won = 1 THEN 1 ELSE 0 END)                             AS titles,
  SUM(CASE WHEN pm.round = 'F' AND pm.won = 1 AND pm.tourney_level = 'G' THEN 1 ELSE 0 END)  AS grand_slam_titles,
  MIN(pm.player_rank)                                          AS best_rank,
  SUM(CASE WHEN pm.player_rank = 1 THEN 1 ELSE 0 END)          AS matches_as_no1
FROM pm
LEFT JOIN atp_silver.players p ON pm.player_id = p.player_id
GROUP BY pm.player_id;

-- COMMAND ----------

-- MAGIC %md ## player_surface_performance — who are the clay, grass and hard-court specialists?

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.player_surface_performance AS
SELECT
  player_id,
  FIRST(player_name, true)        AS player_name,
  surface,
  COUNT(*)                        AS matches,
  SUM(won)                        AS wins,
  ROUND(AVG(won) * 100, 1)        AS win_pct
FROM atp_silver.player_matches
WHERE NOT is_walkover AND surface IS NOT NULL
GROUP BY player_id, surface;

-- COMMAND ----------

-- MAGIC %md ## serve_return_by_season — how does a player's serve and return evolve year by year?

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.serve_return_by_season AS
SELECT
  player_id,
  FIRST(player_name, true)                                                    AS player_name,
  season,
  COUNT(*)                                                                    AS matches_with_stats,
  ROUND(SUM(sv_ace) / NULLIF(SUM(sv_svpt), 0) * 100, 1)                                  AS ace_pct,
  ROUND(SUM(sv_df) / NULLIF(SUM(sv_svpt), 0) * 100, 1)                                   AS double_fault_pct,
  ROUND(SUM(sv_1stIn) / NULLIF(SUM(sv_svpt), 0) * 100, 1)                                AS first_serve_in_pct,
  ROUND(SUM(sv_1stWon) / NULLIF(SUM(sv_1stIn), 0) * 100, 1)                              AS first_serve_won_pct,
  ROUND(SUM(sv_2ndWon) / NULLIF(SUM(sv_svpt) - SUM(sv_1stIn), 0) * 100, 1)             AS second_serve_won_pct,
  ROUND(SUM(sv_bpSaved) / NULLIF(SUM(sv_bpFaced), 0) * 100, 1)                AS break_points_saved_pct,
  ROUND((1 - (SUM(sv_bpFaced) - SUM(sv_bpSaved)) / NULLIF(SUM(sv_SvGms), 0)) * 100, 1)   AS service_games_held_pct,
  ROUND(SUM(rt_pts_won) / NULLIF(SUM(rt_opp_svpt), 0) * 100, 1)                          AS return_points_won_pct,
  ROUND(SUM(rt_breaks) / NULLIF(SUM(rt_bp_chances), 0) * 100, 1)              AS break_points_converted_pct
FROM atp_silver.player_matches
WHERE NOT is_walkover AND sv_svpt > 0 AND sv_SvGms > 0 AND rt_opp_svpt > 0
GROUP BY player_id, season;

-- COMMAND ----------

-- MAGIC %md ## head_to_head — the great rivalries

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.head_to_head AS
SELECT
  LEAST(winner_id, loser_id)                                                         AS player_a_id,
  GREATEST(winner_id, loser_id)                                                      AS player_b_id,
  FIRST(CASE WHEN winner_id < loser_id THEN winner_name ELSE loser_name END, true)   AS player_a,
  FIRST(CASE WHEN winner_id < loser_id THEN loser_name ELSE winner_name END, true)   AS player_b,
  COUNT(*)                                                                           AS matches,
  SUM(CASE WHEN winner_id < loser_id THEN 1 ELSE 0 END)                              AS player_a_wins,
  SUM(CASE WHEN winner_id > loser_id THEN 1 ELSE 0 END)                              AS player_b_wins,
  SUM(CASE WHEN round = 'F' THEN 1 ELSE 0 END)                                       AS finals,
  MIN(tourney_date)                                                                  AS first_meeting,
  MAX(tourney_date)                                                                  AS last_meeting
FROM atp_silver.matches
WHERE NOT is_walkover
GROUP BY LEAST(winner_id, loser_id), GREATEST(winner_id, loser_id);

-- COMMAND ----------

-- MAGIC %md ## upsets — where do lower-ranked players win most often?

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.upsets AS
SELECT
  tourney_level,
  surface,
  round,
  FIRST(round_order)                                       AS round_order,
  COUNT(*)                                                 AS ranked_matches,
  SUM(CASE WHEN is_upset THEN 1 ELSE 0 END)                AS upsets,
  ROUND(AVG(CASE WHEN is_upset THEN 1.0 ELSE 0.0 END) * 100, 1) AS upset_pct
FROM atp_silver.matches
WHERE NOT is_walkover AND is_upset IS NOT NULL
GROUP BY tourney_level, surface, round;

-- COMMAND ----------

-- MAGIC %md ## grand_slam_finals — champions, runners-up, and how old the winners are getting

-- COMMAND ----------

CREATE OR REPLACE TABLE atp_gold.grand_slam_finals AS
SELECT
  season,
  tourney_name,
  surface,
  tourney_date,
  winner_id,
  winner_name             AS champion,
  winner_ioc              AS champion_country,
  ROUND(winner_age, 1)    AS champion_age,
  winner_rank             AS champion_rank,
  loser_name              AS runner_up,
  score,
  sets_played,
  minutes
FROM atp_silver.matches
WHERE tourney_level = 'G' AND round = 'F';

-- COMMAND ----------

-- MAGIC %md ## Quick look

-- COMMAND ----------

SELECT player_name, country, matches, win_pct, titles, grand_slam_titles, best_rank
FROM atp_gold.player_career_summary
WHERE matches >= 200
ORDER BY win_pct DESC
LIMIT 15;
