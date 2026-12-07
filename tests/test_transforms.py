"""Unit tests for src/tennis/transforms.py — run locally with `pytest` (no Databricks needed)."""
from datetime import date, datetime

from tennis.transforms import (
    SERVE_STATS,
    clean_matches,
    clean_players,
    player_match_view,
    split_valid_matches,
)

MATCH_COLS = (
    ["tourney_id", "tourney_name", "surface", "draw_size", "tourney_level", "indoor", "tourney_date", "match_num",
     "winner_id", "winner_seed", "winner_entry", "winner_name", "winner_hand", "winner_ht", "winner_ioc",
     "winner_age", "loser_id", "loser_seed", "loser_entry", "loser_name", "loser_hand", "loser_ht", "loser_ioc",
     "loser_age", "score", "best_of", "round", "minutes"]
    + [f"w_{s}" for s in SERVE_STATS] + [f"l_{s}" for s in SERVE_STATS]
    + ["winner_rank", "winner_rank_points", "loser_rank", "loser_rank_points"]
)
SCHEMA = ", ".join(f"`{c}` string" for c in MATCH_COLS) + ", _ingested_at timestamp"


def match(tid="2024-580", num="300", w="D643", lsr="S0AG", score="6-3 7-6(4)", rnd="F", surface="Hard",
          w_rank="2", l_rank="1", minutes="120", ingested=datetime(2025, 1, 1), stats=True):
    base = {c: None for c in MATCH_COLS}
    base.update({
        "tourney_id": tid, "tourney_name": " Australian Open ", "surface": surface, "draw_size": "128",
        "tourney_level": "G", "indoor": "O", "tourney_date": "20240115", "match_num": num,
        "winner_id": w, "winner_name": "Winner", "winner_hand": "r", "winner_ht": "188.0", "winner_ioc": "srb",
        "winner_age": "36.7", "loser_id": lsr, "loser_name": "Loser", "loser_hand": "R", "loser_ht": "",
        "loser_ioc": "ITA", "loser_age": "22.4", "score": score, "best_of": "5", "round": rnd,
        "minutes": minutes, "winner_rank": w_rank, "loser_rank": l_rank,
    })
    if stats:
        base.update({"w_ace": "10", "w_df": "2", "w_svpt": "80", "w_1stIn": "50", "w_1stWon": "40", "w_2ndWon": "18",
                     "w_SvGms": "12", "w_bpSaved": "3", "w_bpFaced": "4",
                     "l_ace": "5", "l_df": "4", "l_svpt": "90", "l_1stIn": "55", "l_1stWon": "38", "l_2ndWon": "15",
                     "l_SvGms": "12", "l_bpSaved": "4", "l_bpFaced": "7"})
    return tuple(base[c] for c in MATCH_COLS) + (ingested,)


def test_clean_matches_types_and_parses_score(spark):
    m = clean_matches(spark.createDataFrame([match()], SCHEMA)).collect()[0]
    assert m.tourney_date == date(2024, 1, 15) and m.season == 2024
    assert m.tourney_name == "Australian Open"
    assert m.winner_hand == "R" and m.winner_ioc == "SRB"
    assert m.winner_ht == 188 and m.loser_ht is None      # '188.0' and '' handled under ANSI
    assert m.sets_played == 2 and m.tiebreaks == 1
    assert m.round_order == 14 and m.is_indoor is False
    assert m.is_walkover is False and m.is_retirement is False
    assert m.is_upset is True                              # world no. 2 beat no. 1


def test_clean_matches_flags_walkover_retirement_and_garbage(spark):
    rows = [
        match(num="1", score="W/O", stats=False),
        match(num="2", score="6-2 3-1 RET", minutes="not a number", w_rank=None),
        match(num="3", surface="Indoor ???"),
    ]
    out = {m.match_num: m for m in clean_matches(spark.createDataFrame(rows, SCHEMA)).collect()}
    assert out[1].is_walkover and out[1].sets_played == 0
    assert out[2].is_retirement and out[2].sets_played == 2
    assert out[2].minutes is None and out[2].is_upset is None
    assert out[3].surface is None


def test_redelivered_season_keeps_latest_version(spark):
    rows = [match(score="6-3 6-3", ingested=datetime(2025, 1, 1)),
            match(score="6-3 6-4", ingested=datetime(2025, 2, 1))]   # corrected score in a later file
    out = clean_matches(spark.createDataFrame(rows, SCHEMA)).collect()
    assert len(out) == 1 and out[0].score == "6-3 6-4"


def test_player_match_view_two_rows_and_return_stats(spark):
    pm = player_match_view(clean_matches(spark.createDataFrame([match()], SCHEMA)))
    rows = {r.won: r for r in pm.collect()}
    assert pm.count() == 2 and set(rows) == {0, 1}
    w, lo = rows[1], rows[0]
    assert w.player_id == "D643" and w.opponent_id == "S0AG" and w.is_indoor is False
    assert w.sv_ace == 10 and lo.sv_ace == 5
    # winner's return = loser's serve: 90 points, 38 + 15 won by server → 37 won on return, 7 - 4 = 3 breaks
    assert w.rt_opp_svpt == 90 and w.rt_pts_won == 37 and w.rt_breaks == 3
    assert lo.rt_pts_won == 80 - 40 - 18 and lo.rt_breaks == 1


def test_clean_players_from_atp_database(spark):
    cols = ("id string, player string, atpname string, birthdate string, weight string, height string, "
            "turnedpro string, birthplace string, coaches string, hand string, backhand string, ioc string, "
            "_ingested_at timestamp")
    players = spark.createDataFrame(
        [(" D643 ", "Novak Djokovic", "Novak Djokovic", "19870522", "77", "188", "2003", "Belgrade", "",
          "r", "Two-Handed", "srb", datetime(2025, 1, 1)),
         ("D643", "Novak Djokovic", "Novak Djokovic", "19870522", "77", "188", "2003", "Belgrade", "",
          "R", "Two-Handed", "SRB", datetime(2025, 2, 1)),                      # same player, newer file
         ("X1", "Old Timer", "", "19870000", "", "", "", "", "", "U", "", "UNK", datetime(2025, 1, 1)),
         ("", "No Id", "", "", "", "", "", "", "", "", "", "", datetime(2025, 1, 1))],   # dropped
        cols,
    )
    out = {p.player_id: p for p in clean_players(players).collect()}
    assert set(out) == {"D643", "X1"}
    d = out["D643"]
    assert d.full_name == "Novak Djokovic" and d.dob == date(1987, 5, 22) and d.hand == "R"
    assert d.height_cm == 188 and d.weight_kg == 77 and d.turned_pro == 2003 and d.ioc == "SRB"
    assert out["X1"].dob is None and out["X1"].hand is None and out["X1"].height_cm is None


def test_bad_rows_go_to_quarantine_not_silver(spark):
    rows = [match(num="1"),
            match(num="2", w="C044", lsr="C044"),          # real case: 1984 Rotterdam, both players under one id
            match(num="3", w=None)]
    valid, quarantine = split_valid_matches(clean_matches(spark.createDataFrame(rows, SCHEMA)))
    assert [r.match_num for r in valid.collect()] == [1]
    reasons = {r.match_num: r.quarantine_reason for r in quarantine.collect()}
    assert reasons == {2: "winner and loser have the same id", 3: "missing player id"}
