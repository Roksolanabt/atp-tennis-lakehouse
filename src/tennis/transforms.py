"""Pure PySpark transformations for the ATP tennis lakehouse.

Kept outside notebooks so they can be unit-tested locally with pytest and reused by notebooks and jobs.
Source format: TML-Database (https://github.com/Tennismylife/TML-Database) — one CSV per season in the
Jeff Sackmann tennis_atp layout, plus ATP_Database.csv with player profiles.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Order of rounds inside a tournament, used to sort matches chronologically
ROUND_ORDER = {
    "Q1": 1, "Q2": 2, "Q3": 3, "Q4": 4, "ER": 5, "RR": 6,
    "R128": 7, "R64": 8, "R32": 9, "R16": 10, "QF": 11, "SF": 12, "BR": 13, "F": 14,
}
SERVE_STATS = ["ace", "df", "svpt", "1stIn", "1stWon", "2ndWon", "SvGms", "bpSaved", "bpFaced"]


# Databricks serverless runs with ANSI SQL on: a bad CAST raises an error instead of returning NULL.
# Bronze is raw text, so every conversion uses the try_* functions.

def try_cast(col_name: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(`{col_name}` AS {sql_type})")


def yyyymmdd_to_date(col_name: str) -> Column:
    """'20240115', '20240115.0' or 20240115 → DATE (null when unparseable, e.g. '19870000')."""
    digits = f"regexp_extract(cast(`{col_name}` AS STRING), '^([0-9]{{8}})', 1)"
    return F.expr(f"to_date(try_to_timestamp({digits}, 'yyyyMMdd'))")


def to_int(col_name: str) -> Column:
    """Integers that may arrive as '183', '183.0', '' or garbage."""
    return F.expr(f"try_cast(try_cast(`{col_name}` AS DOUBLE) AS INT)")


def dedup_latest(df: DataFrame, keys: list, order_col: str) -> DataFrame:
    """Keep one row per key: the one with the greatest `order_col` (nulls last)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def clean_matches(bronze: DataFrame) -> DataFrame:
    """Type and enrich singles matches. One row per match; if a season file is re-delivered,
    the most recently ingested version wins."""
    round_map = F.create_map(*[x for k, v in ROUND_ORDER.items() for x in (F.lit(k), F.lit(v))])
    score = F.upper(F.trim(F.coalesce(F.col("score"), F.lit(""))))

    df = bronze.select(
        F.sha2(F.concat_ws("|", "tourney_id", "match_num", "winner_id", "loser_id"), 256).alias("match_id"),
        "tourney_id",
        F.trim("tourney_name").alias("tourney_name"),
        F.when(F.trim("surface").isin("Hard", "Clay", "Grass", "Carpet"), F.trim("surface")).alias("surface"),
        F.col("tourney_level"),
        F.when(F.upper(F.trim("indoor")) == "I", F.lit(True))
         .when(F.upper(F.trim("indoor")) == "O", F.lit(False)).alias("is_indoor"),
        yyyymmdd_to_date("tourney_date").alias("tourney_date"),
        to_int("draw_size").alias("draw_size"),
        to_int("match_num").alias("match_num"),
        F.col("round"),
        F.coalesce(round_map[F.col("round")], F.lit(0)).alias("round_order"),
        to_int("best_of").alias("best_of"),
        F.col("winner_id"), F.col("loser_id"),
        F.trim("winner_name").alias("winner_name"), F.trim("loser_name").alias("loser_name"),
        F.upper("winner_hand").alias("winner_hand"), F.upper("loser_hand").alias("loser_hand"),
        to_int("winner_ht").alias("winner_ht"), to_int("loser_ht").alias("loser_ht"),
        F.upper("winner_ioc").alias("winner_ioc"), F.upper("loser_ioc").alias("loser_ioc"),
        try_cast("winner_age", "DOUBLE").alias("winner_age"),
        try_cast("loser_age", "DOUBLE").alias("loser_age"),
        to_int("winner_rank").alias("winner_rank"), to_int("loser_rank").alias("loser_rank"),
        to_int("winner_rank_points").alias("winner_rank_points"),
        to_int("loser_rank_points").alias("loser_rank_points"),
        F.trim("score").alias("score"),
        to_int("minutes").alias("minutes"),
        *[to_int(f"w_{s}").alias(f"w_{s}") for s in SERVE_STATS],
        *[to_int(f"l_{s}").alias(f"l_{s}") for s in SERVE_STATS],
        "_ingested_at",
    )
    df = dedup_latest(df, ["match_id"], "_ingested_at").drop("_ingested_at")

    sets = F.expr(r"regexp_extract_all(upper(coalesce(score, '')), '[0-9]+-[0-9]+', 0)")
    return (
        df.withColumn("season", F.year("tourney_date"))
        .withColumn("sets_played", F.size(sets))
        .withColumn("tiebreaks", F.size(F.filter(sets, lambda s: s.isin("7-6", "6-7"))))
        .withColumn("is_walkover", score.contains("W/O") | score.contains("WALKOVER"))
        .withColumn("is_retirement", score.contains("RET") | score.contains("DEF"))
        .withColumn(
            "is_upset",
            F.when(F.col("winner_rank").isNull() | F.col("loser_rank").isNull(), F.lit(None).cast("boolean"))
             .otherwise(F.col("winner_rank") > F.col("loser_rank")),
        )
    )


def split_valid_matches(matches: DataFrame) -> tuple:
    """Separate rows that cannot be used from the rest instead of failing the whole pipeline.

    Returns (valid, quarantine). Quarantined rows keep every column plus a `quarantine_reason`, so they can be
    inspected and fixed at the source. Example from the real data: the 1984 Rotterdam final has both players
    under Ivan Lendl's id.
    """
    reason = (
        F.when(F.col("winner_id").isNull() | F.col("loser_id").isNull(), F.lit("missing player id"))
        .when(F.col("winner_id") == F.col("loser_id"), F.lit("winner and loser have the same id"))
        .when(F.col("tourney_date").isNull(), F.lit("unparseable tournament date"))
    )
    tagged = matches.withColumn("quarantine_reason", reason)
    valid = tagged.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantine = tagged.filter(F.col("quarantine_reason").isNotNull())
    return valid, quarantine


def player_match_view(matches: DataFrame) -> DataFrame:
    """Unpivot winner/loser into two rows per match, one from each player's point of view.
    Return stats come from the opponent's serve stats."""
    common = ["match_id", "tourney_id", "tourney_name", "tourney_level", "tourney_date", "season",
              "surface", "is_indoor", "round", "round_order", "best_of", "minutes", "is_walkover", "is_retirement"]

    def side(me: str, opp: str, my_s: str, opp_s: str, won: int) -> DataFrame:
        return matches.select(
            *common,
            F.col(f"{me}_id").alias("player_id"),
            F.col(f"{me}_name").alias("player_name"),
            F.col(f"{me}_ioc").alias("player_ioc"),
            F.col(f"{me}_age").alias("player_age"),
            F.col(f"{me}_rank").alias("player_rank"),
            F.col(f"{opp}_id").alias("opponent_id"),
            F.col(f"{opp}_name").alias("opponent_name"),
            F.col(f"{opp}_rank").alias("opponent_rank"),
            F.lit(won).alias("won"),
            *[F.col(f"{my_s}_{s}").alias(f"sv_{s}") for s in SERVE_STATS],
            # what the opponent did on serve = this player's return
            F.col(f"{opp_s}_svpt").alias("rt_opp_svpt"),
            (F.col(f"{opp_s}_svpt") - F.col(f"{opp_s}_1stWon") - F.col(f"{opp_s}_2ndWon")).alias("rt_pts_won"),
            (F.col(f"{opp_s}_bpFaced") - F.col(f"{opp_s}_bpSaved")).alias("rt_breaks"),
            F.col(f"{opp_s}_bpFaced").alias("rt_bp_chances"),
        )

    return side("winner", "loser", "w", "l", 1).unionByName(side("loser", "winner", "l", "w", 0))


def clean_players(bronze: DataFrame) -> DataFrame:
    """Player profiles from ATP_Database.csv (id, player, atpname, birthdate, weight, height, turnedpro,
    birthplace, coaches, hand, backhand, ioc)."""
    return dedup_latest(
        bronze.select(
            F.trim("id").alias("player_id"),
            F.trim("player").alias("full_name"),
            F.when(F.upper(F.trim("hand")).isin("R", "L", "A"), F.upper(F.trim("hand"))).alias("hand"),
            F.trim("backhand").alias("backhand"),
            yyyymmdd_to_date("birthdate").alias("dob"),
            F.upper(F.trim("ioc")).alias("ioc"),
            to_int("height").alias("height_cm"),
            to_int("weight").alias("weight_kg"),
            to_int("turnedpro").alias("turned_pro"),
            "_ingested_at",
        ).filter(F.col("player_id").isNotNull() & (F.col("player_id") != "")),
        ["player_id"], "_ingested_at",
    ).drop("_ingested_at")
