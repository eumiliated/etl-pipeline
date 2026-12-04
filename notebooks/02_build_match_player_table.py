import polars as pl
from pathlib import Path

# ──────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────
RAW = Path("../data/raw/mm_master_demos.csv")
OUT = Path("../data/processed/match_player.parquet")
OUT.parent.mkdir(parents=True, exist_ok=True)

# ──────────────────────────────────────────────
# LAZY SCAN (streaming, handles 283 MB easily)
# ──────────────────────────────────────────────
lf = pl.scan_csv(
    RAW,
    schema_overrides={
        "file": pl.String,
        "map": pl.String,
        "date": pl.String,          # parse later
        "round": pl.Int64,
        "att_id": pl.Int64,
        "att_rank": pl.Int64,
        "att_team": pl.String,
        "att_side": pl.String,
        "vic_id": pl.Int64,
        "vic_rank": pl.Int64,
        "vic_team": pl.String,
        "vic_side": pl.String,
        "winner_team": pl.String,
        "winner_side": pl.String,
        "avg_match_rank": pl.Float64,
        "round_type": pl.String,
    },
    try_parse_dates=False,  # we'll parse manually
)

# ──────────────────────────────────────────────
# STEP 1: Get unique players per match with their rank
# Each player appears as attacker AND/OR victim across rounds
# ──────────────────────────────────────────────
players_per_match = (
    pl.concat([
        lf.select([
            pl.col("file").alias("match_id"),
            pl.col("date"),
            pl.col("map"),
            pl.col("att_id").alias("player_id"),
            pl.col("att_rank").alias("player_rank"),
            pl.col("att_team").alias("player_team"),
            pl.col("att_side").alias("player_side"),
            pl.col("winner_team"),
            pl.col("winner_side"),
            pl.col("avg_match_rank"),
            pl.col("round_type"),
        ]),
        # Victim side - union all
        lf.select([
            pl.col("file").alias("match_id"),
            pl.col("date"),
            pl.col("map"),
            pl.col("vic_id").alias("player_id"),
            pl.col("vic_rank").alias("player_rank"),
            pl.col("vic_team").alias("player_team"),
            pl.col("vic_side").alias("player_side"),
            pl.col("winner_team"),
            pl.col("winner_side"),
            pl.col("avg_match_rank"),
            pl.col("round_type"),
        ]),
    ])
    # Deduplicate: one row per player per match (take first rank seen)
    .unique(subset=["match_id", "player_id"], keep="first")
)

# ──────────────────────────────────────────────
# STEP 2: Determine match winner per team
# Winner = team that won most rounds (or last round? need to check)
# For now: team that won the final round of the match
# ──────────────────────────────────────────────
match_winners = (
    lf
    .sort(["file", "round"])  # ensure round order
    .group_by("file")
    .last()  # last round = match end
    .select([
        pl.col("file").alias("match_id"),
        pl.col("winner_team").alias("match_winner_team"),
    ])
)

# ──────────────────────────────────────────────
# STEP 3: Join + compute player match result
# ──────────────────────────────────────────────
match_player = (
    players_per_match
    .join(match_winners, on="match_id", how="left")
    .with_columns([
        # Parse date string → datetime
        pl.col("date").str.strptime(pl.Datetime, "%m/%d/%Y %I:%M:%S %p", strict=False).alias("match_dt"),
        # Did player's team win the match?
        (pl.col("player_team") == pl.col("match_winner_team")).alias("match_won"),
    ])
    .drop(["winner_team", "winner_side", "match_winner_team"])
    .sort(["player_id", "match_dt"])  # critical: chronological per player
)

# ──────────────────────────────────────────────
# STEP 4: Add next-match opponent quality (avg_match_rank)
# ──────────────────────────────────────────────
match_player = match_player.with_columns([
    pl.col("avg_match_rank").shift(-1).over("player_id").alias("next_match_avg_rank"),
    pl.col("match_dt").shift(-1).over("player_id").alias("next_match_dt"),
    pl.col("player_rank").shift(-1).over("player_id").alias("next_match_own_rank"),
    pl.col("match_won").shift(-1).over("player_id").alias("next_match_won"),
])

# ──────────────────────────────────────────────
# STEP 5: Write output
# ──────────────────────────────────────────────
match_player.sink_parquet(OUT)
print(f"Written to {OUT}")
print(f"Rows: {match_player.select(pl.len()).collect().item():,}")