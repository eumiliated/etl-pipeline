import polars as pl

df = pl.read_parquet("../data/processed/match_player.parquet")

# Filter to rows where we have a next match
df = df.filter(pl.col("next_match_avg_rank").is_not_null())

# Compare next-match opponent quality after win vs loss
result = df.group_by("match_won").agg([
    pl.col("next_match_avg_rank").mean().alias("avg_next_opponent_rank"),
    pl.col("next_match_avg_rank").median().alias("median_next_opponent_rank"),
    pl.len().alias("n"),
])
print(result)

# Control for player's own rank: stratify by player_rank bins
df = df.with_columns(
    pl.col("player_rank").cut([10, 15, 20, 25]).alias("rank_bucket")
)
stratified = df.group_by(["rank_bucket", "match_won"]).agg([
    pl.col("next_match_avg_rank").mean(),
    pl.len(),
])
print(stratified.sort(["rank_bucket", "match_won"]))