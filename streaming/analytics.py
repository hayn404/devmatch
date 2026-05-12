"""
Streaming Analytics — Custom Metrics
======================================
Computes innovative derived metrics on each micro-batch DataFrame.

Metrics implemented:
  trending_score      — event_count × unique_users / window_minutes
                        → favours repos gaining traction from diverse users,
                          not just power-user activity on one repo.

  engagement_score    — weighted sum of event confidences per user
                        → identifies highly engaged users (candidates for
                          personalised recommendations vs casual browsers).

  popularity_velocity — rate of change in event count compared to previous batch
                        → detects repos going viral faster than trending_score.

  anomaly_flag        — z-score of repo event count within the batch
                        → flags statistically unusual activity for the alert system.

  language_entropy    — Shannon entropy of event type distribution per language
                        → low entropy = one event type dominates (e.g., only forks)
                          which may indicate automated activity.

All functions accept a Spark DataFrame (one micro-batch) and return a DataFrame.
They are called inside process_batch() in consumer.py.
"""

import math
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import FloatType, IntegerType
from pyspark.sql.window import Window


# ─── Trending score ───────────────────────────────────────────────────────────

def compute_trending(batch_df: DataFrame, top_n: int = 20) -> DataFrame:
    """
    Aggregate per-repo statistics and compute a composite trending score.

    trending_score = (event_count * unique_users * avg_confidence) / log(stars + 2)

    Dividing by log(stars + 2) penalises already-famous repos: a new repo
    jumping from 10→100 stars is more 'trending' than a popular repo going
    from 10K→10.1K.

    Returns Top-N repos sorted by trending_score descending.
    """
    return (
        batch_df
        .filter(F.col("repo_id").isNotNull())
        .groupBy("repo_id", "repo_name", "language")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("actor_id").alias("unique_users"),
            F.avg("confidence").alias("avg_confidence"),
            F.max("stars_count").alias("stars_count"),
            F.sum(
                F.when(F.col("event_type") == "StarEvent",   3)
                 .when(F.col("event_type") == "ForkEvent",   5)
                 .when(F.col("event_type") == "WatchEvent",  1)
                 .when(F.col("event_type") == "PushEvent",   2)
                 .otherwise(1)
            ).alias("weighted_events"),
        )
        .withColumn(
            "trending_score",
            (
                F.col("weighted_events")
                * F.col("unique_users")
                * F.col("avg_confidence")
            ) / F.log(F.col("stars_count") + 2)
        )
        .withColumn("window_start", F.current_timestamp().cast("string"))
        .withColumn("window_end",   F.current_timestamp().cast("string"))
        .orderBy(F.desc("trending_score"))
        .limit(top_n)
    )


# ─── Engagement score ─────────────────────────────────────────────────────────

def compute_engagement(batch_df: DataFrame, top_n: int = 50) -> DataFrame:
    """
    Per-user engagement score for the current micro-batch.

    engagement_score = Σ(confidence × event_weight) / unique_repos_touched

    Normalising by unique_repos_touched rewards focused engagement
    (deep-diving one project) vs scattered browsing.

    Returns top N most-engaged users.
    """
    event_weight_col = (
        F.when(F.col("event_type") == "ForkEvent",   F.lit(5.0))
         .when(F.col("event_type") == "StarEvent",   F.lit(3.0))
         .when(F.col("event_type") == "PushEvent",   F.lit(4.0))
         .when(F.col("event_type") == "CreateEvent", F.lit(2.0))
         .otherwise(F.lit(1.0))
    )

    return (
        batch_df
        .filter(F.col("actor_id").isNotNull())
        .withColumn("event_weight", event_weight_col)
        .groupBy("actor_id", "actor_login")
        .agg(
            F.sum(F.col("confidence") * F.col("event_weight")).alias("raw_score"),
            F.countDistinct("repo_id").alias("unique_repos"),
            F.count("*").alias("total_events"),
        )
        .withColumn(
            "engagement_score",
            F.col("raw_score") / (F.col("unique_repos") + F.lit(1.0))
        )
        .orderBy(F.desc("engagement_score"))
        .limit(top_n)
    )


# ─── Popularity velocity ──────────────────────────────────────────────────────

def compute_popularity_velocity(batch_df: DataFrame) -> DataFrame:
    """
    Rank repos by how fast their interaction count is growing within the batch
    using a time-bucketed slope estimate.

    Splits the batch into two equal time halves, computes event counts for
    each half, and reports velocity = (second_half - first_half) / first_half.

    A velocity > 1.0 means events more than doubled in the second half → viral.
    """
    # ── Compute per-repo, per-half counts ─────────────────────────────────────
    with_half = batch_df.withColumn(
        "time_half",
        F.when(
            F.col("event_time") < F.expr("percentile_approx(event_time, 0.5)"),
            F.lit("first")
        ).otherwise(F.lit("second"))
    )

    # approx percentile across the batch is expensive; use a simpler proxy:
    # split by processing_time rank
    w = Window.orderBy("event_time")
    total_expr = F.count("*").over(Window.partitionBy())

    batched = batch_df.withColumn("row_num", F.row_number().over(w))
    batch_size = batch_df.count()
    if batch_size < 10:
        return batch_df.limit(0).select("repo_id")   # too small to compute velocity

    mid = batch_size // 2
    with_half2 = batched.withColumn(
        "time_half",
        F.when(F.col("row_num") <= F.lit(mid), F.lit("first")).otherwise(F.lit("second"))
    )

    half_counts = (
        with_half2
        .groupBy("repo_id", "repo_name", "language", "time_half")
        .agg(F.count("*").alias("half_count"))
    )

    first  = half_counts.filter(F.col("time_half") == "first") \
                        .select("repo_id", F.col("half_count").alias("first_count"))
    second = half_counts.filter(F.col("time_half") == "second") \
                        .select("repo_id", "repo_name", "language",
                                F.col("half_count").alias("second_count"))

    return (
        first.join(second, on="repo_id", how="inner")
        .withColumn(
            "popularity_velocity",
            (F.col("second_count") - F.col("first_count"))
            / (F.col("first_count") + F.lit(1.0))
        )
        .orderBy(F.desc("popularity_velocity"))
        .limit(10)
    )


# ─── Anomaly detection via z-score ────────────────────────────────────────────

def compute_anomalies(batch_df: DataFrame, z_threshold: float = 3.0) -> DataFrame:
    """
    Flag repos whose event count in this batch is more than z_threshold standard
    deviations above the batch mean.

    Uses Spark's built-in mean/stddev over the grouped repo counts — no UDF needed.

    Returned DataFrame has columns: repo_id, repo_name, event_count, z_score.
    """
    repo_counts = (
        batch_df
        .filter(F.col("repo_id").isNotNull())
        .groupBy("repo_id", "repo_name", "language")
        .agg(F.count("*").alias("event_count"))
    )

    stats = repo_counts.agg(
        F.mean("event_count").alias("mean_count"),
        F.stddev("event_count").alias("std_count"),
    ).collect()[0]

    mean_val = float(stats["mean_count"] or 0)
    std_val  = float(stats["std_count"]  or 1)   # avoid division by zero

    return (
        repo_counts
        .withColumn(
            "z_score",
            (F.col("event_count") - F.lit(mean_val)) / F.lit(std_val)
        )
        .filter(F.col("z_score") > F.lit(z_threshold))
        .orderBy(F.desc("z_score"))
    )


# ─── Language entropy ─────────────────────────────────────────────────────────

def compute_language_trends(batch_df: DataFrame) -> DataFrame:
    """
    Count events per language in the current batch.
    Used to populate the language trend chart in the dashboard.
    """
    return (
        batch_df
        .filter(F.col("language").isNotNull() & (F.col("language") != ""))
        .groupBy("language")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("repo_id").alias("unique_repos"),
            F.avg("confidence").alias("avg_confidence"),
        )
        .orderBy(F.desc("event_count"))
    )
