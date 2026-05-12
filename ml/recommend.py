"""
Recommendation Engine
======================
Loads the saved ALS model and exposes two interfaces used by the streaming pipeline:

  1. batch_recommend(spark, user_ids, k)
       → called inside foreachBatch to generate Top-K recs for users seen in
         the current micro-batch.  Uses a broadcast join so every executor
         gets the model's item factor matrix without re-shuffling.

  2. cold_start_recommend(spark, user_ids, k)
       → fallback for users with no history (new users not in training data).
         Returns the global Top-K most-interacted repos as a popularity baseline.

Cold-start strategy:
  ALS cannot recommend for users it has never seen.  We handle this with a
  two-tier system:
    Tier 1 — ALS model recommendations  (warm users)
    Tier 2 — Popularity-based fallback  (cold users)
  The streaming consumer calls batch_recommend() which internally routes each
  user to the correct tier.

Run standalone (smoke test):
    python -m ml.recommend --users 10 --k 5
"""

import os
import sys
from functools import lru_cache

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs.spark_config import (
    create_spark_session, MODEL_DIR, DATA_DIR, TOP_K_RECOMMENDATIONS
)

from pyspark.ml.recommendation import ALSModel
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType, StructType, StructField, StringType


# ─── Schema for recommendation output ─────────────────────────────────────────

REC_SCHEMA = StructType([
    StructField("actor_id",    IntegerType(), False),
    StructField("repo_id",     IntegerType(), False),
    StructField("score",       FloatType(),   False),
    StructField("source",      StringType(),  False),   # "als" | "popularity"
    StructField("rec_time",    StringType(),  False),
])


# ─── Model loader (singleton pattern) ─────────────────────────────────────────

_MODEL_CACHE: ALSModel | None = None

def get_model() -> ALSModel:
    """Load ALS model once and cache it for the lifetime of the process."""
    global _MODEL_CACHE
    if _MODEL_CACHE is None:
        if not os.path.exists(MODEL_DIR):
            raise FileNotFoundError(
                f"Model not found at {MODEL_DIR}. Run: python -m ml.train_als"
            )
        _MODEL_CACHE = ALSModel.load(MODEL_DIR)
    return _MODEL_CACHE


# ─── Popularity baseline (cold-start fallback) ────────────────────────────────

_POPULAR_REPOS_CACHE: list[int] | None = None

def get_popular_repos(spark: SparkSession, k: int) -> list[int]:
    """
    Return the k most-interacted repo IDs from the training data.
    Result is cached in-process (immutable after training).
    """
    global _POPULAR_REPOS_CACHE
    if _POPULAR_REPOS_CACHE is None:
        csv_path = os.path.join(DATA_DIR, "github_events.csv")
        if not os.path.exists(csv_path):
            return []
        df = spark.read.csv(csv_path, header=True, inferSchema=True)
        rows = (
            df.filter(F.col("repo_id").isNotNull())
              .groupBy("repo_id")
              .agg(F.count("*").alias("interaction_count"))
              .orderBy(F.desc("interaction_count"))
              .limit(k * 5)   # keep extra buffer so we can filter per user
              .select("repo_id")
              .collect()
        )
        _POPULAR_REPOS_CACHE = [r["repo_id"] for r in rows]
    return _POPULAR_REPOS_CACHE[:k]


# ─── Main recommendation function ─────────────────────────────────────────────

def batch_recommend(
    spark:    SparkSession,
    user_ids: list[int],
    k:        int = TOP_K_RECOMMENDATIONS,
) -> DataFrame:
    """
    Generate Top-K recommendations for a list of user IDs.

    Warm users  → ALS model predictions.
    Cold users  → global popularity fallback.

    The returned DataFrame has schema: REC_SCHEMA.

    Broadcast join optimisation:
      model.recommendForUserSubset() internally broadcasts the item factor
      matrix to all executors. For micro-batch sizes < 10 K users this is
      faster than a shuffle join because the item factor matrix (rank × n_items)
      fits in executor memory.
    """
    from datetime import datetime, timezone

    model        = get_model()
    rec_time     = datetime.now(timezone.utc).isoformat()

    user_df = spark.createDataFrame(
        [(uid,) for uid in user_ids], schema=["actor_id"]
    ).withColumn("actor_id", F.col("actor_id").cast(IntegerType()))

    # ── ALS predictions (may miss cold-start users → returns empty rows) ──────
    als_recs = (
        model.recommendForUserSubset(user_df, k)
        .select(
            F.col("actor_id"),
            F.explode("recommendations").alias("rec"),
        )
        .select(
            F.col("actor_id"),
            F.col("rec.repo_id").alias("repo_id"),
            F.col("rec.rating").cast(FloatType()).alias("score"),
        )
        .withColumn("source", F.lit("als"))
        .withColumn("rec_time", F.lit(rec_time))
    )

    warm_user_ids = set(
        r["actor_id"] for r in als_recs.select("actor_id").distinct().collect()
    )
    cold_user_ids = [uid for uid in user_ids if uid not in warm_user_ids]

    # ── Popularity fallback for cold-start users ──────────────────────────────
    all_rows = als_recs

    if cold_user_ids:
        popular = get_popular_repos(spark, k)
        if popular:
            cold_rows = [
                (uid, repo_id, float(1.0 / (rank + 1)), "popularity", rec_time)
                for uid in cold_user_ids
                for rank, repo_id in enumerate(popular)
            ]
            cold_df = spark.createDataFrame(cold_rows, schema=REC_SCHEMA)
            all_rows = als_recs.unionByName(cold_df)

    return all_rows


# ─── Repo name enrichment ──────────────────────────────────────────────────────

def enrich_with_repo_names(spark: SparkSession, recs_df: DataFrame) -> DataFrame:
    """
    Join recommendations with repo metadata from the training CSV so the
    dashboard can display human-readable repo names instead of integer IDs.
    """
    csv_path = os.path.join(DATA_DIR, "github_events.csv")
    if not os.path.exists(csv_path):
        return recs_df.withColumn("repo_name", F.lit("unknown"))

    repo_meta = (
        spark.read.csv(csv_path, header=True, inferSchema=True)
        .select(
            F.col("repo_id").cast(IntegerType()),
            F.col("repo_name"),
            F.col("language"),
        )
        .dropDuplicates(["repo_id"])
    )

    return recs_df.join(F.broadcast(repo_meta), on="repo_id", how="left")


# ─── Smoke test ───────────────────────────────────────────────────────────────

def main(n_users: int = 10, k: int = 5):
    spark = create_spark_session("DevMatch-Recommend-Test")
    csv_path = os.path.join(DATA_DIR, "github_events.csv")

    # pick real user IDs from training data
    raw      = spark.read.csv(csv_path, header=True, inferSchema=True)
    user_ids = [
        r["actor_id"]
        for r in raw.select("actor_id").dropna().distinct().limit(n_users).collect()
    ]
    print(f"\n[Recommend] Generating Top-{k} recs for user_ids: {user_ids}")

    recs = batch_recommend(spark, user_ids, k=k)
    recs = enrich_with_repo_names(spark, recs)
    recs.orderBy("actor_id", F.desc("score")).show(n_users * k, truncate=False)

    print(f"\n[Recommend] Source distribution:")
    recs.groupBy("source").count().show()

    spark.stop()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", type=int, default=10)
    parser.add_argument("--k",     type=int, default=5)
    args = parser.parse_args()
    main(n_users=args.users, k=args.k)
