"""
ALS Model Evaluation — Ranking Metrics
========================================
Computes Precision@K, Recall@K, NDCG@K, and Coverage for the trained ALS model.

Why ranking metrics instead of just RMSE?
  RMSE measures prediction error on confidence scores — which is a proxy.
  What we actually care about is: "are the recommended repos relevant?"
  Precision@K and Recall@K measure this directly by checking whether items
  in the Top-K list appear in the held-out test interactions.

Run:
    python -m ml.evaluate
    python -m ml.evaluate --k 5
    python -m ml.evaluate --k 10 --sample 5000
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs.spark_config import create_spark_session, MODEL_DIR, DATA_DIR

from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F, Window
from pyspark.sql.types import IntegerType, FloatType


# ─── Helpers ──────────────────────────────────────────────────────────────────

def load_model(model_dir: str) -> ALSModel:
    if not os.path.exists(model_dir):
        print(f"[Eval] Model not found at {model_dir}. Run ml/train_als.py first.")
        sys.exit(1)
    return ALSModel.load(model_dir)


def load_test_interactions(spark, csv_path: str, test_fraction: float = 0.2,
                           sample: int | None = None):
    """
    Reload the full interaction matrix and return a test split.
    Uses the same seed (42) as train_als.py so the split is identical.
    """
    raw = spark.read.csv(csv_path, header=True, inferSchema=True)
    interactions = (
        raw
        .filter(F.col("actor_id").isNotNull() & F.col("repo_id").isNotNull())
        .filter(F.col("is_malformed") == False)
        .withColumn("actor_id",   F.col("actor_id").cast(IntegerType()))
        .withColumn("repo_id",    F.col("repo_id").cast(IntegerType()))
        .withColumn("confidence", F.col("confidence").cast(FloatType()))
        .groupBy("actor_id", "repo_id")
        .agg(F.sum("confidence").alias("confidence"))
        .withColumn("confidence", F.least(F.col("confidence"), F.lit(5.0)))
    )
    _, test_df = interactions.randomSplit([1 - test_fraction, test_fraction], seed=42)
    if sample:
        # restrict to a random subset of users for faster evaluation
        user_sample = (
            test_df.select("actor_id").distinct()
            .sample(fraction=min(1.0, sample / test_df.select("actor_id").distinct().count()))
            .limit(sample)
        )
        test_df = test_df.join(user_sample, on="actor_id")
    return test_df


# ─── Ranking metrics ──────────────────────────────────────────────────────────

def precision_recall_at_k(model: ALSModel, test_df, k: int) -> dict:
    """
    Precision@K : fraction of Top-K recommendations that are relevant.
    Recall@K    : fraction of relevant items found in Top-K.
    NDCG@K      : normalised discounted cumulative gain (position-aware).

    'Relevant' = test interaction with confidence ≥ median confidence.
    """
    # ── Ground truth: actual repos interacted with per user ───────────────────
    median_conf = test_df.approxQuantile("confidence", [0.5], 0.01)[0]

    actual = (
        test_df
        .filter(F.col("confidence") >= median_conf)
        .groupBy("actor_id")
        .agg(F.collect_set("repo_id").alias("actual_items"))
    )

    # ── Model predictions: Top-K recs per user ────────────────────────────────
    # Only generate recs for users present in the test set
    test_users   = test_df.select("actor_id").distinct()
    user_recs    = model.recommendForUserSubset(test_users, k)

    predicted = (
        user_recs
        .select(
            F.col("actor_id"),
            F.col("recommendations.repo_id").alias("predicted_items"),
        )
    )

    # ── Join and compute metrics ───────────────────────────────────────────────
    joined = actual.join(predicted, on="actor_id", how="inner")

    @F.udf(returnType=FloatType())
    def precision_udf(actual_list, predicted_list):
        if not predicted_list:
            return 0.0
        hits = len(set(actual_list) & set(predicted_list))
        return hits / len(predicted_list)

    @F.udf(returnType=FloatType())
    def recall_udf(actual_list, predicted_list):
        if not actual_list:
            return 0.0
        hits = len(set(actual_list) & set(predicted_list))
        return hits / len(actual_list)

    @F.udf(returnType=FloatType())
    def ndcg_udf(actual_list, predicted_list):
        import math
        actual_set = set(actual_list)
        dcg  = sum(
            (1.0 / math.log2(rank + 2))
            for rank, item in enumerate(predicted_list)
            if item in actual_set
        )
        idcg = sum(1.0 / math.log2(i + 2) for i in range(min(len(actual_set), k)))
        return float(dcg / idcg) if idcg > 0 else 0.0

    metrics_df = (
        joined
        .withColumn("precision", precision_udf("actual_items", "predicted_items"))
        .withColumn("recall",    recall_udf("actual_items",    "predicted_items"))
        .withColumn("ndcg",      ndcg_udf("actual_items",      "predicted_items"))
    )

    agg = metrics_df.agg(
        F.mean("precision").alias("precision_at_k"),
        F.mean("recall").alias("recall_at_k"),
        F.mean("ndcg").alias("ndcg_at_k"),
        F.count("actor_id").alias("evaluated_users"),
    ).collect()[0]

    return {
        "precision_at_k":  round(agg["precision_at_k"],  4),
        "recall_at_k":     round(agg["recall_at_k"],     4),
        "ndcg_at_k":       round(agg["ndcg_at_k"],       4),
        "evaluated_users": int(agg["evaluated_users"]),
        "k":               k,
    }


def catalog_coverage(model: ALSModel, all_repo_ids, k: int) -> float:
    """
    Catalog coverage = fraction of unique repos that appear in at least
    one user's Top-K recommendation list.
    High coverage means the model doesn't just recommend popular items.
    """
    # sample 2000 users for coverage (full scan is expensive)
    sample_users = all_repo_ids.select("actor_id").distinct().limit(2_000)
    recs         = model.recommendForUserSubset(sample_users, k)
    recommended  = (
        recs
        .select(F.explode("recommendations.repo_id").alias("repo_id"))
        .distinct()
        .count()
    )
    total = all_repo_ids.select("repo_id").distinct().count()
    return round(recommended / total, 4) if total > 0 else 0.0


# ─── Entry point ──────────────────────────────────────────────────────────────

def main(k: int = 10, sample: int | None = None):
    spark = create_spark_session("DevMatch-ALS-Evaluation")

    csv_path = os.path.join(DATA_DIR, "github_events.csv")
    model    = load_model(MODEL_DIR)

    print(f"[Eval] Loaded model from {MODEL_DIR}")
    print(f"[Eval] Evaluating at K={k}\n")

    test_df = load_test_interactions(spark, csv_path, sample=sample)
    test_df.cache()

    # ── Ranking metrics ────────────────────────────────────────────────────────
    metrics = precision_recall_at_k(model, test_df, k)

    print("┌─────────────────────────────────────────────┐")
    print(f"│  ALS Evaluation Results  (K = {k:<3})          │")
    print("├─────────────────────────────────────────────┤")
    print(f"│  Precision@{k:<2}    : {metrics['precision_at_k']:.4f}                    │")
    print(f"│  Recall@{k:<2}       : {metrics['recall_at_k']:.4f}                    │")
    print(f"│  NDCG@{k:<2}         : {metrics['ndcg_at_k']:.4f}                    │")
    print(f"│  Evaluated users: {metrics['evaluated_users']:<6,}                  │")
    print("└─────────────────────────────────────────────┘")

    # ── Coverage ───────────────────────────────────────────────────────────────
    raw    = spark.read.csv(csv_path, header=True, inferSchema=True)
    cov    = catalog_coverage(model, raw, k)
    print(f"\n[Eval] Catalog Coverage@{k}: {cov:.4f}  ({cov*100:.2f}% of repos recommended)")

    spark.stop()
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--k",      type=int, default=10)
    parser.add_argument("--sample", type=int, default=None,
                        help="Limit evaluation to N users (faster)")
    args = parser.parse_args()
    main(k=args.k, sample=args.sample)
