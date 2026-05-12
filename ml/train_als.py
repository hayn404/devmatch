"""
ALS Batch Training Pipeline
=============================
Trains a PySpark ALS model on the real GitHub Archive events and saves
the fitted model to models/als_model/.

Key design choices:
  implicitPrefs=True  — GitHub events are behavioural signals (no explicit
                        rating scale). ALS treats the confidence column as
                        c_ui = 1 + alpha * r_ui, not as a preference value.

  Aggregation before fit — multiple events per (user, repo) pair are
                           aggregated into one row by summing confidence.
                           This collapses e.g. 3 StarEvents into a single
                           high-confidence observation rather than three
                           low-confidence ones.

  nonnegative=True    — keeps latent factors ≥ 0, improving interpretability
                        (each factor represents a positive "affinity dimension").

  coldStartStrategy="nan" at inference — returns NaN for unknown users/items
                           so the recommendation layer can apply a fallback
                           rather than crashing.

Run:
    python -m ml.train_als
    python -m ml.train_als --tune     (enables grid-search cross-validation)
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs.spark_config import create_spark_session, ALS_PARAMS, MODEL_DIR, DATA_DIR

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType


# ─── Data loading ─────────────────────────────────────────────────────────────

def load_interactions(spark, csv_path: str):
    """
    Load the GH Archive CSV and build an interaction DataFrame suitable for ALS.

    Returns a DataFrame with columns:
        actor_id (int)  — remapped dense user index
        repo_id  (int)  — remapped dense item index
        confidence (float) — aggregated implicit confidence score
    """
    print(f"[ALS] Loading data from {csv_path}")
    raw = spark.read.csv(csv_path, header=True, inferSchema=True)

    print(f"[ALS] Raw rows: {raw.count():,}")
    raw.printSchema()

    # ── Keep only valid rows ──────────────────────────────────────────────────
    df = (
        raw
        .filter(F.col("actor_id").isNotNull())
        .filter(F.col("repo_id").isNotNull())
        .filter(F.col("confidence").isNotNull())
        .filter(F.col("is_malformed") == False)
        .withColumn("actor_id",   F.col("actor_id").cast(IntegerType()))
        .withColumn("repo_id",    F.col("repo_id").cast(IntegerType()))
        .withColumn("confidence", F.col("confidence").cast(FloatType()))
    )

    # ── Aggregate: sum confidence per (user, repo) pair ───────────────────────
    # Rationale: a user who starred AND forked a repo should have higher
    # confidence than one who only starred it.  Summing naturally captures this.
    interactions = (
        df.groupBy("actor_id", "repo_id")
          .agg(F.sum("confidence").alias("confidence"))
          .withColumn("confidence", F.least(F.col("confidence"), F.lit(5.0)))
          # cap at 5.0 to prevent power-users from dominating the matrix
    )

    n_users = interactions.select("actor_id").distinct().count()
    n_items = interactions.select("repo_id").distinct().count()
    n_pairs = interactions.count()
    sparsity = 1.0 - n_pairs / (n_users * n_items)

    print(f"[ALS] Interaction matrix: {n_users:,} users × {n_items:,} repos")
    print(f"[ALS] Non-zero pairs    : {n_pairs:,}")
    print(f"[ALS] Matrix sparsity   : {sparsity:.6f} ({sparsity*100:.4f}%)")

    return interactions


# ─── Training ─────────────────────────────────────────────────────────────────

def train(spark, interactions, params: dict):
    """
    Split data 80/20, train ALS, return (model, train_df, test_df).
    """
    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()

    print(f"\n[ALS] Train size: {train_df.count():,}  |  Test size: {test_df.count():,}")
    print(f"[ALS] Training with params: {params}")

    als = ALS(
        userCol          = "actor_id",
        itemCol          = "repo_id",
        ratingCol        = "confidence",
        rank             = params["rank"],
        maxIter          = params["maxIter"],
        regParam         = params["regParam"],
        alpha            = params["alpha"],
        implicitPrefs    = params["implicitPrefs"],
        coldStartStrategy= "drop",         # drop NaN rows during evaluation
        nonnegative      = params["nonnegative"],
        numUserBlocks    = params["numUserBlocks"],
        numItemBlocks    = params["numItemBlocks"],
    )

    t0    = time.time()
    model = als.fit(train_df)
    elapsed = time.time() - t0
    print(f"[ALS] Training complete in {elapsed:.1f}s")

    return model, train_df, test_df


# ─── Evaluation ───────────────────────────────────────────────────────────────

def evaluate(model, test_df) -> float:
    """
    Compute RMSE on held-out confidence scores.

    Note: RMSE on implicit confidence is a proxy metric. The real quality
    signal is Precision@K and Recall@K (see ml/evaluate.py for ranking
    metrics). RMSE here is used for model selection during hyperparameter
    tuning.
    """
    predictions = model.transform(test_df)
    evaluator   = RegressionEvaluator(
        metricName    = "rmse",
        labelCol      = "confidence",
        predictionCol = "prediction",
    )
    rmse = evaluator.evaluate(predictions)
    print(f"[ALS] RMSE on test set: {rmse:.4f}")
    return rmse


# ─── Hyperparameter tuning ────────────────────────────────────────────────────

def tune(spark, interactions) -> object:
    """
    Grid-search CrossValidator over rank × regParam × maxIter.
    Uses 3-fold CV — be aware this takes 3× longer than a single fit.
    """
    print("[ALS] Starting hyperparameter tuning …")

    train_df, test_df = interactions.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()

    als = ALS(
        userCol="actor_id", itemCol="repo_id", ratingCol="confidence",
        implicitPrefs=True, coldStartStrategy="drop", nonnegative=True,
    )

    param_grid = (
        ParamGridBuilder()
        .addGrid(als.rank,     [10, 25, 50])
        .addGrid(als.regParam, [0.001, 0.01, 0.1])
        .addGrid(als.maxIter,  [10, 15])
        .build()
    )

    evaluator = RegressionEvaluator(
        metricName="rmse", labelCol="confidence", predictionCol="prediction"
    )

    cv = CrossValidator(
        estimator          = als,
        estimatorParamMaps = param_grid,
        evaluator          = evaluator,
        numFolds           = 3,
        seed               = 42,
    )

    cv_model = cv.fit(train_df)
    best     = cv_model.bestModel

    print(f"[ALS] Best rank     : {best.rank}")
    print(f"[ALS] Best regParam : {best._java_obj.parent().getRegParam()}")
    print(f"[ALS] Best maxIter  : {best._java_obj.parent().getMaxIter()}")
    print(f"[ALS] Avg RMSE (CV) : {min(cv_model.avgMetrics):.4f}")

    return best


# ─── Top-K recommendation preview ─────────────────────────────────────────────

def show_recommendations(model, n_users: int = 10, k: int = 10) -> None:
    """Print Top-K repo recommendations for a sample of users."""
    print(f"\n[ALS] Sample Top-{k} recommendations for {n_users} users:")
    recs = model.recommendForAllUsers(k)
    recs.limit(n_users).show(truncate=False)


# ─── Entry point ──────────────────────────────────────────────────────────────

def main(do_tune: bool = False):
    spark = create_spark_session("DevMatch-ALS-Training")

    csv_path = os.path.join(DATA_DIR, "github_events.csv")
    if not os.path.exists(csv_path):
        print(f"[ALS] ERROR: {csv_path} not found.")
        print("      Run: python -m producer.download_gharchive")
        sys.exit(1)

    interactions = load_interactions(spark, csv_path)
    interactions.cache()

    if do_tune:
        model = tune(spark, interactions)
    else:
        model, train_df, test_df = train(spark, interactions, ALS_PARAMS)
        evaluate(model, test_df)

    show_recommendations(model, n_users=5, k=10)

    # ── Save model ─────────────────────────────────────────────────────────────
    os.makedirs(os.path.dirname(MODEL_DIR), exist_ok=True)
    model.write().overwrite().save(MODEL_DIR)
    print(f"\n[ALS] Model saved to {MODEL_DIR}")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tune", action="store_true",
                        help="Run cross-validated hyperparameter grid search")
    args = parser.parse_args()
    main(do_tune=args.tune)
