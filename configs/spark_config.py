"""
Spark session configuration for DevMatch.

Design decisions:
  • Kryo serialization: 10-30% faster than Java default for structured data.
  • adaptive query execution (AQE): auto-coalesces shuffle partitions so
    small micro-batches don't over-partition.
  • GC tuning: G1GC with 20% heap reserved for Spark overhead prevents
    full GC pauses during long streaming runs.
  • Checkpoint dir uses local path for dev; swap to hdfs:// in production.
"""

import os
from pyspark.sql import SparkSession

# ─── Paths ────────────────────────────────────────────────────────────────────

BASE_DIR        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_DIR  = os.path.join(BASE_DIR, "checkpoints")
MODEL_DIR       = os.path.join(BASE_DIR, "models", "als_model")
DATA_DIR        = os.path.join(BASE_DIR, "data")
DB_PATH         = os.path.join(BASE_DIR, "data", "devmatch.db")

# ─── Spark + Kafka package ────────────────────────────────────────────────────
# Must match Spark version (3.5.x) and Scala version (2.12).

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"

# ─── Streaming trigger interval ───────────────────────────────────────────────

TRIGGER_INTERVAL        = "10 seconds"   # micro-batch duration
WATERMARK_DURATION      = "10 minutes"   # max late-arrival tolerance
SLIDING_WINDOW_DURATION = "5 minutes"    # analytics aggregation window
SLIDING_WINDOW_SLIDE    = "1 minute"     # window slide step
TUMBLING_WINDOW_DURATION= "5 minutes"    # alert aggregation window

# ─── ALS model parameters ─────────────────────────────────────────────────────

ALS_PARAMS = {
    "rank":          50,      # latent factor dimensions (higher → richer but slower)
    "maxIter":       15,      # SGD iterations (15 is enough for convergence here)
    "regParam":      0.01,    # L2 regularisation (prevents overfitting on power-law data)
    "alpha":         40.0,    # confidence weight for implicit feedback (ALS.trainImplicit)
    "implicitPrefs": True,    # GitHub events are implicit (no explicit ratings)
    "coldStartStrategy": "drop",  # drop NaN predictions during evaluation
    "nonnegative":   True,    # keep latent factors non-negative (interpretability)
    "numUserBlocks": 10,
    "numItemBlocks": 10,
}

TOP_K_RECOMMENDATIONS = 10   # repos recommended per user

# ─── Alert thresholds ─────────────────────────────────────────────────────────

ALERT_THRESHOLDS = {
    "viral_repo_stars_per_minute":  50,    # repo trending alert
    "bot_events_per_minute":        120,   # same user, >120 events/min = suspicious
    "rating_spike_zscore":          3.0,   # z-score for anomaly detection
    "language_surge_pct":           200,   # 200% increase in language activity
}


def create_spark_session(app_name: str = "DevMatch", local: bool = True) -> SparkSession:
    """
    Build a SparkSession with performance-tuned settings.

    Args:
        app_name: Spark application name shown in the UI.
        local:    True → local[*] mode for development.
                  False → connects to spark://spark-master:7077 in Docker.
    """
    master = "local[*]" if local else "spark://spark-master:7077"

    session = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        # ── Kafka package ──
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        # ── Serialization ──
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryoserializer.buffer.max", "512m")
        # ── Memory ──
        .config("spark.driver.memory",    "4g")
        .config("spark.executor.memory",  "4g")
        .config("spark.memory.fraction",  "0.8")
        .config("spark.memory.storageFraction", "0.3")
        # ── Shuffle & partitions ──
        .config("spark.sql.shuffle.partitions", "8")   # small for local mode
        .config("spark.sql.adaptive.enabled",   "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.default.parallelism", "8")
        # ── Streaming ──
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        # ── GC tuning ──
        .config("spark.driver.extraJavaOptions",
                "-XX:+UseG1GC -XX:G1HeapRegionSize=16m "
                "-XX:InitiatingHeapOccupancyPercent=35")
        .config("spark.executor.extraJavaOptions",
                "-XX:+UseG1GC -XX:G1HeapRegionSize=16m")
        # ── Logging ──
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("WARN")
    return session
