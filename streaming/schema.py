"""
Spark SQL Schemas for DevMatch Streaming Pipeline
===================================================
Centralising schemas here prevents silent type-mismatches between the Kafka
producer JSON and the Spark consumer, and makes schema evolution trackable
in version control.

EVENT_SCHEMA  — matches the JSON emitted by github_producer.py
ALERT_SCHEMA  — structure written to devmatch-alerts Kafka topic
REC_SCHEMA    — structure written to devmatch-recommendations Kafka topic
"""

from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, LongType, FloatType,
    StringType, BooleanType, TimestampType,
)

# ─── Incoming GitHub event ─────────────────────────────────────────────────────

EVENT_SCHEMA = StructType([
    StructField("event_id",       StringType(),  True),
    StructField("actor_id",       IntegerType(), True),   # dense-mapped user index
    StructField("actor_login",    StringType(),  True),
    StructField("repo_id",        IntegerType(), True),   # dense-mapped item index
    StructField("repo_name",      StringType(),  True),
    StructField("event_type",     StringType(),  True),
    StructField("language",       StringType(),  True),
    StructField("topic",          StringType(),  True),
    StructField("stars_count",    IntegerType(), True),
    StructField("forks_count",    IntegerType(), True),
    StructField("confidence",     FloatType(),   True),
    StructField("created_at",     StringType(),  True),   # ISO-8601 string → cast to timestamp
    StructField("ingestion_time", StringType(),  True),   # producer send time (ISO-8601)
    StructField("is_malformed",   BooleanType(), True),
    StructField("is_late",        BooleanType(), True),
])

# ─── Alert record ─────────────────────────────────────────────────────────────

ALERT_SCHEMA = StructType([
    StructField("alert_id",    StringType(), False),
    StructField("alert_type",  StringType(), False),   # "viral_repo" | "bot_activity" | "lang_surge"
    StructField("severity",    StringType(), False),   # "LOW" | "MEDIUM" | "HIGH" | "CRITICAL"
    StructField("message",     StringType(), False),
    StructField("repo_id",     IntegerType(), True),
    StructField("actor_id",    IntegerType(), True),
    StructField("language",    StringType(),  True),
    StructField("metric_value",FloatType(),   True),
    StructField("threshold",   FloatType(),   True),
    StructField("window_start",StringType(),  True),
    StructField("window_end",  StringType(),  True),
    StructField("alert_time",  StringType(),  False),
])

# ─── Recommendation record ────────────────────────────────────────────────────

REC_SCHEMA = StructType([
    StructField("actor_id",  IntegerType(), False),
    StructField("repo_id",   IntegerType(), False),
    StructField("repo_name", StringType(),  True),
    StructField("language",  StringType(),  True),
    StructField("score",     FloatType(),   False),
    StructField("source",    StringType(),  False),   # "als" | "popularity"
    StructField("rec_time",  StringType(),  False),
])

# ─── Streaming analytics aggregation ──────────────────────────────────────────

ANALYTICS_SCHEMA = StructType([
    StructField("window_start",      StringType(),  False),
    StructField("window_end",        StringType(),  False),
    StructField("repo_id",           IntegerType(), True),
    StructField("repo_name",         StringType(),  True),
    StructField("language",          StringType(),  True),
    StructField("event_count",       LongType(),    True),
    StructField("unique_users",      LongType(),    True),
    StructField("avg_confidence",    FloatType(),   True),
    StructField("trending_score",    FloatType(),   True),
    StructField("engagement_score",  FloatType(),   True),
    StructField("popularity_velocity", FloatType(), True),
])

# ─── Validation helper ────────────────────────────────────────────────────────

REQUIRED_FIELDS = {"actor_id", "repo_id", "event_type", "confidence", "created_at"}

def is_valid_event(row) -> bool:
    """
    Python-level validation (used in foreachBatch for DLQ routing).
    Spark-level filtering handles the common cases; this catches edge cases.
    """
    for field in REQUIRED_FIELDS:
        val = getattr(row, field, None)
        if val is None:
            return False
    if not isinstance(getattr(row, "actor_id"), int):
        return False
    if not isinstance(getattr(row, "repo_id"), int):
        return False
    if getattr(row, "event_type", "") == "":
        return False
    return True
