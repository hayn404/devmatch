"""
DevMatch Spark Structured Streaming Consumer
=============================================
Main streaming pipeline that:
  1. Reads from Kafka topic devmatch-events
  2. Parses and validates JSON events
  3. Routes malformed records to a dead-letter queue (DLQ)
  4. Applies a 10-minute watermark to handle late events
  5. Runs sliding-window analytics and alert queries
  6. Calls the ALS model (foreachBatch) to generate real-time recommendations
  7. Writes recommendations and analytics to SQLite (for the dashboard)
  8. Measures and logs end-to-end latency

Architecture note — why foreachBatch for recommendations?
  Spark's continuous streaming mode doesn't support arbitrary Spark ML model
  calls inside a query.  foreachBatch gives us a regular micro-batch DataFrame
  that we can pass to the ALS recommendForUserSubset() call.  This runs every
  TRIGGER_INTERVAL seconds, giving near-real-time recommendations with the
  stability of batch processing.

Run:
    python -m streaming.consumer
    python -m streaming.consumer --local     (overrides Kafka to localhost:9092)
"""

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs.spark_config import (
    create_spark_session, CHECKPOINT_DIR, DB_PATH,
    TRIGGER_INTERVAL, WATERMARK_DURATION,
    SLIDING_WINDOW_DURATION, SLIDING_WINDOW_SLIDE,
    TUMBLING_WINDOW_DURATION,
)
from configs.kafka_config import (
    SPARK_KAFKA_OPTIONS, TOPIC_DLQ, TOPIC_ALERTS,
    TOPIC_RECOMMENDATIONS, KAFKA_PRODUCER_CONFIG,
)
from streaming.schema import EVENT_SCHEMA
from streaming.analytics import compute_trending, compute_engagement, compute_language_trends
from streaming.alerts import detect_viral_repos, detect_bot_activity, detect_language_surge
from ml.recommend import batch_recommend, enrich_with_repo_names

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType, TimestampType

# ─── SQLite sink (shared with dashboard) ──────────────────────────────────────

def _init_db(db_path: str) -> None:
    """Create SQLite tables on first run."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    con = sqlite3.connect(db_path)
    cur = con.cursor()
    cur.executescript("""
        CREATE TABLE IF NOT EXISTS recommendations (
            actor_id   INTEGER,
            repo_id    INTEGER,
            repo_name  TEXT,
            language   TEXT,
            score      REAL,
            source     TEXT,
            rec_time   TEXT,
            PRIMARY KEY (actor_id, repo_id)
        );

        CREATE TABLE IF NOT EXISTS trending_repos (
            repo_id          INTEGER PRIMARY KEY,
            repo_name        TEXT,
            language         TEXT,
            event_count      INTEGER,
            unique_users     INTEGER,
            trending_score   REAL,
            window_start     TEXT,
            window_end       TEXT,
            updated_at       TEXT
        );

        CREATE TABLE IF NOT EXISTS alerts (
            alert_id     TEXT PRIMARY KEY,
            alert_type   TEXT,
            severity     TEXT,
            message      TEXT,
            metric_value REAL,
            alert_time   TEXT
        );

        CREATE TABLE IF NOT EXISTS stream_metrics (
            batch_id         INTEGER PRIMARY KEY,
            events_processed INTEGER,
            malformed_count  INTEGER,
            late_count       INTEGER,
            avg_latency_ms   REAL,
            max_latency_ms   REAL,
            recommendations  INTEGER,
            batch_time       TEXT
        );

        CREATE TABLE IF NOT EXISTS language_trends (
            language    TEXT PRIMARY KEY,
            event_count INTEGER,
            updated_at  TEXT
        );
    """)
    con.commit()
    con.close()


def _upsert_recommendations(con: sqlite3.Connection, rows: list) -> None:
    con.executemany(
        "INSERT OR REPLACE INTO recommendations "
        "(actor_id, repo_id, repo_name, language, score, source, rec_time) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        rows,
    )


def _upsert_trending(con: sqlite3.Connection, rows: list) -> None:
    con.executemany(
        "INSERT OR REPLACE INTO trending_repos "
        "(repo_id, repo_name, language, event_count, unique_users, "
        "trending_score, window_start, window_end, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )


def _insert_alert(con: sqlite3.Connection, row: dict) -> None:
    con.execute(
        "INSERT OR IGNORE INTO alerts "
        "(alert_id, alert_type, severity, message, metric_value, alert_time) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (row["alert_id"], row["alert_type"], row["severity"],
         row["message"], row["metric_value"], row["alert_time"]),
    )


# ─── Latency measurement ──────────────────────────────────────────────────────

def _compute_latency(batch_df):
    """
    End-to-end latency = processing_time − ingestion_time.
    ingestion_time is set by the Kafka producer at send time.
    processing_time is the current timestamp in the executor.
    """
    now_ms = int(time.time() * 1000)
    latency_df = (
        batch_df
        .withColumn(
            "ingestion_ms",
            (F.unix_timestamp(
                F.to_timestamp(F.col("ingestion_time"))) * 1000
            ).cast("long")
        )
        .withColumn("latency_ms", F.lit(now_ms) - F.col("ingestion_ms"))
        .filter(F.col("latency_ms") > 0)
        .filter(F.col("latency_ms") < 600_000)   # discard stale (>10 min)
    )
    agg = latency_df.agg(
        F.mean("latency_ms").alias("avg"),
        F.max("latency_ms").alias("max"),
    ).collect()
    if agg:
        return float(agg[0]["avg"] or 0), float(agg[0]["max"] or 0)
    return 0.0, 0.0


# ─── foreachBatch handler ─────────────────────────────────────────────────────

_batch_counter = 0

def process_batch(batch_df, batch_id: int) -> None:
    """
    Called for every micro-batch by Spark Structured Streaming.
    Runs ALS recommendations, analytics, and alerts, then writes to SQLite.
    """
    global _batch_counter
    _batch_counter += 1

    if batch_df.isEmpty():
        print(f"[Batch {batch_id}] Empty batch, skipping.")
        return

    spark = batch_df.sparkSession
    t0    = time.time()

    # ── Latency ───────────────────────────────────────────────────────────────
    avg_latency, max_latency = _compute_latency(batch_df)

    # ── Batch stats ───────────────────────────────────────────────────────────
    total_events   = batch_df.count()
    malformed_cnt  = batch_df.filter(F.col("is_malformed") == True).count()
    late_cnt       = batch_df.filter(F.col("is_late")      == True).count()
    valid_df       = batch_df.filter(
        F.col("is_malformed").isNull() | (F.col("is_malformed") == False)
    )

    print(f"\n{'─'*60}")
    print(f"[Batch {batch_id}] events={total_events:,} | "
          f"malformed={malformed_cnt} | late={late_cnt} | "
          f"avg_latency={avg_latency:.0f}ms | max_latency={max_latency:.0f}ms")

    # ── ALS recommendations ───────────────────────────────────────────────────
    user_ids = [
        r["actor_id"]
        for r in valid_df.select("actor_id").dropna().distinct().limit(500).collect()
    ]

    rec_rows = []
    if user_ids:
        try:
            recs_df = batch_recommend(spark, user_ids, k=10)
            recs_df = enrich_with_repo_names(spark, recs_df)
            rec_rows = [
                (r["actor_id"], r["repo_id"],
                 r.get("repo_name", ""), r.get("language", ""),
                 float(r["score"]), r["source"], r["rec_time"])
                for r in recs_df.collect()
            ]
            print(f"[Batch {batch_id}] Generated {len(rec_rows)} recommendations "
                  f"for {len(user_ids)} users")
        except Exception as exc:
            print(f"[Batch {batch_id}] Recommendation error: {exc}")

    # ── Trending repos ────────────────────────────────────────────────────────
    trending_rows = []
    try:
        trending = compute_trending(valid_df).collect()
        now_str  = datetime.now(timezone.utc).isoformat()
        trending_rows = [
            (r["repo_id"], r.get("repo_name", ""), r.get("language", ""),
             int(r["event_count"]), int(r["unique_users"]),
             float(r["trending_score"]),
             str(r.get("window_start", "")), str(r.get("window_end", "")),
             now_str)
            for r in trending
        ]
        print(f"[Batch {batch_id}] Top trending repos: "
              + ", ".join(str(r[0]) for r in trending_rows[:5]))
    except Exception as exc:
        print(f"[Batch {batch_id}] Trending error: {exc}")

    # ── Alerts ────────────────────────────────────────────────────────────────
    alert_rows = []
    try:
        viral_alerts = detect_viral_repos(valid_df)
        bot_alerts   = detect_bot_activity(valid_df)
        lang_alerts  = detect_language_surge(valid_df)
        alert_rows   = viral_alerts + bot_alerts + lang_alerts

        for alert in alert_rows:
            severity_icon = {"LOW": "ℹ️", "MEDIUM": "⚠️", "HIGH": "🔴", "CRITICAL": "🚨"}.get(
                alert["severity"], "•"
            )
            print(f"  {severity_icon} ALERT [{alert['alert_type']}] {alert['message']}")
    except Exception as exc:
        print(f"[Batch {batch_id}] Alert error: {exc}")

    # ── Language trends ───────────────────────────────────────────────────────
    lang_trend_rows = []
    try:
        lang_counts = (
            valid_df.groupBy("language")
            .agg(F.count("*").alias("event_count"))
            .collect()
        )
        now_str = datetime.now(timezone.utc).isoformat()
        lang_trend_rows = [
            (r["language"], int(r["event_count"]), now_str)
            for r in lang_counts if r["language"]
        ]
    except Exception as exc:
        print(f"[Batch {batch_id}] Language trend error: {exc}")

    # ── Write to SQLite ───────────────────────────────────────────────────────
    try:
        con = sqlite3.connect(DB_PATH)
        if rec_rows:
            _upsert_recommendations(con, rec_rows)
        if trending_rows:
            _upsert_trending(con, trending_rows)
        for alert in alert_rows:
            _insert_alert(con, alert)
        if lang_trend_rows:
            con.executemany(
                "INSERT OR REPLACE INTO language_trends (language, event_count, updated_at) "
                "VALUES (?, ?, ?)", lang_trend_rows
            )
        con.execute(
            "INSERT OR REPLACE INTO stream_metrics "
            "(batch_id, events_processed, malformed_count, late_count, "
            "avg_latency_ms, max_latency_ms, recommendations, batch_time) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (batch_id, total_events, malformed_cnt, late_cnt,
             avg_latency, max_latency, len(rec_rows),
             datetime.now(timezone.utc).isoformat()),
        )
        con.commit()
        con.close()
    except Exception as exc:
        print(f"[Batch {batch_id}] SQLite write error: {exc}")

    elapsed = time.time() - t0
    print(f"[Batch {batch_id}] Done in {elapsed:.2f}s")


# ─── Main streaming pipeline ──────────────────────────────────────────────────

def run_streaming(local: bool = True) -> None:
    spark = create_spark_session("DevMatch-Streaming", local=local)
    _init_db(DB_PATH)

    kafka_opts = dict(SPARK_KAFKA_OPTIONS)
    if not local:
        kafka_opts["kafka.bootstrap.servers"] = "kafka:29092"

    print("[Streaming] Connecting to Kafka …")

    # ── 1. Read raw bytes from Kafka ──────────────────────────────────────────
    raw_stream = (
        spark.readStream
        .format("kafka")
        .options(**kafka_opts)
        .load()
    )

    # ── 2. Parse JSON payload ─────────────────────────────────────────────────
    parsed = (
        raw_stream
        .select(
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(
                F.col("value").cast("string"),
                EVENT_SCHEMA
            ).alias("data")
        )
        .select("offset", "kafka_timestamp", "data.*")
    )

    # ── 3. Cast timestamps & add event_time ───────────────────────────────────
    with_times = (
        parsed
        .withColumn(
            "event_time",
            F.coalesce(
                F.to_timestamp(F.col("created_at")),
                F.col("kafka_timestamp"),   # fallback if created_at is null
            )
        )
        .withColumn("processing_time", F.current_timestamp())
    )

    # ── 4. Split: valid vs malformed ──────────────────────────────────────────
    # Malformed = JSON parse failed (data.* is all null) OR flagged by producer
    valid_stream = with_times.filter(
        F.col("actor_id").isNotNull()
        & F.col("repo_id").isNotNull()
        & F.col("event_type").isNotNull()
        & (F.col("event_type") != "")
        & (F.col("is_malformed") == False)
    )

    malformed_stream = with_times.filter(
        F.col("actor_id").isNull()
        | F.col("repo_id").isNull()
        | F.col("event_type").isNull()
        | (F.col("event_type") == "")
        | (F.col("is_malformed") == True)
    )

    # ── 5. Apply watermark for late-data handling ─────────────────────────────
    # Watermark of 10 minutes: events arriving > 10 min after their event_time
    # are dropped from aggregations but still processed individually.
    watermarked = valid_stream.withWatermark("event_time", WATERMARK_DURATION)

    # ── 6. Malformed → DLQ console sink ──────────────────────────────────────
    dlq_query = (
        malformed_stream
        .select(
            F.col("offset"),
            F.col("event_id"),
            F.col("actor_id"),
            F.col("repo_id"),
            F.col("event_type"),
            F.col("kafka_timestamp"),
        )
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 5)
        .queryName("dlq_stream")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # ── 7. Sliding-window trending analytics → console ────────────────────────
    trending_stream = (
        watermarked
        .groupBy(
            F.window("event_time", SLIDING_WINDOW_DURATION, SLIDING_WINDOW_SLIDE),
            F.col("repo_id"),
            F.col("repo_name"),
            F.col("language"),
        )
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("actor_id").alias("unique_users"),
            F.avg("confidence").alias("avg_confidence"),
        )
        .withColumn(
            "trending_score",
            # trending = (events × unique_users) / window_minutes
            # normalises by time so a slow window doesn't unfairly rank high
            (F.col("event_count") * F.col("unique_users"))
            / (F.lit(int(SLIDING_WINDOW_DURATION.split()[0]))),
        )
        .withColumn("window_start", F.col("window.start").cast("string"))
        .withColumn("window_end",   F.col("window.end").cast("string"))
        .drop("window")
        .orderBy(F.desc("trending_score"))
    )

    trending_query = (
        trending_stream
        .writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 10)
        .queryName("trending_stream")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # ── 8. Main foreachBatch: ALS recommendations + SQLite ────────────────────
    main_query = (
        watermarked
        .writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .queryName("main_stream")
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "main"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print("[Streaming] All queries started. Waiting for data …\n")
    print(f"  • main_stream    → SQLite ({DB_PATH})")
    print(f"  • trending_stream → console (sliding window)")
    print(f"  • dlq_stream      → console (malformed events)")
    print(f"\n  Trigger interval : {TRIGGER_INTERVAL}")
    print(f"  Watermark        : {WATERMARK_DURATION}")
    print(f"  Checkpoint dir   : {CHECKPOINT_DIR}")
    print("\n  Press Ctrl+C to stop gracefully.\n")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n[Streaming] Stopping all queries …")
        for q in spark.streams.active:
            q.stop()
        print("[Streaming] Stopped.")
    finally:
        spark.stop()


# ─── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DevMatch Streaming Consumer")
    parser.add_argument("--local", action="store_true", default=True,
                        help="Run in local mode (default: True)")
    parser.add_argument("--cluster", action="store_true",
                        help="Connect to Docker Spark cluster")
    args = parser.parse_args()

    run_streaming(local=not args.cluster)
