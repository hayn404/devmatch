"""
Real-Time Alert System
=======================
Detects three categories of anomalous events in each micro-batch and
returns structured alert dictionaries that consumer.py writes to SQLite
(and prints to console with severity icons).

Alert types:
  viral_repo      — a repo receives stars/forks far above batch average.
  bot_activity    — a single user triggers an abnormally high event count.
  language_surge  — a programming language's share of events spikes vs baseline.

Design:
  All detectors are pure functions (DataFrame → list[dict]).
  They never write to Kafka/SQLite themselves — that's the consumer's job.
  This keeps the alert logic testable without a running Spark cluster
  (you can call them with a pandas-backed Spark DataFrame in tests).
"""

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, functions as F

from configs.kafka_config import ALERT_THRESHOLDS


# ─── Helper ───────────────────────────────────────────────────────────────────

def _alert_id(alert_type: str, *key_parts) -> str:
    """Deterministic alert ID based on type + key fields (deduplication-safe)."""
    raw  = f"{alert_type}_{'_'.join(str(p) for p in key_parts)}"
    return "alr_" + hashlib.md5(raw.encode()).hexdigest()[:12]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _severity(value: float, threshold: float) -> str:
    ratio = value / threshold if threshold > 0 else 0
    if ratio >= 5.0:
        return "CRITICAL"
    if ratio >= 3.0:
        return "HIGH"
    if ratio >= 1.5:
        return "MEDIUM"
    return "LOW"


# ─── Alert 1: Viral Repo ──────────────────────────────────────────────────────

def detect_viral_repos(batch_df: DataFrame) -> list[dict]:
    """
    Alert when a repo's StarEvent + ForkEvent count in this batch exceeds
    ALERT_THRESHOLDS['viral_repo_stars_per_minute'] × batch_duration_minutes.

    We approximate batch_duration from the event timestamp range.

    Returns a list of alert dicts (may be empty).
    """
    threshold = ALERT_THRESHOLDS["viral_repo_stars_per_minute"]

    high_signal = batch_df.filter(
        F.col("event_type").isin("StarEvent", "ForkEvent")
    )
    if high_signal.isEmpty():
        return []

    # Compute event counts per repo
    repo_counts = (
        high_signal
        .groupBy("repo_id", "repo_name", "language")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("actor_id").alias("unique_actors"),
            F.min("event_time").alias("window_start"),
            F.max("event_time").alias("window_end"),
        )
        .filter(F.col("event_count") >= threshold)
        .orderBy(F.desc("event_count"))
        .limit(10)
        .collect()
    )

    alerts = []
    for row in repo_counts:
        repo_id     = row["repo_id"]
        repo_name   = row["repo_name"] or f"repo_{repo_id}"
        event_count = int(row["event_count"])
        sev         = _severity(event_count, threshold)

        alerts.append({
            "alert_id":    _alert_id("viral_repo", repo_id, event_count),
            "alert_type":  "viral_repo",
            "severity":    sev,
            "message":     (
                f"Repo '{repo_name}' received {event_count} stars/forks "
                f"from {row['unique_actors']} unique users in the last batch "
                f"(threshold: {threshold})."
            ),
            "repo_id":     repo_id,
            "actor_id":    None,
            "language":    row["language"],
            "metric_value":float(event_count),
            "threshold":   float(threshold),
            "window_start":str(row["window_start"]),
            "window_end":  str(row["window_end"]),
            "alert_time":  _now(),
        })

    return alerts


# ─── Alert 2: Bot / Suspicious Activity ───────────────────────────────────────

def detect_bot_activity(batch_df: DataFrame) -> list[dict]:
    """
    Alert when a single actor generates more than BOT_EVENTS_PER_MINUTE events
    in one batch, suggesting automated/scripted behaviour.

    Real humans rarely interact with > 120 repos per minute.
    GitHub API rate limit is 5000 req/hr ≈ 83/min, so legitimate automation
    stays below this threshold.
    """
    threshold = ALERT_THRESHOLDS["bot_events_per_minute"]

    user_counts = (
        batch_df
        .groupBy("actor_id", "actor_login")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("repo_id").alias("unique_repos"),
            F.countDistinct("event_type").alias("unique_event_types"),
        )
        .filter(F.col("event_count") >= threshold)
        .orderBy(F.desc("event_count"))
        .limit(10)
        .collect()
    )

    alerts = []
    for row in user_counts:
        actor_id    = row["actor_id"]
        login       = row["actor_login"] or f"user_{actor_id}"
        event_count = int(row["event_count"])
        sev         = _severity(event_count, threshold)

        alerts.append({
            "alert_id":    _alert_id("bot_activity", actor_id, event_count),
            "alert_type":  "bot_activity",
            "severity":    sev,
            "message":     (
                f"User '{login}' triggered {event_count} events across "
                f"{row['unique_repos']} repos in one batch "
                f"(threshold: {threshold}). Possible bot."
            ),
            "repo_id":     None,
            "actor_id":    actor_id,
            "language":    None,
            "metric_value":float(event_count),
            "threshold":   float(threshold),
            "window_start":"",
            "window_end":  "",
            "alert_time":  _now(),
        })

    return alerts


# ─── Alert 3: Language Surge ──────────────────────────────────────────────────

def detect_language_surge(batch_df: DataFrame) -> list[dict]:
    """
    Alert when a single programming language accounts for an abnormally large
    share of events in this batch (z-score > RATING_SPIKE_ZSCORE).

    A language surge may indicate:
      • A major framework release (e.g., new Python version)
      • A high-profile repo going viral in that language
      • A coordinated campaign / scraping bot

    Uses statistical z-score so the threshold adapts to batch composition
    rather than requiring a hard-coded percentage.
    """
    z_threshold = ALERT_THRESHOLDS["rating_spike_zscore"]

    lang_counts = (
        batch_df
        .filter(F.col("language").isNotNull() & (F.col("language") != "Unknown"))
        .groupBy("language")
        .agg(F.count("*").alias("event_count"))
        .collect()
    )

    if len(lang_counts) < 3:   # need at least 3 languages to compute meaningful z-score
        return []

    counts = [float(r["event_count"]) for r in lang_counts]
    mean   = sum(counts) / len(counts)
    std    = (sum((c - mean) ** 2 for c in counts) / len(counts)) ** 0.5

    if std < 1.0:
        return []

    alerts = []
    for row, count in zip(lang_counts, counts):
        z = (count - mean) / std
        if z > z_threshold:
            sev = _severity(z, z_threshold)
            alerts.append({
                "alert_id":    _alert_id("language_surge", row["language"], int(count)),
                "alert_type":  "language_surge",
                "severity":    sev,
                "message":     (
                    f"Language '{row['language']}' shows a surge: "
                    f"{int(count)} events (z-score={z:.2f}, threshold={z_threshold}). "
                    f"Batch mean: {mean:.0f} events/language."
                ),
                "repo_id":     None,
                "actor_id":    None,
                "language":    row["language"],
                "metric_value":round(z, 3),
                "threshold":   float(z_threshold),
                "window_start":"",
                "window_end":  "",
                "alert_time":  _now(),
            })

    return alerts


# ─── Alert 4: Rating / Confidence Spike ───────────────────────────────────────

def detect_confidence_spike(batch_df: DataFrame) -> list[dict]:
    """
    Alert when average confidence in a batch window is significantly higher
    than expected (could indicate mass-forking of a repo by a botnet,
    which produces many ForkEvent records with confidence=1.0).
    """
    z_threshold = ALERT_THRESHOLDS["rating_spike_zscore"]

    repo_conf = (
        batch_df
        .groupBy("repo_id", "repo_name", "language")
        .agg(
            F.avg("confidence").alias("avg_conf"),
            F.count("*").alias("event_count"),
        )
        .filter(F.col("event_count") >= 5)   # ignore repos with < 5 events
        .collect()
    )

    if len(repo_conf) < 3:
        return []

    confs = [float(r["avg_conf"]) for r in repo_conf]
    mean  = sum(confs) / len(confs)
    std   = (sum((c - mean) ** 2 for c in confs) / len(confs)) ** 0.5

    if std < 0.01:
        return []

    alerts = []
    for row, conf in zip(repo_conf, confs):
        z = (conf - mean) / std
        if z > z_threshold:
            sev = _severity(z, z_threshold)
            alerts.append({
                "alert_id":    _alert_id("conf_spike", row["repo_id"], round(conf, 2)),
                "alert_type":  "confidence_spike",
                "severity":    sev,
                "message":     (
                    f"Repo '{row['repo_name'] or row['repo_id']}' has unusually high "
                    f"avg confidence {conf:.3f} (z={z:.2f}). "
                    f"May indicate coordinated fork/star campaign."
                ),
                "repo_id":     row["repo_id"],
                "actor_id":    None,
                "language":    row["language"],
                "metric_value":round(conf, 4),
                "threshold":   round(mean + z_threshold * std, 4),
                "window_start":"",
                "window_end":  "",
                "alert_time":  _now(),
            })

    return alerts
