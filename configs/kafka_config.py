"""
Kafka configuration for DevMatch.

Design decisions:
  • All topic names, bootstrap servers, and tuning knobs live here so that
    producer, consumer, and streaming code share one source of truth.
  • PRODUCER_CONFIG uses lz4 compression (good CPU/ratio tradeoff for JSON).
  • CONSUMER_CONFIG uses 'earliest' offset so a fresh Spark job replays all
    events that arrived while it was down.
"""

# ─── Connection ───────────────────────────────────────────────────────────────

BOOTSTRAP_SERVERS = "localhost:9092"          # override with kafka:29092 inside Docker

# ─── Topic names ──────────────────────────────────────────────────────────────

TOPIC_EVENTS          = "devmatch-events"           # raw GitHub events (6 partitions)
TOPIC_RECOMMENDATIONS = "devmatch-recommendations"  # ALS output (3 partitions)
TOPIC_ALERTS          = "devmatch-alerts"           # threshold-based alerts
TOPIC_DLQ             = "devmatch-dlq"              # dead-letter queue for bad records

# ─── Topic partition counts (mirrors docker-compose kafka-setup) ──────────────

TOPIC_PARTITIONS = {
    TOPIC_EVENTS:          6,   # matches Spark executor core count → max parallelism
    TOPIC_RECOMMENDATIONS: 3,
    TOPIC_ALERTS:          1,
    TOPIC_DLQ:             2,
}

# ─── Producer config (confluent-kafka style) ──────────────────────────────────

KAFKA_PRODUCER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "compression.type":  "lz4",          # fast compression, ~40% size reduction
    "linger.ms":         5,              # batch for 5 ms before sending
    "batch.size":        65536,          # 64 KB batch → better throughput
    "acks":              "1",            # leader ack only (speed > durability in dev)
    "retries":           3,
    "retry.backoff.ms":  500,
    "client.id":         "devmatch-producer",
}

# ─── Consumer config ──────────────────────────────────────────────────────────

KAFKA_CONSUMER_CONFIG = {
    "bootstrap.servers":  BOOTSTRAP_SERVERS,
    "group.id":           "devmatch-streaming-group",
    "auto.offset.reset":  "earliest",
    "enable.auto.commit": False,         # Spark manages offsets explicitly
    "fetch.min.bytes":    1024,
    "fetch.max.wait.ms":  500,
}

# ─── Spark Structured Streaming Kafka options ─────────────────────────────────
# Used in spark.readStream.format("kafka").options(**SPARK_KAFKA_OPTIONS)

SPARK_KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": BOOTSTRAP_SERVERS,
    "subscribe":               TOPIC_EVENTS,
    "startingOffsets":         "earliest",
    "maxOffsetsPerTrigger":    10_000,   # cap records per micro-batch → stable latency
    "failOnDataLoss":          "false",  # tolerate topic compaction / retention gaps
}

# ─── Producer simulation settings ─────────────────────────────────────────────

DEFAULT_EVENTS_PER_SECOND = 200    # ~720K events/hour
MALFORMED_RATE            = 0.04   # 4% corrupt records
LATE_EVENT_RATE           = 0.03   # 3% late events (backdated 15-60 min)
BURST_MULTIPLIER          = 5      # viral burst = 5× normal rate
BURST_DURATION_SECONDS    = 30     # burst lasts 30 seconds
