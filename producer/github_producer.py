"""
DevMatch Kafka Producer
========================
Replays data/github_events.csv (real GH Archive events) into Kafka,
simulating a live GitHub firehose.

Streaming design:
  • Events are replayed in chronological order (sorted by created_at).
  • Rate is configurable (default 200 events/sec ≈ real GitHub peak traffic).
  • 4% of messages are intentionally corrupted  → tests DLQ handling.
  • 3% of messages are backdated 15-60 min      → tests watermark / late-data handling.
  • Every 500th event triggers a viral "burst"  → tests trending alert thresholds.
  • Partitioning key = str(actor_id) so events for the same user land on the
    same partition and preserve per-user ordering.

Run:
    python -m producer.github_producer
    python -m producer.github_producer --rate 500 --malformed 0.02
"""

import argparse
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
from confluent_kafka import Producer, KafkaException

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from configs import kafka_config as cfg

# ─── Globals ──────────────────────────────────────────────────────────────────

_shutdown = False   # set to True on SIGINT/SIGTERM for graceful stop

def _handle_signal(sig, frame):
    global _shutdown
    print(f"\n[Producer] Signal {sig} received – draining and shutting down …")
    _shutdown = True

signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ─── Corruption helpers ───────────────────────────────────────────────────────

def _corrupt_record(event: dict, rng: random.Random) -> dict:
    """
    Introduce one of four realistic data quality issues.
    Marks is_malformed=True so the streaming consumer can route to DLQ.
    """
    corruption = rng.choice(["drop_actor", "bad_repo_type", "null_confidence", "empty_event_type"])
    corrupted  = event.copy()
    corrupted["is_malformed"] = True

    if corruption == "drop_actor":
        corrupted.pop("actor_id", None)              # missing required field

    elif corruption == "bad_repo_type":
        corrupted["repo_id"] = "NOT_A_NUMBER"        # wrong type

    elif corruption == "null_confidence":
        corrupted["confidence"] = None               # null numeric

    elif corruption == "empty_event_type":
        corrupted["event_type"] = ""                 # empty string

    return corrupted


def _make_late(event: dict, rng: random.Random) -> dict:
    """Backdate the event timestamp by 15–60 minutes to simulate late arrival."""
    late  = event.copy()
    delay = timedelta(minutes=rng.randint(15, 60))
    try:
        original = datetime.fromisoformat(event["created_at"].replace("Z", "+00:00"))
        late["created_at"] = (original - delay).isoformat()
    except (ValueError, KeyError):
        pass
    late["is_late"] = True
    return late


def _burst_records(df: pd.DataFrame, repo_id: int, n: int = 50) -> list[dict]:
    """
    Simulate a viral burst: n synthetic star events for a single repo
    sent at full speed to trigger the trending alert.
    """
    now = datetime.utcnow().isoformat()
    bursts = []
    for i in range(n):
        bursts.append({
            "event_id":       f"burst_{repo_id}_{i}_{int(time.time())}",
            "actor_id":       random.randint(1, 55_000),
            "actor_login":    f"burst_user_{i}",
            "repo_id":        repo_id,
            "repo_name":      f"viral/repo-{repo_id}",
            "event_type":     "StarEvent",
            "language":       "Python",
            "topic":          "ml",
            "confidence":     0.80,
            "created_at":     now,
            "ingestion_time": now,
            "is_malformed":   False,
            "is_late":        False,
        })
    return bursts


# ─── Delivery callback ────────────────────────────────────────────────────────

class _Stats:
    sent     = 0
    errors   = 0
    malformed= 0
    late     = 0
    start_ts = time.time()

    def delivery_cb(self, err, msg):
        if err:
            self.errors += 1
        else:
            self.sent += 1

    def print_summary(self, interval: int = 1_000):
        if self.sent % interval == 0 and self.sent > 0:
            elapsed = time.time() - self.start_ts
            rate    = self.sent / elapsed if elapsed > 0 else 0
            print(
                f"[Producer] sent={self.sent:>8,} | errors={self.errors:>4} | "
                f"malformed={self.malformed:>5} | late={self.late:>5} | "
                f"rate={rate:>6.0f} evt/s"
            )


# ─── Main producer ────────────────────────────────────────────────────────────

def run_producer(
    csv_path:       str,
    rate:           float = 200.0,
    malformed_rate: float = 0.04,
    late_rate:      float = 0.03,
    burst_every:    int   = 500,
) -> None:
    """
    Stream github_events.csv into Kafka topic devmatch-events.

    Args:
        csv_path:       Path to the CSV produced by download_gharchive.py.
        rate:           Target events per second.
        malformed_rate: Fraction of events to intentionally corrupt [0, 1].
        late_rate:      Fraction of events to backdate [0, 1].
        burst_every:    Trigger a viral burst after every N clean events.
    """
    if not os.path.exists(csv_path):
        print(f"[Producer] ERROR: Dataset not found at {csv_path}")
        print("           Run:  python -m producer.download_gharchive")
        sys.exit(1)

    print(f"[Producer] Loading dataset from {csv_path} …")
    df = pd.read_csv(csv_path)
    df.sort_values("created_at", inplace=True)
    df.reset_index(drop=True, inplace=True)
    print(f"[Producer] Loaded {len(df):,} events. Starting stream at {rate} evt/s\n")

    producer = Producer(cfg.KAFKA_PRODUCER_CONFIG)
    stats    = _Stats()
    rng      = random.Random(42)
    delay    = 1.0 / rate

    for idx, row in df.iterrows():
        if _shutdown:
            break

        event = row.to_dict()
        event["ingestion_time"] = datetime.utcnow().isoformat()

        # ── Apply noise ───────────────────────────────────────────────────────
        if rng.random() < malformed_rate:
            event = _corrupt_record(event, rng)
            stats.malformed += 1

        elif rng.random() < late_rate:
            event = _make_late(event, rng)
            stats.late += 1

        # ── Send main event ───────────────────────────────────────────────────
        _send(producer, cfg.TOPIC_EVENTS, event, stats)

        # ── Trigger viral burst every N events ───────────────────────────────
        if stats.sent > 0 and stats.sent % burst_every == 0:
            viral_repo = rng.choice(df["repo_id"].unique())
            print(f"\n[Producer] *** VIRAL BURST triggered for repo_id={viral_repo} ***")
            for burst_evt in _burst_records(df, viral_repo, n=80):
                _send(producer, cfg.TOPIC_EVENTS, burst_evt, stats)

        stats.print_summary(interval=1_000)
        time.sleep(delay)

    producer.flush(timeout=30)
    elapsed = time.time() - stats.start_ts
    print(f"\n[Producer] Finished. sent={stats.sent:,} | errors={stats.errors} "
          f"| elapsed={elapsed:.1f}s | avg={stats.sent/elapsed:.0f} evt/s")


def _send(producer: Producer, topic: str, event: dict, stats: _Stats) -> None:
    key = str(event.get("actor_id", "unknown"))
    try:
        producer.produce(
            topic    = topic,
            key      = key.encode(),
            value    = json.dumps(event, default=str).encode(),
            callback = stats.delivery_cb,
        )
        producer.poll(0)   # non-blocking poll to trigger callbacks
    except KafkaException as exc:
        stats.errors += 1
        print(f"[Producer] KafkaException: {exc}")
    except BufferError:
        # Local queue full → flush and retry
        producer.flush(1)
        producer.produce(
            topic = topic, key = key.encode(),
            value = json.dumps(event, default=str).encode(),
            callback = stats.delivery_cb,
        )


# ─── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DevMatch Kafka Producer")
    parser.add_argument("--rate",      type=float, default=200.0,
                        help="Events per second (default: 200)")
    parser.add_argument("--malformed", type=float, default=0.04,
                        help="Fraction of malformed events (default: 0.04)")
    parser.add_argument("--late",      type=float, default=0.03,
                        help="Fraction of late events (default: 0.03)")
    parser.add_argument("--burst",     type=int,   default=500,
                        help="Trigger viral burst every N events (default: 500)")
    args = parser.parse_args()

    base     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    csv_path = os.path.join(base, "data", "github_events.csv")

    run_producer(
        csv_path       = csv_path,
        rate           = args.rate,
        malformed_rate = args.malformed,
        late_rate      = args.late,
        burst_every    = args.burst,
    )
