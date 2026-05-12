# DevMatch — Real-Time GitHub Developer Tool Recommender

> **Apache Spark + Kafka + Spark MLlib ALS**  
> Big Data Analytics – University Mini Project 3

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         DevMatch Pipeline                                 │
│                                                                          │
│  GitHub Archive ──► download_gharchive.py ──► data/github_events.csv    │
│                                                        │                  │
│                               ┌────────────────────────┤                 │
│                               │  Batch Training        │                 │
│                               │  ml/train_als.py       │                 │
│                               │  → models/als_model/   │                 │
│                               └────────────┬───────────┘                 │
│                                            │                             │
│  github_producer.py                        │  ALS model loaded           │
│  (replay CSV at 200 evt/s)                 │  in foreachBatch            │
│        │                                   │                             │
│        ▼                                   ▼                             │
│  Kafka Topic: devmatch-events (6 partitions)                             │
│        │                                                                 │
│        ▼                                                                 │
│  Spark Structured Streaming  (streaming/consumer.py)                     │
│  ┌─────────────────────────────────────────────────────────────┐         │
│  │  JSON parse → schema validate → watermark(10min)            │         │
│  │       │                  │                                  │         │
│  │  valid events       malformed → DLQ (console)               │         │
│  │       │                                                      │         │
│  │  sliding window analytics  (analytics.py)                   │         │
│  │  │ trending_score │ engagement_score │ popularity_velocity  │         │
│  │  │ anomaly z-score │ language entropy                       │         │
│  │       │                                                      │         │
│  │  alert detection  (alerts.py)                               │         │
│  │  │ viral_repo │ bot_activity │ language_surge               │         │
│  │       │                                                      │         │
│  │  foreachBatch → ALS recommendForUserSubset (broadcast join) │         │
│  │       │                                                      │         │
│  │  SQLite sink  (data/devmatch.db)                            │         │
│  └──────────────────────────────┬──────────────────────────────┘         │
│                                 │                                         │
│                                 ▼                                         │
│            Streamlit Dashboard  (dashboard/app.py)                       │
│            ┌─────────────────────────────────────────────┐               │
│            │  Stream Health  │  Recommendations           │               │
│            │  Trending Repos │  Language Trends           │               │
│            │  Live Alerts    │  Latency Timeline          │               │
│            └─────────────────────────────────────────────┘               │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## Folder Structure

```
devmatch/
├── producer/
│   ├── download_gharchive.py   # downloads real GitHub Archive data
│   └── github_producer.py      # Kafka producer with noise injection
├── ml/
│   ├── train_als.py            # PySpark ALS batch training
│   ├── evaluate.py             # Precision@K, Recall@K, NDCG@K, Coverage
│   └── recommend.py            # recommendation engine + cold-start fallback
├── streaming/
│   ├── schema.py               # Spark SQL schemas (single source of truth)
│   ├── consumer.py             # main Structured Streaming pipeline
│   ├── analytics.py            # trending, engagement, velocity, anomaly
│   └── alerts.py               # viral repo, bot, language surge alerts
├── dashboard/
│   └── app.py                  # Streamlit real-time dashboard
├── configs/
│   ├── kafka_config.py         # Kafka topics, producer/consumer settings
│   └── spark_config.py         # SparkSession builder + ALS hyperparameters
├── docker/
│   └── docker-compose.yml      # Zookeeper + Kafka + Spark + Dashboard
├── data/                       # github_events.csv + devmatch.db (generated)
├── models/                     # saved ALS model (generated)
├── checkpoints/                # Spark Structured Streaming checkpoints
├── notebooks/                  # EDA notebook
├── reports/                    # project report
└── requirements.txt
```

---

## Quick Start

### Prerequisites
- Python 3.11+
- Java 11 or 17 (required by PySpark)
- Docker Desktop (optional, for Kafka)

### Step 1 — Install dependencies
```bash
cd devmatch
pip install -r requirements.txt
```

### Step 2 — Start Kafka (Docker)
```bash
cd docker
docker compose up -d zookeeper kafka kafka-setup
```

### Step 3 — Download real GitHub data
```bash
# Downloads 7 days × 8 hours = ~700K real events from gharchive.org
python -m producer.download_gharchive --days 7 --hours 8 --limit 700000
```

### Step 4 — Train the ALS model
```bash
python -m ml.train_als
# With hyperparameter tuning (takes ~3× longer):
python -m ml.train_als --tune
```

### Step 5 — Evaluate the model
```bash
python -m ml.evaluate --k 10
```

### Step 6 — Start the Kafka producer
```bash
# Stream at 200 events/second with 4% malformed + 3% late events
python -m producer.github_producer --rate 200
```

### Step 7 — Start the streaming consumer
```bash
python -m streaming.consumer
```

### Step 8 — Open the dashboard
```bash
streamlit run dashboard/app.py
# → http://localhost:8501
```

---

## Key Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Feedback type | Implicit (ALS.implicitPrefs=True) | GitHub events (star/fork/watch) are behaviours, not ratings |
| Confidence aggregation | Sum per (user, repo) pair | Multiple event types for same repo = higher engagement |
| Kafka partitions | 6 for main topic | Matches typical Spark executor core count for max parallelism |
| Watermark | 10 minutes | Tolerates late events from timezone differences + network delays |
| Cold-start strategy | Popularity fallback | New users get global Top-K instead of empty results |
| Broadcast join | Item factor matrix | Small enough to fit in executor memory; avoids expensive shuffle |
| Checkpoint | Local FS (dev), HDFS (prod) | Enables exactly-once semantics + restart recovery |
| Latency measurement | ingestion_time → processing_time delta | End-to-end wall-clock latency, not just Spark internal |
| Alert system | Micro-batch z-scores + thresholds | Adaptive to batch composition; no global state needed |
| Dashboard persistence | SQLite | Zero-dependency local store; swap to PostgreSQL for production |

---

## ALS Hyperparameters

| Parameter | Value | Why |
|---|---|---|
| `rank` | 50 | Enough latent dimensions to capture language/topic affinities |
| `maxIter` | 15 | Convergence typically reached by iteration 12-15 on this dataset |
| `regParam` | 0.01 | L2 regularisation prevents power-user overfitting |
| `alpha` | 40.0 | High alpha gives more weight to observed interactions vs unobserved |
| `nonnegative` | True | Non-negative factors are more interpretable |

---

## Performance Optimisations

- **Kryo serialisation** over Java default → 10-30% faster shuffle
- **AQE (Adaptive Query Execution)** → auto-coalesces small shuffle partitions
- **`maxOffsetsPerTrigger=10,000`** → caps micro-batch size for stable latency
- **Model cached in-process** → avoids repeated HDFS reads per batch
- **`lz4` Kafka compression** → ~40% smaller messages, lower broker I/O
- **G1GC on driver + executor** → fewer GC pauses on heap > 4 GB

---

## Dataset

Real data from **GitHub Archive** (https://gharchive.org):
- Public GitHub events: WatchEvent, StarEvent, ForkEvent, PushEvent, CreateEvent
- 7 days × 8 hours of hourly snapshots ≈ **700,000+ events**
- Dense-remapped actor_id and repo_id for ALS matrix efficiency
- Language inferred from repo name (heuristic) — enrichable via GitHub API
