"""
GitHub Archive Downloader & Preprocessor
==========================================
Downloads real public GitHub event data from https://gharchive.org and
converts it into data/github_events.csv used for both batch ALS training
and Kafka streaming simulation.

GH Archive publishes one .json.gz file per hour:
    https://data.gharchive.org/YYYY-MM-DD-H.json.gz   (H = 0..23, no zero-pad)

Each JSON line is one GitHub public event. We keep:
    WatchEvent  → user subscribed to a repo (medium implicit signal)
    StarEvent   → user starred a repo       (strong implicit signal)
    ForkEvent   → user forked a repo        (very strong implicit signal)
    PushEvent   → user pushed code          (ownership/contribution signal)
    CreateEvent → user created a repo/branch

ALS implicit confidence assigned per event type:
    ForkEvent   1.0   (deepest engagement)
    StarEvent   0.80
    PushEvent   0.60
    WatchEvent  0.35
    CreateEvent 0.45

Usage (downloads 7 days, keeps ≤ 700 K events):
    python -m producer.download_gharchive

Flags:
    --days   N      how many past days to download  (default 7)
    --hours  N      hours per day to sample         (default 8, evenly spaced)
    --limit  N      max rows to keep                (default 700_000)
    --out    PATH   output CSV path
"""

import argparse
import gzip
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from io import BytesIO

import pandas as pd

# ─── Event type → ALS implicit confidence ─────────────────────────────────────
EVENT_CONFIDENCE = {
    "WatchEvent":  0.35,
    "StarEvent":   0.80,
    "ForkEvent":   1.00,
    "PushEvent":   0.60,
    "CreateEvent": 0.45,
}
KEEP_EVENTS = set(EVENT_CONFIDENCE.keys())

BASE_URL = "https://data.gharchive.org/{date}-{hour}.json.gz"


# ─── Download helpers ─────────────────────────────────────────────────────────

def _download_hour(date_str: str, hour: int, retries: int = 3) -> list[dict]:
    """
    Download and parse one hourly GH Archive file.
    Returns a list of raw dicts (one per kept event).
    """
    url = BASE_URL.format(date=date_str, hour=hour)
    for attempt in range(1, retries + 1):
        try:
            print(f"  ↓  {url}", end="", flush=True)
            req = urllib.request.Request(url, headers={"User-Agent": "devmatch-downloader/1.0"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
            print(f"  ({len(raw) / 1_048_576:.1f} MB)", flush=True)
            return _parse_gz(raw)
        except Exception as exc:
            print(f"  ✗  attempt {attempt}/{retries}: {exc}", flush=True)
            if attempt < retries:
                time.sleep(3 * attempt)
    return []


def _parse_gz(raw_bytes: bytes) -> list[dict]:
    """Decompress and parse a .json.gz archive, keeping relevant events."""
    records = []
    with gzip.open(BytesIO(raw_bytes), "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                evt = json.loads(line)
            except json.JSONDecodeError:
                continue

            ev_type = evt.get("type", "")
            if ev_type not in KEEP_EVENTS:
                continue

            actor = evt.get("actor") or {}
            repo  = evt.get("repo")  or {}

            actor_id    = actor.get("id")
            actor_login = actor.get("login", "")
            repo_id     = repo.get("id")
            repo_name   = repo.get("name", "")

            # skip bots and events with missing IDs
            if not actor_id or not repo_id:
                continue
            if actor_login.endswith("[bot]") or "bot" in actor_login.lower():
                continue

            # extract language from PushEvent payload when available
            payload  = evt.get("payload") or {}
            language = ""
            if ev_type == "PushEvent":
                commits = payload.get("commits") or []
                # PushEvent doesn't carry language; leave blank (filled in preprocessing)
            elif ev_type == "CreateEvent":
                language = ""  # CreateEvent also lacks language in the event body

            records.append({
                "event_id":    evt.get("id", ""),
                "actor_id":    int(actor_id),
                "actor_login": actor_login,
                "repo_id":     int(repo_id),
                "repo_name":   repo_name,
                "event_type":  ev_type,
                "language":    language,          # enriched later via repo_name heuristic
                "confidence":  EVENT_CONFIDENCE[ev_type],
                "created_at":  evt.get("created_at", ""),
                "ingestion_time": "",
                "is_malformed": False,
                "is_late":      False,
            })
    return records


# ─── Language heuristic ───────────────────────────────────────────────────────
# GH Archive events don't embed the repo language. We infer it from the repo name
# or assign "Unknown". For a richer dataset use the GitHub REST API
# GET /repos/{owner}/{repo} (60 req/min unauthenticated, 5000/hr with token).

LANG_KEYWORDS = {
    "python":     "Python",
    "py-":        "Python",
    "-py":        "Python",
    "js-":        "JavaScript",
    "-js":        "JavaScript",
    "node":       "JavaScript",
    "typescript": "TypeScript",
    "ts-":        "TypeScript",
    "golang":     "Go",
    "-go":        "Go",
    "rust":       "Rust",
    "java-":      "Java",
    "-java":      "Java",
    "scala":      "Scala",
    "kotlin":     "Kotlin",
    "cpp":        "C++",
    "ruby":       "Ruby",
    ".rb":        "Ruby",
}

def _infer_language(repo_name: str) -> str:
    lower = repo_name.lower()
    for kw, lang in LANG_KEYWORDS.items():
        if kw in lower:
            return lang
    return "Unknown"


# ─── Main pipeline ────────────────────────────────────────────────────────────

def download_and_prepare(
    days:  int = 7,
    hours: int = 8,
    limit: int = 700_000,
    out:   str | None = None,
) -> pd.DataFrame:
    """
    Download `hours` evenly-spaced hours for each of the last `days` days,
    assemble into a DataFrame, deduplicate, and save to CSV.
    """
    if out is None:
        base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        out  = os.path.join(base, "data", "github_events.csv")

    # evenly-spaced hours across the day (e.g., 8 hours → 0,3,6,9,12,15,18,21)
    hour_step  = max(1, 24 // hours)
    hour_list  = list(range(0, 24, hour_step))[:hours]

    now        = datetime.now(timezone.utc)
    all_records: list[dict] = []

    print(f"\n[GHArchive] Downloading {days} days × {len(hour_list)} hours/day")
    print(f"[GHArchive] Hours sampled per day: {hour_list}\n")

    for day_offset in range(1, days + 1):           # start from yesterday
        target_date = (now - timedelta(days=day_offset)).strftime("%Y-%m-%d")
        print(f"\n── {target_date} ─────────────────────────────────────────")
        for hr in hour_list:
            records = _download_hour(target_date, hr)
            all_records.extend(records)
            print(f"     running total: {len(all_records):,}")
            if len(all_records) >= limit * 1.5:
                break
        if len(all_records) >= limit * 1.5:
            print("[GHArchive] Limit reached early, stopping download.")
            break

    if not all_records:
        print("[GHArchive] ERROR: No records downloaded. Check network / dates.")
        sys.exit(1)

    print(f"\n[GHArchive] Raw records downloaded: {len(all_records):,}")

    df = pd.DataFrame(all_records)

    # ── Deduplicate on event_id ───────────────────────────────────────────────
    before = len(df)
    df.drop_duplicates(subset=["event_id"], inplace=True)
    print(f"[GHArchive] After dedup: {len(df):,}  (removed {before - len(df):,})")

    # ── Infer missing languages ───────────────────────────────────────────────
    mask = df["language"] == ""
    df.loc[mask, "language"] = df.loc[mask, "repo_name"].apply(_infer_language)

    # ── Re-index actor / repo IDs to contiguous integers ─────────────────────
    # ALS requires integer IDs starting from 0 (or any int). GitHub IDs are
    # already integers, but they are sparse (gaps in the billions).
    # We remap to dense IDs so Spark's ALS matrix stays manageable.
    actor_map = {v: i for i, v in enumerate(df["actor_id"].unique())}
    repo_map  = {v: i for i, v in enumerate(df["repo_id"].unique())}
    df["actor_id_raw"] = df["actor_id"]
    df["repo_id_raw"]  = df["repo_id"]
    df["actor_id"]     = df["actor_id"].map(actor_map)
    df["repo_id"]      = df["repo_id"].map(repo_map)

    # ── Trim to limit ─────────────────────────────────────────────────────────
    df.sort_values("created_at", inplace=True)
    df = df.tail(limit).reset_index(drop=True)   # keep most recent `limit` events

    # ── Save ID mappings for reverse-lookup in dashboard ─────────────────────
    base = os.path.dirname(out)
    pd.DataFrame(list(actor_map.items()), columns=["actor_id_raw", "actor_id"])\
      .to_csv(os.path.join(base, "actor_id_map.csv"), index=False)
    pd.DataFrame(list(repo_map.items()), columns=["repo_id_raw", "repo_id"])\
      .to_csv(os.path.join(base, "repo_id_map.csv"), index=False)

    # ── Print final summary ───────────────────────────────────────────────────
    print("\n[GHArchive] ── Final Dataset Summary ────────────────────────────")
    print(f"  Total events     : {len(df):,}")
    print(f"  Unique users     : {df['actor_id'].nunique():,}")
    print(f"  Unique repos     : {df['repo_id'].nunique():,}")
    print(f"  Date range       : {df['created_at'].min()}  →  {df['created_at'].max()}")
    print(f"  Event type dist  :\n{df['event_type'].value_counts().to_string(header=False)}")
    print(f"  Language dist    :\n{df['language'].value_counts().head(12).to_string(header=False)}")
    print(f"  Saved to         : {out}")
    print("[GHArchive] ──────────────────────────────────────────────────────\n")

    os.makedirs(base, exist_ok=True)
    df.to_csv(out, index=False)
    return df


# ─── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download GitHub Archive data")
    parser.add_argument("--days",  type=int, default=7,
                        help="Number of past days to download (default: 7)")
    parser.add_argument("--hours", type=int, default=8,
                        help="Hours per day to sample (default: 8)")
    parser.add_argument("--limit", type=int, default=700_000,
                        help="Max number of events to keep (default: 700,000)")
    parser.add_argument("--out",   type=str, default=None,
                        help="Output CSV path (default: data/github_events.csv)")
    args = parser.parse_args()

    download_and_prepare(
        days=args.days,
        hours=args.hours,
        limit=args.limit,
        out=args.out,
    )
