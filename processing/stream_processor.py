"""
stream_processor.py — Real-Time Stream Processor
Consumes raw transactions from Kafka, applies:
  1. Data validation & enrichment
  2. Fraud / anomaly detection (amount threshold + velocity check + geo-risk)
  3. Window-based aggregation (per-minute metrics)
  4. Persistence to PostgreSQL
  5. Fraud alerts published back to Kafka

Architecture note:
  This is a single-process Faust-style processor built with plain confluent-kafka
  for maximum portability without the JVM dependency of Kafka Streams.
  For very high throughput (>100k msg/s) swap the consume loop with
  PySpark Structured Streaming or Faust.
"""
import json
import logging
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from config import settings

# ── Logging ────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("processor")

# ─────────────────────────────────────────────────────────────────
# Fraud / Anomaly Detection Engine
# ─────────────────────────────────────────────────────────────────

HIGH_RISK_COUNTRIES = {"BR", "IN", "NG", "UA", "RO"}

# Per-user sliding window: deque of timestamps (kept for velocity check)
_user_tx_times: Dict[str, deque] = defaultdict(lambda: deque(maxlen=50))


def compute_fraud_score(tx: Dict[str, Any]) -> Tuple[float, List[str]]:
    """
    Rule-based fraud scoring returning (score 0-1, list of triggered reasons).

    Scoring rules (additive, capped at 1.0):
      • Amount > threshold        → +0.50
      • Amount > 3× threshold     → +0.20 (bonus)
      • User velocity breach      → +0.40
      • High-risk country         → +0.15
      • Large cross-border amount → +0.10
    """
    score = 0.0
    reasons: List[str] = []

    amount = float(tx.get("amount", 0))
    user_id = tx.get("user_id", "")
    country = tx.get("country", "")
    now_ts = time.time()

    # ── Rule 1: High amount ──────────────────────────────────────
    if amount >= settings.fraud.amount_threshold:
        score += 0.50
        reasons.append("high_amount")
        if amount >= settings.fraud.amount_threshold * 3:
            score += 0.20
            reasons.append("very_high_amount")

    # ── Rule 2: Transaction velocity ─────────────────────────────
    window = settings.fraud.velocity_window_sec
    times = _user_tx_times[user_id]
    times.append(now_ts)
    # Count how many of the recent timestamps fall within the window
    recent = sum(1 for t in times if now_ts - t <= window)
    if recent > settings.fraud.velocity_max_tx:
        score += 0.40
        reasons.append(f"velocity_breach_{recent}_in_{window}s")

    # ── Rule 3: Geographic risk ──────────────────────────────────
    if country in HIGH_RISK_COUNTRIES:
        score += 0.15
        reasons.append(f"high_risk_country_{country}")

    # ── Rule 4: Large cross-border ───────────────────────────────
    if country != "US" and amount > 1_000:
        score += 0.10
        reasons.append("large_cross_border")

    return min(round(score, 4), 1.0), reasons


def enrich_transaction(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Validate, clean, and enrich a raw transaction dict.
    Returns None if the record is malformed and should be discarded.
    """
    required = {"transaction_id", "user_id", "merchant_id",
                "merchant_category", "amount", "timestamp"}
    for key in ['transaction_id', 'merchant_id', 'merchant_category']:
        if len(str(raw.get(key, ""))) > 64:
            logger.warning(f"⚠️ Field {key} is too long: {raw[key]}")
    if not required.issubset(raw.keys()):
        logger.warning("⚠️  Dropping malformed record: %s", raw)
        return None

    try:
        amount = float(raw["amount"])
        if amount <= 0:
            raise ValueError("non-positive amount")
    except (TypeError, ValueError) as exc:
        logger.warning("⚠️  Invalid amount '%s': %s", raw.get("amount"), exc)
        return None

    fraud_score, fraud_reasons = compute_fraud_score(raw)
    is_fraud = fraud_score >= 0.50

    return {
        **raw,
        "amount":        round(amount, 2),
        "status":        "completed",
        "is_fraud":      is_fraud,
        "fraud_score":   fraud_score,
        "fraud_reasons": fraud_reasons,
        "processed_at":  datetime.now(timezone.utc).isoformat(),
    }


# ─────────────────────────────────────────────────────────────────
# Window Aggregator — 1-minute tumbling window
# ─────────────────────────────────────────────────────────────────

class MinuteAggregator:
    """
    Accumulates transaction metrics in a per-minute bucket dictionary.
    On bucket roll-over the previous bucket is flushed to PostgreSQL.
    """

    def __init__(self):
        self._buckets: Dict[str, Dict] = {}
        self._category: Dict[str, Dict] = defaultdict(lambda: {
            "total_volume": 0, "tx_count": 0, "fraud_count": 0
        })
        self._country: Dict[str, Dict] = defaultdict(lambda: {
            "total_volume": 0, "tx_count": 0, "fraud_count": 0
        })

    def _bucket_key(self, ts_iso: str) -> str:
        """Truncate ISO timestamp to the minute → bucket key."""
        dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%dT%H:%M:00+00:00")

    def add(self, tx: Dict[str, Any]):
        key = self._bucket_key(tx["timestamp"])
        b = self._buckets.setdefault(key, {
            "bucket":       key,
            "total_volume": 0.0,
            "tx_count":     0,
            "fraud_count":  0,
            "amounts":      [],
            "users":        set(),
        })
        b["total_volume"] += tx["amount"]
        b["tx_count"]     += 1
        b["amounts"].append(tx["amount"])
        b["users"].add(tx["user_id"])
        if tx["is_fraud"]:
            b["fraud_count"] += 1

        cat = tx.get("merchant_category", "unknown")
        self._category[cat]["total_volume"] += tx["amount"]
        self._category[cat]["tx_count"]     += 1
        if tx["is_fraud"]:
            self._category[cat]["fraud_count"] += 1

        country = tx.get("country", "XX")
        self._country[country]["total_volume"] += tx["amount"]
        self._country[country]["tx_count"]     += 1
        if tx["is_fraud"]:
            self._country[country]["fraud_count"] += 1

    def flush_old_buckets(self, current_bucket_key: str, conn) -> int:
        """
        Write any buckets that are NOT the current minute to the DB.
        Returns the number of rows written.
        """
        to_flush = [k for k in self._buckets if k != current_bucket_key]
        if not to_flush:
            return 0

        rows = []
        for key in to_flush:
            b = self._buckets.pop(key)
            amounts = b["amounts"]
            rows.append((
                b["bucket"],
                round(b["total_volume"], 2),
                b["tx_count"],
                b["fraud_count"],
                round(sum(amounts) / len(amounts), 2) if amounts else 0,
                round(max(amounts), 2) if amounts else 0,
                len(b["users"]),
            ))

        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, """
                INSERT INTO metrics_minutely
                    (bucket, total_volume, tx_count, fraud_count,
                     avg_amount, max_amount, unique_users)
                VALUES %s
                ON CONFLICT (bucket) DO UPDATE SET
                    total_volume = EXCLUDED.total_volume,
                    tx_count     = EXCLUDED.tx_count,
                    fraud_count  = EXCLUDED.fraud_count,
                    avg_amount   = EXCLUDED.avg_amount,
                    max_amount   = EXCLUDED.max_amount,
                    unique_users = EXCLUDED.unique_users
            """, rows)
        conn.commit()
        return len(rows)


# ─────────────────────────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────────────────────────

def connect_db(retries: int = 10, delay: int = 5) -> psycopg2.extensions.connection:
    """Connect to PostgreSQL with retry / back-off."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(settings.database.url)
            conn.autocommit = False
            logger.info("✅ Connected to PostgreSQL")
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning("⚠️  DB not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Could not connect to PostgreSQL")


def upsert_transaction(conn, tx: Dict[str, Any]):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO transactions (
                transaction_id, user_id, merchant_id, merchant_category,
                amount, currency, country, payment_method, status,
                is_fraud, fraud_score, fraud_reasons, original_ts, processed_at
            ) VALUES (
                %(transaction_id)s, %(user_id)s, %(merchant_id)s, %(merchant_category)s,
                %(amount)s, %(currency)s, %(country)s, %(payment_method)s, %(status)s,
                %(is_fraud)s, %(fraud_score)s, %(fraud_reasons)s,
                %(timestamp)s, %(processed_at)s
            )
            ON CONFLICT (transaction_id) DO NOTHING
        """, {**tx, "fraud_reasons": tx.get("fraud_reasons", [])})


def insert_fraud_alert(conn, tx: Dict[str, Any]):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO fraud_alerts
                (transaction_id, user_id, alert_type, fraud_score, amount, details)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            tx["transaction_id"],
            tx["user_id"],
            ",".join(tx.get("fraud_reasons", ["unknown"])),
            tx["fraud_score"],
            tx["amount"],
            json.dumps({
                "country":         tx.get("country"),
                "merchant_category": tx.get("merchant_category"),
                "payment_method":  tx.get("payment_method"),
            }),
        ))


def upsert_category_stats(conn, aggregator: MinuteAggregator):
    with conn.cursor() as cur:
        for cat, stats in aggregator._category.items():
            cur.execute("""
                INSERT INTO category_stats (category, total_volume, tx_count, fraud_count)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (category) DO UPDATE SET
                    total_volume = category_stats.total_volume + EXCLUDED.total_volume,
                    tx_count     = category_stats.tx_count     + EXCLUDED.tx_count,
                    fraud_count  = category_stats.fraud_count  + EXCLUDED.fraud_count,
                    last_updated = NOW()
            """, (cat, stats["total_volume"], stats["tx_count"], stats["fraud_count"]))
        # Reset after flush
        aggregator._category.clear()

    with conn.cursor() as cur:
        for country, stats in aggregator._country.items():
            cur.execute("""
                INSERT INTO country_stats (country, total_volume, tx_count, fraud_count)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (country) DO UPDATE SET
                    total_volume = country_stats.total_volume + EXCLUDED.total_volume,
                    tx_count     = country_stats.tx_count     + EXCLUDED.tx_count,
                    fraud_count  = country_stats.fraud_count  + EXCLUDED.fraud_count,
                    last_updated = NOW()
            """, (country, stats["total_volume"], stats["tx_count"], stats["fraud_count"]))
        aggregator._country.clear()


# ─────────────────────────────────────────────────────────────────
# Main processor loop
# ─────────────────────────────────────────────────────────────────

def create_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers":        settings.kafka.bootstrap_servers,
        "group.id":                 settings.kafka.consumer_group,
        "auto.offset.reset":        "earliest",
        "enable.auto.commit":       False,   # manual commit for exactly-once semantics
        "max.poll.interval.ms":     300000,
        "session.timeout.ms":       30000,
        "heartbeat.interval.ms":    10000,
    })


def create_alert_producer() -> Producer:
    return Producer({
        "bootstrap.servers": settings.kafka.bootstrap_servers,
        "acks":              "all",
        "retries":           3,
    })


def run():
    logger.info("🚀 Stream Processor starting...")

    db_conn   = connect_db()
    consumer  = create_consumer()
    alert_pub = create_alert_producer()
    aggregator = MinuteAggregator()

    consumer.subscribe([settings.kafka.topic_transactions])
    logger.info("📡 Subscribed to topic: %s", settings.kafka.topic_transactions)

    flush_counter = 0
    FLUSH_EVERY   = 50    # commit offsets & upsert aggregates every N records
    stats = {"processed": 0, "fraud": 0, "errors": 0}

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                # No message — flush any stale window buckets
                current_key = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:00+00:00")
                flushed = aggregator.flush_old_buckets(current_key, db_conn)
                if flushed:
                    upsert_category_stats(db_conn, aggregator)
                    db_conn.commit()
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("❌ Kafka error: %s", msg.error())
                stats["errors"] += 1
                continue

            # ── Deserialise ─────────────────────────────────────
            try:
                raw = json.loads(msg.value().decode("utf-8"))
            except json.JSONDecodeError as exc:
                logger.warning("⚠️  Bad JSON: %s", exc)
                consumer.commit(asynchronous=False)
                stats["errors"] += 1
                continue

            # ── Enrich & score ──────────────────────────────────
            tx = enrich_transaction(raw)
            if tx is None:
                consumer.commit(asynchronous=False)
                continue

            # ── Persist ─────────────────────────────────────────
            try:
                upsert_transaction(db_conn, tx)
                aggregator.add(tx)

                if tx["is_fraud"]:
                    insert_fraud_alert(db_conn, tx)
                    # Publish alert to dedicated topic
                    alert_pub.produce(
                        topic=settings.kafka.topic_alerts,
                        key=tx["user_id"],
                        value=json.dumps({
                            "transaction_id": tx["transaction_id"],
                            "user_id":        tx["user_id"],
                            "amount":         tx["amount"],
                            "fraud_score":    tx["fraud_score"],
                            "reasons":        tx["fraud_reasons"],
                            "alerted_at":     tx["processed_at"],
                        }),
                    )
                    alert_pub.poll(0)
                    stats["fraud"] += 1

                stats["processed"] += 1
                flush_counter += 1

                if flush_counter >= FLUSH_EVERY:
                    db_conn.commit()
                    consumer.commit(asynchronous=False)

                    current_key = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:00+00:00")
                    flushed = aggregator.flush_old_buckets(current_key, db_conn)
                    if flushed:
                        upsert_category_stats(db_conn, aggregator)
                        db_conn.commit()

                    flush_counter = 0
                    logger.info(
                        "📊 Stats → processed=%d fraud=%d errors=%d",
                        stats["processed"], stats["fraud"], stats["errors"],
                    )

            except psycopg2.Error as exc:
                logger.error("❌ DB error: %s", exc)
                db_conn.rollback()
                stats["errors"] += 1

    except KeyboardInterrupt:
        logger.info("🛑 Processor shutting down...")
    finally:
        try:
            db_conn.commit()
            consumer.commit(asynchronous=False)
        except Exception:
            pass
        consumer.close()
        alert_pub.flush(timeout=5)
        db_conn.close()
        logger.info("✅ Processor stopped. Final stats: %s", stats)


if __name__ == "__main__":
    run()
