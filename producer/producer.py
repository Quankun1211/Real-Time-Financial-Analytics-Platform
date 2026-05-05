"""
producer.py — Realistic Financial Transaction Producer
Simulates a payment-processing system sending transactions to Kafka.

Key design choices:
  • Weighted merchant categories reflect real-world spending distributions
  • Amount distributions per category are log-normal (matches empirical card data)
  • ~2 % of transactions are intentionally seeded as high-risk to exercise fraud detection
  • Retry / back-off logic handles transient Kafka broker unavailability
"""
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config import settings

# ── Logging setup ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("producer")

# ── Realistic reference data ───────────────────────────────────
MERCHANT_CATEGORIES = {
    "groceries":        {"weight": 25, "mean": 75,   "std": 40},
    "restaurants":      {"weight": 20, "mean": 45,   "std": 25},
    "entertainment":    {"weight": 10, "mean": 60,   "std": 35},
    "travel":           {"weight": 8,  "mean": 350,  "std": 200},
    "electronics":      {"weight": 7,  "mean": 400,  "std": 250},
    "healthcare":       {"weight": 8,  "mean": 200,  "std": 150},
    "clothing":         {"weight": 10, "mean": 90,   "std": 60},
    "fuel":             {"weight": 7,  "mean": 55,   "std": 20},
    "online_shopping":  {"weight": 5,  "mean": 120,  "std": 80},
}

COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "SG", "JP", "BR", "IN"]
COUNTRY_WEIGHTS = [35, 12, 8, 7, 8, 5, 4, 5, 8, 8]

PAYMENT_METHODS = ["credit_card", "debit_card", "digital_wallet", "bank_transfer"]
PAYMENT_WEIGHTS = [40, 30, 20, 10]

CURRENCIES = {"US": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR",
              "CA": "CAD", "AU": "AUD", "SG": "SGD", "JP": "JPY",
              "BR": "BRL", "IN": "INR"}

# Pool of simulated users and merchants
USER_IDS = [f"user_{i:04d}" for i in range(1, 201)]
MERCHANT_IDS = [f"merchant_{i:03d}" for i in range(1, 51)]


def pick_weighted(options: list, weights: list) -> Any:
    """Random choice with explicit weight list."""
    return random.choices(options, weights=weights, k=1)[0]


def generate_transaction(fraud_injection: bool = False) -> Dict[str, Any]:
    """
    Build one realistic transaction record.

    Args:
        fraud_injection: If True, force high-amount / unusual attributes
                         to exercise the anomaly detector.
    """
    category_name = pick_weighted(
        list(MERCHANT_CATEGORIES.keys()),
        [v["weight"] for v in MERCHANT_CATEGORIES.values()],
    )
    cat = MERCHANT_CATEGORIES[category_name]

    # Log-normal keeps amounts positive and right-skewed like real card data
    amount = round(random.lognormvariate(
        mu=abs(cat["mean"]) ** 0.5,
        sigma=0.6,
    ), 2)

    country = pick_weighted(COUNTRIES, COUNTRY_WEIGHTS)

    if fraud_injection:
        # Amplify amount and pick a suspicious country pair
        amount = round(random.uniform(5_500, 15_000), 2)
        country = random.choice(["BR", "IN", "SG"])

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id":         random.choice(USER_IDS),
        "merchant_id":     random.choice(MERCHANT_IDS),
        "merchant_category": category_name,
        "amount":          amount,
        "currency":        CURRENCIES.get(country, "USD"),
        "country":         country,
        "payment_method":  pick_weighted(PAYMENT_METHODS, PAYMENT_WEIGHTS),
        "status":          "pending",
        "timestamp":       datetime.now(timezone.utc).isoformat(),
    }


def delivery_report(err, msg):
    """Kafka delivery callback — logs success or failure per message."""
    if err:
        logger.error("❌ Delivery failed | topic=%s partition=%s error=%s",
                     msg.topic(), msg.partition(), err)
    else:
        logger.debug("✅ Delivered | topic=%s partition=%d offset=%d",
                     msg.topic(), msg.partition(), msg.offset())


def create_producer() -> Producer:
    """Construct a Confluent Kafka Producer with sane production defaults."""
    return Producer({
        "bootstrap.servers": settings.kafka.bootstrap_servers,
        # Reliability settings
        "acks":                        "all",   # wait for all ISR replicas
        "retries":                     5,
        "retry.backoff.ms":            500,
        "enable.idempotence":          True,    # exactly-once delivery semantics
        # Throughput tuning
        "linger.ms":                   10,      # micro-batch up to 10 ms
        "batch.size":                  16384,
        "compression.type":            "snappy",
        # Observability
        "statistics.interval.ms":      60000,
    })


def run():
    """Main producer loop — emits transactions to Kafka indefinitely."""
    logger.info("🚀 Producer starting | broker=%s topic=%s interval=%dms",
                settings.kafka.bootstrap_servers,
                settings.kafka.topic_transactions,
                settings.producer.interval_ms)

    # Wait for the broker to be available (can take ~30 s in Docker)
    producer = None
    for attempt in range(1, 16):
        try:
            producer = create_producer()
            # Probe the connection
            producer.list_topics(timeout=5)
            logger.info("✅ Connected to Kafka broker")
            break
        except Exception as exc:
            wait = min(attempt * 2, 30)
            logger.warning("⚠️  Kafka not ready (attempt %d): %s — retrying in %ds",
                           attempt, exc, wait)
            time.sleep(wait)
    else:
        logger.critical("💀 Could not connect to Kafka after 15 attempts. Exiting.")
        raise SystemExit(1)

    interval_s = settings.producer.interval_ms / 1000.0
    tx_count = 0

    try:
        while True:
            # ~2 % injection rate for fraud seeding
            inject_fraud = random.random() < 0.02
            tx = generate_transaction(fraud_injection=inject_fraud)

            producer.produce(
                topic=settings.kafka.topic_transactions,
                key=tx["user_id"],          # partition by user for ordering
                value=json.dumps(tx),
                callback=delivery_report,
            )

            # Flush every 100 messages to prevent buffer build-up
            tx_count += 1
            if tx_count % 100 == 0:
                producer.flush(timeout=5)
                logger.info("📊 Produced %d transactions so far", tx_count)

            # Non-blocking poll keeps delivery callbacks firing
            producer.poll(0)
            time.sleep(interval_s)

    except KeyboardInterrupt:
        logger.info("🛑 Shutting down producer gracefully...")
    finally:
        producer.flush(timeout=10)
        logger.info("✅ Producer stopped. Total sent: %d", tx_count)


if __name__ == "__main__":
    run()
