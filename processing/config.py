"""
config.py — Central configuration loader
Reads values from environment variables (populated via .env / Docker env_file).
All services import this module so there is a single source of truth.
"""
import os
from dataclasses import dataclass, field


@dataclass
class KafkaConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic_transactions: str = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "transactions")
    topic_processed: str = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_transactions")
    topic_alerts: str = os.getenv("KAFKA_TOPIC_ALERTS", "fraud_alerts")
    consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "analytics-group")
    num_partitions: int = int(os.getenv("KAFKA_NUM_PARTITIONS", "3"))


@dataclass
class DatabaseConfig:
    url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://analytics_user:analytics_pass@postgres:5432/analytics",
    )


@dataclass
class ProducerConfig:
    interval_ms: int = int(os.getenv("PRODUCER_INTERVAL_MS", "500"))


@dataclass
class FraudConfig:
    amount_threshold: float = float(os.getenv("FRAUD_AMOUNT_THRESHOLD", "5000.0"))
    velocity_window_sec: int = int(os.getenv("FRAUD_VELOCITY_WINDOW_SEC", "60"))
    velocity_max_tx: int = int(os.getenv("FRAUD_VELOCITY_MAX_TX", "10"))


@dataclass
class Settings:
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    producer: ProducerConfig = field(default_factory=ProducerConfig)
    fraud: FraudConfig = field(default_factory=FraudConfig)


# Module-level singleton — import this everywhere
settings = Settings()
