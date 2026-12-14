"""Central configuration. Every value can be overridden with an environment variable."""
import os
from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()


def _s(name: str, default: str) -> str:
    raw = os.getenv(name, default)
    return raw.split("#")[0].strip() if raw is not None else default


def _f(name: str, default: float) -> float:
    return float(_s(name, str(default)))


def _i(name: str, default: int) -> int:
    return int(_s(name, str(default)))


def _b(name: str, default: bool) -> bool:
    return _s(name, str(default)).lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Thresholds:
    pressure_warn: float = field(default_factory=lambda: _f("PRESSURE_WARN_PSI", 40))
    pressure_leak: float = field(default_factory=lambda: _f("PRESSURE_LEAK_PSI", 30))
    pressure_critical: float = field(default_factory=lambda: _f("PRESSURE_CRITICAL_PSI", 15))
    pressure_high: float = field(default_factory=lambda: _f("PRESSURE_HIGH_PSI", 90))
    flow_warn: float = field(default_factory=lambda: _f("FLOW_WARN_LPM", 80))
    flow_surge: float = field(default_factory=lambda: _f("FLOW_SURGE_LPM", 95))
    flow_low: float = field(default_factory=lambda: _f("FLOW_LOW_LPM", 20))
    ph_warn_low: float = field(default_factory=lambda: _f("PH_WARN_LOW", 6.5))
    ph_warn_high: float = field(default_factory=lambda: _f("PH_WARN_HIGH", 8.5))
    ph_crit_low: float = field(default_factory=lambda: _f("PH_CRIT_LOW", 5.5))
    ph_crit_high: float = field(default_factory=lambda: _f("PH_CRIT_HIGH", 9.5))
    temp_low: float = field(default_factory=lambda: _f("TEMP_LOW_C", 5))
    temp_high: float = field(default_factory=lambda: _f("TEMP_HIGH_C", 40))
    tank_warn: float = field(default_factory=lambda: _f("TANK_WARN_PCT", 25))
    tank_critical: float = field(default_factory=lambda: _f("TANK_CRITICAL_PCT", 10))


@dataclass(frozen=True)
class Settings:
    env: str = field(default_factory=lambda: _s("APP_ENV", "development"))
    log_level: str = field(default_factory=lambda: _s("LOG_LEVEL", "INFO"))
    database_url: str = field(default_factory=lambda: _s("DATABASE_URL", "sqlite:///./aquapulse_dev.db"))
    kafka_backend: str = field(default_factory=lambda: _s("KAFKA_BACKEND", "kafka"))
    kafka_bootstrap: str = field(default_factory=lambda: _s("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    topic_raw: str = field(default_factory=lambda: _s("TOPIC_RAW", "water-telemetry-raw"))
    topic_processed: str = field(default_factory=lambda: _s("TOPIC_PROCESSED", "water-telemetry-processed"))
    topic_alerts: str = field(default_factory=lambda: _s("TOPIC_ALERTS", "water-leakage-alerts"))
    topic_dlq: str = field(default_factory=lambda: _s("TOPIC_DLQ", "water-dead-letter"))
    topic_partitions: int = field(default_factory=lambda: _i("TOPIC_PARTITIONS", 3))
    group_processing: str = field(default_factory=lambda: _s("GROUP_PROCESSING", "aquapulse-processing"))
    group_anomaly: str = field(default_factory=lambda: _s("GROUP_ANOMALY", "aquapulse-anomaly"))
    group_alerts: str = field(default_factory=lambda: _s("GROUP_ALERTS", "aquapulse-alerts"))
    batch_size: int = field(default_factory=lambda: _i("CONSUMER_BATCH_SIZE", 200))
    max_retries: int = field(default_factory=lambda: _i("MAX_RETRIES", 3))
    retry_backoff: float = field(default_factory=lambda: _f("RETRY_BACKOFF_SECONDS", 0.5))
    sensor_count: int = field(default_factory=lambda: _i("SENSOR_COUNT", 120))
    sim_interval: float = field(default_factory=lambda: _f("SIM_INTERVAL_SECONDS", 2.0))
    sensor_timeout: float = field(default_factory=lambda: _f("SENSOR_TIMEOUT_SECONDS", 20.0))
    alert_cooldown: float = field(default_factory=lambda: _f("ALERT_COOLDOWN_SECONDS", 60.0))
    ws_push_interval: float = field(default_factory=lambda: _f("WS_PUSH_INTERVAL_SECONDS", 1.0))
    enable_broadcaster: bool = field(default_factory=lambda: _b("ENABLE_BROADCASTER", True))
    dedup_cache_size: int = field(default_factory=lambda: _i("DEDUP_CACHE_SIZE", 50000))
    thresholds: Thresholds = field(default_factory=Thresholds)


settings = Settings()
