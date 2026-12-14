"""Kafka access layer.

Two interchangeable backends share one interface:
  * "kafka"  - real broker through kafka-python (production/demo path)
  * "memory" - in-process log with consumer groups and offsets (unit tests, no-Docker demo)
"""
import json
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from app.config import settings
from app.utils.logging import get_logger

logger = get_logger(__name__)


class PublishError(RuntimeError):
    """Raised when an event could not be delivered to Kafka."""


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    value: Optional[Dict[str, Any]]   # None when the payload was not valid JSON
    raw: Optional[bytes] = None
    timestamp: Optional[int] = None


# --------------------------------------------------------------------------- memory backend
class MemoryBus:
    def __init__(self) -> None:
        self._cv = threading.Condition()
        self._log: Dict[str, List[Message]] = defaultdict(list)
        self._committed: Dict[tuple, int] = defaultdict(int)

    def reset(self) -> None:
        with self._cv:
            self._log.clear()
            self._committed.clear()

    def publish(self, topic: str, key: Optional[str], value: Dict[str, Any]) -> Dict[str, Any]:
        payload = json.dumps(value, default=str)
        with self._cv:
            log = self._log[topic]
            partition = (sum(key.encode()) if key else 0) % settings.topic_partitions
            msg = Message(topic, partition, len(log), key, json.loads(payload), payload.encode(), int(time.time() * 1000))
            log.append(msg)
            self._cv.notify_all()
            return {"topic": topic, "partition": partition, "offset": msg.offset}

    def messages(self, topic: str) -> List[Message]:
        with self._cv:
            return list(self._log[topic])


bus = MemoryBus()


class MemoryConsumer:
    def __init__(self, topic: str, group: str) -> None:
        self.topic, self.group = topic, group
        with bus._cv:
            self.position = bus._committed[(group, topic)]

    def poll(self, max_records: int, timeout_ms: int) -> List[Message]:
        deadline = time.monotonic() + timeout_ms / 1000
        with bus._cv:
            while True:
                log = bus._log[self.topic]
                if self.position < len(log):
                    batch = log[self.position:self.position + max_records]
                    self.position += len(batch)
                    return batch
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return []
                bus._cv.wait(remaining)

    def commit(self) -> None:
        with bus._cv:
            bus._committed[(self.group, self.topic)] = self.position

    def close(self) -> None:
        pass


class MemoryPublisher:
    def publish(self, topic: str, key: Optional[str], value: Dict[str, Any], wait: bool = True) -> Dict[str, Any]:
        return bus.publish(topic, key, value)

    def flush(self) -> None: ...
    def is_connected(self) -> bool: return True
    def close(self) -> None: ...


# --------------------------------------------------------------------------- kafka backend
class KafkaPublisher:
    def __init__(self) -> None:
        self._producer = None
        self._lock = threading.Lock()

    def _get(self):
        from kafka import KafkaProducer
        from kafka.errors import KafkaError
        if self._producer is None:
            with self._lock:
                if self._producer is None:
                    try:
                        self._producer = KafkaProducer(
                            bootstrap_servers=settings.kafka_bootstrap.split(","),
                            acks="all", retries=5, linger_ms=20, request_timeout_ms=15000,
                            max_block_ms=10000,
                            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
                            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                        )
                    except KafkaError as exc:
                        raise PublishError(f"Cannot connect to Kafka at {settings.kafka_bootstrap}: {exc}") from exc
        return self._producer

    def publish(self, topic: str, key: Optional[str], value: Dict[str, Any], wait: bool = True) -> Dict[str, Any]:
        from kafka.errors import KafkaError
        producer = self._get()
        try:
            future = producer.send(topic, key=key, value=value)
            if not wait:
                future.add_errback(lambda exc: logger.error("async publish failed on %s: %s", topic, exc))
                return {"topic": topic}
            md = future.get(timeout=15)   # delivery confirmation from the broker (acks=all)
            return {"topic": md.topic, "partition": md.partition, "offset": md.offset}
        except KafkaError as exc:
            raise PublishError(f"Kafka delivery failed for topic '{topic}': {exc}") from exc

    def flush(self) -> None:
        if self._producer is not None:
            self._producer.flush(timeout=15)

    def is_connected(self) -> bool:
        try:
            from kafka import KafkaAdminClient
            admin = KafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap.split(","), request_timeout_ms=5000)
            try:
                return bool(admin.list_topics())
            finally:
                admin.close()
        except Exception:
            return False

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush(timeout=10)
            self._producer.close(timeout=10)
            self._producer = None


class KafkaMessageConsumer:
    def __init__(self, topic: str, group: str) -> None:
        from kafka import KafkaConsumer
        self.topic, self.group = topic, group
        self._c = KafkaConsumer(
            topic, bootstrap_servers=settings.kafka_bootstrap.split(","), group_id=group,
            enable_auto_commit=False,            # we commit only after a batch is fully handled
            auto_offset_reset="earliest", max_poll_records=settings.batch_size,
            session_timeout_ms=30000, heartbeat_interval_ms=3000, request_timeout_ms=40000,
            key_deserializer=lambda b: b.decode("utf-8") if b else None,
        )

    def poll(self, max_records: int, timeout_ms: int) -> List[Message]:
        out: List[Message] = []
        for tp, records in self._c.poll(timeout_ms=timeout_ms, max_records=max_records).items():
            for r in records:
                try:
                    value = json.loads(r.value.decode("utf-8"))
                    if not isinstance(value, dict):
                        raise ValueError("payload is not a JSON object")
                except Exception:
                    value = None
                out.append(Message(r.topic, r.partition, r.offset, r.key, value, r.value, r.timestamp))
        return out

    def commit(self) -> None:
        self._c.commit()

    def close(self) -> None:
        try:
            self._c.close()
        except Exception:  # pragma: no cover
            pass


# --------------------------------------------------------------------------- factories
_publisher = None
_pub_lock = threading.Lock()


def get_publisher():
    global _publisher
    if _publisher is None:
        with _pub_lock:
            if _publisher is None:
                _publisher = MemoryPublisher() if settings.kafka_backend == "memory" else KafkaPublisher()
    return _publisher


def make_consumer(topic: str, group: str, attempts: int = 10):
    if settings.kafka_backend == "memory":
        return MemoryConsumer(topic, group)
    from kafka.errors import KafkaError
    for n in range(1, attempts + 1):
        try:
            return KafkaMessageConsumer(topic, group)
        except KafkaError as exc:
            logger.warning("kafka not ready (%s/%s): %s", n, attempts, exc)
            time.sleep(min(2 * n, 10))
    raise PublishError(f"Kafka unreachable at {settings.kafka_bootstrap}. Is the container running?")
