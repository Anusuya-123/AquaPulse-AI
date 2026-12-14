"""Runs only when a real broker is reachable (docker compose up -d). Skipped otherwise."""
import socket
import uuid

import pytest

HOST, PORT = "localhost", 9092


def broker_up() -> bool:
    try:
        socket.create_connection((HOST, PORT), timeout=1).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not broker_up(), reason="no Kafka broker on localhost:9092")


def test_real_kafka_publish_and_consume_roundtrip():
    from kafka import KafkaConsumer
    from app.kafka.client import KafkaPublisher
    topic = f"aquapulse-it-{uuid.uuid4().hex[:8]}"
    pub = KafkaPublisher()
    pub._get().partitions_for(topic)  # creates the new topic
    __import__("time").sleep(3)       # wait until Kafka is ready
    ack = pub.publish(topic, "S002", {"hello": "world"}, wait=True)
    assert ack["offset"] == 0 and ack["topic"] == topic
    c = KafkaConsumer(topic, bootstrap_servers=f"{HOST}:{PORT}", auto_offset_reset="earliest", consumer_timeout_ms=8000)
    values = [m.value for m in c]
    c.close(); pub.close()
    assert values == [b'{"hello": "world"}']
