"""Create the four Kafka topics (idempotent).   Run: python -m scripts.create_topics"""
import sys
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, NoBrokersAvailable, TopicAlreadyExistsError

from app.config import settings


def main() -> int:
    admin = None
    for attempt in range(1, 11):
        try:
            admin = KafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap.split(","), client_id="aquapulse-setup")
            break
        except NoBrokersAvailable:
            print(f"Kafka not reachable at {settings.kafka_bootstrap} (attempt {attempt}/10) - waiting 3s...")
            time.sleep(3)
    if admin is None:
        print("ERROR: could not connect to Kafka. Check `docker compose ps` and KAFKA_BOOTSTRAP_SERVERS in .env")
        return 1
    plan = [(settings.topic_raw, settings.topic_partitions), (settings.topic_processed, settings.topic_partitions),
            (settings.topic_alerts, 1), (settings.topic_dlq, 1)]
    for name, parts in plan:
        try:
            admin.create_topics([NewTopic(name=name, num_partitions=parts, replication_factor=1)])
            print(f"created  {name} (partitions={parts})")
        except TopicAlreadyExistsError:
            print(f"exists   {name}")
        except KafkaError as exc:
            print(f"ERROR creating {name}: {exc}")
            return 1
    existing = sorted(t for t in admin.list_topics() if t.startswith("water-"))
    print("topics now present:", ", ".join(existing))
    admin.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
