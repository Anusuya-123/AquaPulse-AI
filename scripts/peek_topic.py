"""Print the latest messages of a topic without joining any consumer group.
Run: python -m scripts.peek_topic water-telemetry-processed -n 3"""
import argparse
import json

from kafka import KafkaConsumer, TopicPartition

from app.config import settings


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("topic")
    ap.add_argument("-n", type=int, default=3, help="messages per partition")
    a = ap.parse_args()
    c = KafkaConsumer(bootstrap_servers=settings.kafka_bootstrap.split(","), consumer_timeout_ms=4000)
    parts = c.partitions_for_topic(a.topic)
    if not parts:
        raise SystemExit(f"Topic {a.topic} not found. Did you run scripts.create_topics?")
    tps = [TopicPartition(a.topic, p) for p in sorted(parts)]
    c.assign(tps)
    ends = c.end_offsets(tps)
    for tp in tps:
        c.seek(tp, max(0, ends[tp] - a.n))
    shown = 0
    for rec in c:
        print(f"[partition {rec.partition} offset {rec.offset} key {rec.key.decode() if rec.key else None}]")
        print(json.dumps(json.loads(rec.value), indent=2))
        shown += 1
        if all(c.position(tp) >= ends[tp] for tp in tps):
            break
    print(f"-- {shown} message(s) shown")


if __name__ == "__main__":
    main()
