"""water-telemetry-raw -> validate / dedupe / impute / normalise -> water-telemetry-processed (+ DLQ)."""
from pydantic import ValidationError

from app.config import settings
from app.consumers.base import BaseConsumer
from app.kafka.client import Message
from app.services.processing import DuplicateEvent, EventProcessor
from app.utils.logging import log


class ProcessingConsumer(BaseConsumer):
    name = "processing-consumer"
    topic = settings.topic_raw
    group_id = settings.group_processing

    def __init__(self) -> None:
        super().__init__()
        self.processor = EventProcessor()

    def handle_message(self, msg: Message) -> None:
        if msg.value is None:
            return self.dead_letter(msg, "INVALID_JSON", "payload is not a valid JSON object")
        try:
            out = self.processor.process(msg.value)
        except DuplicateEvent as exc:
            return self.dead_letter(msg, "DUPLICATE_EVENT", str(exc))
        except ValidationError as exc:
            detail = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
            return self.dead_letter(msg, "VALIDATION_ERROR", detail)
        self.publisher.publish(settings.topic_processed, out["sensor_id"], out, wait=False)
        log(self.logger, 10, "processed", event_id=out["event_id"], sensor_id=out["sensor_id"],
            quality=out["data_quality"], latency_ms=out["ingest_latency_ms"])


if __name__ == "__main__":
    ProcessingConsumer().run()
