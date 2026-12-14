"""Shared consumer loop: manual offset commits, retries, dead-letter routing, graceful shutdown."""
import signal
import threading
from typing import List

from app.config import settings
from app.kafka.client import Message, get_publisher, make_consumer
from app.utils.logging import get_logger, log
from app.utils.retry import retry
from app.utils.timeutils import iso, utcnow


class BaseConsumer:
    name = "base"
    topic = ""
    group_id = ""

    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.publisher = get_publisher()
        self.logger = get_logger(self.name)
        self.stats = {"messages": 0, "dead_lettered": 0, "batches": 0}
        self._consumer = None

    # ---- subclass hooks ---------------------------------------------------------------
    def handle_message(self, msg: Message) -> None:
        raise NotImplementedError

    def handle_batch(self, messages: List[Message]) -> None:
        for m in messages:
            self.handle_message(m)

    # ---- dead letter ------------------------------------------------------------------
    def dead_letter(self, msg: Message, error_type: str, error: str) -> None:
        payload = {
            "original_topic": msg.topic, "partition": msg.partition, "offset": msg.offset, "key": msg.key,
            "payload": msg.value, "raw": None if msg.value is not None or msg.raw is None else msg.raw.decode("utf-8", "replace"),
            "error_type": error_type, "error": error, "consumer": self.name, "failed_at": iso(utcnow()),
        }
        self.publisher.publish(settings.topic_dlq, msg.key, payload, wait=False)
        self.stats["dead_lettered"] += 1
        log(self.logger, 30, "message dead-lettered", error_type=error_type, error=error[:200],
            partition=msg.partition, offset=msg.offset, key=msg.key)

    # ---- processing with retry --------------------------------------------------------
    def _safe_handle(self, messages: List[Message]) -> None:
        def on_retry(n, exc):
            log(self.logger, 30, "batch failed, retrying", attempt=n, error=str(exc)[:200])
        try:
            retry(lambda: self.handle_batch(messages), settings.max_retries, settings.retry_backoff, on_retry=on_retry)
            return
        except Exception as exc:
            log(self.logger, 40, "batch failed permanently; isolating messages", error=str(exc)[:200])
        for m in messages:                       # isolate the poison message(s)
            try:
                retry(lambda m=m: self.handle_message(m), settings.max_retries, settings.retry_backoff)
            except Exception as exc:
                self.dead_letter(m, "PROCESSING_ERROR", f"{type(exc).__name__}: {exc}")

    def run_once(self, timeout_ms: int = 1000) -> int:
        """Poll one batch, process it, flush the producer, then commit offsets."""
        if self._consumer is None:
            self._consumer = make_consumer(self.topic, self.group_id)
        msgs = self._consumer.poll(max_records=settings.batch_size, timeout_ms=timeout_ms)
        if not msgs:
            return 0
        self._safe_handle(msgs)
        self.publisher.flush()
        self._consumer.commit()                  # at-least-once: commit only after output is durable
        self.stats["messages"] += len(msgs)
        self.stats["batches"] += 1
        log(self.logger, 20, "batch committed", size=len(msgs), total=self.stats["messages"],
            dead_lettered=self.stats["dead_lettered"], last_offset=msgs[-1].offset)
        return len(msgs)

    def run(self) -> None:
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda *_: self.stop_event.set())
        log(self.logger, 20, "consumer starting", topic=self.topic, group=self.group_id)
        try:
            while not self.stop_event.is_set():
                self.run_once()
        finally:
            log(self.logger, 20, "shutting down: flushing and committing", **self.stats)
            try:
                self.publisher.flush()
                if self._consumer:
                    self._consumer.commit()
            finally:
                if self._consumer:
                    self._consumer.close()
                self.publisher.close()
            log(self.logger, 20, "consumer stopped")
