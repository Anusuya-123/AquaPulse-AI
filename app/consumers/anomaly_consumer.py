"""water-telemetry-processed -> Isolation Forest + rules -> PostgreSQL telemetry + water-leakage-alerts."""
from typing import List

from app.config import settings
from app.consumers.base import BaseConsumer
from app.database import session_scope
from app.detection import get_detector
from app.kafka.client import Message
from app.services import repository as repo
from app.utils.logging import log
from app.utils.timeutils import iso, utcnow


class AnomalyConsumer(BaseConsumer):
    name = "anomaly-consumer"
    topic = settings.topic_processed
    group_id = settings.group_anomaly

    def __init__(self) -> None:
        super().__init__()
        self.detector = get_detector()

    def handle_message(self, msg: Message) -> None:
        self.handle_batch([msg])

    def handle_batch(self, messages: List[Message]) -> None:
        records = []
        for m in messages:
            if m.value is None:
                self.dead_letter(m, "INVALID_JSON", "processed payload is not JSON")
                continue
            ev = m.value
            res = self.detector.detect(ev)
            records.append({**ev, "status": res["status"], "risk_score": res["risk_score"], "ml_score": res["ml_score"],
                            "_detection": res})
        with session_scope() as session:
            inserted = repo.save_telemetry_batch(session, records)      # duplicates are skipped by event_id
        alerts = 0
        for ev in inserted:
            res = ev["_detection"]
            if res["status"] == "NORMAL":
                continue
            payload = {
                "event_id": ev["event_id"], "sensor_id": ev["sensor_id"], "pipeline_id": ev["pipeline_id"],
                "zone": ev["zone"], "status": res["status"], "risk_score": res["risk_score"], "ml_score": res["ml_score"],
                "reason": res["reason"], "reasons": res["reasons"], "explanation": res["explanation"],
                "disclaimer": res["disclaimer"], "event_time": ev["event_time"], "detected_at": iso(utcnow()),
                "readings": {k: ev[k] for k in ("pressure", "flow_rate", "temperature", "ph", "tank_level")},
            }
            self.publisher.publish(settings.topic_alerts, ev["sensor_id"], payload, wait=False)
            alerts += 1
            log(self.logger, 20, "anomaly detected", sensor_id=ev["sensor_id"], status=res["status"],
                risk_score=res["risk_score"], reason=res["reason"])
        log(self.logger, 20, "batch analysed", stored=len(inserted), anomalies=alerts)


if __name__ == "__main__":
    AnomalyConsumer().run()
