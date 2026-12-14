"""water-leakage-alerts -> PostgreSQL anomaly_events + alerts (idempotent, cooldown-aware)."""
from app.config import settings
from app.consumers.base import BaseConsumer
from app.database import session_scope
from app.kafka.client import Message
from app.services import repository as repo
from app.utils.logging import log


class AlertConsumer(BaseConsumer):
    name = "alert-consumer"
    topic = settings.topic_alerts
    group_id = settings.group_alerts

    def handle_message(self, msg: Message) -> None:
        if msg.value is None:
            return self.dead_letter(msg, "INVALID_JSON", "alert payload is not JSON")
        with session_scope() as session:
            alert = repo.create_alert_from_event(session, msg.value)
        if alert:
            log(self.logger, 20, "alert created", alert_id=alert.alert_id, sensor_id=alert.sensor_id,
                severity=alert.severity, risk_score=alert.risk_score)
        else:
            log(self.logger, 20, "no new alert (duplicate event or cooldown)", event_id=msg.value.get("event_id"))


if __name__ == "__main__":
    AlertConsumer().run()
