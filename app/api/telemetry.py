import uuid
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.config import settings
from app.database import get_db
from app.kafka.client import PublishError, get_publisher
from app.schemas.telemetry import PublishAck, TelemetryIn
from app.services import repository as repo
from app.simulator.engine import get_simulator
from app.utils.logging import get_logger, log
from app.utils.timeutils import iso, utcnow

router = APIRouter(prefix="/api", tags=["telemetry"])
logger = get_logger(__name__)


@router.post("/sensors/telemetry", response_model=PublishAck, status_code=202)
def ingest(reading: TelemetryIn):
    """Validate a reading, stamp it with an event ID and publish it to Kafka (waits for broker ack)."""
    event = reading.model_dump(mode="json")
    event["event_id"] = reading.event_id or str(uuid.uuid4())
    event["timestamp"] = iso(reading.timestamp) if reading.timestamp else iso(utcnow())
    event["source"] = "api"
    try:
        ack = get_publisher().publish(settings.topic_raw, event["sensor_id"], event, wait=True)
    except PublishError as exc:
        log(logger, 40, "publish failed", error=str(exc), sensor_id=event["sensor_id"])
        raise HTTPException(status_code=503, detail=f"Kafka unavailable: {exc}") from exc
    return PublishAck(status="accepted", event_id=event["event_id"], topic=ack["topic"],
                      partition=ack.get("partition"), offset=ack.get("offset"))


@router.get("/health")
def health(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        database = "up"
    except Exception as exc:
        database = f"down: {exc.__class__.__name__}"
    kafka = "up" if get_publisher().is_connected() else "down"
    sim = get_simulator().status()
    overall = "healthy" if database == "up" and kafka == "up" else "degraded"
    return {"status": overall, "database": database, "kafka": kafka, "kafka_backend": settings.kafka_backend,
            "simulator_running": sim["running"], "time": iso(utcnow())}


@router.get("/sensors")
def sensors(pipeline_id: Optional[str] = None, status: Optional[str] = Query(default=None),
            db: Session = Depends(get_db)):
    return repo.list_sensors(db, pipeline_id=pipeline_id, status=status)
