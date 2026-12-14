from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import Pipeline, Sensor
from app.simulator.registry import build_registry


def seed_registry(session: Session, sensor_count: int = 120) -> int:
    """Insert missing pipelines/sensors. Returns the number of sensors created."""
    reg = build_registry(sensor_count)
    have_p = set(session.scalars(select(Pipeline.pipeline_id)).all())
    have_s = set(session.scalars(select(Sensor.sensor_id)).all())
    for p in reg["pipelines"]:
        if p["pipeline_id"] not in have_p:
            session.add(Pipeline(**p))
    session.flush()
    created = 0
    for s in reg["sensors"]:
        if s["sensor_id"] not in have_s:
            session.add(Sensor(**s))
            created += 1
    session.commit()
    return created
