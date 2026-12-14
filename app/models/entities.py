from datetime import datetime
from typing import Optional

from sqlalchemy import (JSON, BigInteger, Boolean, DateTime, Float, ForeignKey, Index, Integer,
                        String, Text)
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base
from app.utils.timeutils import utcnow

BigIntPK = BigInteger().with_variant(Integer, "sqlite")
TS = DateTime(timezone=True)


class Pipeline(Base):
    __tablename__ = "pipelines"
    pipeline_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    zone: Mapped[str] = mapped_column(String(64), index=True)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)


class Sensor(Base):
    __tablename__ = "sensors"
    sensor_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    pipeline_id: Mapped[str] = mapped_column(ForeignKey("pipelines.pipeline_id"), index=True)
    zone: Mapped[str] = mapped_column(String(64), index=True)
    latitude: Mapped[Optional[float]] = mapped_column(Float)
    longitude: Mapped[Optional[float]] = mapped_column(Float)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)
    # Latest-reading snapshot (keeps dashboard queries O(sensors) instead of scanning telemetry)
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(TS, index=True)
    last_status: Mapped[Optional[str]] = mapped_column(String(20))
    last_risk_score: Mapped[Optional[float]] = mapped_column(Float)
    last_pressure: Mapped[Optional[float]] = mapped_column(Float)
    last_flow_rate: Mapped[Optional[float]] = mapped_column(Float)
    last_temperature: Mapped[Optional[float]] = mapped_column(Float)
    last_ph: Mapped[Optional[float]] = mapped_column(Float)
    last_tank_level: Mapped[Optional[float]] = mapped_column(Float)


class Telemetry(Base):
    __tablename__ = "telemetry"
    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    sensor_id: Mapped[str] = mapped_column(ForeignKey("sensors.sensor_id"))
    pipeline_id: Mapped[str] = mapped_column(ForeignKey("pipelines.pipeline_id"))
    zone: Mapped[str] = mapped_column(String(64))
    flow_rate: Mapped[float] = mapped_column(Float)
    pressure: Mapped[float] = mapped_column(Float)
    temperature: Mapped[float] = mapped_column(Float)
    tank_level: Mapped[float] = mapped_column(Float)
    ph: Mapped[float] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(20), default="NORMAL")
    risk_score: Mapped[float] = mapped_column(Float, default=0)
    ml_score: Mapped[Optional[float]] = mapped_column(Float)
    event_time: Mapped[datetime] = mapped_column(TS)
    processed_at: Mapped[Optional[datetime]] = mapped_column(TS)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, index=True)
    __table_args__ = (
        Index("ix_telemetry_sensor_time", "sensor_id", "event_time"),
        Index("ix_telemetry_pipeline_time", "pipeline_id", "event_time"),
        Index("ix_telemetry_event_time", "event_time"),
    )


class AnomalyEvent(Base):
    __tablename__ = "anomaly_events"
    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    sensor_id: Mapped[str] = mapped_column(ForeignKey("sensors.sensor_id"), index=True)
    pipeline_id: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(20), index=True)
    risk_score: Mapped[float] = mapped_column(Float)
    ml_score: Mapped[Optional[float]] = mapped_column(Float)
    reasons: Mapped[list] = mapped_column(JSON)
    explanation: Mapped[str] = mapped_column(Text)
    readings: Mapped[dict] = mapped_column(JSON)
    event_time: Mapped[datetime] = mapped_column(TS)
    detected_at: Mapped[Optional[datetime]] = mapped_column(TS)
    alert_created: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, index=True)


class Alert(Base):
    __tablename__ = "alerts"
    alert_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    anomaly_event_id: Mapped[int] = mapped_column(ForeignKey("anomaly_events.id"), unique=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True)
    sensor_id: Mapped[str] = mapped_column(ForeignKey("sensors.sensor_id"), index=True)
    pipeline_id: Mapped[str] = mapped_column(String(32), index=True)
    zone: Mapped[str] = mapped_column(String(64))
    severity: Mapped[str] = mapped_column(String(20), index=True)
    status: Mapped[str] = mapped_column(String(16), default="OPEN", index=True)
    risk_score: Mapped[float] = mapped_column(Float)
    message: Mapped[str] = mapped_column(Text)
    reasons: Mapped[list] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow, index=True)
    acknowledged_at: Mapped[Optional[datetime]] = mapped_column(TS)
    acknowledged_by: Mapped[Optional[str]] = mapped_column(String(64))
    resolved_at: Mapped[Optional[datetime]] = mapped_column(TS)
    resolved_by: Mapped[Optional[str]] = mapped_column(String(64))
    resolution_note: Mapped[Optional[str]] = mapped_column(Text)
    __table_args__ = (Index("ix_alerts_status_created", "status", "created_at"),)
