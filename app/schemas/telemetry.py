from datetime import datetime
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

ID_PATTERN = r"^[A-Za-z0-9_\-]{1,32}$"
AnomalyType = Literal["pressure_drop", "flow_surge", "ph_abnormal", "low_tank", "leak"]


class TelemetryIn(BaseModel):
    """Reading accepted by POST /api/sensors/telemetry."""
    model_config = ConfigDict(extra="ignore")

    sensor_id: str = Field(pattern=ID_PATTERN, examples=["S002"])
    pipeline_id: str = Field(pattern=ID_PATTERN, examples=["P101"])
    zone: Optional[str] = Field(default=None, max_length=64)
    flow_rate: float = Field(ge=0, le=1000, description="L/min", examples=[85.0])
    pressure: float = Field(ge=0, le=300, description="PSI", examples=[12.5])
    temperature: Optional[float] = Field(default=None, ge=-20, le=120, description="deg C", examples=[29.5])
    tank_level: Optional[float] = Field(default=None, ge=0, le=100, description="%", examples=[70])
    ph: Optional[float] = Field(default=None, ge=0, le=14, examples=[7.1])
    timestamp: Optional[datetime] = None
    event_id: Optional[str] = Field(default=None, max_length=64)


class RawEvent(TelemetryIn):
    """Strict form used by the processing consumer: ID and timestamp are mandatory."""
    event_id: str = Field(min_length=8, max_length=64)
    timestamp: datetime


class PublishAck(BaseModel):
    status: str
    event_id: str
    topic: str
    partition: Optional[int] = None
    offset: Optional[int] = None


class SimulationStart(BaseModel):
    interval_seconds: float = Field(default=2.0, ge=0.2, le=60)
    sensor_count: int = Field(default=120, ge=1, le=600)


class InjectAnomaly(BaseModel):
    sensor_id: Optional[str] = Field(default=None, pattern=ID_PATTERN, description="Random sensor if omitted")
    anomaly_type: AnomalyType = "leak"
    duration_readings: int = Field(default=4, ge=1, le=60)


class ActorBody(BaseModel):
    user: str = Field(default="operator", max_length=64)
    note: Optional[str] = Field(default=None, max_length=500)


class DetectionResult(BaseModel):
    sensor_id: str
    status: Literal["NORMAL", "WARNING", "LEAK_SUSPECTED", "CRITICAL"]
    risk_score: int
    reason: str
    reasons: List[str]
    ml_score: float
    details: Dict[str, Any] = {}
