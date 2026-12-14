"""Validation, de-duplication, imputation, normalisation and derived metrics for raw events."""
from collections import OrderedDict, deque
from typing import Dict

from app.config import settings
from app.schemas.telemetry import RawEvent
from app.simulator.registry import sensor_index
from app.utils.timeutils import iso, parse_ts, utcnow

IMPUTE_DEFAULTS = {"temperature": 24.0, "ph": 7.2, "tank_level": 70.0}


class DuplicateEvent(Exception):
    def __init__(self, event_id: str) -> None:
        super().__init__(f"duplicate event_id {event_id}")
        self.event_id = event_id


class EventProcessor:
    def __init__(self, dedup_size: int = None) -> None:
        self._seen: "OrderedDict[str, None]" = OrderedDict()
        self._size = dedup_size or settings.dedup_cache_size
        self._last: Dict[str, dict] = {}
        self._pressure: Dict[str, deque] = {}
        self._flow: Dict[str, deque] = {}

    def process(self, raw: dict) -> dict:
        """Return the processed event. Raises pydantic.ValidationError or DuplicateEvent."""
        ev = RawEvent.model_validate(raw)           # type + range validation
        if ev.event_id in self._seen:
            raise DuplicateEvent(ev.event_id)
        self._seen[ev.event_id] = None
        if len(self._seen) > self._size:
            self._seen.popitem(last=False)

        sid = ev.sensor_id.upper()
        prev = self._last.get(sid, {})
        values, imputed = {}, []
        for name in ("temperature", "ph", "tank_level"):
            v = getattr(ev, name)
            if v is None:                            # missing value -> last known, else default
                v = prev.get(name, IMPUTE_DEFAULTS[name])
                imputed.append(name)
            values[name] = round(float(v), 2)

        pressure, flow = round(ev.pressure, 2), round(ev.flow_rate, 2)
        pw = self._pressure.setdefault(sid, deque(maxlen=5))
        fw = self._flow.setdefault(sid, deque(maxlen=5))
        pw.append(pressure)
        fw.append(flow)
        event_time = parse_ts(ev.timestamp)
        now = utcnow()
        zone = ev.zone or sensor_index(settings.sensor_count).get(sid, {}).get("zone", "UNKNOWN")

        out = {
            "event_id": ev.event_id, "sensor_id": sid, "pipeline_id": ev.pipeline_id.upper(), "zone": zone,
            "event_time": iso(event_time), "processed_at": iso(now),
            "pressure": pressure, "flow_rate": flow, **values,
            "imputed_fields": imputed, "data_quality": "IMPUTED" if imputed else "OK",
            "derived": {
                "pressure_flow_ratio": round(pressure / max(flow, 1.0), 3),
                "pressure_delta": round(pressure - prev.get("pressure", pressure), 2),
                "flow_delta": round(flow - prev.get("flow_rate", flow), 2),
                "pressure_ma5": round(sum(pw) / len(pw), 2),
                "flow_ma5": round(sum(fw) / len(fw), 2),
            },
            "ingest_latency_ms": max(0.0, round((now - event_time).total_seconds() * 1000, 1)),
        }
        self._last[sid] = {"pressure": pressure, "flow_rate": flow, **values}
        return out
