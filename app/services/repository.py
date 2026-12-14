"""All database reads/writes. Consumers, API and scripts share this module."""
import uuid
from collections import Counter
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import settings
from app.models import Alert, AnomalyEvent, Pipeline, Sensor, Telemetry
from app.utils.timeutils import aware, iso, parse_ts, utcnow

SEVERITY_RANK = {"WARNING": 1, "LEAK_SUSPECTED": 2, "CRITICAL": 3}
CHUNK = 500


class AlertStateError(Exception):
    """Raised for an invalid alert transition (maps to HTTP 409)."""


# ----------------------------------------------------------------------------- sensors
def _ensure_sensors(session: Session, records: List[dict]) -> None:
    ids = {r["sensor_id"] for r in records}
    have = set(session.scalars(select(Sensor.sensor_id).where(Sensor.sensor_id.in_(ids))).all())
    missing = [r for r in records if r["sensor_id"] not in have]
    if not missing:
        return
    pids = {r["pipeline_id"] for r in missing}
    have_p = set(session.scalars(select(Pipeline.pipeline_id).where(Pipeline.pipeline_id.in_(pids))).all())
    done = set()
    for r in missing:
        if r["pipeline_id"] not in have_p and r["pipeline_id"] not in done:
            session.add(Pipeline(pipeline_id=r["pipeline_id"], name=f"Auto-registered {r['pipeline_id']}", zone=r.get("zone") or "UNKNOWN"))
            done.add(r["pipeline_id"])
    session.flush()
    for sid in {r["sensor_id"] for r in missing}:
        r = next(x for x in missing if x["sensor_id"] == sid)
        session.add(Sensor(sensor_id=sid, pipeline_id=r["pipeline_id"], zone=r.get("zone") or "UNKNOWN"))
    session.flush()


def save_telemetry_batch(session: Session, records: List[dict], update_sensors: bool = True) -> List[dict]:
    """Insert readings (skipping event_ids already stored). Returns the records actually inserted."""
    fresh: List[dict] = []
    seen = set()
    for i in range(0, len(records), CHUNK):
        chunk = records[i:i + CHUNK]
        existing = set(session.scalars(select(Telemetry.event_id).where(Telemetry.event_id.in_([r["event_id"] for r in chunk]))).all())
        for r in chunk:
            if r["event_id"] not in existing and r["event_id"] not in seen:
                seen.add(r["event_id"])
                fresh.append(r)
    if not fresh:
        return []
    _ensure_sensors(session, fresh)
    now = utcnow()
    session.add_all([Telemetry(
        event_id=r["event_id"], sensor_id=r["sensor_id"], pipeline_id=r["pipeline_id"], zone=r.get("zone") or "UNKNOWN",
        flow_rate=r["flow_rate"], pressure=r["pressure"], temperature=r["temperature"], tank_level=r["tank_level"],
        ph=r["ph"], status=r.get("status", "NORMAL"), risk_score=r.get("risk_score", 0), ml_score=r.get("ml_score"),
        event_time=parse_ts(r["event_time"]), processed_at=parse_ts(r.get("processed_at")) or now,
        created_at=r.get("created_at") or now) for r in fresh])
    if update_sensors:
        latest: Dict[str, dict] = {}
        for r in fresh:
            if r["sensor_id"] not in latest or r["event_time"] >= latest[r["sensor_id"]]["event_time"]:
                latest[r["sensor_id"]] = r
        for sid, r in latest.items():
            s = session.get(Sensor, sid)
            s.last_seen_at, s.last_status, s.last_risk_score = now, r.get("status", "NORMAL"), r.get("risk_score", 0)
            s.last_pressure, s.last_flow_rate, s.last_temperature = r["pressure"], r["flow_rate"], r["temperature"]
            s.last_ph, s.last_tank_level = r["ph"], r["tank_level"]
    session.commit()
    return fresh


def sensor_dict(s: Sensor, cutoff: datetime) -> dict:
    seen = aware(s.last_seen_at)
    online = bool(seen and seen >= cutoff)
    return {
        "sensor_id": s.sensor_id, "pipeline_id": s.pipeline_id, "zone": s.zone,
        "latitude": s.latitude, "longitude": s.longitude, "online": online,
        "status": (s.last_status or "NORMAL") if online else ("OFFLINE" if seen else "NO_DATA"),
        "risk_score": s.last_risk_score, "pressure": s.last_pressure, "flow_rate": s.last_flow_rate,
        "temperature": s.last_temperature, "ph": s.last_ph, "tank_level": s.last_tank_level,
        "last_seen_at": iso(seen),
    }


def list_sensors(session: Session, pipeline_id: Optional[str] = None, status: Optional[str] = None) -> List[dict]:
    cutoff = utcnow() - timedelta(seconds=settings.sensor_timeout)
    q = select(Sensor).order_by(Sensor.sensor_id)
    if pipeline_id:
        q = q.where(Sensor.pipeline_id == pipeline_id)
    rows = [sensor_dict(s, cutoff) for s in session.scalars(q).all()]
    return [r for r in rows if r["status"] == status] if status else rows


def telemetry_to_reading(t: Telemetry) -> dict:
    return {"sensor_id": t.sensor_id, "pipeline_id": t.pipeline_id, "pressure": t.pressure, "flow_rate": t.flow_rate,
            "temperature": t.temperature, "ph": t.ph, "tank_level": t.tank_level, "status": t.status,
            "risk_score": t.risk_score, "event_time": iso(t.event_time)}


# ----------------------------------------------------------------------------- alerts
def alert_dict(a: Alert) -> dict:
    return {"alert_id": a.alert_id, "event_id": a.event_id, "sensor_id": a.sensor_id, "pipeline_id": a.pipeline_id,
            "zone": a.zone, "severity": a.severity, "status": a.status, "risk_score": a.risk_score,
            "message": a.message, "reasons": a.reasons, "created_at": iso(a.created_at),
            "acknowledged_at": iso(a.acknowledged_at), "acknowledged_by": a.acknowledged_by,
            "resolved_at": iso(a.resolved_at), "resolved_by": a.resolved_by, "resolution_note": a.resolution_note}


def create_alert_from_event(session: Session, ev: dict, cooldown: Optional[float] = None,
                            at: Optional[datetime] = None) -> Optional[Alert]:
    """Persist the anomaly and (unless suppressed) open an alert. Returns None for duplicates/suppressed."""
    cooldown = settings.alert_cooldown if cooldown is None else cooldown
    now = at or utcnow()
    if session.scalar(select(AnomalyEvent.id).where(AnomalyEvent.event_id == ev["event_id"])):
        return None                                           # same event already handled -> no duplicate alert
    sid, status = ev["sensor_id"], ev["status"]
    open_alert = session.scalars(select(Alert).where(Alert.sensor_id == sid, Alert.status != "RESOLVED")
                                 .order_by(Alert.created_at.desc()).limit(1)).first()
    suppressed = bool(open_alert and aware(open_alert.created_at) >= now - timedelta(seconds=cooldown)
                      and SEVERITY_RANK[open_alert.severity] >= SEVERITY_RANK.get(status, 1))
    anomaly = AnomalyEvent(
        event_id=ev["event_id"], sensor_id=sid, pipeline_id=ev["pipeline_id"], status=status,
        risk_score=ev["risk_score"], ml_score=ev.get("ml_score"), reasons=ev.get("reasons", []),
        explanation=ev.get("explanation", ""), readings=ev.get("readings", {}),
        event_time=parse_ts(ev["event_time"]), detected_at=parse_ts(ev.get("detected_at")) or now,
        alert_created=not suppressed, created_at=now)
    try:
        session.add(anomaly)
        session.flush()
        alert = None
        if not suppressed:
            alert = Alert(alert_id="ALT-" + uuid.uuid4().hex[:12].upper(), anomaly_event_id=anomaly.id,
                          event_id=ev["event_id"], sensor_id=sid, pipeline_id=ev["pipeline_id"],
                          zone=ev.get("zone") or "UNKNOWN", severity=status, status="OPEN",
                          risk_score=ev["risk_score"], message=ev.get("explanation", ""),
                          reasons=ev.get("reasons", []), created_at=now)
            session.add(alert)
        session.commit()
        return alert
    except IntegrityError:
        session.rollback()                                    # lost a race with another consumer instance
        return None


def list_alerts(session: Session, status: Optional[str] = None, severity: Optional[str] = None,
                sensor_id: Optional[str] = None, pipeline_id: Optional[str] = None,
                limit: int = 50, offset: int = 0) -> List[dict]:
    q = select(Alert).order_by(Alert.created_at.desc()).limit(limit).offset(offset)
    for col, val in ((Alert.status, status), (Alert.severity, severity), (Alert.sensor_id, sensor_id), (Alert.pipeline_id, pipeline_id)):
        if val:
            q = q.where(col == val)
    return [alert_dict(a) for a in session.scalars(q).all()]


def acknowledge_alert(session: Session, alert_id: str, user: str = "operator") -> Optional[dict]:
    a = session.get(Alert, alert_id)
    if a is None:
        return None
    if a.status == "RESOLVED":
        raise AlertStateError("Alert is already resolved and cannot be acknowledged")
    if a.status == "OPEN":
        a.status, a.acknowledged_at, a.acknowledged_by = "ACKNOWLEDGED", utcnow(), user
        session.commit()
    return alert_dict(a)


def resolve_alert(session: Session, alert_id: str, user: str = "operator", note: Optional[str] = None) -> Optional[dict]:
    a = session.get(Alert, alert_id)
    if a is None:
        return None
    if a.status == "RESOLVED":
        raise AlertStateError("Alert is already resolved")
    now = utcnow()
    if a.acknowledged_at is None:
        a.acknowledged_at, a.acknowledged_by = now, user
    a.status, a.resolved_at, a.resolved_by, a.resolution_note = "RESOLVED", now, user, note
    session.commit()
    return alert_dict(a)


# ----------------------------------------------------------------------------- analytics
def stats(session: Session) -> dict:
    sensors = list_sensors(session)
    online = [s for s in sensors if s["online"]]
    counts = Counter(s["status"] for s in online)

    def avg(key: str):
        vals = [s[key] for s in online if s[key] is not None]
        return round(sum(vals) / len(vals), 2) if vals else None

    open_q = select(func.count()).select_from(Alert).where(Alert.status != "RESOLVED")
    return {
        "total_sensors": len(sensors), "active_sensors": len(online), "offline_sensors": len(sensors) - len(online),
        "normal": counts.get("NORMAL", 0), "warning": counts.get("WARNING", 0),
        "leak_suspected": counts.get("LEAK_SUSPECTED", 0), "critical": counts.get("CRITICAL", 0),
        "open_alerts": session.scalar(open_q) or 0,
        "open_critical_alerts": session.scalar(open_q.where(Alert.severity == "CRITICAL")) or 0,
        "avg_pressure": avg("pressure"), "avg_flow": avg("flow_rate"), "avg_ph": avg("ph"),
        "events_last_minute": session.scalar(select(func.count()).select_from(Telemetry)
                                             .where(Telemetry.created_at >= utcnow() - timedelta(seconds=60))) or 0,
    }


def pipeline_overview(session: Session) -> List[dict]:
    sensors = list_sensors(session)
    out = []
    for p in session.scalars(select(Pipeline).order_by(Pipeline.pipeline_id)).all():
        mine = [s for s in sensors if s["pipeline_id"] == p.pipeline_id]
        online = [s for s in mine if s["online"]]
        counts = Counter(s["status"] for s in online)
        risks = [s["risk_score"] or 0 for s in online]
        offline_ratio = 1 - (len(online) / len(mine)) if mine else 0
        health = round(max(0.0, 100 - (sum(risks) / len(risks) if risks else 0) - 30 * offline_ratio), 1)
        state = ("CRITICAL" if counts.get("CRITICAL") else "LEAK_SUSPECTED" if counts.get("LEAK_SUSPECTED")
                 else "WARNING" if counts.get("WARNING") or offline_ratio > 0.3 else "NORMAL")
        pv = [s["pressure"] for s in online if s["pressure"] is not None]
        fv = [s["flow_rate"] for s in online if s["flow_rate"] is not None]
        out.append({"pipeline_id": p.pipeline_id, "name": p.name, "zone": p.zone, "sensors": len(mine),
                    "online": len(online), "state": state, "health_score": health,
                    "avg_pressure": round(sum(pv) / len(pv), 1) if pv else None,
                    "avg_flow": round(sum(fv) / len(fv), 1) if fv else None, "status_counts": dict(counts)})
    return out


def history(session: Session, start: datetime, end: datetime, sensor_id: Optional[str] = None,
            pipeline_id: Optional[str] = None) -> dict:
    cols = [Telemetry.event_time, Telemetry.pressure, Telemetry.flow_rate, Telemetry.temperature,
            Telemetry.ph, Telemetry.tank_level, Telemetry.risk_score, Telemetry.status]
    q = select(*cols).where(Telemetry.event_time >= start, Telemetry.event_time <= end)
    aq = select(Alert).where(Alert.created_at >= start, Alert.created_at <= end)
    if sensor_id:
        q, aq = q.where(Telemetry.sensor_id == sensor_id), aq.where(Alert.sensor_id == sensor_id)
    if pipeline_id:
        q, aq = q.where(Telemetry.pipeline_id == pipeline_id), aq.where(Alert.pipeline_id == pipeline_id)
    rows = [tuple(r) for r in session.execute(q.order_by(Telemetry.event_time).limit(400_000)).all()]
    alerts = session.scalars(aq).all()
    result = {"points": len(rows), "series": [], "status_counts": {}, "bucket_seconds": 0,
              "alerts_by_severity": dict(Counter(a.severity for a in alerts)),
              "alerts_by_status": dict(Counter(a.status for a in alerts))}
    if not rows:
        return result
    df = pd.DataFrame(rows, columns=["t", "pressure", "flow_rate", "temperature", "ph", "tank_level", "max_risk", "status"])
    df["t"] = pd.to_datetime(df["t"], utc=True)
    bucket = max(int((end - start).total_seconds() / 120), 2)
    agg = (df.set_index("t").resample(f"{bucket}s")
           .agg({"pressure": "mean", "flow_rate": "mean", "temperature": "mean", "ph": "mean",
                 "tank_level": "mean", "max_risk": "max"}).dropna(how="all").round(2))
    result["bucket_seconds"] = bucket
    result["status_counts"] = {k: int(v) for k, v in df["status"].value_counts().items()}
    result["series"] = [{"t": ts.isoformat(), **{k: (None if pd.isna(v) else float(v)) for k, v in row.items()}}
                        for ts, row in agg.iterrows()]
    return result


def max_telemetry_id(session: Session) -> int:
    return session.scalar(select(func.max(Telemetry.id))) or 0
