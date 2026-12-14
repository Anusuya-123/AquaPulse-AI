"""End-to-end through every stage (API -> raw -> processing -> processed -> anomaly -> alerts -> DB -> API/WebSocket)."""
from app.config import settings
from app.consumers.alert_consumer import AlertConsumer
from app.consumers.anomaly_consumer import AnomalyConsumer
from app.consumers.processing_consumer import ProcessingConsumer
from app.database import session_scope
from app.kafka.client import bus
from app.models import Alert, AnomalyEvent, Telemetry
from app.services import repository as repo
from app.websocket.manager import build_update
from sqlalchemy import func, select

LEAK = {"sensor_id": "S002", "pipeline_id": "P101", "pressure": 12.5, "flow_rate": 85.0, "temperature": 29.5, "ph": 7.1}


def run_all():
    ProcessingConsumer().run_once(100)
    AnomalyConsumer().run_once(100)
    AlertConsumer().run_once(100)


def count(model):
    with session_scope() as s:
        return s.scalar(select(func.count()).select_from(model))


def test_leak_flows_to_alert_and_dashboard_api(client):
    assert client.post("/api/sensors/telemetry", json=LEAK).status_code == 202
    run_all()
    assert len(bus.messages(settings.topic_processed)) == 1
    alert_msg = bus.messages(settings.topic_alerts)[0].value
    assert alert_msg["status"] == "LEAK_SUSPECTED" and alert_msg["risk_score"] >= 70
    assert count(Telemetry) == 1 and count(AnomalyEvent) == 1 and count(Alert) == 1

    alerts = client.get("/api/alerts").json()
    assert alerts[0]["severity"] == "LEAK_SUSPECTED" and alerts[0]["status"] == "OPEN"
    sensor = next(s for s in client.get("/api/sensors").json() if s["sensor_id"] == "S002")
    assert sensor["status"] == "LEAK_SUSPECTED" and sensor["online"] is True
    stats = client.get("/api/stats").json()
    assert stats["active_sensors"] == 1 and stats["leak_suspected"] == 1 and stats["open_alerts"] == 1
    pipe = next(p for p in client.get("/api/pipelines").json() if p["pipeline_id"] == "P101")
    assert pipe["state"] == "LEAK_SUSPECTED"


def test_acknowledge_then_resolve_lifecycle(client):
    client.post("/api/sensors/telemetry", json=LEAK)
    run_all()
    aid = client.get("/api/alerts").json()[0]["alert_id"]
    ack = client.put(f"/api/alerts/{aid}/acknowledge", json={"user": "asha"}).json()
    assert ack["status"] == "ACKNOWLEDGED" and ack["acknowledged_by"] == "asha"
    res = client.put(f"/api/alerts/{aid}/resolve", json={"user": "asha", "note": "valve replaced"}).json()
    assert res["status"] == "RESOLVED" and res["resolution_note"] == "valve replaced"
    assert client.put(f"/api/alerts/{aid}/acknowledge").status_code == 409
    assert client.put(f"/api/alerts/{aid}/resolve").status_code == 409
    assert client.get("/api/alerts?status=RESOLVED").json()[0]["alert_id"] == aid
    assert client.get("/api/stats").json()["open_alerts"] == 0


def test_same_event_never_creates_two_alerts(client):
    client.post("/api/sensors/telemetry", json=LEAK)
    run_all()
    msg = bus.messages(settings.topic_alerts)[0].value
    bus.publish(settings.topic_alerts, "S002", msg)                      # re-delivery of the same alert event
    AlertConsumer().run_once(100)                                        # fresh consumer instance, same group offsets
    assert count(Alert) == 1 and count(AnomalyEvent) == 1


def test_duplicate_raw_event_is_stored_once(client):
    ev = {**LEAK, "event_id": "fixed-event-0001"}
    client.post("/api/sensors/telemetry", json=ev)
    client.post("/api/sensors/telemetry", json=ev)
    run_all()
    assert count(Telemetry) == 1
    assert [m.value["error_type"] for m in bus.messages(settings.topic_dlq)] == ["DUPLICATE_EVENT"]


def test_cooldown_suppresses_repeat_alerts_but_escalation_opens_new(client):
    for _ in range(3):
        client.post("/api/sensors/telemetry", json=LEAK)
    run_all()
    assert count(AnomalyEvent) == 3 and count(Alert) == 1                # 3 events recorded, 1 alert
    client.post("/api/sensors/telemetry", json={**LEAK, "ph": 4.5})      # CRITICAL > LEAK_SUSPECTED
    run_all()
    assert count(Alert) == 2


def test_normal_readings_are_stored_without_alerts(client):
    client.post("/api/sensors/telemetry", json={"sensor_id": "S003", "pipeline_id": "P101", "pressure": 58, "flow_rate": 55,
                                                "temperature": 24, "ph": 7.2, "tank_level": 70})
    run_all()
    assert count(Telemetry) == 1 and count(Alert) == 0 and bus.messages(settings.topic_alerts) == []


def test_unknown_sensor_is_auto_registered(client):
    client.post("/api/sensors/telemetry", json={**LEAK, "sensor_id": "S900", "pipeline_id": "P900"})
    run_all()
    assert any(s["sensor_id"] == "S900" for s in client.get("/api/sensors").json())


def test_history_and_websocket_update(client):
    for p in (58, 57, 59):
        client.post("/api/sensors/telemetry", json={"sensor_id": "S003", "pipeline_id": "P101", "pressure": p, "flow_rate": 55,
                                                    "temperature": 24, "ph": 7.2, "tank_level": 70})
    run_all()
    h = client.get("/api/analytics/history?sensor_id=S003").json()
    assert h["points"] == 3 and h["series"] and h["status_counts"] == {"NORMAL": 3}
    assert client.get("/api/analytics/history?start=2030-01-01T00:00:00Z&end=2029-01-01T00:00:00Z").status_code == 422
    update = build_update(0)
    assert update["new_rows"] == 3 and update["readings"][0]["sensor_id"] == "S003" and update["stats"]["active_sensors"] == 1
    assert build_update(update["_last_id"])["new_rows"] == 0


def test_sensor_failure_detection(client):
    client.post("/api/sensors/telemetry", json=LEAK)
    run_all()
    from datetime import timedelta
    from app.models import Sensor
    from app.utils.timeutils import utcnow
    with session_scope() as s:
        s.get(Sensor, "S002").last_seen_at = utcnow() - timedelta(seconds=settings.sensor_timeout + 5)
        s.commit()
    stats = client.get("/api/stats").json()
    assert stats["active_sensors"] == 0 and stats["offline_sensors"] == 120
    assert next(x for x in client.get("/api/sensors").json() if x["sensor_id"] == "S002")["status"] == "OFFLINE"


def test_alert_listing_filters(client):
    client.post("/api/sensors/telemetry", json=LEAK)
    run_all()
    assert len(client.get("/api/alerts?severity=LEAK_SUSPECTED&sensor_id=S002&pipeline_id=P101").json()) == 1
    assert client.get("/api/alerts?severity=CRITICAL").json() == []
