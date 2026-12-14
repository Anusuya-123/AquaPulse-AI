import pytest

from app.config import settings
from app.kafka.client import bus


def test_health(client):
    body = client.get("/api/health").json()
    assert body["status"] == "healthy" and body["database"] == "up" and body["kafka"] == "up"


def test_valid_telemetry_is_published_with_delivery_confirmation(client):
    r = client.post("/api/sensors/telemetry", json={"sensor_id": "S002", "pipeline_id": "P101", "pressure": 12.5,
                                                    "flow_rate": 85.0, "temperature": 29.5, "ph": 7.1})
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "accepted" and body["topic"] == settings.topic_raw and body["offset"] == 0
    msg = bus.messages(settings.topic_raw)[0]
    assert msg.key == "S002" and msg.value["event_id"] == body["event_id"] and msg.value["timestamp"]


@pytest.mark.parametrize("payload", [
    {"sensor_id": "S002", "pipeline_id": "P101", "pressure": -1, "flow_rate": 10},
    {"sensor_id": "S002", "pipeline_id": "P101", "pressure": 50, "flow_rate": 10, "ph": 20},
    {"sensor_id": "S002", "pressure": 50, "flow_rate": 10},
    {"sensor_id": "bad id", "pipeline_id": "P101", "pressure": 50, "flow_rate": 10},
])
def test_invalid_telemetry_returns_422_and_publishes_nothing(client, payload):
    assert client.post("/api/sensors/telemetry", json=payload).status_code == 422
    assert bus.messages(settings.topic_raw) == []


def test_kafka_outage_returns_503(client, monkeypatch):
    from app.kafka import client as kc
    from app.api import telemetry

    class Down:
        def publish(self, *a, **k): raise kc.PublishError("broker down")
    monkeypatch.setattr(telemetry, "get_publisher", lambda: Down())
    r = client.post("/api/sensors/telemetry", json={"sensor_id": "S002", "pipeline_id": "P101", "pressure": 50, "flow_rate": 10})
    assert r.status_code == 503 and "Kafka unavailable" in r.json()["detail"]


def test_sensor_registry(client):
    sensors = client.get("/api/sensors").json()
    assert len(sensors) == 120 and len({s["pipeline_id"] for s in sensors}) == 12
    assert all(s["status"] == "NO_DATA" for s in sensors)
    assert all(s["pipeline_id"] == "P101" for s in client.get("/api/sensors?pipeline_id=P101").json())


def test_simulation_start_stop_and_inject(client):
    started = client.post("/api/simulation/start", json={"interval_seconds": 0.5, "sensor_count": 120}).json()
    assert started["running"] is True
    stopped = client.post("/api/simulation/stop").json()
    assert stopped["running"] is False
    assert len(bus.messages(settings.topic_raw)) >= 100              # one tick of 120 sensors (minus rare failures)
    r = client.post("/api/simulation/inject-anomaly", json={"sensor_id": "S002", "anomaly_type": "leak"})
    assert r.status_code == 200 and r.json()["event"]["pressure"] < 26
    assert client.post("/api/simulation/inject-anomaly", json={"sensor_id": "S999"}).status_code == 404
    assert client.post("/api/simulation/inject-anomaly", json={"anomaly_type": "nonsense"}).status_code == 422


def test_alert_endpoints_404_and_empty(client):
    assert client.get("/api/alerts").json() == []
    assert client.put("/api/alerts/ALT-NOPE/acknowledge").status_code == 404
    assert client.put("/api/alerts/ALT-NOPE/resolve").status_code == 404
    assert client.get("/api/alerts?status=BOGUS").status_code == 422


def test_thresholds_are_exposed(client):
    assert client.get("/api/config/thresholds").json()["pressure_leak"] == 30


def test_websocket_sends_snapshot(client):
    with client.websocket_connect("/ws/live") as ws:
        snap = ws.receive_json()
    assert snap["type"] == "snapshot" and snap["stats"]["total_sensors"] == 120 and len(snap["sensors"]) == 120
