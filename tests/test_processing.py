import pytest
from pydantic import ValidationError

from app.consumers.processing_consumer import ProcessingConsumer
from app.config import settings
from app.kafka.client import bus
from app.services.processing import DuplicateEvent, EventProcessor
from tests.conftest import good_event


def test_normalisation_and_derived_metrics():
    out = EventProcessor().process(good_event(sensor_id="s002", pressure=58.123456, flow_rate=50))
    assert out["sensor_id"] == "S002" and out["pressure"] == 58.12
    assert out["data_quality"] == "OK" and out["processed_at"]
    assert out["derived"]["pressure_flow_ratio"] == round(58.12 / 50, 3)
    assert set(out["derived"]) >= {"pressure_delta", "flow_delta", "pressure_ma5", "flow_ma5"}


def test_deltas_use_previous_reading_of_same_sensor():
    p = EventProcessor()
    p.process(good_event(pressure=60.0))
    assert p.process(good_event(pressure=45.0))["derived"]["pressure_delta"] == -15.0


def test_missing_values_are_imputed_from_last_known():
    p = EventProcessor()
    p.process(good_event(temperature=27.5))
    out = p.process(good_event(temperature=None))
    assert out["temperature"] == 27.5 and out["imputed_fields"] == ["temperature"] and out["data_quality"] == "IMPUTED"


def test_missing_values_fall_back_to_defaults_for_new_sensor():
    out = EventProcessor().process(good_event(sensor_id="S050", ph=None))
    assert out["ph"] == 7.2


def test_duplicate_event_rejected():
    p, ev = EventProcessor(), good_event()
    p.process(ev)
    with pytest.raises(DuplicateEvent):
        p.process(ev)


@pytest.mark.parametrize("bad", [{"pressure": -5}, {"ph": 15}, {"flow_rate": "abc"}, {"sensor_id": "bad id!"}, {"timestamp": "nope"}])
def test_invalid_events_raise(bad):
    with pytest.raises(ValidationError):
        EventProcessor().process(good_event(**bad))


def test_consumer_routes_valid_invalid_and_duplicates_without_losing_any():
    good, dup = good_event(), good_event()
    for payload in (good, dup, dup, good_event(pressure=-1)):
        bus.publish(settings.topic_raw, payload["sensor_id"], payload)
    bus.publish(settings.topic_raw, "S001", {"garbage": True})
    c = ProcessingConsumer()
    assert c.run_once(timeout_ms=100) == 5
    processed = bus.messages(settings.topic_processed)
    dlq = bus.messages(settings.topic_dlq)
    assert len(processed) == 2                                           # good + first copy of dup
    assert sorted(m.value["error_type"] for m in dlq) == ["DUPLICATE_EVENT", "VALIDATION_ERROR", "VALIDATION_ERROR"]
    assert len(processed) + len(dlq) == 5                                # nothing silently discarded


def test_poison_message_is_retried_then_dead_lettered(monkeypatch):
    c = ProcessingConsumer()
    monkeypatch.setattr(c.processor, "process", lambda raw: (_ for _ in ()).throw(RuntimeError("boom")))
    bus.publish(settings.topic_raw, "S001", good_event())
    c.run_once(timeout_ms=100)
    assert [m.value["error_type"] for m in bus.messages(settings.topic_dlq)] == ["PROCESSING_ERROR"]
