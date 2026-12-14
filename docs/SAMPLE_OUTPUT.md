# Sample output captured from the running application

Everything below was captured by running this code on 14 Dec 2026 in a Linux sandbox that has **no Docker**, so Kafka was replaced by the project's in-process bus (`KAFKA_BACKEND=memory`) and PostgreSQL by SQLite. The producer, simulator, three consumers, detector, repository, API and WebSocket code paths are the same ones used with real Kafka/PostgreSQL. Nothing here is typed by hand. Outputs that only a real broker can produce (`docker compose ps`, `create_topics`) are not included; the README describes what to expect.

## 1. Producer: POST /api/sensors/telemetry (the example event from the brief)
```json
{
    "status": "accepted",
    "event_id": "6fcb41eb-22b4-4690-b6fa-65b04a6a4633",
    "topic": "water-telemetry-raw",
    "partition": 1,
    "offset": 361
}
```

## 2. Messages on each Kafka topic (same event, real consumers)
```
### water-telemetry-raw  [partition 1 offset 0 key S002]
{
  "event_id": "demo-0001-example",
  "sensor_id": "S002",
  "pipeline_id": "P101",
  "zone": "North Zone",
  "timestamp": "2026-12-14T08:55:56.692+00:00",
  "pressure": 12.5,
  "flow_rate": 85.0,
  "temperature": 29.5,
  "ph": 7.1,
  "tank_level": 70.0
}
### water-telemetry-processed  [partition 1 offset 0 key S002]
{
  "event_id": "demo-0001-example",
  "sensor_id": "S002",
  "pipeline_id": "P101",
  "zone": "North Zone",
  "event_time": "2026-12-14T08:55:56.692+00:00",
  "processed_at": "2026-12-14T08:55:56.892+00:00",
  "pressure": 12.5,
  "flow_rate": 85.0,
  "temperature": 29.5,
  "ph": 7.1,
  "tank_level": 70.0,
  "imputed_fields": [],
  "data_quality": "OK",
  "derived": {
    "pressure_flow_ratio": 0.147,
    "pressure_delta": 0.0,
    "flow_delta": 0.0,
    "pressure_ma5": 12.5,
    "flow_ma5": 85.0
  },
  "ingest_latency_ms": 200.9
}
### water-leakage-alerts  [partition 1 offset 0 key S002]
{
  "event_id": "demo-0001-example",
  "sensor_id": "S002",
  "status": "LEAK_SUSPECTED",
  "risk_score": 86,
  "reason": "Pressure critically low (12.5 PSI, limit 15)",
  "reasons": [
    "Pressure critically low (12.5 PSI, limit 15)",
    "Elevated flow rate (85.0 L/min >= 80)",
    "Abnormal pressure and flow-rate pattern (low pressure with high flow)",
    "Isolation Forest also flags the reading as an outlier (score -0.0552)"
  ]
}
### water-dead-letter  [partition 0 offset 0]
{
  "original_topic": "water-telemetry-raw",
  "offset": 1,
  "key": "S010",
  "error_type": "VALIDATION_ERROR",
  "error": "pressure: Input should be greater than or equal to 0",
  "consumer": "processing-consumer"
}
### water-dead-letter  [partition 1 offset 1]
{
  "original_topic": "water-telemetry-raw",
  "offset": 2,
  "key": "S002",
  "error_type": "DUPLICATE_EVENT",
  "error": "duplicate event_id demo-0001-example",
  "consumer": "processing-consumer"
}
```

## 3. Detection output stored for that event (GET /api/alerts?sensor_id=S002)
```json
{
  "alert_id": "ALT-337F512F2A9E",
  "sensor_id": "S002",
  "pipeline_id": "P101",
  "severity": "LEAK_SUSPECTED",
  "status": "OPEN",
  "risk_score": 86.0,
  "reasons": [
    "Pressure critically low (12.5 PSI, limit 15)",
    "Elevated flow rate (85.0 L/min >= 80)",
    "Abnormal pressure and flow-rate pattern (low pressure with high flow)",
    "Isolation Forest also flags the reading as an outlier (score -0.0558)"
  ],
  "created_at": "2026-12-14T08:54:45.159+00:00"
}
```

## 4. Structured consumer logs for the same event
```
{"ts": "2026-12-14T08:54:45.133+00:00", "level": "INFO", "logger": "anomaly-consumer", "msg": "anomaly detected", "sensor_id": "S002", "status": "LEAK_SUSPECTED", "risk_score": 86, "reason": "Pressure critically low (12.5 PSI, limit 15)"}
{"ts": "2026-12-14T08:54:45.178+00:00", "level": "INFO", "logger": "alert-consumer", "msg": "alert created", "alert_id": "ALT-337F512F2A9E", "sensor_id": "S002", "severity": "LEAK_SUSPECTED", "risk_score": 86}
```

## 5. Alert lifecycle: acknowledge then resolve
```json
{
  "alert_id": "ALT-337F512F2A9E",
  "status": "ACKNOWLEDGED",
  "acknowledged_by": "asha",
  "acknowledged_at": "2026-12-14T08:54:55.253+00:00",
  "resolved_by": null,
  "resolved_at": null,
  "resolution_note": null
}
{
  "alert_id": "ALT-337F512F2A9E",
  "status": "RESOLVED",
  "acknowledged_by": "asha",
  "acknowledged_at": "2026-12-14T08:54:55.253+00:00",
  "resolved_by": "asha",
  "resolved_at": "2026-12-14T08:54:55.264+00:00",
  "resolution_note": "Valve replaced"
}
```

## 6. Dashboard statistics, health and WebSocket
```json
{"total_sensors":120,"active_sensors":120,"offline_sensors":0,"normal":120,"warning":0,"leak_suspected":0,"critical":0,"open_alerts":4,"open_critical_alerts":0,"avg_pressure":58.49,"avg_flow":54.77,"avg_ph":7.2,"events_last_minute":962}
{"status":"healthy","database":"up","kafka":"up","kafka_backend":"memory","simulator_running":true,"time":"2026-12-14T08:54:55.366+00:00"}```
```
snapshot {'sensors': 120} active_sensors: 120 avg_pressure: 58.3 open_alerts: 4
update {'new_rows': 0, 'readings': 0} active_sensors: 120 avg_pressure: 58.29 open_alerts: 4
update {'new_rows': 119, 'readings': 119} active_sensors: 120 avg_pressure: 58.23 open_alerts: 4
```

## 7. Database contents after a run (24 h of generated history + 1 minute of live simulation)
```
pipelines       12
sensors         120
telemetry       18242
anomaly_events  144
alerts          75

alerts for S002:
('ALT-337F512F2A9E', 'S002', 'LEAK_SUSPECTED', 'RESOLVED', 86.0, 'asha', 'Valve replaced')
status distribution of telemetry: {'CRITICAL': 20, 'LEAK_SUSPECTED': 29, 'NORMAL': 18098, 'WARNING': 95}
```

## 8. Dead-letter queue activity during the live run
```
{'DUPLICATE_EVENT': 1}
```

## 9. Pytest

```
cachedir: .pytest_cache
rootdir: /home/claude/AquaPulse-AI
configfile: pytest.ini
testpaths: tests
plugins: anyio-4.16.0
collecting ... collected 43 items

tests/test_api.py::test_health PASSED                                    [  2%]
tests/test_api.py::test_valid_telemetry_is_published_with_delivery_confirmation PASSED [  4%]
tests/test_api.py::test_invalid_telemetry_returns_422_and_publishes_nothing[payload0] PASSED [  6%]
tests/test_api.py::test_invalid_telemetry_returns_422_and_publishes_nothing[payload1] PASSED [  9%]
tests/test_api.py::test_invalid_telemetry_returns_422_and_publishes_nothing[payload2] PASSED [ 11%]
tests/test_api.py::test_invalid_telemetry_returns_422_and_publishes_nothing[payload3] PASSED [ 13%]
tests/test_api.py::test_kafka_outage_returns_503 PASSED                  [ 16%]
tests/test_api.py::test_sensor_registry PASSED                           [ 18%]
tests/test_api.py::test_simulation_start_stop_and_inject PASSED          [ 20%]
tests/test_api.py::test_alert_endpoints_404_and_empty PASSED             [ 23%]
tests/test_api.py::test_thresholds_are_exposed PASSED                    [ 25%]
tests/test_api.py::test_websocket_sends_snapshot PASSED                  [ 27%]
tests/test_detection.py::test_training_data_is_reproducible PASSED       [ 30%]
tests/test_detection.py::test_model_is_reproducible PASSED               [ 32%]
tests/test_detection.py::test_normal_reading PASSED                      [ 34%]
tests/test_detection.py::test_spec_example_is_leak_suspected PASSED      [ 37%]
tests/test_detection.py::test_flow_surge_is_warning PASSED               [ 39%]
tests/test_detection.py::test_extreme_ph_is_critical PASSED              [ 41%]
tests/test_detection.py::test_leak_with_empty_tank_is_critical PASSED    [ 44%]
tests/test_detection.py::test_risk_score_bounds_and_missing_values PASSED [ 46%]
tests/test_kafka_integration.py::test_real_kafka_publish_and_consume_roundtrip SKIPPED [ 48%]
tests/test_pipeline.py::test_leak_flows_to_alert_and_dashboard_api PASSED [ 51%]
tests/test_pipeline.py::test_acknowledge_then_resolve_lifecycle PASSED   [ 53%]
tests/test_pipeline.py::test_same_event_never_creates_two_alerts PASSED  [ 55%]
tests/test_pipeline.py::test_duplicate_raw_event_is_stored_once PASSED   [ 58%]
tests/test_pipeline.py::test_cooldown_suppresses_repeat_alerts_but_escalation_opens_new PASSED [ 60%]
tests/test_pipeline.py::test_normal_readings_are_stored_without_alerts PASSED [ 62%]
tests/test_pipeline.py::test_unknown_sensor_is_auto_registered PASSED    [ 65%]
tests/test_pipeline.py::test_history_and_websocket_update PASSED         [ 67%]
tests/test_pipeline.py::test_sensor_failure_detection PASSED             [ 69%]
tests/test_pipeline.py::test_alert_listing_filters PASSED                [ 72%]
tests/test_processing.py::test_normalisation_and_derived_metrics PASSED  [ 74%]
tests/test_processing.py::test_deltas_use_previous_reading_of_same_sensor PASSED [ 76%]
tests/test_processing.py::test_missing_values_are_imputed_from_last_known PASSED [ 79%]
tests/test_processing.py::test_missing_values_fall_back_to_defaults_for_new_sensor PASSED [ 81%]
tests/test_processing.py::test_duplicate_event_rejected PASSED           [ 83%]
tests/test_processing.py::test_invalid_events_raise[bad0] PASSED         [ 86%]
tests/test_processing.py::test_invalid_events_raise[bad1] PASSED         [ 88%]
tests/test_processing.py::test_invalid_events_raise[bad2] PASSED         [ 90%]
tests/test_processing.py::test_invalid_events_raise[bad3] PASSED         [ 93%]
tests/test_processing.py::test_invalid_events_raise[bad4] PASSED         [ 95%]
tests/test_processing.py::test_consumer_routes_valid_invalid_and_duplicates_without_losing_any PASSED [ 97%]
tests/test_processing.py::test_poison_message_is_retried_then_dead_lettered PASSED [100%]

======================== 42 passed, 1 skipped in 4.99s =========================
```
