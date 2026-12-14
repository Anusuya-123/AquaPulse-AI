from app.detection import AnomalyDetector, get_detector
from app.detection.dataset import generate_training_data

NORMAL = dict(pressure=58, flow_rate=55, temperature=24, ph=7.2, tank_level=70)


def test_training_data_is_reproducible():
    assert generate_training_data(seed=1).equals(generate_training_data(seed=1))
    assert not generate_training_data(seed=1).equals(generate_training_data(seed=2))


def test_model_is_reproducible():
    a, b = AnomalyDetector(seed=42), AnomalyDetector(seed=42)
    assert a.ml_score(NORMAL) == b.ml_score(NORMAL)


def test_normal_reading():
    r = get_detector().detect(NORMAL)
    assert r["status"] == "NORMAL" and r["risk_score"] < 20 and r["reasons"] == []


def test_spec_example_is_leak_suspected():
    r = get_detector().detect(dict(pressure=12.5, flow_rate=85.0, temperature=29.5, ph=7.1, tank_level=70))
    assert r["status"] == "LEAK_SUSPECTED"
    assert 70 <= r["risk_score"] <= 100
    assert "pressure" in r["reason"].lower()
    assert "not proof" in r["disclaimer"]          # never claims the leak is physically proven


def test_flow_surge_is_warning():
    assert get_detector().detect({**NORMAL, "flow_rate": 120})["status"] == "WARNING"


def test_extreme_ph_is_critical():
    r = get_detector().detect({**NORMAL, "ph": 4.9})
    assert r["status"] == "CRITICAL" and r["risk_score"] >= 90


def test_leak_with_empty_tank_is_critical():
    r = get_detector().detect(dict(pressure=20, flow_rate=110, temperature=24, ph=7.2, tank_level=12))
    assert r["status"] == "CRITICAL"


def test_risk_score_bounds_and_missing_values():
    for p in (0, 5, 20, 45, 70, 120):
        r = get_detector().detect({**NORMAL, "pressure": p, "temperature": None})
        assert 0 <= r["risk_score"] <= 100
