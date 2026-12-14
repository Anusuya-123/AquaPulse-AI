"""Hybrid anomaly detector: Isolation Forest (statistical) + engineering rules (explainable)."""
from functools import lru_cache
from typing import Dict

import numpy as np
from sklearn.ensemble import IsolationForest

from app.config import Thresholds, settings
from app.detection.dataset import FEATURES, generate_training_data
from app.detection.rules import evaluate_rules

DISCLAIMER = ("Derived from simulated telemetry. This is a leak *suspicion* to be verified by field "
              "inspection, not proof of a physical leak.")
WARNING_MIN_RISK = 20
DEFAULTS = {"temperature": 24.0, "ph": 7.2, "tank_level": 70.0}


class AnomalyDetector:
    def __init__(self, thresholds: Thresholds = None, seed: int = 42) -> None:
        self.t = thresholds or settings.thresholds
        self.seed = seed
        data = generate_training_data(seed=seed)
        self.model = IsolationForest(n_estimators=150, contamination=0.02, random_state=seed)
        self.model.fit(data[FEATURES].to_numpy())

    def ml_score(self, r: dict) -> Dict[str, float]:
        x = np.array([[r[f] for f in FEATURES]], dtype=float)
        decision = float(self.model.decision_function(x)[0])       # < 0 => outlier
        risk = float(np.clip((0.02 - decision) / 0.20, 0, 1) * 100)
        return {"decision": round(decision, 4), "ml_risk": round(risk, 1), "is_outlier": decision < 0}

    def detect(self, reading: dict) -> dict:
        r = {k: reading.get(k) if reading.get(k) is not None else DEFAULTS.get(k) for k in
             ("pressure", "flow_rate", "temperature", "ph", "tank_level")}
        ml = self.ml_score(r)
        rules = evaluate_rules(r, self.t)
        reasons = list(rules.reasons)

        risk = rules.points + 0.3 * ml["ml_risk"]
        if ml["is_outlier"] and not reasons:
            reasons.append("Isolation Forest: this combination of readings is statistically unusual")
        elif ml["is_outlier"]:
            reasons.append(f"Isolation Forest also flags the reading as an outlier (score {ml['decision']})")
        risk = int(round(min(100.0, risk)))

        if rules.critical:
            status, risk = "CRITICAL", max(risk, 90)
        elif rules.leak_pattern:
            status, risk = "LEAK_SUSPECTED", max(risk, 70)
        elif risk >= WARNING_MIN_RISK:
            status, risk = "WARNING", min(risk, 69)
        else:
            status = "NORMAL"
            reasons = []
        explanation = "; ".join(reasons) if reasons else "All readings within expected ranges"
        if status in ("LEAK_SUSPECTED", "CRITICAL"):
            explanation += ". " + DISCLAIMER
        return {
            "status": status, "risk_score": risk, "ml_score": ml["decision"],
            "reasons": reasons, "reason": reasons[0] if reasons else "Normal operation",
            "explanation": explanation, "leak_pattern": rules.leak_pattern,
            "disclaimer": DISCLAIMER if status in ("LEAK_SUSPECTED", "CRITICAL") else None,
        }


@lru_cache(maxsize=1)
def get_detector() -> AnomalyDetector:
    return AnomalyDetector()
