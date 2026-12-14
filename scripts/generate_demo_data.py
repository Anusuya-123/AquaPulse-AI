"""Backfill realistic history so the analytics charts have data on first launch.
Run: python -m scripts.generate_demo_data --hours 24 --step-minutes 5"""
import argparse
import random
from datetime import timedelta

from app.database import init_db, session_scope
from app.detection import get_detector
from app.services import repository as repo
from app.simulator.engine import ANOMALY_TYPES, SensorSimulator
from app.simulator.registry import build_registry
from app.utils.timeutils import iso, utcnow
from sqlalchemy import update
from app.models import Alert


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--step-minutes", type=int, default=5)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    init_db()
    rng = random.Random(a.seed)
    sim, det = SensorSimulator(seed=a.seed), get_detector()
    sim._ensure_state()
    sensors = build_registry(sim.sensor_count)["sensors"]
    now = utcnow()
    steps = a.hours * 60 // a.step_minutes
    batch, anomalies, total = [], [], 0
    active = {}
    for i in range(steps, 0, -1):
        ts = now - timedelta(minutes=i * a.step_minutes)
        for s in sensors:
            sid = s["sensor_id"]
            if sid not in active and rng.random() < 0.004:
                active[sid] = [rng.choice(ANOMALY_TYPES), rng.randint(1, 3)]
            kind = None
            if sid in active:
                kind = active[sid][0]
                active[sid][1] -= 1
                if active[sid][1] <= 0:
                    del active[sid]
            r = sim.build_reading(s, kind)
            res = det.detect(r)
            rec = {**r, "event_time": iso(ts), "processed_at": iso(ts), "created_at": ts,
                   "status": res["status"], "risk_score": res["risk_score"], "ml_score": res["ml_score"]}
            batch.append(rec)
            if res["status"] != "NORMAL":
                anomalies.append((rec, res, ts))
    with session_scope() as session:
        for k in range(0, len(batch), 2000):
            total += len(repo.save_telemetry_batch(session, batch[k:k + 2000], update_sensors=False))
        created = 0
        for rec, res, ts in anomalies:
            ev = {**rec, "reasons": res["reasons"], "explanation": res["explanation"], "detected_at": rec["event_time"],
                  "readings": {k: rec[k] for k in ("pressure", "flow_rate", "temperature", "ph", "tank_level")}}
            if repo.create_alert_from_event(session, ev, cooldown=1800, at=ts):
                created += 1
        # historical alerts older than 2h were handled by operators
        session.execute(update(Alert).where(Alert.created_at < now - timedelta(hours=2), Alert.status != "RESOLVED")
                        .values(status="RESOLVED", resolved_at=now - timedelta(hours=1), resolved_by="demo-seed"))
        session.commit()
    print(f"Inserted {total} historical readings and {created} alerts covering the last {a.hours}h.")


if __name__ == "__main__":
    main()
