"""IoT sensor simulator: realistic readings, natural anomalies, failures, duplicates and bad data."""
import math
import random
import threading
import time
import uuid
from typing import Dict, List, Optional

from app.config import settings
from app.kafka.client import PublishError, get_publisher
from app.simulator.registry import build_registry
from app.utils.logging import get_logger, log
from app.utils.timeutils import iso, utcnow

logger = get_logger(__name__)

ANOMALY_TYPES = ("pressure_drop", "flow_surge", "ph_abnormal", "low_tank", "leak")
_NATURAL_WEIGHTS = [("pressure_drop", 25), ("flow_surge", 25), ("ph_abnormal", 20), ("low_tank", 10), ("leak", 20)]

ANOMALY_RATE = 0.0015        # per sensor per tick
FAILURE_RATE = 0.0004        # sensor goes silent (tests failure detection)
MISSING_VALUE_RATE = 0.004   # temperature omitted (tests imputation)
INVALID_RATE = 0.001         # physically impossible value (tests dead-letter queue)
DUPLICATE_RATE = 0.002       # same event re-sent (tests duplicate prevention)


def apply_anomaly(kind: str, reading: dict, base_pressure: float, rng: random.Random) -> dict:
    if kind == "pressure_drop":
        reading["pressure"] = round(rng.uniform(22, 38), 2)
    elif kind == "flow_surge":
        reading["flow_rate"] = round(rng.uniform(98, 140), 2)
        reading["pressure"] = round(base_pressure - rng.uniform(0, 8), 2)
    elif kind == "ph_abnormal":
        reading["ph"] = round(rng.choice([rng.uniform(4.8, 6.2), rng.uniform(8.8, 10.0)]), 2)
    elif kind == "low_tank":
        reading["tank_level"] = round(rng.uniform(3, 18), 2)
    elif kind == "leak":
        reading["pressure"] = round(rng.uniform(8, 25), 2)
        reading["flow_rate"] = round(rng.uniform(95, 130), 2)
        reading["tank_level"] = round(max(0.0, reading["tank_level"] - rng.uniform(8, 20)), 2)
    else:
        raise ValueError(f"unknown anomaly type: {kind}")
    return reading


class SensorSimulator:
    def __init__(self, publisher=None, seed: Optional[int] = None) -> None:
        self._publisher = publisher
        self._rng = random.Random(seed)
        self._lock = threading.RLock()
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self.interval = settings.sim_interval
        self.sensor_count = settings.sensor_count
        self.ticks = 0
        self.events_sent = 0
        self.errors = 0
        self.started_at: Optional[str] = None
        self._state: Dict[str, dict] = {}
        self._active: Dict[str, List] = {}   # sensor_id -> [anomaly_type, remaining_readings]
        self._last_event: Dict[str, dict] = {}

    @property
    def publisher(self):
        return self._publisher or get_publisher()

    # ---- state -------------------------------------------------------------------------
    def _sensors(self) -> List[dict]:
        return build_registry(self.sensor_count)["sensors"]

    def _ensure_state(self) -> None:
        for s in self._sensors():
            self._state.setdefault(s["sensor_id"], {
                "base_p": self._rng.uniform(52, 65), "base_f": self._rng.uniform(45, 65),
                "tank": self._rng.uniform(55, 85), "down": 0, "phase": self._rng.uniform(0, 6.28),
            })

    def status(self) -> dict:
        with self._lock:
            return {
                "running": bool(self._thread and self._thread.is_alive()),
                "interval_seconds": self.interval, "sensor_count": self.sensor_count,
                "ticks": self.ticks, "events_sent": self.events_sent, "errors": self.errors,
                "started_at": self.started_at,
                "active_injections": {k: {"type": v[0], "remaining": v[1]} for k, v in self._active.items()},
                "silent_sensors": [k for k, v in self._state.items() if v["down"] > 0],
            }

    # ---- reading generation ------------------------------------------------------------
    def build_reading(self, sensor: dict, anomaly: Optional[str] = None) -> dict:
        st, rng = self._state[sensor["sensor_id"]], self._rng
        st["tank"] = min(92.0, max(40.0, st["tank"] + rng.gauss(0, 0.3)))
        daily = math.sin(time.time() / 600 + st["phase"])
        reading = {
            "event_id": str(uuid.uuid4()), "sensor_id": sensor["sensor_id"],
            "pipeline_id": sensor["pipeline_id"], "zone": sensor["zone"],
            "timestamp": iso(utcnow()),
            "flow_rate": round(max(0.0, rng.gauss(st["base_f"] + 2 * daily, 2.5)), 2),
            "pressure": round(rng.gauss(st["base_p"] - 1.5 * daily, 1.5), 2),
            "temperature": round(rng.gauss(24 + daily, 0.5), 2),
            "tank_level": round(st["tank"], 2),
            "ph": round(rng.gauss(7.2, 0.08), 2),
            "source": "simulator",
        }
        if anomaly:
            apply_anomaly(anomaly, reading, st["base_p"], rng)
        return reading

    def _natural_anomaly(self, sid: str) -> None:
        if sid not in self._active and self._rng.random() < ANOMALY_RATE:
            kinds, weights = zip(*_NATURAL_WEIGHTS)
            self._active[sid] = [self._rng.choices(kinds, weights)[0], self._rng.randint(1, 4)]

    def _emit(self, reading: dict) -> None:
        r = self._rng.random()
        if r < MISSING_VALUE_RATE:
            reading["temperature"] = None
        elif r < MISSING_VALUE_RATE + INVALID_RATE:
            reading["pressure"] = -round(self._rng.uniform(1, 40), 2)
        self.publisher.publish(settings.topic_raw, reading["sensor_id"], reading, wait=False)
        self.events_sent += 1
        self._last_event[reading["sensor_id"]] = reading
        if self._rng.random() < DUPLICATE_RATE:
            self.publisher.publish(settings.topic_raw, reading["sensor_id"], reading, wait=False)

    # ---- one tick ----------------------------------------------------------------------
    def tick(self) -> int:
        sent = 0
        with self._lock:
            self._ensure_state()
            for sensor in self._sensors():
                sid, st = sensor["sensor_id"], self._state[sensor["sensor_id"]]
                if st["down"] > 0:
                    st["down"] -= 1
                    continue
                if self._rng.random() < FAILURE_RATE:
                    st["down"] = self._rng.randint(15, 30)
                    log(logger, 30, "sensor went silent (simulated failure)", sensor_id=sid, ticks=st["down"])
                    continue
                self._natural_anomaly(sid)
                kind = None
                if sid in self._active:
                    kind = self._active[sid][0]
                    self._active[sid][1] -= 1
                    if self._active[sid][1] <= 0:
                        del self._active[sid]
                self._emit(self.build_reading(sensor, kind))
                sent += 1
            self.ticks += 1
        self.publisher.flush()
        return sent

    # ---- lifecycle ---------------------------------------------------------------------
    def start(self, interval: Optional[float] = None, sensor_count: Optional[int] = None) -> dict:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return self.status()
            self.interval = interval or settings.sim_interval
            self.sensor_count = sensor_count or settings.sensor_count
            self._stop.clear()
            self.started_at = iso(utcnow())
            self._thread = threading.Thread(target=self._loop, name="sensor-simulator", daemon=True)
            self._thread.start()
        log(logger, 20, "simulator started", interval=self.interval, sensors=self.sensor_count)
        return self.status()

    def stop(self) -> dict:
        self._stop.set()
        t = self._thread
        if t and t.is_alive():
            t.join(timeout=self.interval + 5)
        log(logger, 20, "simulator stopped", events_sent=self.events_sent)
        return self.status()

    def _loop(self) -> None:
        while not self._stop.is_set():
            began = time.monotonic()
            try:
                self.tick()
            except PublishError as exc:
                self.errors += 1
                log(logger, 40, "simulator publish error", error=str(exc))
            except Exception:  # keep simulating even if one tick fails
                self.errors += 1
                logger.exception("simulator tick failed")
            self._stop.wait(max(0.0, self.interval - (time.monotonic() - began)))

    # ---- manual anomalies --------------------------------------------------------------
    def inject(self, sensor_id: Optional[str], anomaly_type: str, duration: int = 4) -> dict:
        with self._lock:
            self._ensure_state()
            sensors = {s["sensor_id"]: s for s in self._sensors()}
            if sensor_id is None:
                sensor_id = self._rng.choice(list(sensors))
            if sensor_id not in sensors:
                raise KeyError(sensor_id)
            reading = self.build_reading(sensors[sensor_id], anomaly_type)
            reading["source"] = "manual-injection"
            if duration > 1:
                self._active[sensor_id] = [anomaly_type, duration - 1]
            self._state[sensor_id]["down"] = 0
        ack = self.publisher.publish(settings.topic_raw, sensor_id, reading, wait=True)
        self.events_sent += 1
        return {"event": reading, "delivery": ack, "continues_for_readings": max(0, duration - 1)}


_simulator: Optional[SensorSimulator] = None
_sim_lock = threading.Lock()


def get_simulator() -> SensorSimulator:
    global _simulator
    with _sim_lock:
        if _simulator is None:
            _simulator = SensorSimulator()
        return _simulator
