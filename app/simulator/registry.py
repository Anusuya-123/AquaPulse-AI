"""Deterministic sensor/pipeline registry (same IDs every run)."""
from functools import lru_cache
from typing import Dict, List

ZONES = ["North Zone", "South Zone", "East Zone", "West Zone", "Central Zone", "Coastal Zone"]
SENSORS_PER_PIPELINE = 10


@lru_cache(maxsize=8)
def build_registry(sensor_count: int = 120) -> Dict[str, List[dict]]:
    pipelines: List[dict] = []
    sensors: List[dict] = []
    n_pipes = -(-sensor_count // SENSORS_PER_PIPELINE)
    for p in range(n_pipes):
        zone = ZONES[(p // 2) % len(ZONES)]
        pid = f"P{101 + p}"
        pipelines.append({"pipeline_id": pid, "name": f"{zone.split()[0]} Trunk Main {chr(65 + p % 2)}", "zone": zone})
    for i in range(sensor_count):
        p = pipelines[i // SENSORS_PER_PIPELINE]
        row, col = divmod(i, 12)
        sensors.append({
            "sensor_id": f"S{i + 1:03d}", "pipeline_id": p["pipeline_id"], "zone": p["zone"],
            "latitude": round(12.90 + row * 0.012 + (i % 3) * 0.002, 5),
            "longitude": round(80.10 + col * 0.015 + (i % 5) * 0.001, 5),
        })
    return {"pipelines": pipelines, "sensors": sensors}


def sensor_index(sensor_count: int = 120) -> Dict[str, dict]:
    return {s["sensor_id"]: s for s in build_registry(sensor_count)["sensors"]}
