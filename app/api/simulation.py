from fastapi import APIRouter, HTTPException

from app.kafka.client import PublishError
from app.schemas.telemetry import InjectAnomaly, SimulationStart
from app.simulator.engine import get_simulator

router = APIRouter(prefix="/api/simulation", tags=["simulation"])


@router.post("/start")
def start(body: SimulationStart = SimulationStart()):
    return get_simulator().start(body.interval_seconds, body.sensor_count)


@router.post("/stop")
def stop():
    return get_simulator().stop()


@router.get("/status")
def status():
    return get_simulator().status()


@router.post("/inject-anomaly")
def inject(body: InjectAnomaly):
    try:
        return get_simulator().inject(body.sensor_id, body.anomaly_type, body.duration_readings)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=f"Unknown sensor {exc.args[0]}") from exc
    except PublishError as exc:
        raise HTTPException(status_code=503, detail=f"Kafka unavailable: {exc}") from exc
