import asyncio
from typing import Optional, Set

from fastapi import WebSocket

from app.config import settings
from app.database import session_scope
from app.models import Alert, Telemetry
from app.services import repository as repo
from app.simulator.engine import get_simulator
from app.utils.logging import get_logger
from app.utils.timeutils import iso, utcnow
from sqlalchemy import func, select

logger = get_logger(__name__)


class ConnectionManager:
    def __init__(self) -> None:
        self.clients: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.clients.discard(ws)

    async def broadcast(self, message: dict) -> None:
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


def alerts_version(session) -> str:
    n, c, a, r = session.execute(select(func.count(Alert.alert_id), func.max(Alert.created_at),
                                        func.max(Alert.acknowledged_at), func.max(Alert.resolved_at))).one()
    return f"{n}|{c}|{a}|{r}"


def build_snapshot() -> dict:
    with session_scope() as s:
        return {"type": "snapshot", "server_time": iso(utcnow()), "stats": repo.stats(s),
                "sensors": repo.list_sensors(s), "alerts_version": alerts_version(s),
                "simulator": get_simulator().status()}


def build_update(last_id: Optional[int]) -> dict:
    """Collect everything that changed since the last push. `_last_id` is for the broadcaster only."""
    with session_scope() as s:
        if last_id is None:
            last_id = repo.max_telemetry_id(s)
        rows = s.scalars(select(Telemetry).where(Telemetry.id > last_id).order_by(Telemetry.id).limit(2000)).all()
        latest = {}
        for t in rows:
            latest[t.sensor_id] = repo.telemetry_to_reading(t)
        new_last = rows[-1].id if rows else last_id
        return {"type": "update", "server_time": iso(utcnow()), "new_rows": len(rows), "readings": list(latest.values()),
                "stats": repo.stats(s), "alerts_version": alerts_version(s), "simulator": get_simulator().status(),
                "_last_id": new_last}


async def broadcaster() -> None:
    """Polls the database once per interval and pushes deltas to every connected dashboard."""
    last_id: Optional[int] = None
    while True:
        await asyncio.sleep(settings.ws_push_interval)
        if not manager.clients:
            last_id = None                      # nobody listening: don't build a backlog
            continue
        try:
            payload = await asyncio.to_thread(build_update, last_id)
            last_id = payload.pop("_last_id")
            await manager.broadcast(payload)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("broadcast failed")
