import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

from app.api import api_router
from app.config import settings
from app.database import engine, init_db
from app.kafka.client import get_publisher
from app.simulator.engine import get_simulator
from app.utils.logging import configure_logging, get_logger
from app.websocket.manager import broadcaster, build_snapshot, manager

configure_logging()
logger = get_logger("aquapulse.api")
FRONTEND = Path(__file__).resolve().parent.parent / "frontend"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await asyncio.to_thread(init_db)
    task = asyncio.create_task(broadcaster()) if settings.enable_broadcaster else None
    logger.info("AquaPulse API ready (kafka backend=%s)", settings.kafka_backend)
    yield
    logger.info("shutting down: stopping simulator, closing Kafka producer and DB pool")
    if task:
        task.cancel()
    await asyncio.to_thread(get_simulator().stop)
    await asyncio.to_thread(get_publisher().close)
    engine.dispose()


app = FastAPI(title="AquaPulse AI", version="1.0.0",
              description="Real-time smart water pipeline monitoring, leakage detection and alerting.",
              lifespan=lifespan)
app.include_router(api_router)


@app.websocket("/ws/live")
async def live(ws: WebSocket):
    await manager.connect(ws)
    try:
        await ws.send_json(await asyncio.to_thread(build_snapshot))
        while True:
            await ws.receive_text()          # keeps the socket open; clients may send pings
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(ws)


app.mount("/", StaticFiles(directory=FRONTEND, html=True), name="frontend")
