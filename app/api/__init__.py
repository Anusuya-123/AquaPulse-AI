from fastapi import APIRouter

from app.api import alerts, analytics, simulation, telemetry

api_router = APIRouter()
for module in (telemetry, simulation, alerts, analytics):
    api_router.include_router(module.router)
