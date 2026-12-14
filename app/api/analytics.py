from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from app.api.deps import time_range
from app.config import settings
from app.database import get_db
from app.services import repository as repo

router = APIRouter(prefix="/api", tags=["analytics"])


@router.get("/stats")
def stats(db: Session = Depends(get_db)):
    return repo.stats(db)


@router.get("/pipelines")
def pipelines(db: Session = Depends(get_db)):
    return repo.pipeline_overview(db)


@router.get("/analytics/history")
def history(sensor_id: Optional[str] = None, pipeline_id: Optional[str] = None,
            start: Optional[datetime] = None, end: Optional[datetime] = None, db: Session = Depends(get_db)):
    s, e = time_range(start, end)
    if s >= e:
        raise HTTPException(status_code=422, detail="start must be earlier than end")
    return repo.history(db, s, e, sensor_id, pipeline_id)


@router.get("/config/thresholds")
def thresholds():
    return settings.thresholds.__dict__ | {"alert_cooldown_seconds": settings.alert_cooldown,
                                           "sensor_timeout_seconds": settings.sensor_timeout}
