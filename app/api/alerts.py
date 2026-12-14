from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas.telemetry import ActorBody
from app.services import repository as repo

router = APIRouter(prefix="/api/alerts", tags=["alerts"])


@router.get("")
def list_alerts(status: Optional[str] = Query(default=None, pattern="^(OPEN|ACKNOWLEDGED|RESOLVED)$"),
                severity: Optional[str] = Query(default=None, pattern="^(WARNING|LEAK_SUSPECTED|CRITICAL)$"),
                sensor_id: Optional[str] = None, pipeline_id: Optional[str] = None,
                limit: int = Query(default=50, ge=1, le=500), offset: int = Query(default=0, ge=0),
                db: Session = Depends(get_db)):
    return repo.list_alerts(db, status, severity, sensor_id, pipeline_id, limit, offset)


def _transition(fn, alert_id, *args):
    try:
        result = fn(*args)
    except repo.AlertStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=404, detail=f"Alert {alert_id} not found")
    return result


@router.put("/{alert_id}/acknowledge")
def acknowledge(alert_id: str, body: ActorBody = ActorBody(), db: Session = Depends(get_db)):
    return _transition(repo.acknowledge_alert, alert_id, db, alert_id, body.user)


@router.put("/{alert_id}/resolve")
def resolve(alert_id: str, body: ActorBody = ActorBody(), db: Session = Depends(get_db)):
    return _transition(repo.resolve_alert, alert_id, db, alert_id, body.user, body.note)
