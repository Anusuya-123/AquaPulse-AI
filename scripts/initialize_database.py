"""Create all tables and seed pipelines/sensors (idempotent).   Run: python -m scripts.initialize_database"""
from sqlalchemy import func, select

from app.database import init_db, session_scope
from app.models import Alert, AnomalyEvent, Pipeline, Sensor, Telemetry


def main() -> None:
    init_db()
    with session_scope() as s:
        for model in (Pipeline, Sensor, Telemetry, AnomalyEvent, Alert):
            print(f"{model.__tablename__:<15} rows={s.scalar(select(func.count()).select_from(model))}")
    print("Database ready.")


if __name__ == "__main__":
    main()
