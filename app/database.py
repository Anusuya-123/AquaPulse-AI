"""SQLAlchemy engine/session management with connection pooling and a startup wait."""
import time
from contextlib import contextmanager
from typing import Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.config import settings
from app.utils.logging import get_logger

logger = get_logger(__name__)


class Base(DeclarativeBase):
    pass


_kwargs: dict = {"pool_pre_ping": True}
if settings.database_url.startswith("sqlite"):
    _kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
else:
    _kwargs.update(pool_size=10, max_overflow=10, pool_recycle=1800)

engine = create_engine(settings.database_url, **_kwargs)
SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@contextmanager
def session_scope() -> Iterator[Session]:
    """Transactional scope for scripts and consumers."""
    session = SessionLocal()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_db() -> Iterator[Session]:
    """FastAPI dependency."""
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


def wait_for_db(retries: int = 30, delay: float = 2.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return
        except Exception as exc:
            logger.warning("database not ready (%s/%s): %s", attempt, retries, exc.__class__.__name__)
            time.sleep(delay)
    raise RuntimeError("Database is unreachable. Is the postgres container running? (docker compose ps)")


def init_db() -> None:
    """Create all tables (idempotent) and seed the sensor registry."""
    from app import models  # noqa: F401  (registers tables)
    from app.services.seed import seed_registry

    wait_for_db()
    Base.metadata.create_all(engine)
    with session_scope() as session:
        created = seed_registry(session, settings.sensor_count)
    if created:
        logger.info("seeded sensor registry: %s new sensors", created)
