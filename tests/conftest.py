import os
import tempfile

# Must be set BEFORE the app is imported: tests run on the in-memory Kafka bus and a throw-away SQLite DB.
_TMP = tempfile.mkdtemp(prefix="aquapulse-test-")
os.environ["KAFKA_BACKEND"] = "memory"
os.environ["DATABASE_URL"] = f"sqlite:///{_TMP}/test.db"
os.environ["ENABLE_BROADCASTER"] = "false"
os.environ["RETRY_BACKOFF_SECONDS"] = "0.01"

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.database import Base, engine, session_scope  # noqa: E402
from app.kafka.client import bus  # noqa: E402
from app.services.seed import seed_registry  # noqa: E402


@pytest.fixture(autouse=True)
def clean_state():
    """Fresh schema, seeded sensors and an empty bus for every test."""
    from app import models  # noqa: F401
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with session_scope() as s:
        seed_registry(s, 120)
    bus.reset()
    yield


@pytest.fixture()
def client():
    from app.main import app
    with TestClient(app) as c:
        yield c


def good_event(**over):
    import uuid
    from app.utils.timeutils import iso, utcnow
    ev = {"event_id": str(uuid.uuid4()), "sensor_id": "S002", "pipeline_id": "P101", "zone": "North Zone",
          "timestamp": iso(utcnow()), "flow_rate": 55.0, "pressure": 58.0, "temperature": 24.0, "ph": 7.2, "tank_level": 70.0}
    ev.update(over)
    return ev
