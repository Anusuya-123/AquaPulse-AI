"""ALL-IN-ONE no-Docker demo: API + 3 consumers + in-memory Kafka-compatible bus + SQLite, in one process.
Useful to look at the dashboard before setting up Docker. The real project path uses Kafka + PostgreSQL.
Run: python -m scripts.run_local_demo"""
import os
import threading

os.environ.setdefault("KAFKA_BACKEND", "memory")
os.environ.setdefault("DATABASE_URL", "sqlite:///./aquapulse_demo.db")

import uvicorn  # noqa: E402

from app.consumers.alert_consumer import AlertConsumer  # noqa: E402
from app.consumers.anomaly_consumer import AnomalyConsumer  # noqa: E402
from app.consumers.processing_consumer import ProcessingConsumer  # noqa: E402
from app.database import init_db  # noqa: E402

if __name__ == "__main__":
    init_db()
    consumers = [cls() for cls in (ProcessingConsumer, AnomalyConsumer, AlertConsumer)]
    threads = [threading.Thread(target=c.run, name=c.name) for c in consumers]
    for t in threads:
        t.start()
    print("Open http://localhost:8000  (then press 'Start simulation'). Ctrl+C to stop.")
    try:
        uvicorn.run("app.main:app", host="0.0.0.0", port=8000, log_level="warning")
    finally:                       # graceful shutdown: let every consumer flush and commit
        for c in consumers:
            c.stop_event.set()
        for t in threads:
            t.join(timeout=10)
