# AquaPulse AI

Real-time smart water pipeline monitoring, leakage detection and predictive alerting, built on an event-driven Kafka pipeline.
120 simulated IoT sensors send pressure, flow, temperature, pH and tank-level readings every 2 seconds. The readings travel through Kafka, are cleaned, scored by an Isolation Forest combined with engineering rules, stored in PostgreSQL and shown on a live dashboard.

Everything runs locally. No paid APIs, no cloud, no hardware.

```
Sensor simulator ──► FastAPI producer ──► [water-telemetry-raw] ──► Processing consumer
                                                                       │  validate, de-duplicate, fill gaps,
                                                                       │  normalise, derive metrics
                                          [water-dead-letter] ◄────────┤ (bad or duplicate events, with reason)
                                                                       ▼
                                                          [water-telemetry-processed]
                                                                       ▼
                                                              Anomaly consumer
                                                       Isolation Forest + rules ──► PostgreSQL (telemetry)
                                                                       ▼
                                                            [water-leakage-alerts]
                                                                       ▼
                                                               Alert consumer ──► PostgreSQL (anomaly_events, alerts)
                                                                                       ▼
                                          Dashboard ◄── WebSocket ◄── FastAPI ◄────────┘
```

| Topic | Partitions | Key | Written by | Read by (consumer group) |
|---|---|---|---|---|
| `water-telemetry-raw` | 3 | sensor_id | API / simulator | processing (`aquapulse-processing`) |
| `water-telemetry-processed` | 3 | sensor_id | processing consumer | anomaly (`aquapulse-anomaly`) |
| `water-leakage-alerts` | 1 | sensor_id | anomaly consumer | alerts (`aquapulse-alerts`) |
| `water-dead-letter` | 1 | sensor_id | any consumer | you (`scripts.peek_topic`) |

Keying by `sensor_id` keeps every sensor's readings in order on one partition.

**Important honesty note.** The Python code, detection logic, consumers, API, WebSocket and dashboard were executed and tested during development (42 tests pass, plus a full live run; see `docs/SAMPLE_OUTPUT.md`). That environment had no Docker, so the real-Kafka path was verified with an in-process bus that implements the same interface, and the Docker Compose file was only syntax-checked. If a Docker step misbehaves on your machine, the troubleshooting table at the end covers the usual causes.

---

## 1. Install the required software (Ubuntu on WSL)

**Where to type:** an Ubuntu terminal (Windows Start menu, search "Ubuntu").

### 1.1 System packages
```bash
sudo apt update && sudo apt install -y python3 python3-venv python3-pip unzip curl openssl
```
*What it does:* installs Python, the virtual-environment tool, and small utilities. *Expected:* ends without `E:` errors. *If you see* `Unable to locate package`, run `sudo apt update` again.

Check the version: `python3 --version`. Python 3.10, 3.11 and 3.12 all work (the pinned libraries support them).

### 1.2 Docker
Pick one option.

**Option A (recommended): Docker Desktop for Windows.** Install it, then open *Settings → Resources → WSL integration* and switch on your Ubuntu distribution. Restart the Ubuntu terminal.

**Option B: Docker inside Ubuntu** (Ubuntu 24.04):
```bash
sudo apt install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER
sudo service docker start
```
Close and reopen the Ubuntu terminal so the group change applies.

Verify (both options):
```bash
docker --version
docker compose version
docker run --rm hello-world
```
*Expected:* two version lines, then a message starting `Hello from Docker!`. *If you see* `permission denied ... docker.sock`, you skipped the `usermod` step or the terminal restart. *If you see* `Cannot connect to the Docker daemon`, start Docker Desktop (Option A) or run `sudo service docker start` (Option B).

---

## 2. Get the project and set up Python

**Terminal 1** (call it T1). Copy the zip from Windows into Ubuntu first; replace `<you>` with your Windows user name:
```bash
cp /mnt/c/Users/<you>/Downloads/AquaPulse-AI.zip ~/
cd ~ && unzip AquaPulse-AI.zip && cd AquaPulse-AI
```
*Expected:* the prompt now ends in `AquaPulse-AI`.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```
*What it does:* creates an isolated Python environment and installs the pinned dependencies (FastAPI, SQLAlchemy, Pydantic, scikit-learn, pandas, kafka-python-ng, psycopg2 and others). *Expected:* the prompt starts with `(.venv)` and the last line says `Successfully installed ...`. *If you see* `externally-managed-environment`, you forgot `source .venv/bin/activate`. *If a build fails with* `Python.h`, run `sudo apt install -y python3-dev build-essential` and retry.

## 3. Configure environment variables

```bash
cp .env.example .env
sed -i "s/CHANGE_ME_pg_password/$(openssl rand -hex 12)/g" .env
grep -c CHANGE_ME .env
```
*What it does:* copies the template and replaces the placeholder with a random database password (written in both `POSTGRES_PASSWORD` and `DATABASE_URL`). *Expected:* the last command prints `0`. `.env` is git-ignored; never share it. All detection thresholds (pressure, flow, pH, tank, temperature) are also configurable there.

## 4. Start Kafka (KRaft) and PostgreSQL

**T1**, from the project root:
```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml ps
```
*What it does:* downloads the images the first time (a few minutes), then starts a single-node Kafka broker in KRaft mode (no ZooKeeper) and PostgreSQL 16. *Expected:* `ps` lists `aquapulse-kafka` and `aquapulse-postgres`; wait until both show `healthy` (about 30 seconds; rerun `ps`). *If you see* `Set POSTGRES_PASSWORD`, step 3 was skipped. *If a port is in use* (`5432` or `9092`), stop the other service or change `POSTGRES_PORT` in `.env` (and in `DATABASE_URL`). To see why something fails: `docker compose --env-file .env -f docker/docker-compose.yml logs kafka`.

## 5. Create the Kafka topics

**T1**:
```bash
python -m scripts.create_topics
```
*Expected output:*
```
created  water-telemetry-raw (partitions=3)
created  water-telemetry-processed (partitions=3)
created  water-leakage-alerts (partitions=1)
created  water-dead-letter (partitions=1)
topics now present: water-dead-letter, water-leakage-alerts, water-telemetry-processed, water-telemetry-raw
```
Running it again prints `exists` for each topic. *If you see* `Kafka not reachable ... waiting`, the broker is still starting; the script retries 10 times. If it still fails, check `docker compose ... ps` and `docker compose ... logs kafka`.

## 6. Initialise the database

**T1**:
```bash
python -m scripts.initialize_database
```
*What it does:* creates the tables `pipelines`, `sensors`, `telemetry`, `anomaly_events`, `alerts` with keys and indexes, and registers 12 pipelines and 120 sensors. *Expected:* a log line `seeded sensor registry: 120 new sensors`, then `pipelines rows=12`, `sensors rows=120`, zero for the others, and `Database ready.` *If you see* `password authentication failed`, `DATABASE_URL` and `POSTGRES_PASSWORD` in `.env` differ, or the volume holds an old password: run `docker compose --env-file .env -f docker/docker-compose.yml down -v`, redo steps 4 to 6.

*(Optional)* Fill the history charts with 24 hours of generated data:
```bash
python -m scripts.generate_demo_data --hours 24 --step-minutes 5
```
*Expected:* `Inserted 34560 historical readings and <N> alerts covering the last 24h.` (N varies; takes under a minute).

---

## 7. Start every service (one terminal each)

Open a **new Ubuntu terminal** for each row. In every new terminal first run:
```bash
cd ~/AquaPulse-AI && source .venv/bin/activate
```

| Terminal | Purpose | Command | Expected output (JSON log lines) |
|---|---|---|---|
| **T2** | API, dashboard and WebSocket | `uvicorn app.main:app --host 0.0.0.0 --port 8000` | `"msg": "AquaPulse API ready (kafka backend=kafka)"` |
| **T3** | Processing consumer | `python -m app.consumers.processing_consumer` | `"msg": "consumer starting", "topic": "water-telemetry-raw"` |
| **T4** | Anomaly detection consumer | `python -m app.consumers.anomaly_consumer` | `"msg": "consumer starting", "topic": "water-telemetry-processed"` |
| **T5** | Alert consumer | `python -m app.consumers.alert_consumer` | `"msg": "consumer starting", "topic": "water-leakage-alerts"` |

If T3 to T5 wait a few seconds after "consumer starting", they are joining the consumer group. Logs are structured JSON, one object per line. *If T2 says* `Address already in use`, something else uses port 8000; use `--port 8001`. *If a consumer repeats* `kafka not ready`, Kafka is down or `KAFKA_BOOTSTRAP_SERVERS` is wrong.

**Dashboard:** open **http://localhost:8000** in your Windows browser. (Interactive API docs: http://localhost:8000/docs.) The top bar should show *Live*, *Database* and *Kafka* with green dots.

**Simulator.** The simulator runs inside the API process. In **T6**:
```bash
python -m app.simulator.cli start --interval 2 --sensors 120
```
*Expected:* JSON with `"running": true`. (The **Start simulation** button on the dashboard does the same.) Within seconds T3, T4 and T5 print `batch committed` lines and the dashboard fills. Other commands: `python -m app.simulator.cli status`, `... stop`, `... inject --sensor S002 --type leak`. Types: `leak`, `pressure_drop`, `flow_surge`, `ph_abnormal`, `low_tank`.

The simulator also deliberately produces, at low rates: natural anomalies, sensors that go silent (shown as Offline after 20 s), missing temperature values (filled in by the processing consumer), impossible values and duplicate events (both go to the dead-letter topic).

**No-Docker preview:** `python -m scripts.run_local_demo` starts the API, all three consumers, an in-memory bus and SQLite in one terminal. Good for looking around; not the real architecture.

---

## 8. End-to-end test, step by step (use T6)

**1. Health.**
```bash
curl -s http://localhost:8000/api/health
```
*Expected:* `{"status":"healthy","database":"up","kafka":"up","kafka_backend":"kafka",...}`. `degraded` names the failing part.

**2. Send the example leak reading.**
```bash
curl -s -X POST http://localhost:8000/api/sensors/telemetry -H 'Content-Type: application/json' \
  -d '{"sensor_id":"S002","pipeline_id":"P101","pressure":12.5,"flow_rate":85.0,"temperature":29.5,"ph":7.1}'
```
*Expected:* `{"status":"accepted","event_id":"...","topic":"water-telemetry-raw","partition":1,"offset":N}`. The partition and offset come from Kafka's delivery confirmation. An invalid value such as `"pressure": -5` returns HTTP 422; a stopped broker returns HTTP 503.

**3. Watch it move.** T3 prints `batch committed`; T4 prints `"msg": "anomaly detected", "sensor_id": "S002", "status": "LEAK_SUSPECTED"`; T5 prints `"msg": "alert created"`. On the dashboard a red/orange alert appears on the right within a second or two.

**4. Look inside Kafka.**
```bash
python -m scripts.peek_topic water-telemetry-raw -n 2
python -m scripts.peek_topic water-telemetry-processed -n 2
python -m scripts.peek_topic water-leakage-alerts -n 2
python -m scripts.peek_topic water-dead-letter -n 2
```
*Expected:* the latest messages per partition as JSON, with their partition and offset. The processed message adds `derived` metrics, `data_quality` and `processed_at`; the alert message carries `status`, `risk_score` and `reasons`. See `docs/SAMPLE_OUTPUT.md` for real examples. Dead-letter messages show `error_type` (`VALIDATION_ERROR`, `DUPLICATE_EVENT`, `INVALID_JSON`, `PROCESSING_ERROR`) and the original payload. An empty dead-letter topic is normal until the simulator has produced a bad event.

**5. Consumer groups and lag.**
```bash
docker exec aquapulse-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group aquapulse-processing
```
*Expected:* one row per partition with `LAG` near 0. To see parallelism, start a second copy of the processing consumer in another terminal: the three partitions are split between the two copies.

**6. PostgreSQL records.**
```bash
docker exec -it aquapulse-postgres psql -U aquapulse -d aquapulse \
  -c "select alert_id, sensor_id, severity, status, risk_score from alerts order by created_at desc limit 5;" \
  -c "select status, count(*) from telemetry group by status;"
```
*Expected:* your S002 alert as `LEAK_SUSPECTED / OPEN`, and counts per status that grow while the simulation runs.

**7. API.**
```bash
curl -s "http://localhost:8000/api/alerts?sensor_id=S002&limit=1"
curl -s http://localhost:8000/api/stats
curl -s http://localhost:8000/api/pipelines
curl -s "http://localhost:8000/api/sensors?status=LEAK_SUSPECTED"
```

**8. Acknowledge and resolve** (use the `alert_id` from step 7, or click the buttons on the dashboard):
```bash
curl -s -X PUT http://localhost:8000/api/alerts/ALT-XXXXXXXXXXXX/acknowledge -H 'Content-Type: application/json' -d '{"user":"asha"}'
curl -s -X PUT http://localhost:8000/api/alerts/ALT-XXXXXXXXXXXX/resolve -H 'Content-Type: application/json' -d '{"user":"asha","note":"Valve replaced"}'
```
*Expected:* `"status":"ACKNOWLEDGED"` then `"status":"RESOLVED"`. A second resolve returns HTTP 409; an unknown ID returns 404.

**9. Sensor failure detection.** `python -m app.simulator.cli stop`, wait 20 seconds: every sensor turns **Offline** and *Active sensors* drops to 0. Start the simulation again to recover.

**10. Alert de-duplication.** The same `event_id` can never create two alerts (unique constraint plus a check). Repeated anomalies on one sensor within `ALERT_COOLDOWN_SECONDS` (60 s) are recorded in `anomaly_events` but do not open new alerts, unless the severity gets worse.

**11. Graceful shutdown.** Press `Ctrl+C` in T3, T4, T5, then T2. Each consumer logs `shutting down: flushing and committing`, then `consumer stopped`. Offsets are committed only after a batch is fully handled, so a restart continues where it stopped (at-least-once delivery; duplicates are neutralised downstream by `event_id`).

**Stop the infrastructure** (T1): `docker compose --env-file .env -f docker/docker-compose.yml down` keeps the database volume; add `-v` to erase it. After `down`, Kafka's topics are gone; rerun step 5.

---

## 9. Run the tests

**T1** (no Docker needed for most tests):
```bash
python -m pytest -v
```
*Expected:* `42 passed, 1 skipped`. The skipped test is the real-broker round trip; it runs automatically when Kafka is up on `localhost:9092` and then gives `43 passed`. Tests use an in-memory Kafka bus and a temporary SQLite file, so they never touch your running stack.

| File | Verifies |
|---|---|
| `tests/test_api.py` | input validation (422), publishing with delivery confirmation, Kafka outage (503), simulation start/stop/inject, WebSocket snapshot |
| `tests/test_processing.py` | normalisation, derived metrics, imputation, duplicates, invalid events, dead-letter routing, retry then dead-letter |
| `tests/test_detection.py` | reproducible training, NORMAL / WARNING / LEAK_SUSPECTED / CRITICAL, risk bounds, no "proof" claims |
| `tests/test_pipeline.py` | API → raw → processing → anomaly → alerts → PostgreSQL schema → API, alert lifecycle, de-duplication, cooldown, history, WebSocket delta, sensor failure |
| `tests/test_kafka_integration.py` | publish and consume against a real broker (skipped without one) |

Run one file: `python -m pytest tests/test_detection.py -v`.

---

## 10. How detection works

1. **Isolation Forest** (scikit-learn, seed 42) is trained at start-up on a reproducible synthetic dataset (6,120 rows) over pressure, flow rate, temperature, pH and tank level. It scores how unusual the *combination* of readings is.
2. **Engineering rules** with configurable thresholds explain *why*: pressure bands, flow surges, a low-pressure-with-high-flow pattern, pH, temperature and tank limits.
3. **Combined risk (0 to 100)** = rule points + 0.3 × model outlier score. Classification: `CRITICAL` (extreme pH, near-zero pressure, critical tank, or leak pattern with a falling tank), `LEAK_SUSPECTED` (leak pattern), `WARNING` (risk ≥ 20), otherwise `NORMAL`.
4. Every non-normal result lists its reasons. Leak and critical results carry a disclaimer: the data is simulated, so a result is a **suspicion to verify in the field, never proof of a physical leak**.

Example from a real run: `pressure 12.5, flow 85.0` → `LEAK_SUSPECTED`, risk 86, reason "Pressure critically low (12.5 PSI, limit 15); … Abnormal pressure and flow-rate pattern".

## 11. Project layout

```
app/
  main.py  config.py  database.py
  api/          REST routers (telemetry, simulation, alerts, analytics)
  models/       SQLAlchemy tables
  schemas/      Pydantic models
  services/     repository (all SQL), processing (clean/dedupe/impute), seed
  kafka/        client: real Kafka and in-memory backends, publisher, consumers
  consumers/    base loop + processing, anomaly, alert consumers
  detection/    dataset, rules, Isolation Forest detector
  simulator/    sensor registry, engine, CLI
  websocket/    connection manager and live broadcaster
  utils/        JSON logging, retry, time helpers
frontend/       index.html, css/styles.css, js/app.js, js/vendor/chart.umd.js (Chart.js, bundled, works offline)
scripts/        create_topics, initialize_database, generate_demo_data, peek_topic, run_local_demo
tests/          see section 9
docker/         docker-compose.yml (Kafka KRaft + PostgreSQL)
docs/           SAMPLE_OUTPUT.md (captured from a real run)
```

## 12. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `docker: command not found` in Ubuntu | Docker Desktop WSL integration is off (enable it) or Docker is not installed (step 1.2). |
| `Cannot connect to the Docker daemon` | Start Docker Desktop, or `sudo service docker start`. |
| Kafka container restarts repeatedly | `docker compose ... logs kafka`. Often a leftover container from an earlier try: `docker rm -f aquapulse-kafka` and `up -d` again. |
| `NoBrokersAvailable` / `Kafka unavailable` (HTTP 503) | Broker not healthy yet, or `KAFKA_BOOTSTRAP_SERVERS` is not `localhost:9092`. |
| `password authentication failed for user "aquapulse"` | `.env` password differs from the one stored in the volume. `down -v`, then repeat steps 4 to 6. |
| Dashboard says *Reconnecting* | API (T2) is not running, or the page was opened from another host. Use http://localhost:8000. |
| Dashboard empty / all *No data* | Simulation not started (button or CLI), or consumers T3 to T5 are not running. |
| Sensors show *Offline* | No reading for 20 s (`SENSOR_TIMEOUT_SECONDS`): simulator stopped or consumers lag. Check lag (step 8.5). |
| No alerts although data flows | Alert consumer (T5) not running, or the cooldown suppressed repeats. |
| `ModuleNotFoundError: app` | Run commands from the project root with `python -m ...`. |
| `ModuleNotFoundError` for a package | `source .venv/bin/activate`, then `pip install -r requirements.txt`. |
| Tests fail on import | Run `python -m pytest` from the project root inside the venv. |
| Port 8000 busy | `uvicorn ... --port 8001` and open that port. |

## 13. Production notes (what this demo does not do)

- Single Kafka broker, replication factor 1, no TLS or authentication; the API and dashboard have no login. Do not expose them to the internet as is.
- At 120 sensors every 2 seconds the `telemetry` table grows by about 5 million rows per day. For anything longer than a demo, prune old rows, for example `delete from telemetry where created_at < now() - interval '7 days';`, or partition the table.
- The simulator runs inside the API process for convenience. The processing consumer keeps its duplicate cache in memory (50,000 IDs); because messages are keyed by sensor, a sensor's duplicates reach the same consumer, and the database's unique `event_id` is the final guard.
- The dashboard receives updates by the API polling PostgreSQL once per second and pushing changes over the WebSocket, which keeps the consumers independent of the web process.
