# StreamPulse — Personal Learning Notes

A living document tracking key concepts, engineering techniques, and design decisions as we build StreamPulse phase by phase.

---

## Phase 0 — Environment & Repository Setup

### Key Concepts
- **Isolated Python environment (`.venv`)**: Keeps project dependencies (`confluent-kafka==2.16.2`) isolated from the global Python installation so builds are reproducible.
- **Secret & artifact hygiene (`.gitignore`, `.env.example`)**: Never commit `.env` files, virtual environments, checkpoints, or local notes (`LEARNING.md`). Provide `.env.example` as a safe template.
- **Pinned dependencies (`requirements.txt`)**: Pinning exact versions prevents unexpected breaking changes when another developer (or CI) installs packages.

---

## Phase 1 — Synthetic Event Producer

**Files**: `producer/schema.py`, `producer/generate_events.py`, `tests/test_event_schema.py`

### 1. Explicit Event Schema & Fail-Fast Validation
- **Technique**: Used an immutable `@dataclass(frozen=True)` (`ShipmentEvent`) paired with a `str, Enum` (`EventType`) and dedicated validation functions (`validate_event_dict`, `validate_event_json`, `validate_iso8601_utc`).
- **Why it matters**: In event-driven systems, bad data (missing fields, unknown event types, malformed JSON, or non-UTC timestamps) becomes a "poison message" downstream. Validating *before* publishing catches schema errors at the source instead of corrupting Kafka topics or crashing Flink SQL jobs.
- **Custom Exception (`EventValidationError`)**: Subclassing `ValueError` lets callers catch validation failures cleanly without swallowing unrelated bugs.

### 2. Unique Event Identifiers (`event_id`)
- **Technique**: Generated `evt-<uuid4().hex[:12]>` per logical event.
- **Why it matters**: Distributed systems experience retries and at-least-once delivery. A stable, unique `event_id` lets downstream processors (or sinks) detect and deduplicate duplicate deliveries. (Later in Kafka/Flink, retrying the *same* event should reuse its original `event_id`, not generate a new one.)

### 3. Event Time in UTC (ISO-8601)
- **Technique**: Always generate timestamps in `timezone.utc` formatted as `YYYY-MM-DDTHH:MM:SSZ`, and strictly reject naive or non-UTC timestamps (e.g., `+05:30`) during validation.
- **Why it matters**: Flink SQL watermarks and event-time tumbling windows depend on consistent, unambiguous timestamps. Mixing local timezones causes subtle off-by-hours windowing bugs.

### 4. Reproducibility & Testability
- **Technique**: Injected `random.Random(seed)` (`--seed`) and optional `base_time` into `generate_events()` instead of relying only on global `random` state.
- **Why it matters**: Deterministic seeds make tests repeatable and make debugging specific event sequences much easier.

### 5. Structured Logging & CLI Design
- **Technique**: Used Python's `logging` module with ISO-style timestamps (`%(asctime)s | %(levelname)s | %(name)s | %(message)s`) and `argparse` with explicit exit codes (`0` on success, `1` on validation or file I/O errors).
- **Why it matters**: Returning proper exit codes and logging errors cleanly (without leaking secrets or raw stack traces to stdout) makes scripts safe to automate in pipelines and CI.

### 6. Unit Testing Without External Dependencies
- **Technique**: Wrote `tests/test_event_schema.py` using Python's built-in `unittest` and `tempfile.TemporaryDirectory`, covering valid payloads, missing fields, invalid `event_type`, non-UTC timestamps, malformed JSON, uniqueness, and CLI file output.
- **Command**:
  ```powershell
  .\.venv\Scripts\python.exe -m unittest discover -s tests -v
  ```

---

## Phase 2 — Kafka Integration

**Files**: `docker-compose.yml`, `producer/kafka_producer.py`, `producer/kafka_consumer.py`, `tests/test_kafka_producer.py`

### Key Concepts
- **Broker**: A Kafka server that stores and serves event streams (`apache/kafka:3.9.0` on `localhost:9092`).
- **Topic**: A named, durable append-only log (`shipment-events`).
- **Partition**: Topics are split into ordered shards (we create `3` partitions). Each message gets a sequential **offset** inside its partition. Ordering is guaranteed *within a partition*, not globally across the topic.
- **KRaft mode**: Modern Kafka runs without ZooKeeper using a built-in controller role (`KAFKA_PROCESS_ROLES: broker,controller`).
- **Dual listeners**: `PLAINTEXT_HOST://localhost:9092` is for Python on your host machine; `PLAINTEXT://kafka:29092` is for other Docker containers (like Flink SQL in Phase 3) on the same Compose network.
- **Auto-create disabled (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`)**: Forces explicit topic creation with deliberate partition count instead of accidental typo topics.
- **Consumer group**: Tracks which offsets a group of consumers has already read (`group.id`). Setting `auto.offset.reset="earliest"` lets a new consumer read from offset 0.

### What Was Added & How Each File Works

#### 1. `docker-compose.yml`
- **What**: Defines a single-node `apache/kafka:3.9.0` container named `streampulse-kafka`.
- **How**:
  - Maps port `9092:9092` so host Python scripts can connect to `localhost:9092`.
  - Sets `KAFKA_NODE_ID=1` and `KAFKA_PROCESS_ROLES=broker,controller` for ZooKeeper-less KRaft mode.
  - Configures replication factors to `1` (required for a single-broker local cluster).
  - Adds a `healthcheck` running `kafka-topics.sh --list` every 10s so you know when the broker is actually ready to accept connections.

#### 2. `producer/kafka_producer.py`
- **What**: CLI script that generates synthetic events, validates them, serializes them to JSON, and publishes them to Kafka with acknowledgements and bounded retries.
- **How**:
  - `build_producer_config()`: Sets:
    - `acks="all"` — waits for broker acknowledgement before considering a message delivered.
    - `enable.idempotence=True` — avoids duplicate appends on transient retries within a single producer session.
    - `retries=3`, `retry.backoff.ms=500`, `message.timeout.ms=10000`, `socket.timeout.ms=5000` — bounds retries and wait times so broker-unavailable fails cleanly instead of hanging forever.
  - `serialize_and_validate_event()`: Runs `validate_event_json()` (from `producer/schema.py`) *before* encoding to UTF-8 bytes so invalid payloads never enter Kafka.
  - `publish_events()`:
    - Uses `key=event["shipment_id"].encode("utf-8")` so all updates for the same shipment hash to the **same partition** and stay in order.
    - Registers an `on_delivery(err, msg)` callback because `confluent-kafka`'s `produce()` is asynchronous.
    - Calls `producer.poll(0)` in the loop so callbacks fire promptly, then `producer.flush(timeout=...)` at the end to wait for all acknowledgements.
    - Returns `{"delivered": ..., "failed": ...}` and exits with code `1` if any message failed or timed out.

#### 3. `producer/kafka_consumer.py`
- **What**: Verification CLI consumer that reads events back from `shipment-events` and re-validates them.
- **How**:
  - Subscribes to the topic with `auto.offset.reset="earliest"` and polls in a loop until `--max-messages` are read or 3 consecutive idle polls occur.
  - Decodes each message value as UTF-8, runs `validate_event_json()`, and logs partition, offset, `event_id`, `shipment_id`, `event_type`, `city`, and `event_time`.
  - Logs a warning (without crashing) if an invalid/poison message is encountered, and exits with code `1` if any invalid messages were seen.

#### 4. `tests/test_kafka_producer.py`
- **What**: Unit tests for the Kafka producer that run without Docker or a live broker.
- **How**:
  - Verifies `build_producer_config()` sets `acks="all"`, `enable.idempotence=True`, bounded retries, and rejects negative retries.
  - Verifies `serialize_and_validate_event()` returns valid UTF-8 JSON bytes and rejects invalid `event_type`.
  - Uses `unittest.mock.MagicMock` to simulate both successful delivery callbacks and delivery error + `flush()` timeout scenarios (broker unavailable).

### Important Distributed-Systems Nuance
- A producer timeout does **not** prove the broker rejected the event—the broker might have stored it while the acknowledgement was lost on the network. That's why keeping a stable `event_id` for downstream deduplication matters.

### End-to-End Connection Flow (How Everything Fits Together)
```text
Host Machine (Python .venv)
  producer/generate_events.py  --> creates ShipmentEvent dict + validates schema/UTC
            |
            v
  producer/kafka_producer.py   --> serializes JSON, sets key=shipment_id, sends to localhost:9092
            |
            |  (TCP via Docker port mapping 9092:9092 -> PLAINTEXT_HOST listener)
            v
Docker Container: streampulse-kafka (apache/kafka:3.9.0, KRaft mode)
  Topic: shipment-events (3 partitions, replication-factor=1)
    - Partition 0: offsets 0, 1, 2, ...
    - Partition 1: offsets 0, 1, 2, ...
    - Partition 2: offsets 0, 1, 2, ...
  Internal listener: kafka:29092 (for future Dockerized services like Flink SQL)
            |
            |  (TCP via localhost:9092)
            v
Host Machine (Python .venv)
  producer/kafka_consumer.py   --> subscribes with group.id, reads from offset 0, re-validates JSON
```

### Commands Used & What Each One Does

1. **Start Kafka in the background and check health**:
   ```powershell
   docker compose up -d
   docker compose ps
   ```
   - `up -d` pulls `apache/kafka:3.9.0`, creates the `streampulse-kafka` container, maps port `9092:9092`, and starts it detached.
   - `ps` shows status; wait for `healthy` (from the `kafka-topics.sh --list` healthcheck).

2. **Create the `shipment-events` topic explicitly (3 partitions)**:
   ```powershell
   docker exec streampulse-kafka /opt/kafka/bin/kafka-topics.sh `
     --bootstrap-server localhost:29092 `
     --create --if-not-exists `
     --topic shipment-events `
     --partitions 3 `
     --replication-factor 1
   ```
   - Uses `localhost:29092` because the command executes *inside* the container (internal listener).
   - `--partitions 3` splits the topic into 3 ordered logs; `--replication-factor 1` matches our single-broker setup.

3. **Inspect topic metadata & partitions**:
   ```powershell
   docker exec streampulse-kafka /opt/kafka/bin/kafka-topics.sh `
     --bootstrap-server localhost:29092 `
     --describe --topic shipment-events
   ```
   - Confirms partition count, leader broker ID (`1`), and in-sync replicas (`Isr: 1`).

4. **Publish 10 synthetic events to Kafka**:
   ```powershell
   .\.venv\Scripts\python.exe -m producer.kafka_producer --count 10 --seed 42
   ```
   - Generates 10 validated events, keys each by `shipment_id`, waits for `acks="all"` via callbacks + `flush()`.
   - Real observation: right after Kafka starts, `rdkafka` may log `Coordinator load in progress: retrying` while acquiring an idempotence PID, then automatically retry and succeed.

5. **Test broker unavailable (failure scenario)**:
   ```powershell
   docker compose stop kafka
   .\.venv\Scripts\python.exe -m producer.kafka_producer --count 2 --retries 2 --message-timeout-ms 3000
   echo $LASTEXITCODE
   ```
   - Stops the broker so connection attempts fail; producer retries within the 3s timeout, logs `KafkaError{code=_MSG_TIMED_OUT}`, reports `delivered=0 | failed=2`, and exits with code `1`.

6. **Restart Kafka & verify events with the consumer**:
   ```powershell
   docker compose start kafka
   .\.venv\Scripts\python.exe -m producer.kafka_consumer --max-messages 10
   ```
   - Reads stored events back from `earliest` offset, validates every JSON payload against `producer/schema.py`, and confirms `valid=10 | invalid=0`.

7. **Run unit tests (works without Docker)**:
   ```powershell
   .\.venv\Scripts\python.exe -m unittest discover -s tests -v
   ```

8. **Stop / clean up when done**:
   ```powershell
   docker compose down
   ```

### Level-0 Walkthrough (Quick Review Guide)
1. **Brokers, topics & partitions** — Think of Kafka as a post office:
   - **Broker** = the server (`streampulse-kafka`).
   - **Topic** = the channel (`shipment-events`).
   - **Partition** = an ordered sub-log inside the topic (we have 3: `0`, `1`, `2`). Each message gets an **offset** (0, 1, 2, …). Ordering is guaranteed *within one partition*.
2. **Local Kafka setup** — `docker-compose.yml` runs `apache/kafka:3.9.0` in **KRaft mode** (no ZooKeeper). Exposes `localhost:9092` (host Python) and `kafka:29092` (other Docker containers).
3. **Explicit topic creation** — `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` prevents accidental typo topics; we create `shipment-events` with 3 partitions using `kafka-topics.sh --create`.
4. **Python Kafka producer** — `producer/kafka_producer.py` wraps `confluent_kafka.Producer`, loads `localhost:9092` and `shipment-events`, and reuses `generate_events()` from Phase 1.
5. **JSON serialization** — Kafka only stores raw bytes. `serialize_and_validate_event()` runs `json.dumps()` -> `validate_event_json()` -> `.encode("utf-8")`.
6. **Publish with partition key** — `producer.produce(..., key=shipment_id)` hashes `shipment_id` so all updates for the same shipment land in the **same partition** in order.
7. **Broker acknowledgements** — `produce()` is async (buffers in RAM). We use `acks="all"`, an `on_delivery(err, msg)` callback, and `producer.flush(timeout=...)` to confirm Kafka actually wrote every message.
8. **Bounded retries** — `retries=3`, `retry.backoff.ms=500`, `message.timeout.ms=10000`, and `enable.idempotence=True` retry transient errors (like `Coordinator load in progress`) without hanging forever or creating duplicates.
9. **Verification consumer** — `producer/kafka_consumer.py` reads from `earliest` offset using a `group.id`, polls messages, decodes UTF-8 JSON, and re-validates every payload against `producer/schema.py`.
10. **Broker-unavailable test** — `docker compose stop kafka` + producer with `--message-timeout-ms 3000` confirms it fails cleanly with `KafkaError{code=_MSG_TIMED_OUT}`, logs `delivered=0 | failed=2`, and exits with code `1`.

---

## Phase 3 — Apache Flink SQL Integration

**Files**: `flink/Dockerfile`, `docker-compose.yml` (updated), `flink/sql/01_source_table.sql`

### Step 1 — Flink Cluster Setup (JobManager & TaskManager)

#### What Was Added
- **`flink/Dockerfile`**: Builds on `flink:1.19.1-scala_2.12-java17` and downloads `flink-sql-connector-kafka-3.2.0-1.19.jar` into `/opt/flink/lib/` so Flink SQL can talk to Kafka (the connector version `-1.19` must match Flink `1.19.x`).
- **`docker-compose.yml`**: Added two services sharing the same Docker network as `kafka`:
  - `jobmanager` (`streampulse-flink-jobmanager`) — exposes Web UI on `http://localhost:8081`, waits for `kafka` healthcheck.
  - `taskmanager` (`streampulse-flink-taskmanager`) — connects to `jobmanager` with `taskmanager.numberOfTaskSlots: 2` (2 parallel task slots).

#### JobManager vs TaskManager
- **JobManager (control plane / coordinator)**: Receives SQL jobs, builds execution plans, schedules tasks, triggers checkpoints, hosts the Web UI (`http://localhost:8081`). Never processes data directly.
- **TaskManager (data plane / worker)**: Reads from Kafka, runs filters/transforms/windows, holds state, writes to sinks.
- **Why separate?**
  1. **Scaling**: Add more TaskManagers when traffic grows without needing more managers.
  2. **Fault isolation**: If a TaskManager crashes, JobManager stays up and restarts the job from the last checkpoint.
  3. **Separation of concerns**: Control plane vs. data plane.
- **Why the same Docker image?** The image includes the full Flink runtime; `command: jobmanager` vs `command: taskmanager` switches its role, guaranteeing matching Flink/Java/connector versions.
- **Why the Kafka SQL connector JAR in both?**
  - **JobManager** needs it for **planning/compilation** (`CREATE TABLE ... WITH ('connector' = 'kafka')`).
  - **TaskManager** needs it for **execution** (connecting to `kafka:29092`, deserializing JSON, tracking offsets).

#### Commands
```powershell
docker compose up -d --build   # build Flink image and start Kafka + JobManager + TaskManager
docker compose ps              # verify all 3 containers are running
```
Open **http://localhost:8081** to check the Flink Dashboard (`Task Managers: 1`, `Available Task Slots: 2`).
