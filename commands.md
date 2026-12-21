# StreamPulse — Command Reference

A concise cheat sheet of every command used to run, inspect, test, and stop the local StreamPulse stack (Kafka + Python + Apache Flink SQL).

---

## 1. Environment & Tests (Python)

### Run all unit tests (works without Docker)
```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
Runs schema validation, generator, and mocked Kafka producer tests.

### Generate synthetic events only (Phase 1)
```powershell
# Print 10 validated JSON events to terminal
.\.venv\Scripts\python.exe -m producer.generate_events --count 10

# Save 20 reproducible events to a file
.\.venv\Scripts\python.exe -m producer.generate_events --count 20 --seed 42 --output sample_events.json
```
Creates synthetic shipment events with unique `event_id`s and UTC ISO-8601 timestamps without needing Kafka.

---

## 2. Docker Stack (Kafka + Flink)

### Build Flink image and start all services
```powershell
docker compose up -d --build
```
Starts `streampulse-kafka`, `streampulse-flink-jobmanager`, and `streampulse-flink-taskmanager` in the background. `--build` downloads the Kafka SQL connector JAR defined in `flink/Dockerfile`.

### Check container status & health
```powershell
docker compose ps
```
Verify Kafka shows `healthy` and both Flink containers are `running`.

### Start / stop individual services
```powershell
docker compose stop kafka     # stop Kafka (used for failure testing)
docker compose start kafka    # bring Kafka back up
```

### Stop and remove all containers
```powershell
docker compose down
```
Cleans up the running stack and Docker network.

---

## 3. Kafka Topics & Inspection

### Create the `shipment-events` topic (3 partitions)
```powershell
docker exec streampulse-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:29092 `
  --create --if-not-exists `
  --topic shipment-events `
  --partitions 3 `
  --replication-factor 1
```
Explicitly creates the topic using the container's internal listener (`localhost:29092`). Auto-creation is disabled in `docker-compose.yml`.

### List all topics
```powershell
docker exec streampulse-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:29092 `
  --list
```

### Describe topic partitions & leader
```powershell
docker exec streampulse-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:29092 `
  --describe --topic shipment-events
```
Shows partition count, leader broker ID, and in-sync replicas (`Isr`).

### Check total message count across partitions (end offsets)
```powershell
docker exec streampulse-kafka /opt/kafka/bin/kafka-get-offsets.sh `
  --bootstrap-server localhost:29092 `
  --topic shipment-events
```
Prints `<topic>:<partition>:<end-offset>`. Sum the offsets across partitions 0, 1, 2 to verify how many messages are in Kafka (useful for comparing against Flink's `COUNT(*)`).

---

## 4. Python Producer & Consumer

### Publish synthetic events to Kafka
```powershell
.\.venv\Scripts\python.exe -m producer.kafka_producer --count 10 --seed 42
```
Validates each event, serializes to UTF-8 JSON, keys by `shipment_id`, waits for broker acknowledgements (`acks="all"` + `flush()`), and logs partition/offset per message.

### Consume & verify events from Kafka
```powershell
.\.venv\Scripts\python.exe -m producer.kafka_consumer --max-messages 10
```
Reads stored events from `earliest` offset, re-validates every JSON payload against `producer/schema.py`, and logs `valid` / `invalid` counts.

---

## 5. Failure Testing

### Broker unavailable test
```powershell
docker compose stop kafka
.\.venv\Scripts\python.exe -m producer.kafka_producer --count 2 --retries 2 --message-timeout-ms 3000
echo $LASTEXITCODE
```
Confirms bounded retries/timeouts fail cleanly with `KafkaError{code=_MSG_TIMED_OUT}` and exit code `1` instead of hanging forever.

### Restart Kafka after failure test
```powershell
docker compose start kafka
```

---

## 6. Apache Flink SQL

### Open the Flink Web UI
Open **http://localhost:8081** in your browser to inspect TaskManagers, available slots, running jobs, and records received.

### Open the Flink SQL Client
```powershell
docker exec -it streampulse-flink-jobmanager ./bin/sql-client.sh
```
Starts an interactive SQL session inside the JobManager container.

### Core Flink SQL queries (run in order)
1. **Create Kafka source table** — paste `flink/sql/01_source_table.sql` (connects to `kafka:29092` with `WATERMARK`).
2. **Create filtered view** — paste `flink/sql/02_transform.sql` (`valid_shipment_events`).
3. **Preview live data / counts**:
   ```sql
   SELECT * FROM shipment_events;
   SELECT COUNT(*) AS total_events FROM shipment_events;
   SELECT city, COUNT(*) AS event_count FROM valid_shipment_events GROUP BY city;
   SELECT event_type, COUNT(*) AS event_count FROM valid_shipment_events GROUP BY event_type;
   ```
   *(Press `q` to stop watching a live `SELECT` query.)*
4. **Windowed aggregation preview** — paste `flink/sql/03_window_aggregation.sql` (5-minute `TUMBLE` window; swap to `1 MINUTE` for faster testing).
5. **Submit continuous print-sink job** — paste `flink/sql/04_sink_table.sql`.

### Watch Flink print-sink output in TaskManager logs
```powershell
docker logs -f streampulse-flink-taskmanager
```
Displays finalized window counts emitted by the `print` sink. (Press `Ctrl+C` to stop following logs.)
