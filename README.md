# Real-Time Customer Heart Beat Monitoring System

A data pipeline that simulates heart rate monitors for several customers, streams the readings through Apache Kafka, validates them, and stores them in PostgreSQL. A Streamlit dashboard shows the stored data live.

## Architecture

![Data flow diagram](docs/data-flow-diagram.png)

1. The **data generator** creates a reading (`customer_id`, `timestamp`, `heart_rate`) for each of 5 fake customers. About 2% of readings are deliberate anomalies, so the validation step has something to reject.
2. The **Kafka producer** sends each reading to the `heartbeats` topic as JSON, using `customer_id` as the message key.
3. The **Kafka broker** stores the messages in 3 partitions.
4. The **Kafka consumer** reads the messages, validates them, inserts the valid ones into PostgreSQL, and only then commits its offset.
5. **PostgreSQL** stores the readings in the `heartbeats` table, indexed on `timestamp`.
6. The **Streamlit dashboard** queries the table and refreshes every 5 seconds.

### Technology

| Component | Technology |
|---|---|
| Language | Python |
| Streaming | Apache Kafka 3.9 (KRaft mode) with `kafka-python` |
| Database | PostgreSQL 16 with `psycopg2` |
| Dashboard | Streamlit |
| Orchestration | Docker Compose |

Note on Zookeeper: Kafka runs in **KRaft mode**, where the broker manages its own metadata. No Zookeeper container is needed, and the pipeline behaves the same way.

## Project structure

```
Real-Time-Customer-kafka/
├── docker-compose.yml        Kafka, PostgreSQL and the dashboard
├── Dockerfile                Image for the Streamlit dashboard
├── requirements.txt
├── sql/
│   ├── schema.sql            Creates the heartbeats table and index
│   └── queries.sql           Example queries on historical data
├── src/
│   ├── config.py             Shared settings
│   ├── data_generator.py     Generates fake heartbeat readings
│   ├── producer.py           Sends readings to Kafka
│   ├── consumer.py           Reads from Kafka, validates, stores
│   ├── db.py                 PostgreSQL connection and insert
│   └── dashboard.py          Streamlit dashboard
├── tests/
│   └── test_pipeline.py      End-to-end pipeline test
└── docs/
    ├── data-flow-diagram.png
    └── screenshots/
```

## Prerequisites

- Docker (the Docker engine must be running)
- Python 3.10 or newer
- Git

## Setup and run

All commands are run from the repository root. They are written for Windows PowerShell; the differences for macOS and Linux are noted.

### 1. Python environment

```powershell
python -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

On macOS and Linux, activate with `source venv/bin/activate`.

### 2. Start Kafka, PostgreSQL and the dashboard

```powershell
docker compose up -d --build
docker compose ps
```

All three containers (`kafka`, `postgres`, `dashboard`) should show `Up`.

### 3. Create the database table

```powershell
Get-Content sql/schema.sql | docker exec -i postgres psql -U heartbeat_user -d heartbeat_db
```

On macOS and Linux:

```bash
docker exec -i postgres psql -U heartbeat_user -d heartbeat_db < sql/schema.sql
```

### 4. Run the pipeline

Open two terminals, each with the virtual environment active.

Terminal 1, the consumer:

```powershell
python -m src.consumer
```

Terminal 2, the producer:

```powershell
python -m src.producer
```

The producer prints the partition and offset of every message it sends. The consumer prints `stored`, `duplicate skipped`, or `REJECTED` for every message it reads.

Scripts are always run from the repository root with `python -m`, so the `src` package imports work.

### 5. Open the dashboard

Go to http://localhost:8501. It shows the number of readings, the average and maximum heart rate, a chart of heart rate over time per customer, and the latest reading of each customer. Use the sidebar to change the time window or filter by customer.

### 6. Stop everything

Press Ctrl+C in the consumer and producer terminals, then:

```powershell
docker compose down
```

Your data is kept in a Docker volume. To also delete the data, use `docker compose down -v`.

## Tests

The test script sends different types of heart rate data through the full pipeline and checks what reaches the database. The consumer must be running.

```powershell
python -m tests.test_pipeline
```

| Scenario | Expected rows in the table |
|---|---|
| Normal reading (72) | 1 |
| Lower boundary (30) | 1 |
| Upper boundary (220) | 1 |
| Too low (29) | 0 |
| Too high (221) | 0 |
| Missing `heart_rate` field | 0 |
| Non-integer `heart_rate` | 0 |
| Same message sent twice | 1 |

All test messages use the same Kafka key, so they land in one partition and are processed in order. A final "sentinel" message tells the test when the consumer has processed everything before it. The test removes its own rows (customers 9001 to 9999) before and after running.

## Querying historical data

`sql/queries.sql` contains example queries: latest readings, statistics per customer, a time range for one customer, averages per hour and per minute, and the delay between measurement and storage.

```powershell
Get-Content sql/queries.sql | docker exec -i postgres psql -U heartbeat_user -d heartbeat_db -e
```

## Design decisions

- **Message key = `customer_id`.** Kafka sends the same key to the same partition, so the readings of one customer stay in order.
- **`acks="all"`.** The producer treats a message as sent only after all in-sync replicas have it.
- **Manual offset commit after the insert.** If the consumer crashes between the insert and the commit, Kafka redelivers the message. No data is lost (at-least-once delivery).
- **Duplicate protection in the database.** The table has a `UNIQUE (customer_id, timestamp)` constraint and the insert uses `ON CONFLICT DO NOTHING`, so a redelivered message does not create a second row.
- **Validation in the consumer.** A reading is stored only if it has `customer_id`, `timestamp` and `heart_rate`, and the heart rate is an integer from 30 to 220 (inclusive). Rejected readings are printed and skipped, and their offsets are committed so they are not read again.
- **`TIMESTAMPTZ` for time.** Readings are generated and stored in UTC.

## Database schema

Table `heartbeats`:

| Column | Type | Notes |
|---|---|---|
| `id` | `BIGSERIAL` | Primary key |
| `customer_id` | `INTEGER` | |
| `timestamp` | `TIMESTAMPTZ` | When the heartbeat was measured |
| `heart_rate` | `SMALLINT` | Beats per minute |
| `ingested_at` | `TIMESTAMPTZ` | When the row was inserted (default `NOW()`) |

Constraints and indexes: `UNIQUE (customer_id, timestamp)` and an index on `timestamp` for time-range queries.

## Configuration

Settings are in `src/config.py`.

| Setting | Value | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Must match the advertised listener in `docker-compose.yml` |
| `KAFKA_TOPIC` | `heartbeats` | Created automatically with 3 partitions on the first message |
| `KAFKA_CONSUMER_GROUP` | `db-writer` | Consumer group id |
| `NUM_CUSTOMERS` | `5` | Number of fake customers |
| `MIN_VALID_HEART_RATE` / `MAX_VALID_HEART_RATE` | `30` / `220` | Validation limits |
| `ANOMALY_PROBABILITY` | `0.02` | Share of generated readings that are invalid on purpose |
| `SEND_INTERVAL_SECONDS` | `1` | Pause between batches |

The database host and port come from the `DB_HOST` and `DB_PORT` environment variables. They default to `localhost` and `5433` (the port PostgreSQL is published on). The dashboard container sets them to `postgres` and `5432`.

## Screenshots

| Step | Screenshot |
|---|---|
| Containers running | ![](docs/screenshots/01-docker-compose-ps.png) |
| Table schema | ![](docs/screenshots/02-heartbeats-table-schema.png) |
| Data generator output | ![](docs/screenshots/03-data-generator-output.png) |
| Producer output | ![](docs/screenshots/04-producer-output.png) |
| Kafka topic with 3 partitions | ![](docs/screenshots/05-kafka-topic-describe.png) |
| Duplicate insert skipped | ![](docs/screenshots/06-duplicate-insert-skipped.png) |
| Consumer output (stored and rejected) | ![](docs/screenshots/07-consumer-output.png) |
| Rows in the database | ![](docs/screenshots/08-database-rows.png) |
| Pipeline test results | ![](docs/screenshots/09-pipeline-test-results.png) |
| Streamlit dashboard | ![](docs/screenshots/10-streamlit-dashboard.png) |
| Historical queries | ![](docs/screenshots/11-historical-queries.png) |

## Troubleshooting

- **`NoBrokersAvailable` or a connection that works once and then fails.** Kafka is not reachable at the address it advertises. Check that `docker compose ps` shows `kafka` as `Up`, and that `KAFKA_ADVERTISED_LISTENERS` is `localhost:9092` when your scripts run on the host. Inside Docker you would use `kafka:9092` instead.
- **`ModuleNotFoundError: No module named 'src'`.** Run scripts from the repository root with `python -m src.<name>`, not `python src/<name>.py`.
- **Port 5432 is already in use.** That is why PostgreSQL is published on 5433.
- **The consumer is slow to start or prints old readings.** On its first run, the group `db-writer` has no saved position, so it reads everything still stored in Kafka (`auto_offset_reset="earliest"`). Afterwards it resumes from the last committed offset.
- **`<` and `tail` do not work in PowerShell.** Use `Get-Content file | command` for input redirection and `--tail N` for Docker logs.
- **Why the dashboard runs in Docker.** On the development machine, a Windows Application Control policy blocked pandas' compiled files, so the dashboard runs in a Linux container instead.
- **Chart and table show different times.** The chart axis uses the browser's local time, while the table shows the stored UTC value. They are the same moment.