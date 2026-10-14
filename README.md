# BlueStream42

The project uses NGINX, Apache Kafka, a Python log ingester, and a Spark analyzer.

## Prerequisites

Install:
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Git](https://git-scm.com/)

Start Docker Desktop before building containers or running tests that use Kafka.

For local Python development and code checks, also install:
- Python 3.14
- pipx
- Poetry, using `pipx install poetry`
- Node.js for the project's Pyright check

The Docker images install their own Python dependencies. The analyzer image also installs Java 21.

## Get the source code

```powershell
git clone https://github.com/BlueStream42/BlueStream42.git
cd BlueStream42
```

## Start the project

With Docker Desktop running:

```powershell
docker compose up --build
```

To stop the project, press Ctrl+C, then run:

```powershell
docker compose down
```

NGINX uses host port 80 by default.

### Windows: if port 80 is unavailable

Create `compose.override.yaml` in the project folder:

```yaml
services:
  nginx:
    ports: !override
      - "8080:80"
```

This requires Docker Compose 2.24.4 or later.

Keep this machine-specific file out of commits by adding the following line to `.git/info/exclude`:

```text
/compose.override.yaml
```

NGINX will then be available at http://localhost:8080.

## Local development dependencies

```powershell
poetry install
```

Check that the dependency configuration and lockfile agree:

```powershell
poetry check --lock
```

Running Spark directly on your computer also requires Java. The analyzer container already includes Java 21.

## Automated tests

Docker must be running because the Kafka integration test starts temporary containers.

Run tests from your local Python environment:

```powershell
poetry run pytest -v
```

Alternatively, build the test image:

```powershell
docker build . --target test --tag bluestream42-test
```

Run the tests inside Docker Desktop:

```powershell
docker run --rm -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal -v /var/run/docker.sock:/var/run/docker.sock bluestream42-test
```

The host override lets the test container reach the temporary containers created by Testcontainers.

## Code checks

Run these before committing:

```powershell
poetry run pyright
poetry run ruff check --fix
```

Pyright requires Node.js. Ruff's `--fix` option can change files; review those changes before committing.

## Analyzer runtime

The analyzer Docker image includes:
- Python 3.14
- Java 21
- PySpark 4.1.1

Build it with:

```powershell
docker compose build analyzer
```

Docker Compose passes the following setting to the analyzer:

```text
BOOTSTRAP_SERVER=kafka:9093
```

### Spark runtime check

Run this block in PowerShell:

```powershell
@'
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").appName("runtime-check").getOrCreate()
try:
    print("Spark version:", spark.version)
    print("Row count:", spark.range(3).count())
finally:
    spark.stop()
'@ | docker compose run --rm -T --no-deps analyzer /venv/bin/python3 -
```

Expected results include:

```text
Spark version: 4.1.1
Row count: 3
```

This checks basic Spark execution. It does not test Kafka consumption.

## Run and verify the Spark consumer

The analyzer uses Spark Structured Streaming to read `log_topic` from
Kafka and print message values as raw text. JSON parsing and analytics
are not implemented yet.

### Start Kafka and the analyzer

With Docker Desktop running, run these commands from the project folder:

```powershell
docker compose build analyzer
docker compose up -d kafka analyzer
docker compose logs -f analyzer
```

The analyzer configures this Kafka connector automatically:

```text
org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1
```

The first startup downloads the connector and its dependencies, so it
requires internet access. Recreated containers may need to download them again.

Docker Compose supplies `BOOTSTRAP_SERVER=kafka:9093`.
Applications running directly on the host computer use `localhost:9092`.

Press Ctrl+C to stop following the logs. The containers remain running.

### Publish a test record

In PowerShell, run the following block while Kafka and the analyzer are
running. It uses the existing LogEvent and LogProducer classes to publish
one synthetic record. It does not require NGINX or the ingester service
to be running.

```powershell
@'
from datetime import datetime, timezone
from bluestream42.ingester import LogEvent, LogProducer

event = LogEvent(
    time=datetime.now(timezone.utc),
    remote_addr="127.0.0.1",
    remote_user="-",
    request="GET /spark-consumer-check HTTP/1.1",
    status=200,
    body_bytes_sent=123,
    http_user_agent="SP-113-test",
    http_x_forwarded_for="-",
)

with LogProducer("kafka:9093") as producer:
    result = producer.send(event).get(timeout=15)
    print(f"Published to {result.topic}, offset {result.offset}")
'@ | docker compose exec -T analyzer /venv/bin/python3 -
```

The script prints the topic and offset after Kafka acknowledges the record.

### Confirm the result

```powershell
docker compose logs --since 2m analyzer
```

Allow a few seconds for processing. Look for a batch containing a
`message` column with `/spark-consumer-check` in the JSON text.
The timestamp, offset, and batch number will vary.

This verifies:

LogProducer → Kafka → Spark → console

It does not verify the full NGINX-to-Spark pipeline.

The consumer starts from the earliest records Kafka still retains when
starting a new query. This prototype uses a temporary checkpoint;
restarting it may print previously processed records again.

### Stop the analyzer

```powershell
docker compose stop analyzer
```

This leaves Kafka running. To stop and remove the project's containers
and network, run:

```powershell
docker compose down
```

## Current verification

- The ingester and analyzer images built successfully.
- All three existing automated tests passed after the runtime merge.
- Spark 4.1.1 passed a basic processing check.
- The Spark consumer printed a retained Kafka record.
- A fresh record published through LogProducer appeared in a new
  streaming batch.
- Pyright and Ruff passed for the consumer implementation.

These checks do not yet verify a complete NGINX-to-Spark pipeline.