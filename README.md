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

## Ingester-to-analyzer connection

The ingester publishes JSON records to the Kafka topic:

```text
log_topic
```

The current sample record contains a timestamp:

```json
{"time": "2026-10-03T10:33:18+00:00"}
```

Containers connect to Kafka at `kafka:9093`. Applications running directly on the host computer connect at `localhost:9092`.

Spark requires this additional Kafka connector:

```text
org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1
```

The connector must be configured when Spark starts. Installing PySpark alone does not include it.

The continuous Spark consumer is not implemented yet. The next step is to configure the connector, read `log_topic`, and print the records before adding JSON parsing and analysis.

## Current verification

- The Kafka producer integration test passed.
- A sample ingester record was read back from Kafka.
- The analyzer receives its Kafka address from Docker Compose.
- The analyzer image builds successfully.
- Spark 4.1.1 starts and correctly processes a three-row sample.

These checks do not yet verify a complete NGINX-to-Spark pipeline.
