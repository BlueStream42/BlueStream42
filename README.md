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

The continuous Spark consumer reads `log_topic`, parses JSON and prints records
with validation results. Rebuild the analyzer after changing its source.

### JSON validation (issue #14)

The contract follows `LogEvent` and `nginx.conf`. All eight fields must be present
and non-null. Original field names and the raw `message` are retained:

| Field | Type and rule |
| --- | --- |
| `time` | ISO-8601 string with timezone, e.g. `2026-10-26T03:44:05+00:00`; `Z` and optional 1–6 fractional digits are accepted |
| `remote_addr` | Nonblank string, not `-` |
| `remote_user` | String; empty or `-` is allowed |
| `request` | Nonblank string, not `-` |
| `status` | JSON integer, HTTP status 100–599 |
| `body_bytes_sent` | Nonnegative 64-bit JSON integer, measured in bytes |
| `http_user_agent` | String; empty or `-` is allowed |
| `http_x_forwarded_for` | String; empty or `-` is allowed |

`event_time` is a parsed Spark timestamp displayed in UTC. Invalid dates and
timestamps without a timezone are rejected. There is currently no response-time
field or duration unit in this contract. Unknown extra fields are ignored.

Handling rule: retain every record in the console output, including invalid
records. `is_valid` is true only when `validation_errors` is empty. Malformed JSON
or parser type failures are captured in `_corrupt_record`; missing/null fields,
bad timestamps and invalid numeric ranges get explicit error reasons. Bad input
does not stop parsing. This console output is diagnostic, not a durable quarantine.
Future metrics must filter on `is_valid = true`; they must not count rejected rows.

Run isolated validation tests (requires Java and PySpark, but no Kafka):

```powershell
poetry run python -m unittest tests.test_analyzer_validation -v
```

The existing `test` Docker target does not include Java. To test using the analyzer
image's Java runtime and current local source without rebuilding or modifying the
running pipeline:

```powershell
docker compose run --rm -T --no-deps -v "${PWD}/src:/app/src:ro" -v "${PWD}/tests:/app/tests:ro" analyzer /venv/bin/python -m unittest tests.test_analyzer_validation -v
```

## Current verification

- The Kafka producer integration test passed.
- A sample ingester record was read back from Kafka.
- The analyzer receives its Kafka address from Docker Compose.
- The analyzer image builds successfully.
- Spark 4.1.1 starts and correctly processes a three-row sample.

These checks do not yet verify a complete NGINX-to-Spark pipeline.
