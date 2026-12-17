# FactoryPulse

FactoryPulse is a manufacturing data engineering demo that moves production events and SQL Server change data into Delta tables, then derives operational metrics. It combines a local SQL Server, Debezium and Kafka stack with Python event generation and Databricks batch and streaming pipelines.

## Verified capabilities

| Area | Result |
| --- | --- |
| Python unit and regression suite | Latest recorded run: 23 passed, 2 skipped |
| Batch and Delta workflow | Six dependent tasks passed on Databricks Free Edition serverless compute |
| Live Kafka ingestion | Aiven Free Kafka to Databricks Bronze succeeded with SASL_SSL, SCRAM-SHA-512, a private CA and an `AvailableNow` trigger; five synthetic events were published and at least five matching Bronze rows were asserted |
| Paid Azure resources | Not used for the verification above |
| Production readiness | Deployment, long-running recovery and operational controls still require environment-specific validation |

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    SQL[(SQL Server)] -->|CDC| DBZ[Debezium Connect]
    SIM[Python event simulator] -->|factory events| K[(Kafka)]
    DBZ -->|order changes| K
    JSONL[JSONL batch fixture] --> BR[Bronze raw]
  end

  K -->|SASL_SSL / AvailableNow| BK[Bronze Kafka]
  BK --> ES[Silver events]
  BK --> OH[Silver order history]
  OH --> OV[Current orders view]
  ES --> SG[Gold stream metrics]

  BR --> SE[Silver events]
  BR --> SQ[Silver quarantine]
  SE --> BG[Gold daily metrics]
```

FactoryPulse contains two processing paths. The deterministic batch path validates a JSONL fixture and rebuilds Bronze, Silver, quarantine and Gold tables. The streaming path ingests Kafka into Bronze and processes factory events and order CDC into separate Silver tables. On Databricks Free Edition, scheduled `AvailableNow` runs process available data in bounded increments; this is not a continuous low-latency service.

## What it demonstrates

- Schema validation, malformed-record quarantine and deterministic daily production and quality metrics.
- Idempotent CDC history with source-LSN ordering, duplicate replay handling, conflict detection and retained delete markers.
- Kafka authentication with SASL_SSL, configurable SCRAM or PLAIN mechanisms, private CA certificates and hostname verification.
- A six-task Databricks bundle for batch processing and a separate Kafka-to-Bronze integration job.
- Docker Compose services for SQL Server Developer Edition, Apache Kafka and Debezium Connect.

The sample data is illustrative. It does not model live plant equipment, concurrent production activity or independently verified physical output.

## Quick start

### Python checks and event generation

Python 3.10 or later is required. The commands below use the virtual environment directly, so PowerShell activation policy does not need to be changed.

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe simulator/generate_events.py --count 20 --output events.jsonl
```

On Linux or macOS, use `python3 -m venv .venv` and `./.venv/bin/python` in place of the Windows interpreter path.

### Local SQL Server, Kafka and Debezium

```powershell
Copy-Item .env.example docker/.env
# Edit docker/.env and replace the local SQL Server password.
docker compose --env-file docker/.env -f docker/docker-compose.yml up -d
docker compose --env-file docker/.env -f docker/docker-compose.yml ps
```

Run the SQL scripts in order: `database/schema/01_database.sql`, `database/schema/02_tables.sql`, `database/seed/01_seed.sql` and `database/cdc/01_enable.sql`. SQL Server Agent must be running for CDC. Register the Debezium connector with `scripts/register_connector.py` after setting `SA_PASSWORD` in the process environment. The connector template uses local development networking and is not intended for public exposure.

The simulator can publish events to the local broker with:

```powershell
.\.venv\Scripts\python.exe simulator/generate_events.py --count 20 --kafka 127.0.0.1:9092
```

Stop the stack with `docker compose --env-file docker/.env -f docker/docker-compose.yml down`. Named volumes remain so database and Kafka data persist. Removing volumes deletes that data.

### Databricks Free Edition

The batch notebooks use the Spark runtime supplied by Databricks; Spark does not need to be installed locally. Upload the wheel and `sample_data/events.jsonl` to a Unity Catalog volume, then provide their paths as the `wheel_path` and `input_path` bundle variables. The `free` target uses the `workspace` catalog and serverless notebook tasks.

The live Aiven test helper expects these environment variables: `DATABRICKS_CLI` if the CLI is not on `PATH`, `DATABRICKS_PROFILE`, `DATABRICKS_HOST` if interactive sign-in is needed, `DATABRICKS_CONFIG_FILE` if using a non-default profile file, `FACTORYPULSE_KAFKA_BOOTSTRAP` and `FACTORYPULSE_KAFKA_USERNAME`. It prompts for the Kafka password without placing it in command arguments. See the [Databricks guide](docs/DATABRICKS_GUIDE.md) for deployment steps and current verification details.

## Tests and CI

Run the local checks with:

```powershell
python -m pytest -q
ruff check src simulator scripts tests
ruff format --check src simulator scripts tests databricks
python -m build
docker compose --env-file .env.example -f docker/docker-compose.yml config --quiet
```

The optional SQL Server/Kafka integration test requires the local services, `sqlcmd`, Kafka Python dependencies and `FACTORYPULSE_INTEGRATION=1`. It changes the local test database and emits CDC records. A CI workflow is included under `.github/workflows`; a Gitea Actions runner must be enabled to execute it in Gitea.

## Limitations and security

- The Free Edition Kafka test verifies bounded ingestion, not continuous streaming or checkpoint recovery after retention gaps.
- CDC tombstone records are skipped; deletes must be represented by Debezium delete envelopes. See the [CDC recovery guide](docs/CDC_GUIDE.md) before upgrading an existing Silver writer.
- The Azure Bicep template is included for review but was not deployed. Production deployment needs approved resources, networking, credentials, permissions, alerting and recovery procedures.
- Compose services bind to loopback and use plaintext Kafka for local development. Do not expose them to the internet.
- Keep `docker/.env`, passwords and tokens out of Git. `.env.example` contains placeholders only.

## Project layout

```text
src/factorypulse/       Event validation, CDC ordering, pipeline and Kafka security helpers
databricks/             Batch, streaming and integration notebooks
databricks/jobs/        Databricks bundle job definitions
database/               SQL Server schema, seed data, CDC setup and verification queries
docker/                 SQL Server, Kafka and Debezium Compose configuration
simulator/              Synthetic factory event generator and Kafka consumer
sample_data/             Deterministic JSONL batch fixture
tests/                  Unit, regression and opt-in infrastructure tests
docs/                   Architecture, setup, data model, testing and recovery guides
azure/storage/          Azure storage infrastructure template
```

## Further reading

- [Architecture](docs/ARCHITECTURE.md)
- [Getting started](docs/GETTING_STARTED.md)
- [Data model](docs/DATA_MODEL.md)
- [Testing](docs/TESTING.md)
- [Databricks deployment and streaming](docs/DATABRICKS_GUIDE.md)
- [CDC ordering and recovery](docs/CDC_GUIDE.md)
- [Azure deployment notes](docs/AZURE_DEPLOYMENT.md)
