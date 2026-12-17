![FactoryPulse](docs/factorypulse.svg)

# FactoryPulse · Manufacturing analytics

How many units did each shift finish? Which machines stopped, and for how long? Did a replayed order update change yesterday's figures? FactoryPulse connects shop-floor events and SQL Server change data to Delta tables and a seven-page Streamlit dashboard.

[Quick start](#quick-start) · [Data model](docs/DATA_MODEL.md) · [Operations](docs/OPERATIONS.md) · [Testing](docs/TESTING.md) · [Release history](CHANGELOG.md)

![Offline production overview with daily output, machine totals and shift breakdown](docs/dashboard.png)

## Reference results

| Batch and live Kafka checks | Result |
| --- | ---: |
| Events in the reference cycle | 20 |
| Units completed | 44 |
| Quality checks | 4 |
| Failed checks | 1 |
| Failure rate | 25% |

The six-task batch workflow passed on Databricks Free Edition. A separate Aiven Free test verified the exact 20 new payloads, distinct Silver IDs, Gold totals and a restart with the same checkpoints. These tests use synthetic events. The local SQL Server connector runs separately from Aiven.

## Pipeline verification

| Path | Evidence |
| --- | --- |
| Local SQL Server → Debezium → Kafka | Initial snapshot, insert, update, delete and tombstone verified |
| Databricks batch | All six tasks succeeded and the dashboard export reconciled against Gold |
| Aiven → Bronze → Silver → Gold | 20 tagged events matched before and after checkpoint restart |
| CDC recovery | Five versions retained after checkpoint rebuild and a late update |

### Batch execution times

The following chart uses measured stage durations from the Free Edition batch snapshot. Stage durations exclude job startup and scheduling time.

![Dashboard view of six Databricks stage durations](docs/workflow.png)

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    SQL[(SQL Server)] -->|CDC| DBZ[Debezium Connect]
    SIM[Python simulator] --> K[(Local Kafka)]
    DBZ -->|order changes| K
    TEST[Integration notebook] --> A[(Aiven Kafka)]
    JSONL[JSONL batch fixture] --> BR[Bronze raw]
  end

  K -. reachable broker required .-> BK
  A -->|SASL_SSL| BK[Bronze Kafka]
  BK --> ES[Silver events]
  BK --> OH[Silver order history]
  OH --> OV[Current orders view]
  ES --> SG[Gold stream metrics]

  BR --> SE[Silver events]
  BR --> SQ[Silver quarantine]
  SE --> BG[Gold daily metrics]
  BG --> EX[Verified snapshot]
  SG --> EX
  EX --> UI[Streamlit]
  DEMO[Offline sample] --> UI
  style BR fill:#ffdbc1,color:#522800
  style BK fill:#ffdbc1,color:#522800
  style UI fill:#087f80,color:#fff
  style BG fill:#f9d96c,color:#302600
  style SG fill:#f9d96c,color:#302600
```

FactoryPulse contains two processing paths. The deterministic batch path validates a JSONL fixture and rebuilds Bronze, Silver, quarantine and Gold tables. The streaming path ingests Kafka into Bronze and processes factory events and order CDC into separate Silver tables. On Databricks Free Edition, scheduled `AvailableNow` runs process available data in bounded increments; this is not a continuous low-latency service.

## What it demonstrates

- Schema validation, malformed-record quarantine and deterministic daily production and quality metrics.
- Idempotent CDC history with source-LSN ordering, duplicate replay handling, conflict detection and retained delete markers.
- Kafka authentication with SASL_SSL, configurable SCRAM or PLAIN mechanisms, private CA certificates and hostname verification.
- A six-task batch workflow, a Kafka-to-Gold integration job and a separate CDC recovery job.
- Docker Compose services for SQL Server Developer Edition, Apache Kafka and Debezium Connect.

The sample data is illustrative. It does not model live plant equipment, concurrent production activity or independently verified physical output.

## Quick start

### Dashboard

The offline demo includes 3,600 synthetic events across 30 days, four machines and three shifts. Choose **Databricks snapshot** to explore exported results. See [refresh instructions](docs/OPERATIONS.md). All times are UTC.

```powershell
./scripts/factorypulse.ps1 setup
./scripts/factorypulse.ps1 dashboard
```

Open [the local dashboard](http://127.0.0.1:8501). The Windows helper defaults to drive D. On other platforms install the dashboard extra in an activated virtual environment and run `python -m streamlit run dashboard/app.py`.

### Python checks and event generation

Python 3.10 or later is required. The commands below use the virtual environment directly, so PowerShell activation policy does not need to be changed.

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,dashboard]"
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

Run the SQL scripts in order: `database/schema/01_database.sql`, `database/schema/02_tables.sql`, `database/seed/01_seed.sql` and `database/cdc/01_enable.sql`. SQL Server Agent must be running for CDC. Register the Debezium connector with `scripts/register_connector.py` after setting `SA_PASSWORD` in the process environment. The registration script creates a dedicated CDC reader. The connector template uses local development networking and is not intended for public exposure.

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

The optional SQL Server/Kafka integration test requires the local services, `sqlcmd`, Kafka Python dependencies and `FACTORYPULSE_INTEGRATION=1`. It changes the local test database and emits CDC records. GitHub and Gitea workflows run the offline suite on a configured runner.

## Limitations and security

- The Free Edition Kafka test verifies bounded ingestion and clean restart. Retention gaps and abrupt cluster loss remain untested.
- CDC tombstone records are skipped; deletes must be represented by Debezium delete envelopes. See the [CDC recovery guide](docs/CDC_GUIDE.md) before upgrading an existing Silver writer.
- The Azure Bicep template is included for review but was not deployed. Production deployment needs approved resources, networking, credentials, permissions, alerting and recovery procedures.
- Compose services bind to loopback and use plaintext Kafka for local development. Do not expose them to the internet.
- Keep `docker/.env`, passwords and tokens out of Git. `.env.example` contains placeholders only.

## Project layout

```text
dashboard/              Streamlit views, filters and analytics
src/factorypulse/       Event validation, CDC ordering, pipeline and Kafka security helpers
databricks/             Batch, streaming and integration notebooks
databricks/jobs/        Databricks bundle job definitions
database/               SQL Server schema, seed data, CDC setup and verification queries
docker/                 SQL Server, Kafka and Debezium Compose configuration
simulator/              Synthetic factory event generator and Kafka consumer
sample_data/            Deterministic JSONL batch fixture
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

[All rights reserved](LICENSE).
