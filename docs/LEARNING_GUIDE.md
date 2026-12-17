# Learning guide

Study in this order:

1. `database/schema/02_tables.sql`: relational entities, keys and checks; inputs are SQL statements, output is database tables. Follow with the seed and CDC scripts.
2. `src/factorypulse/events.py`: event contract, validation and seeded generation. `generate_events(count, seed)` yields dictionaries; `serialize` validates and produces JSON. `simulator/generate_events.py` writes JSONL or sends messages to Kafka. Its command-line options control count, seed, frequency and destination.
3. `docker/docker-compose.yml` and the connector template: containers and networking connect SQL Server, Kafka and Debezium. The connector produces CDC envelopes consumed by later stages.
4. `src/factorypulse/cdc.py`: `parse_change` converts an envelope to a source version; `reconcile` compares it against current state. Study snapshots, LSN ordering, deletes and idempotency. `merge_cdc_batch` in the pipeline applies this idea to Delta, but has not been integration-tested.
5. `src/factorypulse/pipeline.py`: `bronze_batch`, `silver_batch`, and `gold_batch` take Spark and configuration, and produce Delta tables. Study `select`, `withColumn`, `groupBy`, `agg`, `dropDuplicates` and `saveAsTable`. Follow the notebook's call order and inspect each output.
6. `tests/`: fixtures and assertions show how deterministic inputs exercise contracts. Study the documentation and then extend integration tests and CDC processing.

## Follow the files

| File | Input and key parameters | Output and next step |
|---|---|---|
| `database/schema/01_database.sql` | A SQL Server connection with database creation rights. | Creates `FactoryPulse`; run the table script next. `IF DB_ID` avoids replacing an existing database. |
| `database/schema/02_tables.sql` | The database created above. | Tables, foreign keys, checks and indexes. Read the seed script to see example rows. `REFERENCES` and `CHECK` enforce relational rules. |
| `database/seed/01_seed.sql` | Existing tables. | Reproducible sample records, including a quality measurement and downtime interval. The CDC snapshot can read the seeded order. |
| `database/cdc/01_enable.sql` | Database and SQL Server Agent. | Enables database and order-table CDC. Debezium reads the resulting change tables. |
| `database/cdc/02_demo.sql` | Seeded product and line, unused order ID 999. | Creates, updates and deletes an order; fails if the ID is occupied. Inspect Kafka after running it. |
| `docker/docker-compose.yml` | Environment variables, Docker, local ports. | Local SQL Server, Kafka and Connect containers. `depends_on` and health checks order startup; volumes retain state. |
| `docker/debezium/connector.template.json` and `scripts/register_connector.py` | Connector configuration and `SA_PASSWORD`. | Registers the SQL Server connector. It publishes order change envelopes to Kafka. |
| `src/factorypulse/events.py` | `count`, `seed`, event dictionaries. | `generate_events` yields reproducible events; `validate_event` returns errors and `serialize` emits JSON. This contract feeds the simulator and Silver validation. |
| `simulator/generate_events.py` | `--count`, `--seed`, `--interval`, `--output`, `--kafka`, `--topic`. | Validated JSONL or Kafka messages. `--count 0` is continuous; signals request graceful shutdown. |
| `simulator/kafka_consumer.py` | `--bootstrap`, `--topic`. | Logs raw Kafka keys and values for investigation, including tombstones. It is not a production consumer. |
| `src/factorypulse/cdc.py` | Debezium JSON dictionaries. | `parse_change` returns a source version and row image; `reconcile` orders two changes. Study tuples and the retained delete flag before reading `merge_cdc_batch`. |
| `src/factorypulse/security.py` | Protocol, mechanism and secret scope. | Builds the TLS and SASL options used by the Bronze reader. Never print the returned mapping. |
| `src/factorypulse/pipeline.py` | Databricks `spark`, table namespace, paths and Kafka settings. | Bronze raw records, Silver validated events and CDC state, and Gold tables. The entry points use `select`, `withColumn`, `groupBy`, `Window`, `foreachBatch` and Delta `merge`. Checkpoint paths keep streaming progress. |
| `databricks/run_batch.py` and `databricks/batch_stage.py` | Notebook widgets for catalog, schema, input and stage. | Run the batch functions directly or as dependent job tasks. Check the tables and quality errors before reading Gold. |
| `databricks/run_stream.py`, `run_event_stream.py`, `run_cdc_stream.py` | Kafka settings or Bronze table plus separate checkpoints. | Three long-running queries. The scheduled `refresh_stream_gold.py` rebuilds metrics from streamed events. |
| `databricks/jobs/batch.yml` and `databricks.yml` | Bundle variables and authenticated workspace. | Six dependent Lakeflow tasks. Retries rerun a stage; use one concurrent batch run per schema. |
| `databricks/verify_integration.py` | A workspace, installed wheel and uploaded fixture path. | Assertions against an isolated schema for batch, CDC and replay; test tables remain for inspection. |
| `tests/` | Pytest; infrastructure tests additionally need opt-in environment variables and running services. | Repeatable contract checks and an optional SQL-to-Kafka test. A skipped test is not a passed integration. |
| `azure/storage/storage.bicep` | Explicit Azure deployment parameters. | Optional ADLS Gen2 account definition. Networking, identity and Unity Catalog must be configured separately. |

The Python `yield` keyword produces one event at a time; a seed makes the same pseudorandom sequence repeat. A Spark DataFrame describes a distributed computation: actions such as `count` and writes execute it. A Delta MERGE matches source rows to target keys and commits a table transaction. A streaming checkpoint records progress, but the application must still make its business writes safe on retry.

| Concept | English | Deutsch (B1) |
|---|---|---|
| CDC | Capturing changes made to source data. | Änderungen an Quelldaten erfassen. |
| Schema | The structure and types of data. | Die Struktur und Datentypen von Daten. |
| Idempotency | Repeating an operation has the same result. | Eine Wiederholung hat dasselbe Ergebnis. |
| Checkpoint | Saved progress used for recovery. | Ein gespeicherter Stand für den Neustart. |
| Quarantine | A place for records that failed validation. | Ein Bereich für ungültige Datensätze. |
| Merge | Insert or update a target using matching keys. | Daten mit passenden Schlüsseln einfügen oder ändern. |
