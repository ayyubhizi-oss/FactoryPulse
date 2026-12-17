# Getting started

Copy `.env.example` to `docker/.env`, replace the password, then run `docker compose -f docker/docker-compose.yml up -d` and `docker compose -f docker/docker-compose.yml ps`. SQL Server Developer Edition is licensed for development and testing, not production; confirm platform and licensing requirements before use.

Execute the SQL scripts in order: `database/schema/01_database.sql`, `database/schema/02_tables.sql`, `database/seed/01_seed.sql`, and `database/cdc/01_enable.sql` using SQL Server tools and the configured credentials. For example, from PowerShell use an installed `sqlcmd` with `-S localhost -U sa -C -i <script>` and supply the password interactively or via a protected environment variable. CDC requires SQL Server Agent to be running. Set `SA_PASSWORD` in the shell and run `python scripts/register_connector.py`; inspect `http://localhost:8083/connectors/factorypulse-sqlserver/status`. Run `database/cdc/02_demo.sql` and consume the CDC topic to observe changes.

Run the simulator with `python simulator/generate_events.py --count 20 --kafka 127.0.0.1:9092`; inspect with `python simulator/kafka_consumer.py`. Stop services with `docker compose -f docker/docker-compose.yml down`. Persistent volumes remain; removing them deletes database and Kafka data.
