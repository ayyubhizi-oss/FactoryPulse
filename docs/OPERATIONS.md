# Operating FactoryPulse

## Windows quick commands

Run `./scripts/factorypulse.ps1 setup` in PowerShell 7 with Python 3.13 installed. Set `FACTORYPULSE_PYTHON` to an interpreter path if the Windows launcher is absent. The default environment is on D. Use `-EnvironmentPath` to override it.

| Action | Command |
|---|---|
| Offline tests | `./scripts/factorypulse.ps1 test` |
| Container and connector health | `./scripts/factorypulse.ps1 health` |
| SQL and Kafka checks | `./scripts/factorypulse.ps1 integration` |
| Export batch data | `./scripts/factorypulse.ps1 snapshot` |
| Launch analytics | `./scripts/factorypulse.ps1 dashboard` |

## Data refresh

Use the FACTORYPULSE CLI profile or set DATABRICKS_PROFILE. The snapshot command imports an export notebook to the signed-in user's workspace, submits a serverless run and reads the JSON file from the existing Unity Catalog volume. Set FACTORYPULSE_VOLUME to override /Volumes/workspace/fp_integration_setup/assets. Allow access only to intended readers. The export contains synthetic analytical records and rejection reasons. The local copy stays under ignored snapshots/current.json.

Run `python scripts/snapshot.py factorypulse_free_test` after the batch report succeeds. For Kafka use `python scripts/snapshot.py SCHEMA --stream` with the schema from the integration result. Each exported table is capped at 10,000 rows. Export while writers are idle. Duplicate Silver IDs, failed jobs and inconsistent daily Gold totals prevent replacement of the local copy. Select Databricks snapshot and refresh the dashboard. Offline demo always uses a separate 30-day simulation.

## Troubleshooting

| Symptom | Action |
|---|---|
| No Docker engine | Start Docker Desktop with Linux containers. Check `docker info` and available memory. |
| Kafka starting | Inspect `docker compose -f docker/docker-compose.yml logs --tail 30 kafka`. Wait for the broker to finish recovery. Preserve volumes. |
| Connector failed | Check SQL Agent, CDC tables, reader permissions and the task status. Registration generates and rotates a local reader password unless CDC_PASSWORD is set for an existing reader. Connect persists its config. Keep its API private. |
| SASL rejected | Check the broker's SASL port and service account. Update the secret through the CLI prompt. |
| Stream stopped | Inspect the failed topic and offset, preserve checkpoints, and follow the CDC recovery guide. |
| No dashboard history | Use a batch snapshot with pipeline_runs. Offline data has no measured job runs or CDC ledger. |
| Mixed or outdated results | Only export after a successful report. Gold tables are refreshed separately. |

## Operations queries

Run against the Free Edition batch schema.

```sql
SELECT event_date, units_completed, quality_checks, quality_failure_rate
FROM workspace.factorypulse_free_test.gold_daily ORDER BY event_date DESC;

SELECT machine_id, SUM(units_completed) AS units
FROM workspace.factorypulse_free_test.gold_machine_daily
GROUP BY machine_id ORDER BY units DESC;

SELECT execution_id, stage, status, seconds, rows, rejected, recorded_at
FROM workspace.factorypulse_free_test.pipeline_runs
ORDER BY recorded_at DESC LIMIT 50;

SELECT error, COUNT(*) AS rejects
FROM workspace.factorypulse_free_test.silver_quarantine
GROUP BY error ORDER BY rejects DESC;
```

## Upgrade

Use a fresh schema and checkpoints for v1 if older Silver IDs were stored with noncanonical spelling. Rebuild from complete Bronze history and compare counts before switching. Never mix source lifecycles. Keep an existing CDC ledger for rollback.
