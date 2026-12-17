# CDC guide

SQL Server CDC copies database changes to change tables via SQL Server Agent. Debezium takes an initial snapshot then reads changes, publishing to `factorypulse.FactoryPulse.dbo.ProductionOrders` with before/after images, operation and source metadata. `r`, `c`, `u`, and `d` mean snapshot, create, update and delete. Kafka may also contain a null-value tombstone after a delete; it is not itself a row change.

For streamed SQL Server changes, the helper compares the fixed-width hexadecimal `(commit_lsn, change_lsn, event_serial_no)` tuple. A delete retains a marker so an older update cannot resurrect it. Initial snapshot rows are a baseline below all streamed changes, only for one initial snapshot lifecycle. Replays with equal versions must have identical contents; conflicting versions or missing metadata raise errors. Incremental snapshots, connector resets, and multiple source histories are outside this helper's guarantees and require a new controlled baseline. Ingestion time and Kafka offsets are not substituted for source order.

`merge_cdc_batch` applies this comparison in a Delta MERGE, retaining deleted rows as markers. It fails the microbatch on invalid or conflicting data so its checkpoint does not advance. `run_cdc_stream.py` consumes the Bronze Kafka table using a separate checkpoint. Use one writer per target and keep source identity and checkpoint stable. Kafka tombstones are ignored; delete envelopes carry the actual delete. Databricks integration assertions cover replay, ordering and conflicts. Live streaming checkpoint recovery remains unverified, so these checks do not establish an end-to-end exactly-once guarantee. Connector configuration uses local development credentials and plaintext; protect the Connect endpoint because its stored configuration includes the password.

## History and recovery

The Delta table `silver_order_history` stores every accepted version for each OrderID. The version sorts by snapshot or stream phase, commit LSN, change LSN and a zero-padded numeric serial. The source must have a single continuous history. A source rebuild can reuse LSNs and cannot be identified reliably from a Kafka offset. Kafka ingestion checks the connector name, database, schema, table and JSON key against the order image. Raw Kafka null values remain in Bronze and are skipped by the ledger.

The writer compares the operation and canonical before and resulting images. It removes identical duplicates, rejects conflicting versions across the entire history and inserts unseen rows in one MERGE. The view `silver_orders_cdc` ranks versions per key and retains the latest delete marker. Filter on `deleted = false` for current active rows. If the checkpoint update fails after the MERGE, replay with the same checkpoint. Existing rows match and the insert does nothing. Only one writer may run because validation and insertion are separate statements. History grows with every version. Deleting it would weaken replay protection.

## Upgrade from the previous current-state table

1. Stop the old Silver writer. Preserve Bronze, its checkpoint, connector offsets and the original Silver table.
2. Use a fresh schema. For the same source lifecycle, create a Delta copy of the complete original Bronze Kafka table in it. For a reset, start a separate source history with a fresh initial snapshot and new Kafka topics or an isolated broker. Never combine histories.
3. Run the new CDC notebook with a fresh checkpoint. The old physical table cannot be safely converted into history because earlier versions have been discarded.
4. Compare live keys, statuses and deletes against the source at a common cutoff. Resume Bronze ingestion into the new schema with coverage across the cutoff, then switch consumers. Keep the old schema for rollback. If Bronze or Kafka retention has gaps, use a fresh baseline.
5. On conflict, inspect the failed batch in Bronze by Kafka topic, partition, offset and key. Preserve evidence and resolve the conflicting source data before replaying a corrected copy into an isolated schema. Restarting unchanged will fail again.

See the [Debezium SQL Server source metadata reference](https://debezium.io/documentation/reference/stable/connectors/sqlserver.html).
## Change lifecycle

```mermaid
flowchart LR
  A[Initial snapshot] --> B[Order history]
  C[Create or update] --> B
  D[Delete envelope] --> B
  B --> E[Latest source version per order]
  E --> F[Active orders]
  E --> G[Retained delete markers]
  H[Conflicting version] --> I[Fail batch and preserve checkpoint]
```
