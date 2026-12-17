# Data model

ProductionLines contain Machines. ProductionOrders reference a line and a Product. ProductionEvents reference an order, machine and FactoryShift and record quantity. MachineStatusHistory records status intervals; QualityMeasurements record a measurement and pass/fail for an order and machine. SQL constraints and indexes are in `database/schema/02_tables.sql`; timestamps are UTC by convention.

Simulator event version 1 has `event_id` (UUID), `event_type`, `event_timestamp` (timezone-aware ISO 8601), `event_version`, and `payload`. Required payload fields vary by type, defined in `src/factorypulse/events.py`. It emits ordered example cycles with a completed or cancelled order, but does not enforce database foreign keys or model concurrent operations; its IDs are illustrative.

Gold daily units sum `quantity` for `production_completed` events, also grouped by machine and by the supplied shift ID. Quality checks count `quality_recorded` events; failures count those with `passed=false`; failure rate is failures divided by checks, or NULL when there are no checks. Daily order trends count distinct IDs with creation, completion or cancellation events on that date; these are activity counts, not current order state. All date buckets use UTC. Counts represent events, not independently verified physical output.

`gold_order_state_events` takes the latest creation, production start, completion or cancellation event for each order and maps it to planned, running, completed or cancelled. Orders with simultaneous lifecycle timestamps are excluded because ordering is ambiguous. `gold_order_counts` counts those inferred states; sum its rows for the total. These are event-derived estimates and can differ from the SQL Server CDC current state if events are missing or sources disagree.

Downtime intervals are calculated only for a stop or failure immediately followed by a start for the same machine. The duration is the difference in seconds between those timestamps. Open intervals, consecutive stop/failure records, and machines with simultaneous status events are excluded because their duration or ordering is ambiguous. Intervals can cross dates and are not apportioned to daily buckets. The simulator does not ensure state transitions are realistic, so these metrics are illustrative.
## SQL Server relationships

```mermaid
erDiagram
  ProductionLines ||--o{ Machines : contains
  ProductionLines ||--o{ ProductionOrders : schedules
  Products ||--o{ ProductionOrders : specifies
  ProductionOrders ||--o{ ProductionEvents : produces
  Machines ||--o{ ProductionEvents : records
  FactoryShifts ||--o{ ProductionEvents : covers
  Machines ||--o{ MachineStatusHistory : reports
  ProductionOrders ||--o{ QualityMeasurements : receives
  Machines ||--o{ QualityMeasurements : measures
```
