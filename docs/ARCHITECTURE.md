# Architecture

```mermaid
flowchart LR
  SQL[SQL Server] -->|CDC tables| D[Debezium Connect]
  S[Python simulator] --> K[Kafka]
  D --> K
  K -. reachable broker needed .-> B[Databricks Bronze]
  T[Tagged test events] --> A[Aiven Kafka]
  A -->|AvailableNow| B
  B --> ES[Silver stream events]
  B --> CH[CDC history]
  CH --> CV[Latest order view]
  ES --> GS[Gold stream metrics]
  GS --> EX[Snapshot export]
  EX --> UI[Streamlit]
  F[JSONL fixture] --> B2[Batch Bronze]
  B2 --> S2[Silver events and quarantine]
  S2 --> G[Gold daily metrics]
  G --> EX
```

SQL Server, Kafka and Connect run locally under Compose. Kafka advertises separate host and container listeners. Databricks runs remotely and cannot reach `localhost` on your computer. Production needs reachable managed Kafka or a private network, authentication, TLS, firewall rules and compatible compute. ADLS Gen2 is accessed through Unity Catalog managed storage or an external location with a storage credential. Streaming code lands raw Kafka messages and merges order CDC and factory events into separate Silver tables. A separately scheduled batch refresh derives Gold tables from the event stream's Silver table.

Batch overwrites its three layers for the supplied input, making a repeated full run deterministic in content. It is a demonstration, not an incremental ingestion system. Bronze hashes the source path and content, which collapses identical lines from the same file only when consumers deduplicate; Silver deduplicates by event ID. Source history is not retained across full batch replacements. Batch execution metrics are appended to pipeline_runs separately.
