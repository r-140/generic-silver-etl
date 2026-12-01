---
name: scala3-hexagonal
description: GoF pattern triggers and Scala 3 hexagonal wiring rules.
---

# GoF Pattern Selection Matrix (Scala 3)

| Trigger Condition | Mandatory Pattern | Scala 3 Implementation Rule |
| :--- | :--- | :--- |
| Selecting a cohesive family of target-DB components (`SchemaMetadataPort` + `TargetLoadPort`) for Postgres vs Redshift | **Abstract Factory** | Define `trait TargetStorageFactory` in `domain/ports`. Wire `Map[TargetDb, TargetStorageFactory]` in `bootstrap`. |
| Selecting write semantics (`PostgresUpsertStrategy` vs `RedshiftMergeStrategy`) | **Strategy** | Define `trait TableMergeStrategy` in `infrastructure/load`. Inject into `StagingTargetLoadAdapter` via constructor. |
| Adding cross-cutting concerns (transient-only retries, execution metrics) to any Port | **Decorator** | Implement `RetryingLoadDecorator` and `RetryingOrchestratorDecorator`. Compose in `bootstrap`. |
| Hiding Spark `DataFrame` from `domain` | **Adapter** | Expose `opaque type DatasetHandle` in `domain`; unwrap only inside `infrastructure`. |
| Constructing configs/payloads with >= 4 fields | **Named Defaults / Smart Constructor** | NEVER write Java-style `Builder` classes. Use `case class` with default values. |
