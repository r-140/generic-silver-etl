---
name: spark-silver-delta
description: Generic Spark Silver Parquet state store, deterministic deduplication, late arrivals, and delta calculation.
---

# Generic Spark Silver & Deterministic Deduplication

1. **Deterministic Deduplication:**
   - Compute canonical SHA-256 hash `_row_hash` over sorted `businessColumns`.
   - Partition by `primaryKeys`, order by `orderingColumns.map(_.desc_nulls_last) :+ col("_row_hash").asc`.
   - Keep `row_number() == 1`.
2. **Silver Parquet State Store & Late Arrivals:**
   - Union incoming deduplicated Bronze records with existing Silver Parquet snapshot and re-apply the exact same deterministic deduplication window.
   - Isolate delta via `left_anti` join on `(primaryKeys :+ "_row_hash")`.
   - Support `replayFromSilver = true` to emit Silver snapshot directly for disaster recovery.
3. **Planned extension. Time Window & Watermark for Late Arrivals:**
- Every `TableSpec` defines:
  - `watermarkColumn: String` (e.g., `event_ts` / `updated_at`) — business time used to measure lateness.
  - `lookbackWindow: FiniteDuration` (e.g., `7.days` or `48.hours`) — allowed lateness horizon.
- **Bounded Silver Partition Pruning:**
  - Partition Silver Parquet on S3 by `watermark_date = to_date(col(watermarkColumn))`.
  - Compute `watermarkThreshold = currentRunWatermark - lookbackWindow`.
  - **Drop/Quarantine Ultra-Late Records:** Incoming Bronze records with `watermarkColumn < watermarkThreshold` are routed to `s3://.../quarantine/<dataset>/<table>/<runId>/` and counted in `etl_late_records_dropped_total` (never silently corrupted or merged into frozen historical partitions).
  - **Pruned State Read:** Read ONLY Silver partitions where `watermark_date >= to_date(watermarkThreshold)` when unioning with Bronze for deterministic deduplication. Older partitions remain untouched.

