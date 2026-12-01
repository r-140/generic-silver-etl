---
name: observability-telemetry
description: Driver JSON logging, MDC correlation, and batch metrics for Prometheus and Grafana.
---

# Observability

- Keep SLF4J, MDC, and metric transport in infrastructure or bootstrap. Wrap the transform and load ports at the composition root.
- Emit single-line JSON on stdout through the Spark Log4j 2 backend. Scope `run_id`, `dataset_id`, and `target_db` to the job, `dag_stage` to the load stage, and `table_name` to one table. Restore scoped values on failure.
- Use INFO for job and stage boundaries, per-table timings and affected rows, and callback delivery. Use WARN for scheduled transient retries and failed metric delivery. Use ERROR for terminal failures and include a stable error code and transient flag. Keep payloads, business data, credentials, and raw exception messages out of lifecycle logs.
- Publish in the driver's cleanup path, before exiting. Keep delivery bounded and preserve the ETL outcome. Keep labels bounded and omit run IDs from metric labels.
- Push a snapshot per dataset and target. Use gauges for values that reset each run. Keep the last-success timestamp in a separate grouping key so a failed run cannot erase it. Do not query these gauges with counter functions such as `rate()`.

| Gauge | Additional labels | Meaning |
| --- | --- | --- |
| `etl_job_success` | | 1 for a successful ETL, 0 for a failed ETL |
| `etl_job_duration_seconds` | | Driver runtime before publishing metrics |
| `etl_phase_duration_seconds` | `phase`, `table` | Time spent in the driver port call, including load retries |
| `etl_db_rows_affected` | `table` | Rows reported by a completed database load |
| `etl_transient_retries` | `port` | Retries scheduled in the latest run |
| `etl_last_success_timestamp_seconds` | `snapshot` | Unix timestamp of the most recent successful batch |

Report counts from operations that already measure them. Adding Spark actions for Bronze, deduplication, or quarantine counts requires reviewing the execution cost and semantics first. Update Grafana and the README when a metric contract changes.
