---
name: target-db-loading
description: Generic FK DAG execution and Staging-to-Target merge strategies for Postgres and Redshift.
---

# Generic DAG Load & Target Merge Strategies

1. **Generic Topological DAG:**
   - Fetch active FKs via `SchemaMetadataPort`. Ignore self-referencing FKs (`child == parent`).
   - Run Kahn's algorithm in `domain` (`LoadDagBuilder`) to produce sequential `LoadStage`s (`parent` before `child`).
2. **Staging-to-Target Isolation:**
   - Never write directly to target tables.
   - **Postgres:** Create `UNLOGGED TABLE stg_...` (visible across Spark JDBC executors), load delta via JDBC, execute `INSERT INTO target ... ON CONFLICT (pk) DO UPDATE SET ...`, drop staging in `finally`.
   - **Redshift:** Write delta Parquet to S3 staging prefix, execute `CREATE TEMP TABLE stg_...`, `COPY`, `DELETE FROM target USING stg_...`, `INSERT INTO target`, drop staging in `finally`.
