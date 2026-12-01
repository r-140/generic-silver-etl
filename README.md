## Why this project exists

This project grew out of my exploration of transformers and Llion Jones's
writing. As I studied how language models generate code token by token, I
started asking a practical question: how can I give a coding model enough
context to make sound local decisions and carry them consistently across
a codebase?

A model can plan a change and generate working code. The challenge is
keeping earlier design decisions in view as the task moves across files.
In this ETL, for example, database-specific merge logic belongs in a
Strategy, Spark details stay behind an Adapter, and metrics and retries
wrap existing ports as Decorators. Dependencies are passed through
constructors and wired in the entry point. Each decision is easy to
describe on its own. Applying all of them consistently is what makes the
project a useful test.

The repository explores a way to reduce the risk of instructions getting
lost in the middle of a long context. `AGENTS.md` keeps the architectural
constraints and verification checklist short. Focused guides explain
which rules apply to the code being changed and why. The aim is to make
the guidance specific enough to act on and the results concrete enough
to check.

I chose Scala 3 because much of the Scala code I encounter still uses
Scala 2 idioms. Writing useful instructions means learning the language
well enough to explain when a case class with named arguments is simpler
than a Builder, or when a factory method should enforce an invariant.

The Silver ETL gives these ideas a concrete setting. It covers
deterministic deduplication, incremental loads, foreign-key ordering,
transient retries, and batch observability. A rerun with identical input
should produce an empty delta, and a failed metrics push should preserve
the ETL result. These are behaviors I can verify when reviewing a
model-generated change.

# Generic Silver ETL

A Scala 3 batch job that reads Bronze JSON from S3, deterministically deduplicates it into Silver Parquet, and loads changed rows into relational tables in foreign-key order. The local demo uses Spark 4.0.2 on Java 17, SeaweedFS, PostgreSQL, and an HTTP callback mock. A separate merge strategy targets Redshift.

## Run the demo

From the project directory, with Docker and Docker Compose installed:

```bash
docker compose up -d
docker compose logs -f spark-etl-job
```

The ETL container exits after one batch. The first run downloads Spark and resolves Maven dependencies. The seed container uploads the JSON Lines files from `local/sample-data/` to `s3a://etl-lake/bronze/`. SeaweedFS stores both Bronze and Silver data on the `s3-data` Docker volume. The demo JDBC URL sets `stringtype=unspecified` so PostgreSQL can parse string timestamps from the JSON fixtures into its timestamp columns.

Check the result:

```bash
docker compose exec postgres psql -U etl -d oltp -c \
  "SELECT customer_id, full_name FROM customers ORDER BY customer_id;
   SELECT count(*) AS orders FROM orders;
   SELECT count(*) AS order_items FROM order_items;"
```

The fixtures yield two customers, two orders, and three order items. Customer `c1` resolves to `Alice New`. The payload lists the children first, while the foreign-key DAG loads `customers`, `orders`, and `order_items` in that order. The first successful run should report 2, 2, and 3 affected rows. With unchanged inputs, a subsequent run against the same state should report zero affected rows:

```bash
docker compose restart spark-etl-job
```

## Observe a batch

Open [Grafana](http://localhost:3000/d/silver-etl/silver-etl) and sign in with the local default credentials, `admin` / `admin`. The provisioned **Silver ETL** dashboard shows the latest batch status, time since the last success, batch and per-table phase durations, rows affected, and retry counts. The panels populate after a batch publishes and Prometheus scrapes Pushgateway, usually within five seconds of delivery. [Prometheus](http://localhost:9090/) can query `etl_job_success{job="spark_silver_etl"}` directly.

Application logs are single-line JSON on stdout. Filter by `run_id` to follow a batch, and by `dag_stage` or `table_name` to locate a load. Terminal errors use an error code and a transient flag. Prometheus stores batch snapshots as gauges. Each run replaces its dataset/database snapshot, while a separate series tracks the last successful batch. A failed metrics push is logged without changing the batch exit code. Set `PUSHGATEWAY_URL` to publish metrics outside the demo.

## Simulate SQS locally

Compose includes ElasticMQ as an optional SQS-compatible service with a preconfigured `silver-etl-jobs` queue. Start it with:

```bash
docker compose --profile sqs up -d elasticmq
```

With AWS CLI installed, use dummy credentials and the local endpoint:

```bash
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
endpoint=http://localhost:9324
queue_url=$(aws --endpoint-url "$endpoint" sqs get-queue-url \
  --queue-name silver-etl-jobs --query QueueUrl --output text)
aws --endpoint-url "$endpoint" sqs send-message \
  --queue-url "$queue_url" --message-body '{"datasetId":"orders_bundle"}'
aws --endpoint-url "$endpoint" sqs receive-message --queue-url "$queue_url"
```

From another Compose service, use `http://elasticmq:9324` as the endpoint. The queue is a standalone smoke test. The ETL driver takes its full payload from `JOB_PAYLOAD` or the first CLI argument and has no queue consumer.

## Build and project layout

Run `sbt clean test doc` with JDK 17. In IntelliJ, select JDK 17 for both the Project SDK and the sbt JRE. The Scala 3 compiler targets Java 17. Spark's official artifacts use Scala 2.13 and are linked through Scala 3 interoperability.

| Path | Responsibility |
| --- | --- |
| `src/main/scala/etl/domain` | Domain types, ports, and the Kahn DAG planner |
| `src/main/scala/etl/application` | Batch workflow and terminal notification attempt |
| `src/main/scala/etl/infrastructure` | Spark, JDBC, HTTP, retries, and telemetry |
| `src/main/scala/etl/bootstrap` | Driver entry point and dependency wiring |
| `AGENTS.md`, `CLAUDE.md`, `.claude/skills/` | Shared engineering rules and focused implementation guidance |

The current Silver adapter rewrites the table snapshot. The watermark lookback and quarantine rules describe future work. For local troubleshooting after Silver advances but a database load fails, set `replayFromSilver` to `true` in the job payload to reload existing snapshots. Run batches for the same dataset and target sequentially.
