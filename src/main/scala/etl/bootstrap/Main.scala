package etl.bootstrap

import etl.application.DatasetEtlUseCase
import etl.domain.*
import etl.domain.ports.*
import etl.infrastructure.config.JsonPayloadParser
import etl.infrastructure.load.*
import etl.infrastructure.orchestrator.*
import etl.infrastructure.resilience.RetryingLoadDecorator
import etl.infrastructure.spark.SparkSilverTransformAdapter
import org.apache.spark.sql.SparkSession
import java.sql.DriverManager
import etl.infrastructure.observability.RunTelemetry
import org.slf4j.{LoggerFactory, MDC}
import scala.util.control.NonFatal

object Main:
  def main(args: Array[String]): Unit =
    val logger = LoggerFactory.getLogger(getClass)
    val rawPayload = sys.env.get("JOB_PAYLOAD").orElse(args.headOption).getOrElse("")
    JsonPayloadParser.parse(rawPayload) match
      case Left(err) =>
        logger.error(s"Invalid job payload error_code=${err.code} is_transient=${err.isTransient}")
        sys.exit(1)
      case Right(payload) =>
        val exitCode = run(payload, logger)
        if exitCode != 0 then sys.exit(exitCode)

  private def run(payload: JobPayload, logger: org.slf4j.Logger): Int =
    MDC.put("run_id", payload.runId)
    MDC.put("dataset_id", payload.datasetId.value)
    MDC.put("target_db", payload.targetDb.toString.toLowerCase(java.util.Locale.ROOT))
    val telemetry = new RunTelemetry(payload.datasetId, payload.targetDb, sys.env.get("PUSHGATEWAY_URL"))
    val start = System.nanoTime()
    var succeeded = false
    logger.info("ETL started")
    try
      val sparkBuilder = SparkSession.builder()
        .appName("GenericSilverEtl")
        .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))

      sys.env.get("S3_ENDPOINT").foreach { endpoint =>
        sparkBuilder
          .config("spark.hadoop.fs.s3a.endpoint", endpoint)
          .config("spark.hadoop.fs.s3a.endpoint.region", sys.env.getOrElse("AWS_REGION", "us-east-1"))
          .config("spark.hadoop.fs.s3a.access.key", sys.env.getOrElse("AWS_ACCESS_KEY_ID", "minioadmin"))
          .config("spark.hadoop.fs.s3a.secret.key", sys.env.getOrElse("AWS_SECRET_ACCESS_KEY", "minioadmin"))
          .config("spark.hadoop.fs.s3a.path.style.access", "true")
          .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      }

      val spark = sparkBuilder.getOrCreate()
      val result = try execute(payload, telemetry, spark)
      finally spark.stop()

      result match
        case Right(_) =>
          succeeded = true
          logger.info("ETL finished status=succeeded")
          0
        case Left(err) =>
          logger.error(s"ETL failed error_code=${err.code} is_transient=${err.isTransient}")
          1
    catch
      case NonFatal(ex) =>
        logger.error(s"ETL failed error_code=DRIVER_FAILURE is_transient=false exception_type=${ex.getClass.getSimpleName}")
        1
    finally
      try telemetry.publish((System.nanoTime() - start) / 1e9, succeeded)
      finally MDC.clear()

  private def execute(payload: JobPayload, telemetry: RunTelemetry, spark: SparkSession)
      : Either[EtlError, List[LoadMetrics]] =
    val silverBucket = sys.env.getOrElse("SILVER_BUCKET", "s3a://etl-lake/silver")
    val pgUrl        = sys.env.getOrElse("PG_URL", "jdbc:postgresql://localhost:5432/oltp")
    val pgUser       = sys.env.getOrElse("PG_USER", "etl")
    val pgPass       = sys.env.getOrElse("PG_PASS", "etl")
    val callbackUrl  = sys.env.getOrElse("ORCHESTRATOR_CALLBACK_URL", "http://localhost:8080/callback")

    val transformPort = telemetry.transform(new SparkSilverTransformAdapter(spark, silverBucket))

    val pgFactory = new TargetStorageFactory:
      override val metadataPort: SchemaMetadataPort =
        new JdbcSchemaMetadataAdapter(() => DriverManager.getConnection(pgUrl, pgUser, pgPass))
      override val loadPort: TargetLoadPort =
        telemetry.load(new RetryingLoadDecorator(
          new StagingTargetLoadAdapter(
            () => DriverManager.getConnection(pgUrl, pgUser, pgPass),
            new PostgresUpsertStrategy(pgUrl, pgUser, pgPass)
          ),
          onRetry = () => telemetry.retry("load")
        ))

    val rsUrl     = sys.env.getOrElse("RS_URL", pgUrl)
    val rsFactory = new TargetStorageFactory:
      override val metadataPort: SchemaMetadataPort =
        new JdbcSchemaMetadataAdapter(() => DriverManager.getConnection(rsUrl))
      override val loadPort: TargetLoadPort =
        telemetry.load(new RetryingLoadDecorator(
          new StagingTargetLoadAdapter(
            () => DriverManager.getConnection(rsUrl),
            new RedshiftMergeStrategy(
              sys.env.getOrElse("TEMP_BUCKET", "s3a://etl-lake/temp"),
              sys.env.getOrElse("RS_IAM_ROLE", "arn:aws:iam::000000000000:role/RedshiftRole")
            )
          ),
          onRetry = () => telemetry.retry("load")
        ))

    val orchestratorPort = new RetryingOrchestratorDecorator(new HttpOrchestratorAdapter(callbackUrl), onRetry = () => telemetry.retry("orchestrator"))

    val useCase = new DatasetEtlUseCase(
      transformPort    = transformPort,
      storageFactories = Map(TargetDb.Postgres -> pgFactory, TargetDb.Redshift -> rsFactory),
      orchestratorPort = orchestratorPort,
      stageRunner = (level, run) => telemetry.stage(level)(run())
    )

    useCase.execute(payload)
