package etl.infrastructure.observability

import etl.domain.*
import etl.domain.ports.*
import org.slf4j.{LoggerFactory, MDC}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.Base64
import scala.collection.mutable
import scala.util.control.NonFatal

/** Collects driver-side metrics for one batch and optionally publishes them to Pushgateway. */
final class RunTelemetry(datasetId: DatasetId, targetDb: TargetDb, gateway: Option[String]):
  private val logger = LoggerFactory.getLogger(getClass)
  private val phases = mutable.LinkedHashMap.empty[(String, String), Double]
  private val rows = mutable.LinkedHashMap.empty[String, Long]
  private val retries = mutable.LinkedHashMap("load" -> 0, "orchestrator" -> 0)

  def transform(delegate: SilverTransformPort): SilverTransformPort =
    new SilverTransformPort:
      override def computeDelta(runId: String, datasetId: DatasetId, spec: TableSpec, replayFromSilver: Boolean)
          : Either[EtlError, DatasetHandle] =
        measure("transform", spec.name)(delegate.computeDelta(runId, datasetId, spec, replayFromSilver))

  def load(delegate: TargetLoadPort): TargetLoadPort =
    new TargetLoadPort:
      override def loadTable(runId: String, spec: TableSpec, delta: DatasetHandle): Either[EtlError, LoadMetrics] =
        measure("load", spec.name) {
          delegate.loadTable(runId, spec, delta).map { metrics =>
            rows(spec.name.value) = metrics.rowsAffected
            logger.info("Table load finished rows_affected={}", metrics.rowsAffected)
            metrics
          }
        }

  def stage[A](level: Int)(run: => Either[EtlError, A]): Either[EtlError, A] =
    scoped("dag_stage", level.toString) {
      logger.info("DAG stage started")
      val result = run
      if result.isRight then logger.info("DAG stage finished")
      result
    }

  def retry(port: String): Unit =
    retries(port) += 1

  /** Publishes the latest batch snapshot. Delivery failure is logged and leaves the ETL result intact. */
  def publish(durationSeconds: Double, succeeded: Boolean): Unit =
    gateway.foreach { endpoint =>
      try
        val group = s"/metrics/job/spark_silver_etl/dataset_id@base64/${encode(datasetId.value)}/target_db/${targetDb.toString.toLowerCase(java.util.Locale.ROOT)}"
        val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()
        send(client, endpoint, group, "PUT", snapshot(durationSeconds, succeeded))
        if succeeded then
          // A separate group retains this timestamp through subsequent failed batches.
          val timestamp = System.currentTimeMillis() / 1000.0
          send(client, endpoint, group + "/snapshot/last_success", "PUT",
            s"# TYPE etl_last_success_timestamp_seconds gauge\netl_last_success_timestamp_seconds $timestamp\n")
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          logger.warn("Metrics delivery interrupted")
        case NonFatal(ex) =>
          logger.warn("Metrics delivery failed type={}", ex.getClass.getSimpleName)
    }

  private def measure[A](phase: String, table: TableName)(run: => A): A =
    scoped("table_name", table.value) {
      val start = System.nanoTime()
      try run
      finally
        val seconds = (System.nanoTime() - start) / 1e9
        phases((phase, table.value)) = seconds
        logger.info(s"Phase finished phase=$phase duration_seconds=$seconds")
    }

  private def snapshot(durationSeconds: Double, succeeded: Boolean): String =
    def escape(value: String): String =
      value.replace("\\", "\\\\").replace("\n", "\\n").replace("\"", "\\\"")

    val success = if succeeded then 1 else 0
    val phaseSamples = phases.iterator.map { case ((phase, table), seconds) =>
      s"""etl_phase_duration_seconds{phase="$phase",table="${escape(table)}"} $seconds"""
    }
    val rowSamples = rows.iterator.map { case (table, count) =>
      s"""etl_db_rows_affected{table="${escape(table)}"} $count"""
    }
    val retrySamples = retries.iterator.map { case (port, count) =>
      s"""etl_transient_retries{port="$port"} $count"""
    }
    (Iterator(
      "# TYPE etl_job_duration_seconds gauge", s"etl_job_duration_seconds $durationSeconds",
      "# TYPE etl_job_success gauge", s"etl_job_success $success",
      "# TYPE etl_phase_duration_seconds gauge"
    ) ++ phaseSamples ++ Iterator("# TYPE etl_db_rows_affected gauge") ++ rowSamples ++
      Iterator("# TYPE etl_transient_retries gauge") ++ retrySamples).mkString("", "\n", "\n")

  private def encode(value: String): String =
    val encoded = Base64.getUrlEncoder.withoutPadding().encodeToString(value.getBytes(UTF_8))
    if encoded.isEmpty then "=" else encoded

  private def send(client: HttpClient, endpoint: String, group: String, method: String, body: String): Unit =
    val request = HttpRequest.newBuilder(URI.create(endpoint.stripSuffix("/") + group))
      .timeout(Duration.ofSeconds(5))
      .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
      .method(method, HttpRequest.BodyPublishers.ofString(body))
      .build()
    val response = client.send(request, HttpResponse.BodyHandlers.discarding())
    if response.statusCode() / 100 != 2 then
      throw new java.io.IOException(s"Pushgateway HTTP ${response.statusCode()}")

  private def scoped[A](key: String, value: String)(run: => A): A =
    val previous = MDC.get(key)
    MDC.put(key, value)
    try run
    finally
      if previous == null then MDC.remove(key)
      else MDC.put(key, previous)
