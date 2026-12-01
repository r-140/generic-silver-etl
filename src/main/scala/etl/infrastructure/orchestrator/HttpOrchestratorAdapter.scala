package etl.infrastructure.orchestrator

import etl.domain.*
import etl.domain.ports.OrchestratorPort
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import scala.annotation.tailrec
import org.slf4j.LoggerFactory
import scala.util.control.NonFatal

final class HttpOrchestratorAdapter(
  callbackUrl: String,
  client: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
) extends OrchestratorPort:

  override def notifySuccess(
    runId: String,
    datasetId: DatasetId,
    metrics: List[LoadMetrics],
    durationMs: Long
  ): Either[EtlError, Unit] =
    val json = ujson.Obj(
      "status"     -> "SUCCEEDED",
      "runId"      -> runId,
      "datasetId"  -> datasetId.value,
      "durationMs" -> durationMs,
      "metrics"    -> ujson.Arr.from(metrics.map(m => ujson.Obj("table" -> m.table.value, "rowsAffected" -> m.rowsAffected)))
    )
    postEvent(json.render())

  override def notifyFailure(
    runId: String,
    datasetId: DatasetId,
    error: EtlError
  ): Either[EtlError, Unit] =
    val json = ujson.Obj(
      "status"      -> "FAILED",
      "runId"       -> runId,
      "datasetId"   -> datasetId.value,
      "errorCode"   -> error.code,
      "message"     -> error.message,
      "isTransient" -> error.isTransient
    )
    postEvent(json.render())

  private def postEvent(body: String): Either[EtlError, Unit] =
    try
      val req = HttpRequest.newBuilder()
        .uri(URI.create(callbackUrl))
        .header("Content-Type", "application/json")
        .timeout(Duration.ofSeconds(10))
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()

      val resp = client.send(req, HttpResponse.BodyHandlers.ofString())
      resp.statusCode() match
        case code if code >= 200 && code < 300 => Right(())
        case code if Set(429, 502, 503, 504).contains(code) =>
          Left(EtlError.TransientStorageError(s"Orchestrator HTTP $code", new RuntimeException(s"HTTP $code")))
        case code =>
          Left(EtlError.FatalDatabaseError(s"Orchestrator rejected callback HTTP $code: ${resp.body()}", new RuntimeException(s"HTTP $code")))
    catch
      case NonFatal(ex) =>
        Left(EtlError.TransientStorageError(s"Orchestrator network error: ${ex.getMessage}", ex))

final class RetryingOrchestratorDecorator(
  delegate: OrchestratorPort,
  maxAttempts: Int = 3,
  baseBackoffMs: Long = 500L,
  onRetry: () => Unit = () => ()
) extends OrchestratorPort:
  private val logger = LoggerFactory.getLogger(getClass)


  override def notifySuccess(runId: String, datasetId: DatasetId, metrics: List[LoadMetrics], durationMs: Long): Either[EtlError, Unit] =
    withRetry(() => delegate.notifySuccess(runId, datasetId, metrics, durationMs))

  override def notifyFailure(runId: String, datasetId: DatasetId, error: EtlError): Either[EtlError, Unit] =
    withRetry(() => delegate.notifyFailure(runId, datasetId, error))

  @tailrec
  private def withRetry(fn: () => Either[EtlError, Unit], attempt: Int = 1): Either[EtlError, Unit] =
    fn() match
      case right @ Right(_) =>
        logger.info("Orchestrator callback delivered")
        right
      case Left(err) if err.isTransient && attempt < maxAttempts =>
        onRetry()
        logger.warn(s"Retry scheduled port=orchestrator attempt=${attempt + 1} max_attempts=$maxAttempts error_code=${err.code}")
        Thread.sleep(baseBackoffMs * (1L << (attempt - 1)) + scala.util.Random.nextLong(200L))
        withRetry(fn, attempt + 1)
      case left @ Left(err) =>
        logger.error(s"Callback delivery failed error_code=${err.code} is_transient=${err.isTransient}")
        left
