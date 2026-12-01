package etl.infrastructure.resilience

import etl.domain.*
import etl.domain.ports.TargetLoadPort
import scala.annotation.tailrec
import org.slf4j.LoggerFactory

final class RetryingLoadDecorator(
  delegate: TargetLoadPort,
  maxAttempts: Int = 3,
  baseBackoffMs: Long = 500L,
  onRetry: () => Unit = () => ()
) extends TargetLoadPort:
  private val logger = LoggerFactory.getLogger(getClass)


  override def loadTable(runId: String, spec: TableSpec, delta: DatasetHandle): Either[EtlError, LoadMetrics] =
    @tailrec
    def attempt(n: Int): Either[EtlError, LoadMetrics] =
      delegate.loadTable(runId, spec, delta) match
        case right @ Right(_) => right
        case Left(err) if err.isTransient && n < maxAttempts =>
          onRetry()
          logger.warn(s"Retry scheduled port=load attempt=${n + 1} max_attempts=$maxAttempts error_code=${err.code}")
          val jitter = scala.util.Random.nextLong(200L)
          Thread.sleep(baseBackoffMs * (1L << (n - 1)) + jitter)
          attempt(n + 1)
        case left @ Left(_) => left

    attempt(1)
