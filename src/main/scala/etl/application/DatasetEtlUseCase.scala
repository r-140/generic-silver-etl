package etl.application

import etl.domain.*
import etl.domain.dag.LoadDagBuilder
import etl.domain.ports.*
import scala.util.control.NonFatal

/** Transforms a batch, loads its tables in dependency order, and reports the terminal result. */
final class DatasetEtlUseCase(
  transformPort: SilverTransformPort,
  storageFactories: Map[TargetDb, TargetStorageFactory],
  orchestratorPort: OrchestratorPort,
  stageRunner: (Int, () => Either[EtlError, List[LoadMetrics]]) => Either[EtlError, List[LoadMetrics]] =
    (_, run) => run()
):
  /** Attempts one terminal notification after the transform and load phases finish. */
  def execute(payload: JobPayload): Either[EtlError, List[LoadMetrics]] =
    val startMs = System.currentTimeMillis()

    val result: Either[EtlError, List[LoadMetrics]] =
      try
        for
          factory <- storageFactories.get(payload.targetDb)
                       .toRight(EtlError.SchemaMismatchError(s"Unsupported DB: ${payload.targetDb}"))
          fks     <- factory.metadataPort.fetchForeignKeys(payload.tables.map(_.name).toSet)
          stages  <- LoadDagBuilder.build(payload.tables, fks)
          deltas  <- traverseEither(payload.tables)(spec =>
                       transformPort.computeDelta(payload.runId, payload.datasetId, spec, payload.replayFromSilver)
                         .map(spec.name -> _)
                     ).map(_.toMap)
          metrics <- runStagesSequentially(payload.runId, stages, deltas, factory.loadPort)
        yield metrics
      catch
        case NonFatal(ex) => Left(EtlError.FatalDatabaseError(s"Unexpected failure: ${ex.getMessage}", ex))

    val durationMs = System.currentTimeMillis() - startMs
    result match
      case Right(metrics) =>
        orchestratorPort.notifySuccess(payload.runId, payload.datasetId, metrics, durationMs)
        Right(metrics)
      case Left(err) =>
        orchestratorPort.notifyFailure(payload.runId, payload.datasetId, err)
        Left(err)

  private def runStagesSequentially(
    runId: String,
    stages: List[LoadStage],
    deltas: Map[TableName, DatasetHandle],
    loadPort: TargetLoadPort
  ): Either[EtlError, List[LoadMetrics]] =
    traverseEither(stages) { stage =>
      stageRunner(stage.level, () =>
        traverseEither(stage.tables) { spec =>
          loadPort.loadTable(runId, spec, deltas(spec.name))
        }
      )
    }.map(_.flatten)

  private def traverseEither[A, B](items: List[A])(f: A => Either[EtlError, B]): Either[EtlError, List[B]] =
    items.foldLeft[Either[EtlError, List[B]]](Right(Nil)) { (acc, item) =>
      for
        list <- acc
        res  <- f(item)
      yield res :: list
    }.map(_.reverse)
