package etl.domain.ports

import etl.domain.*

/** Prepares database-independent deltas from Bronze input and the Silver snapshot. */
trait SilverTransformPort:
  /** Returns a handle owned by the infrastructure adapters.
    *
    * @param replayFromSilver whether to reload an existing Silver snapshot in full
    */
  def computeDelta(
    runId: String,
    datasetId: DatasetId,
    spec: TableSpec,
    replayFromSilver: Boolean
  ): Either[EtlError, DatasetHandle]

/** Reads foreign-key dependencies from the target schema. */
trait SchemaMetadataPort:
  def fetchForeignKeys(tables: Set[TableName]): Either[EtlError, Set[ForeignKey]]

/** Applies one table delta and reports affected rows after successful completion. */
trait TargetLoadPort:
  def loadTable(runId: String, spec: TableSpec, delta: DatasetHandle): Either[EtlError, LoadMetrics]

/** Supplies metadata and load ports configured for the same database. */
trait TargetStorageFactory:
  def metadataPort: SchemaMetadataPort
  def loadPort: TargetLoadPort

/** Delivers terminal batch notifications and reports delivery errors. */
trait OrchestratorPort:
  def notifySuccess(runId: String, datasetId: DatasetId, metrics: List[LoadMetrics], durationMs: Long): Either[EtlError, Unit]
  def notifyFailure(runId: String, datasetId: DatasetId, error: EtlError): Either[EtlError, Unit]
