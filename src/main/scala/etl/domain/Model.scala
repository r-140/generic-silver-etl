package etl.domain

enum TargetDb:
  case Postgres, Redshift

opaque type DatasetId = String
object DatasetId:
  def apply(v: String): DatasetId = v
  extension (id: DatasetId) def value: String = id

opaque type TableName = String
object TableName:
  def apply(v: String): TableName = v
  extension (t: TableName) def value: String = t

opaque type DatasetHandle = Any
object DatasetHandle:
  def wrap(raw: Any): DatasetHandle = raw
  extension (h: DatasetHandle) def unsafeUnwrap[T]: T = h.asInstanceOf[T]

final case class TableSpec(
  name: TableName,
  s3InputPaths: List[String],
  primaryKeys: List[String],
  orderingColumns: List[String],
  businessColumns: List[String]
)

final case class JobPayload(
  runId: String,
  datasetId: DatasetId,
  targetDb: TargetDb,
  tables: List[TableSpec],
  replayFromSilver: Boolean = false
)

final case class ForeignKey(childTable: TableName, parentTable: TableName)
final case class LoadStage(level: Int, tables: List[TableSpec])
final case class LoadMetrics(table: TableName, rowsAffected: Long)
