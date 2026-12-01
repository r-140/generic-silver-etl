package etl.infrastructure.load

import etl.domain.*
import etl.domain.ports.TargetLoadPort
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import java.sql.{Connection, SQLException}
import scala.util.Using

trait TableMergeStrategy:
  def loadToStagingAndMerge(conn: Connection, runId: String, spec: TableSpec, delta: DataFrame): Long

final class PostgresUpsertStrategy(
  jdbcUrl: String,
  user: String,
  pass: String,
  jdbcPartitions: Int = 4
) extends TableMergeStrategy:

  override def loadToStagingAndMerge(conn: Connection, runId: String, spec: TableSpec, delta: DataFrame): Long =
    val target  = spec.name.value
    val safeRun = runId.replaceAll("[^a-zA-Z0-9]", "_")
    val staging = s"stg_${target}_$safeRun"
    val cols    = spec.businessColumns
    val pks     = spec.primaryKeys
    val nonPks  = cols.filterNot(pks.contains)

    Using.resource(conn.createStatement()) { stmt =>
      stmt.execute(s"DROP TABLE IF EXISTS $staging")
      stmt.execute(s"CREATE UNLOGGED TABLE $staging (LIKE $target INCLUDING DEFAULTS)")
    }
    conn.commit()

    try
      delta.select(cols.map(col)*)
        .coalesce(jdbcPartitions)
        .write
        .format("jdbc")
        .mode("append")
        .option("url", jdbcUrl)
        .option("user", user)
        .option("password", pass)
        .option("driver", "org.postgresql.Driver")
        .option("dbtable", staging)
        .save()

      val updateClause =
        if nonPks.nonEmpty then
          s"DO UPDATE SET ${nonPks.map(c => s"$c = EXCLUDED.$c").mkString(", ")}"
        else
          "DO NOTHING"

      val mergeSql =
        s"""INSERT INTO $target (${cols.mkString(", ")})
           |SELECT ${cols.mkString(", ")} FROM $staging
           |ON CONFLICT (${pks.mkString(", ")}) $updateClause""".stripMargin

      val affected = Using.resource(conn.createStatement())(_.executeUpdate(mergeSql).toLong)
      conn.commit()
      affected
    finally
      Using.resource(conn.createStatement())(_.execute(s"DROP TABLE IF EXISTS $staging"))
      conn.commit()

final class RedshiftMergeStrategy(
  s3TempBucket: String,
  iamRole: String
) extends TableMergeStrategy:

  override def loadToStagingAndMerge(conn: Connection, runId: String, spec: TableSpec, delta: DataFrame): Long =
    val target  = spec.name.value
    val safeRun = runId.replaceAll("[^a-zA-Z0-9]", "_")
    val staging = s"stg_${target}_$safeRun"
    val s3Stage = s"$s3TempBucket/redshift-stage/$staging"
    val cols    = spec.businessColumns
    val pkJoin  = spec.primaryKeys.map(pk => s"$target.$pk = $staging.$pk").mkString(" AND ")

    delta.select(cols.map(col)*).write.mode("overwrite").parquet(s3Stage)

    Using.resource(conn.createStatement()) { stmt =>
      stmt.execute(s"CREATE TEMP TABLE $staging (LIKE $target)")
      stmt.execute(s"COPY $staging (${cols.mkString(", ")}) FROM '$s3Stage' IAM_ROLE '$iamRole' FORMAT AS PARQUET")
      stmt.execute(s"DELETE FROM $target USING $staging WHERE $pkJoin")
      val inserted = stmt.executeUpdate(s"INSERT INTO $target (${cols.mkString(", ")}) SELECT ${cols.mkString(", ")} FROM $staging").toLong
      stmt.execute(s"DROP TABLE IF EXISTS $staging")
      conn.commit()
      inserted
    }

final class StagingTargetLoadAdapter(
  connectionProvider: () => Connection,
  mergeStrategy: TableMergeStrategy
) extends TargetLoadPort:

  override def loadTable(runId: String, spec: TableSpec, deltaHandle: DatasetHandle): Either[EtlError, LoadMetrics] =
    val delta = deltaHandle.unsafeUnwrap[DataFrame]
    if delta.isEmpty then Right(LoadMetrics(spec.name, 0L))
    else
      try
        Using.resource(connectionProvider()) { conn =>
          conn.setAutoCommit(false)
          try
            val affected = mergeStrategy.loadToStagingAndMerge(conn, runId, spec, delta)
            Right(LoadMetrics(spec.name, affected))
          catch
            case ex: Throwable =>
              conn.rollback()
              throw ex
        }
      catch
        case sqlEx: SQLException if Set("40P01", "40001", "08006", "1023").contains(sqlEx.getSQLState) =>
          Left(EtlError.TransientStorageError(s"Transient DB error [${sqlEx.getSQLState}]: ${sqlEx.getMessage}", sqlEx))
        case ex: Throwable =>
          Left(EtlError.FatalDatabaseError(s"DB load failed for ${spec.name.value}: ${ex.getMessage}", ex))
