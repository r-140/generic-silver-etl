package etl.infrastructure.spark

import etl.domain.*
import etl.domain.ports.SilverTransformPort
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.*
import scala.util.control.NonFatal

final class SparkSilverTransformAdapter(
  spark: SparkSession,
  silverBaseBucket: String
) extends SilverTransformPort:

  override def computeDelta(
    runId: String,
    datasetId: DatasetId,
    spec: TableSpec,
    replayFromSilver: Boolean
  ): Either[EtlError, DatasetHandle] =
    try
      val silverPath   = s"$silverBaseBucket/${datasetId.value}/${spec.name.value}"
      val silverExists = pathExists(silverPath)

      if replayFromSilver && silverExists then
        Right(DatasetHandle.wrap(spark.read.parquet(silverPath).drop("_row_hash")))
      else
        val rawBronze   = spark.read.json(spec.s3InputPaths*)
        val dedupBronze = deterministicDeduplicate(rawBronze, spec)

        val (mergedSilver, deltaDf) =
          if !silverExists then
            (dedupBronze, dedupBronze)
          else
            val currentSilver = spark.read.parquet(silverPath)
            val combined      = currentSilver.unionByName(dedupBronze, allowMissingColumns = true)
            val resolved      = deterministicDeduplicate(combined, spec)
            val joinCols      = spec.primaryKeys :+ "_row_hash"
            // Cut the delta lineage before replacing the Silver files it reads.
            val delta = resolved.join(currentSilver.select(joinCols.map(col)*), joinCols, "left_anti")
              .localCheckpoint(eager = true)
            (resolved, delta)

        val tempSilverPath = s"${silverPath}_tmp_$runId"
        mergedSilver.write.mode("overwrite").parquet(tempSilverPath)
        replaceSilverDirectory(tempSilverPath, silverPath)

        Right(DatasetHandle.wrap(deltaDf.drop("_row_hash")))
    catch
      case NonFatal(ex) =>
        Left(EtlError.TransientStorageError(s"Spark Silver error on ${spec.name.value}: ${ex.getMessage}", ex))

  private def deterministicDeduplicate(df: DataFrame, spec: TableSpec): DataFrame =
    val hashCols = spec.businessColumns.sorted.map(c => coalesce(col(c).cast("string"), lit("NULL")))
    val hashExpr = sha2(concat_ws("||", hashCols*), 256)
    val withHash = df.withColumn("_row_hash", hashExpr)

    val orderExprs = spec.orderingColumns.map(c => col(c).desc_nulls_last) :+ col("_row_hash").asc
    val windowSpec = Window.partitionBy(spec.primaryKeys.map(col)*).orderBy(orderExprs*)

    withHash
      .withColumn("_rn", row_number().over(windowSpec))
      .filter(col("_rn") === 1)
      .drop("_rn")

  private def pathExists(s3Path: String): Boolean =
    val uri = new java.net.URI(s3Path)
    val fs  = org.apache.hadoop.fs.FileSystem.get(uri, spark.sparkContext.hadoopConfiguration)
    fs.exists(new org.apache.hadoop.fs.Path(s3Path))

  private def replaceSilverDirectory(tempPath: String, targetPath: String): Unit =
    val uri = new java.net.URI(targetPath)
    val fs  = org.apache.hadoop.fs.FileSystem.get(uri, spark.sparkContext.hadoopConfiguration)
    val tgt = new org.apache.hadoop.fs.Path(targetPath)
    val tmp = new org.apache.hadoop.fs.Path(tempPath)
    if fs.exists(tgt) then fs.delete(tgt, true)
    if !fs.rename(tmp, tgt) then
      throw new java.io.IOException("Could not publish the Silver snapshot")
