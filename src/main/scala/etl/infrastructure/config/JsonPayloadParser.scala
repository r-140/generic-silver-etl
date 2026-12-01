package etl.infrastructure.config

import etl.domain.*
import scala.util.control.NonFatal

object JsonPayloadParser:
  def parse(rawJson: String): Either[EtlError, JobPayload] =
    try
      val root = ujson.read(rawJson)
      val targetDb = root("targetDb").str.toLowerCase match
        case "postgres" => TargetDb.Postgres
        case "redshift" => TargetDb.Redshift
        case other      => throw new IllegalArgumentException(s"Unknown targetDb: $other")

      val tables = root("tables").arr.toList.map { t =>
        TableSpec(
          name            = TableName(t("name").str),
          s3InputPaths    = t("s3InputPaths").arr.toList.map(_.str),
          primaryKeys     = t("primaryKeys").arr.toList.map(_.str),
          orderingColumns = t("orderingColumns").arr.toList.map(_.str),
          businessColumns = t("businessColumns").arr.toList.map(_.str)
        )
      }

      Right(
        JobPayload(
          runId            = root("runId").str,
          datasetId        = DatasetId(root("datasetId").str),
          targetDb         = targetDb,
          tables           = tables,
          replayFromSilver = root.obj.get("replayFromSilver").exists(_.bool)
        )
      )
    catch
      case NonFatal(ex) => Left(EtlError.PayloadParseError(s"Invalid job payload JSON: ${ex.getMessage}"))
