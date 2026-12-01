package etl.domain

/** A batch failure with a stable diagnostic code and retry classification. */
enum EtlError(val code: String, val isTransient: Boolean, val message: String):
  case CyclicDependencyError(cycle: List[TableName])
      extends EtlError("CYCLIC_FK", false, s"Cyclic FK detected: ${cycle.map(_.value).mkString(" -> ")}")

  case SchemaMismatchError(override val message: String)
      extends EtlError("SCHEMA_MISMATCH", false, message)

  case PayloadParseError(override val message: String)
      extends EtlError("PAYLOAD_PARSE_ERROR", false, message)

  case TransientStorageError(override val message: String, cause: Throwable)
      extends EtlError("TRANSIENT_IO", true, message)

  case FatalDatabaseError(override val message: String, cause: Throwable)
      extends EtlError("FATAL_DB", false, message)
