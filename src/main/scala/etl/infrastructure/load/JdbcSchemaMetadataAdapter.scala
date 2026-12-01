package etl.infrastructure.load

import etl.domain.*
import etl.domain.ports.SchemaMetadataPort
import java.sql.{Connection, SQLException}
import scala.collection.mutable
import scala.util.Using
import scala.util.control.NonFatal

final class JdbcSchemaMetadataAdapter(
  connectionProvider: () => Connection,
  schemaName: String = "public"
) extends SchemaMetadataPort:

  override def fetchForeignKeys(tables: Set[TableName]): Either[EtlError, Set[ForeignKey]] =
    if tables.isEmpty then Right(Set.empty)
    else
      try
        Using.resource(connectionProvider()) { conn =>
          val sql =
            """SELECT
              |  tc.table_name  AS child_table,
              |  ccu.table_name AS parent_table
              |FROM information_schema.table_constraints AS tc
              |JOIN information_schema.constraint_column_usage AS ccu
              |  ON ccu.constraint_name = tc.constraint_name
              | AND ccu.table_schema = tc.table_schema
              |WHERE tc.constraint_type = 'FOREIGN KEY'
              |  AND tc.table_schema = ?""".stripMargin

          Using.resource(conn.prepareStatement(sql)) { ps =>
            ps.setString(1, schemaName)
            Using.resource(ps.executeQuery()) { rs =>
              val fks = mutable.Set.empty[ForeignKey]
              while rs.next() do
                val child  = TableName(rs.getString("child_table"))
                val parent = TableName(rs.getString("parent_table"))
                if tables.contains(child) && tables.contains(parent) then
                  fks += ForeignKey(child, parent)
              Right(fks.toSet)
            }
          }
        }
      catch
        case sqlEx: SQLException if Set("08001", "08006", "57P03").contains(sqlEx.getSQLState) =>
          Left(EtlError.TransientStorageError(s"Transient metadata error: ${sqlEx.getMessage}", sqlEx))
        case NonFatal(ex) =>
          Left(EtlError.FatalDatabaseError(s"Failed to introspect FKs: ${ex.getMessage}", ex))
