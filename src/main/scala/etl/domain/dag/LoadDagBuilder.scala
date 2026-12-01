package etl.domain.dag

import etl.domain.*
import scala.annotation.tailrec

object LoadDagBuilder:
  /** Groups requested tables into deterministic stages, with each parent before its children.
    *
    * Ignores self-references and foreign keys outside the requested table set.
    * Returns a typed error if a cycle prevents a complete ordering.
    */
  def build(tables: List[TableSpec], fks: Set[ForeignKey]): Either[EtlError, List[LoadStage]] =
    val tableMap   = tables.map(t => t.name -> t).toMap
    val validNames = tableMap.keySet

    val edges = fks.filter(fk =>
      fk.childTable != fk.parentTable &&
      validNames.contains(fk.childTable) &&
      validNames.contains(fk.parentTable)
    )

    val initialInDegree: Map[TableName, Int] =
      validNames.map(t => t -> edges.count(_.childTable == t)).toMap

    val childrenOf: Map[TableName, Set[TableName]] =
      edges.groupMap(_.parentTable)(_.childTable)

    @tailrec
    def loop(
      level: Int,
      inDegree: Map[TableName, Int],
      acc: List[LoadStage]
    ): Either[EtlError, List[LoadStage]] =
      if inDegree.isEmpty then Right(acc.reverse)
      else
        val ready = inDegree.collect { case (t, 0) => t }.toList.sortBy(_.value)
        if ready.isEmpty then Left(EtlError.CyclicDependencyError(inDegree.keys.toList))
        else
          val readySet = ready.toSet
          val nextInDegree = (inDegree -- readySet).map { case (node, deg) =>
            val decrements = ready.count(parent => childrenOf.getOrElse(parent, Set.empty).contains(node))
            node -> (deg - decrements)
          }
          val stage = LoadStage(level, ready.map(tableMap))
          loop(level + 1, nextInDegree, stage :: acc)

    loop(1, initialInDegree, Nil)
