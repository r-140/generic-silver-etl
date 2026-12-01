package etl.domain

import etl.domain.dag.LoadDagBuilder
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class LoadDagBuilderSpec extends AnyFunSuite with Matchers:
  private def tbl(n: String) = TableSpec(TableName(n), Nil, List("id"), List("updated_at"), List("id", "updated_at"))

  test("builds topological stages respecting parent -> child FK order") {
    val tables = List(tbl("order_items"), tbl("orders"), tbl("customers"))
    val fks = Set(
      ForeignKey(childTable = TableName("orders"), parentTable = TableName("customers")),
      ForeignKey(childTable = TableName("order_items"), parentTable = TableName("orders")),
      ForeignKey(childTable = TableName("customers"), parentTable = TableName("customers"))
    )

    val stages = LoadDagBuilder.build(tables, fks).toOption.get
    stages.map(_.tables.map(_.name.value)) shouldBe List(
      List("customers"),
      List("orders"),
      List("order_items")
    )
  }

  test("fails fast on cyclic foreign keys") {
    val tables = List(tbl("a"), tbl("b"))
    val fks = Set(
      ForeignKey(TableName("a"), TableName("b")),
      ForeignKey(TableName("b"), TableName("a"))
    )

    LoadDagBuilder.build(tables, fks).left.toOption.get shouldBe a[EtlError.CyclicDependencyError]
  }
