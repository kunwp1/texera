/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.web.service

import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowSettings}
import org.apache.texera.amber.operator.{LogicalOp, TestOperators}
import org.apache.texera.amber.operator.reuse.ResultReuseSourceOpDesc
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI

class ResultReuseSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private val scope = ResultReuse.Scope(7L, 1, uid = 1, warehouseId = None)
  private val schema = Schema().add("x", AttributeType.INTEGER)

  override def beforeEach(): Unit = ResultReuse.forget()

  private def named[T <: LogicalOp](op: T, id: String): T = { op.setOperatorId(id); op }
  private def link(from: String, to: String): LogicalLink =
    LogicalLink(OperatorIdentity(from), PortIdentity(), OperatorIdentity(to), PortIdentity())

  // source -> model -> filter, and source -> other: "other" still needs the source.
  private def plan(code: String = "a"): LogicalPlanPojo = {
    val model = named(TestOperators.pythonOpDesc(), "model")
    model.code = model.code + s"\n# $code"
    LogicalPlanPojo(
      List(
        named(TestOperators.pythonSourceOpDesc(10), "source"),
        model,
        named(TestOperators.keywordSearchOpDesc("x", "k"), "filter"),
        named(TestOperators.keywordSearchOpDesc("x", "k"), "other")
      ),
      List(link("source", "model"), link("model", "filter"), link("source", "other")),
      opsToViewResult = List("filter", "model"),
      opsToReuseResult = List("source", "model", "filter", "other")
    )
  }

  private def remember(
      p: LogicalPlanPojo,
      id: String,
      settings: WorkflowSettings = WorkflowSettings(),
      in: ResultReuse.Scope = scope
  ): List[URI] =
    ResultReuse.put(
      in,
      id,
      ResultReuse.Stored(ResultReuse.signatures(p, settings)(id), new URI(s"vfs:///$id"), schema)
    )

  private def rewrite(
      p: LogicalPlanPojo,
      targets: List[String],
      settings: WorkflowSettings = WorkflowSettings(),
      in: ResultReuse.Scope = scope
  ) = ResultReuse.rewrite(in, p, settings, targets)

  "rewrite" should "leave a plan with nothing stored as it is" in {
    val p = plan()
    val r = rewrite(p, List("filter"))
    r.plan shouldBe p
    r.reused shouldBe empty
  }

  it should "read a stored operator, drop what only it needed, and drop its site" in {
    val p = plan()
    val alone = p.copy(
      links = p.links.filterNot(_.toOpId.id == "other"),
      operators = p.operators.filterNot(_.operatorIdentifier.id == "other")
    )
    remember(alone, "model")
    val r = rewrite(alone, List("filter"))
    r.reused shouldBe Set("model")
    r.plan.operators.map(_.operatorIdentifier.id).toSet shouldBe Set("model", "filter")
    r.plan.operators
      .find(_.operatorIdentifier.id == "model")
      .get shouldBe a[ResultReuseSourceOpDesc]
    r.plan.links.map(l => l.fromOpId.id -> l.toOpId.id) shouldBe List("model" -> "filter")
    // the reused result is already stored, so it is not viewed (copied) again
    r.plan.opsToViewResult shouldBe List("filter")
  }

  it should "view a reused target, and never let a reused operator rent a site" in {
    val p = plan()
    val sites = WorkflowSettings(operatorSites = Map("filter" -> "cpu"))
    remember(p, "filter", sites)
    val r = rewrite(p, List("filter"), sites)
    r.reused shouldBe Set("filter")
    r.plan.opsToViewResult shouldBe List("filter")
    r.settings.operatorSites shouldBe empty
  }

  it should "keep an upstream operator another branch still needs" in {
    val p = plan()
    remember(p, "model")
    val r = rewrite(p, List("filter", "other"))
    r.plan.operators.map(_.operatorIdentifier.id).toSet shouldBe Set(
      "source",
      "model",
      "filter",
      "other"
    )
    r.plan.links.map(l => l.fromOpId.id -> l.toOpId.id).toSet shouldBe Set(
      "model" -> "filter",
      "source" -> "other"
    )
  }

  it should "never drop a requested target, even one upstream of a stored result" in {
    val p = plan()
    remember(p, "filter")
    val r = rewrite(p, List("model"))
    r.reused shouldBe empty
    r.plan shouldBe p
  }

  it should "not reuse a result once the operator or its upstream changed" in {
    remember(plan("a"), "model")
    rewrite(plan("b"), List("filter")).reused shouldBe empty
  }

  it should "run an operator again when it moves to another machine" in {
    val p = plan()
    remember(p, "model")
    rewrite(
      p,
      List("filter"),
      WorkflowSettings(operatorSites = Map("model" -> "gpu"))
    ).reused shouldBe empty
  }

  it should "reuse only operators the request lists" in {
    val p = plan()
    remember(p, "model")
    rewrite(p.copy(opsToReuseResult = Nil), List("filter")).reused shouldBe empty
  }

  it should "not reuse across workflows, computing units, users or warehouses" in {
    val p = plan()
    remember(p, "model")
    for (
      other <- List(
        scope.copy(workflowId = 8L),
        scope.copy(computingUnitId = 2),
        scope.copy(uid = 2),
        scope.copy(warehouseId = Some(3))
      )
    )
      rewrite(p, List("filter"), in = other).reused shouldBe empty
  }

  "put" should "keep two results per operator and give back the evicted one" in {
    remember(plan("a"), "model") shouldBe empty
    ResultReuse.put(
      scope,
      "model",
      ResultReuse.Stored("b", new URI("vfs:///b"), schema)
    ) shouldBe empty
    ResultReuse.put(scope, "model", ResultReuse.Stored("c", new URI("vfs:///c"), schema)) shouldBe
      List(new URI("vfs:///model"))
    ResultReuse.isKept(new URI("vfs:///model")) shouldBe false
    ResultReuse.isKept(new URI("vfs:///c")) shouldBe true
    rewrite(plan("a"), List("filter")).reused shouldBe empty
  }

  it should "keep an evicted result until every run reading it has finished" in {
    val p = plan("a")
    val alone = p.copy(
      links = p.links.filterNot(_.toOpId.id == "other"),
      operators = p.operators.filterNot(_.operatorIdentifier.id == "other")
    )
    val model = new URI("vfs:///model")
    remember(alone, "model")
    val first = rewrite(alone, List("filter"))
    val second = rewrite(alone, List("filter"))
    first.reading shouldBe Set(model)
    ResultReuse.put(scope, "model", ResultReuse.Stored("b", new URI("vfs:///b"), schema))
    // evicted while two runs read it: nothing to delete yet, and clearing its execution keeps it
    ResultReuse.put(
      scope,
      "model",
      ResultReuse.Stored("c", new URI("vfs:///c"), schema)
    ) shouldBe empty
    ResultReuse.isKept(model) shouldBe true
    ResultReuse.finished(first)
    ResultReuse.isKept(model) shouldBe true
    ResultReuse.finished(second)
    ResultReuse.isKept(model) shouldBe false
    // finishing a run that read nothing changes nothing
    ResultReuse.finished(rewrite(plan("z"), List("filter")))
    ResultReuse.isKept(new URI("vfs:///c")) shouldBe true
  }

  it should "delete at once a result nobody reads any more" in {
    val p = plan("a")
    val alone = p.copy(
      links = p.links.filterNot(_.toOpId.id == "other"),
      operators = p.operators.filterNot(_.operatorIdentifier.id == "other")
    )
    remember(alone, "model")
    ResultReuse.finished(rewrite(alone, List("filter")))
    ResultReuse.put(scope, "model", ResultReuse.Stored("b", new URI("vfs:///b"), schema))
    ResultReuse.put(scope, "model", ResultReuse.Stored("c", new URI("vfs:///c"), schema)) shouldBe
      List(new URI("vfs:///model"))
  }

  it should "delete a result registered again under the same signature" in {
    remember(plan("a"), "model")
    ResultReuse.put(
      scope,
      "model",
      ResultReuse.Stored(
        ResultReuse.signatures(plan("a"), WorkflowSettings())("model"),
        new URI("vfs:///again"),
        schema
      )
    ) shouldBe List(new URI("vfs:///model"))
    ResultReuse.isKept(new URI("vfs:///model")) shouldBe false
    ResultReuse.isKept(new URI("vfs:///again")) shouldBe true
  }

  "signatures" should "change downstream when an upstream operator changes" in {
    val a = ResultReuse.signatures(plan("a"), WorkflowSettings())
    val b = ResultReuse.signatures(plan("b"), WorkflowSettings())
    a("source") shouldBe b("source")
    a("model") should not be b("model")
    a("filter") should not be b("filter")
    a("other") shouldBe b("other")
  }
}
