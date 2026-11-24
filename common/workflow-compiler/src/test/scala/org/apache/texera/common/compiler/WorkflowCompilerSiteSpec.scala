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

package org.apache.texera.common.compiler

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{
  PinnedSite,
  PortIdentity,
  PreferCoordinator,
  WorkflowContext,
  WorkflowSettings
}
import org.apache.texera.amber.operator.TestOperators
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.scalatest.flatspec.AnyFlatSpec

/** How the compiler applies `WorkflowSettings.operatorSites` to the physical plan. */
class WorkflowCompilerSiteSpec extends AnyFlatSpec {

  private val executionId = ExecutionIdentity(42)

  private def compilerWith(operatorSites: Map[String, String]): WorkflowCompiler = {
    val context = new WorkflowContext(
      workflowId = WorkflowIdentity(0),
      executionId = executionId,
      workflowSettings = WorkflowSettings(operatorSites = operatorSites)
    )
    new WorkflowCompiler(context, TestOperators.fixtureFileResolver)
  }

  private val csv = TestOperators.smallCsvScanOpDesc()
  private val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")
  private val plan = LogicalPlanPojo(
    List(csv, keyword),
    List(
      LogicalLink(
        csv.operatorIdentifier,
        PortIdentity(),
        keyword.operatorIdentifier,
        PortIdentity()
      )
    ),
    List.empty,
    List.empty
  )

  "WorkflowCompiler" should "pin every physical op of a site-assigned operator to that execution's site" in {
    val result = compilerWith(Map(keyword.operatorIdentifier.id -> "gpu-small"))
      .compile(plan, CompilationErrorHandling.Strict)
    val physical = result.physicalPlan.get
    val keywordOps = physical.getPhysicalOpsOfLogicalOp(keyword.operatorIdentifier)
    assert(keywordOps.nonEmpty)
    assert(keywordOps.forall(_.locationPreference.contains(PinnedSite("gpu-small@42"))))
  }

  it should "leave operators without a site where they were" in {
    val result = compilerWith(Map(keyword.operatorIdentifier.id -> "gpu-small"))
      .compile(plan, CompilationErrorHandling.Strict)
    val csvOps = result.physicalPlan.get.getPhysicalOpsOfLogicalOp(csv.operatorIdentifier)
    assert(csvOps.forall(_.locationPreference.contains(PreferCoordinator)))
  }

  it should "refuse to move an operator that must run on the coordinator" in {
    val result = compilerWith(Map(csv.operatorIdentifier.id -> "gpu-small")).compile(plan)
    assert(result.physicalPlan.isEmpty)
    val error = result.operatorIdToError(csv.operatorIdentifier)
    assert(error.message.contains("cannot run on execution site 'gpu-small'"))
  }

  it should "ignore sites named for operators that are not in the plan" in {
    val result = compilerWith(Map("no-such-operator" -> "gpu-small"))
      .compile(plan, CompilationErrorHandling.Strict)
    assert(
      result.physicalPlan.get.operators
        .forall(!_.locationPreference.exists(_.isInstanceOf[PinnedSite]))
    )
  }

  "PinnedSite.keyFor" should "name one rental per profile per execution" in {
    assert(PinnedSite.keyFor("gpu-small", ExecutionIdentity(7)) == "gpu-small@7")
    assert(
      PinnedSite.keyFor("gpu-small", ExecutionIdentity(8)) != PinnedSite.keyFor(
        "gpu-small",
        ExecutionIdentity(7)
      )
    )
  }
}
