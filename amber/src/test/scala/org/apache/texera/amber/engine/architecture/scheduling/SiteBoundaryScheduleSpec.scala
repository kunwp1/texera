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

package org.apache.texera.amber.engine.architecture.scheduling

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.engine.e2e.TestUtils.buildWorkflow
import org.apache.texera.amber.operator.TestOperators
import org.apache.texera.common.compiler.model.LogicalLink
import org.scalatest.flatspec.AnyFlatSpec

import scala.jdk.CollectionConverters._

/** How the scheduler treats links that cross between execution sites. */
class SiteBoundaryScheduleSpec extends AnyFlatSpec {

  // csv -> keyword (on a site) -> keyword2: two links cross a site boundary.
  private def schedule(materialize: Boolean) = {
    val csv = TestOperators.smallCsvScanOpDesc()
    val onSite = TestOperators.keywordSearchOpDesc("Region", "Asia")
    val after = TestOperators.keywordSearchOpDesc("Region", "Asia")
    val context = new WorkflowContext(
      workflowId = WorkflowIdentity(0),
      executionId = ExecutionIdentity(3),
      workflowSettings = WorkflowSettings(
        operatorSites = Map(onSite.operatorIdentifier.id -> "p"),
        materializeSiteBoundaries = materialize
      )
    )
    val workflow = buildWorkflow(
      List(csv, onSite, after),
      List(
        LogicalLink(
          csv.operatorIdentifier,
          PortIdentity(),
          onSite.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          onSite.operatorIdentifier,
          PortIdentity(),
          after.operatorIdentifier,
          PortIdentity()
        )
      ),
      context
    )
    val result =
      new CostBasedScheduleGenerator(workflow.context, workflow.physicalPlan, COORDINATOR)
        .bottomUpSearch()
    (workflow, result, onSite.operatorIdentifier)
  }

  "CostBasedScheduleGenerator" should "materialize every link crossing a site boundary when asked" in {
    val (workflow, result, onSite) = schedule(materialize = true)
    assert(CostBasedScheduleGenerator.siteBoundaryLinks(workflow.physicalPlan).size == 2)
    // Each side of each boundary runs as its own region; the site's operator alone in one.
    assert(result.regionDAG.vertexSet().size == 3)
    val siteRegion = result.regionDAG
      .vertexSet()
      .asScala
      .find(_.getOperators.exists(_.id.logicalOpId == onSite))
      .get
    assert(siteRegion.getOperators.forall(_.id.logicalOpId == onSite))
  }

  it should "stream across site boundaries by default" in {
    val (_, result, _) = schedule(materialize = false)
    assert(result.regionDAG.vertexSet().size == 1)
  }
}
