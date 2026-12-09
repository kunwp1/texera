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

package org.apache.texera.amber.operator.reuse

import com.fasterxml.jackson.annotation.JsonIgnore
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{OutputPort, PhysicalOp}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.operator.source.SourceOperatorDescriptor

/**
  * Stands in for an operator whose result an earlier execution already computed: it reads that
  * stored result instead of running the operator and everything upstream of it again. The engine
  * puts it in place of the original (keeping the original's operator id) when it rewrites a plan
  * for result reuse; it is not offered to users, so it is not a registered operator type.
  */
class ResultReuseSourceOpDesc(
    @JsonIgnore val storageUri: String,
    @JsonIgnore val schema: Schema
) extends SourceOperatorDescriptor {

  override def sourceSchema(): Schema = schema

  // The executor needs only the URI, so it gets the URI rather than this (unregistered) descriptor.
  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp =
    sourcePhysicalOp(
      workflowId,
      executionId,
      classOf[ResultReuseSourceOpExec].getName,
      execArg = storageUri
    )

  override def operatorInfo: OperatorInfo =
    OperatorInfo(
      userFriendlyName = "Reused Result",
      operatorDescription = "Reads a result an earlier execution stored",
      operatorGroupName = OperatorGroupConstants.UTILITY_GROUP,
      inputPorts = List.empty,
      outputPorts = List(OutputPort())
    )
}
