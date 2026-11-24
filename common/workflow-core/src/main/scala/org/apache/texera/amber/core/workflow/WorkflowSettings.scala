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

package org.apache.texera.amber.core.workflow

import org.apache.texera.common.config.{GuiConfig, SiteRequirement}

case class WorkflowSettings(
    dataTransferBatchSize: Int = 400,
    executionMode: ExecutionMode =
      ExecutionMode.valueOf(GuiConfig.guiWorkflowWorkspaceDefaultExecutionMode),
    outputPortsNeedingStorage: Set[GlobalPortIdentity] = Set.empty,
    // Logical operator id -> name of the execution-site profile its workers run on.
    // Operators not listed run where they always did. Placement never changes results, so
    // it lives here rather than in operator properties, and does not touch result-cache keys.
    operatorSites: Map[String, String] = Map.empty,
    // Logical operator id -> what the operator needs from its machine. Resolved at run start to
    // the cheapest profile that satisfies it, and from then on treated like operatorSites. An
    // operator listed in both runs where operatorSites names.
    operatorRequirements: Map[String, SiteRequirement] = Map.empty,
    // Write the data crossing between execution sites (and between a site and the computing
    // unit) to storage instead of streaming it, so each side runs as its own region. Slower,
    // but losing a rented machine then costs only the regions that ran on it.
    materializeSiteBoundaries: Boolean = false
)
