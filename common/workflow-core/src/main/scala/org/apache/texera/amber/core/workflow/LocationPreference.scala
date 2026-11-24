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

import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity

// LocationPreference defines where operators should run.
sealed trait LocationPreference extends Serializable

// PreferCoordinator: Run on the coordinator node.
// Example: For scan operators reading files.
object PreferCoordinator extends LocationPreference

// RoundRobinPreference: Distribute across worker nodes, per operator.
// Example:
// - Operator A: Worker 1 -> Node 1, Worker 2 -> Node 2, Worker 3 -> Node 3
// - Operator B: Worker 1 -> Node 1, Worker 2 -> Node 2
object RoundRobinPreference extends LocationPreference

// PinnedSite: Run every worker on the rented execution site `siteKey`, and nowhere else.
// Unlike the two preferences above there is no fallback: an operator the user sent to a
// GPU machine must not quietly run on the laptop because the machine is late.
// `siteKey` names one rental for one execution (see ExecutionSites.siteKey).
final case class PinnedSite(siteKey: String) extends LocationPreference

object PinnedSite {
  // One rental per profile per execution: operators sharing a profile share the machine.
  def keyFor(profile: String, executionId: ExecutionIdentity): String =
    s"$profile@${executionId.id}"
}
