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

package org.apache.texera.web.resource

import io.dropwizard.auth.Auth
import org.apache.texera.amber.engine.site.SiteOrchestrator
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.config.SiteConfig

import javax.annotation.security.RolesAllowed
import javax.ws.rs.core.MediaType
import javax.ws.rs.{GET, Path, Produces}

case class ExecutionSiteOption(
    name: String,
    description: String,
    gpu: Boolean,
    pricePerHourUsd: Double,
    maxHours: Double,
    architecture: String
)

case class ExecutionSiteMenu(
    enabled: Boolean,
    sites: Seq[ExecutionSiteOption],
    // What the caller can still commit: their cap minus settled charges and open reservations.
    remainingBudgetUsd: Double
)

/**
  * The execution sites an operator can be sent to, and what the caller can still spend. Read
  * only: choosing a site is a workflow setting, and spending happens only when a run starts.
  */
@Path("/execution-site")
@Produces(Array(MediaType.APPLICATION_JSON))
class ExecutionSiteResource {

  @GET
  @Path("/menu")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def menu(@Auth user: SessionUser): ExecutionSiteMenu = {
    if (!SiteConfig.enabled) return ExecutionSiteMenu(enabled = false, Seq.empty, 0)
    val spent = SiteOrchestrator.spentUsd(Some(user.getUid.intValue()))
    ExecutionSiteMenu(
      enabled = true,
      SiteOrchestrator.profiles.map(p =>
        ExecutionSiteOption(
          p.name,
          p.description,
          p.gpu,
          p.pricePerHourUsd,
          p.maxHours,
          p.architecture
        )
      ),
      math.max(0, SiteConfig.spendCapPerUserUsd - spent)
    )
  }
}
