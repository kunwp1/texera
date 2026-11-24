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

package org.apache.texera.amber.engine.site

import org.apache.texera.common.config.SiteProfile

import scala.concurrent.duration.FiniteDuration

/**
  * A machine the coordinator rented and can log in to. The node that joins the cluster runs
  * on it, inside the site-node image.
  *
  * @param machineId provider-specific handle (a container name, an instance id)
  * @param sudo      prefix for commands that need root on the machine ("" when logged in as root)
  */
final case class SiteMachine(
    machineId: String,
    sshHost: String,
    sshPort: Int,
    sshUser: String,
    sudo: String
)

/**
  * What a provider needs to start a machine.
  *
  * @param bootScript extra root shell lines the machine runs once at boot (e.g. joining a
  *                   tailnet). Providers that cannot run boot scripts reject a non-empty one.
  */
final case class ProvisionRequest(
    siteKey: String,
    owner: String,
    profile: SiteProfile,
    keys: SiteKeys,
    maxLifetime: FiniteDuration,
    bootScript: String
)

/** A machine this provider started that may still be running, found by its tag or label. */
final case class OwnedMachine(machineId: String, siteKey: String)

/**
  * Rents and returns machines. Implementations must guarantee that a machine they start ends
  * by `maxLifetime` even if this JVM dies without calling [[release]], so the ledger's
  * reservation (price x max-hours) bounds the bill.
  */
trait SiteProvider {

  /** Starts a machine and returns once it is reachable over SSH (sshd may still be starting). */
  def provision(request: ProvisionRequest): SiteMachine

  /**
    * Wraps the engine command so it runs inside the site-node image on `machine`. The
    * returned shell snippet is run as root by the coordinator's SSH session.
    */
  def nodeCommand(
      machine: SiteMachine,
      profile: SiteProfile,
      env: Map[String, String],
      engineArgs: Seq[String]
  ): String

  /** Stops the machine. Idempotent; a machine that is already gone is not an error. */
  def release(machineId: String): Unit

  /**
    * Machines this provider started for `owner` (a coordinator, see [[SiteOrchestrator.owner]])
    * that are still running, for reaping orphans at startup.
    */
  def listOwned(owner: String): Seq[OwnedMachine]
}

object SiteProvider {
  // Labels/tags every provider puts on its machines: the site key, and the coordinator that
  // rented it, so a coordinator reaps only its own machines.
  val OwnerTag = "texera-site"
  val CoordinatorTag = "texera-site-coordinator"

  /** Single-quotes `value` for a POSIX shell. */
  def shellQuote(value: String): String = "'" + value.replace("'", "'\"'\"'") + "'"

  def exportLines(env: Map[String, String]): String =
    env.toSeq.sortBy(_._1).map { case (k, v) => s"export $k=${shellQuote(v)}" }.mkString("\n")
}
