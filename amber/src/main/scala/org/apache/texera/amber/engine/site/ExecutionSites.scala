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

import org.apache.pekko.actor.Address
import org.apache.texera.common.config.SiteConfig

import scala.collection.concurrent.TrieMap
import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise, TimeoutException}

/**
  * Where each execution's rented nodes are, as seen by this coordinator.
  *
  * A site is one rental (one node) for one execution and one profile, named by
  * [[org.apache.texera.amber.core.workflow.PinnedSite.keyFor]]. The node joins the cluster
  * carrying the role [[roleOf]] of its key; the cluster listener reports joins and departures
  * here. Worker placement waits on [[awaitAddresses]], so provisioning can run while the
  * operators upstream of the site are still executing.
  */
object ExecutionSites {

  val RolePrefix = "site:"

  def roleOf(siteKey: String): String = RolePrefix + siteKey

  def siteKeyOfRoles(roles: Iterable[String]): Option[String] =
    roles.collectFirst { case r if r.startsWith(RolePrefix) => r.stripPrefix(RolePrefix) }

  private final class Entry {
    val joined: Promise[Address] = Promise[Address]()
    @volatile var releasing: Boolean = false
  }

  private val entries = TrieMap.empty[String, Entry]

  /** Starts tracking a site; placement on it waits until its node joins or the site fails. */
  def expect(siteKey: String): Unit = entries.putIfAbsent(siteKey, new Entry)

  def joined(siteKey: String, address: Address): Unit =
    entries.get(siteKey).foreach(_.joined.trySuccess(address))

  /** The site will never come up; placement on it fails with `cause` instead of timing out. */
  def failed(siteKey: String, cause: Throwable): Unit =
    entries.get(siteKey).foreach(_.joined.tryFailure(cause))

  /** Marks the node's coming departure as intended, so it is not treated as a crash. */
  def releasing(siteKey: String): Unit = entries.get(siteKey).foreach(_.releasing = true)

  def isReleasing(siteKey: String): Boolean = entries.get(siteKey).exists(_.releasing)

  def forget(siteKey: String): Unit = entries.remove(siteKey)

  def joinedFuture(siteKey: String): Option[Future[Address]] =
    entries.get(siteKey).map(_.joined.future)

  /**
    * Blocks until the site's node has joined. Called while deploying workers, so a site that
    * was never requested, failed to start, or did not join in time fails the deployment.
    */
  def awaitAddresses(
      siteKey: String,
      timeout: FiniteDuration = SiteConfig.joinTimeoutSeconds.seconds
  ): Array[Address] = {
    val future = joinedFuture(siteKey).getOrElse(
      throw new IllegalStateException(s"execution site '$siteKey' was never requested")
    )
    try Array(Await.result(future, timeout))
    catch {
      case _: TimeoutException =>
        throw new IllegalStateException(
          s"execution site '$siteKey' did not join within ${timeout.toSeconds}s"
        )
    }
  }
}
