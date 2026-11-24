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
  * A site is one execution's use of one profile, named by
  * [[org.apache.texera.amber.core.workflow.PinnedSite.keyFor]]. It runs on a lease: one rented
  * machine, keyed by the site key of the execution that rented it, whose node joins the cluster
  * carrying the role [[roleOf]] of that key. A later execution can run on a warm lease through
  * an [[alias]]. The cluster listener reports joins and departures here. Worker placement waits on [[awaitAddresses]], so provisioning can run while the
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

  // Keyed by lease: one rented machine, whose node carries the lease key in its role.
  private val entries = TrieMap.empty[String, Entry]
  // An execution's site key -> the lease it runs on, when the lease was rented by an earlier
  // execution and kept warm. A site key without an alias is its own lease.
  private val aliases = TrieMap.empty[String, String]

  // Every lookup takes a site key or a lease key; a lease key resolves to itself.
  private def entry(key: String): Option[Entry] = entries.get(aliases.getOrElse(key, key))

  /** Starts tracking a site; placement on it waits until its node joins or the site fails. */
  def expect(siteKey: String): Unit = entries.putIfAbsent(siteKey, new Entry)

  /** Lets an execution's site run on an existing lease (a warm machine). */
  def alias(siteKey: String, leaseKey: String): Unit = aliases.put(siteKey, leaseKey)

  def unalias(siteKey: String): Unit = aliases.remove(siteKey)

  def joined(leaseKey: String, address: Address): Unit =
    entry(leaseKey).foreach(_.joined.trySuccess(address))

  /** The site will never come up; placement on it fails with `cause` instead of timing out. */
  def failed(key: String, cause: Throwable): Unit =
    entry(key).foreach(_.joined.tryFailure(cause))

  /** Marks the node's coming departure as intended, so it is not treated as a crash. */
  def releasing(leaseKey: String): Unit = entry(leaseKey).foreach(_.releasing = true)

  def isReleasing(leaseKey: String): Boolean = entry(leaseKey).exists(_.releasing)

  def forget(leaseKey: String): Unit = entries.remove(leaseKey)

  def joinedFuture(key: String): Option[Future[Address]] = entry(key).map(_.joined.future)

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
