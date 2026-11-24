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

import org.apache.texera.amber.core.workflow.PinnedSite
import org.apache.texera.amber.engine.architecture.scheduling.{Region, Schedule}

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.ExecutionContext.Implicits.global
import scala.collection.mutable
import scala.concurrent.Future
import scala.util.Success

/**
  * How the region scheduler meets execution sites: which sites a level needs, when to start
  * renting them, when a level may launch, and when a site is no longer needed.
  *
  * The coordinator never waits for a machine. A level whose sites have not joined yet is not
  * launched; instead [[waitThenRetry]] asks to be called back once they have, and the scheduler
  * tries again then. Renting starts one level ahead, so a machine boots while the level before
  * the one that needs it runs.
  */
class SiteScheduling(
    startRenting: String => Unit,
    releaseSite: String => Unit,
    perRegionRental: Boolean
) {

  private val waiting = new AtomicBoolean(false)
  // Touched only from the coordinator's thread, by releaseFinished.
  private val released = mutable.Set.empty[String]

  /** Sites the operators of these regions are pinned to. */
  def sitesOf(regions: Iterable[Region]): Set[String] =
    regions
      .flatMap(_.getOperators)
      .flatMap(_.locationPreference)
      .collect { case PinnedSite(siteKey) => siteKey }
      .toSet

  /** Starts renting what the next level and the one after it need. Idempotent per site. */
  def rentAhead(schedule: Schedule): Unit =
    (sitesOf(schedule.peek()) ++ sitesOf(schedule.peek(1))).foreach(startRenting)

  /** Sites of the next level whose node has neither joined nor failed. */
  def notReady(schedule: Schedule): Set[String] =
    sitesOf(schedule.peek()).filter(siteKey =>
      ExecutionSites.joinedFuture(siteKey).exists(!_.isCompleted)
    )

  /**
    * Calls `retry` (from whatever thread the last site joins on) once every site in `siteKeys`
    * has joined or failed. Only one wait is outstanding at a time, so repeated scheduling
    * attempts while machines boot do not pile up callbacks.
    */
  def waitThenRetry(siteKeys: Set[String], retry: () => Unit): Unit =
    if (waiting.compareAndSet(false, true)) {
      val joins = siteKeys.toSeq
        .flatMap(ExecutionSites.joinedFuture)
        .map(_.transform(outcome => Success(outcome)))
      Future.sequence(joins).foreach { _ =>
        waiting.set(false)
        retry()
      }
    }

  /**
    * Releases every site whose regions have all completed. Workflows with loops can re-run
    * earlier regions, so their sites are kept until the execution ends.
    */
  def releaseFinished(schedule: Schedule, isCompleted: Region => Boolean): Unit = {
    if (!perRegionRental) return
    val regions = schedule.getRegions
    val pending = sitesOf(regions).diff(released)
    if (pending.isEmpty || regions.exists(_.getOperators.exists(_.isLoopStart))) return
    pending.foreach { siteKey =>
      val using = regions.filter(region => sitesOf(Seq(region)).contains(siteKey))
      if (using.forall(isCompleted)) {
        released += siteKey
        releaseSite(siteKey)
      }
    }
  }
}
