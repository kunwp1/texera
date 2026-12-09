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

package org.apache.texera.web.service

import com.fasterxml.jackson.databind.SerializationFeature
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  ExecutionResultUris,
  WarehouseReadGuard
}
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, OperatorIdentity}
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowSettings}
import org.apache.texera.amber.operator.reuse.ResultReuseSourceOpDesc
import org.apache.texera.amber.util.JSONUtils
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource

import java.net.URI
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.HexFormat
import scala.collection.mutable

/**
  * Result reuse across executions of one workflow, for callers (the agent) that run evolving
  * versions of it many times. After a run that asked for reuse, the stored result of every
  * operator it listed and kept is registered under its signature: a hash of the operator, the
  * machine it runs on, and everything upstream of it. A later run in the same scope that lists the
  * operator in `opsToReuseResult` and has the same signature reads the stored result instead of
  * running the operator and its upstream again. Registered results survive the engine's clearing
  * of a previous execution's results.
  *
  * Limits, acceptable for a research prototype:
  *  - An operator's result is assumed to depend only on what the signature covers. An input that
  *    changes outside the plan (a file overwritten under the same path, an API, the clock,
  *    unseeded randomness) is not noticed, which is why only callers that ask for reuse get it.
  *  - The stand-in source re-emits a port's tuples, not its state frames (loop envelopes).
  *  - The registry lives in memory: after a restart its results are no longer reused, and the
  *    documents it kept are no longer cleared either.
  */
object ResultReuse extends LazyLogging {

  /** Where stored results may be shared: one workflow, computing unit, user and warehouse. */
  final case class Scope(workflowId: Long, computingUnitId: Int, uid: Int, warehouseId: Option[Int])

  final case class Stored(signature: String, uri: URI, schema: Schema)

  /** A plan rewritten for reuse, its settings, what it reuses, and every operator's signature. */
  final case class Rewrite(
      plan: LogicalPlanPojo,
      settings: WorkflowSettings,
      reused: Set[String],
      signatures: Map[String, String],
      // The stored results this run reads; held until finished(this), so no eviction deletes them.
      reading: Set[URI] = Set.empty
  )

  // Per operator, its registered results, oldest first; each operator keeps a bounded number.
  private val stored = mutable.Map[(Scope, String), List[Stored]]()
  private val KeptPerOperator = 2
  // References to each stored result: one while it is registered, one per run reading it (runs of a
  // workflow can overlap). It is deleted when the last reference goes.
  private val refs = mutable.Map[URI, Int]()

  private def hold(uri: URI): Unit = refs(uri) = refs.getOrElse(uri, 0) + 1

  /** Drops one reference; true when that was the last. */
  private def drop(uri: URI): Boolean =
    refs.getOrElse(uri, 0) - 1 match {
      case left if left > 0 => refs(uri) = left; false
      case _                => refs.remove(uri); true
    }

  // Map keys in a stable order, so equal descriptions hash equally (as CacheKeyUtil does).
  private val mapper =
    JSONUtils.objectMapper.copy().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)

  /** Each operator's signature: its description, its placement and its inputs' signatures. */
  def signatures(plan: LogicalPlanPojo, settings: WorkflowSettings): Map[String, String] = {
    val ops = plan.operators.map(op => op.operatorIdentifier.id -> op).toMap
    val inputs = plan.links.groupBy(_.toOpId.id)
    val memo = mutable.Map[String, String]()
    def sig(id: String): String =
      memo.getOrElseUpdate(
        id, {
          val upstream = inputs
            .getOrElse(id, Nil)
            .map(l => s"${l.toPortId.id}<-${sig(l.fromOpId.id)}:${l.fromPortId.id}")
            .sorted
          // A run on another machine is a different run (and a measurement the caller asked for).
          val placement =
            s"${settings.operatorSites.get(id)}|${settings.operatorRequirements.get(id)}"
          val text = mapper.writeValueAsString(ops(id)) + placement + upstream.mkString("|")
          HexFormat
            .of()
            .formatHex(
              MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8))
            )
        }
      )
    ops.keys.map(id => id -> sig(id)).toMap
  }

  /**
    * Replaces every operator listed in the plan's `opsToReuseResult` that has a registered result,
    * and that the targets need, with a source reading it, and drops the operators only those reused
    * operators needed (with their site settings). Targets are never dropped.
    */
  def rewrite(
      scope: Scope,
      plan: LogicalPlanPojo,
      settings: WorkflowSettings,
      targets: List[String]
  ): Rewrite = {
    val sigs = signatures(plan, settings)
    val inputs = plan.links.groupBy(_.toOpId.id)
    // Looked up and marked as read in one step, so an eviction cannot delete one in between.
    val (hits, keep, reused) = synchronized {
      val hits: Map[String, Stored] = plan.opsToReuseResult.flatMap { id =>
        stored.getOrElse((scope, id), Nil).find(_.signature == sigs(id)).map(id -> _)
      }.toMap
      // What the targets need, not looking behind an operator whose result is read.
      val keep = mutable.Set[String]()
      val frontier = mutable.Stack(targets: _*)
      while (frontier.nonEmpty) {
        val id = frontier.pop()
        if (keep.add(id) && !hits.contains(id))
          inputs.getOrElse(id, Nil).foreach(l => frontier.push(l.fromOpId.id))
      }
      val reused = hits.keySet.intersect(keep)
      reused.foreach(id => hold(hits(id).uri))
      (hits, keep, reused)
    }
    if (reused.isEmpty) return Rewrite(plan, settings, Set.empty, sigs)

    val running = (id: String) => keep(id) && !reused(id)
    logger.info(s"workflow ${scope.workflowId} reuses stored results of ${reused.mkString(", ")}")
    Rewrite(
      plan.copy(
        operators = plan.operators.filter(op => keep(op.operatorIdentifier.id)).map { op =>
          val id = op.operatorIdentifier.id
          if (reused(id)) {
            val source = new ResultReuseSourceOpDesc(hits(id).uri.toString, hits(id).schema)
            source.setOperatorId(id)
            source
          } else op
        },
        links = plan.links.filter(l => keep(l.fromOpId.id) && running(l.toOpId.id)),
        // A reused result is already stored: it is viewed (copied) again only for a target.
        opsToViewResult =
          plan.opsToViewResult.filter(id => running(id) || (reused(id) && targets.contains(id)))
      ),
      // The engine already ignores sites of operators not in the plan; a reused one must not rent one.
      settings.copy(
        operatorSites = settings.operatorSites.view.filterKeys(!reused(_)).toMap,
        operatorRequirements = settings.operatorRequirements.view.filterKeys(!reused(_)).toMap
      ),
      reused,
      sigs,
      reused.map(hits(_).uri)
    )
  }

  /** The run that rewrote its plan with `reuse` has ended: deletes what only it still read. */
  def finished(reuse: Rewrite): Unit =
    synchronized(reuse.reading.toList.filter(drop)).foreach(release)

  /**
    * Registers the stored results a run left for the operators it listed for reuse, viewed and
    * completed, other than the ones it read from earlier results.
    */
  def register(
      scope: Scope,
      plan: LogicalPlanPojo,
      reuse: Rewrite,
      executionId: ExecutionIdentity,
      completed: String => Boolean
  ): Unit = {
    val reusable = plan.opsToReuseResult.toSet
    val results = for {
      id <- plan.opsToViewResult
      if reusable(id) && !reuse.reused(id) && completed(id)
      uri <-
        ExecutionResultUris
          .getResultUriByLogicalPortId(executionId, OperatorIdentity(id), PortIdentity())
          .toList
      schema <-
        try DocumentFactory.openDocument(uri)._2.toList
        catch {
          case e: Exception =>
            logger.warn(s"could not register the result of $id for reuse", e)
            Nil
        }
    } yield id -> Stored(reuse.signatures(id), uri, schema)
    results.foreach { case (id, result) => put(scope, id, result).foreach(release) }
  }

  /** Records a result for an operator and returns the URIs it no longer keeps. */
  private[service] def put(scope: Scope, operatorId: String, result: Stored): List[URI] =
    synchronized {
      val (replaced, others) =
        stored.getOrElse((scope, operatorId), Nil).partition(_.signature == result.signature)
      val all = others :+ result
      val (evicted, remaining) = all.splitAt(math.max(0, all.size - KeptPerOperator))
      stored.put((scope, operatorId), remaining)
      hold(result.uri)
      // A result a running run still reads is deleted when that run finishes.
      (replaced ++ evicted).map(_.uri).filter(drop)
    }

  private[service] def forget(): Unit =
    synchronized {
      stored.clear()
      refs.clear()
    }

  /** Whether a stored result is registered for reuse, so clearing an old execution must keep it. */
  def isKept(uri: URI): Boolean = synchronized(refs.contains(uri))

  private def release(uri: URI): Unit =
    try if (!WarehouseReadGuard.skipWhileDisabled(uri))
      WorkflowExecutionsResource.clearDocument(uri)
    catch { case e: Exception => logger.warn(s"could not delete the evicted result $uri", e) }
}
