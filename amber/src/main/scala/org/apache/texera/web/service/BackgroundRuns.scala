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

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.web.resource.SyncExecutionResult

import java.util.UUID
import java.util.concurrent.{
  CompletableFuture,
  ConcurrentHashMap,
  ExecutionException,
  Executors,
  ThreadFactory,
  TimeUnit,
  TimeoutException
}
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
  * Runs that go on beside the workflow's other runs, each on its own detached WorkflowService.
  * While one runs, its execution id is protected from the clean-up other services do. A background
  * job runs on its own thread and is kept, in memory, for KeepFinishedMs after it ends so its result
  * can still be read; a detached sync run (protect) runs on its caller's thread.
  */
object BackgroundRuns extends LazyLogging {

  final class Job(val id: String, val uid: Int, service0: WorkflowService, val startedAt: Long) {
    val result = new CompletableFuture[SyncExecutionResult]()
    // The run's service while it runs (for progress and cancel); dropped when it ends.
    @volatile var service: Option[WorkflowService] = Some(service0)
    @volatile var executionId: Option[Long] = None
    @volatile var finishedAt: Option[Long] = None
    // Set by a cancel that may come before the execution exists; the run stops as soon as it can.
    @volatile var cancelled = false
  }

  private[service] val KeepFinishedMs: Long = 6 * 3600 * 1000L
  // Each running job holds a thread and a whole execution, possibly on a rented machine.
  val MaxRunningPerUser = 4

  private val jobs = new ConcurrentHashMap[String, Job]()
  private val running = ConcurrentHashMap.newKeySet[Long]()

  private val pool = Executors.newCachedThreadPool(new ThreadFactory {
    private val n = new AtomicInteger()
    override def newThread(r: Runnable): Thread = {
      val t = new Thread(r, s"background-run-${n.incrementAndGet()}")
      t.setDaemon(true)
      t
    }
  })

  def isRunning(eid: ExecutionIdentity): Boolean = running.contains(eid.id)

  /**
    * Runs `run` on this thread on the detached service, its execution protected from other
    * services' clean-up from the moment it has an id until it ends; then frees its workers (its
    * results stay in storage).
    */
  def protect[T](service: WorkflowService)(run: (ExecutionIdentity => Unit) => T): T = {
    var eid: Option[Long] = None
    try run { e => running.add(e.id); eid = Some(e.id) } finally {
      eid.foreach(running.remove)
      service.shutdownClient()
    }
  }

  /** Starts run on a background thread; run gets its job and a callback for the execution id. */
  def start(uid: Int, service: WorkflowService)(
      run: (Job, ExecutionIdentity => Unit) => SyncExecutionResult
  ): Job = {
    forgetOld(System.currentTimeMillis())
    val runningForUser = jobs.values().asScala.count(j => j.uid == uid && !j.result.isDone)
    if (runningForUser >= MaxRunningPerUser)
      throw new IllegalStateException(
        s"$runningForUser background runs are already running; wait for one to end or cancel one"
      )
    val job = new Job(UUID.randomUUID().toString, uid, service, System.currentTimeMillis())
    jobs.put(job.id, job)
    pool.execute { () =>
      val outcome = Try(protect(service) { started =>
        run(job, eid => { started(eid); job.executionId = Some(eid.id) })
      })
      job.finishedAt = Some(System.currentTimeMillis())
      job.service = None
      outcome.fold(job.result.completeExceptionally, job.result.complete)
    }
    job
  }

  /** The job, if it exists and belongs to uid. */
  def get(id: String, uid: Int): Option[Job] = Option(jobs.get(id)).filter(_.uid == uid)

  /** The job's result once it has finished, waiting up to waitSeconds for that. */
  def await(job: Job, waitSeconds: Int): Option[SyncExecutionResult] =
    try Some(job.result.get(waitSeconds.toLong, TimeUnit.SECONDS))
    catch {
      case _: TimeoutException => None
      // The run itself turns exceptions into results; this is an Error that escaped it.
      case e: ExecutionException =>
        val cause = Option(e.getCause).getOrElse(e)
        Some(
          SyncExecutionResult.failed("Error", Option(cause.getMessage).getOrElse(cause.toString))
        )
    }

  private[service] def forgetOld(now: Long): Unit =
    jobs
      .values()
      .asScala
      .filter(_.finishedAt.exists(now - _ > KeepFinishedMs))
      .foreach(j => jobs.remove(j.id))
}
