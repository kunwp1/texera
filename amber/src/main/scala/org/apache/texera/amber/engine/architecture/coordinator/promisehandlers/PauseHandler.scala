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

package org.apache.texera.amber.engine.architecture.coordinator.promisehandlers

import com.twitter.util.Future
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorAsyncRPCHandlerInitializer,
  ExecutionStateUpdate,
  ExecutionStatsUpdate,
  RuntimeStatisticsPersist
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  EmptyRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.{
  WorkflowAggregatedState,
  EmptyReturn,
  WorkerMetricsResponse
}

/** pause the entire workflow
  *
  * possible sender: client, coordinator
  */
trait PauseHandler {
  this: CoordinatorAsyncRPCHandlerInitializer =>

  override def pauseWorkflow(request: EmptyRequest, ctx: AsyncRPCContext): Future[EmptyReturn] = {
    cp.workflowExecutionManager.paused = true
    cp.coordinatorTimerService.disableStatusUpdate() // to be enabled in resume
    cp.coordinatorTimerService.disableRuntimeStatisticsCollection() // to be enabled in resume
    Future
      .collect(
        cp.workflowExecution.getRunningRegionExecutions
          .flatMap(_.getAllOperatorExecutions)
          .map {
            case (_, opExecution) =>
              Future
                .collect(
                  opExecution.getWorkerIds
                    // send pause to all workers
                    // pause message has no effect on completed or paused workers
                    .map { worker =>
                      val workerExecution = opExecution.getWorkerExecution(worker)
                      // send a pause message
                      workerInterface.pauseWorker(EmptyRequest(), mkContext(worker)).flatMap {
                        resp =>
                          workerExecution.updateState(resp.stateVersion, resp.state)
                          workerInterface
                            .queryStatistics(EmptyRequest(), mkContext(worker))
                            // get the stats from the worker
                            .map {
                              case WorkerMetricsResponse(metrics) =>
                                workerExecution.updateStats(
                                  System.nanoTime(),
                                  metrics.workerStatistics
                                )
                            }
                      }
                    }.toSeq
                )
          }
          .toSeq
      )
      .map { _ =>
        // update frontend workflow status and persist statistics
        val stats = cp.workflowExecution.getAllRegionExecutionsStats
        sendToClient(ExecutionStatsUpdate(stats))
        sendToClient(RuntimeStatisticsPersist(stats))
        // Between levels (one held back for its execution sites, say) every started region has
        // completed, so the aggregate reads COMPLETED although levels remain: report PAUSED.
        val state = cp.workflowExecution.getState
        sendToClient(
          ExecutionStateUpdate(
            if (
              // The execution manager's schedule is the live one (a loop jump replaces it).
              state == WorkflowAggregatedState.COMPLETED && cp.workflowExecutionManager.schedule.hasNext
            )
              WorkflowAggregatedState.PAUSED
            else state
          )
        )
        logger.info(s"workflow paused")
      }
    EmptyReturn()
  }

}
