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

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.web.resource.SyncExecutionResult
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.CountDownLatch

class BackgroundRunsSpec extends AnyFlatSpec with Matchers {

  private def done(state: String) =
    SyncExecutionResult(success = state == "Completed", state, Map.empty, None, None)

  private def service() = WorkflowService.detached(WorkflowIdentity(1), 1)

  "BackgroundRuns" should "protect a running execution and release it when the run ends" in {
    val release = new CountDownLatch(1)
    val started = new CountDownLatch(1)
    val job = BackgroundRuns.start(uid = 7, service()) { (_, onStarted) =>
      onStarted(ExecutionIdentity(4242))
      started.countDown()
      release.await()
      done("Completed")
    }
    started.await()
    BackgroundRuns.isRunning(ExecutionIdentity(4242)) shouldBe true
    job.executionId shouldBe Some(4242L)
    BackgroundRuns.await(job, 0) shouldBe None
    release.countDown()
    BackgroundRuns.await(job, 10).map(_.state) shouldBe Some("Completed")
    job.finishedAt should not be empty
    // removed in the run thread's finally, which follows completing the future
    eventually(!BackgroundRuns.isRunning(ExecutionIdentity(4242)))
  }

  it should "show a job only to the user who started it" in {
    val job = BackgroundRuns.start(uid = 7, service())((_, _) => done("Completed"))
    BackgroundRuns.get(job.id, 7).map(_.id) shouldBe Some(job.id)
    BackgroundRuns.get(job.id, 8) shouldBe None
    BackgroundRuns.get("no-such-job", 7) shouldBe None
  }

  it should "report a run that throws as an error result" in {
    val job = BackgroundRuns.start(uid = 7, service()) { (_, _) =>
      throw new IllegalStateException("engine went away")
    }
    val r = BackgroundRuns.await(job, 10)
    r.map(_.state) shouldBe Some("Error")
    r.flatMap(_.errors) shouldBe Some(List("engine went away"))
  }

  it should "forget jobs that finished long ago and keep recent ones" in {
    val job = BackgroundRuns.start(uid = 7, service())((_, _) => done("Completed"))
    BackgroundRuns.await(job, 10)
    val end = job.finishedAt.get
    BackgroundRuns.forgetOld(end + BackgroundRuns.KeepFinishedMs - 1)
    BackgroundRuns.get(job.id, 7) should not be empty
    BackgroundRuns.forgetOld(end + BackgroundRuns.KeepFinishedMs + 1)
    BackgroundRuns.get(job.id, 7) shouldBe None
  }

  it should "refuse a user's run beyond the running limit, and not count other users' runs" in {
    val release = new CountDownLatch(1)
    val held = (1 to BackgroundRuns.MaxRunningPerUser).map { _ =>
      BackgroundRuns.start(uid = 11, service()) { (_, _) =>
        release.await(); done("Completed")
      }
    }
    an[IllegalStateException] should be thrownBy
      BackgroundRuns.start(uid = 11, service())((_, _) => done("Completed"))
    val other = BackgroundRuns.start(uid = 12, service())((_, _) => done("Completed"))
    BackgroundRuns.await(other, 10).map(_.state) shouldBe Some("Completed")
    release.countDown()
    held.foreach(j => BackgroundRuns.await(j, 10) should not be empty)
    // finished runs no longer count
    val again = BackgroundRuns.start(uid = 11, service())((_, _) => done("Completed"))
    BackgroundRuns.await(again, 10).map(_.state) shouldBe Some("Completed")
  }

  it should "protect a detached run on the caller's thread while it runs" in {
    val eid = ExecutionIdentity(777)
    val seen = BackgroundRuns.protect(service()) { started =>
      started(eid)
      BackgroundRuns.isRunning(eid)
    }
    seen shouldBe true
    BackgroundRuns.isRunning(eid) shouldBe false
    an[IllegalStateException] should be thrownBy BackgroundRuns.protect(service()) { started =>
      started(ExecutionIdentity(778))
      throw new IllegalStateException("boom")
    }
    BackgroundRuns.isRunning(ExecutionIdentity(778)) shouldBe false
  }

  it should "drop a finished job's service" in {
    val job = BackgroundRuns.start(uid = 7, service())((_, _) => done("Completed"))
    BackgroundRuns.await(job, 10)
    eventually(job.service.isEmpty)
  }

  private def eventually(cond: => Boolean): Unit = {
    val deadline = System.currentTimeMillis() + 5000
    while (!cond && System.currentTimeMillis() < deadline) Thread.sleep(10)
    cond shouldBe true
  }
}
