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
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.SiteRental.SITE_RENTAL
import org.apache.texera.dao.jooq.generated.tables.daos.UserDao
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec

import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.{Callable, CyclicBarrier, Executors}
import scala.jdk.CollectionConverters._
import scala.util.Try

class SpendLedgerSpec extends AnyFlatSpec with BeforeAndAfterAll with MockTexeraDB {

  // $6/hour for at most an hour: every rental reserves $6.
  private val profile = SiteProfile("p", "docker", "container", "test", 6.0, 1.0)

  override protected def beforeAll(): Unit = initializeDBAndReplaceDSLContext()
  override protected def afterAll(): Unit = shutdownDB()

  private def freshLedger(perUser: Double, global: Double): SpendLedger = {
    getDSLContext.deleteFrom(SITE_RENTAL).execute()
    new SpendLedger(() => getDSLContext, perUser, global)
  }

  private def newUser(): Int = {
    val user = new User
    user.setName("site-" + UUID.randomUUID().toString.take(8))
    user.setEmail(user.getName + "@example.com")
    user.setRole(UserRoleEnum.REGULAR)
    new UserDao(getDSLContext.configuration()).insert(user)
    user.getUid
  }

  private def key(): String = "p@" + UUID.randomUUID().toString.take(8)

  "SpendLedger" should "count an open rental at its worst case" in {
    val ledger = freshLedger(perUser = 100, global = 100)
    val uid = newUser()
    ledger.reserve(key(), "me", Some(uid), 1, profile)
    assert(ledger.spent(Some(uid)) == 6.0)
    assert(ledger.spent(None) == 6.0)
  }

  it should "refuse a rental whose worst case passes the user's cap, and record nothing" in {
    val ledger = freshLedger(perUser = 10, global = 100)
    val uid = newUser()
    ledger.reserve(key(), "me", Some(uid), 1, profile)
    val refused =
      intercept[SpendCapExceededException](ledger.reserve(key(), "me", Some(uid), 2, profile))
    assert(refused.scope == "your" && refused.spentUsd == 6.0 && refused.askedUsd == 6.0)
    assert(ledger.openRentals("me").size == 1)
  }

  it should "hold every user to the deployment's cap" in {
    val ledger = freshLedger(perUser = 100, global = 10)
    ledger.reserve(key(), "me", Some(newUser()), 1, profile)
    val refused =
      intercept[SpendCapExceededException](ledger.reserve(key(), "me", Some(newUser()), 2, profile))
    assert(refused.scope == "this deployment's")
  }

  it should "charge a closed rental the time it ran, at least a minute, at most its reservation" in {
    val ledger = freshLedger(perUser = 100, global = 100)
    val start = OffsetDateTime.parse("2026-11-24T10:00:00Z")
    val (short, half, overlong) = (key(), key(), key())
    Seq(short, half, overlong).foreach { k =>
      ledger.reserve(k, "me", None, 1, profile)
      ledger.launching(k, start)
      ledger.launched(k, "m-" + k)
    }
    assert(ledger.settle(short, start.plusSeconds(10)).contains(0.1)) // one-minute minimum
    assert(ledger.settle(half, start.plusSeconds(1800)).contains(3.0))
    assert(ledger.settle(overlong, start.plusSeconds(7200)).contains(6.0)) // capped
    assert(ledger.spent(None) == 9.1)
  }

  it should "charge nothing for a rental whose machine never started, and settle only once" in {
    val ledger = freshLedger(perUser = 100, global = 100)
    val k = key()
    ledger.reserve(k, "me", None, 1, profile)
    assert(ledger.settle(k).contains(0.0))
    assert(ledger.settle(k).isEmpty)
    assert(ledger.spent(None) == 0.0)
    assert(ledger.openRentals("me").isEmpty)
  }

  it should "close rentals of any coordinator once their machines' lifetime is over" in {
    val ledger = freshLedger(perUser = 100, global = 100)
    val (launched, waiting) = (key(), key())
    ledger.reserve(launched, "gone-coordinator", None, 1, profile)
    ledger.reserve(waiting, "gone-coordinator", None, 2, profile)
    val start = OffsetDateTime.now()
    assert(ledger.launching(launched, start.plusHours(3)))
    // Measured from launch: an hour-long machine launched at +3h is still running at +4h.
    ledger.settleExpired(start.plusHours(4))
    assert(ledger.openRentals("gone-coordinator").map(_.siteKey).toSet == Set(launched, waiting))
    ledger.settleExpired(start.plusHours(5))
    assert(ledger.openRentals("gone-coordinator").map(_.siteKey) == Seq(waiting))
    // A reservation that never launched is abandoned only after a day.
    ledger.settleExpired(start.plusDays(2))
    assert(ledger.openRentals("gone-coordinator").isEmpty)
    // And a closed rental can no longer launch.
    assert(!ledger.launching(waiting))
  }

  it should "list open rentals only to the coordinator that opened them" in {
    val ledger = freshLedger(perUser = 100, global = 100)
    val (mine, theirs) = (key(), key())
    ledger.reserve(mine, "me", None, 1, profile)
    ledger.reserve(theirs, "another-coordinator", None, 2, profile)
    assert(ledger.openRentals("me").map(_.siteKey) == Seq(mine))
    assert(ledger.openRentals("another-coordinator").map(_.siteKey) == Seq(theirs))
  }

  it should "let only one of two simultaneous rentals through when only one fits" in {
    val ledger = freshLedger(perUser = 100, global = 10)
    val barrier = new CyclicBarrier(2)
    val pool = Executors.newFixedThreadPool(2)
    try {
      val results = pool
        .invokeAll(
          Seq
            .fill(2)(new Callable[Try[Unit]] {
              override def call(): Try[Unit] = {
                barrier.await()
                Try(ledger.reserve(key(), "me", None, 1, profile))
              }
            })
            .asJava
        )
        .asScala
        .map(_.get())
      assert(results.count(_.isSuccess) == 1)
      assert(
        results.count(_.failed.toOption.exists(_.isInstanceOf[SpendCapExceededException])) == 1
      )
    } finally pool.shutdown()
  }
}
