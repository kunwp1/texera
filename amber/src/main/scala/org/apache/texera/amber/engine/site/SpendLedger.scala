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
import org.apache.texera.dao.jooq.generated.enums.SiteRentalStatusEnum
import org.apache.texera.dao.jooq.generated.tables.SiteRental.SITE_RENTAL
import org.jooq.impl.DSL
import org.jooq.{Condition, DSLContext}

import java.math.{BigDecimal => JBigDecimal, RoundingMode}
import java.time.{Duration, OffsetDateTime}

/** The rental would take spend past a cap. Carries the numbers so the refusal can explain itself. */
final class SpendCapExceededException(
    val scope: String,
    val capUsd: Double,
    val spentUsd: Double,
    val askedUsd: Double
) extends RuntimeException(
      f"renting this machine could cost up to $$$askedUsd%.2f, but $scope spend is already " +
        f"$$$spentUsd%.2f of a $$$capUsd%.2f cap"
    )

/** A rental the ledger still considers open, for reaping and settling after a restart. */
final case class OpenRental(siteKey: String, provider: String, machineId: Option[String])

/**
  * The record of what execution sites cost, and the gate in front of every rental.
  *
  * A rental is reserved at its worst case (price x max hours) before the machine is started,
  * and refused if that would take the user's or the deployment's total past its cap. Because
  * every machine also ends itself at max hours, the reservation is a hard bound on what the
  * rental can cost, so the caps hold even if this JVM dies mid-rental. At release the rental
  * is charged what it actually ran (EC2 bills per second with a one-minute minimum).
  */
class SpendLedger(dsl: () => DSLContext, perUserCapUsd: Double, globalCapUsd: Double) {

  // Serializes reservations, so two runs cannot both fit under a cap that only fits one.
  private val ReservationLock = 0x7e5e7a51L

  // What a rental counts toward the caps: its charge once closed, its reservation while open.
  private val counted =
    DSL
      .when(SITE_RENTAL.STATUS.eq(SiteRentalStatusEnum.RELEASED), SITE_RENTAL.CHARGED_USD)
      .otherwise(SITE_RENTAL.RESERVED_USD)

  def reserve(
      siteKey: String,
      owner: String,
      uid: Option[Int],
      eid: Long,
      profile: SiteProfile
  ): Unit = {
    val asked = usd(profile.worstCaseUsd)
    dsl().transaction { configuration =>
      val tx = DSL.using(configuration)
      tx.execute("SELECT pg_advisory_xact_lock(?)", Long.box(ReservationLock))
      uid.foreach { id =>
        check(tx, "your", perUserCapUsd, SITE_RENTAL.UID.eq(id), asked)
      }
      check(tx, "this deployment's", globalCapUsd, DSL.trueCondition(), asked)
      tx.insertInto(SITE_RENTAL)
        .set(SITE_RENTAL.SITE_KEY, siteKey)
        .set(SITE_RENTAL.OWNER, owner)
        .set(SITE_RENTAL.UID, uid.map(Int.box).orNull)
        .set(SITE_RENTAL.EID, Long.box(eid))
        .set(SITE_RENTAL.PROFILE, profile.name)
        .set(SITE_RENTAL.PROVIDER, profile.provider)
        .set(SITE_RENTAL.PRICE_PER_HOUR_USD, usd(profile.pricePerHourUsd))
        .set(SITE_RENTAL.RESERVED_USD, asked)
        .set(SITE_RENTAL.STATUS, SiteRentalStatusEnum.RESERVED)
        .execute()
    }
  }

  private def check(
      tx: DSLContext,
      scope: String,
      cap: Double,
      who: Condition,
      asked: JBigDecimal
  ): Unit = {
    val spent = spentWhere(tx, who)
    if (spent.add(asked).compareTo(usd(cap)) > 0)
      throw new SpendCapExceededException(scope, cap, spent.doubleValue(), asked.doubleValue())
  }

  /** Total that counts toward the caps: settled charges plus open reservations. */
  def spent(uid: Option[Int]): Double =
    spentWhere(dsl(), uid.map(id => SITE_RENTAL.UID.eq(id)).getOrElse(DSL.trueCondition()))
      .doubleValue()

  private def spentWhere(ctx: DSLContext, who: Condition): JBigDecimal =
    Option(
      ctx.select(DSL.sum(counted)).from(SITE_RENTAL).where(who).fetchOne(0, classOf[JBigDecimal])
    )
      .getOrElse(JBigDecimal.ZERO)

  /**
    * A machine is about to be requested: it may bill from now. Recorded before the request, so
    * a coordinator that dies while the machine starts still leaves the rental charged for its
    * time, not settled at zero. False if the rental is no longer open for a launch (closed by
    * the expiry sweep, say): the machine must then not be requested.
    */
  def launching(siteKey: String, at: OffsetDateTime = OffsetDateTime.now()): Boolean =
    dsl()
      .update(SITE_RENTAL)
      .set(SITE_RENTAL.LAUNCHED_AT, at)
      .set(SITE_RENTAL.STATUS, SiteRentalStatusEnum.RUNNING)
      .where(
        SITE_RENTAL.SITE_KEY.eq(siteKey).and(SITE_RENTAL.STATUS.eq(SiteRentalStatusEnum.RESERVED))
      )
      .execute() == 1

  /** The machine the rental runs on, once the provider has named it. */
  def launched(siteKey: String, machineId: String): Unit =
    dsl()
      .update(SITE_RENTAL)
      .set(SITE_RENTAL.MACHINE_ID, machineId)
      .where(SITE_RENTAL.SITE_KEY.eq(siteKey))
      .execute()

  /**
    * Closes the rental and charges it the time it ran. Idempotent: an already closed rental
    * keeps its first charge. Returns the charge, if this call closed it.
    */
  def settle(siteKey: String, at: OffsetDateTime = OffsetDateTime.now()): Option[Double] =
    dsl().transactionResult { configuration =>
      val tx = DSL.using(configuration)
      Option(
        tx.selectFrom(SITE_RENTAL)
          .where(
            SITE_RENTAL.SITE_KEY
              .eq(siteKey)
              .and(SITE_RENTAL.STATUS.ne(SiteRentalStatusEnum.RELEASED))
          )
          .forUpdate()
          .fetchOne()
      ).map { rental =>
        val charged = Option(rental.getLaunchedAt) match {
          case None => JBigDecimal.ZERO
          case Some(launchedAt) =>
            val seconds = math.max(60L, Duration.between(launchedAt, at).getSeconds)
            rental.getPricePerHourUsd
              .multiply(JBigDecimal.valueOf(seconds))
              .divide(JBigDecimal.valueOf(3600), 6, RoundingMode.HALF_UP)
              .min(rental.getReservedUsd)
        }
        tx.update(SITE_RENTAL)
          .set(SITE_RENTAL.STATUS, SiteRentalStatusEnum.RELEASED)
          .set(SITE_RENTAL.CHARGED_USD, charged)
          .set(SITE_RENTAL.RELEASED_AT, at)
          .where(SITE_RENTAL.SITE_KEY.eq(siteKey))
          .execute()
        charged.doubleValue()
      }
    }

  /**
    * Closes every open rental, of any coordinator, older than its machine's lifetime: the
    * machine has ended itself by now, so the rental can only be charged its full reservation.
    * Keeps rentals of coordinators that are gone for good from counting against the caps.
    */
  def settleExpired(at: OffsetDateTime = OffsetDateTime.now()): Unit = {
    import scala.jdk.CollectionConverters._
    dsl()
      .selectFrom(SITE_RENTAL)
      .where(
        SITE_RENTAL.STATUS
          .ne(SiteRentalStatusEnum.RELEASED)
          .and(SITE_RENTAL.PRICE_PER_HOUR_USD.gt(JBigDecimal.ZERO))
      )
      .fetch()
      .asScala
      .filter { r =>
        Option(r.getLaunchedAt) match {
          // A machine ends itself max-hours after it launched (with some slack for shutdown).
          case Some(launchedAt) =>
            val hours = r.getReservedUsd.divide(r.getPricePerHourUsd, 6, RoundingMode.HALF_UP)
            launchedAt
              .plus(Duration.ofSeconds((hours.doubleValue() * 3600).toLong).plusMinutes(10))
              .isBefore(at)
          // Never launched: its run may still reach the region that needs it, so only a
          // reservation older than any run would last is abandoned.
          case None => r.getReservedAt.plus(UnlaunchedReservationLifetime).isBefore(at)
        }
      }
      .foreach(r => settle(r.getSiteKey, at))
  }

  /** Rentals `owner` (a coordinator) opened and has not closed. */
  def openRentals(owner: String): Seq[OpenRental] = {
    import scala.jdk.CollectionConverters._
    dsl()
      .selectFrom(SITE_RENTAL)
      .where(SITE_RENTAL.STATUS.ne(SiteRentalStatusEnum.RELEASED).and(SITE_RENTAL.OWNER.eq(owner)))
      .fetch()
      .asScala
      .map(r => OpenRental(r.getSiteKey, r.getProvider, Option(r.getMachineId)))
      .toSeq
  }

  private val UnlaunchedReservationLifetime = Duration.ofDays(1)

  private def usd(value: Double): JBigDecimal =
    JBigDecimal.valueOf(value).setScale(6, RoundingMode.HALF_UP)
}
