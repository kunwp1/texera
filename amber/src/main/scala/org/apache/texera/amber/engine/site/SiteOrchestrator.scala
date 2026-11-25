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

import com.typesafe.scalalogging.LazyLogging
import org.apache.pekko.cluster.Cluster
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.core.workflow.PinnedSite
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.common.config.{SiteConfig, SiteProfile, SiteRequirement}
import org.apache.texera.common.util.RetryUtil
import org.apache.texera.dao.SqlServer

import java.time.{Duration => JDuration, OffsetDateTime}
import java.util.concurrent.{Executors, ScheduledFuture, ThreadFactory, TimeUnit}
import scala.collection.concurrent.TrieMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.util.control.NonFatal

/**
  * Rents, connects and releases the execution sites of each execution.
  *
  * [[start]] runs before an execution begins: it checks the requested profiles and reserves
  * every rental in the ledger synchronously -- so an unaffordable run is refused before it
  * starts -- then brings each site up in the background while the execution's first regions
  * run. Worker placement waits for a site in [[ExecutionSites.awaitAddresses]]. [[release]]
  * runs when the execution ends, however it ends, and tears every site down.
  */
object SiteOrchestrator extends LazyLogging {

  /**
    * One rented machine. Keyed by the site key of the execution that rented it; a later
    * execution of the same user can run on it while it is warm. Mutable fields are guarded by
    * the instance's own lock.
    */
  private final class Lease(
      val leaseKey: String,
      val uid: Option[Int],
      val profile: SiteProfile,
      val provider: SiteProvider
  ) {
    var machine: Option[SiteMachine] = None
    var node: Option[RunningNode] = None
    var keys: Option[SiteKeys] = None
    // A machine is being launched: nothing to stop yet, and the rental cannot be settled.
    var provisioning: Boolean = false
    // Whether bringing the machine up has begun; the scheduler starts it when it is needed.
    var started: Boolean = false
    var released: Boolean = false
    var launchedAt: Option[OffsetDateTime] = None
    // Its node left the cluster unasked: never keep or hand out this lease again.
    @volatile var lost: Boolean = false

    /** Whether the machine has launched and has enough lifetime left to be worth reusing. */
    def hasLifeLeft: Boolean =
      launchedAt.exists(at =>
        JDuration
          .between(OffsetDateTime.now(), at.plusSeconds((profile.maxHours * 3600).toLong))
          .compareTo(JDuration.ofMinutes(SiteConfig.warmMinRemainingMinutes)) > 0
      )
  }

  // Each execution's site keys, and the lease each one runs on.
  private val sitesByExecution = TrieMap.empty[ExecutionIdentity, Seq[String]]
  private val leaseOfSite = TrieMap.empty[String, Lease]
  // Every lease this coordinator holds (in use or warm), by lease key, until it is ended.
  private val leases = TrieMap.empty[String, Lease]
  // Idle leases kept for a later execution, by lease key, with the timer that ends them.
  private val warm = TrieMap.empty[String, (Lease, ScheduledFuture[_])]
  private val timers = Executors.newSingleThreadScheduledExecutor(new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val t = new Thread(r, "site-warm-leases")
      t.setDaemon(true)
      t
    }
  })

  /**
    * Which coordinator rented a machine or rental. Many coordinators (one per computing unit)
    * can share a ledger and a cloud account; each reaps only what it rented itself.
    */
  lazy val owner: String =
    if (SiteConfig.owner.nonEmpty) SiteConfig.owner
    else java.net.InetAddress.getLocalHost.getHostName

  private lazy val ledger =
    new SpendLedger(
      () => SqlServer.getInstance().createDSLContext(),
      SiteConfig.spendCapPerUserUsd,
      SiteConfig.spendCapGlobalUsd
    )

  private lazy val connector: SiteConnector = SiteConnector.fromConfig()

  private lazy val bundle: SiteNodeBundle = SiteNodeBundle.locate(SiteConfig.nodeBundleDir)

  // EC2 is offered only once its network is configured, so an unconfigured deployment never
  // calls a cloud API (not even to reap) with whatever credentials its host happens to have.
  private def ec2Configured: Boolean =
    SiteConfig.ec2SubnetId.nonEmpty && SiteConfig.ec2SecurityGroupId.nonEmpty

  private lazy val providers: Map[String, SiteProvider] = Map(
    "docker" -> new DockerSiteProvider(SiteConfig.dockerCli, SiteConfig.nodeImage, () => bundle)
  ) ++ Option.when(ec2Configured)(
    "ec2" -> new Ec2SiteProvider(
      Ec2Settings(
        region = SiteConfig.ec2Region,
        amiId = SiteConfig.ec2AmiId,
        armAmiId = SiteConfig.ec2ArmAmiId,
        subnetId = SiteConfig.ec2SubnetId,
        securityGroupId = SiteConfig.ec2SecurityGroupId,
        sshUser = SiteConfig.ec2SshUser,
        rootVolumeGib = SiteConfig.ec2RootVolumeGib,
        tags = SiteConfig.ec2Tags,
        cpuImage = SiteConfig.nodeImage,
        gpuImage = SiteConfig.nodeGpuImage,
        armImage = SiteConfig.nodeArmImage,
        bundleUrl = () => {
          require(
            SiteConfig.nodeBundleS3Uri.nonEmpty,
            "site.node.bundle-s3-uri is required for the ec2 provider"
          )
          bundle.publish(SiteConfig.nodeBundleS3Uri, SiteConfig.ec2Region, JDuration.ofHours(2))
        },
        imageUrl = image =>
          Option.when(SiteConfig.nodeImageArchiveS3Uri.nonEmpty) {
            val (bucket, key) =
              SiteNodeBundle.imageArchiveKey(SiteConfig.nodeImageArchiveS3Uri, image)
            SiteNodeBundle.presignGet(bucket, key, SiteConfig.ec2Region, JDuration.ofHours(2))
          }
      )
    )
  )

  private val pool = Executors.newCachedThreadPool(new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val t = new Thread(r, "site-orchestrator")
      t.setDaemon(true)
      t
    }
  })

  private def requireEnabled(): Unit =
    if (!SiteConfig.enabled)
      throw new IllegalStateException(
        "this workflow asks for execution sites, but they are not enabled on this deployment"
      )

  /**
    * Resolves each operator's requirement to the cheapest profile that satisfies it. Real cloud
    * providers are preferred: the docker test provider is considered only when no other is
    * configured, or it would win every requirement at no cost.
    */
  def resolveRequirements(requirements: Map[String, SiteRequirement]): Map[String, String] = {
    if (requirements.isEmpty) return Map.empty
    requireEnabled()
    val rentable = providers.keySet
    val usable = if (rentable.exists(_ != "docker")) rentable - "docker" else rentable
    requirements.map {
      case (operatorId, requirement) =>
        val profile = SiteConfig
          .resolve(requirement, usable)
          .getOrElse(
            throw new IllegalArgumentException(
              s"no execution site satisfies the requirement of operator $operatorId: $requirement"
            )
          )
        logger.info(s"operator $operatorId: $requirement resolved to ${profile.name}")
        operatorId -> profile.name
    }
  }

  /** Whether the execution runs on the lease (the cluster role of a site node). */
  def ownsSite(executionId: ExecutionIdentity, leaseKey: String): Boolean =
    sitesByExecution
      .get(executionId)
      .exists(_.exists(leaseOfSite.get(_).exists(_.leaseKey == leaseKey)))

  /** The menu users and agents choose from. */
  def profiles: Seq[SiteProfile] = SiteConfig.profiles

  /** Settled charges plus open reservations, toward the user's cap. */
  def spentUsd(uid: Option[Int]): Double = ledger.spent(uid)

  /**
    * Reserves and starts bringing up a site for each distinct profile in `operatorSites`.
    * Throws, having reserved nothing, if sites are disabled, a profile is unknown, or a cap
    * would be exceeded.
    */
  def start(
      executionId: ExecutionIdentity,
      uid: Option[Int],
      operatorSites: Map[String, String]
  ): Unit = {
    if (operatorSites.isEmpty) return
    requireEnabled()
    val requested = operatorSites.values.toSeq.distinct.map { name =>
      SiteConfig
        .profile(name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"unknown execution site '$name'; available: ${SiteConfig.profiles.map(_.name).mkString(", ")}"
          )
        )
    }
    val sites = ArrayBuffer.empty[(String, Lease)]
    try requested.foreach { profile =>
      val provider = providers.getOrElse(
        profile.provider,
        throw new IllegalArgumentException(
          if (profile.provider == "ec2")
            s"site '${profile.name}' needs the ec2 provider, which this deployment has not " +
              "configured (site.ec2.subnet-id and site.ec2.security-group-id)"
          else s"site '${profile.name}' uses unknown provider '${profile.provider}'"
        )
      )
      val siteKey = PinnedSite.keyFor(profile.name, executionId)
      takeWarm(uid, profile) match {
        case Some(lease) =>
          // Its reservation was made when it was rented and bounds its whole lifetime.
          logger.info(s"execution site $siteKey runs on warm lease ${lease.leaseKey}")
          ExecutionSites.alias(siteKey, lease.leaseKey)
          sites += siteKey -> lease
        case None =>
          ledger.reserve(siteKey, owner, uid, executionId.id, profile)
          ExecutionSites.expect(siteKey)
          val lease = new Lease(siteKey, uid, profile, provider)
          leases.put(siteKey, lease)
          sites += siteKey -> lease
      }
    } catch {
      case NonFatal(e) =>
        sites.foreach {
          case (siteKey, lease) =>
            if (lease.leaseKey == siteKey) ledger.settle(siteKey) else park(lease)
            ExecutionSites.unalias(siteKey)
        }
        throw e
    }
    sites.foreach { case (siteKey, lease) => leaseOfSite.put(siteKey, lease) }
    sitesByExecution.put(executionId, sites.map(_._1).toSeq)
    // Renting per region: the scheduler starts each machine one level before the level that
    // needs it (startRenting). Otherwise every machine starts now, with the run.
    if (!SiteConfig.perRegionRental) sites.foreach { case (siteKey, _) => startRenting(siteKey) }
  }

  private def bringUp(site: Lease): Unit = {
    // Released before its turn came: never launch it, just close the rental.
    val cancelled = site.synchronized {
      if (site.released) site.provisioning = false
      site.released
    }
    if (cancelled) return teardown(site)
    try {
      val keys = SiteKeys.generate()
      site.synchronized(site.keys = Some(keys))
      // Charged from just before the launch request: billing starts no earlier than that.
      val launchedAt = OffsetDateTime.now()
      // In memory first: from here the shutdown hook treats the machine as possibly requested.
      site.synchronized(site.launchedAt = Some(launchedAt))
      if (!ledger.launching(site.leaseKey, launchedAt)) {
        site.synchronized(site.launchedAt = None)
        throw new IllegalStateException(
          s"the rental of ${site.leaseKey} was closed before it launched"
        )
      }
      val machine = site.provider.provision(
        ProvisionRequest(
          site.leaseKey,
          owner,
          site.profile,
          keys,
          (site.profile.maxHours * 3600).toLong.seconds,
          connector.bootScript(site.leaseKey)
        )
      )
      // Recorded before anything else can fail, so a failure below still stops this machine.
      site.synchronized(site.machine = Some(machine))
      // From the machine being up: covers its boot, its downloads and its node joining.
      val deadline = SiteConfig.joinTimeoutSeconds.seconds.fromNow
      ledger.launched(site.leaseKey, machine.machineId)
      val stillWanted = site.synchronized {
        site.provisioning = false
        !site.released
      }
      if (!stillWanted) return teardown(site)
      // A node that ends before joining fails the site now, with its own last words, rather
      // than leaving placement to time out. After joining, the cluster listener owns failures.
      val node = connector.start(
        machine,
        site.profile,
        SiteNodeSpec.forSite(site.leaseKey),
        keys,
        site.provider,
        deadline,
        reason =>
          ExecutionSites.failed(
            site.leaseKey,
            new IllegalStateException(s"execution site ${site.leaseKey} stopped ($reason)")
          )
      )
      failIfNotJoinedBy(site, deadline)
      val keep = site.synchronized {
        site.node = Some(node)
        !site.released
      }
      if (!keep) teardown(site)
    } catch {
      case NonFatal(e) =>
        logger.error(s"execution site ${site.leaseKey} could not be started", e)
        ExecutionSites.failed(site.leaseKey, e)
        site.synchronized(site.provisioning = false)
        teardown(site)
    }
  }

  /**
    * The connector returns once the engine is starting; joining the cluster can still fail
    * silently (a wrong address, a blocked port). Fails the site if it has not joined by the
    * deadline, since nothing else would: the scheduler waits for the join without one.
    */
  private def failIfNotJoinedBy(site: Lease, deadline: Deadline): Unit =
    timers.schedule(
      new Runnable {
        override def run(): Unit =
          if (ExecutionSites.joinedFuture(site.leaseKey).exists(!_.isCompleted)) {
            ExecutionSites.failed(
              site.leaseKey,
              new IllegalStateException(
                s"execution site ${site.leaseKey} did not join the cluster within " +
                  s"${SiteConfig.joinTimeoutSeconds}s"
              )
            )
            site.lost = true
            end(site)
          }
      },
      math.max(1L, deadline.timeLeft.toSeconds),
      TimeUnit.SECONDS
    )

  /** Starts bringing the site's machine up, if it has not started yet. Returns at once. */
  def startRenting(siteKey: String): Unit =
    leaseOfSite.get(siteKey).foreach { site =>
      val start = site.synchronized {
        val first = !site.started && !site.released
        site.started = true
        if (first) site.provisioning = true
        first
      }
      if (start) pool.submit(new Runnable { override def run(): Unit = bringUp(site) })
    }

  /** Lets go of every site of the execution. Idempotent. */
  def release(executionId: ExecutionIdentity): Unit =
    sitesByExecution.remove(executionId).foreach(_.foreach(retire))

  /**
    * The execution is done with the site (its last region finished, or the execution ended):
    * keep its machine warm for a later execution when that is enabled and worthwhile, otherwise
    * stop it.
    */
  def retire(siteKey: String): Unit =
    leaseOfSite.remove(siteKey).foreach { lease =>
      ExecutionSites.unalias(siteKey)
      if (worthKeeping(lease)) park(lease) else end(lease)
    }

  private def worthKeeping(lease: Lease): Boolean =
    SiteConfig.warmLeaseSeconds > 0 && !lease.lost && lease.synchronized {
      !lease.released && lease.node.isDefined
    } && ExecutionSites.joinedFuture(lease.leaseKey).exists(_.value.exists(_.isSuccess)) &&
      lease.hasLifeLeft

  /** Keeps an idle lease for a later execution, and ends it if none takes it in time. */
  private def park(lease: Lease): Unit = {
    val timer = timers.schedule(
      new Runnable {
        override def run(): Unit = warm.remove(lease.leaseKey).foreach { case (l, _) => end(l) }
      },
      SiteConfig.warmLeaseSeconds.toLong,
      TimeUnit.SECONDS
    )
    warm.put(lease.leaseKey, (lease, timer))
    logger.info(s"keeping ${lease.leaseKey} warm for ${SiteConfig.warmLeaseSeconds}s")
  }

  /** Takes a warm lease the user rented for this profile, if one still has life left. */
  private def takeWarm(uid: Option[Int], profile: SiteProfile): Option[Lease] =
    warm.values
      .collect {
        case (lease, _) if lease.uid == uid && lease.profile.name == profile.name => lease
      }
      .find(lease =>
        lease.hasLifeLeft &&
          warm.remove(lease.leaseKey).exists { case (_, timer) => timer.cancel(false); true }
      )

  private def end(lease: Lease): Unit = {
    lease.synchronized(lease.released = true)
    ExecutionSites.releasing(lease.leaseKey)
    pool.submit(new Runnable { override def run(): Unit = teardown(lease) })
  }

  /** A site node left the cluster without being asked to; a warm lease on it is gone. */
  def nodeLost(leaseKey: String): Unit = {
    // In use, it is ended when retired; warm, it is ended now.
    leases.get(leaseKey).foreach(_.lost = true)
    warm.remove(leaseKey).foreach { case (lease, timer) => timer.cancel(false); end(lease) }
  }

  /**
    * Stops the node and the machine and closes the rental. While the machine is still being
    * launched there is nothing to stop yet; [[bringUp]] calls this again once it returns.
    */
  private def teardown(site: Lease): Unit = {
    val (node, machine, keys, settle) = site.synchronized {
      val taken = (site.node, site.machine, site.keys, !site.provisioning)
      site.node = None
      site.machine = None
      if (!site.provisioning) site.keys = None
      taken
    }
    leaveCluster(site.leaseKey)
    node.foreach(n => quietly(s"closing the session to ${site.leaseKey}")(n.close()))
    // A machine that could not be stopped keeps billing, so its rental stays open at its
    // reservation (which still bounds it); the next startup's reaper retries the release.
    val stopped = machine.forall(m => releaseWithRetry(site.provider, m.machineId))
    if (settle && stopped) {
      keys.foreach(_.delete())
      leases.remove(site.leaseKey)
      ledger.settle(site.leaseKey).foreach { charged =>
        logger.info(f"execution site ${site.leaseKey} released, charged $$$charged%.4f")
      }
      if (ExecutionSites.joinedFuture(site.leaseKey).forall(!_.isCompleted)) {
        ExecutionSites.failed(site.leaseKey, new IllegalStateException("execution site released"))
        ExecutionSites.forget(site.leaseKey)
      }
    }
  }

  /** Stops the machine, retrying with backoff; false if it could not be stopped. */
  private def releaseWithRetry(
      provider: SiteProvider,
      machineId: String,
      attempts: Int = 5
  ): Boolean =
    try {
      RetryUtil.withBackoff(
        s"stop $machineId",
        maxAttempts = attempts,
        initialDelayMillis = 4000,
        onRetry = attempt => logger.warn(attempt.message)
      )(provider.release(machineId))
      true
    } catch {
      case NonFatal(e) =>
        logger.error(s"$e; its rental stays open and it ends itself at its lifetime cap")
        false
    }

  /**
    * Asks the site's node to leave the cluster and waits (briefly) until it has, so that stopping
    * it afterwards is not seen as a node failure by the rest of the cluster.
    */
  private def leaveCluster(siteKey: String): Unit =
    ExecutionSites.joinedFuture(siteKey).flatMap(_.value).flatMap(_.toOption).foreach { address =>
      quietly(s"asking $siteKey to leave the cluster") {
        val cluster = Cluster(AmberRuntime.actorSystem)
        cluster.leave(address)
        val deadline = 15.seconds.fromNow
        while (deadline.hasTimeLeft() && cluster.state.members.exists(_.address == address)) {
          Thread.sleep(250)
        }
      }
    }

  // A coordinator that exits (a computing unit terminated, a restart) stops what it rented,
  // including warm machines, which exist to outlive runs. Bounded: one stop attempt each.
  sys.addShutdownHook {
    leases.values.foreach { lease =>
      // Launching: a machine may already have been requested but is not recorded yet, so it
      // cannot be stopped. A queued lease has none; a recorded machine is stopped below.
      val (machine, launching) = lease.synchronized(
        (lease.machine, lease.provisioning && lease.launchedAt.isDefined && lease.machine.isEmpty)
      )
      val stopped = machine.forall(m => releaseWithRetry(lease.provider, m.machineId, attempts = 1))
      // A machine still being launched cannot be stopped yet: its rental stays open at its
      // reservation, which still bounds what it can cost.
      if (stopped && !launching)
        quietly(s"settling ${lease.leaseKey} at shutdown")(ledger.settle(lease.leaseKey))
    }
  }

  /**
    * Stops the machines and closes the rentals this coordinator left behind when it died
    * mid-run. Call once at startup, before the coordinator accepts any run: it treats everything
    * of its own that is still open as orphaned. A rental is closed only once its machine is known
    * to be gone, so a machine that cannot be stopped stays counted at its reservation.
    */
  def reapOrphans(): Unit = {
    if (!SiteConfig.enabled) return
    ledger.settleExpired()
    val inUse = leases.keySet
    val stillRunning = providers.values.toSeq.flatMap { provider =>
      try provider.listOwned(owner).filterNot(m => inUse.contains(m.siteKey)).filterNot { orphan =>
        logger
          .warn(s"reaping orphaned execution-site machine ${orphan.machineId} (${orphan.siteKey})")
        releaseWithRetry(provider, orphan.machineId)
      } catch {
        case NonFatal(e) =>
          // Could not even look: keep every open rental of this provider counted.
          logger.warn(s"could not list ${provider.getClass.getSimpleName} machines to reap", e)
          ledger.openRentals(owner).filter(_.provider == providerName(provider)).map { r =>
            OwnedMachine(r.machineId.getOrElse(""), r.siteKey)
          }
      }
    }
    val keepOpen = stillRunning.map(_.siteKey).toSet
    ledger.openRentals(owner).filterNot(r => keepOpen(r.siteKey) || inUse(r.siteKey)).foreach {
      rental =>
        ledger.settle(rental.siteKey)
    }
  }

  private def providerName(provider: SiteProvider): String =
    providers.collectFirst { case (name, p) if p eq provider => name }.getOrElse("")

  private def quietly(what: String)(action: => Unit): Unit =
    try action
    catch { case NonFatal(e) => logger.warn(s"$what failed", e) }
}
