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
import org.apache.texera.dao.SqlServer

import java.time.{Duration => JDuration, OffsetDateTime}
import java.util.concurrent.{Executors, ThreadFactory}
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

  /** One rental. Mutable fields are guarded by the instance's own lock. */
  private final class ActiveSite(
      val siteKey: String,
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
  }

  private val sitesByExecution = TrieMap.empty[ExecutionIdentity, Seq[ActiveSite]]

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
        bundleUrl = () => {
          require(
            SiteConfig.nodeBundleS3Uri.nonEmpty,
            "site.node.bundle-s3-uri is required for the ec2 provider"
          )
          bundle.publish(SiteConfig.nodeBundleS3Uri, SiteConfig.ec2Region, JDuration.ofHours(2))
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

  /**
    * Resolves each operator's requirement to the cheapest profile that satisfies it. Real cloud
    * providers are preferred: the docker test provider is considered only when no other is
    * configured, or it would win every requirement at no cost.
    */
  def resolveRequirements(requirements: Map[String, SiteRequirement]): Map[String, String] = {
    if (requirements.isEmpty) return Map.empty
    if (!SiteConfig.enabled)
      throw new IllegalStateException(
        "this workflow asks for execution sites, but they are not enabled on this deployment"
      )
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

  def ownsSite(executionId: ExecutionIdentity, siteKey: String): Boolean =
    sitesByExecution.get(executionId).exists(_.exists(_.siteKey == siteKey))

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
    if (!SiteConfig.enabled)
      throw new IllegalStateException(
        "this workflow asks for execution sites, but they are not enabled on this deployment"
      )
    val requested = operatorSites.values.toSeq.distinct.map { name =>
      SiteConfig
        .profile(name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"unknown execution site '$name'; available: ${SiteConfig.profiles.map(_.name).mkString(", ")}"
          )
        )
    }
    val sites = ArrayBuffer.empty[ActiveSite]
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
      ledger.reserve(siteKey, owner, uid, executionId.id, profile)
      sites += new ActiveSite(siteKey, profile, provider)
    } catch {
      case NonFatal(e) =>
        sites.foreach(site => ledger.settle(site.siteKey))
        throw e
    }
    sitesByExecution.put(executionId, sites.toSeq)
    sites.foreach { site =>
      ExecutionSites.expect(site.siteKey)
      // Renting per region: the scheduler starts each machine one level before the level that
      // needs it (startRenting). Otherwise every machine starts now, with the run.
      if (!SiteConfig.perRegionRental) startRenting(site.siteKey)
    }
  }

  private def bringUp(site: ActiveSite): Unit = {
    val deadline = SiteConfig.joinTimeoutSeconds.seconds.fromNow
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
      val machine = site.provider.provision(
        ProvisionRequest(
          site.siteKey,
          owner,
          site.profile,
          keys,
          (site.profile.maxHours * 3600).toLong.seconds,
          connector.bootScript(site.siteKey)
        )
      )
      // Recorded before anything else can fail, so a failure below still stops this machine.
      site.synchronized(site.machine = Some(machine))
      ledger.launched(site.siteKey, machine.machineId, launchedAt)
      val stillWanted = site.synchronized {
        site.launchedAt = Some(launchedAt)
        site.provisioning = false
        !site.released
      }
      if (!stillWanted) return teardown(site)
      // A node that ends before joining fails the site now, with its own last words, rather
      // than leaving placement to time out. After joining, the cluster listener owns failures.
      val node = connector.start(
        machine,
        site.profile,
        SiteNodeSpec.forSite(site.siteKey),
        keys,
        site.provider,
        deadline,
        reason =>
          ExecutionSites.failed(
            site.siteKey,
            new IllegalStateException(s"execution site ${site.siteKey} stopped ($reason)")
          )
      )
      val keep = site.synchronized {
        site.node = Some(node)
        !site.released
      }
      if (!keep) teardown(site)
    } catch {
      case NonFatal(e) =>
        logger.error(s"execution site ${site.siteKey} could not be started", e)
        ExecutionSites.failed(site.siteKey, e)
        site.synchronized(site.provisioning = false)
        teardown(site)
    }
  }

  private def find(siteKey: String): Option[ActiveSite] =
    sitesByExecution.values.flatten.find(_.siteKey == siteKey)

  /** Starts bringing the site's machine up, if it has not started yet. Returns at once. */
  def startRenting(siteKey: String): Unit =
    find(siteKey).foreach { site =>
      val start = site.synchronized {
        val first = !site.started && !site.released
        site.started = true
        if (first) site.provisioning = true
        first
      }
      if (start) pool.submit(new Runnable { override def run(): Unit = bringUp(site) })
    }

  /** Tears down one site whose regions have all finished, before the execution ends. */
  def releaseSite(siteKey: String): Unit =
    find(siteKey).foreach { site =>
      site.synchronized(site.released = true)
      ExecutionSites.releasing(siteKey)
      pool.submit(new Runnable { override def run(): Unit = teardown(site) })
    }

  /** Tears down every site of the execution. Idempotent. */
  def release(executionId: ExecutionIdentity): Unit =
    sitesByExecution
      .remove(executionId)
      .foreach(_.foreach { site =>
        site.synchronized(site.released = true)
        ExecutionSites.releasing(site.siteKey)
        pool.submit(new Runnable { override def run(): Unit = teardown(site) })
      })

  /**
    * Stops the node and the machine and closes the rental. While the machine is still being
    * launched there is nothing to stop yet; [[bringUp]] calls this again once it returns.
    */
  private def teardown(site: ActiveSite): Unit = {
    val (node, machine, keys, settle) = site.synchronized {
      val taken = (site.node, site.machine, site.keys, !site.provisioning)
      site.node = None
      site.machine = None
      if (!site.provisioning) site.keys = None
      taken
    }
    leaveCluster(site.siteKey)
    node.foreach(n => quietly(s"closing the session to ${site.siteKey}")(n.close()))
    // A machine that could not be stopped keeps billing, so its rental stays open at its
    // reservation (which still bounds it); the next startup's reaper retries the release.
    val stopped = machine.forall(m => releaseWithRetry(site.provider, m.machineId))
    if (settle && stopped) {
      keys.foreach(_.delete())
      ledger.settle(site.siteKey).foreach { charged =>
        logger.info(f"execution site ${site.siteKey} released, charged $$$charged%.4f")
      }
      if (ExecutionSites.joinedFuture(site.siteKey).forall(!_.isCompleted)) {
        ExecutionSites.failed(site.siteKey, new IllegalStateException("execution site released"))
        ExecutionSites.forget(site.siteKey)
      }
    }
  }

  private def releaseWithRetry(provider: SiteProvider, machineId: String): Boolean =
    (0 until 5).exists { attempt =>
      if (attempt > 0) Thread.sleep(2000L << attempt)
      try { provider.release(machineId); true }
      catch {
        case NonFatal(e) =>
          logger.warn(s"releasing $machineId failed (attempt ${attempt + 1} of 5)", e)
          false
      }
    } || {
      logger.error(
        s"could not stop $machineId; its rental stays open and it ends itself at its lifetime cap"
      )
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

  /**
    * Stops the machines and closes the rentals this coordinator left behind when it died
    * mid-run. Call once at startup, before the coordinator accepts any run: it treats everything
    * of its own that is still open as orphaned. A rental is closed only once its machine is known
    * to be gone, so a machine that cannot be stopped stays counted at its reservation.
    */
  def reapOrphans(): Unit = {
    if (!SiteConfig.enabled) return
    val stillRunning = providers.values.toSeq.flatMap { provider =>
      try provider.listOwned(owner).filterNot { orphan =>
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
    ledger.openRentals(owner).filterNot(r => keepOpen.contains(r.siteKey)).foreach { rental =>
      ledger.settle(rental.siteKey)
    }
  }

  private def providerName(provider: SiteProvider): String =
    providers.collectFirst { case (name, p) if p eq provider => name }.getOrElse("")

  private def quietly(what: String)(action: => Unit): Unit =
    try action
    catch { case NonFatal(e) => logger.warn(s"$what failed", e) }
}
