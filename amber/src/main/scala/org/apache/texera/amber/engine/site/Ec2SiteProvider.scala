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
import org.apache.texera.amber.engine.site.SiteProvider.{
  CoordinatorTag,
  OwnerTag,
  exportLines,
  shellQuote
}
import org.apache.texera.common.config.SiteProfile
import org.apache.texera.common.util.RetryUtil
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.ec2.Ec2Client
import software.amazon.awssdk.services.ec2.model._

import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.Base64
import scala.jdk.CollectionConverters._

/**
  * Settings of the EC2 provider.
  *
  * @param bundleUrl downloads the coordinator's engine build; computed per rental, see
  *                  [[SiteNodeBundle.publish]]
  */
final case class Ec2Settings(
    region: String,
    amiId: String,
    // Machine image for Arm (Graviton) profiles.
    armAmiId: String,
    subnetId: String,
    securityGroupId: String,
    sshUser: String,
    rootVolumeGib: Int,
    tags: Map[String, String],
    cpuImage: String,
    gpuImage: String,
    // Node image for Arm CPU profiles.
    armImage: String,
    bundleUrl: () => String,
    // A URL to load a node image from, when images come as archives instead of from a registry.
    imageUrl: String => Option[String] = _ => None
)

/**
  * Rents EC2 instances. The instance boots an image with Docker, installs the throwaway keys,
  * schedules its own termination at the lifetime cap, and fetches the engine build and the
  * site-node image in the background; the node itself is started later by the connector.
  *
  * Termination is enforced three ways, so the ledger's worst case holds: the instance shuts
  * itself down at the cap (and shutdown means terminate), [[release]] terminates it at the end
  * of the run, and the orchestrator reaps tagged instances it no longer knows about at startup.
  */
class Ec2SiteProvider(settings: Ec2Settings) extends SiteProvider with LazyLogging {

  private lazy val ec2: Ec2Client = Ec2Client.builder().region(Region.of(settings.region)).build()

  private val ReadyDir = "/opt/texera"
  private val BundleDir = s"$ReadyDir/amber"
  private val NodeContainer = "texera-site-node"
  private val LifetimeMarginSeconds = 180L

  override def provision(request: ProvisionRequest): SiteMachine = {
    val tags = (settings.tags ++ Map(
      OwnerTag -> request.siteKey,
      CoordinatorTag -> request.owner,
      "Name" -> s"texera-site-${request.siteKey}"
    )).map { case (k, v) => Tag.builder().key(k).value(v).build() }.asJavaCollection

    val launch = RunInstancesRequest
      .builder()
      .imageId(if (request.profile.architecture == "arm64") settings.armAmiId else settings.amiId)
      .instanceType(request.profile.instanceType)
      .minCount(1)
      .maxCount(1)
      .instanceInitiatedShutdownBehavior(ShutdownBehavior.TERMINATE)
      .userData(
        Base64.getEncoder.encodeToString(userData(request).getBytes(StandardCharsets.UTF_8))
      )
      .networkInterfaces(
        InstanceNetworkInterfaceSpecification
          .builder()
          .deviceIndex(0)
          .subnetId(settings.subnetId)
          .groups(settings.securityGroupId)
          .associatePublicIpAddress(true)
          .deleteOnTermination(true)
          .build()
      )
      .blockDeviceMappings(
        BlockDeviceMapping
          .builder()
          .deviceName("/dev/sda1")
          .ebs(
            EbsBlockDevice
              .builder()
              .volumeSize(settings.rootVolumeGib)
              .volumeType(VolumeType.GP3)
              .deleteOnTermination(true)
              .build()
          )
          .build()
      )
      .tagSpecifications(
        TagSpecification.builder().resourceType(ResourceType.INSTANCE).tags(tags).build(),
        TagSpecification.builder().resourceType(ResourceType.VOLUME).tags(tags).build()
      )
      .build()

    val instanceId = ec2.runInstances(launch).instances().get(0).instanceId()
    logger.info(s"site ${request.siteKey}: launched ${request.profile.instanceType} $instanceId")
    try SiteMachine(instanceId, awaitPublicIp(instanceId), 22, settings.sshUser, sudo = "sudo")
    catch {
      case e: Throwable =>
        // Keep the original error: a failing terminate must not hide why the start failed. The
        // instance still ends itself at the lifetime cap, and the reaper finds it by its tags.
        // Just after the launch EC2 may not know the id yet, so NotFound is retried briefly.
        try RetryUtil.withBackoff(
          s"stop $instanceId",
          maxAttempts = 6,
          initialDelayMillis = 1000,
          onRetry = attempt => logger.warn(attempt.message),
          maxDelayMillis = 8000,
          shouldRetry = {
            case e: Ec2Exception => Ec2SiteProvider.isNotFound(e)
            case _               => false
          }
        )(ec2.terminateInstances(terminateRequest(instanceId)))
        catch { case releaseError: Throwable => e.addSuppressed(releaseError) }
        throw e
    }
  }

  private def awaitPublicIp(instanceId: String): String =
    Ec2SiteProvider.pollPublicIp(
      instanceId,
      () =>
        ec2
          .describeInstances(DescribeInstancesRequest.builder().instanceIds(instanceId).build())
          .reservations()
          .asScala
          .flatMap(_.instances().asScala)
          .headOption,
      Duration.ofMinutes(5),
      () => Thread.sleep(3000)
    )

  private[site] def userData(request: ProvisionRequest): String = {
    val user = settings.sshUser
    val hostKey =
      Base64.getEncoder.encodeToString(request.keys.hostPrivateKey.getBytes(StandardCharsets.UTF_8))
    s"""#!/bin/bash
       |set -uo pipefail
       |# Lifetime cap first, before anything that can fail, so it is always scheduled.
       |# The timer starts after billing does, and shutting down takes a while: end early enough
       |# that the machine never bills past the reservation (price x max hours).
       |( sleep ${math
      .max(60L, request.maxLifetime.toSeconds - LifetimeMarginSeconds)} && shutdown -h now ) &
       |
       |install -d -m 700 -o $user -g $user /home/$user/.ssh
       |echo ${shellQuote(request.keys.clientPublicKey.trim)} >> /home/$user/.ssh/authorized_keys
       |chown $user:$user /home/$user/.ssh/authorized_keys
       |chmod 600 /home/$user/.ssh/authorized_keys
       |umask 077
       |echo ${shellQuote(hostKey)} | base64 -d > /etc/ssh/site_host_key
       |printf '%s\\n' 'HostKey /etc/ssh/site_host_key' 'GatewayPorts clientspecified' \\
       |  'PasswordAuthentication no' > /etc/ssh/sshd_config.d/00-texera-site.conf
       |systemctl restart ssh || systemctl restart sshd
       |umask 022
       |
       |${request.bootScript}
       |
       |mkdir -p $BundleDir
       |( curl -fsSL --retry 5 ${shellQuote(settings.bundleUrl())} | tar -xz -C $BundleDir \\
       |    && touch $ReadyDir/bundle.ready ) &
       |${fetchImage(imageFor(request.profile))}
       |wait
       |""".stripMargin
  }

  override def nodeCommand(
      machine: SiteMachine,
      profile: SiteProfile,
      env: Map[String, String],
      engineArgs: Seq[String]
  ): String = {
    val passEnv = env.keys.toSeq.sorted.flatMap(k => Seq("-e", k)).mkString(" ")
    val gpus = if (profile.gpu) "--gpus all" else ""
    val mounts = SiteNodeBundle.NodeDirs
      .map(d => s"-v $BundleDir/$d:${SiteNodeBundle.NodeRoot}/$d:ro")
      .mkString(" ")
    // The engine build and the image arrive in the background after boot; wait for both
    // (up to 15 minutes) rather than fail a run whose machine is merely still downloading.
    s"""${exportLines(env)}
       |for i in $$(seq 1 450); do
       |  [ -f $ReadyDir/bundle.ready ] && [ -f $ReadyDir/image.ready ] && break
       |  sleep 2
       |done
       |[ -f $ReadyDir/bundle.ready ] || { echo "engine build never arrived" >&2; exit 1; }
       |[ -f $ReadyDir/image.ready ] || { echo "site-node image never arrived" >&2; exit 1; }
       |docker container rm --force $NodeContainer >/dev/null 2>&1 || true
       |exec docker run --rm --init --name $NodeContainer --network host $gpus $passEnv $mounts \\
       |  ${shellQuote(imageFor(profile))} bin/computing-unit-worker ${engineArgs
      .map(shellQuote)
      .mkString(" ")}
       |""".stripMargin
  }

  private def fetchImage(image: String): String =
    settings.imageUrl(image) match {
      case Some(url) =>
        s"( curl -fsSL --retry 5 ${shellQuote(url)} | gunzip | docker load && touch $ReadyDir/image.ready ) &"
      case None => s"( docker pull ${shellQuote(image)} && touch $ReadyDir/image.ready ) &"
    }

  private def imageFor(profile: SiteProfile): String =
    if (profile.gpu) settings.gpuImage
    else if (profile.architecture == "arm64") settings.armImage
    else settings.cpuImage

  private def terminateRequest(machineId: String): TerminateInstancesRequest =
    TerminateInstancesRequest.builder().instanceIds(machineId).build()

  override def release(machineId: String): Unit =
    try ec2.terminateInstances(terminateRequest(machineId))
    catch { case e: Ec2Exception if Ec2SiteProvider.isNotFound(e) => () }

  override def listOwned(owner: String): Seq[OwnedMachine] =
    ec2
      .describeInstancesPaginator(
        DescribeInstancesRequest
          .builder()
          .filters(
            Filter.builder().name(s"tag:$CoordinatorTag").values(owner).build(),
            Filter.builder().name("instance-state-name").values("pending", "running").build()
          )
          .build()
      )
      .reservations()
      .asScala
      .flatMap(_.instances().asScala)
      .map { i =>
        OwnedMachine(
          i.instanceId(),
          i.tags().asScala.find(_.key() == OwnerTag).map(_.value()).getOrElse("")
        )
      }
      .toSeq
}

object Ec2SiteProvider {

  private val Dead = Set(
    InstanceStateName.SHUTTING_DOWN,
    InstanceStateName.TERMINATED,
    InstanceStateName.STOPPING,
    InstanceStateName.STOPPED
  )

  /** EC2 does not know the instance: it is gone, or, right after its launch, not visible yet. */
  private[site] def isNotFound(e: Ec2Exception): Boolean =
    Option(e.awsErrorDetails()).exists(_.errorCode() == "InvalidInstanceID.NotFound")

  /**
    * Polls `describe` until the instance runs with a public address and returns it. Right after
    * a launch EC2 may not know the instance's id yet, and a throttled call has no answer yet
    * either; neither is a failure.
    */
  private[site] def pollPublicIp(
      instanceId: String,
      describe: () => Option[Instance],
      timeout: Duration,
      pause: () => Unit
  ): String = {
    val deadline = System.nanoTime() + timeout.toNanos
    while (System.nanoTime() < deadline) {
      val instance =
        try describe()
        catch { case e: Ec2Exception if isNotFound(e) || e.isThrottlingException => None }
      instance match {
        case Some(i)
            if i.state().name() == InstanceStateName.RUNNING && i.publicIpAddress() != null =>
          return i.publicIpAddress()
        case Some(i) if Dead(i.state().name()) =>
          throw new IllegalStateException(
            s"instance $instanceId went ${i.state().name()} while starting"
          )
        case _ => pause()
      }
    }
    throw new IllegalStateException(
      s"instance $instanceId had no public address after ${timeout.toSeconds} s"
    )
  }
}
