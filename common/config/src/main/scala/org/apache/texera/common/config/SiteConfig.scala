/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.common.config

import com.typesafe.config.{Config, ConfigFactory}

import scala.jdk.CollectionConverters._

/** One entry of the execution-site menu. */
final case class SiteProfile(
    name: String,
    provider: String,
    instanceType: String,
    description: String,
    pricePerHourUsd: Double,
    maxHours: Double,
    // "x86_64" or "arm64": which machine image and node image build the machine boots.
    architecture: String = "x86_64",
    // Hardware, for matching requirements. Zero/empty when unknown (e.g. the docker site).
    vcpus: Int = 0,
    memoryGib: Double = 0,
    gpus: Int = 0,
    gpuModel: String = "",
    gpuMemoryGib: Double = 0,
    // A non-GPU accelerator the machine has (Inferentia, FPGA, ...), which the site image cannot use.
    accelerator: String = ""
) {
  // The ledger reserves this before renting; the machine cannot bill longer than max-hours.
  def worstCaseUsd: Double = pricePerHourUsd * maxHours

  // An NVIDIA GPU the site image can use: the node then runs with the GPU image.
  def gpu: Boolean = gpus > 0
}

/**
  * What an operator needs from the machine it runs on, instead of naming one. Every field is a
  * lower bound or a filter; absent fields do not constrain. Resolved by [[SiteConfig.resolve]]
  * to the cheapest profile that satisfies all of them.
  *
  * @param gpuModels accepted GPU models, matched as case-insensitive substrings ("A10G", "L4")
  */
final case class SiteRequirement(
    gpus: Option[Int] = None,
    gpuMemoryGib: Option[Double] = None,
    gpuModels: Option[Seq[String]] = None,
    vcpus: Option[Int] = None,
    memoryGib: Option[Double] = None,
    architecture: Option[String] = None,
    maxPricePerHourUsd: Option[Double] = None
) {
  def satisfiedBy(p: SiteProfile): Boolean =
    p.accelerator.isEmpty &&
      gpus.forall(p.gpus >= _) &&
      gpuMemoryGib.forall(p.gpuMemoryGib >= _) &&
      gpuModels.forall(models =>
        models.isEmpty || models.exists(m => p.gpuModel.toLowerCase.contains(m.toLowerCase))
      ) &&
      vcpus.forall(p.vcpus >= _) &&
      memoryGib.forall(p.memoryGib >= _) &&
      architecture.forall(_ == p.architecture) &&
      maxPricePerHourUsd.forall(p.pricePerHourUsd <= _)
}

object SiteConfig {

  private val conf: Config = ConfigFactory.parseResources("site.conf").resolve().getConfig("site")

  val enabled: Boolean = conf.getBoolean("enabled")
  val connector: String = conf.getString("connector")
  val masterHostname: String = conf.getString("master-hostname")
  val owner: String = conf.getString("owner")
  val joinTimeoutSeconds: Int = conf.getInt("join-timeout-seconds")
  val warmLeaseSeconds: Int = conf.getInt("warm-lease-seconds")
  val warmMinRemainingMinutes: Int = conf.getInt("warm-min-remaining-minutes")
  val perRegionRental: Boolean = conf.getString("provision") match {
    case "per-region" => true
    case "at-start"   => false
    case other =>
      throw new IllegalArgumentException(
        s"site.provision must be per-region or at-start, not $other"
      )
  }
  val spendCapPerUserUsd: Double = conf.getDouble("spend-cap-usd.per-user")
  val spendCapGlobalUsd: Double = conf.getDouble("spend-cap-usd.global")

  val nodeImage: String = conf.getString("node.image")
  val nodeGpuImage: String = conf.getString("node.gpu-image")
  val nodeArmImage: String = conf.getString("node.arm-image")
  val nodeBundleDir: String = conf.getString("node.bundle-dir")
  val nodeBundleS3Uri: String = conf.getString("node.bundle-s3-uri")
  val nodeImageArchiveS3Uri: String = conf.getString("node.image-archive-s3-uri")

  val tailscaleAuthKeyFile: String = conf.getString("tailscale.auth-key-file")
  val dockerCli: String = conf.getString("docker.cli")

  val ec2Region: String = conf.getString("ec2.region")
  val ec2AmiId: String = conf.getString("ec2.ami-id")
  val ec2ArmAmiId: String = conf.getString("ec2.arm-ami-id")
  val ec2SubnetId: String = conf.getString("ec2.subnet-id")
  val ec2SecurityGroupId: String = conf.getString("ec2.security-group-id")
  val ec2SshUser: String = conf.getString("ec2.ssh-user")
  val ec2RootVolumeGib: Int = conf.getInt("ec2.root-volume-gib")
  val ec2Tags: Map[String, String] = parseTags(conf.getString("ec2.tags"))

  val profiles: Seq[SiteProfile] = conf
    .getConfigList("profiles")
    .asScala
    .map(p =>
      SiteProfile(
        name = p.getString("name"),
        provider = p.getString("provider"),
        instanceType = p.getString("instance-type"),
        description = p.getString("description"),
        pricePerHourUsd = p.getDouble("price-per-hour-usd"),
        maxHours = p.getDouble("max-hours"),
        architecture = optional(p, "architecture", p.getString).getOrElse("x86_64"),
        vcpus = optional(p, "vcpus", p.getInt).getOrElse(0),
        memoryGib = optional(p, "memory-gib", p.getDouble).getOrElse(0.0),
        gpus = optional(p, "gpus", p.getInt).getOrElse(0),
        gpuModel = optional(p, "gpu-model", p.getString).getOrElse(""),
        gpuMemoryGib = optional(p, "gpu-memory-gib", p.getDouble).getOrElse(0.0),
        accelerator = optional(p, "accelerator", p.getString).getOrElse("")
      )
    )
    .toSeq
    .filter(runnable)

  /**
    * Whether a node image exists for the profile's machine: Arm needs the Arm image, and there
    * is no Arm build of the GPU image.
    */
  private def runnable(p: SiteProfile): Boolean =
    p.architecture != "arm64" || (nodeArmImage.nonEmpty && !p.gpu)

  def profile(name: String): Option[SiteProfile] = profiles.find(_.name == name)

  /**
    * The cheapest rentable profile (on a provider in `providers`) that satisfies the requirement,
    * ties broken by name so a requirement always resolves the same way.
    */
  def resolve(
      requirement: SiteRequirement,
      providers: Set[String],
      candidates: Seq[SiteProfile] = profiles
  ): Option[SiteProfile] =
    candidates
      .filter(p => providers.contains(p.provider) && requirement.satisfiedBy(p))
      .sortBy(p => (p.pricePerHourUsd, p.name))
      .headOption

  private def optional[T](c: Config, path: String, read: String => T): Option[T] =
    if (c.hasPath(path)) Some(read(path)) else None

  private[config] def parseTags(raw: String): Map[String, String] =
    raw
      .split(',')
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { pair =>
        pair.split("=", 2) match {
          case Array(k, v) if k.trim.nonEmpty => k.trim -> v.trim
          case _                              => throw new IllegalArgumentException(s"site.ec2.tags: '$pair' is not key=value")
        }
      }
      .toMap
}
