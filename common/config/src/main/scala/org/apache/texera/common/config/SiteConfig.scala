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
    gpu: Boolean,
    // "x86_64" or "arm64": which machine image and node image build the machine boots.
    architecture: String = "x86_64"
) {
  // The ledger reserves this before renting; the machine cannot bill longer than max-hours.
  def worstCaseUsd: Double = pricePerHourUsd * maxHours
}

object SiteConfig {

  private val conf: Config = ConfigFactory.parseResources("site.conf").resolve().getConfig("site")

  val enabled: Boolean = conf.getBoolean("enabled")
  val connector: String = conf.getString("connector")
  val masterHostname: String = conf.getString("master-hostname")
  val owner: String = conf.getString("owner")
  val joinTimeoutSeconds: Int = conf.getInt("join-timeout-seconds")
  val spendCapPerUserUsd: Double = conf.getDouble("spend-cap-usd.per-user")
  val spendCapGlobalUsd: Double = conf.getDouble("spend-cap-usd.global")

  val nodeImage: String = conf.getString("node.image")
  val nodeGpuImage: String = conf.getString("node.gpu-image")
  val nodeBundleDir: String = conf.getString("node.bundle-dir")
  val nodeBundleS3Uri: String = conf.getString("node.bundle-s3-uri")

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
        gpu = p.getBoolean("gpu"),
        architecture = if (p.hasPath("architecture")) p.getString("architecture") else "x86_64"
      )
    )
    .toSeq

  def profile(name: String): Option[SiteProfile] = profiles.find(_.name == name)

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
