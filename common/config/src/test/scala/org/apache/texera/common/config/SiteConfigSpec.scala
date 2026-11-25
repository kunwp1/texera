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

package org.apache.texera.common.config

import org.scalatest.flatspec.AnyFlatSpec

class SiteConfigSpec extends AnyFlatSpec {

  "SiteConfig" should "ship disabled, with the ssh connector and a $100 cap" in {
    assert(!SiteConfig.enabled || sys.env.contains("SITE_ENABLED"))
    assert(SiteConfig.connector == sys.env.getOrElse("SITE_CONNECTOR", "ssh"))
    assert(SiteConfig.spendCapPerUserUsd > 0 && SiteConfig.spendCapGlobalUsd > 0)
  }

  it should "offer a menu whose names are unique and whose worst case is bounded" in {
    val names = SiteConfig.profiles.map(_.name)
    assert(names.nonEmpty && names.distinct == names)
    SiteConfig.profiles.foreach { p =>
      assert(p.maxHours > 0, s"${p.name} must end itself")
      assert(p.worstCaseUsd == p.pricePerHourUsd * p.maxHours)
      assert(
        Set("ec2", "docker").contains(p.provider),
        s"${p.name} has unknown provider ${p.provider}"
      )
    }
    assert(SiteConfig.profile("g4dn.xlarge").exists(_.gpu))
    assert(SiteConfig.profile("c7i.4xlarge").exists(p => !p.gpu && p.instanceType == "c7i.4xlarge"))
    assert(SiteConfig.profile("local-docker").exists(_.provider == "docker"))
    assert(SiteConfig.profile("no-such-site").isEmpty)
  }

  it should "offer Arm machines only when there is an Arm node image, and no Arm GPUs" in {
    val arm = SiteConfig.profiles.filter(_.architecture == "arm64")
    assert(arm.isEmpty || SiteConfig.nodeArmImage.nonEmpty)
    assert(!arm.exists(_.gpu))
  }

  "SiteConfig.parseTags" should "read comma-separated key=value pairs" in {
    assert(SiteConfig.parseTags("") == Map.empty)
    assert(SiteConfig.parseTags("a=1, b = two ,") == Map("a" -> "1", "b" -> "two"))
    assert(SiteConfig.parseTags("url=http://x?y=z") == Map("url" -> "http://x?y=z"))
    intercept[IllegalArgumentException](SiteConfig.parseTags("novalue"))
  }

  private def ec2(
      name: String,
      price: Double,
      gpus: Int = 0,
      gpuModel: String = "",
      gpuMemoryGib: Double = 0,
      vcpus: Int = 4,
      memoryGib: Double = 16,
      architecture: String = "x86_64",
      accelerator: String = ""
  ) =
    SiteProfile(
      name,
      "ec2",
      name,
      "",
      price,
      1,
      architecture,
      vcpus,
      memoryGib,
      gpus,
      gpuModel,
      gpuMemoryGib,
      accelerator
    )

  private val menu = Seq(
    ec2("cpu.small", 0.10),
    ec2("cpu.big", 0.80, vcpus = 32, memoryGib = 64),
    ec2("arm.small", 0.08, architecture = "arm64"),
    ec2("t4", 0.53, gpus = 1, gpuModel = "NVIDIA T4", gpuMemoryGib = 16),
    ec2("a10g", 1.01, gpus = 1, gpuModel = "NVIDIA A10G", gpuMemoryGib = 24),
    ec2("a10g.x4", 5.67, gpus = 4, gpuModel = "NVIDIA A10G", gpuMemoryGib = 24, vcpus = 48),
    ec2("inferentia", 0.05, accelerator = "AWS Inferentia2"),
    SiteProfile("docker", "docker", "container", "", 0, 1)
  )

  private def resolve(r: SiteRequirement, providers: Set[String] = Set("ec2")) =
    SiteConfig.resolve(r, providers, menu).map(_.name)

  "SiteConfig.resolve" should "pick the cheapest profile that satisfies every field" in {
    assert(resolve(SiteRequirement()) == Some("arm.small"))
    assert(resolve(SiteRequirement(architecture = Some("x86_64"))) == Some("cpu.small"))
    assert(resolve(SiteRequirement(vcpus = Some(16))) == Some("cpu.big"))
    assert(resolve(SiteRequirement(gpus = Some(1))) == Some("t4"))
    assert(resolve(SiteRequirement(gpus = Some(1), gpuMemoryGib = Some(20))) == Some("a10g"))
    assert(resolve(SiteRequirement(gpus = Some(2))) == Some("a10g.x4"))
    assert(
      resolve(SiteRequirement(gpuModels = Some(Seq("a10g")), vcpus = Some(40))) == Some("a10g.x4")
    )
  }

  it should "never pick a machine whose accelerator the site image cannot use" in {
    assert(!resolve(SiteRequirement()).contains("inferentia"))
  }

  it should "consider only the given providers, and report when nothing fits" in {
    assert(resolve(SiteRequirement(), Set("docker")) == Some("docker"))
    assert(resolve(SiteRequirement(gpus = Some(1), maxPricePerHourUsd = Some(0.5))).isEmpty)
    assert(resolve(SiteRequirement(gpus = Some(8))).isEmpty)
  }
}
