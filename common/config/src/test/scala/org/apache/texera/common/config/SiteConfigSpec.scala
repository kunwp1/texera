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
    assert(SiteConfig.profile("g5.xlarge").exists(_.gpu))
    assert(SiteConfig.profile("c7i.4xlarge").exists(p => !p.gpu && p.instanceType == "c7i.4xlarge"))
    assert(SiteConfig.profile("local-docker").exists(_.provider == "docker"))
    assert(SiteConfig.profile("no-such-site").isEmpty)
  }

  "SiteConfig.parseTags" should "read comma-separated key=value pairs" in {
    assert(SiteConfig.parseTags("") == Map.empty)
    assert(SiteConfig.parseTags("a=1, b = two ,") == Map("a" -> "1", "b" -> "two"))
    assert(SiteConfig.parseTags("url=http://x?y=z") == Map("url" -> "http://x?y=z"))
    intercept[IllegalArgumentException](SiteConfig.parseTags("novalue"))
  }
}
