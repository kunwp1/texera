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

import org.apache.pekko.actor.Address
import org.apache.texera.common.config.SiteProfile
import org.scalatest.flatspec.AnyFlatSpec
import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.services.ec2.model.{
  Ec2Exception,
  Instance,
  InstanceState,
  InstanceStateName
}

import java.nio.file.Files
import java.time.{Duration => JDuration}
import scala.concurrent.duration._

class SiteUnitSpec extends AnyFlatSpec {

  // ---------------- ExecutionSites ----------------

  "ExecutionSites" should "hand placement the address of the node that joined for the site" in {
    val key = "p@1001"
    ExecutionSites.expect(key)
    val address = Address("pekko", "Amber", "127.0.0.1", 25601)
    ExecutionSites.joined(key, address)
    assert(ExecutionSites.awaitAddresses(key, 1.second).toSeq == Seq(address))
    ExecutionSites.forget(key)
  }

  it should "fail placement on a site that was never requested" in {
    val e = intercept[IllegalStateException](ExecutionSites.awaitAddresses("p@never", 1.second))
    assert(e.getMessage.contains("never requested"))
  }

  it should "fail placement with the site's own error once it failed to start" in {
    val key = "p@1002"
    ExecutionSites.expect(key)
    ExecutionSites.failed(key, new IllegalStateException("no capacity"))
    val e = intercept[IllegalStateException](ExecutionSites.awaitAddresses(key, 1.second))
    assert(e.getMessage == "no capacity")
    ExecutionSites.forget(key)
  }

  it should "fail placement when the node does not join in time" in {
    val key = "p@1003"
    ExecutionSites.expect(key)
    val e = intercept[IllegalStateException](ExecutionSites.awaitAddresses(key, 50.millis))
    assert(e.getMessage.contains("did not join"))
    ExecutionSites.forget(key)
  }

  it should "tell an intended departure from a crash" in {
    val key = "p@1004"
    ExecutionSites.expect(key)
    assert(!ExecutionSites.isReleasing(key))
    ExecutionSites.releasing(key)
    assert(ExecutionSites.isReleasing(key))
    ExecutionSites.forget(key)
    assert(!ExecutionSites.isReleasing(key))
  }

  it should "recognise a site node by its role, and only by its role" in {
    assert(
      ExecutionSites.siteKeyOfRoles(Set("dc-default", ExecutionSites.roleOf("p@7"))).contains("p@7")
    )
    assert(ExecutionSites.siteKeyOfRoles(Set("dc-default")).isEmpty)
  }

  // ---------------- Endpoint / SiteNodeSpec ----------------

  "Endpoint.fromUri" should "read host and port from every storage setting's form" in {
    assert(
      Endpoint
        .fromUri("jdbc:postgresql://localhost:5432/texera_db?currentSchema=x")
        .contains(Endpoint("localhost", 5432))
    )
    assert(Endpoint.fromUri("http://100.86.198.66:9000").contains(Endpoint("100.86.198.66", 9000)))
    assert(
      Endpoint
        .fromUri("localhost:5432/texera_iceberg_catalog")
        .contains(Endpoint("localhost", 5432))
    )
    assert(
      Endpoint.fromUri("http://lakekeeper:8181/catalog").contains(Endpoint("lakekeeper", 8181))
    )
    assert(Endpoint.fromUri("https://s3.amazonaws.com").contains(Endpoint("s3.amazonaws.com", 443)))
    assert(Endpoint.fromUri("").isEmpty)
  }

  "SiteNodeSpec.rewriteHosts" should "replace a host only where it is a host, not inside other words" in {
    val env = Map(
      "STORAGE_JDBC_URL" -> "jdbc:postgresql://localhost:5432/db",
      "STORAGE_ICEBERG_CATALOG_POSTGRES_URI_WITHOUT_SCHEME" -> "localhost:5432/cat",
      "STORAGE_S3_AUTH_USERNAME" -> "localhost-admin",
      "STORAGE_OTHER" -> "user@localhost:22"
    )
    val out = SiteNodeSpec.rewriteHosts(env, Map("localhost" -> "127.0.0.1"))
    assert(out("STORAGE_JDBC_URL") == "jdbc:postgresql://127.0.0.1:5432/db")
    assert(out("STORAGE_ICEBERG_CATALOG_POSTGRES_URI_WITHOUT_SCHEME") == "127.0.0.1:5432/cat")
    assert(out("STORAGE_S3_AUTH_USERNAME") == "localhost-admin")
    assert(out("STORAGE_OTHER") == "user@127.0.0.1:22")
  }

  "SiteNodeSpec.inheritedEnv" should "pass storage settings on and keep the node's own interpreter" in {
    val inherited = SiteNodeSpec.inheritedEnv(
      Map(
        "STORAGE_S3_ENDPOINT" -> "x",
        "UDF_PYTHON_PATH" -> "/laptop/python",
        "HOME" -> "/Users/me"
      )
    )
    assert(inherited == Map("STORAGE_S3_ENDPOINT" -> "x"))
  }

  "SiteNodeSpec.engineArgs" should "give the node its advertised address and its site's role" in {
    val spec = SiteNodeSpec("p@9", Endpoint("100.1.2.3", 2552), Seq.empty, Map.empty)
    assert(
      spec.engineArgs("127.0.0.1", 25601) == Seq(
        "--serverAddr",
        "100.1.2.3",
        "--advertisedHost",
        "127.0.0.1",
        "--advertisedPort",
        "25601",
        "--role",
        "site:p@9"
      )
    )
  }

  // ---------------- SshTunnelConnector.plan ----------------

  "SshTunnelConnector" should "mirror each endpoint at the address the node already dials" in {
    val connector = new SshTunnelConnector
    val (mirrors, setup) = connector.plan(
      Seq(
        Endpoint("100.86.198.66", 2552),
        Endpoint("localhost", 5432),
        Endpoint("100.86.198.66", 9000),
        Endpoint("lakekeeper", 8181)
      )
    )
    assert(
      mirrors.map(m => m.endpoint -> m.nodeAddress) == Seq(
        Endpoint("100.86.198.66", 2552) -> "100.86.198.66",
        Endpoint("localhost", 5432) -> "127.0.0.1",
        Endpoint("100.86.198.66", 9000) -> "100.86.198.66",
        Endpoint("lakekeeper", 8181) -> "127.0.0.3"
      )
    )
    // One alias per host, however many ports it serves.
    assert(setup.count(_.contains("ip addr add 100.86.198.66/32")) == 1)
    assert(setup.exists(_.contains("127.0.0.3 lakekeeper")))
  }

  // ---------------- providers ----------------

  private val gpuProfile =
    SiteProfile("gpu-small", "ec2", "g5.xlarge", "A10G", 1.006, 1, gpus = 1)
  private val cpuProfile = gpuProfile.copy(name = "cpu", instanceType = "c7i.4xlarge", gpus = 0)

  private def ec2 =
    new Ec2SiteProvider(
      Ec2Settings(
        "us-west-2",
        "ami-1",
        "ami-arm-1",
        "subnet-1",
        "sg-1",
        "ubuntu",
        100,
        Map.empty,
        "img:cpu",
        "img:gpu",
        "img:arm",
        () => "https://bundle"
      )
    )

  "Ec2SiteProvider" should "schedule the lifetime cap before anything that can fail" in {
    val keys = SiteKeys(Files.createTempDirectory("site-keys"))
    Files.write(keys.directory.resolve("client.pub"), "ssh-ed25519 AAAA client".getBytes)
    Files.write(keys.directory.resolve("host"), "PRIVATE".getBytes)
    val script =
      ec2.userData(
        ProvisionRequest("gpu-small@1", "coord-a", gpuProfile, keys, 3600.seconds, "tailscale up")
      )
    val cap = script.indexOf("( sleep 3420 && shutdown -h now ) &")
    assert(cap > 0)
    Seq("install -d", "systemctl restart", "tailscale up", "curl", "docker pull").foreach { step =>
      assert(script.indexOf(step) > cap, s"'$step' must come after the lifetime cap")
    }
    assert(script.contains("docker pull 'img:gpu'"))
    keys.delete()
  }

  it should "give the node a GPU only on GPU profiles" in {
    val args = Seq("--role", "site:x")
    assert(
      ec2
        .nodeCommand(SiteMachine("i-1", "h", 22, "ubuntu", "sudo"), gpuProfile, Map.empty, args)
        .contains("--gpus all")
    )
    assert(
      !ec2
        .nodeCommand(SiteMachine("i-1", "h", 22, "ubuntu", "sudo"), cpuProfile, Map.empty, args)
        .contains("--gpus")
    )
  }

  it should "run each profile's own node image" in {
    val machine = SiteMachine("i-1", "h", 22, "ubuntu", "sudo")
    def image(p: SiteProfile) = ec2.nodeCommand(machine, p, Map.empty, Seq.empty)
    assert(image(gpuProfile).contains("'img:gpu'"))
    assert(image(cpuProfile).contains("'img:cpu'"))
    assert(image(cpuProfile.copy(architecture = "arm64")).contains("'img:arm'"))
  }

  it should "pass the node's settings by name, never by value on the command line" in {
    val command = ec2.nodeCommand(
      SiteMachine("i-1", "h", 22, "ubuntu", "sudo"),
      cpuProfile,
      Map("STORAGE_JDBC_PASSWORD" -> "s3cret"),
      Seq.empty
    )
    assert(command.contains("export STORAGE_JDBC_PASSWORD='s3cret'"))
    assert(command.contains("-e STORAGE_JDBC_PASSWORD"))
    assert(!command.contains("-e STORAGE_JDBC_PASSWORD=s3cret"))
  }

  "SiteNodeBundle.imageArchiveKey" should "name an image's archive under the prefix" in {
    assert(
      SiteNodeBundle.imageArchiveKey("s3://bucket/images/", "texera/site-node:gpu") ==
        ("bucket", "images/texera_site-node_gpu.tar.gz")
    )
    assert(
      SiteNodeBundle.imageArchiveKey("s3://bucket", "img:1") == ("bucket", "img_1.tar.gz")
    )
  }

  "SiteProvider.shellQuote" should "survive single quotes" in {
    assert(SiteProvider.shellQuote("it's") == "'it'\"'\"'s'")
  }

  // ---------------- keys ----------------

  "SiteKeys" should "trust exactly the generated host key" in {
    val keys = SiteKeys.generate()
    try {
      val knownHosts = new String(Files.readAllBytes(keys.knownHostsFor("127.0.0.1", 2222)))
      assert(knownHosts.startsWith("[127.0.0.1]:2222 ssh-ed25519 "))
      assert(knownHosts.contains(keys.hostPublicKey.trim.split("\\s+")(1)))
      assert(keys.clientPublicKey.startsWith("ssh-ed25519 "))
    } finally keys.delete()
    assert(!Files.exists(keys.directory))
  }

  private def ec2Error(code: String): Ec2Exception =
    Ec2Exception
      .builder()
      .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).build())
      .message(code)
      .build()
      .asInstanceOf[Ec2Exception]

  private def instance(state: InstanceStateName, ip: String = null): Instance =
    Instance
      .builder()
      .state(InstanceState.builder().name(state).build())
      .publicIpAddress(ip)
      .build()

  /** Polls `answers` in turn as the instance's descriptions, with no pause between polls. */
  private def poll(answers: (() => Option[Instance])*): String = {
    val left = answers.iterator
    Ec2SiteProvider.pollPublicIp(
      "i-1",
      () => left.next()(),
      JDuration.ofMinutes(1),
      () => ()
    )
  }

  "Ec2SiteProvider.pollPublicIp" should "wait out an unknown instance id or a throttled call" in {
    for (code <- Seq("InvalidInstanceID.NotFound", "RequestLimitExceeded")) {
      val ip = poll(
        () => throw ec2Error(code),
        () => Some(instance(InstanceStateName.PENDING)),
        () => Some(instance(InstanceStateName.RUNNING, "54.1.2.3"))
      )
      assert(ip == "54.1.2.3")
    }
  }

  it should "fail on any other EC2 error" in {
    val e = intercept[Ec2Exception](poll(() => throw ec2Error("UnauthorizedOperation")))
    assert(e.awsErrorDetails().errorCode() == "UnauthorizedOperation")
  }

  it should "fail at once when the instance terminates or stops while starting" in {
    for (state <- Seq(InstanceStateName.TERMINATED, InstanceStateName.STOPPED)) {
      val e = intercept[IllegalStateException](poll(() => Some(instance(state))))
      assert(e.getMessage.contains(s"went $state while starting"))
    }
  }

  it should "give up at the deadline, naming it" in {
    val e = intercept[IllegalStateException](
      Ec2SiteProvider.pollPublicIp("i-1", () => None, JDuration.ZERO, () => ())
    )
    assert(e.getMessage.contains("no public address after 0 s"))
  }

  "Ec2SiteProvider.isNotFound" should "tell NotFound from other errors" in {
    assert(Ec2SiteProvider.isNotFound(ec2Error("InvalidInstanceID.NotFound")))
    assert(!Ec2SiteProvider.isNotFound(ec2Error("UnauthorizedOperation")))
  }
}
