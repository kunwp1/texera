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

import java.nio.charset.StandardCharsets
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.sys.process._

/**
  * Plays the rented machine with a container on this host, for tests and demos. The container
  * runs the site-node image's sshd, so the coordinator reaches it exactly as it reaches a VM;
  * only how the machine starts differs.
  *
  * @param bundle the engine build the node runs, mounted read-only into the container; looked
  *               up when a machine starts, so a deployment without one can still reap
  */
class DockerSiteProvider(cli: String, image: String, bundle: () => SiteNodeBundle)
    extends SiteProvider
    with LazyLogging {

  override def provision(request: ProvisionRequest): SiteMachine = {
    if (request.bootScript.trim.nonEmpty)
      throw new IllegalArgumentException("the docker site provider cannot run boot scripts")
    val name = containerName(request.siteKey)
    val envFile = writeEnvFile(
      Map(
        "SITE_AUTHORIZED_KEY" -> request.keys.clientPublicKey.trim,
        "SITE_HOST_KEY_B64" -> Base64.getEncoder.encodeToString(
          request.keys.hostPrivateKey.getBytes(StandardCharsets.UTF_8)
        ),
        "SITE_MAX_LIFETIME_SECONDS" -> request.maxLifetime.toSeconds.toString
      )
    )
    try {
      val mounts = bundle().mounts.flatMap {
        case (host, container) => Seq("-v", s"$host:$container:ro")
      }
      docker(
        Seq("run", "-d", "--rm", "--name", name, "--label", s"$OwnerTag=${request.siteKey}") ++
          Seq("--label", s"$CoordinatorTag=${request.owner}") ++
          // NET_ADMIN: the connector adds loopback aliases for the endpoints it mirrors.
          Seq("--cap-add", "NET_ADMIN", "-p", "127.0.0.1::22", "--env-file", envFile.toString) ++
          mounts :+ image
      )
    } finally Files.deleteIfExists(envFile)
    val sshPort = docker(Seq("port", name, "22")).linesIterator
      .map(_.trim)
      .collectFirst {
        case line if line.startsWith("127.0.0.1:") => line.stripPrefix("127.0.0.1:").toInt
      }
      .getOrElse(throw new IllegalStateException(s"container $name publishes no SSH port"))
    SiteMachine(name, "127.0.0.1", sshPort, "root", sudo = "")
  }

  override def nodeCommand(
      machine: SiteMachine,
      profile: SiteProfile,
      env: Map[String, String],
      engineArgs: Seq[String]
  ): String =
    s"""${exportLines(env)}
       |cd /texera/amber
       |exec bin/computing-unit-worker ${engineArgs.map(shellQuote).mkString(" ")}
       |""".stripMargin

  override def release(machineId: String): Unit = {
    val exit = (Seq(cli, "rm", "-f", machineId)).!(ProcessLogger(_ => ()))
    if (exit != 0) logger.debug(s"docker rm -f $machineId exited with $exit (already gone)")
  }

  override def listOwned(owner: String): Seq[OwnedMachine] =
    docker(
      Seq(
        "ps",
        "--filter",
        s"label=$CoordinatorTag=$owner",
        "--format",
        s"""{{.Names}}\t{{.Label "$OwnerTag"}}"""
      )
    ).linesIterator
      .map(_.split('\t'))
      .collect { case Array(name, key) => OwnedMachine(name, key) }
      .toSeq

  private def containerName(siteKey: String): String =
    "texera-site-" + siteKey.toLowerCase.replaceAll("[^a-z0-9_.-]", "-")

  private def docker(args: Seq[String]): String = {
    val out = new StringBuilder
    val err = new StringBuilder
    val exit = (cli +: args).!(
      ProcessLogger(l => out.append(l).append('\n'), l => err.append(l).append('\n'))
    )
    if (exit != 0)
      throw new IllegalStateException(
        s"docker ${args.headOption.getOrElse("")} failed: ${err.toString.trim}"
      )
    out.toString
  }

  private def writeEnvFile(env: Map[String, String]): Path = {
    val file = Files.createTempFile(
      "texera-site-env",
      ".list",
      PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
    )
    Files.write(
      file,
      env.map { case (k, v) => s"$k=$v" }.mkString("\n").getBytes(StandardCharsets.UTF_8)
    )
    file
  }
}
