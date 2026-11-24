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
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.common.config.{SiteConfig, SiteProfile}

import java.io.{BufferedReader, InputStreamReader}
import java.net.{InetAddress, InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.Try

/** A node started by a connector. Closing it ends the coordinator's session to the node. */
trait RunningNode {
  def close(): Unit
}

/**
  * Joins a rented machine's node to this coordinator's cluster: decides how each side reaches
  * the other, then starts the engine on the machine.
  */
trait SiteConnector {

  /** Root shell lines the machine must run at boot for this connector ("" for none). */
  def bootScript(siteKey: String): String

  def start(
      machine: SiteMachine,
      profile: SiteProfile,
      spec: SiteNodeSpec,
      keys: SiteKeys,
      provider: SiteProvider,
      deadline: Deadline,
      onExit: String => Unit
  ): RunningNode
}

object SiteConnector {
  def fromConfig(): SiteConnector =
    SiteConfig.connector match {
      case "ssh" => new SshTunnelConnector
      case "tailscale" =>
        new TailscaleConnector(SiteConfig.masterHostname, SiteConfig.tailscaleAuthKeyFile)
      case other => throw new IllegalArgumentException(s"unknown site connector '$other'")
    }
}

/** How one endpoint on the coordinator's side appears on the node, for the ssh connector. */
private[site] final case class Mirror(endpoint: Endpoint, nodeAddress: String)

/** Runs ssh against a rented machine with its throwaway keys and strict host-key checking. */
private[site] object Ssh extends LazyLogging {

  def baseCommand(machine: SiteMachine, keys: SiteKeys): Seq[String] =
    Seq(
      "ssh",
      "-i",
      keys.clientKey.toString,
      "-p",
      machine.sshPort.toString,
      "-o",
      "IdentitiesOnly=yes",
      "-o",
      "BatchMode=yes",
      "-o",
      s"UserKnownHostsFile=${keys.knownHostsFor(machine.sshHost, machine.sshPort)}",
      "-o",
      "StrictHostKeyChecking=yes",
      "-o",
      "ConnectTimeout=10",
      "-o",
      "ServerAliveInterval=15",
      "-o",
      "ServerAliveCountMax=4"
    )

  /**
    * Runs `script` with root on the machine and returns its stdout, retrying while the machine
    * is still booting (sshd not up yet) until `deadline`.
    */
  def runUntilReady(
      machine: SiteMachine,
      keys: SiteKeys,
      script: String,
      deadline: Deadline
  ): String = {
    var lastError = ""
    while (deadline.hasTimeLeft()) {
      val result = run(machine, keys, script)
      if (result._1 == 0) return result._2
      lastError = result._3
      // 255 is ssh's own failure (connection refused, host still booting); anything else is
      // the script failing on a reachable machine, which retrying will not fix.
      if (result._1 != 255)
        throw new IllegalStateException(s"command on ${machine.machineId} failed: $lastError")
      Thread.sleep(3000)
    }
    throw new IllegalStateException(
      s"machine ${machine.machineId} was not reachable over SSH in time: $lastError"
    )
  }

  private def target(machine: SiteMachine): String = s"${machine.sshUser}@${machine.sshHost}"

  // Runs the script sent on stdin as root; scripts never go on a command line.
  private def rootShell(machine: SiteMachine): String = s"${machine.sudo} bash -s".trim

  private def feed(process: Process, script: String): Unit = {
    process.getOutputStream.write(script.getBytes(StandardCharsets.UTF_8))
    process.getOutputStream.close()
  }

  /** Returns (exit code, stdout, stderr). */
  def run(machine: SiteMachine, keys: SiteKeys, script: String): (Int, String, String) = {
    val process = new ProcessBuilder(
      (baseCommand(machine, keys) :+ target(machine) :+ rootShell(machine)): _*
    ).start()
    feed(process, script)
    val out = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    val err = new String(process.getErrorStream.readAllBytes(), StandardCharsets.UTF_8)
    (process.waitFor(), out, err.trim)
  }

  /**
    * Starts a long-lived session running `script` with root, with the given extra ssh
    * options (forwards). Its output goes to this JVM's log, tagged with the site key. When the
    * session ends, `onExit` gets its exit code and last lines of output.
    */
  def startSession(
      machine: SiteMachine,
      keys: SiteKeys,
      options: Seq[String],
      script: String,
      siteKey: String,
      onExit: String => Unit
  ): RunningNode = {
    val control = Seq("-o", "ControlMaster=yes", "-o", s"ControlPath=${controlPath(keys)}")
    val command = baseCommand(machine, keys) ++ control ++ Seq("-o", "ExitOnForwardFailure=yes") ++
      options :+ target(machine) :+ rootShell(machine)
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).start()
    feed(process, script)
    val pump = new Thread(
      () => {
        val reader = new BufferedReader(
          new InputStreamReader(process.getInputStream, StandardCharsets.UTF_8)
        )
        val tail = mutable.Queue.empty[String]
        Iterator.continually(reader.readLine()).takeWhile(_ != null).foreach { line =>
          logger.info(s"[site $siteKey] $line")
          tail.enqueue(line)
          if (tail.size > 20) tail.dequeue()
        }
        val code = Try(process.waitFor()).getOrElse(-1)
        logger.info(s"[site $siteKey] session ended with exit code $code")
        onExit(s"exit code $code: ${tail.filter(_.trim.nonEmpty).mkString(" | ")}")
      },
      s"site-session-$siteKey"
    )
    pump.setDaemon(true)
    pump.start()
    () => {
      process.destroy()
      if (!process.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)) process.destroyForcibly()
    }
  }

  /** Where a session's control socket lives; other commands ride on that session through it. */
  def controlPath(keys: SiteKeys): String = keys.directory.resolve("cm").toString

  /**
    * Adds a remote forward to a running session (`ssh -O forward`), so the node can reach
    * `127.0.0.1:port` on this machine. Waits for the session's control socket first.
    */
  def addRemoteForward(
      machine: SiteMachine,
      keys: SiteKeys,
      port: Int,
      deadline: Deadline
  ): Unit = {
    val socket = Paths.get(controlPath(keys))
    while (!Files.exists(socket) && deadline.hasTimeLeft()) Thread.sleep(200)
    val exit = new ProcessBuilder(
      "ssh",
      "-S",
      socket.toString,
      "-O",
      "forward",
      "-R",
      s"127.0.0.1:$port:127.0.0.1:$port",
      target(machine)
    ).redirectErrorStream(true).start().waitFor()
    if (exit != 0)
      throw new IllegalStateException(s"could not forward port $port to ${machine.machineId}")
  }

  /** A port that is free on this machine's loopback right now. */
  def freeLocalPort(avoid: Set[Int]): Int =
    Iterator
      .continually {
        val socket = new ServerSocket()
        try {
          socket.bind(new InetSocketAddress(InetAddress.getLoopbackAddress, 0))
          socket.getLocalPort
        } finally socket.close()
      }
      .find(!avoid.contains(_))
      .get

}

/**
  * Reaches the node through one SSH session opened from the coordinator's side, so the node
  * needs nothing open but port 22 and the coordinator needs no inbound reachability at all.
  *
  *  - The node's cluster port is forwarded to the same port on the coordinator's loopback, and
  *    the node advertises 127.0.0.1 at that port, so the coordinator dials it like a local node.
  *  - Every endpoint the node dials on the coordinator's side (the coordinator itself, the
  *    storage services) is mirrored onto the node at its usual address: a loopback endpoint at
  *    the same loopback port, an IP address on a loopback alias of that IP, a host name on a
  *    loopback alias the node's /etc/hosts maps the name to. Nothing in the node's
  *    configuration is rewritten except `localhost`, which is pinned to IPv4.
  */
class SshTunnelConnector extends SiteConnector with LazyLogging {

  override def bootScript(siteKey: String): String = ""

  /** A node reached through this connector, as the other site nodes need to reach it. */
  private final case class Peer(machine: SiteMachine, keys: SiteKeys, nodePort: Int)

  // Cluster membership is full-mesh: site nodes gossip with each other, not only with the
  // coordinator. Each node advertises 127.0.0.1 at its own port, so every pair of nodes is
  // connected through the coordinator: each session forwards every other node's port.
  private val peers = TrieMap.empty[String, Peer]

  /**
    * Plain worker nodes would have to reach the node too, and nothing connects them; such
    * deployments need the tailscale connector.
    */
  private def requireNoOtherWorkers(): Unit = {
    val cluster = Cluster(AmberRuntime.actorSystem)
    val others = cluster.state.members.filter { m =>
      m.address != cluster.selfAddress && ExecutionSites.siteKeyOfRoles(m.roles).isEmpty
    }
    if (others.nonEmpty)
      throw new IllegalStateException(
        s"the ssh site connector supports a coordinator without worker nodes, but this cluster " +
          s"has ${others.size}; use the tailscale connector (site.connector) instead"
      )
  }

  private[site] def plan(endpoints: Seq[Endpoint]): (Seq[Mirror], Seq[String]) = {
    val aliasOf = mutable.LinkedHashMap.empty[String, String]
    val setup = mutable.ArrayBuffer.empty[String]
    val mirrors = endpoints.map { e =>
      if (e.isLoopback) Mirror(e, "127.0.0.1")
      else {
        val address = aliasOf.getOrElseUpdate(
          e.host, {
            if (isIpLiteral(e.host)) {
              setup += s"ip addr add ${e.host}/32 dev lo 2>/dev/null || true"
              e.host
            } else {
              val alias = s"127.0.0.${aliasOf.size + 2}"
              setup += s"grep -q ' ${e.host}$$' /etc/hosts || echo '$alias ${e.host}' >> /etc/hosts"
              alias
            }
          }
        )
        Mirror(e, address)
      }
    }
    (mirrors, setup.toSeq)
  }

  private def isIpLiteral(host: String): Boolean = host.matches("""\d{1,3}(\.\d{1,3}){3}""")

  override def start(
      machine: SiteMachine,
      profile: SiteProfile,
      spec: SiteNodeSpec,
      keys: SiteKeys,
      provider: SiteProvider,
      deadline: Deadline,
      onExit: String => Unit
  ): RunningNode = {
    requireNoOtherWorkers()
    val (mirrors, setup) = plan(spec.endpoints)
    // Aliases must exist before the session that binds forwards on them starts.
    Ssh.runUntilReady(machine, keys, ("set -e" +: setup :+ "true").mkString("\n"), deadline)

    val nodePort =
      Ssh.freeLocalPort(avoid = spec.endpoints.map(_.port).toSet ++ peers.values.map(_.nodePort))
    val forwards =
      Seq("-L", s"127.0.0.1:$nodePort:127.0.0.1:$nodePort") ++
        mirrors.flatMap(m =>
          Seq("-R", s"${m.nodeAddress}:${m.endpoint.port}:${m.endpoint.host}:${m.endpoint.port}")
        )
    val env = SiteNodeSpec.rewriteHosts(spec.env, Map("localhost" -> "127.0.0.1"))
    val command =
      provider.nodeCommand(machine, profile, env, spec.engineArgs("127.0.0.1", nodePort))
    logger.info(s"starting site ${spec.siteKey} on ${machine.machineId}, node port $nodePort")
    val session = Ssh.startSession(machine, keys, forwards, command, spec.siteKey, onExit)
    // Register and take the others in one step: of two sites starting at once, the second sees
    // the first and adds the forwards in both directions, so no pair is left unconnected.
    val others = peers.synchronized {
      val current = peers.values.toSeq
      peers.put(spec.siteKey, Peer(machine, keys, nodePort))
      current
    }
    try others.foreach { other =>
      Ssh.addRemoteForward(machine, keys, other.nodePort, deadline)
      Ssh.addRemoteForward(other.machine, other.keys, nodePort, deadline)
    } catch {
      case e: Throwable =>
        peers.remove(spec.siteKey)
        session.close()
        throw e
    }
    () => {
      peers.remove(spec.siteKey)
      session.close()
    }
  }
}

/**
  * Reaches the node over a tailnet both sides are on. SSH only starts the engine; cluster and
  * storage traffic flow directly between tailnet addresses. The coordinator must advertise its
  * tailnet address (site.master-hostname), and the node is told to reach loopback storage
  * endpoints at that address instead.
  */
class TailscaleConnector(masterHostname: String, authKeyFile: String)
    extends SiteConnector
    with LazyLogging {

  private val NodePort = 25520

  // Only installs tailscale. The auth key never goes into boot data, which code running on the
  // machine can read back from the instance metadata service; start() sends it over SSH.
  override def bootScript(siteKey: String): String =
    "command -v tailscale >/dev/null || curl -fsSL https://tailscale.com/install.sh | sh\n"

  /** Joins the tailnet, passing the key through a root-only file that is deleted right after. */
  private def joinScript(siteKey: String): String = {
    require(
      authKeyFile.nonEmpty,
      "site.tailscale.auth-key-file is required for the tailscale connector"
    )
    val authKey =
      new String(
        Files.readAllBytes(Paths.get(authKeyFile.replaceFirst("^~", sys.props("user.home")))),
        StandardCharsets.UTF_8
      ).trim
    val hostname = "texera-site-" + siteKey.toLowerCase.replaceAll("[^a-z0-9-]", "-")
    s"""until command -v tailscale >/dev/null; do sleep 2; done
       |umask 077
       |key=$$(mktemp)
       |printf '%s' ${SiteProvider.shellQuote(authKey)} > "$$key"
       |tailscale up --auth-key="file:$$key" --hostname=${SiteProvider.shellQuote(hostname)}
       |rc=$$?
       |shred -u "$$key" 2>/dev/null || unlink "$$key"
       |exit $$rc
       |""".stripMargin
  }

  override def start(
      machine: SiteMachine,
      profile: SiteProfile,
      spec: SiteNodeSpec,
      keys: SiteKeys,
      provider: SiteProvider,
      deadline: Deadline,
      onExit: String => Unit
  ): RunningNode = {
    require(
      masterHostname.nonEmpty && spec.coordinator.host == masterHostname,
      s"the tailscale connector needs the coordinator advertised at its tailnet address " +
        s"(site.master-hostname), but it is at ${spec.coordinator.host}"
    )
    Ssh.runUntilReady(machine, keys, joinScript(spec.siteKey), deadline)
    var nodeIp = ""
    while (nodeIp.isEmpty && deadline.hasTimeLeft()) {
      nodeIp = Ssh
        .runUntilReady(machine, keys, "tailscale ip -4 2>/dev/null | head -n1 || true", deadline)
        .trim
      if (nodeIp.isEmpty) Thread.sleep(3000)
    }
    if (nodeIp.isEmpty)
      throw new IllegalStateException(s"site ${spec.siteKey} did not join the tailnet in time")
    val loopbackHosts = Endpoint.LoopbackHosts.map(_ -> masterHostname).toMap
    val env = SiteNodeSpec.rewriteHosts(spec.env, loopbackHosts)
    val command = provider.nodeCommand(machine, profile, env, spec.engineArgs(nodeIp, NodePort))
    logger.info(s"starting site ${spec.siteKey} on ${machine.machineId} at $nodeIp:$NodePort")
    Ssh.startSession(machine, keys, Seq.empty, command, spec.siteKey, onExit)
  }
}
