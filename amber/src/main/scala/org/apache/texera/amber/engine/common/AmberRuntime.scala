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

package org.apache.texera.amber.engine.common

import org.apache.pekko.actor.{ActorSystem, Cancellable, DeadLetter, Props}
import org.apache.pekko.serialization.{Serialization, SerializationExtension}
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.texera.amber.clustering.ClusterListener
import org.apache.texera.common.config.{PekkoConfig, SiteConfig}
import org.apache.texera.amber.engine.architecture.messaginglayer.DeadLetterMonitorActor

import java.io.{BufferedReader, InputStreamReader}
import com.typesafe.scalalogging.LazyLogging

import java.net.URL
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.FiniteDuration

object AmberRuntime extends LazyLogging {

  private var _serde: Serialization = _
  private var _actorSystem: ActorSystem = _

  def serde: Serialization = {
    if (_serde == null) {
      if (_actorSystem == null) {
        _serde = SerializationExtension(ActorSystem("Amber", pekkoConfig))
      } else {
        _serde = SerializationExtension(_actorSystem)
      }
    }
    _serde
  }

  def actorSystem: ActorSystem = {
    _actorSystem
  }

  def scheduleCallThroughActorSystem(delay: FiniteDuration)(call: => Unit): Cancellable = {
    if (_actorSystem == null) {
      // No started runtime to schedule on; skip rather than NPE on a null scheduler.
      logger.warn("scheduleCallThroughActorSystem called with no started AmberRuntime; skipping")
      Cancellable.alreadyCancelled
    } else {
      _actorSystem.scheduler.scheduleOnce(delay)(call)
    }
  }

  def scheduleRecurringCallThroughActorSystem(initialDelay: FiniteDuration, delay: FiniteDuration)(
      call: => Unit
  ): Cancellable = {
    if (_actorSystem == null) {
      logger.warn(
        "scheduleRecurringCallThroughActorSystem called with no started AmberRuntime; skipping"
      )
      Cancellable.alreadyCancelled
    } else {
      _actorSystem.scheduler.scheduleWithFixedDelay(initialDelay, delay)(() => call)
    }
  }

  private def getNodeIpAddress: String = {
    val query = new URL("http://checkip.amazonaws.com")
    val in = new BufferedReader(new InputStreamReader(query.openStream()))
    in.readLine()
  }

  def startActorMaster(clusterMode: Boolean): Unit = {
    var localIpAddress = "localhost"
    if (SiteConfig.masterHostname.nonEmpty) {
      localIpAddress = SiteConfig.masterHostname
    } else if (clusterMode) {
      localIpAddress = getNodeIpAddress
    }

    val masterConfig = ConfigFactory
      .parseString(s"""
        pekko.remote.artery.canonical.port = 2552
        pekko.remote.artery.canonical.hostname = $localIpAddress
        pekko.cluster.seed-nodes = [ "pekko://Amber@$localIpAddress:2552" ]
        pekko.cluster.roles = [ "coordinator" ]
        """)
      .withFallback(pekkoConfig)
      .resolve()
    createAmberSystem(masterConfig)
  }

  def pekkoConfig: Config = PekkoConfig.pekkoConfig

  def startActorWorker(mainNodeAddress: Option[String]): Unit =
    startActorWorker(mainNodeAddress, advertised = None, roles = Seq.empty)

  /**
    * @param advertised the host and port this node tells the cluster to dial it at, when the
    *                   default (its public IP, any port) is not how the coordinator reaches it,
    *                   e.g. through an SSH forward to a fixed port.
    * @param roles      cluster roles; an execution site's node carries its site's role, which
    *                   keeps it out of every other operator's round-robin placement.
    */
  def startActorWorker(
      mainNodeAddress: Option[String],
      advertised: Option[(String, Int)],
      roles: Seq[String]
  ): Unit = {
    val addr = mainNodeAddress.getOrElse("localhost")
    val (localIpAddress, port) = advertised.getOrElse {
      (if (mainNodeAddress.isDefined) getNodeIpAddress else "localhost", 0)
    }
    val roleList = roles.map(r => "\"" + r + "\"").mkString(", ")
    val workerConfig = ConfigFactory
      .parseString(s"""
        pekko.remote.artery.canonical.hostname = $localIpAddress
        pekko.remote.artery.canonical.port = $port
        pekko.cluster.seed-nodes = [ "pekko://Amber@$addr:2552" ]
        pekko.cluster.roles = [ $roleList ]
        """)
      .withFallback(pekkoConfig)
      .resolve()
    createAmberSystem(workerConfig)
  }

  private def createAmberSystem(actorSystemConf: Config): Unit = {
    _actorSystem = ActorSystem("Amber", actorSystemConf)
    _actorSystem.actorOf(Props[ClusterListener](), "cluster-info")
    val deadLetterMonitorActor =
      _actorSystem.actorOf(Props[DeadLetterMonitorActor](), name = "dead-letter-monitor-actor")
    _actorSystem.eventStream.subscribe(deadLetterMonitorActor, classOf[DeadLetter])
    _serde = SerializationExtension(_actorSystem)
  }
}
