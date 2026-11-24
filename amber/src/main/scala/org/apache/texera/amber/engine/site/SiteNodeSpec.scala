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

import org.apache.pekko.cluster.Cluster
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.common.config.StorageConfig

import java.net.URI
import scala.util.Try

/** A host and port the node must reach on the coordinator's side. */
final case class Endpoint(host: String, port: Int) {
  def isLoopback: Boolean = Endpoint.LoopbackHosts.contains(host.toLowerCase)
}

object Endpoint {
  val LoopbackHosts: Set[String] = Set("localhost", "127.0.0.1", "::1", "[::1]")

  /** Parses `scheme://host:port/...`, also the scheme-less `host:port/db` of a catalog URI. */
  def fromUri(raw: String): Option[Endpoint] = {
    val trimmed = raw.trim.stripPrefix("jdbc:")
    if (trimmed.isEmpty) None
    else {
      val withScheme = if (trimmed.contains("://")) trimmed else "tcp://" + trimmed
      Try(new URI(withScheme)).toOption.flatMap { uri =>
        Option(uri.getHost).map { host =>
          val port =
            if (uri.getPort > 0) uri.getPort
            else if (uri.getScheme == "https") 443
            else 80
          Endpoint(host, port)
        }
      }
    }
  }
}

/**
  * What a node needs to run as part of this coordinator's cluster: where the coordinator is,
  * the storage endpoints its workers write to, and the configuration it inherits.
  *
  * The node reads the same configuration files as the coordinator (they ship in the engine's
  * jars), so passing on the coordinator's explicitly set `STORAGE_*` variables reproduces its
  * storage configuration exactly; nothing is rewritten unless a connector has to.
  */
final case class SiteNodeSpec(
    siteKey: String,
    coordinator: Endpoint,
    storageEndpoints: Seq[Endpoint],
    env: Map[String, String]
) {

  /** Every endpoint the node dials on the coordinator's side, the coordinator first. */
  def endpoints: Seq[Endpoint] = (coordinator +: storageEndpoints).distinct

  /** Arguments to the engine's worker launcher. */
  def engineArgs(advertisedHost: String, advertisedPort: Int): Seq[String] =
    Seq(
      "--serverAddr",
      coordinator.host,
      "--advertisedHost",
      advertisedHost,
      "--advertisedPort",
      advertisedPort.toString,
      "--role",
      ExecutionSites.roleOf(siteKey)
    )
}

object SiteNodeSpec {

  // Inherited by the node. UDF_PYTHON_PATH is not: the node image has its own interpreter.
  private val InheritedPrefixes = Seq("STORAGE_", "UDF_PYTHON_LOG_")

  def forSite(siteKey: String): SiteNodeSpec = {
    val self = Cluster(AmberRuntime.actorSystem).selfAddress
    val coordinator = Endpoint(
      self.host.getOrElse(throw new IllegalStateException("coordinator has no host address")),
      self.port.getOrElse(throw new IllegalStateException("coordinator has no port"))
    )
    SiteNodeSpec(siteKey, coordinator, storageEndpoints, inheritedEnv(sys.env) ++ endpointEnv)
  }

  /**
    * The endpoint settings, resolved. Passed explicitly even when they are the files'
    * defaults, so a connector can rewrite every address the node dials in one place.
    */
  def endpointEnv: Map[String, String] =
    Map(
      StorageConfig.ENV_JDBC_URL -> StorageConfig.jdbcUrl,
      StorageConfig.ENV_S3_ENDPOINT -> StorageConfig.s3Endpoint,
      StorageConfig.ENV_ICEBERG_CATALOG_REST_URI -> StorageConfig.icebergRESTCatalogUri,
      StorageConfig.ENV_ICEBERG_CATALOG_POSTGRES_URI_WITHOUT_SCHEME ->
        StorageConfig.icebergPostgresCatalogUriWithoutScheme,
      "STORAGE_LAKEFS_ENDPOINT" -> StorageConfig.lakefsEndpoint
    )

  /** Replaces the host of every endpoint in `env` values according to `hosts`. */
  def rewriteHosts(env: Map[String, String], hosts: Map[String, String]): Map[String, String] =
    env.map {
      case (k, v) =>
        k -> hosts.foldLeft(v) {
          case (value, (from, to)) =>
            value.replaceAll(
              "(?<=^|//|@)" + java.util.regex.Pattern.quote(from) + "(?=:\\d)",
              java.util.regex.Matcher.quoteReplacement(to)
            )
        }
    }

  /**
    * The storage services a worker reaches. When the Iceberg catalog is a REST catalog it
    * hands out its own S3 endpoint; that must be one of these (it is in every Texera
    * deployment, which points the catalog at the same object store).
    */
  def storageEndpoints: Seq[Endpoint] = {
    val catalog = StorageConfig.icebergCatalogType match {
      case "rest"     => Seq(StorageConfig.icebergRESTCatalogUri)
      case "postgres" => Seq(StorageConfig.icebergPostgresCatalogUriWithoutScheme)
      case _          => Seq.empty
    }
    (catalog ++ Seq(StorageConfig.s3Endpoint, StorageConfig.jdbcUrl, StorageConfig.lakefsEndpoint))
      .flatMap(Endpoint.fromUri)
      .distinct
  }

  def inheritedEnv(processEnv: Map[String, String]): Map[String, String] =
    processEnv.filter { case (k, _) => InheritedPrefixes.exists(k.startsWith) }
}
