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
import org.apache.texera.amber.engine.common.Utils
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{
  GetObjectRequest,
  HeadObjectRequest,
  NoSuchKeyException,
  PutObjectRequest
}
import software.amazon.awssdk.services.s3.presigner.S3Presigner
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.security.MessageDigest
import java.time.Duration
import scala.jdk.CollectionConverters._
import scala.sys.process._

/**
  * The engine build a node runs: this coordinator's own distribution (bin/, lib/) and its
  * Python worker sources, plus the launcher's JVM flags. Nodes never run a build of their own, so the coordinator and every
  * node it rents always agree on message formats.
  *
  * @param distDir a staged or unzipped engine distribution, containing bin/ and lib/
  */
final case class SiteNodeBundle(distDir: Path, amberHome: Path) extends LazyLogging {

  require(
    Files.isRegularFile(distDir.resolve("bin").resolve("computing-unit-worker")),
    s"$distDir is not an engine distribution (no bin/computing-unit-worker)"
  )

  /** Host path -> path inside the node, for a node that can mount this host's files. */
  def mounts: Seq[(Path, String)] =
    Seq(
      distDir.resolve("bin") -> "/texera/amber/bin",
      distDir.resolve("lib") -> "/texera/amber/lib",
      // JVM flags (--add-opens) the launcher reads; without them Kryo cannot read lambdas.
      distDir.resolve("conf") -> "/texera/amber/conf",
      amberHome.resolve("src/main/python") -> "/texera/amber/src/main/python",
      amberHome.resolve("src/main/resources") -> "/texera/amber/src/main/resources"
    ).filter { case (host, _) => Files.isDirectory(host) }

  /**
    * A digest of every file's path, size and modification time: cheap to compute over hundreds
    * of megabytes of jars, and any rebuild changes it, so a node never runs a stale build.
    */
  lazy val contentHash: String = {
    val digest = MessageDigest.getInstance("SHA-256")
    mounts.foreach {
      case (root, target) =>
        Files
          .walk(root)
          .iterator()
          .asScala
          .filter(p => Files.isRegularFile(p) && !p.toString.contains("__pycache__"))
          .toSeq
          .sortBy(_.toString)
          .foreach { file =>
            val stamp = s"$target/${root.relativize(file)}:${Files.size(file)}:" +
              Files.getLastModifiedTime(file).toMillis
            digest.update(stamp.getBytes("UTF-8"))
          }
    }
    digest.digest().take(12).map("%02x".format(_)).mkString
  }

  /**
    * Uploads the bundle as a tar.gz under `s3Uri` (once per content hash) and returns a URL a
    * node can download it from for the next `validFor`, without credentials of its own. The
    * archive unpacks to the layout the node expects under /texera/amber.
    */
  // The last URL handed out, and until when it stays valid; reused while it has a while left.
  private var published: Option[(String, java.time.Instant)] = None

  def publish(s3Uri: String, region: String, validFor: Duration): String =
    synchronized {
      // Serialized: rentals starting together share one upload and one URL.
      val now = java.time.Instant.now()
      published.filter(_._2.isAfter(now.plus(validFor.dividedBy(2)))).map(_._1).getOrElse {
        val url = upload(s3Uri, region, validFor)
        published = Some((url, now.plus(validFor)))
        url
      }
    }

  private def upload(s3Uri: String, region: String, validFor: Duration): String = {
    val uri = new URI(s3Uri)
    val bucket = uri.getHost
    val key = (uri.getPath.stripPrefix("/").stripSuffix("/") + s"/bundle-$contentHash.tar.gz")
      .stripPrefix("/")
    val awsRegion = Region.of(region)
    val s3 = S3Client.builder().region(awsRegion).build()
    try {
      val exists =
        try { s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build()); true }
        catch {
          case _: NoSuchKeyException => false;
          case e: software.amazon.awssdk.services.s3.model.S3Exception if e.statusCode() == 404 =>
            false
        }
      if (!exists) {
        val archive = writeArchive()
        try {
          logger.info(s"uploading node bundle ${Files.size(archive)} bytes to s3://$bucket/$key")
          s3.putObject(
            PutObjectRequest.builder().bucket(bucket).key(key).build(),
            RequestBody.fromFile(archive)
          )
        } finally Files.deleteIfExists(archive)
      }
    } finally s3.close()
    val presigner = S3Presigner.builder().region(awsRegion).build()
    try presigner
      .presignGetObject(
        GetObjectPresignRequest
          .builder()
          .signatureDuration(validFor)
          .getObjectRequest(GetObjectRequest.builder().bucket(bucket).key(key).build())
          .build()
      )
      .url()
      .toString
    finally presigner.close()
  }

  private def writeArchive(): Path = {
    val staging = Files.createTempDirectory("texera-site-bundle")
    val archive = Files.createTempFile("texera-site-bundle", ".tar.gz")
    try {
      mounts.foreach {
        case (host, target) =>
          val dest = staging.resolve(target.stripPrefix("/texera/amber/"))
          Files.createDirectories(dest.getParent)
          if (Seq("cp", "-R", host.toString, dest.toString).! != 0)
            throw new IllegalStateException(s"could not stage $host")
      }
      if (Seq("tar", "-czf", archive.toString, "-C", staging.toString, ".").! != 0)
        throw new IllegalStateException("could not archive the node bundle")
      archive
    } finally Seq("rm", "-rf", staging.toString).!
  }
}

object SiteNodeBundle {

  /** The configured distribution, or the newest one built under this engine's target/. */
  def locate(configuredDir: String): SiteNodeBundle = {
    val amberHome = Utils.amberHomePath
    val dist =
      if (configuredDir.nonEmpty) Paths.get(configuredDir)
      else {
        val target = amberHome.resolve("target")
        val candidates =
          (if (Files.isDirectory(target)) Files.list(target).iterator().asScala.toSeq
           else Seq.empty)
            .filter(p => p.getFileName.toString.startsWith("amber-") && Files.isDirectory(p)) ++
            Seq(target.resolve("universal").resolve("stage")).filter(Files.isDirectory(_))
        candidates
          .sortBy(p => -Files.getLastModifiedTime(p).toMillis)
          .headOption
          .getOrElse(
            throw new IllegalStateException(
              s"no engine distribution under $target; build one (sbt WorkflowExecutionService/dist) " +
                "or set site.node.bundle-dir"
            )
          )
      }
    SiteNodeBundle(dist, amberHome)
  }
}
