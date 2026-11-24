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

import java.nio.charset.StandardCharsets
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path}
import java.util.Comparator
import scala.sys.process._

/**
  * Throwaway keys for one rental: the key the coordinator logs in with, and the machine's
  * host key. The coordinator generates both, so it knows the host key before the first
  * connection and verifies it strictly, with no trust-on-first-use.
  */
final case class SiteKeys(directory: Path) {
  val clientKey: Path = directory.resolve("client")
  val hostKey: Path = directory.resolve("host")

  def clientPublicKey: String = read(directory.resolve("client.pub"))
  def hostPublicKey: String = read(directory.resolve("host.pub"))
  def hostPrivateKey: String = read(hostKey)

  /** A known_hosts file that trusts exactly this machine's host key at `host`:`port`. */
  def knownHostsFor(host: String, port: Int): Path = {
    val pattern = if (port == 22) host else s"[$host]:$port"
    val fields = hostPublicKey.trim.split("\\s+")
    val file = directory.resolve(s"known_hosts_$port")
    Files.write(file, s"$pattern ${fields(0)} ${fields(1)}\n".getBytes(StandardCharsets.UTF_8))
    file
  }

  /** Removes the private keys. */
  def delete(): Unit =
    if (Files.exists(directory)) {
      Files
        .walk(directory)
        .sorted(Comparator.reverseOrder[Path]())
        .forEach(p => Files.deleteIfExists(p))
    }

  private def read(path: Path): String =
    new String(Files.readAllBytes(path), StandardCharsets.UTF_8)
}

object SiteKeys {

  def generate(): SiteKeys = {
    val dir = Files.createTempDirectory(
      "texera-site-",
      PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))
    )
    val keys = SiteKeys(dir)
    Seq(keys.clientKey, keys.hostKey).foreach { key =>
      val exit =
        Seq("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "texera-site", "-f", key.toString)
          .!(ProcessLogger(_ => ()))
      if (exit != 0) throw new IllegalStateException(s"ssh-keygen failed with exit code $exit")
    }
    keys
  }
}
