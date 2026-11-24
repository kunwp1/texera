#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Entry point of the site-node image.
#
# With arguments, it runs them: that is how a rented VM starts the engine inside this image
# (the VM's own sshd carries the coordinator's session).
#
# Without arguments, the container itself plays the rented machine (the docker provider):
# it installs the coordinator's keys from the environment and runs sshd until the lifetime
# cap, after which the container exits and, started with --rm, is removed.
#   SITE_AUTHORIZED_KEY        public key the coordinator logs in with
#   SITE_HOST_KEY_B64          this machine's private host key, base64; the coordinator
#                              already holds the public half, so it can verify the host
#   SITE_MAX_LIFETIME_SECONDS  hard lifetime cap
set -euo pipefail

if [ "$#" -gt 0 ]; then
  exec "$@"
fi

: "${SITE_AUTHORIZED_KEY:?missing}"
: "${SITE_HOST_KEY_B64:?missing}"
: "${SITE_MAX_LIFETIME_SECONDS:?missing}"

umask 077
printf '%s\n' "$SITE_AUTHORIZED_KEY" > /root/.ssh/authorized_keys
printf '%s' "$SITE_HOST_KEY_B64" | base64 -d > /etc/ssh/site_host_key
unset SITE_HOST_KEY_B64
# An SSH session does not inherit the image's environment (JAVA_HOME, PATH, ...); sshd hands
# it this file instead (PermitUserEnvironment). The coordinator's keys and settings stay out.
env | grep -E '^(JAVA_HOME|PATH|LANG|LC_ALL|UDF_PYTHON_PATH)=' > /root/.ssh/environment

exec timeout --signal=TERM "$SITE_MAX_LIFETIME_SECONDS" /usr/sbin/sshd -D -e
