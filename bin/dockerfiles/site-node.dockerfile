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

# The runtime of an execution-site node: a rented machine that runs chosen operators of a
# workflow for a coordinator elsewhere (see amber/.../engine/site).
#
# The image holds only what changes rarely -- a JRE, Python and the packages operators
# import, and sshd. The engine itself is not baked in: the coordinator mounts or ships its
# own build (lib/, bin/, src/main/python/) to /texera/amber when it starts the node, so a
# node never runs a different build from the coordinator that rented it.
#
#   CPU: docker build -f bin/dockerfiles/site-node.dockerfile -t texera/site-node:latest .
#   GPU: docker build -f bin/dockerfiles/site-node.dockerfile --build-arg TORCH_VARIANT=cu128 \
#          -t texera/site-node:gpu .
FROM docker.io/library/eclipse-temurin:17-jre-jammy

ARG TORCH_VARIANT=cpu
ARG TORCH_VERSION=2.13.0

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      python3 python3-pip python3-dev libpq-dev openssh-server iproute2 coreutils \
 && rm -rf /var/lib/apt/lists/*

COPY amber/requirements.txt /tmp/requirements.txt
COPY amber/operator-requirements.txt /tmp/operator-requirements.txt
# operator-requirements pins the CPU build of torch on Linux; a GPU image swaps in the
# CUDA build first so pip leaves it alone.
RUN python3 -m pip install --no-cache-dir --upgrade pip setuptools wheel \
 && if [ "$TORCH_VARIANT" != "cpu" ]; then \
      python3 -m pip install --no-cache-dir "torch==${TORCH_VERSION}" \
        --index-url "https://download.pytorch.org/whl/${TORCH_VARIANT}" \
   && sed -i '/^torch==/d' /tmp/operator-requirements.txt; \
    fi \
 && python3 -m pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/operator-requirements.txt

# sshd for the coordinator's session. Key-only; GatewayPorts lets the coordinator mirror its
# endpoints onto loopback aliases here, so the node dials them at their usual addresses.
RUN mkdir -p /run/sshd /root/.ssh /texera/amber \
 && chmod 700 /root/.ssh \
 && rm -f /etc/ssh/ssh_host_* \
 && printf '%s\n' \
      'PasswordAuthentication no' \
      'KbdInteractiveAuthentication no' \
      'PermitRootLogin prohibit-password' \
      'GatewayPorts clientspecified' \
      'AllowTcpForwarding yes' \
      'ClientAliveInterval 15' \
      'ClientAliveCountMax 4' \
      'PermitUserEnvironment yes' \
      'HostKey /etc/ssh/site_host_key' \
      > /etc/ssh/sshd_config.d/site.conf

COPY bin/site-node/entrypoint.sh /usr/local/bin/site-node-entrypoint
RUN chmod 755 /usr/local/bin/site-node-entrypoint

WORKDIR /texera/amber
ENV UDF_PYTHON_PATH=/usr/bin/python3
ENTRYPOINT ["/usr/local/bin/site-node-entrypoint"]
