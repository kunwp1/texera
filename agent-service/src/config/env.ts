/**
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

import { z } from "zod";

const EnvSchema = z.object({
  PORT: z.coerce.number().default(3001),
  API_PREFIX: z.string().default("/api"),
  TEXERA_SERVICE_LOG_LEVEL: z
    .enum(["ERROR", "WARN", "INFO", "DEBUG"])
    .transform(v => v.toLowerCase() as "error" | "warn" | "info" | "debug")
    .default("INFO"),
  LOG_PRETTY: z.coerce.boolean().default(false),

  TEXERA_DASHBOARD_SERVICE_ENDPOINT: z.string().url().default("http://localhost:8080"),
  LLM_ENDPOINT: z.string().url().default("http://localhost:9096"),
  WORKFLOW_COMPILING_SERVICE_ENDPOINT: z.string().url().default("http://localhost:9090"),
  WORKFLOW_EXECUTION_SERVICE_ENDPOINT: z.string().url().default("http://localhost:8085"),
  EXECUTION_ENDPOINT_TEMPLATE: z.string().optional(),
  // Experimental: a PARIS-style performance predictor service; the estimate tool exists only when set.
  PERFORMANCE_PREDICTOR_ENDPOINT: z.string().url().optional(),
  // Research prototype: Checked Offload (agent/checked-offload) replaces splitOperator; off unless set to "true".
  CHECKED_OFFLOAD: z
    .enum(["true", "false"])
    .default("false")
    .transform(v => v === "true"),
  // Experimental: the certify-as-you-build tools (agent/certify); off unless set to "true".
  CERTIFY_TOOLS: z
    .enum(["true", "false"])
    .default("false")
    .transform(v => v === "true"),
  // Experimental: the scaleOutOperator tool, which rents EC2 instances; JSON {profile?, region, bucket, ami, subnet,
  // securityGroup, tags?, assets?, disk_gb?,
  // instance_types?}. Off unless set.
  SCALE_OUT_CLOUD: z.preprocess(
    v => (typeof v === "string" && v ? JSON.parse(v) : undefined),
    z
      .object({
        profile: z.string().optional(),
        region: z.string(),
        bucket: z.string(),
        ami: z.string(),
        subnet: z.string(),
        securityGroup: z.string(),
        tags: z.record(z.string(), z.string()).optional(),
        // Files pip cannot install (binaries, reference data): {local path the code names: S3 key}; a .tar key is unpacked.
        assets: z.record(z.string(), z.string()).optional(),
        disk_gb: z.number().int().positive().optional(),
        // Instance types the agent may rent; anything else is refused. Defaults to c7i.large only.
        instance_types: z.array(z.string()).optional(),
      })
      .optional()
  ),
});

export const env = EnvSchema.parse(process.env);
