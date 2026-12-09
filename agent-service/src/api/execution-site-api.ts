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

import { createAuthHeaders } from "./auth-api";
import type { SiteRequirement } from "../types/workflow";

/** One machine an operator can be sent to, as the deployment offers it. */
export interface ExecutionSite {
  name: string;
  description: string;
  gpu: boolean;
  pricePerHourUsd: number;
  maxHours: number;
  architecture: string;
}

export interface ExecutionSiteMenu {
  enabled: boolean;
  sites: ExecutionSite[];
  remainingBudgetUsd: number;
}

/** A JSON call to the engine as the user; it fails on a non-2xx status, and never times out on its own. */
export async function requestJson<T>(url: string, token: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(url, { ...init, headers: createAuthHeaders(token), timeout: false });
  if (!response.ok) throw new Error(`${url}: ${response.status} ${await response.text()}`);
  return (await response.json()) as T;
}

/** The deployment's execution sites and the caller's remaining budget. */
export function fetchExecutionSiteMenu(executionEndpoint: string, token: string): Promise<ExecutionSiteMenu> {
  return requestJson(`${executionEndpoint}/api/execution-site/menu`, token);
}

/** The site a requirement would resolve to now, or why none would. */
export function resolveExecutionSite(
  executionEndpoint: string,
  token: string,
  requirement: SiteRequirement
): Promise<{ site?: string; error?: string }> {
  return requestJson(`${executionEndpoint}/api/execution-site/resolve`, token, {
    method: "POST",
    body: JSON.stringify(requirement),
  });
}
