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
import { tool } from "ai";
import type { WorkflowState } from "../workflow-state";
import { createErrorResult, createToolResult } from "./tools-utility";
import { executionEndpointFor, type ExecutionConfig } from "./workflow-execution-tools";
import type { SiteRequirement } from "../../types/workflow";
import {
  fetchExecutionSiteMenu,
  resolveExecutionSite,
  type ExecutionSite,
  type ExecutionSiteMenu,
} from "../../api/execution-site-api";

export const TOOL_NAME_LIST_EXECUTION_SITES = "listExecutionSites";
export const TOOL_NAME_SET_OPERATOR_EXECUTION_SITE = "setOperatorExecutionSite";
export const TOOL_NAME_SET_OPERATOR_REQUIREMENTS = "setOperatorRequirements";

/** Narrows the menu, which can list every machine type a cloud offers (well over a thousand). */
export interface SiteFilter {
  query?: string;
  gpuOnly?: boolean;
  maxPricePerHourUsd?: number;
  offset?: number;
  limit?: number;
}

const DEFAULT_LIMIT = 40;

/** Sites matching the filter (all words of `query`, case-insensitively, in name or description). */
export function filterSites(sites: ExecutionSite[], filter: SiteFilter): ExecutionSite[] {
  const words = (filter.query ?? "").toLowerCase().split(/\s+/).filter(Boolean);
  return sites.filter(
    s =>
      (!filter.gpuOnly || s.gpu) &&
      (filter.maxPricePerHourUsd === undefined || s.pricePerHourUsd <= filter.maxPricePerHourUsd) &&
      words.every(w => `${s.name} ${s.description}`.toLowerCase().includes(w))
  );
}

/**
 * The menu as a single line: the agent's history keeps only the first line of a past tool
 * result, so a multi-line menu would be lost after the turn that listed it.
 */
export function formatMenu(menu: ExecutionSiteMenu, workflowState: WorkflowState, filter: SiteFilter): string {
  if (!menu.enabled) return "Execution sites are not enabled on this deployment.";
  const matching = filterSites(menu.sites, filter);
  const offset = Math.max(0, filter.offset ?? 0);
  const page = matching.slice(offset, offset + Math.max(1, filter.limit ?? DEFAULT_LIMIT));
  const sites = page.map(
    s =>
      `${s.name} (${s.description}; $${s.pricePerHourUsd.toFixed(3)}/hour, at most ${s.maxHours} hour(s) per run, ` +
      `reserved up front: $${(s.pricePerHourUsd * s.maxHours).toFixed(2)})`
  );
  const assigned = Object.entries(workflowState.getSettings().operatorSites ?? {}).map(
    ([op, site]) => `${op} -> ${site}`
  );
  const shown =
    page.length === 0
      ? `No execution site matches (of ${menu.sites.length} in all).`
      : `Showing ${offset + 1}-${offset + page.length} of ${matching.length} matching ` +
        `(of ${menu.sites.length} in all; use offset to see more, or query/gpuOnly/maxPricePerHourUsd to narrow): ` +
        `${sites.join("; ")}.`;
  return [
    `Execution sites (rented machines an operator can run on; the rest of the workflow stays where it is). ${shown}`,
    `Remaining budget: $${menu.remainingBudgetUsd.toFixed(2)}.`,
    assigned.length ? `Currently assigned: ${assigned.join(", ")}.` : "No operator is assigned to an execution site.",
  ].join(" ");
}

/** Lists the machines operators can be sent to, their prices and the remaining budget. */
export function createListExecutionSitesTool(workflowState: WorkflowState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "List the execution sites: rented cloud machines (CPU or GPU) that individual operators can run on " +
      "instead of the default computing unit, with their hourly prices and your remaining budget. " +
      "A machine is rented when a run that uses it starts, and released when the run ends. " +
      "The menu can be long, so results are paged and can be filtered.",
    inputSchema: z.object({
      query: z
        .string()
        .optional()
        .describe('Words that must all appear in the site name or description, e.g. "A100", "g5", "Arm".'),
      gpuOnly: z.boolean().optional().describe("Only machines with an NVIDIA GPU the site can use."),
      maxPricePerHourUsd: z.number().optional().describe("Only machines at or below this hourly price."),
      offset: z.number().int().min(0).optional().describe("Skip this many matching sites (for paging)."),
      limit: z.number().int().min(1).max(200).optional().describe(`How many to show (default ${DEFAULT_LIMIT}).`),
    }),
    execute: async (filter: SiteFilter) => {
      try {
        return createToolResult(
          formatMenu(
            await fetchExecutionSiteMenu(executionEndpointFor(getConfig()), getConfig().userToken),
            workflowState,
            filter
          )
        );
      } catch (error: any) {
        return createErrorResult(error.message || String(error));
      }
    },
  });
}

/** Why `site` cannot be used (as an error result), or undefined if it is on the menu. */
export async function checkSiteName(config: ExecutionConfig, site: string): Promise<string | undefined> {
  try {
    const menu = await fetchExecutionSiteMenu(executionEndpointFor(config), config.userToken);
    if (!menu.enabled) return createErrorResult("Execution sites are not enabled on this deployment.");
    if (!menu.sites.some(s => s.name === site)) {
      return createErrorResult(
        `Unknown execution site "${site}". Available: ${menu.sites.map(s => s.name).join(", ")}`
      );
    }
    return undefined;
  } catch (error: any) {
    return createErrorResult(error.message || String(error));
  }
}

/** Sends an operator to an execution site, or back to the default computing unit. */
export function createSetOperatorExecutionSiteTool(workflowState: WorkflowState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "Run an operator on an execution site (a rented cloud machine) in later executions, or set site to null " +
      "to run it on the default computing unit again. Results can differ slightly between machines (a GPU runs different arithmetic). Operators " +
      "assigned to the same site share one machine. Renting starts when an execution that includes the " +
      "operator starts, so each execution pays for the machine's start-up and its running time.",
    inputSchema: z.object({
      operatorId: z.string().describe("ID of the operator to move."),
      site: z.string().nullable().describe("Name of the execution site, or null for the default computing unit."),
    }),
    execute: async (args: { operatorId: string; site: string | null }) => {
      if (!workflowState.getOperator(args.operatorId)) {
        return createErrorResult(`Operator ${args.operatorId} not found`);
      }
      if (args.site !== null) {
        const problem = await checkSiteName(getConfig(), args.site);
        if (problem) return problem;
      }
      workflowState.setOperatorSite(args.operatorId, args.site);
      return createToolResult(
        args.site === null
          ? `Operator ${args.operatorId} will run on the default computing unit.`
          : `Operator ${args.operatorId} will run on execution site ${args.site}.`
      );
    },
  });
}

/**
 * States what an operator needs from its machine instead of naming one; the engine rents the
 * cheapest execution site that satisfies it when a run starts.
 */
export function createSetOperatorRequirementsTool(workflowState: WorkflowState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "Say what an operator needs from the machine it runs on (GPUs, GPU memory or model, vCPUs, memory, " +
      "CPU architecture, a price ceiling) instead of naming an execution site. When a run starts, the engine " +
      "rents the cheapest execution site that satisfies it; the result tells you which one that is right now. " +
      "Pass requirement null to remove it. An execution site set for the same operator takes precedence.",
    inputSchema: z.object({
      operatorId: z.string().describe("ID of the operator."),
      requirement: z
        .object({
          gpus: z.number().int().min(0).optional().describe("At least this many NVIDIA GPUs."),
          gpuMemoryGib: z.number().min(0).optional().describe("At least this much memory per GPU, in GiB."),
          gpuModels: z.array(z.string()).optional().describe('Accepted GPU models, e.g. ["A10G", "L4"].'),
          vcpus: z.number().int().min(1).optional().describe("At least this many vCPUs."),
          memoryGib: z.number().min(0).optional().describe("At least this much memory, in GiB."),
          architecture: z.enum(["x86_64", "arm64"]).optional(),
          maxPricePerHourUsd: z.number().min(0).optional().describe("At most this hourly price."),
        })
        .nullable(),
    }),
    execute: async (args: { operatorId: string; requirement: SiteRequirement | null }) => {
      if (!workflowState.getOperator(args.operatorId)) {
        return createErrorResult(`Operator ${args.operatorId} not found`);
      }
      if (args.requirement === null) {
        workflowState.setOperatorRequirement(args.operatorId, null);
        return createToolResult(`Operator ${args.operatorId} has no machine requirement any more.`);
      }
      try {
        const { site, error } = await resolveExecutionSite(
          executionEndpointFor(getConfig()),
          getConfig().userToken,
          args.requirement
        );
        if (!site) return createErrorResult(error ?? "No execution site satisfies this requirement.");
        workflowState.setOperatorRequirement(args.operatorId, args.requirement);
        return createToolResult(
          `Operator ${args.operatorId} will run on the cheapest site satisfying the requirement; ` +
            `right now that is ${site}.`
        );
      } catch (error: any) {
        return createErrorResult(error.message || String(error));
      }
    },
  });
}
