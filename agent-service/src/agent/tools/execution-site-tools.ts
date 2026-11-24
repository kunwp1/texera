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

export const TOOL_NAME_LIST_EXECUTION_SITES = "listExecutionSites";
export const TOOL_NAME_SET_OPERATOR_EXECUTION_SITE = "setOperatorExecutionSite";

interface ExecutionSiteMenu {
  enabled: boolean;
  sites: { name: string; description: string; gpu: boolean; pricePerHourUsd: number; maxHours: number }[];
  remainingBudgetUsd: number;
}

async function fetchMenu(config: ExecutionConfig): Promise<ExecutionSiteMenu> {
  const response = await fetch(`${executionEndpointFor(config)}/api/execution-site/menu`, {
    headers: { Authorization: `Bearer ${config.userToken}` },
  });
  if (!response.ok) {
    throw new Error(`could not read the execution sites: ${response.status} ${await response.text()}`);
  }
  return (await response.json()) as ExecutionSiteMenu;
}

function formatMenu(menu: ExecutionSiteMenu, workflowState: WorkflowState): string {
  if (!menu.enabled) return "Execution sites are not enabled on this deployment.";
  const lines = menu.sites.map(
    s =>
      `- ${s.name}: ${s.description}; $${s.pricePerHourUsd.toFixed(3)}/hour, ` +
      `at most ${s.maxHours} hour(s) per run (reserved up front: $${(s.pricePerHourUsd * s.maxHours).toFixed(2)})`
  );
  const assigned = Object.entries(workflowState.getSettings().operatorSites ?? {}).map(
    ([op, site]) => `- ${op} -> ${site}`
  );
  return [
    "Execution sites (rented machines an operator can run on; the rest of the workflow stays where it is):",
    ...lines,
    `Remaining budget: $${menu.remainingBudgetUsd.toFixed(2)}`,
    assigned.length ? "Currently assigned:" : "No operator is assigned to an execution site.",
    ...assigned,
  ].join("\n");
}

/** Lists the machines operators can be sent to, their prices and the remaining budget. */
export function createListExecutionSitesTool(workflowState: WorkflowState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "List the execution sites: rented cloud machines (CPU or GPU) that individual operators can run on " +
      "instead of the default computing unit, with their hourly prices and your remaining budget. " +
      "A machine is rented when a run that uses it starts, and released when the run ends.",
    inputSchema: z.object({}),
    execute: async () => {
      try {
        return createToolResult(formatMenu(await fetchMenu(getConfig()), workflowState));
      } catch (error: any) {
        return createErrorResult(error.message || String(error));
      }
    },
  });
}

/** Sends an operator to an execution site, or back to the default computing unit. */
export function createSetOperatorExecutionSiteTool(workflowState: WorkflowState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "Run an operator on an execution site (a rented cloud machine) in later executions, or set site to null " +
      "to run it on the default computing unit again. Its results are the same wherever it runs. Operators " +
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
        try {
          const menu = await fetchMenu(getConfig());
          if (!menu.enabled) return createErrorResult("Execution sites are not enabled on this deployment.");
          if (!menu.sites.some(s => s.name === args.site)) {
            return createErrorResult(
              `Unknown execution site "${args.site}". Available: ${menu.sites.map(s => s.name).join(", ")}`
            );
          }
        } catch (error: any) {
          return createErrorResult(error.message || String(error));
        }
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
