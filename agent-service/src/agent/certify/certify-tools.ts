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

// Status: parked (certify-as-you-build). The tools are registered only when CERTIFY_TOOLS is true.

import { z } from "zod";
import { tool } from "ai";
import type { WorkflowState } from "../workflow-state";
import type { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import { createErrorResult } from "../tools/tools-utility";
import { executionEndpointFor, type ExecutionConfig } from "../tools/workflow-execution-tools";
import { fetchExecutionSiteMenu } from "../../api/execution-site-api";
import { compareWithOriginal, DEFAULT_CHECK_ROWS } from "./certifier";
import { CertifyState, type CertifyStateView } from "./certify-state";
import { describeRequirement, outputsOf, type Requirement } from "./requirements";

export const TOOL_NAME_SET_BRIEF = "setBrief";
export const TOOL_NAME_SET_OUTPUT_REQUIREMENT = "setOutputRequirement";
export const TOOL_NAME_COMPARE_WITH_ORIGINAL = "compareWithOriginal";
export const TOOL_NAME_ACCEPT_AS_ORIGINAL = "acceptAsOriginal";

const STATUS_TEXT = {
  original: "unchanged from the original",
  certified: "certified",
  "sample-only": "not certifiable from a sample",
  differs: "differs from the original",
  unchecked: "unchecked change",
} as const;

/** Every output's requirement and status on one line (the agent's history keeps only a result's first line). */
export function formatOutputs(view: CertifyStateView, workflowState: WorkflowState): string {
  if (!view.outputs.length) return "No outputs yet.";
  const name = (id: string) => workflowState.getOperator(id)?.customDisplayName ?? id;
  return view.outputs
    .map(
      o =>
        `${name(o.outputId)} [${o.outputId}] needs ${describeRequirement(o.requirement)}: ${STATUS_TEXT[o.status]}` +
        (o.detail ? ` (${o.detail})` : "")
    )
    .join("; ");
}

export function createSetBriefTool(certify: CertifyState, getConfig: () => ExecutionConfig) {
  return tool({
    description:
      "Record the user's brief before building: the goal in one sentence, and, if they gave them, a deadline for a " +
      "full run of the workflow and a budget for rented machines. The brief is shown to the user, who can edit it; " +
      "machine choices and checks are judged against it. Call it once at the start of a build, and again only when " +
      "the user changes the goal, deadline or budget.",
    inputSchema: z.object({
      goal: z.string().describe("What the workflow should produce, in the user's terms."),
      deadlineMinutes: z.number().positive().optional().describe("Longest acceptable full run, in minutes."),
      budgetUsd: z.number().nonnegative().optional().describe("Most the user will spend on rented machines, in US$."),
    }),
    execute: async (args: { goal: string; deadlineMinutes?: number; budgetUsd?: number }) => {
      let remainingBudgetAtStartUsd = certify.brief?.remainingBudgetAtStartUsd;
      if (remainingBudgetAtStartUsd === undefined) {
        try {
          const config = getConfig();
          remainingBudgetAtStartUsd = (await fetchExecutionSiteMenu(executionEndpointFor(config), config.userToken))
            .remainingBudgetUsd;
        } catch {
          // Spending since the brief is then not shown; the brief itself still stands.
        }
      }
      certify.brief = { ...args, remainingBudgetAtStartUsd };
      return `Brief recorded: ${args.goal}${args.deadlineMinutes ? `; full run within ${args.deadlineMinutes} min` : ""}${
        args.budgetUsd !== undefined ? `; at most $${args.budgetUsd.toFixed(2)} on machines` : ""
      }.`;
    },
  });
}

export function createSetOutputRequirementTool(certify: CertifyState, workflowState: WorkflowState) {
  return tool({
    description:
      "Say what an output (an operator nothing else reads) needs from the operators upstream of it, when its default " +
      "is wrong for what the user will do with it. Defaults: a chart needs its numbers within 0.01 ('close'); a " +
      "table needs every value unchanged ('exact'). Use 'unused' for an output nobody will read. The requirement " +
      "decides which changes upstream (a different model, precision, batching or machine) keep the output certified.",
    inputSchema: z.object({
      operatorId: z.string().describe("The output operator."),
      kind: z.enum(["exact", "close", "unused", "default"]).describe("'default' restores the default requirement."),
      tolerance: z.number().positive().optional().describe("For 'close': the largest acceptable absolute difference."),
    }),
    execute: async (args: { operatorId: string; kind: Requirement["kind"] | "default"; tolerance?: number }) => {
      if (!outputsOf(workflowState).includes(args.operatorId)) {
        return createErrorResult(`${args.operatorId} is not an output: other operators read its results.`);
      }
      const requirement: Requirement | null =
        args.kind === "default"
          ? null
          : args.kind === "close"
            ? { kind: "close", tolerance: args.tolerance ?? 0.01 }
            : { kind: args.kind };
      certify.setRequirement(args.operatorId, requirement);
      return `Requirement set. Outputs now: ${formatOutputs(certify.view(), workflowState)}`;
    },
  });
}

export function createCompareWithOriginalTool(
  workflowState: WorkflowState,
  metadata: WorkflowSystemMetadata,
  certify: CertifyState,
  getConfig: () => ExecutionConfig
) {
  return tool({
    description:
      "Check whether the workflow's outputs still meet their requirements after changes to operators (a rewritten " +
      "model step, another model, batching, lower precision, or a rented machine). It runs the original workflow " +
      "(each operator's first working version, on the default computing unit) and the current one on the same " +
      `${DEFAULT_CHECK_ROWS} random rows of each source, and compares every output. Pass sites to try machines ` +
      "before assigning them; a site's run rents it (start-up can take minutes, and it is charged). An exact output " +
      "is certified from a sample only when the changed operators ran the same code on the same kind of device; " +
      "otherwise it is 'not certifiable from a sample', and rows: 'all' compares the full results (as slow as two " +
      "full runs). Call it after a change that could alter results, and before telling the user results are unchanged.",
    inputSchema: z.object({
      sites: z
        .record(z.string().nullable())
        .optional()
        .describe("operatorId -> site name to try (null: the default computing unit), instead of the assigned site."),
      rows: z
        .union([z.number().int().positive().max(2000), z.literal("all")])
        .optional()
        .describe(`Random rows per source (default ${DEFAULT_CHECK_ROWS}), or 'all'.`),
    }),
    execute: async (
      args: { sites?: Record<string, string | null>; rows?: number | "all" },
      options: { abortSignal?: AbortSignal }
    ) => {
      const result = await compareWithOriginal(workflowState, metadata, certify, getConfig(), {
        ...args,
        abortSignal: options.abortSignal,
      });
      if (typeof result === "string") return result.startsWith("The ") ? createErrorResult(result) : result;
      const paths = result.paths
        .map(p => `${p.operatorId}: ${p.reference} -> ${p.current}${p.codeChanged ? ", code changed" : ""}`)
        .join(", ");
      // Judge against the sites tried, which may not be assigned yet.
      const tried = args.sites && Object.keys(args.sites).length > 0;
      return (
        `Compared on ${result.sampleRows === "all" ? "the full data" : `${result.sampleRows} random rows per source`}` +
        ` (code paths ${paths})${tried ? " with the sites tried, which are not assigned until you set them" : ""}. ` +
        (tried
          ? result.comparisons
              .map(c => {
                const { requirement } = certify.requirementOf(c.outputId);
                const samePath = result.paths.every(p => !p.codeChanged && p.reference === p.current);
                const v = CertifyState.judge(c, requirement, samePath, result.sampleRows);
                return `${c.outputId} needs ${describeRequirement(requirement)}: ${v.verdict} (${v.detail})`;
              })
              .join("; ")
          : `Outputs: ${formatOutputs(certify.view(), workflowState)}`)
      );
    },
  });
}

export function createAcceptAsOriginalTool(certify: CertifyState, workflowState: WorkflowState) {
  return tool({
    description:
      "Make an operator's current version the original that later changes are compared with. Use it only when the " +
      "user asked for the change itself (for example a different model), never to get past a failed comparison.",
    inputSchema: z.object({
      operatorId: z.string(),
      reason: z.string().describe("What the user asked for that makes this the intended version."),
    }),
    execute: async (args: { operatorId: string; reason: string }) =>
      certify.resetBaseline(args.operatorId)
        ? `${args.operatorId} is now the original (${args.reason}). Outputs: ${formatOutputs(certify.view(), workflowState)}`
        : createErrorResult(`Operator ${args.operatorId} not found.`),
  });
}
