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

// Status: parked research tool. Rents EC2 machines directly (no engine-owned check); on only when SCALE_OUT_CLOUD is
// set. Checked Offload (../checked-offload) is the current path onto rented machines.

import { z } from "zod";
import { generateText, tool, type LanguageModel } from "ai";
import type { LogicalPlan } from "../../api/execution-api";
import type { WorkflowState } from "../workflow-state";
import type { env } from "../../config/env";
import {
  buildLogicalPlan,
  executeWorkflowHttp,
  getWorkflowMutex,
  type ExecutionConfig,
} from "./workflow-execution-tools";
import { createErrorResult, failureText, resultRecords } from "./tools-utility";
import {
  CHECKER_COLUMNS,
  CHECKER_TEMPLATE,
  FANOUT_TEMPLATE,
  PLAN_TEMPLATE,
  PROBE_COLUMNS,
  PROBE_TEMPLATE,
} from "./scale-out-templates";

export const TOOL_NAME_SCALE_OUT_OPERATOR = "scaleOutOperator";
const SAMPLE_OPERATOR = "scale-out-sample";
// The first line of every operator this tool writes; its original code is on the line starting with ORIGINAL_LINE.
const WRAPPER_MARKER = "# texera-scale-out-wrapper";
const ORIGINAL_LINE = "ORIGINAL = ";
const VERIFY_ROWS = 3000;
const VERIFY_PARTITIONS = 4;
const VERIFY_SALTS = [1, 2, 3];
// Then salts 4-6 on a second sample (a seeded subset one row smaller): a plan that re-implements part of the operator
// meets values the first sample happened to avoid.
const SECOND_SAMPLE_SALTS = ["sub4", "sub5", "sub6"];
const CHECK_SALTS = [...VERIFY_SALTS, ...SECOND_SAMPLE_SALTS];
// Per salt, the operator runs on each partition; per sample, the original runs once more.
const CHECK_SAMPLES = 2;
const CHECK_CALLS = CHECK_SAMPLES + CHECK_SALTS.length * VERIFY_PARTITIONS;
const CHECK_PASSES = CHECK_SAMPLES + CHECK_SALTS.length;
const PROMPT_ROWS = 20;
const MAX_ATTEMPTS = 3;
const RUN_TIMEOUT_MS = 20 * 60 * 1000;
// The check runs the original once on its sample and, per salt, the operator once on each of VERIFY_PARTITIONS parts.
// The sample is sized from a timed probe of PROBE_ROWS rows so the check takes about CHECK_BUDGET_S seconds of operator
// time, between PROBE_ROWS and VERIFY_ROWS rows.
const PROBE_ROWS = 2 * VERIFY_PARTITIONS;
const CHECK_BUDGET_S = 120;

// A table operator that passes its input through unchanged.
export const PASS_THROUGH_CODE =
  "from pytexera import *\n\nclass ProcessTableOperator(UDFTableOperator):\n    @overrides\n" +
  "    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:\n        yield table\n";

/** Where the fan-out operator rents instances: the SCALE_OUT_CLOUD setting. */
export type ScaleOutCloud = NonNullable<(typeof env)["SCALE_OUT_CLOUD"]>;

/** Fills __NAME__ placeholders in one pass, so an inserted value is never substituted again. */
function fill(template: string, values: Record<string, string>): string {
  return template.replace(/__([A-Z_]+?)__/g, (whole, name: string) => values[name] ?? whole);
}

// A JSON string literal is also a valid Python string literal.
const py = (s: string) => JSON.stringify(s);

/** The probe's timings: the original took `secondsOne` on one row and `seconds` on `rows` rows. */
interface ProbeTimes {
  secondsOne: number;
  seconds: number;
  rows: number;
}

/**
 * The check's sample from the probe: a line through its two timings gives a per-call and a per-row cost; `rows` is as
 * many rows as fit CHECK_BUDGET_S (between PROBE_ROWS and VERIFY_ROWS), `seconds` the check's expected time on them.
 */
export function planCheck(p: ProbeTimes): { rows: number; seconds: number } {
  const perRow = p.rows > 1 ? Math.max(0, (p.seconds - p.secondsOne) / (p.rows - 1)) : Math.max(0, p.seconds);
  const fixed = Math.max(0, p.secondsOne - perRow);
  const fit = perRow > 0 ? Math.floor((CHECK_BUDGET_S - CHECK_CALLS * fixed) / (CHECK_PASSES * perRow)) : VERIFY_ROWS;
  const rows = Math.max(PROBE_ROWS, Math.min(VERIFY_ROWS, fit));
  return { rows, seconds: CHECK_CALLS * fixed + CHECK_PASSES * rows * perRow };
}

/**
 * The checker's verdict from its result rows. The engine cuts result strings to 100 characters, so the checker sends
 * its detail in numbered pieces (the `part` column); they are joined here.
 */
export function checkVerdict(rows: Record<string, any>[]): Record<string, any> | undefined {
  if (!rows.length) return undefined;
  const sorted = [...rows].sort((a, b) => Number(a.part ?? 0) - Number(b.part ?? 0));
  return { ...sorted[0], detail: sorted.map(r => String(r.detail ?? "")).join("") };
}

export function probeCode(original: string): string {
  return fill(PROBE_TEMPLATE, { ORIGINAL: py(original) });
}

export function checkerCode(original: string, plan: string): string {
  return fill(CHECKER_TEMPLATE, {
    ORIGINAL: py(original),
    PLAN: py(plan),
    K: String(VERIFY_PARTITIONS),
    SALTS: JSON.stringify(CHECK_SALTS),
  });
}

export function fanoutCode(
  original: string,
  plan: string,
  instances: number,
  instanceType: string,
  cloud: ScaleOutCloud
): string {
  return fill(FANOUT_TEMPLATE, {
    ORIGINAL: py(original),
    PLAN: py(plan),
    N: String(instances),
    ITYPE: py(instanceType),
    CLOUD: JSON.stringify(cloud),
  });
}

/** The operator's own code: for an operator this tool already scaled out, the original it wraps. */
export function originalCode(code: string): string {
  if (!code.startsWith(WRAPPER_MARKER)) return code;
  const line = code.split("\n").find(l => l.startsWith(ORIGINAL_LINE));
  return line ? JSON.parse(line.slice(ORIGINAL_LINE.length)) : code;
}

/**
 * The plan up to operatorId, with the operator's input replaced by a seeded random sample of `rows` rows (any subset is
 * a fair input for comparing the original with a plan) and its code replaced, in one worker.
 */
export function sampledPlan(
  base: LogicalPlan,
  operatorId: string,
  code: string,
  outputColumns: object[],
  rows: number
): LogicalPlan {
  const operators = base.operators.map(o =>
    o.operatorID === operatorId
      ? { ...o, code, workers: 1, retainInputColumns: outputColumns.length === 0, outputColumns }
      : o
  );
  const into = base.links.filter(l => l.toOpId === operatorId);
  const links = [
    ...base.links.filter(l => l.toOpId !== operatorId),
    ...into.map(l => ({ ...l, toOpId: SAMPLE_OPERATOR, toPortId: { id: 0, internal: false } })),
    { ...into[0], fromOpId: SAMPLE_OPERATOR, fromPortId: { id: 0, internal: false } },
  ];
  const sampler = {
    operatorID: SAMPLE_OPERATOR,
    operatorType: "ReservoirSampling",
    "number of item sampled in reservoir sampling": rows,
  };
  return { operators: [...operators, sampler], links, opsToViewResult: [operatorId] };
}

/** The operator's properties after scaling out: the fan-out code, in one worker (each worker would fan out again). */
export function scaledOutProperties(properties: Record<string, any>, fanout: string): Record<string, any> {
  return { ...properties, code: fanout, workers: 1 };
}

export function extractPython(reply: string): string {
  const blocks = [...reply.matchAll(/```[^\n]*\n([\s\S]*?)```/g)];
  return blocks.length ? blocks[blocks.length - 1][1] : reply;
}

const PROMPT = `A slow operator in a Texera dataflow is too slow for one machine. Its input table will be split into
partitions, each partition runs on a different cloud VM, and the results are merged. The merged output must equal the
operator's output on the whole input (same rows and columns, in any row order).

The operator (pandas; process_table receives the whole input table):
\`\`\`python
__CODE__
\`\`\`

Sample input rows (JSON):
__SAMPLE__

Write the parallel plan by filling in this template. Keep every function; the default bodies split arbitrarily and
concatenate. Think about which rows must stay together (and whether the grouping key must be normalized first),
whether a global pre-pass is needed, and how outputs must be merged. prepare(), partial() and run() run on the
instances; key(), combine() and merge() run on one machine, so expensive work belongs in the first three. Return only the complete Python module in one \`\`\`python block.
\`\`\`python
__TEMPLATE__
\`\`\``;

const SUMMARY_CHARS = 240;

/** A plan function's body on one line, past comments and docstrings, cut to SUMMARY_CHARS characters. */
function bodySummary(plan: string, name: string): string {
  const lines = plan.split("\n");
  const start = lines.findIndex(l => l.startsWith(`def ${name}(`));
  if (start < 0) return "?";
  const end = lines.findIndex((l, i) => i > start && /^\S/.test(l));
  const body = lines
    .slice(start + 1, end < 0 ? undefined : end)
    .map(l => l.trim())
    .filter(l => l && !/^(#|"""|''')/.test(l))
    .join("; ");
  return body.length > SUMMARY_CHARS ? `${body.slice(0, SUMMARY_CHARS)}...` : body || "?";
}

export function formatScaleOut(r: {
  operatorId: string;
  instances: number;
  instanceType: string;
  attempts: number;
  plan: string;
  sampleRows: number;
}): string {
  return [
    `SCALED OUT: ${r.operatorId} now runs on ${r.instances} × ${r.instanceType}; its parallel plan matched the ` +
      `original on ${r.sampleRows} sampled rows under ${VERIFY_SALTS.length} partitionings and on a second sample (attempt ${r.attempts}).`,
    `Split key: ${bodySummary(r.plan, "key")}\nMerge: ${bodySummary(r.plan, "merge")}`,
    "The operator's code now holds the original and the plan; run the workflow as usual to execute it in the cloud.",
  ].join("\n");
}

interface ScaleOutContext {
  workflowState: WorkflowState;
  getConfig: () => ExecutionConfig;
  model: LanguageModel;
  cloud: ScaleOutCloud;
}

export function createScaleOutOperatorTool(ctx: ScaleOutContext) {
  return tool({
    description:
      "Make a slow Python table operator (UDFTableOperator) run on many cloud instances at once. You write nothing: " +
      "a parallel plan (split key, optional global pre-pass, merge) is derived from the operator's code, checked " +
      "against the original on a sample under several partitionings, and the operator is rewritten to fan out over " +
      "the instances and merge. Use it when one operator dominates a long run. Calling it again on a scaled-out " +
      "operator re-plans from its original code.",
    inputSchema: z.object({
      operatorId: z.string().describe("The slow Python table operator"),
      instances: z.number().int().min(2).max(32).default(16),
      instanceType: z
        .string()
        .default("c7i.large")
        .describe("EC2 instance type for every partition (from the allowed list)"),
      sampleRows: z
        .number()
        .int()
        .min(2 * VERIFY_PARTITIONS)
        .max(VERIFY_ROWS)
        .optional()
        .describe(
          "Input rows the plan is checked on. Leave it out: the tool times the operator on a few rows and picks a " +
            "sample the check can run in about two minutes."
        ),
    }),
    execute: async ({ operatorId, instances, instanceType, sampleRows }, { abortSignal }) => {
      const allowed = ctx.cloud.instance_types ?? ["c7i.large"];
      if (!allowed.includes(instanceType))
        return createErrorResult(
          `Instance type ${instanceType} is not allowed here; use one of: ${allowed.join(", ")}`
        );
      const op = ctx.workflowState.getOperator(operatorId);
      if (!op) return createErrorResult(`No operator ${operatorId}`);
      const original = originalCode(String(op.operatorProperties.code ?? ""));
      if (op.operatorType !== "PythonUDFV2" || !original.includes("UDFTableOperator"))
        return createErrorResult(`${operatorId} is not a Python table operator (UDFTableOperator)`);
      if (op.inputPorts.length !== 1) return createErrorResult(`${operatorId} must have exactly one input port`);
      const config = ctx.getConfig();
      const settings = { ...ctx.workflowState.getSettings(), operatorSites: {}, operatorRequirements: {} };
      const base = buildLogicalPlan(ctx.workflowState, [operatorId]);
      const run = async (plan: LogicalPlan, executionName: string) => {
        const release = await getWorkflowMutex(config.workflowId).acquire();
        try {
          return await executeWorkflowHttp(
            // The checker sends its detail in many short rows; keep them all.
            {
              ...config,
              executionTimeoutMs: RUN_TIMEOUT_MS,
              maxOperatorResultCellCharLimit: 4000,
              maxOperatorResultCharLimit: 20000,
            },
            plan,
            settings,
            { abortSignal, executionName }
          );
        } finally {
          release();
        }
      };
      if (!base.links.some(l => l.toOpId === operatorId)) return createErrorResult(`${operatorId} has no input`);
      if (sampleRows === undefined) {
        // A failed probe leaves the default; the check then reports the original's error itself.
        const record = resultRecords(
          await run(
            sampledPlan(base, operatorId, probeCode(original), PROBE_COLUMNS, PROBE_ROWS),
            "agent-scale-out-probe"
          ),
          operatorId
        )[0];
        const probe = record && {
          secondsOne: Number(record.seconds_one),
          seconds: Number(record.seconds),
          rows: Number(record.rows),
        };
        const check = probe ? planCheck(probe) : { rows: VERIFY_ROWS, seconds: 0 };
        sampleRows = check.rows;
        if (probe && check.seconds * 1000 > RUN_TIMEOUT_MS)
          return createErrorResult(
            `NOT SCALED OUT: checking ${operatorId} on its smallest sample (${sampleRows} rows) would take about ` +
              `${Math.round(check.seconds / 60)} min, over the ${RUN_TIMEOUT_MS / 60000} min limit; ` +
              `the original took ${probe.seconds.toFixed(1)} s on ${probe.rows} rows. Pass a smaller input to check it.`
          );
      }
      // A few input rows, passed through the operator's place, to show the model.
      const sampled = await run(
        sampledPlan(base, operatorId, PASS_THROUGH_CODE, [], PROMPT_ROWS),
        "agent-scale-out-sample"
      );
      const sample = resultRecords(sampled, operatorId).slice(0, PROMPT_ROWS);
      if (!sample.length)
        return createErrorResult(`Sampling ${operatorId}'s input failed: ${failureText(sampled, 1500)}`);
      const messages: { role: "user" | "assistant"; content: string }[] = [
        {
          role: "user",
          content: fill(PROMPT, {
            CODE: original,
            SAMPLE: JSON.stringify(sample).slice(0, 6000),
            TEMPLATE: PLAN_TEMPLATE,
          }),
        },
      ];
      let detail = "";
      for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
        const { text } = await generateText({ model: ctx.model, messages, abortSignal });
        const plan = extractPython(text);
        const result = await run(
          sampledPlan(base, operatorId, checkerCode(original, plan), CHECKER_COLUMNS, sampleRows),
          "agent-scale-out-verify"
        );
        const verdict = checkVerdict(resultRecords(result, operatorId));
        if (verdict?.status === "match") {
          ctx.workflowState.updateOperatorProperties(
            operatorId,
            scaledOutProperties(op.operatorProperties, fanoutCode(original, plan, instances, instanceType, ctx.cloud))
          );
          const name = (op.customDisplayName ?? operatorId).replace(/ ×\d+ \(cloud\)$/, "");
          ctx.workflowState.updateOperatorDisplayName(operatorId, `${name} ×${instances} (cloud)`);
          return formatScaleOut({ operatorId, instances, instanceType, attempts: attempt, plan, sampleRows });
        }
        detail = verdict ? String(verdict.detail) : `the check did not run: ${failureText(result, 1500)}`;
        if (verdict?.status === "original_error")
          return createErrorResult(
            `NOT SCALED OUT: ${operatorId} fails on a sample of its input: ${detail.slice(0, 600)}`
          );
        messages.push(
          { role: "assistant", content: text },
          {
            role: "user",
            content: `Checking your plan against the original on ${sampleRows} rows under ${VERIFY_SALTS.length} partitionings, then on a second sample of another size, rejected it:\n${detail}\nFix the plan. Return only the complete module.`,
          }
        );
      }
      return createErrorResult(
        `NOT SCALED OUT: no parallel plan for ${operatorId} passed the check (same output, work spread over the instances) in ${MAX_ATTEMPTS} attempts; the ` +
          `operator is unchanged. Last mismatch: ${detail.slice(0, 600)}`
      );
    },
  });
}
