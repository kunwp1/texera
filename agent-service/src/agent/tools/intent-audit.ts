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

// Status: parked research tool (an auditor model judges result rows against the user's intent); on only when
// settings.intentAudit is true.

import { z } from "zod";
import { generateText, tool, type LanguageModel } from "ai";
import type { WorkflowState } from "../workflow-state";
import type { LogicalPlan } from "../../api/execution-api";
import {
  buildLogicalPlan,
  executeWorkflowHttp,
  getWorkflowMutex,
  type ExecutionConfig,
} from "./workflow-execution-tools";
import { createErrorResult, tupleToRecord } from "./tools-utility";

export const TOOL_NAME_AUDIT_INTENT = "auditIntent";
export const AUDIT_SAMPLE_OPERATOR = "intent-audit-sample";
export const DEFAULT_AUDIT_ROWS = 160;
// The engine returns at most this many characters per operator, so each audited row's text is cut to
// AUDIT_TEXT_CHARS and the number of rows is capped to fit.
const RESULT_CHAR_LIMIT = 100000;
const AUDIT_TEXT_CHARS = 450;
const MAX_AUDIT_ROWS = Math.floor(RESULT_CHAR_LIMIT / (AUDIT_TEXT_CHARS + 150));
const MIN_JUDGED_ROWS = 20;
export const DEFAULT_YES_VALUES = ["true", "1", "1.0", "yes"];
const JUDGE_BATCH = 40;

export interface IntentAuditContext {
  workflowState: WorkflowState;
  getConfig: () => ExecutionConfig;
  // The model that judges rows against the user's intent, and a note to show when it is not the configured one.
  auditor: () => { model: LanguageModel; note?: string };
}

/** One audited row: the workflow's decision for it, and the auditor's. */
export interface AuditedRow {
  proxy: boolean;
  auditor: boolean;
}

export interface AuditEstimate {
  proxyShare: number;
  totalRows: number;
  audited: number;
  agreement: number;
  // The share of rows that meet the intent, from the audited rows alone.
  auditShare: number;
  auditHalfWidth: number;
  // The workflow's share corrected by the audited rows' disagreements (prediction-powered inference).
  correctedShare: number;
  correctedHalfWidth: number;
}

const Z95 = 1.96;

function mean(xs: number[]): number {
  return xs.reduce((a, b) => a + b, 0) / xs.length;
}

function variance(xs: number[]): number {
  if (xs.length < 2) return 0;
  const m = mean(xs);
  return xs.reduce((a, x) => a + (x - m) ** 2, 0) / (xs.length - 1);
}

/** The audit's estimates with 95% intervals; the proxy's variance over all rows follows from its share. */
export function estimateFromAudit(proxyShare: number, totalRows: number, rows: AuditedRow[]): AuditEstimate {
  const n = rows.length;
  const aud = rows.map(r => (r.auditor ? 1 : 0));
  const diff = rows.map(r => (r.auditor ? 1 : 0) - (r.proxy ? 1 : 0));
  const auditShare = mean(aud);
  const correctedShare = proxyShare + mean(diff);
  const proxyVariance = proxyShare * (1 - proxyShare);
  return {
    proxyShare,
    totalRows,
    audited: n,
    agreement: mean(rows.map(r => (r.auditor === r.proxy ? 1 : 0))),
    auditShare,
    auditHalfWidth: Z95 * Math.sqrt(variance(aud) / n),
    correctedShare,
    correctedHalfWidth: Z95 * Math.sqrt(proxyVariance / totalRows + variance(diff) / n),
  };
}

const SAMPLE_CODE = `from pytexera import *
import pandas as pd

DECISION = __DECISION__
TEXT_COLUMNS = __TEXT__
YES = __YES__

class ProcessTableOperator(UDFTableOperator):
    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        df = pd.DataFrame(table).reset_index(drop=True)
        if len(df) == 0:
            return
        decision = df[DECISION].map(lambda v: str(v).strip().lower() in YES)
        sample = df.sample(n=min(__ROWS__, len(df)), random_state=__SEED__)
        text = sample[TEXT_COLUMNS].astype(str).agg(" | ".join, axis=1).str.slice(0, ${AUDIT_TEXT_CHARS})
        yield pd.DataFrame({
            "text": text.values,
            "decision": decision.loc[sample.index].values,
            "total_rows": len(df),
            "proxy_share": float(decision.mean()),
        })
`;

/** The plan up to operatorId with a sampler after it that keeps rowsToAudit random rows and the decision share. */
export function auditSamplePlan(
  workflowState: WorkflowState,
  operatorId: string,
  decisionColumn: string,
  textColumns: string[],
  yesValues: string[],
  rowsToAudit: number,
  seed = 7
): LogicalPlan {
  const plan = buildLogicalPlan(workflowState, [operatorId]);
  // Function replacers, so a `$` in a column name is not read as a replacement pattern.
  const code = SAMPLE_CODE.replace("__DECISION__", () => JSON.stringify(decisionColumn))
    .replace("__TEXT__", () => JSON.stringify(textColumns))
    .replace("__YES__", () => JSON.stringify(yesValues.map(v => v.trim().toLowerCase())))
    .replace("__ROWS__", String(rowsToAudit))
    .replace("__SEED__", String(seed));
  return {
    operators: [
      ...plan.operators,
      {
        operatorID: AUDIT_SAMPLE_OPERATOR,
        operatorType: "PythonUDFV2",
        code,
        workers: 1,
        retainInputColumns: false,
        defaultEnv: true,
        outputColumns: [
          { attributeName: "text", attributeType: "string" },
          { attributeName: "decision", attributeType: "boolean" },
          { attributeName: "total_rows", attributeType: "integer" },
          { attributeName: "proxy_share", attributeType: "double" },
        ],
      },
    ],
    links: [
      ...plan.links,
      {
        fromOpId: operatorId,
        fromPortId: { id: 0, internal: false },
        toOpId: AUDIT_SAMPLE_OPERATOR,
        toPortId: { id: 0, internal: false },
      },
    ],
    opsToViewResult: [AUDIT_SAMPLE_OPERATOR],
  };
}

/** The auditor's yes/no judgment for each text against the intent; undefined where it gave none. */
export async function judgeRows(
  model: LanguageModel,
  intent: string,
  texts: string[],
  abortSignal?: AbortSignal
): Promise<(boolean | undefined)[]> {
  const batches: string[][] = [];
  for (let start = 0; start < texts.length; start += JUDGE_BATCH) batches.push(texts.slice(start, start + JUDGE_BATCH));
  // The batches are independent, so they are judged concurrently.
  const judged = await Promise.all(batches.map(batch => judgeBatch(model, intent, batch, abortSignal)));
  return judged.flat();
}

async function judgeBatch(
  model: LanguageModel,
  intent: string,
  batch: string[],
  abortSignal?: AbortSignal
): Promise<(boolean | undefined)[]> {
  const numbered = batch.map((t, i) => `[${i + 1}] ${t.replace(/\s+/g, " ")}`).join("\n");
  const { text } = await generateText({
    model,
    abortSignal,
    prompt:
      `A user asked a question about a dataset. Judge each record below only against this criterion, as a ` +
      `careful human reader would: "${intent}". Some records are cut off; judge from what is shown.\n\n` +
      `${numbered}\n\nReply with only a JSON array of ${batch.length} values, true if the record meets the ` +
      `criterion and false otherwise, in order.`,
  });
  return parseJudgments(text, batch.length);
}

/** The last JSON array of `count` yes/no values in a reply; booleans, 0/1 and "true"/"false" are accepted. */
export function parseJudgments(reply: string, count: number): (boolean | undefined)[] {
  const candidates = reply.match(/\[[^\[\]]*\]/g) ?? [];
  for (const candidate of candidates.reverse()) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(candidate);
    } catch {
      continue;
    }
    if (!Array.isArray(parsed) || parsed.length !== count) continue;
    return parsed.map(v => {
      if (typeof v === "boolean") return v;
      if (v === 1 || v === 0) return v === 1;
      if (typeof v === "string" && ["true", "false"].includes(v.trim().toLowerCase()))
        return v.trim().toLowerCase() === "true";
      return undefined;
    });
  }
  return Array(count).fill(undefined);
}

function pct(x: number): string {
  return `${(100 * x).toFixed(1)}%`;
}

/**
 * The agent-facing summary of an audit. The verdict and the numbers are on the first line, since the agent's
 * record of past steps keeps only a tool output's first line.
 */
export function formatAudit(
  operatorId: string,
  decisionColumn: string,
  intent: string,
  e: AuditEstimate,
  note?: string
): string {
  const lo = e.auditShare - e.auditHalfWidth;
  const hi = e.auditShare + e.auditHalfWidth;
  const outside = e.proxyShare < lo || e.proxyShare > hi;
  const verdict = outside
    ? `BIASED: ${operatorId}.${decisionColumn} says yes for ${pct(e.proxyShare)}, but audited rows put the share ` +
      `meeting "${intent}" at ${pct(e.auditShare)} (95% ${pct(lo)}-${pct(hi)}); do not report ${pct(e.proxyShare)}.`
    : `CONSISTENT: ${operatorId}.${decisionColumn} says yes for ${pct(e.proxyShare)}, within the audited ` +
      `${pct(e.auditShare)} (95% ${pct(lo)}-${pct(hi)}) for "${intent}".`;
  return [
    verdict,
    `Audited ${e.audited} random rows of ${e.totalRows}; the decision agrees with the auditor on ` +
      `${pct(e.agreement)}, and the workflow's share corrected by those rows is ` +
      `${pct(e.correctedShare)} ± ${pct(e.correctedHalfWidth)}.`,
    ...(outside
      ? [
          `${decisionColumn} does not measure what the user asked. Fix the decision logic and audit again, or ` +
            `report the audited estimate with its interval and say that the workflow's own number is biased.`,
        ]
      : []),
    ...(note ? [note] : []),
  ].join("\n");
}

export function createAuditIntentTool(ctx: IntentAuditContext) {
  return tool({
    description:
      "Check whether a per-row yes/no decision in the workflow (from a model, a rule or a regex) measures what the " +
      "user asked. Runs the workflow up to the operator on the full data, takes random rows, has an auditor model " +
      "judge each against the user's intent, and returns the workflow's share, the audited share with a 95% " +
      "interval, and how often they agree. Use it before reporting a share or count computed from such a decision.",
    inputSchema: z.object({
      operatorId: z.string().describe("The operator whose output has one row per record with the decision column"),
      decisionColumn: z.string().describe("The column holding the per-row decision"),
      yesValues: z
        .array(z.string())
        .default(DEFAULT_YES_VALUES)
        .describe(
          "The decision values that mean yes, compared case-insensitively; for a label column give the labels " +
            "that mean yes, e.g. ['POSITIVE']"
        ),
      textColumns: z.array(z.string()).min(1).describe("The columns the auditor reads to judge each record"),
      intent: z.string().describe("The criterion in the user's words, e.g. 'the review recommends the movie'"),
      rows: z
        .number()
        .int()
        .min(MIN_JUDGED_ROWS)
        .max(MAX_AUDIT_ROWS)
        .default(DEFAULT_AUDIT_ROWS)
        .describe("How many rows to audit"),
    }),
    execute: async ({ operatorId, decisionColumn, yesValues, textColumns, intent, rows }, { abortSignal }) => {
      if (!ctx.workflowState.getOperator(operatorId)) return createErrorResult(`No operator ${operatorId}`);
      const config = ctx.getConfig();
      const plan = auditSamplePlan(ctx.workflowState, operatorId, decisionColumn, textColumns, yesValues, rows);
      // The sampled texts need more room than an ordinary result preview.
      const release = await getWorkflowMutex(config.workflowId).acquire();
      let summary;
      try {
        summary = await executeWorkflowHttp(
          {
            ...config,
            maxOperatorResultCharLimit: RESULT_CHAR_LIMIT,
            maxOperatorResultCellCharLimit: AUDIT_TEXT_CHARS + 50,
          },
          plan,
          ctx.workflowState.getSettings(),
          { abortSignal, executionName: "agent-intent-audit" }
        );
      } finally {
        release();
      }
      const sampled = summary.operators[AUDIT_SAMPLE_OPERATOR]?.resultSummary?.sampleTuples.map(([, tuple]) =>
        tupleToRecord(tuple)
      );
      if (!sampled?.length) {
        return createErrorResult(
          `The audit run of ${operatorId} returned no rows: ${JSON.stringify(summary.errors ?? []).slice(0, 500)}`
        );
      }
      const { model: auditor, note } = ctx.auditor();
      const judgments = await judgeRows(
        auditor,
        intent,
        sampled.map(r => String(r.text ?? "")),
        abortSignal
      );
      const audited: AuditedRow[] = sampled.flatMap((r, i) => {
        const judged = judgments[i];
        return judged === undefined ? [] : [{ proxy: r.decision === true || r.decision === "true", auditor: judged }];
      });
      if (audited.length < MIN_JUDGED_ROWS)
        return createErrorResult(`The auditor judged only ${audited.length} of ${sampled.length} rows`);
      const estimate = estimateFromAudit(Number(sampled[0].proxy_share), Number(sampled[0].total_rows), audited);
      return formatAudit(operatorId, decisionColumn, intent, estimate, note);
    },
  });
}
