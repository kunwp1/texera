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

// Status: parked research tool (distill an operator on a rented site); on only when settings.distillSite is set.

import { z } from "zod";
import { tool, type LanguageModel } from "ai";
import type { LogicalPlan } from "../../api/execution-api";
import type { WorkflowState } from "../workflow-state";
import type { OperatorPredicate, WorkflowSettings } from "../../types/workflow";
import { buildLogicalPlan, executeWorkflowHttp, getWorkflowMutex } from "./workflow-execution-tools";
import { createErrorResult, failureText, logicalLink, pythonUdf, resultRecords } from "./tools-utility";
import { checkSiteName } from "./execution-site-tools";
import { judgeRows, type IntentAuditContext } from "./intent-audit";

export const TOOL_NAME_DISTILL_OPERATOR = "distillOperator";
export const DISTILL_SAMPLE_OPERATOR = "distill-sample";
export const DISTILL_STUDENT_OPERATOR = "distill-student";
export const DISTILL_SUMMARY_OPERATOR = "distill-summary";

// The engine returns at most 100,000 characters per operator, so the sampled rows come back in chunks.
const RESULT_CHAR_LIMIT = 100000;
const SAMPLE_TEXT_CHARS = 600;
const SAMPLE_CHUNK = 140;
const STUDENT_MODEL = "microsoft/deberta-v3-base";
const CAL_MARGIN = 0.02;
const MIN_TRAIN_ROWS = 100;
// The tool's runs get their own limit instead of the agent's per-execution one: the student run includes the GPU
// site's start-up (about 4 minutes cold) and training, and a sample run may have to compute an expensive upstream.
const TOOL_RUN_TIMEOUT_MS = 30 * 60 * 1000;

const KEY_PY = `import hashlib

def row_keys(df, cols):
    joined = df[cols[0]].astype(str)
    for c in cols[1:]:
        joined = joined + " | " + df[c].astype(str)
    return joined, joined.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest()[:16])
`;

const SAMPLE_CODE = `from pytexera import *
import pandas as pd
${KEY_PY}
TEXT_COLUMNS = __TEXT__

class ProcessTableOperator(UDFTableOperator):
    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        df = pd.DataFrame(table).reset_index(drop=True)
        if len(df) == 0:
            return
        text, key = row_keys(df, TEXT_COLUMNS)
        # Each chunk is a separate run, and the upstream's row order can differ between runs; ordering by row key
        # first makes every chunk draw from the same sample.
        rows = pd.DataFrame({"key": key, "text": text}).drop_duplicates("key").sort_values("key").reset_index(drop=True)
        sample = rows.sample(n=min(__TOTAL__, len(rows)), random_state=7).iloc[__OFFSET__:__OFFSET__ + __LIMIT__]
        yield pd.DataFrame({"key": sample["key"].values, "text": sample["text"].str.slice(0, ${SAMPLE_TEXT_CHARS}).values})
`;

// Runs on the execution site: trains the student on the reference labels, calibrates the routing fraction on the
// held-back labels, scores every row, and marks the rows the reference must decide.
const STUDENT_CODE = `from pytexera import *
import subprocess, sys, time
import numpy as np
import pandas as pd
${KEY_PY}
TEXT_COLUMNS = __TEXT__
TRAIN = __TRAIN__
CAL = __CAL__
CAL_TARGET = __CAL_TARGET__
MODEL = "${STUDENT_MODEL}"

class ProcessTableOperator(UDFTableOperator):
    def open(self):
        # The DeBERTa-v3 tokenizer needs sentencepiece and protobuf, which the site image may lack.
        try:
            import sentencepiece  # noqa: F401
            import google.protobuf  # noqa: F401
        except ImportError:
            subprocess.run(
                [sys.executable, "-m", "pip", "install", "--quiet", "sentencepiece==0.2.0", "protobuf==5.29.3"], check=False
            )

    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        import torch
        from torch.utils.data import DataLoader
        from transformers import AutoModelForSequenceClassification, AutoTokenizer
        started = time.time()
        df = pd.DataFrame(table).reset_index(drop=True)
        text, key = row_keys(df, TEXT_COLUMNS)
        text = text.str.slice(0, 1500)
        dev = "cuda" if torch.cuda.is_available() else "cpu"
        tok = AutoTokenizer.from_pretrained(MODEL)
        torch.manual_seed(7)
        model = AutoModelForSequenceClassification.from_pretrained(MODEL, num_labels=2).to(dev)
        enc = lambda t: tok(list(t), truncation=True, max_length=256, padding=True, return_tensors="pt").to(dev)
        # One row per key, so a text repeated in the table is not counted several times.
        first = {}
        for i, k in enumerate(key):
            first.setdefault(k, i)
        train = [(text[i], TRAIN[k]) for k, i in first.items() if k in TRAIN]
        opt = torch.optim.AdamW(model.parameters(), lr=3e-5, weight_decay=0.01)
        model.train()
        for _ in range(3):
            for batch in DataLoader(train, batch_size=16, shuffle=True, collate_fn=lambda b: b):
                loss = model(**enc([t for t, _ in batch]), labels=torch.tensor([y for _, y in batch], device=dev)).loss
                opt.zero_grad()
                loss.backward()
                opt.step()
        trained = time.time()
        model.eval()
        p = []
        with torch.inference_mode(), torch.autocast(dev, dtype=torch.float16, enabled=dev == "cuda"):
            for i in range(0, len(text), 64):
                p += torch.softmax(model(**enc(text[i:i + 64])).logits.float(), -1)[:, 1].tolist()
        p = np.array(p)
        conf = np.abs(p - 0.5)
        # Calibration: the smallest fraction q of least-confident rows that, sent to the reference, gives
        # agreement >= CAL_TARGET on the held-back labelled rows.
        cal = [(conf[i], p[i] >= 0.5, bool(CAL[k])) for k, i in first.items() if k in CAL]
        cal.sort(key=lambda c: c[0])
        # Without calibration rows nothing is certified: route everything and report no agreement.
        q, cal_agree = 1.0, float("nan")
        if cal:
            for n in range(len(cal) + 1):
                agree = (n + sum(d == y for _, d, y in cal[n:])) / len(cal)
                if agree >= CAL_TARGET:
                    q, cal_agree = n / len(cal), agree
                    break
        cut = np.quantile(conf, q) if q > 0 else -1.0
        df["p_yes"] = np.round(p, 4)
        df["decision"] = p >= 0.5
        df["needs_reference"] = conf <= cut
        df["row_key"] = key.values
        # Run facts as constant columns, so the summary operator reads them as plain numbers.
        df["train_rows"] = len(train)
        df["cal_rows"] = len(cal)
        df["cal_agreement"] = float(cal_agree)
        df["device"] = dev
        df["train_s"] = round(trained - started, 1)
        df["score_s"] = round(time.time() - trained, 1)
        yield df
`;

const SUMMARY_CODE = `from pytexera import *
import pandas as pd

class ProcessTableOperator(UDFTableOperator):
    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        df = pd.DataFrame(table)
        if len(df) == 0:
            return
        first = df.iloc[0]
        yield pd.DataFrame([{
            "rows": int(len(df)), "routed": int(df["needs_reference"].sum()), "yes_share": float(df["decision"].mean()),
            "train_rows": int(first["train_rows"]), "cal_rows": int(first["cal_rows"]),
            "cal_agreement": float(first["cal_agreement"]), "device": str(first["device"]),
            "train_s": float(first["train_s"]), "score_s": float(first["score_s"]),
        }])
`;

const SUMMARY_FIELDS = [
  { attributeName: "rows", attributeType: "integer" },
  { attributeName: "routed", attributeType: "integer" },
  { attributeName: "yes_share", attributeType: "double" },
  { attributeName: "train_rows", attributeType: "integer" },
  { attributeName: "cal_rows", attributeType: "integer" },
  { attributeName: "cal_agreement", attributeType: "double" },
  { attributeName: "device", attributeType: "string" },
  { attributeName: "train_s", attributeType: "double" },
  { attributeName: "score_s", attributeType: "double" },
];

const STUDENT_FIELDS = [
  { attributeName: "p_yes", attributeType: "double" },
  { attributeName: "decision", attributeType: "boolean" },
  { attributeName: "needs_reference", attributeType: "boolean" },
  { attributeName: "row_key", attributeType: "string" },
  ...SUMMARY_FIELDS.filter(f => !["rows", "routed", "yes_share"].includes(f.attributeName)),
];

/** The plan up to operatorId with a sampler that returns one chunk of the labelling sample (key, text). */
export function distillSamplePlan(
  base: LogicalPlan,
  operatorId: string,
  textColumns: string[],
  total: number,
  offset: number,
  limit: number
): LogicalPlan {
  const code = SAMPLE_CODE.replace("__TEXT__", () => JSON.stringify(textColumns))
    .replace("__TOTAL__", String(total))
    .replace(/__OFFSET__/g, String(offset))
    .replace("__LIMIT__", String(limit));
  return {
    operators: [
      ...base.operators,
      pythonUdf(DISTILL_SAMPLE_OPERATOR, code, false, [
        { attributeName: "key", attributeType: "string" },
        { attributeName: "text", attributeType: "string" },
      ]),
    ],
    links: [...base.links, logicalLink(operatorId, DISTILL_SAMPLE_OPERATOR)],
    opsToViewResult: [DISTILL_SAMPLE_OPERATOR],
  };
}

/** The student's code: the reference labels (row key → 0/1) are embedded as Python dict literals. */
export function studentCode(
  textColumns: string[],
  train: Record<string, number>,
  cal: Record<string, number>,
  calTarget: number
): string {
  return STUDENT_CODE.replace("__TEXT__", () => JSON.stringify(textColumns))
    .replace("__TRAIN__", () => JSON.stringify(train))
    .replace("__CAL__", () => JSON.stringify(cal))
    .replace("__CAL_TARGET__", String(calTarget));
}

/** The plan up to operatorId with the student (to be placed on the GPU site) and a one-row summary after it. */
export function distillStudentPlan(
  base: LogicalPlan,
  operatorId: string,
  textColumns: string[],
  train: Record<string, number>,
  cal: Record<string, number>,
  calTarget: number
): LogicalPlan {
  const student = studentOperator(studentCode(textColumns, train, cal, calTarget));
  return {
    operators: [
      ...base.operators,
      // Built from the workflow operator, so a later run of the attached student can reuse this run's stored result.
      {
        ...student.operatorProperties,
        operatorID: student.operatorID,
        operatorType: student.operatorType,
        inputPorts: student.inputPorts,
        outputPorts: student.outputPorts,
      },
      pythonUdf(DISTILL_SUMMARY_OPERATOR, SUMMARY_CODE, false, SUMMARY_FIELDS),
    ],
    links: [
      ...base.links,
      logicalLink(operatorId, DISTILL_STUDENT_OPERATOR),
      logicalLink(DISTILL_STUDENT_OPERATOR, DISTILL_SUMMARY_OPERATOR),
    ],
    opsToViewResult: [DISTILL_SUMMARY_OPERATOR],
  };
}

interface DistillSummary {
  rows: number;
  train_rows: number;
  cal_rows: number;
  cal_agreement: number;
  routed: number;
  device: string;
  train_s: number;
  score_s: number;
  yes_share: number;
}

function pct(x: number): string {
  return `${(100 * x).toFixed(1)}%`;
}

/** The agent-facing result; the verdict is on the first line, which is all the agent's step record keeps. */
export function formatDistill(r: {
  operatorId: string;
  intent: string;
  site: string;
  summary: DistillSummary;
  target: number;
  labelled: number;
  wallS: number;
  reference: string;
}): string {
  const s = r.summary;
  const routedShare = s.routed / Math.max(1, s.rows);
  return [
    `DISTILLED: ${s.rows} rows of ${r.operatorId} decided for "${r.intent}": yes for ` +
      `${Math.round(s.yes_share * s.rows)} (${pct(s.yes_share)}); ${s.routed} rows (${pct(routedShare)}) need ` +
      `${r.reference}; calibrated agreement ${pct(s.cal_agreement)} (target ${pct(r.target)}).`,
    `${r.labelled} labels from ${r.reference} (${s.train_rows} to train, ${s.cal_rows} to calibrate); on ` +
      `${r.site} (${s.device}): training ${s.train_s} s, scoring ${s.score_s} s; whole tool ${r.wallS} s.`,
    `The count above is the answer to a count or share question; report it. Operator ${DISTILL_STUDENT_OPERATOR} ` +
      `(on ${r.site}) is now in the workflow after ${r.operatorId} for row-level outputs (filters, exports); running ` +
      `it trains the student again. Rows with needs_reference = true were not checked by ${r.reference}.`,
  ].join("\n");
}

/** The student as a workflow operator after operatorId, so the agent can build on its per-row decisions. */
export function studentOperator(code: string): OperatorPredicate {
  return {
    operatorID: DISTILL_STUDENT_OPERATOR,
    operatorType: "PythonUDFV2",
    operatorVersion: "N/A",
    operatorProperties: {
      code,
      workers: 1,
      retainInputColumns: true,
      defaultEnv: true,
      outputColumns: STUDENT_FIELDS,
    },
    inputPorts: [{ portID: "input-0", displayName: "" }],
    outputPorts: [{ portID: "output-0", displayName: "" }],
    showAdvanced: false,
    customDisplayName: "Distilled decision (GPU)",
  };
}

/** Puts the student after operatorId in the workflow (re-linking it if it already exists) on the given site. */
export function attachStudent(workflowState: WorkflowState, operatorId: string, code: string, site: string): void {
  if (workflowState.getOperator(DISTILL_STUDENT_OPERATOR)) {
    workflowState.updateOperatorProperties(DISTILL_STUDENT_OPERATOR, { code });
    for (const l of workflowState.getLinksConnectedToOperator(DISTILL_STUDENT_OPERATOR)) {
      if (l.target.operatorID === DISTILL_STUDENT_OPERATOR) workflowState.deleteLink(l.linkID);
    }
  } else {
    workflowState.addOperator(studentOperator(code));
  }
  workflowState.addLink({
    linkID: workflowState.generateLinkId(),
    source: {
      operatorID: operatorId,
      portID: workflowState.getOperator(operatorId)?.outputPorts[0]?.portID ?? "output-0",
    },
    target: { operatorID: DISTILL_STUDENT_OPERATOR, portID: "input-0" },
  });
  workflowState.setOperatorSite(DISTILL_STUDENT_OPERATOR, site);
}

/** The sites and requirements of the plan's own operators, plus extra site assignments. */
function placementFor(
  settings: WorkflowSettings,
  plan: LogicalPlan,
  extra: Record<string, string> = {}
): WorkflowSettings {
  const ids = new Set(plan.operators.map(o => o.operatorID));
  const pick = <T>(m: Record<string, T> | undefined) =>
    Object.fromEntries(Object.entries(m ?? {}).filter(([id]) => ids.has(id)));
  return {
    ...settings,
    operatorSites: { ...pick(settings.operatorSites), ...extra },
    operatorRequirements: pick(settings.operatorRequirements),
  };
}

function modelName(model: LanguageModel): string {
  return typeof model === "string" ? model : model.modelId;
}

interface DistillContext extends IntentAuditContext {
  // The execution site for the student, e.g. a GPU profile.
  defaultSite: () => string | undefined;
}

export function createDistillOperatorTool(ctx: DistillContext) {
  return tool({
    description:
      "Decide a per-row yes/no criterion for every row of a large table cheaply: the reference model labels a " +
      "random sample, a small student model is trained on those labels on a rented GPU execution site, calibrated on " +
      "held-back labels, and scores every row there; only rows it is unsure about need the reference. Use it when " +
      "the user needs a decision for every row (an export, a filter, a join), not just a share.",
    inputSchema: z.object({
      operatorId: z.string().describe("The operator whose output rows are to be decided"),
      textColumns: z.array(z.string()).min(1).describe("The columns the decision reads"),
      intent: z.string().describe("The criterion in the user's words"),
      labelRows: z.number().int().min(100).max(1000).default(700).describe("Reference labels: train plus calibration"),
      calibrationRows: z.number().int().min(50).max(400).default(200).describe("Of labelRows, held back to calibrate"),
      targetAgreement: z.number().min(0.8).max(0.99).default(0.95),
      site: z.string().optional().describe("Execution site for the student; defaults to the GPU site"),
    }),
    execute: async (
      { operatorId, textColumns, intent, labelRows, calibrationRows, targetAgreement, site },
      { abortSignal }
    ) => {
      if (!ctx.workflowState.getOperator(operatorId)) return createErrorResult(`No operator ${operatorId}`);
      const target = site ?? ctx.defaultSite();
      if (!target) return createErrorResult("No GPU execution site is available; list the sites and pass one");
      // Check the site before paying for samples and reference labels.
      const siteProblem = await checkSiteName(ctx.getConfig(), target);
      if (siteProblem) return siteProblem;
      const started = Date.now();
      const config = ctx.getConfig();
      const base = buildLogicalPlan(ctx.workflowState, [operatorId]);
      const settings: WorkflowSettings = ctx.workflowState.getSettings();
      // Each execution holds the workflow's lock; judging rows with the reference model does not.
      const run = async (
        plan: LogicalPlan,
        cellLimit: number,
        extraSites: Record<string, string>,
        executionName: string
      ) => {
        const release = await getWorkflowMutex(config.workflowId).acquire();
        try {
          return await executeWorkflowHttp(
            {
              ...config,
              executionTimeoutMs: TOOL_RUN_TIMEOUT_MS,
              maxOperatorResultCharLimit: RESULT_CHAR_LIMIT,
              maxOperatorResultCellCharLimit: cellLimit,
            },
            plan,
            placementFor(settings, plan, extraSites),
            { abortSignal, executionName }
          );
        } finally {
          release();
        }
      };
      // 1. The labelling sample, in chunks that fit the result limit.
      const sampled = new Map<string, string>();
      for (let offset = 0; offset < labelRows; offset += SAMPLE_CHUNK) {
        const plan = distillSamplePlan(base, operatorId, textColumns, labelRows, offset, SAMPLE_CHUNK);
        const result = await run(plan, SAMPLE_TEXT_CHARS + 50, {}, "agent-distill-sample");
        const rows = resultRecords(result, DISTILL_SAMPLE_OPERATOR);
        if (!rows.length) {
          if (sampled.size === 0)
            return createErrorResult(`Sampling ${operatorId} returned no rows: ${failureText(result)}`);
          break;
        }
        for (const r of rows) sampled.set(String(r.key), String(r.text ?? ""));
      }
      // 2. Reference labels.
      const { model: reference } = ctx.auditor();
      const keys = [...sampled.keys()];
      const labels = await judgeRows(
        reference,
        intent,
        keys.map(k => sampled.get(k)!),
        abortSignal
      );
      const labelled = keys.flatMap((key, i) => (labels[i] === undefined ? [] : [{ key, y: labels[i] ? 1 : 0 }]));
      if (labelled.length < calibrationRows + MIN_TRAIN_ROWS)
        return createErrorResult(
          `Only ${labelled.length} of ${sampled.size} sampled rows got a reference label; at least ` +
            `${calibrationRows + MIN_TRAIN_ROWS} are needed (${calibrationRows} to calibrate, ${MIN_TRAIN_ROWS} to train)`
        );
      const cal = Object.fromEntries(labelled.slice(0, calibrationRows).map(r => [r.key, r.y]));
      const train = Object.fromEntries(labelled.slice(calibrationRows).map(r => [r.key, r.y]));
      // 3. Train, calibrate and score on the GPU site.
      const plan = distillStudentPlan(base, operatorId, textColumns, train, cal, targetAgreement + CAL_MARGIN);
      // The summary runs on the site too, so one row crosses back instead of every student row.
      const result = await run(
        plan,
        RESULT_CHAR_LIMIT,
        { [DISTILL_STUDENT_OPERATOR]: target, [DISTILL_SUMMARY_OPERATOR]: target },
        "agent-distill-student"
      );
      const out = resultRecords(result, DISTILL_SUMMARY_OPERATOR);
      if (!out.length) return createErrorResult(`The student run failed: ${failureText(result)}`);
      const summary = out[0] as unknown as DistillSummary;
      // The student finds its labelled rows by row key; if most are missing, the upstream changed between runs.
      const expectedCal = Object.keys(cal).length;
      const expectedTrain = Object.keys(train).length;
      if (summary.cal_rows < 0.9 * expectedCal || summary.train_rows < 0.9 * expectedTrain)
        return createErrorResult(
          `The student found only ${summary.train_rows} of ${expectedTrain} training rows and ${summary.cal_rows} of ` +
            `${expectedCal} calibration rows in ${operatorId}'s output, so nothing is certified. The upstream likely ` +
            `produces different text on each run; make it deterministic and try again.`
        );
      attachStudent(
        ctx.workflowState,
        operatorId,
        studentCode(textColumns, train, cal, targetAgreement + CAL_MARGIN),
        target
      );
      return formatDistill({
        operatorId,
        intent,
        site: target,
        summary,
        target: targetAgreement,
        labelled: labelled.length,
        wallS: Math.round((Date.now() - started) / 1000),
        reference: modelName(reference),
      });
    },
  });
}
