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

import type { WorkflowState } from "../workflow-state";
import type { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import type { LogicalPlan, LogicalLink } from "../../api/execution-api";
import { WorkflowExecutionState, type IndexedTuple, type OperatorExecutionSummary } from "../../types/execution";
import {
  buildLogicalPlan,
  executeWorkflowHttp,
  getWorkflowMutex,
  type ExecutionConfig,
} from "../tools/workflow-execution-tools";
import { getOperatorErrorText } from "../tools/tools-utility";
import { comparedOperator, outputsOf } from "./requirements";
import type { CertifyState, Check, OutputComparison } from "./certify-state";

export const DEFAULT_CHECK_ROWS = 40;

// Appended to a changed Python UDF's code in comparison runs only. It wraps the operator's processing methods,
// leaving what they do unchanged, and prints whether the code put anything on a GPU, so the comparison can say
// which code path each version took. (The same probe the performance predictor uses for its fingerprints.)
const PROBE = `


def _texera_path_probe():
    import os, socket, sys
    import pytexera
    try:
        from core.models.operator import require_yielded
    except ImportError:
        require_yielded = lambda out, name: out
    bases = tuple(getattr(pytexera, n) for n in ("UDFOperatorV2", "UDFTableOperator", "UDFBatchOperator")
                  if hasattr(pytexera, n))
    worker = f"{socket.gethostname()}:{os.getpid()}"

    def report():
        torch, cuda_mem = sys.modules.get("torch"), 0
        if torch is not None and torch.cuda.is_available() and torch.cuda.is_initialized():
            cuda_mem = torch.cuda.max_memory_allocated()
        print(f"TEXERA_PATH worker={worker} cuda_mem={cuda_mem}")

    def wrap(fn):
        def wrapped(self, *args, **kwargs):
            yield from require_yielded(fn(self, *args, **kwargs), fn.__name__)
            report()
        return wrapped

    for cls in [c for c in list(globals().values()) if isinstance(c, type) and issubclass(c, bases)
                and c.__module__ == __name__]:
        setattr(cls, "on_finish", wrap(getattr(cls, "on_finish")))


_texera_path_probe()
`;
const PROBE_LINE = /TEXERA_PATH worker=(\S+) cuda_mem=(\d+)/;

/** Where the operator's code ran, from the probe's lines: "GPU" or "CPU", or undefined without a probe. */
function devicePath(info: OperatorExecutionSummary | undefined): string | undefined {
  const lines = (info?.consoleMessages ?? []).map(m => PROBE_LINE.exec(m.title ?? "")).filter(m => m !== null);
  if (!lines.length) return undefined;
  return lines.some(m => Number(m![2]) > 0) ? "GPU" : "CPU";
}

/** Puts a seeded reservoir sample of `rows` after every source, so both runs see the same random rows. */
function sampleSources(plan: LogicalPlan, rows: number): LogicalPlan {
  const hasInput = new Set(plan.links.map(link => link.toOpId));
  const operators = [...plan.operators];
  const links: LogicalLink[] = [];
  for (const [index, link] of plan.links.entries()) {
    if (hasInput.has(link.fromOpId)) {
      links.push(link);
      continue;
    }
    const sampleId = `ReservoirSampling-operator-check-${index}`;
    operators.push({
      operatorID: sampleId,
      operatorType: "ReservoirSampling",
      "number of item sampled in reservoir sampling": rows,
    });
    links.push({ ...link, toOpId: sampleId, toPortId: { id: 0, internal: false } });
    links.push({
      fromOpId: sampleId,
      fromPortId: { id: 0, internal: false },
      toOpId: link.toOpId,
      toPortId: link.toPortId,
    });
  }
  return { ...plan, operators, links };
}

const isNumber = (v: unknown): boolean => typeof v === "string" && v.trim() !== "" && Number.isFinite(Number(v));

/**
 * Compares two results row by row. Rows are matched by their non-numeric values (so row order does not matter);
 * matched rows' numbers are compared, and the largest absolute difference is kept.
 */
export function compareRows(
  reference: IndexedTuple[],
  current: IndexedTuple[]
): Omit<OutputComparison, "outputId" | "comparedOperatorId" | "fingerprint"> {
  const rows = (tuples: IndexedTuple[]) => tuples.map(([, t]) => t.fields.map(f => (f === null ? null : String(f))));
  const ref = rows(reference);
  const cur = rows(current);
  const key = (row: (string | null)[]) => JSON.stringify(row.map(v => (v !== null && isNumber(v) ? "#" : v)));
  const groups = new Map<string, (string | null)[][]>();
  for (const row of ref) groups.set(key(row), [...(groups.get(key(row)) ?? []), row]);

  let differingRows = 0;
  let nonNumericDifferences = 0;
  let maxNumericDifference = 0;
  for (const row of cur) {
    const candidates = groups.get(key(row));
    if (!candidates?.length) {
      nonNumericDifferences++;
      differingRows++;
      continue;
    }
    // The closest remaining reference row with the same non-numeric values.
    let best = 0;
    let bestDiff = Infinity;
    candidates.forEach((cand, i) => {
      const d = Math.max(
        0,
        ...row.map((v, j) => (v !== null && isNumber(v) ? Math.abs(Number(v) - Number(cand[j])) : 0))
      );
      if (d < bestDiff) [best, bestDiff] = [i, d];
    });
    candidates.splice(best, 1);
    if (bestDiff > 0) differingRows++;
    maxNumericDifference = Math.max(maxNumericDifference, bestDiff);
  }
  return {
    rowsCompared: Math.min(ref.length, cur.length),
    rowCountDiffers: ref.length !== cur.length,
    differingRows,
    maxNumericDifference,
    nonNumericDifferences,
  };
}

// Reference results by plan: rerunning the original on the same sample gives the same rows, so it runs once.
const referenceCache = new Map<string, Record<string, OperatorExecutionSummary>>();

export interface CompareOptions {
  // Sites to try for some operators instead of the assigned ones (null: the default computing unit).
  sites?: Record<string, string | null>;
  // Random rows per source; "all" compares the full results.
  rows?: number | "all";
  abortSignal?: AbortSignal;
}

/**
 * Runs the original workflow (every operator at its first working version, all on the default computing unit)
 * and the current one (with its sites, or the given ones) on the same random sample, and compares each output
 * that has a changed operator upstream. Records the comparison in `certify` and returns it, or an error message.
 */
export async function compareWithOriginal(
  workflowState: WorkflowState,
  metadata: WorkflowSystemMetadata,
  certify: CertifyState,
  config: ExecutionConfig,
  options: CompareOptions = {}
): Promise<Check | string> {
  const rows = options.rows ?? DEFAULT_CHECK_ROWS;
  const sites = options.sites ?? {};
  const effectiveSite = (id: string) => (id in sites ? sites[id] : workflowState.getOperatorSite(id)) ?? undefined;
  const isChanged = (id: string) => !!effectiveSite(id) || propsChanged(id);
  const propsChanged = (id: string) => {
    const base = certify.baselineOf(id);
    const op = workflowState.getOperator(id);
    return !!base && !!op && JSON.stringify(base) !== JSON.stringify(op.operatorProperties);
  };

  const targets = outputsOf(workflowState).map(outputId => ({
    outputId,
    compared: comparedOperator(workflowState, outputId, metadata),
  }));
  if (!targets.length) return "There are no outputs to compare yet.";
  const changed = workflowState
    .getAllEnabledOperators()
    .map(op => op.operatorID)
    .filter(isChanged);
  if (!changed.length) return "Nothing differs from the original workflow, so every output is unchanged.";

  const comparedIds = [...new Set(targets.map(t => t.compared))];
  let current = buildLogicalPlan(workflowState, comparedIds);
  current = { ...current, opsToViewResult: comparedIds };
  const withProbe = (op: LogicalPlan["operators"][number]) =>
    changed.includes(op.operatorID) && typeof op.code === "string" ? { ...op, code: op.code + PROBE } : op;
  let reference: LogicalPlan = {
    ...current,
    operators: current.operators.map(op => {
      const base = certify.baselineOf(op.operatorID);
      return withProbe(
        base
          ? {
              ...base,
              operatorID: op.operatorID,
              operatorType: op.operatorType,
              inputPorts: op.inputPorts,
              outputPorts: op.outputPorts,
            }
          : op
      );
    }),
    // Changed operators also report their code path, so view their results too.
    opsToViewResult: [...new Set([...comparedIds, ...changed])],
  };
  current = { ...current, operators: current.operators.map(withProbe), opsToViewResult: reference.opsToViewResult };
  if (rows !== "all") {
    reference = sampleSources(reference, rows);
    current = sampleSources(current, rows);
  }

  const baseSettings = workflowState.getSettings();
  const currentSites = Object.fromEntries(
    Object.entries({ ...(baseSettings.operatorSites ?? {}), ...sites }).filter(([, s]) => !!s)
  ) as Record<string, string>;
  const big = { ...config, maxOperatorResultCharLimit: 100000, maxOperatorResultCellCharLimit: 20000 };

  const release = await getWorkflowMutex(config.workflowId).acquire();
  try {
    const refKey = JSON.stringify(reference);
    let refOps = referenceCache.get(refKey);
    if (!refOps) {
      const ref = await executeWorkflowHttp(
        big,
        reference,
        { ...baseSettings, operatorSites: {}, operatorRequirements: {} },
        { abortSignal: options.abortSignal }
      );
      const error = runError(
        ref.state,
        ref.operators,
        ref.errors.map(e => e.message)
      );
      if (error) return `The original workflow failed on the sample: ${error}`;
      refOps = ref.operators;
      referenceCache.set(refKey, refOps);
    }
    const cur = await executeWorkflowHttp(
      big,
      current,
      { ...baseSettings, operatorSites: currentSites, operatorRequirements: {} },
      { abortSignal: options.abortSignal }
    );
    const error = runError(
      cur.state,
      cur.operators,
      cur.errors.map(e => e.message)
    );
    if (error) return `The current workflow failed on the sample: ${error}`;

    const comparisons: OutputComparison[] = targets.map(({ outputId, compared }) => ({
      outputId,
      comparedOperatorId: compared,
      fingerprint: certify.fingerprint([compared], sites),
      ...compareRows(
        [...(refOps![compared]?.resultSummary?.sampleTuples ?? [])],
        [...(cur.operators[compared]?.resultSummary?.sampleTuples ?? [])]
      ),
    }));
    const check: Check = {
      sampleRows: rows,
      comparisons,
      paths: changed.map(id => {
        const site = effectiveSite(id);
        const ref = devicePath(refOps![id]);
        const now = devicePath(cur.operators[id]);
        return {
          operatorId: id,
          // Without a probe the engine cannot say what ran, so a different machine counts as a different path.
          reference: ref ?? "default computing unit",
          current: now ?? (site ? `unknown on ${site}` : "default computing unit"),
          codeChanged: propsChanged(id),
        };
      }),
      at: new Date().toISOString(),
    };
    certify.recordCheck(check);
    return check;
  } finally {
    release();
  }
}

function runError(
  state: WorkflowExecutionState,
  operators: Readonly<Record<string, OperatorExecutionSummary>>,
  errors: string[]
): string | undefined {
  if (state === WorkflowExecutionState.COMPLETED) return undefined;
  const opErrors = Object.entries(operators)
    .map(([id, info]) => [id, getOperatorErrorText(info)])
    .filter(([, e]) => e)
    .map(([id, e]) => `${id}: ${e}`);
  return [...opErrors, ...errors].join("; ") || `the run ended ${state}`;
}
