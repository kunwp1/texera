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
import type { OperatorExecutionSummary } from "../../types/execution";
import { adaptLegacySyncExecutionResult } from "../../api/execution-api";
import { requestJson } from "../../api/execution-site-api";
import { createErrorResult, formatDuration, isErrorResult } from "./tools-utility";
import {
  backgroundJobUrl,
  buildExecutionRequest,
  buildLogicalPlan,
  executionEndpointFor,
  executionRunUrl,
  finishRun,
  prepareRun,
  type ExecutionConfig,
  type PreparedRun,
} from "./workflow-execution-tools";
import { checkSiteName } from "./execution-site-tools";
import { applyPlacement, planKey, type Placement, type Placer, type PlacementTarget } from "./placement";

export const TOOL_NAME_RUN_IN_BACKGROUND = "runInBackground";
export const TOOL_NAME_CHECK_BACKGROUND_RUN = "checkBackgroundRun";

export const BACKGROUND_TIMEOUT_SECONDS = 3600;
// How long one status request to the engine waits for the run to end.
const POLL_WAIT_SECONDS = 60;
// The longest a checkBackgroundRun call waits, well inside the tool timeout.
export const MAX_CHECK_WAIT_SECONDS = 120;

/**
 * One run the agent started in the background. It is choosing where to run until it has an engine job, running
 * until it has an output, and done after.
 */
export interface BackgroundRun {
  id: string;
  operatorId: string;
  startedAt: number;
  placement?: Placement;
  // The target's upstream as it was when the run started, to tell whether the workflow has changed since.
  planKey: string;
  engineJobId?: string;
  // Rows each operator has read so far, from the engine's last status.
  inputRows: Record<string, number>;
  finishedAt?: number;
  output?: string;
  // Whether it ended with an error (or was stopped), so its operators have no stored result from it.
  failed?: boolean;
  // Set by cancel; a run that has no engine job yet does not start one, or is stopped as soon as it gets one.
  cancelRequested?: boolean;
  // Operators whose stored results it read instead of computing them, once it has ended.
  reusedOperators?: string[];
  done: Promise<void>;
}

export interface BackgroundRunContext {
  workflowState: WorkflowState;
  getConfig: () => ExecutionConfig;
  placer: Placer;
  onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void;
}

/** The engine's status of a background run (SyncExecutionResource.BackgroundRunStatus). */
interface EngineStatus {
  jobId: string;
  elapsedSeconds?: number;
  progress?: Record<string, { inputRows?: number }>;
  result?: unknown;
}

const currentKey = (workflowState: WorkflowState, operatorId: string) =>
  planKey(buildLogicalPlan(workflowState, [operatorId]));

/** `promise`, or a rejection with the signal's reason (an AbortError) if the signal aborts first. */
function orAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  if (signal.aborted) return Promise.reject(signal.reason);
  let onAbort = () => {};
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
  });
  return Promise.race([promise, aborted]).finally(() => signal.removeEventListener("abort", onAbort));
}

/**
 * The agent's background runs. They belong to the agent, not to a turn: one started in one turn can be read in a
 * later one, and stopping the agent does not stop them.
 */
export class BackgroundRuns {
  private runs = new Map<string, BackgroundRun>();
  private count = 0;

  constructor(private ctx: BackgroundRunContext) {}

  get(id: string): BackgroundRun | undefined {
    return this.runs.get(id);
  }

  list(): BackgroundRun[] {
    return [...this.runs.values()];
  }

  /**
   * Starts a full run of the workflow up to operatorId; placement is "auto", "local", a site's name, or a placement
   * already decided (e.g. the one of a run whose stored results this one should read).
   */
  start(
    operatorId: string,
    placement: string | Placement,
    options: { abortSignal?: AbortSignal; executionName?: string } = {}
  ): BackgroundRun | { error: string } {
    const { abortSignal, executionName = "agent-background-run" } = options;
    const prepared = prepareRun(this.ctx.workflowState, operatorId);
    if ("error" in prepared) return prepared;
    const run: BackgroundRun = {
      id: `bg${++this.count}`,
      operatorId,
      startedAt: Date.now(),
      planKey: planKey(prepared.logicalPlan),
      inputRows: {},
      done: Promise.resolve(),
    };
    // Where to put it is decided on the workflow as it is now, like the plan itself.
    const target =
      typeof placement !== "string" || placement === "local" ? undefined : this.ctx.placer.target(operatorId);
    run.done = this.execute(run, prepared, placement, target, executionName, abortSignal).catch(error => {
      run.output = createErrorResult(`Background run failed: ${error?.message || String(error)}`);
      run.failed = true;
      run.finishedAt = Date.now();
    });
    this.runs.set(run.id, run);
    return run;
  }

  /**
   * Runs up to operatorId in the background with automatic placement and returns its result once it ends, or
   * rejects with the signal's AbortError when it aborts first (the engine run is left to finish).
   */
  async runAndWait(operatorId: string, abortSignal?: AbortSignal): Promise<string> {
    const run = await this.runToEnd(operatorId, "auto", abortSignal);
    return "error" in run ? run.error : this.resultText(run);
  }

  /** Runs up to operatorId in the background and returns the run once it ends (see runAndWait). */
  async runToEnd(
    operatorId: string,
    placement: string | Placement,
    abortSignal?: AbortSignal
  ): Promise<BackgroundRun | { error: string }> {
    abortSignal?.throwIfAborted();
    const run = this.start(operatorId, placement, { abortSignal });
    if ("error" in run) return run;
    await orAbort(run.done, abortSignal);
    return run;
  }

  /** An ended run's result: the same text a sync full run gives (it names where the operators ran). */
  resultText(run: BackgroundRun): string {
    return `${run.output}${this.staleNote(run)}`;
  }

  /** Waits for the run to end, or rejects with the signal's AbortError if it aborts first. */
  waitFor(run: BackgroundRun, abortSignal?: AbortSignal): Promise<void> {
    return orAbort(run.done, abortSignal);
  }

  /**
   * Asks the engine to stop the run, or, before it has an engine job, to stop it once it gets one. False if the
   * engine refused.
   */
  async cancel(run: BackgroundRun): Promise<boolean> {
    run.cancelRequested = true;
    if (run.engineJobId === undefined || run.output !== undefined) return true;
    const config = this.ctx.getConfig();
    return requestJson(backgroundJobUrl(config, run.engineJobId), config.userToken, { method: "DELETE" }).then(
      () => true,
      () => false
    );
  }

  /** Whether the workflow up to the run's operator is still the version the run started on. */
  isCurrent(run: BackgroundRun): boolean {
    return currentKey(this.ctx.workflowState, run.operatorId) === run.planKey;
  }

  /** A note, starting with a space, when the workflow up to the run's operator changed after it started. */
  private staleNote(run: BackgroundRun): string {
    return !this.isCurrent(run)
      ? ` The workflow up to ${run.operatorId} has changed since this run started, so its result is for the ` +
          "earlier version."
      : "";
  }

  private async place(placement: string | Placement, target: PlacementTarget | undefined): Promise<Placement> {
    if (typeof placement !== "string") return placement;
    if (placement === "local") return { site: null, note: "placed as the workflow says (no automatic placement)" };
    if (placement === "auto") return this.ctx.placer.decide(target, BACKGROUND_TIMEOUT_SECONDS);
    return target
      ? { operatorId: target.operatorId, site: placement, note: `${target.operatorId} runs on ${placement}, as asked` }
      : { site: null, note: "no user-code or model operator to place" };
  }

  private async execute(
    run: BackgroundRun,
    prepared: PreparedRun,
    placement: string | Placement,
    target: PlacementTarget | undefined,
    executionName: string,
    abortSignal?: AbortSignal
  ): Promise<void> {
    const config = this.ctx.getConfig();
    run.placement = await this.place(placement, target);
    // Stopped while placing (an estimate takes minutes): do not start a run nobody waits for.
    abortSignal?.throwIfAborted();
    if (run.cancelRequested) throw new Error("stopped before it started");
    const placed: PreparedRun = { ...prepared, settings: applyPlacement(prepared.settings, run.placement) };
    const request = buildExecutionRequest(
      config,
      placed.logicalPlan,
      placed.settings,
      BACKGROUND_TIMEOUT_SECONDS,
      executionName
    );
    let status = await requestJson<EngineStatus>(executionRunUrl(config, "background"), config.userToken, {
      method: "POST",
      body: JSON.stringify(request),
    });
    run.engineJobId = status.jobId;
    // Cancelled while the engine was starting it.
    if (run.cancelRequested) await this.cancel(run);
    const statusUrl = backgroundJobUrl(config, status.jobId);
    while (!status.result) {
      run.inputRows = Object.fromEntries(
        Object.entries(status.progress ?? {}).map(([id, p]) => [id, p.inputRows ?? 0])
      );
      status = await requestJson<EngineStatus>(`${statusUrl}?waitSeconds=${POLL_WAIT_SECONDS}`, config.userToken);
    }
    const wallSeconds = status.elapsedSeconds ?? (Date.now() - run.startedAt) / 1000;
    // Results of an earlier version are not recorded as the operators' current results.
    const current = this.isCurrent(run);
    const result = adaptLegacySyncExecutionResult(status.result);
    run.reusedOperators = Object.entries(result.operators)
      .filter(([, info]) => info.runStats?.reused)
      .map(([opId]) => opId);
    run.output = finishRun(
      result,
      placed,
      run.operatorId,
      wallSeconds,
      config,
      current ? this.ctx.onResult : undefined
    );
    run.failed = isErrorResult(run.output);
    run.finishedAt = Date.now();
  }

  /** The run's state on one line, followed, once it has ended, by its result. */
  describe(run: BackgroundRun): string {
    const age = formatDuration(((run.finishedAt ?? Date.now()) - run.startedAt) / 1000);
    const head = `Background run ${run.id} of ${run.operatorId} (full data)`;
    const where = run.placement ? ` ${run.placement.note}.` : "";
    const stale = this.staleNote(run);
    if (run.output !== undefined) return `${head} ended after ${age}.${where}${stale} ${run.output}`;
    if (run.engineJobId === undefined) return `${head} is choosing where to run (${age} so far).${stale}`;
    const rows = Object.entries(run.inputRows)
      .filter(([, n]) => n > 0)
      .map(([id, n]) => `${id} ${n}`)
      .join(", ");
    return `${head} has been running ${age}.${where}${rows ? ` Rows read so far: ${rows}.` : ""}${stale}`;
  }
}

export function createRunInBackgroundTool(
  runs: BackgroundRuns,
  workflowState: WorkflowState,
  getConfig: () => ExecutionConfig
) {
  return tool({
    description:
      "Start a run of the workflow up to an operator on its full data, in the background, and return at once. " +
      "Use it for a slow full run (a model over all rows, say) instead of waiting on executeOperator: keep " +
      "building and checking on samples while it runs, then call checkBackgroundRun for its result. It has no " +
      "short time limit (an hour). With placement auto (the default), its heaviest operator runs on a rented " +
      "machine when a performance prediction says that is clearly faster; local keeps it where the workflow " +
      "says; or name an execution site. When it finishes, later runs that need any of its operators unchanged " +
      "read their stored results instead of running them again, so a final executeOperator downstream of it " +
      "is quick. A change to an operator or anything upstream of it means that operator runs again.",
    inputSchema: z.object({
      operatorId: z.string().describe("Run the workflow up to this operator."),
      placement: z
        .string()
        .optional()
        .describe('"auto" (default), "local", or the name of an execution site for the heaviest operator.'),
    }),
    execute: async (args: { operatorId: string; placement?: string }) => {
      if (!workflowState.getOperator(args.operatorId)) {
        return createErrorResult(`Operator ${args.operatorId} not found`);
      }
      const placement = args.placement ?? "auto";
      if (placement !== "auto" && placement !== "local") {
        // A named site is checked now, not when the engine fails to rent it minutes later.
        const problem = await checkSiteName(getConfig(), placement);
        if (problem) return problem;
      }
      const run = runs.start(args.operatorId, placement);
      if ("error" in run) return run.error;
      return (
        `Started background run ${run.id} of ${args.operatorId} on the full data. Keep building with sample ` +
        `checks; call checkBackgroundRun with runId ${run.id} for its progress or result.`
      );
    },
  });
}

export function createCheckBackgroundRunTool(runs: BackgroundRuns) {
  return tool({
    description:
      "See the agent's background runs: without runId, one line per run; with runId, that run's progress, or " +
      "its result once it has ended (the same result executeOperator gives). waitSeconds waits up to that long " +
      `(at most ${MAX_CHECK_WAIT_SECONDS}) for the run to end; use it when you have nothing else to do but ` +
      "wait for the result, e.g. before giving an answer that depends on it.",
    inputSchema: z.object({
      runId: z.string().optional().describe("The run, e.g. bg1. Omit to list all runs."),
      waitSeconds: z
        .number()
        .min(0)
        .max(MAX_CHECK_WAIT_SECONDS)
        .optional()
        .describe("Wait up to this many seconds for the run to end."),
    }),
    execute: async (args: { runId?: string; waitSeconds?: number }) => {
      if (args.runId === undefined) {
        const all = runs.list();
        if (all.length === 0) return "No background runs.";
        return all.map(run => runs.describe(run).split("\n")[0]).join(" | ");
      }
      const run = runs.get(args.runId);
      if (!run) return createErrorResult(`No background run ${args.runId}`);
      const wait = Math.min(args.waitSeconds ?? 0, MAX_CHECK_WAIT_SECONDS);
      if (run.output === undefined && wait > 0) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        await Promise.race([run.done, new Promise(resolve => (timer = setTimeout(resolve, wait * 1000)))]);
        clearTimeout(timer);
      }
      return runs.describe(run);
    },
  });
}
