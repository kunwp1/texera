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
import { createErrorResult, formatDuration, formatOperatorOutput, getOperatorErrorText } from "./tools-utility";
import type { WorkflowState } from "../workflow-state";
import { getBackendConfig } from "../../api/backend-api";
import { createAuthHeaders } from "../../api/auth-api";
import { env } from "../../config/env";
import { adaptLegacySyncExecutionResult, type LogicalPlan, type LogicalLink } from "../../api/execution-api";
import {
  OperatorState,
  WorkflowFatalErrorType,
  WorkflowExecutionState,
  type OperatorExecutionSummary,
  type WorkflowFatalError,
  type WorkflowExecutionSummary,
} from "../../types/execution";
import type { WorkflowSettings } from "../../types/workflow";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import { DEFAULT_AGENT_SETTINGS } from "../../types/agent";
import { createLogger } from "../../logger";

const log = createLogger("ExecutionTools");

export const TOOL_NAME_EXECUTE_OPERATOR = "executeOperator";
export const TOOL_NAME_ESTIMATE_OPERATOR_PERFORMANCE = "estimateOperatorPerformance";

export interface ExecutionConfig {
  userToken: string;
  workflowId: number;
  computingUnitId?: number;
  // The warehouse the user picked in the UI; forwarded alongside computingUnitId so
  // the run writes into their own warehouse rather than shared storage (#7751).
  warehouseId?: number;
  maxOperatorResultCharLimit?: number;
  maxOperatorResultCellCharLimit?: number;
  executionTimeoutMs?: number;
  // Let the engine read stored results of unchanged operators instead of running them again; the operators
  // this accepts (by type) are the ones whose results are worth storing for that.
  reuseResults?: boolean;
  isReuseCandidate?: (operatorType: string) => boolean;
  // Chooses where a full (not sampled) run's operators go before it starts, e.g. the fixed rule "full runs on
  // the predictor's best site"; returns the settings to run with. Absent: they run where the workflow says.
  placeFullRun?: (operatorId: string, settings: WorkflowSettings) => Promise<WorkflowSettings>;
  // Runs a full (not sampled) run on the background lane, placed by the predictor, and returns its result once
  // it ends, e.g. the fixed rule "full runs in the background on the predictor's best site".
  runFullInBackground?: (operatorId: string, abortSignal?: AbortSignal) => Promise<string>;
}

/**
 * FIFO async lock used to serialize workflow executions per workflow id.
 *
 * `acquire()` resolves with a release function once prior holders have
 * released. Callers must invoke the release in a `finally` to avoid
 * deadlocking subsequent waiters.
 */
class AsyncMutex {
  private queue: Promise<void> = Promise.resolve();

  async acquire(): Promise<() => void> {
    let release: () => void;
    const currentQueue = this.queue;

    this.queue = new Promise<void>(resolve => {
      release = resolve;
    });

    await currentQueue;

    return release!;
  }
}

const workflowMutexes = new Map<number, AsyncMutex>();

export function getWorkflowMutex(workflowId: number): AsyncMutex {
  let mutex = workflowMutexes.get(workflowId);
  if (!mutex) {
    mutex = new AsyncMutex();
    workflowMutexes.set(workflowId, mutex);
  }
  return mutex;
}

interface WorkflowValidationResult {
  isValid: boolean;
  errors: Record<string, Record<string, string>>;
}

interface OperatorValidation {
  isValid: boolean;
  messages: Record<string, string>;
}

function validateOperatorSchema(operatorType: string, operatorProperties: Record<string, any>): OperatorValidation {
  const metadataStore = WorkflowSystemMetadata.getInstance();
  const validation = metadataStore.validateOperatorProperties(operatorType, operatorProperties);
  return validation.isValid ? { isValid: true, messages: {} } : { isValid: false, messages: validation.messages };
}

function validateOperatorConnection(operatorId: string, workflowState: WorkflowState): OperatorValidation {
  const operator = workflowState.getOperator(operatorId);
  if (!operator) {
    return { isValid: false, messages: { error: `Operator ${operatorId} not found` } };
  }

  const numInputLinksByPort = new Map<string, number>();
  const allLinks = workflowState.getAllLinks();

  for (const link of allLinks) {
    if (link.target.operatorID === operatorId) {
      const portID = link.target.portID;
      numInputLinksByPort.set(portID, (numInputLinksByPort.get(portID) ?? 0) + 1);
    }
  }

  let satisfyInput = true;
  let violationMessage = "";

  for (const port of operator.inputPorts) {
    const portNumInputs = numInputLinksByPort.get(port.portID) ?? 0;

    if (port.disallowMultiInputs) {
      if (portNumInputs !== 1) {
        satisfyInput = false;
        violationMessage += `${port.displayName ?? port.portID} requires 1 input, has ${portNumInputs}. `;
      }
    } else {
      if (portNumInputs < 1) {
        satisfyInput = false;
        violationMessage += `${port.displayName ?? port.portID} requires at least 1 input, has ${portNumInputs}. `;
      }
    }
  }

  return satisfyInput
    ? { isValid: true, messages: {} }
    : { isValid: false, messages: { inputs: violationMessage.trim() } };
}

function combineValidations(...validations: OperatorValidation[]): OperatorValidation {
  let isValid = true;
  let messages: Record<string, string> = {};

  for (const validation of validations) {
    if (!validation.isValid) {
      isValid = false;
      messages = { ...messages, ...validation.messages };
    }
  }

  return { isValid, messages };
}

function validateWorkflow(workflowState: WorkflowState): WorkflowValidationResult {
  const errors: Record<string, Record<string, string>> = {};

  for (const operator of workflowState.getAllEnabledOperators()) {
    const schemaValidation = validateOperatorSchema(operator.operatorType, operator.operatorProperties);
    const connectionValidation = validateOperatorConnection(operator.operatorID, workflowState);
    const combined = combineValidations(schemaValidation, connectionValidation);

    if (!combined.isValid) {
      errors[operator.operatorID] = combined.messages;
    }
  }

  return {
    isValid: Object.keys(errors).length === 0,
    errors,
  };
}

export function buildLogicalPlan(workflowState: WorkflowState, opsToViewResult?: string[]): LogicalPlan {
  const useSubDAG = opsToViewResult && opsToViewResult.length === 1;
  const targetOperatorId = useSubDAG ? opsToViewResult[0] : undefined;

  let operatorsList: { operatorID: string; operatorType: string; [key: string]: any }[];
  let linksList: LogicalLink[];

  const getInputPortOrdinal = (operatorID: string, inputPortID: string): number => {
    const op = workflowState.getOperator(operatorID);
    if (!op) return 0;
    const idx = op.inputPorts.findIndex(port => port.portID === inputPortID);
    return idx >= 0 ? idx : 0;
  };

  const getOutputPortOrdinal = (operatorID: string, outputPortID: string): number => {
    const op = workflowState.getOperator(operatorID);
    if (!op) return 0;
    const idx = op.outputPorts.findIndex(port => port.portID === outputPortID);
    return idx >= 0 ? idx : 0;
  };

  if (targetOperatorId) {
    const subDAG = workflowState.getSubDAG(targetOperatorId);

    operatorsList = subDAG.operators.map(op => ({
      ...op.operatorProperties,
      operatorID: op.operatorID,
      operatorType: op.operatorType,
      inputPorts: op.inputPorts,
      outputPorts: op.outputPorts,
    }));

    linksList = subDAG.links.map(link => ({
      fromOpId: link.source.operatorID,
      fromPortId: { id: getOutputPortOrdinal(link.source.operatorID, link.source.portID), internal: false },
      toOpId: link.target.operatorID,
      toPortId: { id: getInputPortOrdinal(link.target.operatorID, link.target.portID), internal: false },
    }));
  } else {
    operatorsList = workflowState.getAllEnabledOperators().map(op => ({
      ...op.operatorProperties,
      operatorID: op.operatorID,
      operatorType: op.operatorType,
      inputPorts: op.inputPorts,
      outputPorts: op.outputPorts,
    }));

    linksList = workflowState.getAllLinks().map(link => ({
      fromOpId: link.source.operatorID,
      fromPortId: { id: getOutputPortOrdinal(link.source.operatorID, link.source.portID), internal: false },
      toOpId: link.target.operatorID,
      toPortId: { id: getInputPortOrdinal(link.target.operatorID, link.target.portID), internal: false },
    }));
  }

  let allOpsToView: string[];
  if (opsToViewResult && opsToViewResult.length > 0) {
    const operatorIds = new Set(operatorsList.map(op => op.operatorID));
    allOpsToView = opsToViewResult.filter(id => operatorIds.has(id));
  } else {
    allOpsToView = operatorsList
      .filter(op => !linksList.some(link => link.fromOpId === op.operatorID))
      .map(op => op.operatorID);
  }

  return {
    operators: operatorsList,
    links: linksList,
    opsToViewResult: allOpsToView,
  };
}

/** The execution service of the config's computing unit. */
export function executionEndpointFor(config: Pick<ExecutionConfig, "computingUnitId">): string {
  // In k8s each computing unit is a separate pod, so the endpoint varies per cuid.
  return env.EXECUTION_ENDPOINT_TEMPLATE
    ? env.EXECUTION_ENDPOINT_TEMPLATE.replace("{cuid}", String(config.computingUnitId ?? 0))
    : getBackendConfig().executionEndpoint;
}

/** The engine's endpoint for one background run: its status (GET) or stopping it (DELETE). */
export function backgroundJobUrl(config: ExecutionConfig, jobId: string): string {
  return `${executionEndpointFor(config)}/api/execution/background/${jobId}`;
}

/** The engine's endpoint that runs a plan for the config's workflow on its computing unit: sync ("run") or background. */
export function executionRunUrl(config: ExecutionConfig, mode: "run" | "background" = "run"): string {
  return `${executionEndpointFor(config)}/api/execution/${config.workflowId}/${config.computingUnitId ?? 0}/${mode}`;
}

/**
 * Asks the performance predictor to estimate `operatorId` of `logicalPlan` (as text, or as JSON with `json`). Its
 * sample runs are detached, so they neither stop nor are stopped by the agent's own runs.
 */
export async function requestEstimate(
  predictorEndpoint: string,
  config: ExecutionConfig,
  operatorId: string,
  logicalPlan: LogicalPlan,
  options: { json?: boolean; abortSignal?: AbortSignal } = {}
): Promise<string> {
  const response = await fetch(`${predictorEndpoint}/estimate`, {
    method: "POST",
    // The predictor runs its samples as this user, so it gets the user's token.
    headers: createAuthHeaders(config.userToken),
    body: JSON.stringify({
      operatorId,
      logicalPlan,
      runUrl: `${executionRunUrl(config)}?detached=true`,
      json: options.json ?? false,
    }),
    signal: options.abortSignal,
    timeout: false,
  });
  const text = await response.text();
  if (!response.ok) throw new Error(text.slice(0, 2000));
  return text;
}

/**
 * Puts a Limit of `rows` after every source operator of the plan, so a run reads only the first rows of
 * each source and every operator downstream, model steps included, sees only that sample. (A Limit only
 * drops rows once full; it does not stop its upstream, so the sources are where a sample must start.)
 */
export const SAMPLE_LIMIT_PREFIX = "Limit-operator-sample-";

export function limitSources(plan: LogicalPlan, rows: number): LogicalPlan {
  const hasInput = new Set(plan.links.map(link => link.toOpId));
  const operators: LogicalPlan["operators"] = [...plan.operators];
  const links: LogicalLink[] = [];
  for (const [index, link] of plan.links.entries()) {
    if (hasInput.has(link.fromOpId)) {
      links.push(link);
      continue;
    }
    const limitId = `${SAMPLE_LIMIT_PREFIX}${index}`;
    operators.push({ operatorID: limitId, operatorType: "Limit", limit: rows });
    links.push({ ...link, toOpId: limitId, toPortId: { id: 0, internal: false } });
    links.push({
      fromOpId: limitId,
      fromPortId: { id: 0, internal: false },
      toOpId: link.toOpId,
      toPortId: link.toPortId,
    });
  }
  return { ...plan, operators, links };
}

/** The engine's request for running `logicalPlan` with `settings`, for /run and /background alike. */
export function buildExecutionRequest(
  config: ExecutionConfig,
  logicalPlan: LogicalPlan,
  settings: WorkflowSettings,
  timeoutSeconds: number,
  executionName = "agent-execution"
) {
  // With reuse on, every operator may be read from an earlier run's stored result when it and its upstream have
  // not changed since, and the results of the operators worth keeping are stored (viewed) for that. Only the
  // requested operators are targets, so the engine skips a kept operator that a reused result makes unneeded.
  const targets = logicalPlan.opsToViewResult ?? [];
  const reusable = config.reuseResults ? logicalPlan.operators : [];
  const keep = reusable.filter(op => config.isReuseCandidate?.(op.operatorType)).map(op => op.operatorID);
  return {
    executionName,
    logicalPlan: {
      operators: logicalPlan.operators,
      links: logicalPlan.links,
      opsToViewResult: [...new Set([...targets, ...keep])],
      opsToReuseResult: reusable.map(op => op.operatorID),
    },
    targetOperatorIds: targets,
    workflowSettings: {
      dataTransferBatchSize: settings.dataTransferBatchSize,
      operatorSites: settings.operatorSites ?? {},
      operatorRequirements: settings.operatorRequirements ?? {},
      materializeSiteBoundaries: settings.materializeSiteBoundaries ?? false,
    },
    timeoutSeconds,
    maxOperatorResultCharLimit: config.maxOperatorResultCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCharLimit,
    maxOperatorResultCellCharLimit:
      config.maxOperatorResultCellCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCellCharLimit,
    ...(config.warehouseId !== undefined ? { warehouseId: config.warehouseId } : {}),
  };
}

export async function executeWorkflowHttp(
  config: ExecutionConfig,
  logicalPlan: LogicalPlan,
  settings: WorkflowSettings,
  options: ExecutionOptions = {}
): Promise<WorkflowExecutionSummary> {
  const url = executionRunUrl(config);
  const timeoutSeconds = config.executionTimeoutMs
    ? Math.ceil(config.executionTimeoutMs / 1000)
    : Math.ceil(DEFAULT_AGENT_SETTINGS.executionTimeoutMs / 1000);
  const request = buildExecutionRequest(config, logicalPlan, settings, timeoutSeconds, options.executionName);

  log.debug(
    {
      url,
      maxOperatorResultCharLimit: request.maxOperatorResultCharLimit,
      maxOperatorResultCellCharLimit: request.maxOperatorResultCellCharLimit,
    },
    "executing workflow"
  );

  try {
    const response = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${config.userToken}`,
      },
      body: JSON.stringify(request),
      signal: options.abortSignal,
      // Bun's fetch gives up after 300 s by default; the execution's own timeoutSeconds bounds it.
      timeout: false,
    });

    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(`Execution request failed: ${response.status} ${response.statusText} - ${errorText}`);
    }

    return adaptLegacySyncExecutionResult(await response.json());
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    log.error({ err: error }, "execution failed");
    return {
      state: WorkflowExecutionState.ERROR,
      operators: {},
      errors: [makeExecutionFailure(error instanceof Error ? error.message : "Unknown error", "")],
    };
  }
}

/**
 * Runs a plan like executeWorkflowHttp, but as an engine background job, so that aborting stops the run in the
 * engine too (a sync run keeps going when its caller goes away). On abort it cancels the job and returns the result
 * the engine reports for the killed run.
 */
/** One operator's progress in a running background run, as the engine reports it. */
export interface OperatorProgress {
  state: string;
  inputRows: number;
  outputRows: number;
}

export interface ExecutionOptions {
  abortSignal?: AbortSignal;
  executionName?: string;
  /** called with every operator's progress while a background run runs (a sync run reports none) */
  onProgress?: (progress: Record<string, OperatorProgress>) => void;
}

export async function executeWorkflowCancellable(
  config: ExecutionConfig,
  logicalPlan: LogicalPlan,
  settings: WorkflowSettings,
  options: ExecutionOptions = {}
): Promise<WorkflowExecutionSummary> {
  const { requestJson } = await import("../../api/execution-site-api");
  const timeoutSeconds = Math.ceil((config.executionTimeoutMs ?? DEFAULT_AGENT_SETTINGS.executionTimeoutMs) / 1000);
  const request = buildExecutionRequest(config, logicalPlan, settings, timeoutSeconds, options.executionName);
  type Status = { jobId: string; progress?: Record<string, OperatorProgress> | null; result?: unknown };
  // with a progress listener, poll every 2 s so the UI follows the run; without one, long polls are enough
  const wait = options.onProgress ? 2 : 20;
  try {
    let status = await requestJson<Status>(executionRunUrl(config, "background"), config.userToken, {
      method: "POST",
      body: JSON.stringify(request),
    });
    const url = backgroundJobUrl(config, status.jobId);
    let cancelled = false;
    const cancel = () => {
      if (cancelled) return;
      cancelled = true;
      void requestJson(url, config.userToken, { method: "DELETE" }).catch(() => undefined);
    };
    options.abortSignal?.addEventListener("abort", cancel, { once: true });
    if (options.abortSignal?.aborted) cancel();
    try {
      while (!status.result) {
        status = await requestJson<Status>(`${url}?waitSeconds=${wait}`, config.userToken);
        if (status.progress && !status.result) options.onProgress?.(status.progress);
      }
    } finally {
      options.abortSignal?.removeEventListener("abort", cancel);
    }
    return adaptLegacySyncExecutionResult(status.result);
  } catch (error) {
    log.error({ err: error }, "execution failed");
    return {
      state: WorkflowExecutionState.ERROR,
      operators: {},
      errors: [makeExecutionFailure(error instanceof Error ? error.message : "Unknown error", "")],
    };
  }
}

function formatExecutionError(
  operatorErrors?: ReadonlyArray<{ operatorId: string; error: string }>,
  generalErrors: ReadonlyArray<WorkflowFatalError> = []
): string {
  const lines: string[] = ["Execution failed due to the following error:"];

  const isCompilationError = (error: WorkflowFatalError) =>
    error.type.name === WorkflowFatalErrorType.COMPILATION_ERROR;
  const compilationErrors = generalErrors.filter(isCompilationError);
  const otherErrors = generalErrors.filter(error => !isCompilationError(error));

  if (compilationErrors.length > 0) {
    lines.push("Compilation error:");
    for (const error of compilationErrors) {
      lines.push(`  ${error.message}`);
    }
  }

  if (operatorErrors && operatorErrors.length > 0) {
    lines.push("Execution error:");
    for (const { operatorId, error } of operatorErrors) {
      lines.push(`  ${operatorId}: ${error}`);
    }
  }

  if (otherErrors.length > 0) {
    lines.push("Error:");
    for (const error of otherErrors) {
      lines.push(`  ${error.message}`);
    }
  }

  return lines.join("\n");
}

// What the engine reports when a node leaves a running execution, which is how a site's machine ending fails a run.
// TODO: ClusterListener knows which site left (it passes that to ExecutionSites.failed) but stops the run with this
// generic text; once it reports the site and its uptime, siteLossNote can go.
const NODE_LOST_ERROR = "fault tolerance is not enabled";
// Site runs are limited to whole hours; a loss after this long is most likely that limit.
const NEAR_HOUR_LIMIT_S = 50 * 60;

/** Explains a lost node on a run that used execution sites, whose usual cause is the site's per-run hour limit. */
export function siteLossNote(
  errors: ReadonlyArray<WorkflowFatalError> | undefined,
  settings: Pick<WorkflowSettings, "operatorSites" | "operatorRequirements">,
  wallSeconds: number
): string {
  const usedSites =
    Object.keys(settings.operatorSites ?? {}).length > 0 || Object.keys(settings.operatorRequirements ?? {}).length > 0;
  if (!usedSites || !errors?.some(e => e.message.includes(NODE_LOST_ERROR))) return "";
  const lost = `\nAn execution site's machine left the run after ${formatDuration(wallSeconds)}.`;
  if (wallSeconds >= NEAR_HOUR_LIMIT_S) {
    return (
      `${lost} The run likely outlasted the site's per-run hour limit (listExecutionSites shows it), when the ` +
      "machine is shut down; a run that needs longer than the limit fails on that site every time."
    );
  }
  // Site nodes running at the same time can drop each other from the cluster, which fails the run every time.
  if (new Set(Object.values(settings.operatorSites ?? {})).size > 1) {
    return (
      `${lost} This run used more than one execution site, and sites running at the same time can drop each ` +
      "other; put the operators on one site, or keep some on the default computing unit."
    );
  }
  return `${lost} That is well short of the per-run hour limit, so the machine failed or lost its connection; the same run may succeed if tried again.`;
}

function makeExecutionFailure(message: string, operatorId: string): WorkflowFatalError {
  const now = Date.now();
  return {
    type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
    timestamp: { seconds: Math.floor(now / 1000), nanos: (now % 1000) * 1_000_000 },
    message,
    details: "",
    operatorId,
    workerId: "",
  };
}

/** A run of the workflow up to an operator, ready to send: its plan, the settings it runs with, its sample Limits. */
export interface PreparedRun {
  logicalPlan: LogicalPlan;
  settings: WorkflowSettings;
  limitIds: string[];
  sampleRows?: number;
}

/**
 * The plan for running the workflow up to `operatorId`, on samples when `sampleRows` is set, or the reason it
 * cannot run (as an error result).
 */
export function prepareRun(
  workflowState: WorkflowState,
  operatorId: string,
  sampleRows?: number
): PreparedRun | { error: string } {
  let logicalPlan = buildLogicalPlan(workflowState, [operatorId]);
  let settings = workflowState.getSettings();
  let limitIds: string[] = [];
  if (sampleRows !== undefined) {
    logicalPlan = limitSources(logicalPlan, sampleRows);
    // The Limits are viewed too, so their counts give each source's full row count for projections.
    limitIds = logicalPlan.operators.map(op => op.operatorID).filter(id => id.startsWith(SAMPLE_LIMIT_PREFIX));
    logicalPlan = { ...logicalPlan, opsToViewResult: [...(logicalPlan.opsToViewResult ?? []), ...limitIds] };
    settings = { ...settings, operatorSites: {}, operatorRequirements: {} };
  }

  if (logicalPlan.operators.length === 0) {
    return { error: createErrorResult("Cannot execute: workflow has no operators.") };
  }

  // Only block on the target operator's validation errors; upstream issues will
  // surface as runtime errors that correctly identify the failing operator.
  const validationResult = validateWorkflow(workflowState);
  if (!validationResult.isValid) {
    const targetErrors = validationResult.errors[operatorId];
    if (targetErrors) {
      const lines = [`Operator ${operatorId}:`];
      for (const [field, message] of Object.entries(targetErrors)) {
        lines.push(`  - ${field}: ${message}`);
      }
      return { error: createErrorResult(lines.join("\n")) };
    }
  }
  return { logicalPlan, settings, limitIds, sampleRows };
}

/** The engine's result with the run's own facts added to each operator's stats, and the sample Limits removed. */
export function summarizeRun(
  rawResult: WorkflowExecutionSummary,
  run: PreparedRun,
  wallSeconds: number
): WorkflowExecutionSummary {
  const { settings, limitIds, sampleRows } = run;
  const reused = Object.entries(rawResult.operators)
    .filter(([, info]) => info.runStats?.reused)
    .map(([opId]) => opId);
  // Rows the sources hold in all, and rows the sample let through: the ratio scales a sample to the full input.
  const limits = limitIds.map(id => rawResult.operators[id]?.runStats).filter(stats => stats !== undefined);
  const sourceRows = limits.length ? limits.reduce((sum, s) => sum + (s.inputTuples ?? 0), 0) : undefined;
  const sampledSourceRows = limits.length
    ? limitIds.reduce((sum, id) => sum + (rawResult.operators[id]?.resultSummary?.totalTuplesCount ?? 0), 0)
    : undefined;
  return {
    ...rawResult,
    operators: Object.fromEntries(
      Object.entries(rawResult.operators)
        .filter(([opId]) => !limitIds.includes(opId))
        .map(([opId, info]) => [
          opId,
          {
            ...info,
            runStats: {
              ...info.runStats,
              wallSeconds,
              site: settings.operatorSites?.[opId],
              siteFromRequirement: !settings.operatorSites?.[opId] && !!settings.operatorRequirements?.[opId],
              sampleRows,
              sourceRows,
              sampledSourceRows,
              reusedOperators: reused.length ? reused : undefined,
            },
          },
        ])
    ),
  };
}

/** What the agent is told about a finished run of the workflow up to `operatorId`. */
export function formatRunOutcome(
  result: WorkflowExecutionSummary,
  operatorId: string,
  settings: WorkflowSettings,
  wallSeconds: number,
  config: ExecutionConfig,
  onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void
): string {
  if (result.state !== WorkflowExecutionState.COMPLETED) {
    const operatorErrors =
      result.state === WorkflowExecutionState.FAILED
        ? Object.entries(result.operators)
            .map(([opId, op]) => ({ operatorId: opId, error: getOperatorErrorText(op) }))
            .filter(({ error }) => error)
        : undefined;

    const generalErrors =
      result.state === WorkflowExecutionState.KILLED
        ? [makeExecutionFailure("Workflow execution was killed (timeout).", "")]
        : result.errors;

    const errorText =
      formatExecutionError(operatorErrors, generalErrors) + siteLossNote(generalErrors, settings, wallSeconds);

    if (onResult) {
      const errorInfo: OperatorExecutionSummary = {
        state: OperatorState.FAILED,
        errorMessages: [makeExecutionFailure(errorText, operatorId)],
      };
      onResult(operatorId, errorInfo);
    }

    return createErrorResult(errorText);
  }

  const opInfo = result.operators[operatorId];
  if (!opInfo) {
    return createErrorResult(
      formatExecutionError(undefined, [makeExecutionFailure(`No result found for operator: ${operatorId}`, "")])
    );
  }

  const opError = getOperatorErrorText(opInfo);
  if (opError) {
    onResult?.(operatorId, opInfo);
    return createErrorResult(formatExecutionError([{ operatorId, error: opError }]));
  }

  // Without a materialized result there is nothing to show; return before caching.
  if (!opInfo.resultSummary) {
    return "(no result data)";
  }

  // Notify for every operator in the execution so upstream stats are also stored.
  if (onResult) {
    for (const [opId, info] of Object.entries(result.operators)) {
      if (info && !getOperatorErrorText(info)) {
        onResult(opId, info);
      }
    }
  }

  // Safety-net: TSV serialization may add padding beyond backend's raw-record budget.
  const charLimit = config.maxOperatorResultCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCharLimit;
  return formatOperatorOutput(operatorId, opInfo, charLimit);
}

/** What the agent is told about a run of `run` up to `operatorId` that took wallSeconds. */
export function finishRun(
  rawResult: WorkflowExecutionSummary,
  run: PreparedRun,
  operatorId: string,
  wallSeconds: number,
  config: ExecutionConfig,
  onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void
): string {
  return formatRunOutcome(
    summarizeRun(rawResult, run, wallSeconds),
    operatorId,
    run.settings,
    wallSeconds,
    config,
    onResult
  );
}

export async function executeOperatorAndFormat(
  workflowState: WorkflowState,
  config: ExecutionConfig,
  operatorId: string,
  options: {
    abortSignal?: AbortSignal;
    onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void;
    // Run on only the first `sampleRows` rows of each source, on the default computing unit, so a
    // check run does not wait on a slow operator or rent a machine.
    sampleRows?: number;
  } = {}
): Promise<string> {
  if (config.runFullInBackground && options.sampleRows === undefined) {
    // One at a time per workflow, like sync runs, so parallel calls do not share the machine.
    const release = await getWorkflowMutex(config.workflowId).acquire();
    try {
      return await config.runFullInBackground(operatorId, options.abortSignal);
    } finally {
      release();
    }
  }
  const prepared = prepareRun(workflowState, operatorId, options.sampleRows);
  if ("error" in prepared) return prepared.error;
  // Placing may take minutes (an estimate); it runs detached, so it does not hold the workflow's other runs.
  const run =
    config.placeFullRun && options.sampleRows === undefined
      ? { ...prepared, settings: await config.placeFullRun(operatorId, prepared.settings) }
      : prepared;

  // Serialize executions per workflow to avoid ConcurrentModificationException on the backend.
  const release = await getWorkflowMutex(config.workflowId).acquire();
  try {
    const started = Date.now();
    const rawResult = await executeWorkflowHttp(config, run.logicalPlan, run.settings, {
      abortSignal: options.abortSignal,
    });
    return finishRun(rawResult, run, operatorId, (Date.now() - started) / 1000, config, options.onResult);
  } catch (error: any) {
    if (error.name === "AbortError") {
      throw error;
    }
    return createErrorResult(`Execution failed: ${error.message || String(error)}`);
  } finally {
    release();
  }
}

export function createExecuteOperatorTool(
  workflowState: WorkflowState,
  getConfig: () => ExecutionConfig,
  onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void
) {
  return tool({
    description:
      "Execute the workflow up to the specified operator, on the execution sites assigned to operators, and get " +
      "that operator's result. The result (if the run succeeded) includes the shape of the output " +
      "table and its records, how long the run took end to end (including any machine start-up), and how long the " +
      "operator spent processing. Because it processes the whole input, it can take as long as the workflow itself, " +
      "and the times it reports are the operator's real cost. A run on an execution site fails if it outlasts that " +
      "site's per-run hour limit.",
    inputSchema: z.object({
      operatorId: z.string().describe("The operator ID to view result for."),
    }),
    execute: async (args: { operatorId: string }, options: { abortSignal?: AbortSignal }) => {
      const config = getConfig();
      return await executeOperatorAndFormat(workflowState, config, args.operatorId, { ...options, onResult });
    },
  });
}

/**
 * A PARIS-style performance predictor as a tool: the predictor service runs the operator on two small
 * samples on the default computing unit (its fingerprint), then predicts, from a model trained offline on
 * benchmark workloads, how long the operator's full input would take and cost on each machine type.
 */
export function createEstimateOperatorPerformanceTool(
  workflowState: WorkflowState,
  getConfig: () => ExecutionConfig,
  predictorEndpoint: string
) {
  return tool({
    description:
      "Estimate how long an operator would take, and what it would cost, on the default computing unit and on " +
      "each execution site in the profiled machine families, for the rows it receives in this workflow. It first " +
      "runs the operator on two small samples on the default computing unit (a minute or more for slow " +
      "operators) and on one sample on a reference GPU machine (5 to 10 minutes including its start-up, and " +
      "about $0.10 of the budget), then uses a model trained offline on benchmark ML workloads. Estimates are " +
      "for the operator's current code; for code outside the model's training data it says so and gives only " +
      "the two measured references.",
    inputSchema: z.object({
      operatorId: z.string().describe("ID of the operator to estimate."),
    }),
    execute: async (args: { operatorId: string }, options: { abortSignal?: AbortSignal }) => {
      if (!workflowState.getOperator(args.operatorId)) {
        return createErrorResult(`Operator ${args.operatorId} not found`);
      }
      try {
        return await requestEstimate(
          predictorEndpoint,
          getConfig(),
          args.operatorId,
          buildLogicalPlan(workflowState, [args.operatorId]),
          { abortSignal: options.abortSignal }
        );
      } catch (error: any) {
        if (error.name === "AbortError") throw error;
        return createErrorResult(`Estimate failed: ${error.message || String(error)}`);
      }
    },
  });
}
