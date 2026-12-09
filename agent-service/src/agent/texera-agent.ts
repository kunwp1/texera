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

import { generateText, type ModelMessage, type LanguageModel } from "ai";
import { Subscription } from "rxjs";
import { debounceTime } from "rxjs/operators";
import { WorkflowState } from "./workflow-state";
import { WorkflowSystemMetadata } from "./util/workflow-system-metadata";
import { WorkflowResultState } from "./workflow-result-state";
import { formatOperatorResult } from "./tools/result-formatting";
import type { AgentSettings, ExecutionPolicy, ReActStep, SpeculationMode, TokenUsage, UserInfo } from "../types/agent";
import { Speculator, withNextEdits } from "./tools/speculation";
import {
  AgentState as AgentStateEnum,
  DEFAULT_AGENT_SETTINGS,
  OperatorResultSerializationMode,
  INITIAL_STEP_ID,
} from "../types/agent";
import { buildSystemPrompt } from "./prompts";
import {
  createAddOperatorTool,
  createModifyOperatorTool,
  createDeleteOperatorTool,
  TOOL_NAME_ADD_OPERATOR,
  TOOL_NAME_MODIFY_OPERATOR,
  TOOL_NAME_DELETE_OPERATOR,
  type ToolContext,
} from "./tools/workflow-crud-tools";
import {
  createEstimateOperatorPerformanceTool,
  createExecuteOperatorTool,
  executeOperatorAndFormat,
  TOOL_NAME_ESTIMATE_OPERATOR_PERFORMANCE,
  TOOL_NAME_EXECUTE_OPERATOR,
  type ExecutionConfig,
} from "./tools/workflow-execution-tools";
import {
  createListExecutionSitesTool,
  createSetOperatorExecutionSiteTool,
  createSetOperatorRequirementsTool,
  TOOL_NAME_LIST_EXECUTION_SITES,
  TOOL_NAME_SET_OPERATOR_REQUIREMENTS,
  TOOL_NAME_SET_OPERATOR_EXECUTION_SITE,
} from "./tools/execution-site-tools";
import { assembleContext } from "./util/context-utils";
import { compileWorkflowAsync, type WorkflowCompilationResponse } from "../api/compile-api";
import { createLogger } from "../logger";
import { env } from "../config/env";
import type { Logger } from "pino";
import { getOperatorErrorText, isErrorResult } from "./tools/tools-utility";
import { CertifyState } from "./certify/certify-state";
import { Placer } from "./tools/placement";
import { TOOL_NAME_AUDIT_INTENT, createAuditIntentTool } from "./tools/intent-audit";
import { TOOL_NAME_DISTILL_OPERATOR, createDistillOperatorTool } from "./tools/distill-operator";
import { TOOL_NAME_SCALE_OUT_OPERATOR, createScaleOutOperatorTool } from "./tools/scale-out-operator";
import { CheckedOffload } from "./checked-offload/admission";
import {
  CHECKED_OFFLOAD_PROMPT_SECTION,
  TOOL_NAME_PROPOSE_OFFLOAD_EDIT,
  createProposeOffloadEditTool,
} from "./checked-offload/tool";
import { SPLIT_PROMPT_SECTION, TOOL_NAME_SPLIT_OPERATOR, createSplitOperatorTool } from "./tools/split-operator";
import type { OperatorExecutionSummary, OperatorRunStats } from "../types/execution";
import {
  BackgroundRuns,
  createCheckBackgroundRunTool,
  createRunInBackgroundTool,
  TOOL_NAME_CHECK_BACKGROUND_RUN,
  TOOL_NAME_RUN_IN_BACKGROUND,
} from "./tools/background-run-tools";

// Operator groups whose results are worth storing for reuse: user code and models, the slow steps.
const REUSE_CANDIDATE_GROUPS = new Set([
  "User-defined Functions",
  "Python",
  "R",
  "Java",
  "Hugging Face",
  "Machine Learning",
  "Machine Learning General",
  "Sklearn",
  "Sklearn Training",
  "Advanced Sklearn",
]);
import {
  createAcceptAsOriginalTool,
  createCompareWithOriginalTool,
  createSetBriefTool,
  createSetOutputRequirementTool,
  TOOL_NAME_ACCEPT_AS_ORIGINAL,
  TOOL_NAME_COMPARE_WITH_ORIGINAL,
  TOOL_NAME_SET_BRIEF,
  TOOL_NAME_SET_OUTPUT_REQUIREMENT,
} from "./certify/certify-tools";

const PERSIST_DEBOUNCE_MS = 500;

export interface TexeraAgentConfig {
  model: LanguageModel;
  // Builds another model by name, e.g. the intent auditor's (settings.intentAuditModel).
  createModel?: (modelType: string) => LanguageModel;
  modelType: string;
  agentId: string;
  agentName?: string;
  systemPrompt?: string;
  /** JWT of the user the agent acts for, sent on backend calls that are not tied to a workflow. */
  userToken?: string;
}

export interface AgentMessageResult {
  response: string;
  messages: ModelMessage[];
  usage: TokenUsage;
  stopped: boolean;
  error?: string;
}

type ReActStepCallback = (step: ReActStep) => void;

/**
 * What the agent says when the step limit ends a turn. Such a turn stops on a tool call, with no
 * closing answer from the model, so without this the chat would only go quiet.
 */
function stepLimitNotice(maxSteps: number): string {
  const limit = maxSteps === 1 ? "1 step" : `${maxSteps} steps`;
  return (
    `I stopped because I reached the limit of ${limit} for one message, so the task may be unfinished. ` +
    "Send another message to continue, or raise the limit in the agent's settings."
  );
}

/**
 * A single Texera agent instance.
 *
 * Owns the conversation (ReAct step tree with HEAD tracking), the
 * workflow being edited (`WorkflowState`), cached operator execution results
 * (`WorkflowResultState`), and the tool surface exposed to the LLM. Each call
 * to `sendMessage` drives one multi-step generation via the Vercel AI SDK,
 * streaming step updates to subscribed clients.
 */
export class TexeraAgent {
  readonly agentId: string;
  readonly agentName: string;
  readonly modelType: string;
  readonly createdAt: Date;

  private state: AgentStateEnum = AgentStateEnum.AVAILABLE;
  private workflowState: WorkflowState;
  private metadataStore: WorkflowSystemMetadata;
  private head: string = INITIAL_STEP_ID;
  private stepsById: Map<string, ReActStep> = new Map();
  private stepCounter = 0;
  private workflowResultState: WorkflowResultState;
  // Brief, original versions, output requirements and comparisons ("certify as you build").
  private certifyState: CertifyState;
  private checkedOffload: CheckedOffload;
  // Chooses where full runs' heaviest operators go; keeps its estimates across turns.
  private placer: Placer;
  // Runs started with runInBackground; they outlive the turn that started them.
  private backgroundRuns: BackgroundRuns;
  // Starts full runs of the heaviest operator before the agent asks (settings.speculation).
  private speculator: Speculator;
  // Each operator's stats from its last run that computed it (not one that read a stored result), for placement.
  private computedStats = new Map<string, OperatorRunStats>();

  private clients: Set<any> = new Set();

  private model: LanguageModel;
  private createModel?: (modelType: string) => LanguageModel;
  private readonly userToken?: string;
  private systemPrompt: string;
  private settings: AgentSettings;

  private reActStepsByMessageId: Map<string, ReActStep[]> = new Map();

  private currentMessageId: string | undefined = undefined;

  private delegateConfig?: {
    userToken: string;
    userInfo?: UserInfo;
    workflowId: number;
    workflowName?: string;
    computingUnitId?: number;
    warehouseId?: number;
  };

  private stepCallback: ReActStepCallback | null = null;

  private messageCounter = 0;

  private tools: Record<string, any>;

  private abortController: AbortController | null = null;

  private workflowChangeSubscription: Subscription | null = null;

  private log: Logger;

  constructor(config: TexeraAgentConfig) {
    this.agentId = config.agentId;
    this.agentName = config.agentName || `Agent-${config.agentId}`;
    this.modelType = config.modelType;
    this.createdAt = new Date();
    this.model = config.model;
    this.createModel = config.createModel;
    this.userToken = config.userToken;
    this.systemPrompt = config.systemPrompt || "";
    this.log = createLogger("TexeraAgent", { agentId: this.agentId });

    this.workflowState = new WorkflowState();
    this.metadataStore = WorkflowSystemMetadata.getInstance();
    this.workflowResultState = new WorkflowResultState(() => this.getAncestorPath());
    this.certifyState = new CertifyState(this.workflowState, this.metadataStore);
    this.checkedOffload = new CheckedOffload(this.workflowState, () => this.buildExecutionConfig());
    this.workflowState.onlyEngineRents = !!env.CHECKED_OFFLOAD;
    if (env.CHECKED_OFFLOAD)
      this.workflowState.editGuard = (id, props, change) => this.checkedOffload.guardEdit(id, props, change);
    const getConfig = () => this.buildExecutionConfig()!;
    this.placer = new Placer({
      workflowState: this.workflowState,
      getConfig,
      predictorEndpoint: env.PERFORMANCE_PREDICTOR_ENDPOINT,
      lastRunStats: opId => this.computedStats.get(opId),
    });
    this.backgroundRuns = new BackgroundRuns({
      workflowState: this.workflowState,
      getConfig,
      placer: this.placer,
      onResult: (opId, operatorInfo) => this.recordResult(opId, operatorInfo),
    });
    this.speculator = new Speculator({
      workflowState: this.workflowState,
      runs: this.backgroundRuns,
      placer: this.placer,
      // Only fixed-rules-background full runs wait for a speculative run (runFull); elsewhere one would run twice.
      mode: () => (this.settings.executionPolicy === "fixed-rules-background" ? this.settings.speculation : "off"),
    });

    const initialStep: ReActStep = {
      id: INITIAL_STEP_ID,
      messageId: "initial",
      stepId: -1,
      timestamp: Date.now(),
      role: "user",
      content: "",
      isBegin: true,
      isEnd: true,
      parentId: undefined,
    };
    this.stepsById.set(INITIAL_STEP_ID, initialStep);

    this.settings = {
      ...DEFAULT_AGENT_SETTINGS,
      systemPrompt: this.systemPrompt,
    };

    this.tools = this.createTools();
  }

  async initialize(): Promise<void> {
    try {
      if (!this.metadataStore.isInitialized()) {
        await this.metadataStore.initializeFromBackend();
      }

      this.rebuildSystemPrompt();

      this.tools = this.createTools();
      this.log.info({ operatorCount: this.metadataStore.getOperatorCount() }, "agent initialized");
    } catch (error) {
      this.log.error({ err: error }, "failed to initialize metadata");
    }
  }

  /** Records an operator's result for the current step, and its stats if the run computed it. */
  private recordResult(operatorId: string, operatorInfo: OperatorExecutionSummary): void {
    this.workflowResultState.set(operatorId, this.head, operatorInfo);
    const stats = operatorInfo.runStats;
    if (stats?.processingTimeMs && !stats.reused) this.computedStats.set(operatorId, stats);
  }

  private rebuildSystemPrompt(): void {
    const prompt = buildSystemPrompt(this.metadataStore, this.settings.allowedOperatorTypes);
    // The baseline agent (splitOperator turned off in its tool settings) gets no split guidance either.
    const split = this.delegateConfig && !this.settings.disabledTools.has(TOOL_NAME_SPLIT_OPERATOR);
    const base = !this.delegateConfig
      ? prompt
      : env.CHECKED_OFFLOAD
        ? `${prompt}\n\n${CHECKED_OFFLOAD_PROMPT_SECTION}`
        : split
          ? `${prompt}\n\n${SPLIT_PROMPT_SECTION}`
          : prompt;
    this.systemPrompt = this.settings.extraInstructions ? `${base}\n\n${this.settings.extraInstructions}` : base;
    this.settings.systemPrompt = this.systemPrompt;
  }

  private buildExecutionConfig(): ExecutionConfig | undefined {
    if (!this.delegateConfig) return undefined;
    return {
      userToken: this.delegateConfig.userToken,
      workflowId: this.delegateConfig.workflowId,
      computingUnitId: this.delegateConfig.computingUnitId,
      warehouseId: this.delegateConfig.warehouseId,
      maxOperatorResultCharLimit: this.settings.maxOperatorResultCharLimit,
      maxOperatorResultCellCharLimit: this.settings.maxOperatorResultCellCharLimit,
      executionTimeoutMs: this.settings.executionTimeoutMs,
      reuseResults: this.settings.reuseResults,
      isReuseCandidate: type =>
        REUSE_CANDIDATE_GROUPS.has(this.metadataStore.getAdditionalMetadata(type)?.operatorGroupName),
      // The fixed rule: every full run puts its heaviest operator where the predictor says is fastest, either
      // as a sync run or (fixed-rules-background) on the background lane.
      runFullInBackground:
        this.settings.executionPolicy === "fixed-rules-background"
          ? // A full run reads the results of current speculative runs of its upstream, waiting for them.
            (operatorId, abortSignal) => this.speculator.runFull(operatorId, abortSignal)
          : undefined,
      placeFullRun:
        this.settings.executionPolicy === "fixed-rules"
          ? (operatorId, settings) =>
              this.placer.placeFullRun(operatorId, settings, this.settings.executionTimeoutMs / 1000)
          : undefined,
    };
  }

  private createTools(): Record<string, any> {
    const operatorSchemas = new Map<string, any>();
    for (const type of Object.keys(this.metadataStore.getAllOperatorTypes())) {
      const jsonSchema = this.metadataStore.getSchema(type);
      const additionalMetadata = this.metadataStore.getAdditionalMetadata(type);
      if (jsonSchema) {
        operatorSchemas.set(type, { jsonSchema, additionalMetadata });
      }
    }

    const getExecutionConfig = this.delegateConfig ? () => this.buildExecutionConfig()! : undefined;

    const context: ToolContext = {
      metadataStore: this.metadataStore,
      settings: {
        maxOperatorResultCharLimit: this.settings.maxOperatorResultCharLimit,
        toolTimeoutMs: this.settings.toolTimeoutMs,
        executionTimeoutMs: this.settings.executionTimeoutMs,
      },
    };

    const tools: Record<string, any> = {
      [TOOL_NAME_DELETE_OPERATOR]: createDeleteOperatorTool(this.workflowState, context),
      [TOOL_NAME_ADD_OPERATOR]: createAddOperatorTool(this.workflowState, operatorSchemas, context),
      [TOOL_NAME_MODIFY_OPERATOR]: createModifyOperatorTool(this.workflowState, context),
    };
    if (this.settings.askNextEdits) {
      for (const name of [TOOL_NAME_DELETE_OPERATOR, TOOL_NAME_ADD_OPERATOR, TOOL_NAME_MODIFY_OPERATOR]) {
        tools[name] = withNextEdits(tools[name], ids => this.speculator.noteNextEdits(ids));
      }
    }

    // The certify-as-you-build tools are parked (see agent/certify): only on when the environment asks.
    const certify = env.CERTIFY_TOOLS && getExecutionConfig;
    if (certify) {
      tools[TOOL_NAME_SET_OUTPUT_REQUIREMENT] = createSetOutputRequirementTool(this.certifyState, this.workflowState);
      tools[TOOL_NAME_ACCEPT_AS_ORIGINAL] = createAcceptAsOriginalTool(this.certifyState, this.workflowState);
      tools[TOOL_NAME_SET_BRIEF] = createSetBriefTool(this.certifyState, getExecutionConfig);
      tools[TOOL_NAME_COMPARE_WITH_ORIGINAL] = createCompareWithOriginalTool(
        this.workflowState,
        this.metadataStore,
        this.certifyState,
        getExecutionConfig
      );
    }

    if (getExecutionConfig && this.settings.intentAudit) {
      tools[TOOL_NAME_AUDIT_INTENT] = createAuditIntentTool({
        workflowState: this.workflowState,
        getConfig: getExecutionConfig,
        auditor: () => {
          const configured = this.settings.intentAuditModel;
          if (configured && this.createModel) return { model: this.createModel(configured) };
          return {
            model: this.model,
            note: configured
              ? `The auditor model ${configured} is not available here, so the agent's own model judged the rows.`
              : undefined,
          };
        },
      });
    }

    if (getExecutionConfig && this.settings.distillSite) {
      tools[TOOL_NAME_DISTILL_OPERATOR] = createDistillOperatorTool({
        workflowState: this.workflowState,
        getConfig: getExecutionConfig,
        auditor: () => ({
          model:
            this.settings.intentAuditModel && this.createModel
              ? this.createModel(this.settings.intentAuditModel)
              : this.model,
        }),
        defaultSite: () => this.settings.distillSite || undefined,
      });
    }

    if (getExecutionConfig && env.SCALE_OUT_CLOUD) {
      tools[TOOL_NAME_SCALE_OUT_OPERATOR] = createScaleOutOperatorTool({
        workflowState: this.workflowState,
        getConfig: getExecutionConfig,
        model: this.model,
        cloud: env.SCALE_OUT_CLOUD,
      });
    }

    if (getExecutionConfig && env.CHECKED_OFFLOAD)
      tools[TOOL_NAME_PROPOSE_OFFLOAD_EDIT] = createProposeOffloadEditTool(this.checkedOffload);
    if (getExecutionConfig) {
      if (!env.CHECKED_OFFLOAD)
        tools[TOOL_NAME_SPLIT_OPERATOR] = createSplitOperatorTool({
          workflowState: this.workflowState,
          getConfig: getExecutionConfig,
          isEnabled: () => !this.settings.disabledTools.has(TOOL_NAME_SPLIT_OPERATOR),
        });
      tools[TOOL_NAME_LIST_EXECUTION_SITES] = createListExecutionSitesTool(this.workflowState, getExecutionConfig);
      // With checked offload, the only way onto a rented machine is an edit the engine checks and gates
      if (!env.CHECKED_OFFLOAD) {
        tools[TOOL_NAME_SET_OPERATOR_EXECUTION_SITE] = createSetOperatorExecutionSiteTool(
          this.workflowState,
          getExecutionConfig
        );
        tools[TOOL_NAME_SET_OPERATOR_REQUIREMENTS] = createSetOperatorRequirementsTool(
          this.workflowState,
          getExecutionConfig
        );
      }
      if (env.PERFORMANCE_PREDICTOR_ENDPOINT) {
        tools[TOOL_NAME_ESTIMATE_OPERATOR_PERFORMANCE] = createEstimateOperatorPerformanceTool(
          this.workflowState,
          getExecutionConfig,
          env.PERFORMANCE_PREDICTOR_ENDPOINT
        );
      }
      tools[TOOL_NAME_RUN_IN_BACKGROUND] = createRunInBackgroundTool(
        this.backgroundRuns,
        this.workflowState,
        getExecutionConfig
      );
      tools[TOOL_NAME_CHECK_BACKGROUND_RUN] = createCheckBackgroundRunTool(this.backgroundRuns);
      tools[TOOL_NAME_EXECUTE_OPERATOR] = createExecuteOperatorTool(
        this.workflowState,
        getExecutionConfig,
        (opId, operatorInfo) => {
          this.recordResult(opId, operatorInfo);
        }
      );
    }

    return tools;
  }

  /** The tools the model may call: every tool except those in `settings.disabledTools`. */
  private getEnabledTools(): Record<string, any> {
    return Object.fromEntries(Object.entries(this.tools).filter(([name]) => !this.settings.disabledTools.has(name)));
  }

  getState(): AgentStateEnum {
    return this.state;
  }

  getWorkflowState(): WorkflowState {
    return this.workflowState;
  }

  getMetadataStore(): WorkflowSystemMetadata {
    return this.metadataStore;
  }

  getHead(): string {
    return this.head;
  }

  getAncestorPath(stepId?: string): string[] {
    const target = stepId ?? this.head;
    const chain: string[] = [];
    let current: string | undefined = target;
    while (current) {
      chain.unshift(current);
      current = this.stepsById.get(current)?.parentId;
    }
    return chain;
  }

  getWorkflowResultState(): WorkflowResultState {
    return this.workflowResultState;
  }

  getCertifyState(): CertifyState {
    return this.certifyState;
  }

  getCheckedOffload(): CheckedOffload {
    return this.checkedOffload;
  }

  getClients(): Set<any> {
    return this.clients;
  }

  addClient(ws: any): void {
    this.clients.add(ws);
  }

  removeClient(ws: any): void {
    this.clients.delete(ws);
  }

  getReActSteps(): ReActStep[] {
    const all: ReActStep[] = [];
    for (const steps of this.reActStepsByMessageId.values()) {
      all.push(...steps);
    }
    return all;
  }

  getVisibleReActSteps(): ReActStep[] {
    const path = this.getAncestorPath();
    return path
      .filter(id => id !== INITIAL_STEP_ID)
      .map(id => this.stepsById.get(id)!)
      .filter(Boolean);
  }

  getAllSteps(): ReActStep[] {
    return Array.from(this.stepsById.values()).filter(s => s.id !== INITIAL_STEP_ID);
  }

  setStepCallback(callback: ReActStepCallback | null): void {
    this.stepCallback = callback;
  }

  private generateStepId(): string {
    return `step-${this.agentId}-${++this.stepCounter}-${Date.now()}`;
  }

  private addStep(step: ReActStep): void {
    let steps = this.reActStepsByMessageId.get(step.messageId);
    if (!steps) {
      steps = [];
      this.reActStepsByMessageId.set(step.messageId, steps);
    }
    steps.push(step);
    this.stepsById.set(step.id, step);
    if (this.stepCallback) {
      this.stepCallback(step);
    }
  }

  getSystemInfo(): {
    systemPrompt: string;
    tools: Array<{ name: string; description: string; inputSchema: any; enabled: boolean }>;
  } {
    const toolsInfo = Object.entries(this.tools).map(([name, toolDef]) => {
      const description = toolDef.description || "";
      const inputSchema = toolDef.parameters || {};
      const enabled = !this.settings.disabledTools.has(name);

      return {
        name,
        description,
        inputSchema,
        enabled,
      };
    });

    return {
      systemPrompt: this.systemPrompt,
      tools: toolsInfo,
    };
  }

  getSettings(): AgentSettings {
    return { ...this.settings };
  }

  updateSettings(updates: {
    maxOperatorResultCharLimit?: number;
    maxOperatorResultCellCharLimit?: number;
    operatorResultSerializationMode?: OperatorResultSerializationMode;
    toolTimeoutMs?: number;
    executionTimeoutMs?: number;
    disabledTools?: Set<string>;
    maxSteps?: number;
    postEditSampleRows?: number;
    reuseResults?: boolean;
    executionPolicy?: ExecutionPolicy;
    speculation?: SpeculationMode;
    askNextEdits?: boolean;
    intentAudit?: boolean;
    intentAuditModel?: string;
    distillSite?: string;
    extraInstructions?: string;
    allowedOperatorTypes?: string[];
  }): void {
    let promptNeedsRebuild = false;

    if (updates.maxOperatorResultCharLimit !== undefined) {
      this.settings.maxOperatorResultCharLimit = updates.maxOperatorResultCharLimit;
    }
    if (updates.maxOperatorResultCellCharLimit !== undefined) {
      this.settings.maxOperatorResultCellCharLimit = updates.maxOperatorResultCellCharLimit;
    }
    if (updates.operatorResultSerializationMode !== undefined) {
      this.settings.operatorResultSerializationMode = updates.operatorResultSerializationMode;
    }
    if (updates.toolTimeoutMs !== undefined) {
      this.settings.toolTimeoutMs = updates.toolTimeoutMs;
    }
    if (updates.executionTimeoutMs !== undefined) {
      this.settings.executionTimeoutMs = updates.executionTimeoutMs;
    }
    if (updates.disabledTools !== undefined) {
      this.settings.disabledTools = updates.disabledTools;
      promptNeedsRebuild = true;
    }
    if (updates.maxSteps !== undefined) {
      this.settings.maxSteps = Math.max(1, Math.trunc(updates.maxSteps));
    }
    if (updates.postEditSampleRows !== undefined) {
      this.settings.postEditSampleRows = Math.max(0, Math.trunc(updates.postEditSampleRows));
    }
    if (updates.reuseResults !== undefined) {
      this.settings.reuseResults = updates.reuseResults;
    }
    if (updates.executionPolicy !== undefined) {
      this.settings.executionPolicy = updates.executionPolicy;
    }
    if (updates.speculation !== undefined) {
      this.settings.speculation = updates.speculation;
    }
    if (updates.askNextEdits !== undefined) {
      this.settings.askNextEdits = updates.askNextEdits;
    }
    if (updates.intentAudit !== undefined) {
      this.settings.intentAudit = updates.intentAudit;
    }
    if (updates.intentAuditModel !== undefined) {
      this.settings.intentAuditModel = updates.intentAuditModel;
    }
    if (updates.distillSite !== undefined) {
      this.settings.distillSite = updates.distillSite;
    }
    if (updates.extraInstructions !== undefined && updates.extraInstructions !== this.settings.extraInstructions) {
      this.settings.extraInstructions = updates.extraInstructions;
      promptNeedsRebuild = true;
    }
    if (updates.allowedOperatorTypes !== undefined) {
      this.settings.allowedOperatorTypes = updates.allowedOperatorTypes;
      promptNeedsRebuild = true;
    }

    if (promptNeedsRebuild) {
      this.rebuildSystemPrompt();
    }

    this.tools = this.createTools();
    this.log.info(
      {
        maxOperatorResultCharLimit: this.settings.maxOperatorResultCharLimit,
        maxOperatorResultCellCharLimit: this.settings.maxOperatorResultCellCharLimit,
      },
      "settings updated"
    );
  }

  async refreshWorkflowFromBackend(): Promise<void> {
    // HEAD at a real step means the workflow is determined by that step's snapshot;
    // only reload from backend when HEAD is the initial sentinel.
    if (this.head !== INITIAL_STEP_ID) {
      return;
    }

    if (!this.delegateConfig?.workflowId || !this.delegateConfig?.userToken) {
      return;
    }

    try {
      const { retrieveWorkflow } = await import("../api/workflow-api");
      const workflow = await retrieveWorkflow(this.delegateConfig.userToken, this.delegateConfig.workflowId);
      this.workflowState.setWorkflowContent(workflow.content);
      this.log.debug({ workflowId: this.delegateConfig.workflowId }, "refreshed workflow from backend");
    } catch (error) {
      this.log.warn({ err: error }, "failed to refresh workflow from backend");
    }
  }

  setDelegateConfig(config: {
    userToken: string;
    userInfo?: UserInfo;
    workflowId: number;
    workflowName?: string;
    computingUnitId?: number;
    warehouseId?: number;
  }): void {
    this.delegateConfig = config;

    this.tools = this.createTools();

    this.setupWorkflowChangeHandlers();
  }

  /**
   * Point the delegate at the warehouse the workspace has selected now. The rest
   * of the config is fixed at creation; this one travels per prompt because the
   * user can pick (or first load) a warehouse after the agent exists (#7751).
   */
  setDelegateWarehouse(warehouseId: number | undefined): void {
    if (!this.delegateConfig || this.delegateConfig.warehouseId === warehouseId) {
      return;
    }
    this.delegateConfig = { ...this.delegateConfig, warehouseId };
  }

  getDelegateConfig():
    | {
        userToken: string;
        userInfo?: UserInfo;
        workflowId: number;
        workflowName?: string;
        computingUnitId?: number;
        warehouseId?: number;
      }
    | undefined {
    return this.delegateConfig;
  }

  private setupWorkflowChangeHandlers(): void {
    if (this.workflowChangeSubscription) {
      this.workflowChangeSubscription.unsubscribe();
    }

    const subscription = new Subscription();
    const workflowChanged$ = this.workflowState.getWorkflowChangedStream();

    if (this.delegateConfig?.workflowId && this.delegateConfig.userToken) {
      const persistSubscription = workflowChanged$.pipe(debounceTime(PERSIST_DEBOUNCE_MS)).subscribe(async () => {
        if (!this.delegateConfig?.workflowId || !this.delegateConfig.userToken) {
          return;
        }

        try {
          const { persistWorkflow } = await import("../api/workflow-api");
          const workflowContent = this.workflowState.getWorkflowContent();
          await persistWorkflow(
            this.delegateConfig.userToken,
            this.delegateConfig.workflowId,
            this.delegateConfig.workflowName || "Agent Workflow",
            workflowContent
          );
          this.log.debug({ workflowId: this.delegateConfig.workflowId }, "auto-persisted workflow");
        } catch (error) {
          this.log.error({ err: error }, "failed to auto-persist workflow");
        }
      });

      subscription.add(persistSubscription);
    }

    this.workflowChangeSubscription = subscription;
    this.workflowState.addSubscription(subscription);
  }

  async sendMessage(userMessage: string, messageSource?: "chat" | "feedback"): Promise<AgentMessageResult> {
    const messageId = `msg-${this.agentId}-${++this.messageCounter}-${Date.now()}`;
    let stepIndex = 0;
    // Ends the turn with a step that says how it ended: at the step limit, stopped, or failed.
    const addClosingStep = (content: string): void => {
      stepIndex++;
      const step: ReActStep = {
        id: this.generateStepId(),
        parentId: this.head,
        messageId,
        stepId: stepIndex,
        timestamp: Date.now(),
        role: "agent",
        content,
        isBegin: false,
        isEnd: true,
      };
      this.addStep(step);
      this.head = step.id;
    };

    await this.refreshWorkflowFromBackend();

    this.abortController = new AbortController();

    this.state = AgentStateEnum.GENERATING;

    this.currentMessageId = messageId;

    try {
      let beforeStepContent = this.workflowState.getWorkflowContent();

      const estimatedInputTokens = Math.ceil(userMessage.length / 4);
      const userStepId = this.generateStepId();
      const userStep: ReActStep = {
        id: userStepId,
        parentId: this.head,
        messageId,
        stepId: 0,
        timestamp: Date.now(),
        role: "user",
        content: userMessage,
        isBegin: true,
        isEnd: true,
        messageSource,
        beforeWorkflowContent: beforeStepContent,
        afterWorkflowContent: beforeStepContent,
        usage: {
          inputTokens: estimatedInputTokens,
          outputTokens: 0,
          totalTokens: estimatedInputTokens,
        },
      };
      this.addStep(userStep);
      this.head = userStepId;

      // The limit for this turn: one saved while the turn is in flight applies from the next
      // message on.
      const maxSteps = this.settings.maxSteps;
      // Whether the limit is what ended the turn. The AI SDK asks `stopWhen` only after a step
      // whose tool calls were executed, when the loop would otherwise go on, so its answer says
      // so exactly. The last step's finish reason does not: it is the provider's word, and the
      // SDK goes on after a tool call that a provider reported as a plain "stop".
      let stoppedAtStepLimit = false;

      let isFirstStep = true;
      let lastPreparedMessages: ModelMessage[] | undefined;

      // Pass only the current user turn; prepareStep rebuilds full context each step
      // (historical interactions + DAG + this message).
      const currentUserMessage: ModelMessage[] = [{ role: "user", content: userMessage }];
      const result = await generateText({
        model: this.model,
        system: this.systemPrompt,
        messages: currentUserMessage,
        tools: this.getEnabledTools(),
        temperature: 0.2,
        stopWhen: ({ steps }) => {
          stoppedAtStepLimit = steps.length >= maxSteps;
          return stoppedAtStepLimit;
        },
        prepareStep: async ({ stepNumber, messages: currentMessages }) => {
          let compilationResult: WorkflowCompilationResponse | null = null;
          if (this.workflowState.getAllOperators().length > 0) {
            try {
              const logicalPlan = this.workflowState.toLogicalPlan();
              compilationResult = await compileWorkflowAsync(
                logicalPlan,
                this.delegateConfig?.userToken ?? this.userToken
              );
            } catch (e: any) {
              this.log.warn({ err: e?.message || e }, "compilation failed; proceeding without schemas");
            }
          }

          const visibleSteps = this.getVisibleReActSteps();
          const processed = assembleContext(
            visibleSteps,
            this.workflowState,
            this.getFormattedResultsForDAG(),
            false,
            compilationResult
          );
          lastPreparedMessages = processed;
          return { messages: processed };
        },
        abortSignal: this.abortController?.signal,
        // reasoning_effort is configured per-model in litellm-config.yaml via extra_body
        // to bypass LiteLLM's param validation — do not pass it here.
        providerOptions: {
          openai: { parallelToolCalls: false },
          anthropic: { disableParallelToolUse: true },
          mistral: { parallelToolCalls: false },
        },
        onStepFinish: async ({ text, toolCalls, content, usage, finishReason }) => {
          stepIndex++;

          const formattedToolCalls = toolCalls?.map(tc => ({
            toolName: tc.toolName,
            toolCallId: tc.toolCallId,
            input: tc.input,
          }));

          const formattedToolResults = content
            .filter(part => part.type === "tool-result" || part.type === "tool-error")
            .map(part => ({
              toolCallId: part.toolCallId,
              output:
                part.type === "tool-error"
                  ? part.error instanceof Error
                    ? part.error.message
                    : String(part.error)
                  : part.output,
              isError: part.type === "tool-error" || isErrorResult(part.output),
            }));
          const toolResultsByCallId = new Map(formattedToolResults.map(result => [result.toolCallId, result]));

          const afterStepContent = this.workflowState.getWorkflowContent();

          const agentStepId = this.generateStepId();
          const agentStep: ReActStep = {
            id: agentStepId,
            parentId: this.head,
            messageId,
            stepId: stepIndex,
            timestamp: Date.now(),
            role: "agent",
            content: text || "",
            isBegin: isFirstStep,
            isEnd: false,
            toolCalls: formattedToolCalls,
            toolResults: formattedToolResults,
            usage: usage
              ? {
                  inputTokens: usage.inputTokens,
                  outputTokens: usage.outputTokens,
                  totalTokens: usage.totalTokens,
                }
              : undefined,
            finishReason,
            inputMessages: lastPreparedMessages,
            beforeWorkflowContent: beforeStepContent,
            afterWorkflowContent: afterStepContent,
          };
          lastPreparedMessages = undefined;
          this.addStep(agentStep);
          this.head = agentStepId;

          const execConfig = this.buildExecutionConfig();
          // Operators whose check after this step's edits passed, for speculation.
          const checkedOk: string[] = [];
          if (execConfig && toolCalls) {
            const EXECUTE_AFTER_TOOLS = new Set([TOOL_NAME_ADD_OPERATOR, TOOL_NAME_MODIFY_OPERATOR]);

            for (const tc of toolCalls) {
              const tr = toolResultsByCallId.get(tc.toolCallId);
              if (!EXECUTE_AFTER_TOOLS.has(tc.toolName)) continue;
              if (!tr || tr.isError) continue;

              const operatorId = (tc.input as any)?.operatorId;
              if (!operatorId) continue;

              try {
                await executeOperatorAndFormat(this.workflowState, execConfig, operatorId, {
                  abortSignal: this.abortController?.signal,
                  sampleRows: this.settings.postEditSampleRows || undefined,
                  onResult: (opId, operatorInfo) => {
                    this.recordResult(opId, operatorInfo);
                    if (opId === operatorId && !getOperatorErrorText(operatorInfo)) {
                      this.certifyState.recordSampleCheck(opId, operatorInfo);
                      checkedOk.push(opId);
                    }
                  },
                });
              } catch (e: any) {
                this.log.warn({ operatorId, err: e?.message || e }, "post-step execution failed");
              }
            }
          }

          if (execConfig) {
            const speculation = this.speculator.afterStep(checkedOk);
            if (speculation) agentStep.speculation = speculation;
          }

          beforeStepContent = afterStepContent;
          isFirstStep = false;
        },
      });

      // A stop that lands on the last allowed step lets `generateText` return normally, since the
      // stop condition ends the loop before another model call can see the abort. Such a turn ends
      // like a stop on an earlier step, in the catch below.
      this.abortController?.signal.throwIfAborted();

      // A turn the limit cut short has no closing answer, so the agent says why it stopped.
      if (stoppedAtStepLimit) addClosingStep(stepLimitNotice(maxSteps));

      const msgSteps = this.reActStepsByMessageId.get(messageId);
      if (msgSteps && msgSteps.length > 0) {
        const lastStep = msgSteps[msgSteps.length - 1];
        if (lastStep.role === "agent") {
          lastStep.isEnd = true;
        }
      }

      const finalUsage = (result as any).totalUsage || result.usage;
      const usage: TokenUsage = {
        inputTokens: finalUsage?.inputTokens ?? finalUsage?.promptTokens ?? 0,
        outputTokens: finalUsage?.outputTokens ?? finalUsage?.completionTokens ?? 0,
        totalTokens: finalUsage?.totalTokens ?? 0,
      };

      return {
        response: result.text,
        messages: result.response.messages,
        usage,
        stopped: false,
      };
    } catch (error: any) {
      const errorMessage = error?.message || String(error);
      const isAborted = error?.name === "AbortError" || this.abortController?.signal.aborted;

      if (isAborted) {
        addClosingStep("Generation stopped by user.");
        return {
          response: "",
          messages: [],
          usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          stopped: true,
        };
      }

      addClosingStep(`Error: ${errorMessage}`);
      return {
        response: "",
        messages: [],
        usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
        stopped: false,
        error: errorMessage,
      };
    } finally {
      this.abortController = null;
      this.currentMessageId = undefined;
      this.state = AgentStateEnum.AVAILABLE;
    }
  }

  private getFormattedResultsForDAG(): Map<string, string> {
    const result = new Map<string, string>();
    const visible = this.workflowResultState.getAllVisible();
    for (const [operatorId, entry] of visible) {
      result.set(operatorId, formatOperatorResult(operatorId, entry.operatorInfo));
    }
    return result;
  }

  stop(): void {
    this.state = AgentStateEnum.STOPPING;
    if (this.abortController) {
      this.abortController.abort();
    }
  }

  clearHistory(): void {
    this.reActStepsByMessageId.clear();
    this.stepsById.clear();
    this.currentMessageId = undefined;
    this.head = INITIAL_STEP_ID;
    const initialStep: ReActStep = {
      id: INITIAL_STEP_ID,
      messageId: "initial",
      stepId: -1,
      timestamp: Date.now(),
      role: "user",
      content: "",
      isBegin: true,
      isEnd: true,
    };
    this.stepsById.set(INITIAL_STEP_ID, initialStep);
  }

  private getOperatorIdsFromStep(step: ReActStep): { added: string[]; modified: string[] } {
    const added: string[] = [];
    const modified: string[] = [];

    if (!step.toolResults) {
      return { added, modified };
    }

    for (const result of step.toolResults) {
      if (result.isError || !result.output) continue;

      const toolCall = step.toolCalls?.find(tc => tc.toolCallId === result.toolCallId);
      const toolName = toolCall?.toolName || "";

      const outputStr = typeof result.output === "string" ? result.output : JSON.stringify(result.output);

      const addedMatch = outputStr.match(/Added operator ([a-zA-Z0-9_-]+)/);
      if (addedMatch && (toolName === "addOperator" || toolName.toLowerCase().includes("add"))) {
        added.push(addedMatch[1]);
        continue;
      }

      const modifiedMatch = outputStr.match(/Operator ([a-zA-Z0-9_-]+) modified/);
      if (modifiedMatch && (toolName === "modifyOperator" || toolName.toLowerCase().includes("modify"))) {
        modified.push(modifiedMatch[1]);
        continue;
      }

      try {
        const output = JSON.parse(outputStr);
        if (output.operatorId) {
          if (toolName === "addOperator" || toolName === "addCodeOperator") {
            added.push(output.operatorId);
          } else if (toolName === "modifyOperator" || toolName === "modifyCodeOperator") {
            modified.push(output.operatorId);
          }
        }
      } catch {}
    }

    return { added, modified };
  }

  public getReActStepsByOperatorIds(operatorIds: string[]): ReActStep[] {
    const allSteps = this.getReActSteps();
    if (!operatorIds || operatorIds.length === 0) {
      return allSteps;
    }

    const operatorIdSet = new Set(operatorIds);
    const relevantSteps: ReActStep[] = [];

    for (const step of allSteps) {
      const { added, modified } = this.getOperatorIdsFromStep(step);

      const affectsOperator = [...added, ...modified].some(id => operatorIdSet.has(id));

      if (affectsOperator) {
        relevantSteps.push(step);
      }
    }

    return relevantSteps;
  }

  destroy(): void {
    this.speculator.stopAll();
    if (this.workflowChangeSubscription) {
      this.workflowChangeSubscription.unsubscribe();
      this.workflowChangeSubscription = null;
    }

    this.workflowState.destroy();

    this.clients.clear();

    this.reActStepsByMessageId.clear();
    this.stepsById.clear();
    this.currentMessageId = undefined;
  }
}
