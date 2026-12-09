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

import type { WorkflowContent } from "./workflow";

export enum AgentState {
  UNAVAILABLE = "UNAVAILABLE",
  AVAILABLE = "AVAILABLE",
  GENERATING = "GENERATING",
  STOPPING = "STOPPING",
}

export interface TokenUsage {
  inputTokens?: number;
  outputTokens?: number;
  totalTokens?: number;
  cachedInputTokens?: number;
}

export const INITIAL_STEP_ID = "step-initial";

export interface ReActStep {
  id: string;
  parentId?: string;
  messageId: string;
  stepId: number;
  timestamp: number;
  role: "user" | "agent";
  content: string;
  isBegin: boolean;
  isEnd: boolean;
  toolCalls?: Array<{
    toolName: string;
    toolCallId: string;
    input: any;
  }>;
  toolResults?: Array<{
    toolCallId: string;
    output: any;
    isError?: boolean;
  }>;
  usage?: TokenUsage;
  // Why the model ended this step ("stop", "tool-calls", "content-filter", ...), as the AI SDK reports it.
  finishReason?: string;
  inputMessages?: any[];
  messageSource?: "chat" | "feedback";
  beforeWorkflowContent?: WorkflowContent;
  afterWorkflowContent?: WorkflowContent;
  // The full run started after this step before the agent asked for it (see Speculator).
  speculation?: SpeculationRecord;
}

/** One full run started before the agent asked for it, kept for the session's record. */
export interface SpeculationRecord {
  runId: string;
  operatorId: string;
  projectedSeconds: number;
  // The agent's stated next edits when the run started.
  nextEdits?: string[];
  startedAt: number;
  // Set when a full run the agent asked for waited for it (see reused).
  usedAt?: number;
  // Set when an edit made it stale and it was stopped; cancelFailed when the engine refused to stop it.
  cancelledAt?: number;
  cancelFailed?: boolean;
  // When the run ended, and whether it ended with an error or stopped.
  endedAt?: number;
  failed?: boolean;
  // Whether the full run that waited for it read the operator's stored result instead of computing it again.
  reused?: boolean;
}

export enum OperatorResultSerializationMode {
  TSV = "tsv",
}

export interface AgentSettings {
  systemPrompt: string;
  disabledTools: Set<string>;
  maxOperatorResultCharLimit: number;
  maxOperatorResultCellCharLimit: number;
  operatorResultSerializationMode: OperatorResultSerializationMode;
  toolTimeoutMs: number;
  executionTimeoutMs: number;
  maxSteps: number;
  // Rows of each source the check run after an add or modify reads, on the default computing unit;
  // 0 runs the check in full, wherever the operators are placed.
  postEditSampleRows: number;
  // Let executions read an operator's stored result from an earlier run of the same operator and
  // upstream instead of running them again.
  reuseResults: boolean;
  // Who decides where full runs go: the agent with its tools, or the fixed rule that puts every full run's
  // heaviest operator on the site the performance predictor says is fastest. "fixed-rules-background" is that
  // rule with every full run on the background lane (no sync time limit), the agent waiting for it; with
  // postEditSampleRows 0 that includes the check after every edit.
  executionPolicy: ExecutionPolicy;
  // Whether full runs of the heaviest operator start before the agent asks: never ("off"), whenever its current
  // version passed its sample check ("eager"), or only when the agent's stated next edits leave it and its
  // upstream alone ("lookahead"). Only with executionPolicy "fixed-rules-background", whose full runs wait for a
  // speculative run instead of starting a second one.
  speculation: SpeculationMode;
  // Whether the edit tools ask for the agent's next edits (nextEdits), the lookahead that "lookahead" reads.
  askNextEdits: boolean;
  // Whether the agent has auditIntent, which checks a per-row decision against the user's intent, and the model
  // that judges the rows (the agent's own model when empty).
  intentAudit: boolean;
  intentAuditModel: string;
  // Offer distillOperator, with its student placed on this execution site (empty: off).
  distillSite: string;
  // Appended to the system prompt.
  extraInstructions: string;
  allowedOperatorTypes: string[];
}

export const EXECUTION_POLICIES = ["agent", "fixed-rules", "fixed-rules-background"] as const;
export type ExecutionPolicy = (typeof EXECUTION_POLICIES)[number];

export const SPECULATION_MODES = ["off", "eager", "lookahead"] as const;
export type SpeculationMode = (typeof SPECULATION_MODES)[number];

export const DEFAULT_AGENT_SETTINGS: Omit<AgentSettings, "systemPrompt"> = {
  disabledTools: new Set(),
  maxOperatorResultCharLimit: 2000,
  maxOperatorResultCellCharLimit: 2000,
  operatorResultSerializationMode: OperatorResultSerializationMode.TSV,
  toolTimeoutMs: 240000,
  executionTimeoutMs: 240000,
  maxSteps: 100,
  postEditSampleRows: 40,
  reuseResults: true,
  executionPolicy: "agent",
  speculation: "off",
  askNextEdits: false,
  intentAudit: false,
  intentAuditModel: "",
  distillSite: "",
  extraInstructions: "",
  allowedOperatorTypes: [
    "CSVFileScan",
    "Filter",
    "Projection",
    "TypeCasting",
    "Sort",
    "Limit",
    "Distinct",
    "Union",
    "KeywordSearch",
    "HashJoin",
    "Aggregate",
    "LineChart",
    "BarChart",
    "PieChart",
    "Histogram",
    "Scatterplot",
    "WordCloud",
    "PythonUDFV2",
  ],
};

export interface UserInfo {
  uid: number;
  name: string;
  email: string;
  role: string;
}

export interface AgentDelegateConfig {
  userToken: string;
  userInfo?: UserInfo;
  workflowId?: number;
  workflowName?: string;
  computingUnitId?: number;
  // The warehouse the delegating user has picked in the workspace. Unlike the
  // rest of this config it is not fixed at creation: each prompt carries the
  // current pick, so a run always writes into what the user has selected now
  // (#7751).
  warehouseId?: number;
}

export interface AgentSettingsApi {
  maxOperatorResultCharLimit?: number;
  maxOperatorResultCellCharLimit?: number;
  operatorResultSerializationMode?: "tsv";
  toolTimeoutSeconds?: number;
  executionTimeoutMinutes?: number;
  disabledTools?: string[];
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
}

export interface AgentInfo {
  id: string;
  name: string;
  modelType: string;
  state: AgentState;
  createdAt: Date;
  delegate?: AgentDelegateConfig;
  settings?: AgentSettingsApi;
}

export interface CreateAgentRequest {
  modelType: string;
  name?: string;
  workflowId?: number;
  computingUnitId?: number;
  settings?: AgentSettingsApi;
}

export interface UpdateAgentSettingsRequest {
  maxOperatorResultCharLimit?: number;
  maxOperatorResultCellCharLimit?: number;
  operatorResultSerializationMode?: "tsv";
  toolTimeoutSeconds?: number;
  executionTimeoutMinutes?: number;
  disabledTools?: string[];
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
}
