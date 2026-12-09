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

import { createHash } from "node:crypto";
import type { WorkflowState } from "../workflow-state";
import type { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import type { OperatorExecutionSummary } from "../../types/execution";
import {
  comparedOperator,
  defaultRequirement,
  downstreamOutputs,
  outputsOf,
  strictest,
  type Requirement,
} from "./requirements";

/** What the user asked for, stated once before building: the goal, a deadline for the full run and a budget. */
export interface Brief {
  goal: string;
  deadlineMinutes?: number;
  budgetUsd?: number;
  // The execution-site budget left when the brief was set, so spending since then can be shown.
  remainingBudgetAtStartUsd?: number;
}

/** The latest check run of an operator on a sample, and what it implies for the full input. */
export interface SampleCheck {
  rows: number;
  processingSeconds: number;
  // Processing time scaled from the sample to the full input, on the default computing unit.
  projectedFullSeconds?: number;
  sourceRows?: number;
}

/** How one output's rows compared between the original workflow and the current one. */
export interface OutputComparison {
  outputId: string;
  // Fingerprint of the plan the comparison ran (current and original upstream, and sites); a later edit that
  // changes it makes the comparison stale.
  fingerprint: string;
  comparedOperatorId: string;
  rowsCompared: number;
  rowCountDiffers: boolean;
  // Rows that are not identical, after matching rows by their non-numeric values.
  differingRows: number;
  // Largest absolute difference between matched numbers; 0 when every number matched.
  maxNumericDifference: number;
  // Rows whose non-numeric values differ (these break a "close" requirement as well).
  nonNumericDifferences: number;
}

export type Verdict = "certified" | "sample-only" | "differs";

export interface OutputVerdict {
  verdict: Verdict;
  detail: string;
}

/** One comparison of the current workflow against the original on the same random sample. */
export interface Check {
  sampleRows: number | "all";
  comparisons: OutputComparison[];
  // Changed operators, with where each ran in the original and current runs (as reported by the engine).
  paths: { operatorId: string; reference: string; current: string; codeChanged: boolean }[];
  at: string;
}

export type OutputStatus = "original" | Verdict | "unchecked";

export interface OutputState {
  outputId: string;
  requirement: Requirement;
  requirementSource: "default" | "set";
  status: OutputStatus;
  detail: string;
  changedUpstream: string[];
}

export interface OperatorState {
  operatorId: string;
  // Strictest requirement of the outputs reading this operator; undefined while nothing reads it.
  requirement?: Requirement;
  site?: string;
  changed: boolean;
  sampleCheck?: SampleCheck;
}

export interface CertifyStateView {
  brief?: Brief;
  outputs: OutputState[];
  operators: OperatorState[];
}

function hash(value: unknown): string {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex").slice(0, 16);
}

/**
 * Keeps, per agent, the original version of each operator, each output's requirement, the latest sample checks
 * and comparisons, and derives each output's status from them. Requirements and statuses are recomputed from the
 * workflow on every read, so they follow the agent's edits.
 */
export class CertifyState {
  brief?: Brief;
  // operatorId -> properties of its first version that ran successfully: what "the original" means.
  private readonly baselines = new Map<string, Record<string, any>>();
  private readonly requirements = new Map<string, Requirement>();
  private readonly sampleChecks = new Map<string, SampleCheck>();
  private latestCheck?: Check;

  constructor(
    private readonly workflowState: WorkflowState,
    private readonly metadata: WorkflowSystemMetadata
  ) {}

  /** Records a successful check run of an operator: its first one fixes the original version. */
  recordSampleCheck(operatorId: string, info: OperatorExecutionSummary): void {
    const op = this.workflowState.getOperator(operatorId);
    if (!op) return;
    if (!this.baselines.has(operatorId)) this.baselines.set(operatorId, structuredClone(op.operatorProperties));
    const stats = info.runStats;
    if (!stats?.sampleRows || stats.processingTimeMs === undefined) return;
    const processingSeconds = stats.processingTimeMs / 1000 / Math.max(1, stats.numWorkers ?? 1);
    const scale =
      stats.sourceRows && stats.sampledSourceRows ? stats.sourceRows / Math.max(1, stats.sampledSourceRows) : undefined;
    this.sampleChecks.set(operatorId, {
      rows: stats.inputTuples ?? stats.sampleRows,
      processingSeconds,
      projectedFullSeconds: scale !== undefined ? processingSeconds * scale : undefined,
      sourceRows: stats.sourceRows,
    });
  }

  /** Makes the operator's current version the original, e.g. after the user asked for a different model. */
  resetBaseline(operatorId: string): boolean {
    const op = this.workflowState.getOperator(operatorId);
    if (!op) return false;
    this.baselines.set(operatorId, structuredClone(op.operatorProperties));
    return true;
  }

  baselineOf(operatorId: string): Record<string, any> | undefined {
    return this.baselines.get(operatorId);
  }

  setRequirement(outputId: string, requirement: Requirement | null): void {
    if (requirement) this.requirements.set(outputId, requirement);
    else this.requirements.delete(outputId);
  }

  requirementOf(outputId: string): { requirement: Requirement; source: "default" | "set" } {
    const set = this.requirements.get(outputId);
    if (set) return { requirement: set, source: "set" };
    const type = this.workflowState.getOperator(outputId)?.operatorType ?? "";
    return { requirement: defaultRequirement(type, this.metadata), source: "default" };
  }

  /** Whether the operator differs from its original: its properties, or the machine it runs on. */
  isChanged(operatorId: string): boolean {
    const op = this.workflowState.getOperator(operatorId);
    const base = this.baselines.get(operatorId);
    if (!op) return false;
    const siteChanged = !!this.workflowState.getOperatorSite(operatorId);
    return siteChanged || (base !== undefined && hash(base) !== hash(op.operatorProperties));
  }

  /** Operators upstream of (or equal to) the given one that differ from their original. */
  changedUpstreamOf(operatorId: string): string[] {
    const seen = new Set([operatorId]);
    const frontier = [operatorId];
    while (frontier.length) {
      const op = frontier.pop()!;
      for (const l of this.workflowState.getAllLinks()) {
        if (l.target.operatorID === op && !seen.has(l.source.operatorID)) {
          seen.add(l.source.operatorID);
          frontier.push(l.source.operatorID);
        }
      }
    }
    return [...seen].filter(id => this.isChanged(id));
  }

  /**
   * Fingerprint of what a comparison at these operators depends on: the current and original upstream plans and the
   * sites operators run on (`sites` overrides the assigned ones, for a comparison of a placement not yet applied).
   */
  fingerprint(comparedIds: string[], sites: Record<string, string | null> = {}): string {
    const upstream = new Set<string>();
    for (const id of comparedIds) {
      const frontier = [id];
      upstream.add(id);
      while (frontier.length) {
        const op = frontier.pop()!;
        for (const l of this.workflowState.getAllLinks()) {
          if (l.target.operatorID === op && !upstream.has(l.source.operatorID)) {
            upstream.add(l.source.operatorID);
            frontier.push(l.source.operatorID);
          }
        }
      }
    }
    const ops = [...upstream].sort().map(id => ({
      id,
      props: this.workflowState.getOperator(id)?.operatorProperties,
      base: this.baselines.get(id),
      site: id in sites ? sites[id] : this.workflowState.getOperatorSite(id),
    }));
    const links = this.workflowState
      .getAllLinks()
      .filter(l => upstream.has(l.target.operatorID))
      .map(l => `${l.source.operatorID}->${l.target.operatorID}`)
      .sort();
    return hash({ ops, links });
  }

  recordCheck(check: Check): void {
    this.latestCheck = check;
  }

  latest(): Check | undefined {
    return this.latestCheck;
  }

  /** The verdict a comparison gives under a requirement, given whether the code path stayed the same. */
  static judge(
    comparison: OutputComparison,
    requirement: Requirement,
    samePath: boolean,
    sampleRows: number | "all"
  ): OutputVerdict {
    const n = comparison.rowsCompared;
    if (requirement.kind === "unused") return { verdict: "certified", detail: "not used, so any change is fine" };
    if (comparison.rowCountDiffers) return { verdict: "differs", detail: "a different number of rows" };
    if (requirement.kind === "close") {
      if (comparison.nonNumericDifferences > 0)
        return { verdict: "differs", detail: `${comparison.nonNumericDifferences} of ${n} rows differ in text` };
      if (comparison.maxNumericDifference > requirement.tolerance)
        return {
          verdict: "differs",
          detail: `numbers differ by up to ${fmt(comparison.maxNumericDifference)}, over ${requirement.tolerance}`,
        };
      return {
        verdict: "certified",
        detail:
          comparison.maxNumericDifference === 0
            ? `identical on ${rowsLabel(sampleRows, n)}`
            : `numbers within ${fmt(comparison.maxNumericDifference)} on ${rowsLabel(sampleRows, n)}`,
      };
    }
    if (comparison.differingRows > 0)
      return { verdict: "differs", detail: `${comparison.differingRows} of ${n} rows differ` };
    if (sampleRows === "all" || samePath)
      return { verdict: "certified", detail: `identical on ${rowsLabel(sampleRows, n)}` };
    // Zero differences in n rows only bounds the change rate below 3/n (95%, the rule of three).
    return {
      verdict: "sample-only",
      detail:
        `identical on ${n} random rows, but the code path changed, so rarer changes cannot be ruled out ` +
        `(rate under ${fmt((3 / Math.max(1, n)) * 100)}% at 95%)`,
    };
  }

  view(): CertifyStateView {
    const outputs = outputsOf(this.workflowState);
    const check = this.latestCheck;
    const outputStates: OutputState[] = outputs.map(outputId => {
      const { requirement, source } = this.requirementOf(outputId);
      const changedUpstream = this.changedUpstreamOf(outputId);
      if (!changedUpstream.length)
        return { outputId, requirement, requirementSource: source, status: "original", detail: "", changedUpstream };
      const compared = comparedOperator(this.workflowState, outputId, this.metadata);
      const comparison = check?.comparisons.find(c => c.outputId === outputId);
      if (!check || !comparison || comparison.fingerprint !== this.fingerprint([compared])) {
        return {
          outputId,
          requirement,
          requirementSource: source,
          status: "unchecked",
          detail: `changed upstream and not compared with the original: ${changedUpstream.join(", ")}`,
          changedUpstream,
        };
      }
      const samePath = check.paths
        .filter(p => changedUpstream.includes(p.operatorId))
        .every(p => !p.codeChanged && p.reference === p.current);
      const v = CertifyState.judge(comparison, requirement, samePath, check.sampleRows);
      return { outputId, requirement, requirementSource: source, status: v.verdict, detail: v.detail, changedUpstream };
    });
    const operators: OperatorState[] = this.workflowState.getAllEnabledOperators().map(op => ({
      operatorId: op.operatorID,
      requirement: strictest(
        downstreamOutputs(this.workflowState, op.operatorID).map(id => this.requirementOf(id).requirement)
      ),
      site: this.workflowState.getOperatorSite(op.operatorID),
      changed: this.isChanged(op.operatorID),
      sampleCheck: this.sampleChecks.get(op.operatorID),
    }));
    return { brief: this.brief, outputs: outputStates, operators };
  }
}

function fmt(x: number): string {
  return x === 0 ? "0" : x >= 0.01 ? x.toPrecision(2) : x.toExponential(1);
}

function rowsLabel(sampleRows: number | "all", n: number): string {
  return sampleRows === "all" ? `all ${n} rows` : `${n} random rows`;
}
