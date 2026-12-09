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

// Status: experimental. Picks where a speculative or background run goes from past run stats; used by speculation.ts.

import type { WorkflowState } from "../workflow-state";
import type { OperatorRunStats } from "../../types/execution";
import type { WorkflowSettings } from "../../types/workflow";
import { buildLogicalPlan, requestEstimate, type ExecutionConfig } from "./workflow-execution-tools";
import { withOperatorSite } from "../workflow-state";
import type { LogicalPlan } from "../../api/execution-api";
import { formatDuration } from "./tools-utility";

// Below this projected time on the default computing unit a full run stays there: a machine's start-up alone
// takes about as long, and estimating takes minutes.
export const MIN_SECONDS_WORTH_ESTIMATING = 120;
// A site is rented only if it is predicted to take at most this share of the default computing unit's time.
export const MAX_SHARE_TO_RENT = 0.8;

/** Where a full run's heaviest operator goes, and why. */
export interface Placement {
  operatorId?: string;
  // The execution site, or null for the default computing unit.
  site: string | null;
  note: string;
}

export interface PlacementContext {
  workflowState: WorkflowState;
  getConfig: () => ExecutionConfig;
  predictorEndpoint?: string;
  // The operator's stats from its most recent run, sampled or full.
  lastRunStats: (operatorId: string) => OperatorRunStats | undefined;
}

/** The predictor's JSON estimate (predictor.py, `json: true`). */
interface Estimate {
  localSeconds: number;
  outOfRange: string | null;
  predictions: { machine: string; seconds: number; usd: number; startupSeconds: number; overLimit: boolean }[];
}

/** The operator's full-input time on the default computing unit, scaled from its last run; undefined if unknown. */
export function projectedLocalSeconds(stats: OperatorRunStats | undefined): number | undefined {
  if (!stats?.processingTimeMs) return undefined;
  const busy = stats.processingTimeMs / 1000 / Math.max(stats.numWorkers ?? 1, 1);
  if (stats.sampleRows === undefined) return stats.site ? undefined : busy;
  if (!stats.sourceRows || !stats.sampledSourceRows) return undefined;
  return (busy * stats.sourceRows) / stats.sampledSourceRows;
}

/**
 * The operator upstream of the target (or the target) that a full run would spend longest on: among user-code and
 * model operators that have an input, the one whose last run projects the longest, else the first such operator.
 */
export function heaviestOperator(
  workflowState: WorkflowState,
  targetId: string,
  isCandidate: (operatorType: string) => boolean,
  lastRunStats: (operatorId: string) => OperatorRunStats | undefined
): { operatorId: string; projectedSeconds?: number } | undefined {
  const { operators, links } = workflowState.getSubDAG(targetId);
  const hasInput = new Set(links.map(link => link.target.operatorID));
  const candidates = operators
    .filter(op => hasInput.has(op.operatorID) && isCandidate(op.operatorType))
    .map(op => ({ operatorId: op.operatorID, projectedSeconds: projectedLocalSeconds(lastRunStats(op.operatorID)) }));
  if (candidates.length === 0) return undefined;
  const known = candidates.filter(c => c.projectedSeconds !== undefined);
  return known.length ? known.reduce((a, b) => (b.projectedSeconds! > a.projectedSeconds! ? b : a)) : candidates[0];
}

/** The heaviest operator of a full run as it is now: its id, its projection, and its plan for an estimate. */
export interface PlacementTarget {
  operatorId: string;
  projectedSeconds?: number;
  logicalPlan: LogicalPlan;
}

/**
 * The choice for an estimate: the fastest site predicted to finish within its own hour limit and the run's time
 * limit, if it clearly beats the default unit or the default unit cannot finish within the run's limit.
 */
export function chooseFromEstimate(operatorId: string, estimate: Estimate, limitSeconds: number): Placement {
  const local = `default computing unit ${formatDuration(estimate.localSeconds)}`;
  const usable = estimate.predictions.filter(p => !p.overLimit && p.seconds <= limitSeconds);
  const best = usable.length ? usable.reduce((a, b) => (b.seconds < a.seconds ? b : a)) : undefined;
  const localFits = estimate.localSeconds <= limitSeconds;
  if (best && (best.seconds <= MAX_SHARE_TO_RENT * estimate.localSeconds || !localFits)) {
    return {
      operatorId,
      site: best.machine,
      note:
        `${operatorId} runs on ${best.machine}: predicted ${formatDuration(best.seconds)} including ` +
        `${formatDuration(best.startupSeconds)} start-up, $${best.usd.toFixed(2)}, against ${local}`,
    };
  }
  const within = `within the run's ${formatDuration(limitSeconds)} limit`;
  return {
    operatorId,
    site: null,
    note: best
      ? `${operatorId} stays on the default computing unit: ${local}, and the fastest site, ${best.machine}, is ` +
        `predicted ${formatDuration(best.seconds)}`
      : `${operatorId} stays on the default computing unit (${formatDuration(estimate.localSeconds)} there): ` +
        `no site is predicted to finish ${within}` +
        (estimate.outOfRange ? ` (${estimate.outOfRange})` : ""),
  };
}

/** Settings with the placement's operator on its site, or taken off any site for the default computing unit. */
export function applyPlacement(settings: WorkflowSettings, placement: Placement): WorkflowSettings {
  return placement.operatorId ? withOperatorSite(settings, placement.operatorId, placement.site) : settings;
}

/** A plan's identity: its operators and links, so the same version of an upstream gives the same key. */
export function planKey(plan: LogicalPlan): string {
  return JSON.stringify({ operators: plan.operators, links: plan.links });
}

/**
 * Chooses where a full run of the workflow up to a target puts its heaviest operator. An operator projected to
 * finish quickly on the default computing unit stays there without an estimate; otherwise the predictor estimates
 * it on every profiled site. Estimates are cached per version of the operator and its upstream.
 */
export class Placer {
  private estimates = new Map<string, Promise<Estimate>>();

  constructor(private ctx: PlacementContext) {}

  /** The heaviest operator of a full run up to targetId, taken now so a later edit cannot change it. */
  target(targetId: string): PlacementTarget | undefined {
    const { workflowState, getConfig, lastRunStats } = this.ctx;
    const config = getConfig();
    const heaviest = heaviestOperator(workflowState, targetId, t => !!config.isReuseCandidate?.(t), lastRunStats);
    return heaviest && { ...heaviest, logicalPlan: buildLogicalPlan(workflowState, [heaviest.operatorId]) };
  }

  /** Where the target goes in a run that must end within limitSeconds. */
  async decide(target: PlacementTarget | undefined, limitSeconds: number): Promise<Placement> {
    if (!target) return { site: null, note: "no user-code or model operator to place" };
    const { operatorId, projectedSeconds } = target;
    if (projectedSeconds !== undefined && projectedSeconds < MIN_SECONDS_WORTH_ESTIMATING) {
      return {
        operatorId,
        site: null,
        note:
          `${operatorId} stays on the default computing unit: projected ${formatDuration(projectedSeconds)} ` +
          "there from its last run, too short to rent a machine",
      };
    }
    if (!this.ctx.predictorEndpoint) {
      return { operatorId, site: null, note: `${operatorId} stays on the default computing unit: no predictor` };
    }
    try {
      return chooseFromEstimate(operatorId, await this.estimate(target), limitSeconds);
    } catch (error: any) {
      return {
        operatorId,
        site: null,
        note: `${operatorId} stays on the default computing unit: the estimate failed (${error.message || error})`,
      };
    }
  }

  /** Where the heaviest operator of a full run up to targetId goes, in a run limited to limitSeconds. */
  place(targetId: string, limitSeconds: number): Promise<Placement> {
    return this.decide(this.target(targetId), limitSeconds);
  }

  /** The settings for a full run up to `targetId`, limited to limitSeconds, with its heaviest operator placed. */
  async placeFullRun(targetId: string, settings: WorkflowSettings, limitSeconds: number): Promise<WorkflowSettings> {
    return applyPlacement(settings, await this.place(targetId, limitSeconds));
  }

  private estimate({ operatorId, logicalPlan }: PlacementTarget): Promise<Estimate> {
    const { getConfig, predictorEndpoint } = this.ctx;
    const key = planKey(logicalPlan);
    let pending = this.estimates.get(key);
    if (!pending) {
      pending = requestEstimate(predictorEndpoint!, getConfig(), operatorId, logicalPlan, { json: true }).then(
        text => JSON.parse(text) as Estimate
      );
      // A failed estimate is not kept, so a later run can try again.
      pending.catch(() => this.estimates.delete(key));
      this.estimates.set(key, pending);
    }
    return pending;
  }
}
