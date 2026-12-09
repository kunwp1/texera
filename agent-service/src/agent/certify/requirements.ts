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

/**
 * What an output needs from the operators upstream of it:
 * - exact: every value must match the default computing unit's result;
 * - close: numbers may differ by at most `tolerance` (absolute), everything else must match;
 * - unused: nobody reads it, so anything goes.
 */
export type Requirement = { kind: "exact" } | { kind: "close"; tolerance: number } | { kind: "unused" };

// A chart shows values to about two decimals, so a difference under 0.01 cannot change what it draws.
export const DEFAULT_CHART_TOLERANCE = 0.01;

const VISUALIZATION_GROUPS = new Set(["Visualization", "Basic", "Statistical", "Scientific", "Financial", "Media"]);

export function isVisualization(operatorType: string, metadata: WorkflowSystemMetadata): boolean {
  const group = metadata.getAdditionalMetadata(operatorType)?.operatorGroupName;
  return VISUALIZATION_GROUPS.has(group);
}

/** Enabled operators that feed no enabled operator: the workflow's outputs. */
export function outputsOf(state: WorkflowState): string[] {
  const enabled = new Set(state.getAllEnabledOperators().map(op => op.operatorID));
  const feeds = new Set(
    state
      .getAllLinks()
      .filter(l => enabled.has(l.target.operatorID))
      .map(l => l.source.operatorID)
  );
  return [...enabled].filter(id => !feeds.has(id));
}

/** The outputs that read, directly or through other operators, the given operator's results (itself included). */
export function downstreamOutputs(state: WorkflowState, operatorId: string): string[] {
  const outputs = new Set(outputsOf(state));
  const seen = new Set([operatorId]);
  const frontier = [operatorId];
  while (frontier.length) {
    const op = frontier.pop()!;
    for (const l of state.getAllLinks()) {
      if (l.source.operatorID === op && !seen.has(l.target.operatorID)) {
        seen.add(l.target.operatorID);
        frontier.push(l.target.operatorID);
      }
    }
  }
  return [...seen].filter(id => outputs.has(id));
}

/** The default requirement of an output: a chart only needs its numbers close; a table needs them exact. */
export function defaultRequirement(operatorType: string, metadata: WorkflowSystemMetadata): Requirement {
  return isVisualization(operatorType, metadata)
    ? { kind: "close", tolerance: DEFAULT_CHART_TOLERANCE }
    : { kind: "exact" };
}

/**
 * The operator whose rows stand for an output when results are compared: a chart's own result is rendered
 * HTML, so its input rows are compared instead.
 */
export function comparedOperator(state: WorkflowState, outputId: string, metadata: WorkflowSystemMetadata): string {
  const op = state.getOperator(outputId);
  if (!op || !isVisualization(op.operatorType, metadata)) return outputId;
  const input = state.getAllLinks().find(l => l.target.operatorID === outputId);
  return input ? input.source.operatorID : outputId;
}

const RANK = { unused: 0, close: 1, exact: 2 } as const;

/** The strictest of several requirements; undefined when there are none (nothing reads the operator yet). */
export function strictest(requirements: Requirement[]): Requirement | undefined {
  return requirements.reduce<Requirement | undefined>((best, r) => {
    if (!best || RANK[r.kind] > RANK[best.kind]) return r;
    if (r.kind === "close" && best.kind === "close") return r.tolerance < best.tolerance ? r : best;
    return best;
  }, undefined);
}

export function describeRequirement(r: Requirement | undefined): string {
  if (!r) return "pending (nothing reads it yet)";
  if (r.kind === "exact") return "exact";
  if (r.kind === "close") return `close (numbers within ${r.tolerance})`;
  return "unused";
}
