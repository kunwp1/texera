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

// Status: experimental. Starts full runs of the heaviest operator before the agent asks; only active under the
// fixed-rules-background execution policy with settings.speculation on.

import { z } from "zod";
import { tool } from "ai";
import type { WorkflowState } from "../workflow-state";
import type { SpeculationMode, SpeculationRecord } from "../../types/agent";
import type { Placer } from "./placement";
import type { BackgroundRun, BackgroundRuns } from "./background-run-tools";

// A model operator projected to take less than this on its full input is not worth a speculative run.
export const MIN_SECONDS_TO_SPECULATE = 60;
export const SPECULATIVE_RUN_NAME = "agent-speculative-run";

export interface SpeculatorContext {
  workflowState: WorkflowState;
  runs: BackgroundRuns;
  // Picks the heavy operator, the same way the runs' placement does.
  placer: Placer;
  mode: () => SpeculationMode;
}

interface Speculation {
  run: BackgroundRun;
  record: SpeculationRecord;
}

/**
 * Starts the full run of the workflow's heaviest operator before the agent asks for it, so a final full run finds
 * it done. "eager" starts one whenever the operator's current version passed its sample check; "lookahead" also
 * needs the agent's stated next edits to leave the operator and its upstream alone. A run that an edit makes
 * stale is stopped.
 */
export class Speculator {
  private nextEdits?: string[];
  private speculations: Speculation[] = [];

  constructor(private ctx: SpeculatorContext) {}

  /** The operators the agent says it will add, change or delete next. */
  noteNextEdits(operatorIds: string[]): void {
    this.nextEdits = operatorIds;
  }

  /**
   * After a step: stops runs its edits made stale, then, if the step's sample checks passed on operators whose
   * upstream holds a heavy operator, starts that operator's full run. Returns the record of a run it started.
   */
  afterStep(checkedOperators: string[]): SpeculationRecord | undefined {
    for (const speculation of this.speculations) {
      if (!this.ctx.runs.isCurrent(speculation.run)) this.stop(speculation);
    }
    const mode = this.ctx.mode();
    if (mode === "off") return undefined;
    for (const checked of checkedOperators) {
      const heavy = this.ctx.placer.target(checked);
      if (!heavy || (heavy.projectedSeconds ?? 0) < MIN_SECONDS_TO_SPECULATE) continue;
      if (mode === "lookahead" && this.touchesUpstream(heavy.operatorId)) continue;
      if (this.alreadyRunOrRunning(heavy.operatorId)) continue;
      return this.start(heavy.operatorId, heavy.projectedSeconds!);
    }
    return undefined;
  }

  /**
   * A full run up to targetId that reads the results of the current speculative runs of its upstream: it waits
   * for them, runs where the last of them ran (stored results are kept per placement), and records whether it read
   * them. Returns its result text.
   */
  async runFull(targetId: string, abortSignal?: AbortSignal): Promise<string> {
    const upstream = this.upstreamOf(targetId);
    const joined: Speculation[] = [];
    for (const speculation of this.speculations) {
      const { run, record } = speculation;
      if (!upstream.has(run.operatorId) || !this.ctx.runs.isCurrent(run)) continue;
      await this.ctx.runs.waitFor(run, abortSignal);
      if (run.failed) continue;
      record.usedAt = Date.now();
      joined.push(speculation);
    }
    const final = await this.ctx.runs.runToEnd(targetId, joined.at(-1)?.run.placement ?? "auto", abortSignal);
    if ("error" in final) return final.error;
    // A later full run reads the downstream results instead, so keep the first run's answer.
    for (const { record } of joined) record.reused ||= final.reusedOperators?.includes(record.operatorId) ?? false;
    return this.ctx.runs.resultText(final);
  }

  /** Stops every speculative run still going, e.g. when the agent is closed. */
  stopAll(): void {
    this.speculations.forEach(speculation => this.stop(speculation));
  }

  private start(operatorId: string, projectedSeconds: number): SpeculationRecord | undefined {
    const run = this.ctx.runs.start(operatorId, "auto", { executionName: SPECULATIVE_RUN_NAME });
    if ("error" in run) return undefined;
    const record: SpeculationRecord = {
      runId: run.id,
      operatorId,
      projectedSeconds: Math.round(projectedSeconds),
      nextEdits: this.nextEdits,
      startedAt: run.startedAt,
    };
    this.speculations.push({ run, record });
    void run.done.then(() => {
      record.endedAt = run.finishedAt;
      record.failed = run.failed;
    });
    return record;
  }

  private stop({ run, record }: Speculation): void {
    if (run.output !== undefined || run.cancelRequested) return;
    record.cancelledAt = Date.now();
    void this.ctx.runs.cancel(run).then(accepted => {
      if (!accepted) record.cancelFailed = true;
    });
  }

  /** Whether the agent's next edits touch operatorId or anything upstream of it. */
  private touchesUpstream(operatorId: string): boolean {
    const upstream = this.upstreamOf(operatorId);
    return (this.nextEdits ?? []).some(id => upstream.has(id));
  }

  /**
   * Whether a run of the current version (speculative or not) makes a new one of operatorId pointless: one that
   * computes it (as its target or upstream of it), one of it that failed, or one still going upstream of it, whose
   * stored result the new run should wait for.
   */
  private alreadyRunOrRunning(operatorId: string): boolean {
    const upstream = this.upstreamOf(operatorId);
    return this.ctx.runs.list().some(run => {
      if (run.cancelRequested || !this.ctx.runs.isCurrent(run)) return false;
      if (run.failed) return run.operatorId === operatorId;
      return (
        this.upstreamOf(run.operatorId).has(operatorId) || (run.output === undefined && upstream.has(run.operatorId))
      );
    });
  }

  private upstreamOf(operatorId: string): Set<string> {
    return new Set(this.ctx.workflowState.getSubDAG(operatorId).operators.map(op => op.operatorID));
  }
}

const NEXT_EDITS_DESCRIPTION =
  "Your plan: the IDs of the operators you expect to add, change or delete in your next few steps (for one not " +
  "added yet, the ID you will give it). Use [] if you will run the workflow or answer next.";

/** The edit tool with a required nextEdits argument, which goes to onNextEdits and not to the tool. */
export function withNextEdits(editTool: any, onNextEdits: (operatorIds: string[]) => void) {
  return tool({
    ...editTool,
    inputSchema: (editTool.inputSchema as z.ZodObject<any>).extend({
      nextEdits: z.array(z.string()).describe(NEXT_EDITS_DESCRIPTION),
    }),
    execute: async ({ nextEdits, ...args }: any, options: any) => {
      onNextEdits(nextEdits);
      return editTool.execute(args, options);
    },
  });
}
