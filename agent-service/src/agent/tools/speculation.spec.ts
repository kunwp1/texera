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

import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { z } from "zod";
import { tool } from "ai";
import { WorkflowState } from "../workflow-state";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import type { OperatorRunStats } from "../../types/execution";
import type { SpeculationMode } from "../../types/agent";
import type { OperatorLink, OperatorPredicate } from "../../types/workflow";
import type { ExecutionConfig } from "./workflow-execution-tools";
import { Placer } from "./placement";
import { BackgroundRuns } from "./background-run-tools";
import { SPECULATIVE_RUN_NAME, Speculator, withNextEdits } from "./speculation";

function op(id: string, operatorType: string, inputs = 0): OperatorPredicate {
  return {
    operatorID: id,
    operatorType,
    operatorVersion: "1",
    operatorProperties: {},
    inputPorts: Array.from({ length: inputs }, (_, i) => ({ portID: `in-${i}` })),
    outputPorts: [{ portID: "out-0" }],
    showAdvanced: false,
  };
}

function link(source: string, target: string): OperatorLink {
  return {
    linkID: `${source}->${target}`,
    source: { operatorID: source, portID: "out-0" },
    target: { operatorID: target, portID: "in-0" },
  };
}

const config = (): ExecutionConfig => ({
  userToken: "tok",
  workflowId: 7,
  computingUnitId: 3,
  reuseResults: true,
  isReuseCandidate: t => t === "Udf",
});

// A sample check of 40 of 20000 rows; 200 ms projects to 100 s on the full input (no estimate below 120 s).
const sampled = (ms: number): OperatorRunStats => ({
  processingTimeMs: ms,
  numWorkers: 1,
  sampleRows: 40,
  sampledSourceRows: 40,
  sourceRows: 20000,
});

const json = (body: unknown) =>
  new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });

const completed = {
  success: true,
  state: "Completed",
  operators: {
    model: {
      state: "Completed",
      inputTuples: 20000,
      outputTuples: 20000,
      resultMode: "table",
      result: [{ __row_index__: 0, score: "0.7" }],
      totalRowCount: 20000,
      dataProcessingTimeMs: 100000,
      numWorkers: 1,
    },
    agg: {
      state: "Completed",
      inputTuples: 20000,
      outputTuples: 5,
      resultMode: "table",
      result: [{ __row_index__: 0, n: "5" }],
      totalRowCount: 5,
      dataProcessingTimeMs: 10,
      numWorkers: 1,
    },
  },
  errors: [],
};

let fetchSpy: any;
let validateSpy: ReturnType<typeof spyOn>;
beforeEach(() => {
  validateSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
    isValid: true,
  });
  fetchSpy = spyOn(globalThis, "fetch").mockImplementation((async () =>
    json({ jobId: "j1", state: "Completed", elapsedSeconds: 100, result: completed })) as any);
});
afterEach(() => {
  fetchSpy.mockRestore();
  validateSpy.mockRestore();
});

const calls = (): string[][] =>
  fetchSpy.mock.calls.map((c: unknown[]) => [String(c[0]), String((c[1] as RequestInit)?.method)]);

// gen (source) -> model (user code) -> agg
function setup(mode: SpeculationMode, stats: Record<string, OperatorRunStats> = { model: sampled(200) }) {
  const workflowState = new WorkflowState();
  for (const o of [op("gen", "Udf"), op("model", "Udf", 1), op("agg", "Aggregate", 1)]) workflowState.addOperator(o);
  workflowState.addLink(link("gen", "model"));
  workflowState.addLink(link("model", "agg"));
  const lastRunStats = (id: string) => stats[id];
  const placer = new Placer({ workflowState, getConfig: config, lastRunStats });
  const runs = new BackgroundRuns({ workflowState, getConfig: config, placer });
  const speculator = new Speculator({ workflowState, runs, placer, mode: () => mode });
  return { workflowState, runs, speculator };
}

describe("Speculator", () => {
  test("off never starts a run", () => {
    const { speculator } = setup("off");
    expect(speculator.afterStep(["agg"])).toBeUndefined();
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("eager starts the heavy operator's full run once its check passed, under its own name", async () => {
    const { speculator, runs } = setup("eager");
    const record = speculator.afterStep(["agg"]);
    expect(record).toMatchObject({ operatorId: "model", projectedSeconds: 100 });
    await runs.get(record!.runId)!.done;
    expect(JSON.parse((fetchSpy.mock.calls[0][1] as RequestInit).body as string).executionName).toBe(
      SPECULATIVE_RUN_NAME
    );
  });

  test("does not start for a light operator, without a passed check, or twice for the same version", async () => {
    expect(setup("eager", { model: sampled(100) }).speculator.afterStep(["agg"])).toBeUndefined();
    const { speculator, runs } = setup("eager");
    expect(speculator.afterStep([])).toBeUndefined();
    const record = speculator.afterStep(["model"]);
    await runs.get(record!.runId)!.done;
    expect(speculator.afterStep(["agg"])).toBeUndefined();
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  test("lookahead waits while the next edits touch the operator or its upstream", () => {
    const { speculator } = setup("lookahead");
    speculator.noteNextEdits(["gen"]);
    expect(speculator.afterStep(["agg"])).toBeUndefined();
    speculator.noteNextEdits(["agg", "op9"]);
    expect(speculator.afterStep(["agg"])).toMatchObject({ operatorId: "model", nextEdits: ["agg", "op9"] });
  });

  test("an edit upstream stops a running speculative run", async () => {
    // Running until stopped; the engine then reports the killed run's result.
    let killed = false;
    fetchSpy.mockImplementation(async (_url: unknown, init?: RequestInit) => {
      if (init?.method === "DELETE") killed = true;
      await Bun.sleep(1);
      return json({ jobId: "j1", state: killed ? "Killed" : "Running", result: killed ? completed : undefined });
    });
    const { speculator, workflowState } = setup("eager");
    const record = speculator.afterStep(["model"])!;
    await Bun.sleep(5);
    workflowState.updateOperatorProperties("model", { code: "changed" });
    speculator.afterStep([]);
    await Bun.sleep(5);
    expect(record.cancelledAt).toBeDefined();
    expect(calls().some(([u, m]: string[]) => u.endsWith("/api/execution/background/j1") && m === "DELETE")).toBe(true);
  });

  test("a full run waits for a current speculative run, runs where it ran, and records the reuse", async () => {
    let finish = () => {};
    const posts: any[] = [];
    fetchSpy.mockImplementation((async (_url: unknown, init?: RequestInit) => {
      posts.push(JSON.parse(String(init?.body)));
      if (posts.length === 1) {
        await new Promise<void>(resolve => (finish = resolve));
        return json({ jobId: "j1", result: completed });
      }
      const reused = {
        ...completed,
        operators: { ...completed.operators, model: { ...completed.operators.model, reused: true } },
      };
      return json({ jobId: "j2", result: reused });
    }) as any);
    const { speculator } = setup("eager");
    const record = speculator.afterStep(["model"])!;
    let ended = false;
    const full = speculator.runFull("agg").then(() => (ended = true));
    await Bun.sleep(5);
    expect(ended).toBe(false);
    expect(posts).toHaveLength(1);
    finish();
    await full;
    expect(record).toMatchObject({ failed: false, reused: true });
    expect(record.usedAt).toBeDefined();
    expect(posts[1].workflowSettings).toEqual(posts[0].workflowSettings);
  });

  test("does not relaunch a failed version, or start downstream of a run still going", async () => {
    fetchSpy.mockImplementation((async () => json({ jobId: "j1", result: { ...completed, operators: {} } })) as any);
    const failing = setup("eager");
    const record = failing.speculator.afterStep(["model"])!;
    await failing.runs.get(record.runId)!.done;
    expect(record.failed).toBe(true);
    expect(failing.speculator.afterStep(["agg"])).toBeUndefined();

    fetchSpy.mockImplementation((() => new Promise<Response>(() => {})) as any);
    const going = setup("eager", { model: sampled(200), gen: sampled(200) });
    const run = going.runs.start("gen", "local");
    if ("error" in run) throw new Error(run.error);
    expect(going.speculator.afterStep(["model"])).toBeUndefined();
  });

  test("a current run of a downstream target counts as computing the heavy operator", async () => {
    const { speculator, runs } = setup("eager");
    const run = runs.start("agg", "local");
    if ("error" in run) throw new Error(run.error);
    await run.done;
    expect(speculator.afterStep(["agg"])).toBeUndefined();
  });

  test("a run stopped before the engine gave it a job is stopped once it has one", async () => {
    let started = () => {};
    const deletes: string[] = [];
    fetchSpy.mockImplementation(async (url: unknown, init?: RequestInit) => {
      if (init?.method === "DELETE") {
        deletes.push(String(url));
        return json({ jobId: "j1", state: "Killed" });
      }
      if (String(url).endsWith("/background")) await new Promise<void>(resolve => (started = resolve));
      return json({ jobId: "j1", state: "Killed", result: completed });
    });
    const { speculator, workflowState, runs } = setup("eager");
    const record = speculator.afterStep(["model"])!;
    await Bun.sleep(5);
    workflowState.updateOperatorProperties("model", { code: "changed" });
    speculator.afterStep([]);
    started();
    await runs.get(record.runId)!.done;
    expect(deletes).toEqual([expect.stringMatching(/\/api\/execution\/background\/j1$/)]);
  });

  test("stopAll stops runs still going", async () => {
    fetchSpy.mockImplementation((() => new Promise<Response>(() => {})) as any);
    const { speculator } = setup("eager");
    const record = speculator.afterStep(["model"])!;
    speculator.stopAll();
    expect(record.cancelledAt).toBeDefined();
  });

  test("a full run leaves a stale speculative run unused", async () => {
    const { speculator, runs, workflowState } = setup("eager");
    const record = speculator.afterStep(["model"])!;
    await runs.get(record.runId)!.done;
    workflowState.updateOperatorProperties("gen", { code: "changed" });
    await speculator.runFull("agg");
    expect(record.usedAt).toBeUndefined();
  });
});

describe("withNextEdits", () => {
  test("requires nextEdits, hands it over, and runs the tool without it", async () => {
    const execute = mock(async (args: any) => `ran ${JSON.stringify(args)}`);
    const onNext = mock((_ids: string[]) => {});
    const wrapped: any = withNextEdits(
      tool({ description: "d", inputSchema: z.object({ operatorId: z.string() }), execute }),
      onNext
    );
    expect(wrapped.inputSchema.safeParse({ operatorId: "op1" }).success).toBe(false);
    expect(await wrapped.execute({ operatorId: "op1", nextEdits: ["op2"] }, {})).toBe('ran {"operatorId":"op1"}');
    expect(onNext).toHaveBeenCalledWith(["op2"]);
  });
});
