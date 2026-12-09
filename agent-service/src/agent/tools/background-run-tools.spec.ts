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
import { WorkflowState } from "../workflow-state";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import type { OperatorRunStats } from "../../types/execution";
import type { OperatorLink, OperatorPredicate } from "../../types/workflow";
import { executeOperatorAndFormat, type ExecutionConfig } from "./workflow-execution-tools";
import {
  chooseFromEstimate,
  heaviestOperator,
  MIN_SECONDS_WORTH_ESTIMATING,
  Placer,
  projectedLocalSeconds,
} from "./placement";
import { BackgroundRuns, createCheckBackgroundRunTool, createRunInBackgroundTool } from "./background-run-tools";

// --- fixtures -------------------------------------------------------------

function op(id: string, operatorType: string, inputs = 0, props: Record<string, any> = {}): OperatorPredicate {
  return {
    operatorID: id,
    operatorType,
    operatorVersion: "1",
    operatorProperties: props,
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

// gen (user-code source) -> model (user code) -> agg; also a cheap udf branch off gen
function makeState(): WorkflowState {
  const state = new WorkflowState();
  for (const o of [op("gen", "Udf"), op("model", "Udf", 1), op("agg", "Aggregate", 1), op("cheap", "Udf", 1)]) {
    state.addOperator(o);
  }
  state.addLink(link("gen", "model"));
  state.addLink(link("model", "agg"));
  state.addLink(link("gen", "cheap"));
  return state;
}

const config = (overrides: Partial<ExecutionConfig> = {}): ExecutionConfig => ({
  userToken: "tok",
  workflowId: 7,
  computingUnitId: 3,
  reuseResults: true,
  isReuseCandidate: t => t === "Udf",
  ...overrides,
});

const sampled = (ms: number, sampledRows = 40, sourceRows = 20000): OperatorRunStats => ({
  processingTimeMs: ms,
  numWorkers: 1,
  sampleRows: 40,
  sampledSourceRows: sampledRows,
  sourceRows,
});

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

const estimate = (localSeconds: number, predictions: any[], outOfRange: string | null = null) => ({
  text: "t",
  operatorId: "model",
  rows: 20000,
  localSeconds,
  outOfRange,
  predictions,
});

const completed = {
  success: true,
  state: "Completed",
  operators: {
    agg: {
      state: "Completed",
      inputTuples: 20000,
      outputTuples: 5,
      resultMode: "table",
      result: [{ __row_index__: 0, category: "books", score: "0.7" }],
      totalRowCount: 5,
      dataProcessingTimeMs: 100,
      numWorkers: 1,
    },
  },
  errors: [],
};

let fetchSpy: ReturnType<typeof spyOn>;
let validateSpy: ReturnType<typeof spyOn>;

beforeEach(() => {
  fetchSpy = spyOn(globalThis, "fetch").mockRejectedValue(new Error("unexpected fetch"));
  validateSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
    isValid: true,
  });
});

afterEach(() => {
  fetchSpy.mockRestore();
  validateSpy.mockRestore();
});

const url = (i: number) => String(fetchSpy.mock.calls[i][0]);
const body = (i: number) => JSON.parse((fetchSpy.mock.calls[i][1] as RequestInit).body as string);

// --- placement ------------------------------------------------------------

describe("projectedLocalSeconds", () => {
  test("scales a sample's busy time to the full input", () => {
    expect(projectedLocalSeconds(sampled(2000, 40, 20000))).toBe(1000);
  });
  test("divides by workers, and takes a full local run's busy time as it is", () => {
    expect(projectedLocalSeconds({ processingTimeMs: 90_000, numWorkers: 3 })).toBe(30);
  });
  test("knows nothing from a full run on a site, or without stats", () => {
    expect(projectedLocalSeconds({ processingTimeMs: 1000, site: "g4dn.xlarge" })).toBeUndefined();
    expect(projectedLocalSeconds(undefined)).toBeUndefined();
    expect(projectedLocalSeconds({ processingTimeMs: 1000, sampleRows: 40 })).toBeUndefined();
  });
});

describe("heaviestOperator", () => {
  test("picks the user-code operator with an input that projects longest, not the source", () => {
    const stats: Record<string, OperatorRunStats> = { gen: sampled(99_000), model: sampled(2000) };
    const h = heaviestOperator(
      makeState(),
      "agg",
      t => t === "Udf",
      id => stats[id]
    );
    expect(h).toEqual({ operatorId: "model", projectedSeconds: 1000 });
  });
  test("falls back to the first candidate when none has stats, and ignores other branches", () => {
    expect(
      heaviestOperator(
        makeState(),
        "agg",
        t => t === "Udf",
        () => undefined
      )
    ).toEqual({
      operatorId: "model",
      projectedSeconds: undefined,
    });
  });
  test("finds nothing when no candidate is upstream", () => {
    const state = new WorkflowState();
    state.addOperator(op("src", "Csv"));
    expect(
      heaviestOperator(
        state,
        "src",
        t => t === "Udf",
        () => undefined
      )
    ).toBeUndefined();
  });
});

describe("chooseFromEstimate", () => {
  test("rents the fastest site under its hour limit when it is clearly faster", () => {
    const p = chooseFromEstimate(
      "model",
      estimate(1000, [
        { machine: "c7i.4xlarge", seconds: 700, usd: 0.1, startupSeconds: 110, overLimit: false },
        { machine: "g4dn.xlarge", seconds: 300, usd: 0.05, startupSeconds: 210, overLimit: false },
        { machine: "tiny", seconds: 100, usd: 0.01, startupSeconds: 10, overLimit: true },
      ]),
      3600
    );
    expect(p.site).toBe("g4dn.xlarge");
    expect(p.note).toContain("model runs on g4dn.xlarge");
  });
  test("stays local when the best site saves too little, or none is predicted", () => {
    expect(
      chooseFromEstimate(
        "model",
        estimate(300, [{ machine: "g", seconds: 290, usd: 0, startupSeconds: 1, overLimit: false }]),
        3600
      ).site
    ).toBeNull();
    const none = chooseFromEstimate("model", estimate(300, [], "outside the training data"), 3600);
    expect(none.site).toBeNull();
    expect(none.note).toContain("outside the training data");
  });
  test("never picks an option the run's time limit would kill", () => {
    // the 240 s sync limit: the GPU's start-up alone nearly fills it
    const gpu = { machine: "g4dn.xlarge", seconds: 300, usd: 0.05, startupSeconds: 210, overLimit: false };
    const p = chooseFromEstimate("model", estimate(1000, [gpu]), 240);
    expect(p.site).toBeNull();
    expect(p.note).toBe(
      "model stays on the default computing unit (16.7 min there): no site is predicted to finish within the " +
        "run's 4.0 min limit"
    );
  });
  test("rents even a small saving when the default unit cannot finish within the limit", () => {
    const cpu = { machine: "c7i.12xlarge", seconds: 200, usd: 0.1, startupSeconds: 110, overLimit: false };
    expect(chooseFromEstimate("model", estimate(230, [cpu]), 3600).site).toBeNull();
    expect(chooseFromEstimate("model", estimate(250, [cpu]), 240).site).toBe("c7i.12xlarge");
  });
});

describe("Placer", () => {
  const placer = (stats: Record<string, OperatorRunStats>, predictorEndpoint?: string) =>
    new Placer({
      workflowState: makeState(),
      getConfig: () => config(),
      predictorEndpoint,
      lastRunStats: id => stats[id],
    });

  test("keeps a quick operator local without asking the predictor", async () => {
    const p = await placer({ model: sampled(10) }, "http://p").place("agg", 3600);
    expect(p.site).toBeNull();
    expect(p.note).toContain("too short to rent");
    expect(fetchSpy).not.toHaveBeenCalled();
    expect(MIN_SECONDS_WORTH_ESTIMATING).toBeGreaterThan(5);
  });

  test("asks the predictor once per operator version, beside the agent's runs, and places the operator", async () => {
    fetchSpy.mockImplementation(async () =>
      json(estimate(1000, [{ machine: "g4dn.xlarge", seconds: 300, usd: 0.05, startupSeconds: 210, overLimit: false }]))
    );
    const pl = placer({ model: sampled(2000) }, "http://p");
    const settings = await pl.placeFullRun("agg", { dataTransferBatchSize: 400, operatorSites: { other: "x" } }, 3600);
    expect(settings.operatorSites).toEqual({ other: "x", model: "g4dn.xlarge" });
    await pl.place("agg", 3600);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(url(0)).toBe("http://p/estimate");
    expect(body(0)).toMatchObject({ operatorId: "model", json: true });
    expect(body(0).runUrl).toEndWith("/api/execution/7/3/run?detached=true");
  });

  test("stays local when the estimate fails, and tries again next time", async () => {
    fetchSpy.mockImplementation(async () => new Response("KeyError", { status: 500 }));
    const pl = placer({ model: sampled(2000) }, "http://p");
    const p = await pl.place("agg", 3600);
    expect(p.site).toBeNull();
    expect(p.note).toContain("the estimate failed");
    await pl.place("agg", 3600);
    expect(fetchSpy).toHaveBeenCalledTimes(2);
  });

  test("estimates the operator as it was when the target was taken, not after a later edit", async () => {
    fetchSpy.mockImplementation(async () => json(estimate(1000, [])));
    const state = makeState();
    const pl = new Placer({
      workflowState: state,
      getConfig: () => config(),
      predictorEndpoint: "http://p",
      lastRunStats: () => sampled(2000),
    });
    const target = pl.target("agg");
    state.updateOperatorProperties("model", { code: "edited later" });
    await pl.decide(target, 3600);
    const sent = body(0).logicalPlan.operators.find((o: any) => o.operatorID === "model");
    expect(sent.code).toBeUndefined();
  });

  test("takes a site off the placed operator when it stays local", async () => {
    const pl = placer({ model: sampled(10) }, "http://p");
    const settings = await pl.placeFullRun("agg", { dataTransferBatchSize: 400, operatorSites: { model: "x" } }, 3600);
    expect(settings.operatorSites).toEqual({});
  });

  test("places nothing without a predictor", async () => {
    const p = await placer({ model: sampled(2000) }).place("agg", 3600);
    expect(p).toMatchObject({ operatorId: "model", site: null });
  });
});

describe("executeOperatorAndFormat with placeFullRun", () => {
  test("places a full run but not a sampled one", async () => {
    const placeFullRun = mock(async (_id: string, s: any) => ({ ...s, operatorSites: { model: "g4dn.xlarge" } }));
    fetchSpy.mockImplementation(async () => json(completed));
    await executeOperatorAndFormat(makeState(), config({ placeFullRun }), "agg");
    expect(placeFullRun).toHaveBeenCalledTimes(1);
    expect(body(0).workflowSettings.operatorSites).toEqual({ model: "g4dn.xlarge" });
    await executeOperatorAndFormat(makeState(), config({ placeFullRun }), "agg", { sampleRows: 40 });
    expect(placeFullRun).toHaveBeenCalledTimes(1);
  });
});

describe("executeOperatorAndFormat with runFullInBackground", () => {
  test("hands a full run to the background lane but runs a sampled one in sync", async () => {
    const runFullInBackground = mock(async (id: string) => `Executed operator ${id} in the background`);
    fetchSpy.mockImplementation(async () => json(completed));
    const text = await executeOperatorAndFormat(makeState(), config({ runFullInBackground }), "agg");
    expect(text).toBe("Executed operator agg in the background");
    expect(fetchSpy).not.toHaveBeenCalled();
    await executeOperatorAndFormat(makeState(), config({ runFullInBackground }), "agg", { sampleRows: 40 });
    expect(runFullInBackground).toHaveBeenCalledTimes(1);
    expect(url(0)).toEndWith("/run");
  });

  test("holds the workflow's lock, so two full runs go one after the other", async () => {
    const order: string[] = [];
    let finishFirst = () => {};
    const runFullInBackground = mock(async (id: string) => {
      order.push(`start ${id}`);
      if (id === "agg") await new Promise<void>(r => (finishFirst = r));
      order.push(`end ${id}`);
      return id;
    });
    const first = executeOperatorAndFormat(makeState(), config({ runFullInBackground }), "agg");
    const second = executeOperatorAndFormat(makeState(), config({ runFullInBackground }), "model");
    await Bun.sleep(5);
    expect(order).toEqual(["start agg"]);
    finishFirst();
    await Promise.all([first, second]);
    expect(order).toEqual(["start agg", "end agg", "start model", "end model"]);
  });
});

// --- background runs ------------------------------------------------------

describe("BackgroundRuns", () => {
  function setup(stats: Record<string, OperatorRunStats> = {}) {
    const workflowState = makeState();
    const onResult = mock(() => {});
    const placer = new Placer({
      workflowState,
      getConfig: () => config(),
      predictorEndpoint: "http://p",
      lastRunStats: id => stats[id],
    });
    const runs = new BackgroundRuns({ workflowState, getConfig: () => config(), placer, onResult });
    return { workflowState, runs, onResult };
  }

  test("starts the run on the engine, follows it, and formats its result", async () => {
    const statuses = [
      json({
        jobId: "j1",
        state: "Running",
        elapsedSeconds: 0,
        progress: { model: { state: "Running", inputRows: 0 } },
      }),
      json({
        jobId: "j1",
        state: "Running",
        elapsedSeconds: 60,
        progress: { model: { state: "Running", inputRows: 5000 } },
      }),
      json({ jobId: "j1", state: "Completed", elapsedSeconds: 250, result: completed }),
    ];
    fetchSpy.mockImplementation(async () => statuses.shift()!);
    const { runs, onResult } = setup({ model: sampled(10) });
    const run = runs.start("agg", "auto");
    if ("error" in run) throw new Error(run.error);
    await run.done;
    expect(url(0)).toEndWith("/api/execution/7/3/background");
    const request = body(0);
    expect(request.targetOperatorIds).toEqual(["agg"]);
    expect(request.timeoutSeconds).toBe(3600);
    expect(request.logicalPlan.opsToViewResult).toEqual(expect.arrayContaining(["agg", "model"]));
    expect(request.logicalPlan.operators.some((o: any) => o.operatorType === "Limit")).toBe(false);
    expect(url(1)).toEndWith("/api/execution/background/j1?waitSeconds=60");
    expect(run.output).toBeDefined();
    const text = runs.describe(run);
    expect(text).toStartWith("Background run bg1 of agg (full data) ended after");
    expect(text).toContain("model stays on the default computing unit");
    expect(text).toContain("Output table shape: (5,");
    expect(onResult).toHaveBeenCalled();
  });

  test("runAndWait runs with automatic placement and returns the result with where it ran", async () => {
    fetchSpy.mockImplementation(async () =>
      json({ jobId: "j1", state: "Completed", elapsedSeconds: 250, result: completed })
    );
    const { runs } = setup({ model: sampled(10) });
    const text = await runs.runAndWait("agg");
    expect(url(0)).toEndWith("/api/execution/7/3/background");
    expect(text).toStartWith("Executed operator agg");
    expect(text).toContain("Output table shape: (5,");
    expect(text).not.toContain("has changed since");
  });

  test("runAndWait stops waiting with an AbortError when the agent is stopped", async () => {
    fetchSpy.mockImplementation(() => new Promise<Response>(() => {}));
    const { runs } = setup({ model: sampled(10) });
    const controller = new AbortController();
    const waiting = runs.runAndWait("agg", controller.signal);
    controller.abort();
    await expect(waiting).rejects.toMatchObject({ name: "AbortError" });
  });

  test("runAndWait notes a result for an earlier version of the workflow", async () => {
    const { runs, workflowState } = setup({ model: sampled(10) });
    fetchSpy.mockImplementation(async () => {
      workflowState.updateOperatorProperties("model", { code: "changed" });
      return json({ jobId: "j1", state: "Completed", elapsedSeconds: 250, result: completed });
    });
    expect(await runs.runAndWait("agg")).toContain("has changed since this run started");
  });

  test("runAndWait does not start the engine run when stopped while placing", async () => {
    const controller = new AbortController();
    fetchSpy.mockImplementation(async () => {
      controller.abort();
      return json(estimate(1000, []));
    });
    const { runs } = setup({ model: sampled(2000) });
    await expect(runs.runAndWait("agg", controller.signal)).rejects.toMatchObject({ name: "AbortError" });
    await Bun.sleep(5);
    expect(fetchSpy.mock.calls.some((c: unknown[]) => String(c[0]).endsWith("/background"))).toBe(false);
  });

  test("runAndWait returns the error for an operator it cannot run", async () => {
    const { runs } = setup();
    expect(await runs.runAndWait("missing")).toStartWith("[ERROR]");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("runs the heaviest operator on a named site without estimating", async () => {
    fetchSpy.mockImplementation(async () =>
      json({ jobId: "j2", state: "Completed", elapsedSeconds: 1, result: completed })
    );
    const { runs } = setup();
    const run = runs.start("agg", "g5.xlarge");
    if ("error" in run) throw new Error(run.error);
    await run.done;
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(body(0).workflowSettings.operatorSites).toEqual({ model: "g5.xlarge" });
  });

  test("reports an engine refusal as the run's result", async () => {
    fetchSpy.mockImplementation(async () => new Response("a warehouse must be selected", { status: 400 }));
    const { runs } = setup();
    const run = runs.start("agg", "local");
    if ("error" in run) throw new Error(run.error);
    await run.done;
    expect(runs.describe(run)).toContain("Background run failed:");
    expect(runs.describe(run)).toContain("400 a warehouse must be selected");
  });

  test("reports a run the engine refused at start, with the engine's reason", async () => {
    fetchSpy.mockImplementation(async () =>
      json({
        jobId: "",
        state: "Error",
        elapsedSeconds: 0,
        result: { success: false, state: "Error", operators: {}, errors: ["3 background runs are already running"] },
      })
    );
    const { runs } = setup();
    const run = runs.start("agg", "local");
    if ("error" in run) throw new Error(run.error);
    await run.done;
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(runs.describe(run)).toContain("3 background runs are already running");
  });

  test("says when the workflow changed since the run started", async () => {
    // The engine never answers: the run stays in flight.
    fetchSpy.mockImplementation(() => new Promise<Response>(() => {}) as any);
    const { runs, workflowState } = setup();
    const run = runs.start("agg", "local");
    if ("error" in run) throw new Error(run.error);
    expect(runs.describe(run)).not.toContain("has changed");
    workflowState.updateOperatorProperties("model", { code: "new" });
    expect(runs.describe(run)).toContain("has changed since this run started");
  });

  test("does not record a result that finished after the workflow changed", async () => {
    let finish!: () => void;
    const gate = new Promise<void>(resolve => (finish = resolve));
    fetchSpy.mockImplementation(async () => {
      await gate;
      return json({ jobId: "j5", state: "Completed", elapsedSeconds: 3, result: completed });
    });
    const { runs, workflowState, onResult } = setup();
    const run = runs.start("agg", "local");
    if ("error" in run) throw new Error(run.error);
    workflowState.updateOperatorProperties("model", { code: "new" });
    finish();
    await run.done;
    expect(runs.describe(run)).toContain("has changed since this run started");
    expect(onResult).not.toHaveBeenCalled();
  });

  test("tools: refuse an unknown named site before starting anything", async () => {
    fetchSpy.mockImplementation(async () =>
      json({ enabled: true, remainingBudgetUsd: 5, sites: [{ name: "g4dn.xlarge" }] })
    );
    const { runs, workflowState } = setup();
    const start = createRunInBackgroundTool(runs, workflowState, () => config());
    const out = await (start as any).execute({ operatorId: "agg", placement: "g5xlarge" }, {});
    expect(out).toContain('Unknown execution site "g5xlarge"');
    expect(runs.list()).toHaveLength(0);
  });

  test("tools: start, list, and wait for a run", async () => {
    fetchSpy.mockImplementation(async () =>
      json({ jobId: "j4", state: "Completed", elapsedSeconds: 3, result: completed })
    );
    const { runs, workflowState } = setup();
    const start = createRunInBackgroundTool(runs, workflowState, () => config());
    const check = createCheckBackgroundRunTool(runs);
    const exec = (t: any, a: any) => t.execute(a, {});
    expect(await exec(start, { operatorId: "nope" })).toContain("Operator nope not found");
    expect(await exec(check, {})).toBe("No background runs.");
    expect(await exec(start, { operatorId: "agg", placement: "local" })).toStartWith(
      "Started background run bg1 of agg"
    );
    const done = await exec(check, { runId: "bg1", waitSeconds: 5 });
    expect(done).toContain("ended after");
    expect(await exec(check, {})).toStartWith("Background run bg1 of agg (full data) ended after");
    expect(await exec(check, { runId: "bg9" })).toContain("No background run bg9");
  });
});
