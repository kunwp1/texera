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
import {
  executeOperatorAndFormat,
  executeWorkflowCancellable,
  limitSources,
  createEstimateOperatorPerformanceTool,
  createExecuteOperatorTool,
  type ExecutionConfig,
  siteLossNote,
} from "./workflow-execution-tools";
import { WorkflowState } from "../workflow-state";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import {
  ConsoleMessageType,
  OperatorState,
  WorkflowExecutionState,
  WorkflowFatalErrorType,
  type OperatorExecutionSummary,
  type Tuple,
  type WorkflowExecutionSummary,
  type WorkflowFatalError,
} from "../../types/execution";
import type { OperatorLink, OperatorPredicate } from "../../types/workflow";

// --- fixtures -------------------------------------------------------------

// Build an engine-style Tuple (all-STRING schema) from a column->value record.
function recordToTuple(row: Record<string, unknown>): Tuple {
  return {
    schema: { attributes: Object.keys(row).map(name => ({ attributeName: name, attributeType: "string" })) },
    fields: Object.values(row),
  };
}

function makeOperator(id: string, overrides: Partial<OperatorPredicate> = {}): OperatorPredicate {
  return {
    operatorID: id,
    operatorType: "TestOp",
    operatorVersion: "1",
    operatorProperties: {},
    inputPorts: [],
    outputPorts: [{ portID: "out-0" }],
    showAdvanced: false,
    ...overrides,
  };
}

function makeLink(source: string, sourcePort: string, target: string, targetPort: string): OperatorLink {
  return {
    linkID: `${source}.${sourcePort}->${target}.${targetPort}`,
    source: { operatorID: source, portID: sourcePort },
    target: { operatorID: target, portID: targetPort },
  };
}

function makeState(...operators: OperatorPredicate[]): WorkflowState {
  const state = new WorkflowState();
  for (const op of operators) state.addOperator(op);
  return state;
}

// A valid two-operator DAG: src (no inputs) --> tgt (one required input).
function makeLinearState(): { state: WorkflowState; source: string; target: string } {
  const source = "src";
  const target = "tgt";
  const state = makeState(
    makeOperator(source),
    makeOperator(target, { inputPorts: [{ portID: "in-0", disallowMultiInputs: true }] })
  );
  state.addLink(makeLink(source, "out-0", target, "in-0"));
  return { state, source, target };
}

function makeConfig(overrides: Partial<ExecutionConfig> = {}): ExecutionConfig {
  return { userToken: "tok", workflowId: 1, ...overrides };
}

function makeFatal(message: string): WorkflowFatalError {
  return {
    type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
    timestamp: { seconds: 0, nanos: 0 },
    message,
    details: "",
    operatorId: "",
    workerId: "",
  };
}

// --- fetch / metadata stubbing -------------------------------------------

// The timing that follows "Executed operator X" varies with the clock; these tests check the rest.
const stripRunLine = (out: string) =>
  out.replace(/ on the default computing unit; the run took [\d.]+ s end to end, including any machine start-up\./, "");

let fetchSpy: ReturnType<typeof spyOn>;
let validateSpy: ReturnType<typeof spyOn>;

function setFetchResolving(value: Response): void {
  fetchSpy.mockResolvedValue(value);
}

function setFetchRejecting(error: Error): void {
  fetchSpy.mockRejectedValue(error);
}

// The JSON body of the nth fetch the code under test issued.
function requestBody(callIndex = 0): any {
  return JSON.parse((fetchSpy.mock.calls[callIndex][1] as RequestInit).body as string);
}

// Project a canonical summary onto the backend's legacy wire JSON, which is what
// fetch still returns and what `adaptLegacySyncExecutionResult` converts back.
function toLegacyResponse(summary: WorkflowExecutionSummary) {
  return {
    success: summary.state === WorkflowExecutionState.COMPLETED,
    state: summary.state,
    operators: Object.fromEntries(
      Object.entries(summary.operators).map(([operatorId, operator]) => {
        const resultSummary = operator.resultSummary;
        const error =
          operator.errorMessages
            .map(item => item.message)
            .filter(Boolean)
            .join("; ") || undefined;
        const result = resultSummary?.sampleTuples.map(([rowIndex, tuple]) => ({
          __row_index__: rowIndex,
          ...Object.fromEntries(
            tuple.schema.attributes.map((attribute, index) => [attribute.attributeName, tuple.fields[index]])
          ),
        }));

        return [
          operatorId,
          {
            state: operator.state,
            inputTuples: 0,
            outputTuples: resultSummary?.totalTuplesCount ?? 0,
            resultMode: resultSummary?.resultMode.type === "SetSnapshotMode" ? "visualization" : "table",
            result,
            totalRowCount: resultSummary?.totalTuplesCount,
            consoleLogs: operator.consoleMessages ? [...operator.consoleMessages] : undefined,
            error,
          },
        ];
      })
    ),
    errors: summary.errors.map(error => error.message),
  };
}

// An ok Response carrying raw legacy wire JSON (for legacy-only fields the canonical model lacks).
function legacyJsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

function jsonResponse(summary: WorkflowExecutionSummary): Response {
  return legacyJsonResponse(toLegacyResponse(summary));
}

// Invoke the AI-SDK tool's execute without constructing full ToolCallOptions.
function runTool(executeTool: { execute?: unknown }, operatorId: string): Promise<string> {
  return (executeTool.execute as (a: { operatorId: string }, o: object) => Promise<string>)({ operatorId }, {});
}

beforeEach(() => {
  // Default: any unexpected network call fails loudly instead of hitting localhost.
  fetchSpy = spyOn(globalThis, "fetch").mockRejectedValue(new Error("unexpected fetch"));
  // Default: every operator's schema validates, so validation never short-circuits.
  validateSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
    isValid: true,
  });
});

afterEach(() => {
  fetchSpy.mockRestore();
  validateSpy.mockRestore();
});

// --- tests ----------------------------------------------------------------

describe("executeOperatorAndFormat - pre-flight guards", () => {
  test("returns an error when the workflow is empty", async () => {
    const out = await executeOperatorAndFormat(new WorkflowState(), makeConfig(), "missing");
    expect(out).toBe("[ERROR] Cannot execute: workflow has no operators.");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("returns an error when the target operator is absent from a non-empty workflow", async () => {
    // The sub-DAG built for a non-existent target contains no operators.
    const out = await executeOperatorAndFormat(makeState(makeOperator("other")), makeConfig(), "missing");
    expect(out).toBe("[ERROR] Cannot execute: workflow has no operators.");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("blocks on the target operator's schema validation errors", async () => {
    const { state, target } = makeLinearState();
    validateSpy.mockReturnValue({ isValid: false, messages: { attributeName: "must not be empty" } });

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe(`[ERROR] Operator ${target}:\n  - attributeName: must not be empty`);
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("merges schema and connection violations into one blocking message", async () => {
    validateSpy.mockReturnValue({ isValid: false, messages: { limit: "must be a number" } });
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0" }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe(
      "[ERROR] Operator solo:\n  - limit: must be a number\n  - inputs: in-0 requires at least 1 input, has 0."
    );
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("blocks when a disallow-multi-input port has no incoming link", async () => {
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0", disallowMultiInputs: true }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe("[ERROR] Operator solo:\n  - inputs: in-0 requires 1 input, has 0.");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("blocks when a regular input port has no incoming link", async () => {
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0" }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe("[ERROR] Operator solo:\n  - inputs: in-0 requires at least 1 input, has 0.");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("rejects a single-input port that has more than one incoming link, naming it by display name", async () => {
    const dst = makeOperator("dst", {
      inputPorts: [{ portID: "in-0", displayName: "Left", disallowMultiInputs: true }],
    });
    const state = makeState(makeOperator("a"), makeOperator("b"), dst);
    state.addLink(makeLink("a", "out-0", "dst", "in-0"));
    state.addLink(makeLink("b", "out-0", "dst", "in-0"));

    const out = await executeOperatorAndFormat(state, makeConfig(), "dst");
    expect(out).toBe("[ERROR] Operator dst:\n  - inputs: Left requires 1 input, has 2.");
    expect(fetchSpy).not.toHaveBeenCalled();
  });
});

describe("executeOperatorAndFormat - successful runs", () => {
  test("renders the shape, warnings, gaps, and every cell type", async () => {
    const { state, source, target } = makeLinearState();

    const sampleTuples: [number, Tuple][] = [
      [
        0,
        recordToTuple({
          num: 1,
          bool: true,
          str: "hello",
          nil: null,
          nullstr: "NULL",
          escaped: "a\tb\nc",
          obj: { k: 1 },
        }),
      ],
      [
        3, // gap after 0 -> a "..." separator row is inserted
        recordToTuple({
          num: 2,
          bool: false,
          str: "world",
          nil: null,
          nullstr: "kept",
          escaped: "plain",
          obj: [1, 2],
        }),
      ],
    ];

    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples, totalTuplesCount: 10 },
          consoleMessages: [
            { msgType: ConsoleMessageType.PRINT, title: "WARNING: truncated output", message: "" },
            { msgType: ConsoleMessageType.PRINT, title: "just info, not a warning", message: "" },
          ],
        },
        [source]: { state: OperatorState.COMPLETED, errorMessages: [] },
        // An errored sibling: the notify loop must skip it (covers the false branch).
        ghost: { state: OperatorState.FAILED, errorMessages: [makeFatal("ignored")] },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });

    expect(out).toContain(`Executed operator ${target}`);
    expect(out).toContain("Output table shape: (10, 7)");
    expect(out).toContain("WARNING: truncated output");
    expect(out).not.toContain("just info");
    expect(out).toContain("NaN"); // null cell
    expect(out).toContain("a\\tb\\nc"); // tab/newline escaped
    expect(out).toContain('{"k":1}'); // object serialized
    expect(out).toContain("...\t"); // gap separator

    // Notified for the two clean operators only.
    const notified = onResult.mock.calls.map(c => (c as unknown as [string])[0]);
    expect(notified.sort()).toEqual([source, target]);
  });

  test("renders backend row indices, inserting an ellipsis row where they skip", async () => {
    const state = makeState(makeOperator("op1"));
    setFetchResolving(
      legacyJsonResponse({
        success: true,
        state: "Completed",
        operators: {
          op1: {
            state: "Completed",
            inputTuples: 0,
            outputTuples: 4,
            resultMode: "table",
            totalRowCount: 4,
            result: [
              { __row_index__: 0, a: 1, b: "x" },
              { __row_index__: 1, a: null, b: "NULL" },
              { __row_index__: 10, a: true, b: "has\ttab\nand newline" },
              { __row_index__: 11, a: { k: 1 } }, // a column missing from the row renders as an empty cell
            ],
          },
        },
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(stripRunLine(out).split("\n")).toEqual([
      "Executed operator op1",
      "Output table shape: (4, 2)", // __row_index__ is internal and not counted as a column
      "\ta\tb",
      "0\t1\tx",
      "1\tNaN\tNaN",
      "...\t...\t...",
      "10\ttrue\thas\\ttab\\nand newline",
      '11\t{"k":1}\t',
    ]);
  });

  test("renders only the output shape, taking totalRowCount over outputTuples; input-port shapes are not rendered", async () => {
    const dst = makeOperator("dst", { inputPorts: [{ portID: "in-0" }, { portID: "in-1" }] });
    const state = makeState(makeOperator("a"), makeOperator("b"), dst);
    state.addLink(makeLink("a", "out-0", "dst", "in-0"));
    state.addLink(makeLink("b", "out-0", "dst", "in-1"));
    setFetchResolving(
      legacyJsonResponse({
        success: true,
        state: "Completed",
        operators: {
          dst: {
            state: "Completed",
            inputTuples: 0,
            outputTuples: 99,
            resultMode: "table",
            totalRowCount: 4,
            // Legacy-only field: the adapter drops it, so it must not leak into the tool text.
            inputPortShapes: [
              { portIndex: 1, rows: 20, columns: 2 },
              { portIndex: 0, rows: 5, columns: 3 },
            ],
            result: [{ x: 1 }],
          },
        },
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "dst");

    expect(stripRunLine(out)).toBe("Executed operator dst\nOutput table shape: (4, 1)\n\tx\n0\t1");
    expect(out).not.toContain("Input operator");
  });

  test("falls back to outputTuples for the row count and derives warnings from WARNING-titled console messages", async () => {
    const state = makeState(makeOperator("op1"));
    setFetchResolving(
      legacyJsonResponse({
        success: true,
        state: "Completed",
        operators: {
          op1: {
            state: "Completed",
            inputTuples: 0,
            outputTuples: 3,
            resultMode: "table",
            // The legacy `warnings` field is no longer a source of warnings.
            warnings: ["legacy warning"],
            consoleLogs: [
              { msgType: "PRINT", title: "WARNING: result truncated", message: "" },
              { msgType: "PRINT", title: "just info", message: "" },
            ],
            result: [{ x: 1 }],
          },
        },
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(stripRunLine(out).split("\n").slice(0, 3)).toEqual([
      "Executed operator op1",
      "Output table shape: (3, 1)",
      "WARNING: result truncated",
    ]);
    expect(out).not.toContain("legacy warning");
    expect(out).not.toContain("just info");
  });

  test("returns a placeholder when the operator produced no result summary", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: { [target]: { state: OperatorState.COMPLETED, errorMessages: [] } },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe("(no result data)");
  });

  test("emits only the summary and shape line when the result has zero sample tuples", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples: [], totalTuplesCount: 0 },
        },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(stripRunLine(out)).toBe(`Executed operator ${target}\nOutput table shape: (0, 0)`);
  });

  test("truncates output that exceeds the character budget, keeping the header plus head and tail rows", async () => {
    const { state, target } = makeLinearState();
    const sampleTuples: [number, Tuple][] = Array.from({ length: 12 }, (_, i) => [
      i,
      recordToTuple({ col: `value-${i}` }),
    ]);
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples, totalTuplesCount: 12 },
        },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const out = await executeOperatorAndFormat(state, makeConfig({ maxOperatorResultCharLimit: 40 }), target);

    // A 40-char budget minus the header leaves room for one head row and one tail row.
    expect(stripRunLine(out).split("\n")).toEqual([
      `Executed operator ${target}`,
      "Output table shape: (12, 1)",
      "\tcol",
      "0\tvalue-0",
      "11\tvalue-11",
    ]);
  });

  test("redacts visualization payloads from tool text without mutating the stored result", async () => {
    const { state, target } = makeLinearState();
    const html = `<div>${"x".repeat(200)}</div>`;
    const json = JSON.stringify({ points: "y".repeat(200) });
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "SetSnapshotMode" },
            sampleTuples: [[0, recordToTuple({ "html-content": html, "json-content": json, label: "chart" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = mock((_operatorId: string, _info: OperatorExecutionSummary) => {});
    const out = await executeOperatorAndFormat(state, makeConfig({ maxOperatorResultCharLimit: 80 }), target, {
      onResult,
    });

    expect(out).toContain("<skipped: visualization content>");
    expect(out).not.toContain(html);
    expect(out).not.toContain(json);

    const notified = onResult.mock.calls.find(([operatorId]) => operatorId === target)?.[1];
    expect(notified?.resultSummary?.sampleTuples[0][1].fields).toContain(html);
    expect(notified?.resultSummary?.sampleTuples[0][1].fields).toContain(json);
  });
});

describe("executeOperatorAndFormat - execution failures", () => {
  test("formats per-operator errors and notifies with a synthetic failure summary (FAILED)", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.FAILED,
      operators: {
        [target]: { state: OperatorState.FAILED, errorMessages: [makeFatal("kaboom")] },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });

    expect(out).toContain("[ERROR]");
    expect(out).toContain("Execution error:");
    expect(out).toContain(`${target}: kaboom`);

    expect(onResult).toHaveBeenCalledTimes(1);
    const [, info] = onResult.mock.calls[0] as unknown as [string, OperatorExecutionSummary];
    expect(info.state).toBe(OperatorState.FAILED);
    expect(info.errorMessages[0].type.name).toBe(WorkflowFatalErrorType.EXECUTION_FAILURE);
    expect(info.errorMessages[0].message).toContain("kaboom");
  });

  test("formats compilation errors under their own heading when the run state is CompilationFailed", async () => {
    const state = makeState(makeOperator("op1"));
    setFetchResolving(
      legacyJsonResponse({
        success: false,
        state: "CompilationFailed",
        operators: {},
        compilationErrors: { op1: "type mismatch" },
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out).toBe("[ERROR] Execution failed due to the following error:\nCompilation error:\n  type mismatch");
  });

  test("keeps compilation errors apart from other workflow-level errors", async () => {
    const state = makeState(makeOperator("op1"));
    setFetchResolving(
      legacyJsonResponse({
        success: false,
        state: "Failed",
        operators: {},
        compilationErrors: { op1: "type mismatch" },
        errors: ["type mismatch", "worker crashed"],
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out).toBe(
      "[ERROR] Execution failed due to the following error:\nCompilation error:\n  type mismatch\nError:\n  worker crashed"
    );
  });

  test("reports a timeout when the workflow was KILLED, ignoring any accompanying errors", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.KILLED,
      operators: {},
      errors: [makeFatal("ignored")],
    };
    setFetchResolving(jsonResponse(summary));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Workflow execution was killed (timeout).");
    expect(out).not.toContain("ignored");
  });

  test("surfaces general errors when the HTTP request itself fails (ERROR state)", async () => {
    const { state, target } = makeLinearState();
    setFetchResolving(new Response("backend detail", { status: 500, statusText: "Server Error" }));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Execution request failed: 500 Server Error - backend detail");
  });

  test("surfaces a malformed legacy response (non-array result) as a general error", async () => {
    const state = makeState(makeOperator("op1"));
    setFetchResolving(
      legacyJsonResponse({
        success: true,
        state: "Completed",
        operators: {
          op1: { state: "Completed", inputTuples: 0, outputTuples: 0, resultMode: "table", result: { rows: [] } },
        },
      })
    );

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Invalid legacy sync-execution response");
  });

  test("surfaces the message when fetch rejects with a non-abort error", async () => {
    const { state, target } = makeLinearState();
    setFetchRejecting(new Error("network down"));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain("network down");
  });

  test("returns a 'no result' error when the operator is missing from a completed run", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {},
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain(`No result found for operator: ${target}`);
  });

  test("joins operator error messages when a completed run still reports operator errors", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: { state: OperatorState.FAILED, errorMessages: [makeFatal("e1"), makeFatal("e2")] },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Execution error:");
    expect(out).toContain(`${target}: e1; e2`);

    // The operator's own summary (not a synthetic one) is what gets notified.
    expect(onResult).toHaveBeenCalledTimes(1);
    const [notifiedId, info] = onResult.mock.calls[0] as unknown as [string, OperatorExecutionSummary];
    expect(notifiedId).toBe(target);
    expect(info.errorMessages.map(e => e.message)).toEqual(["e1; e2"]);
  });
});

describe("executeOperatorAndFormat - request construction", () => {
  test("sends the upstream sub-DAG with port ordinals resolved from each operator's port list", async () => {
    const src = makeOperator("src", {
      operatorProperties: { limit: 3 },
      outputPorts: [{ portID: "output-0" }, { portID: "output-1" }],
    });
    const dst = makeOperator("dst", { inputPorts: [{ portID: "input-0" }, { portID: "input-1" }] });
    const state = makeState(src, dst);
    state.addLink(makeLink("src", "output-1", "dst", "input-0"));
    // An unknown source port falls back to ordinal 0 rather than -1.
    state.addLink(makeLink("src", "output-9", "dst", "input-1"));
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));

    await executeOperatorAndFormat(
      state,
      makeConfig({ workflowId: 7, computingUnitId: 3, executionTimeoutMs: 4200 }),
      "dst"
    );

    expect(String(fetchSpy.mock.calls[0][0])).toBe("http://localhost:8085/api/execution/7/3/run");
    expect((fetchSpy.mock.calls[0][1] as RequestInit).headers).toMatchObject({ Authorization: "Bearer tok" });

    const body = requestBody();
    expect(body.executionName).toBe("agent-execution");
    // 4200 rather than a round 4500: with 4500 the assertion holds for ceil, round *and*
    // floor-plus-one, so it would not notice the rounding being changed. 4200 separates them.
    expect(body.timeoutSeconds).toBe(5);
    expect(body.targetOperatorIds).toEqual(["dst"]);
    expect(body.logicalPlan.opsToViewResult).toEqual(["dst"]);
    expect(body.logicalPlan.links).toEqual([
      {
        fromOpId: "src",
        fromPortId: { id: 1, internal: false },
        toOpId: "dst",
        toPortId: { id: 0, internal: false },
      },
      {
        fromOpId: "src",
        fromPortId: { id: 0, internal: false },
        toOpId: "dst",
        toPortId: { id: 1, internal: false },
      },
    ]);
    // Operator properties are flattened into the wire operator alongside its ports.
    expect(body.logicalPlan.operators).toContainEqual(
      expect.objectContaining({ operatorID: "src", operatorType: "TestOp", limit: 3 })
    );
  });

  test("with reuse on, every operator may be reused and user-code operators' results are kept", async () => {
    const src = makeOperator("src", { operatorType: "CSVFileScan" });
    const udf = makeOperator("udf", { operatorType: "PythonUDFV2" });
    const dst = makeOperator("dst", { operatorType: "Aggregate" });
    const state = makeState(src, udf, dst);
    state.addLink(makeLink("src", "output-0", "udf", "input-0"));
    state.addLink(makeLink("udf", "output-0", "dst", "input-0"));
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));

    await executeOperatorAndFormat(
      state,
      makeConfig({ reuseResults: true, isReuseCandidate: type => type === "PythonUDFV2" }),
      "dst"
    );

    const body = requestBody();
    expect(new Set(body.logicalPlan.opsToReuseResult)).toEqual(new Set(["src", "udf", "dst"]));
    expect(body.logicalPlan.opsToViewResult).toEqual(["dst", "udf"]);
    expect(body.targetOperatorIds).toEqual(["dst"]);

    fetchSpy.mockClear();
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));
    await executeOperatorAndFormat(state, makeConfig(), "dst");
    expect(requestBody().logicalPlan.opsToReuseResult).toEqual([]);
    expect(requestBody().logicalPlan.opsToViewResult).toEqual(["dst"]);
  });

  test("tells the agent which operators' stored results were reused", async () => {
    const state = makeState(makeOperator("dst"));
    setFetchResolving(
      legacyJsonResponse({
        success: true,
        state: "Completed",
        operators: {
          dst: { state: "Completed", outputTuples: 1, resultMode: "table", result: [{ x: 1 }], totalRowCount: 1 },
          udf: { state: "Completed", outputTuples: 1, resultMode: "table", result: [], reused: true },
        },
      })
    );
    const out = await executeOperatorAndFormat(state, makeConfig({ reuseResults: true }), "dst");
    expect(out.split("\n")[0]).toContain("the stored results of udf were reused from an earlier run");
  });

  test("the execute request carries the picked warehouse, and omits it when none is picked", async () => {
    // The last hop of the chain: the id has travelled request -> agent ->
    // delegate config -> here, and the backend refuses a run without it while
    // the feature is enabled (#7751).
    const state = makeState(makeOperator("dst"));
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));

    await executeOperatorAndFormat(state, makeConfig({ workflowId: 7, computingUnitId: 3, warehouseId: 42 }), "dst");
    expect(requestBody().warehouseId).toBe(42);

    fetchSpy.mockClear();
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));

    await executeOperatorAndFormat(state, makeConfig({ workflowId: 7, computingUnitId: 3 }), "dst");
    expect("warehouseId" in requestBody()).toBe(false);
  });

  test("sends the whole workflow, not an upstream slice, when the operator id is empty", async () => {
    // The plan builder only takes the sub-DAG path for a *truthy* target id, so an empty
    // operator id falls through to the "every operator" branch. `sink` and `orphan` are the
    // tell: neither is upstream of `mid`, so a sub-DAG walk would have dropped them.
    const src = makeOperator("src", {
      operatorProperties: { limit: 3 },
      outputPorts: [{ portID: "output-0" }, { portID: "output-1" }],
    });
    const mid = makeOperator("mid", { inputPorts: [{ portID: "input-0" }], outputPorts: [{ portID: "output-0" }] });
    const sink = makeOperator("sink", { inputPorts: [{ portID: "input-0" }, { portID: "input-1" }] });
    const orphan = makeOperator("orphan");
    const off = makeOperator("off", { isDisabled: true });
    const state = makeState(src, mid, sink, orphan, off);
    state.addLink(makeLink("src", "output-1", "mid", "input-0"));
    state.addLink(makeLink("mid", "output-0", "sink", "input-1"));
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));

    await executeOperatorAndFormat(state, makeConfig(), "");

    const body = requestBody();
    expect(body.logicalPlan.operators.map((op: { operatorID: string }) => op.operatorID).sort()).toEqual([
      // getAllEnabledOperators() does not filter on isDisabled, so `off` is sent too.
      "mid",
      "off",
      "orphan",
      "sink",
      "src",
    ]);
    expect(body.logicalPlan.operators).toContainEqual(
      expect.objectContaining({ operatorID: "src", operatorType: "TestOp", limit: 3, outputPorts: src.outputPorts })
    );
    expect(body.logicalPlan.links).toEqual([
      { fromOpId: "src", fromPortId: { id: 1, internal: false }, toOpId: "mid", toPortId: { id: 0, internal: false } },
      { fromOpId: "mid", fromPortId: { id: 0, internal: false }, toOpId: "sink", toPortId: { id: 1, internal: false } },
    ]);
    // The empty id matches no operator, so nothing is requested back.
    expect(body.logicalPlan.opsToViewResult).toEqual([]);

    // Contrast: a real id takes the sub-DAG path and keeps only what feeds it.
    fetchSpy.mockClear();
    setFetchResolving(legacyJsonResponse({ success: true, state: "Completed", operators: {} }));
    await executeOperatorAndFormat(state, makeConfig(), "mid");
    expect(
      requestBody()
        .logicalPlan.operators.map((op: { operatorID: string }) => op.operatorID)
        .sort()
    ).toEqual(["mid", "src"]);
  });
});

describe("executeOperatorAndFormat - abort and callback failures", () => {
  test("re-throws AbortError raised by the HTTP layer", async () => {
    const { state, target } = makeLinearState();
    const abortErr = new Error("aborted");
    abortErr.name = "AbortError";
    setFetchRejecting(abortErr);

    await expect(
      executeOperatorAndFormat(state, makeConfig(), target, { abortSignal: new AbortController().signal })
    ).rejects.toThrow("aborted");
  });

  test("wraps a throwing onResult callback into an error result", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ col: "v" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = () => {
      throw new Error("cb boom");
    };
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });
    expect(out).toContain("[ERROR] Execution failed: cb boom");
  });
});

describe("createExecuteOperatorTool", () => {
  test("resolves the config per invocation and forwards the operator id and onResult hook", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ col: "v" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setFetchResolving(jsonResponse(summary));

    const onResult = mock(() => {});
    let workflowId = 42;
    const getConfig = mock(() => makeConfig({ workflowId, computingUnitId: 2 }));

    const executeTool = createExecuteOperatorTool(state, getConfig, onResult);
    expect(typeof executeTool.execute).toBe("function");

    const out = await runTool(executeTool, target);
    // Invoked twice, with the workflow id changing in between. One invocation cannot tell
    // per-invocation resolution from a config captured once when the tool was built: the call
    // count is 1 either way. The second URL is what proves the later config is the one used.
    workflowId = 43;
    setFetchResolving(jsonResponse(summary)); // a Response body is single-use
    await runTool(executeTool, target);

    expect(getConfig).toHaveBeenCalledTimes(2);
    expect(out).toContain(`Executed operator ${target}`);
    expect(String(fetchSpy.mock.calls[0][0])).toContain("/api/execution/42/2/run");
    expect(String(fetchSpy.mock.calls[1][0])).toContain("/api/execution/43/2/run");
    expect(onResult).toHaveBeenCalledTimes(2);
    expect(onResult).toHaveBeenCalledWith(target, expect.anything());
  });
});

describe("createEstimateOperatorPerformanceTool", () => {
  const predictor = "http://predictor.test";

  test("rejects an unknown operator without calling the predictor", async () => {
    const { state } = makeLinearState();
    const out = await runTool(
      createEstimateOperatorPerformanceTool(state, () => makeConfig(), predictor),
      "nope"
    );
    expect(out).toContain("Operator nope not found");
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test("sends the operator's sub-plan and execution context, and returns the predictor's text", async () => {
    const { state, source, target } = makeLinearState();
    setFetchResolving(new Response("Estimated time and cost ...", { status: 200 }));

    const out = await runTool(
      createEstimateOperatorPerformanceTool(state, () => makeConfig({ workflowId: 7, computingUnitId: 3 }), predictor),
      target
    );

    expect(out).toBe("Estimated time and cost ...");
    expect(String(fetchSpy.mock.calls[0][0])).toBe(`${predictor}/estimate`);
    const body = requestBody();
    expect(body.operatorId).toBe(target);
    // detached: the predictor's sample runs neither stop nor are stopped by the agent's own runs
    expect(body.runUrl).toEndWith("/api/execution/7/3/run?detached=true");
    expect((fetchSpy.mock.calls[0][1] as RequestInit).headers).toMatchObject({ Authorization: "Bearer tok" });
    expect(body.logicalPlan.operators.map((op: { operatorID: string }) => op.operatorID).sort()).toEqual(
      [source, target].sort()
    );
  });

  test("reports a predictor error, and releases the workflow lock for the next execution", async () => {
    const { state, target } = makeLinearState();
    setFetchResolving(new Response("boom", { status: 500 }));
    const tool = createEstimateOperatorPerformanceTool(state, () => makeConfig(), predictor);
    expect(await runTool(tool, target)).toContain("Estimate failed: boom");

    setFetchRejecting(new Error("connection refused"));
    expect(await runTool(tool, target)).toContain("Estimate failed: connection refused");

    // A held lock would make this hang until the test times out.
    setFetchResolving(new Response("ok", { status: 200 }));
    expect(await runTool(tool, target)).toBe("ok");
  });
});

describe("run timing and sampled runs", () => {
  const completed = (target: string): WorkflowExecutionSummary => ({
    state: WorkflowExecutionState.COMPLETED,
    operators: {
      [target]: {
        state: OperatorState.COMPLETED,
        errorMessages: [],
        resultSummary: {
          resultMode: { type: "PaginationMode" },
          sampleTuples: [[0, recordToTuple({ x: "1" })]],
          totalTuplesCount: 1,
        },
      },
    },
    errors: [],
  });

  test("limitSources puts a Limit after every source and leaves the other links alone", () => {
    const link = (from: string, to: string, port = 0) => ({
      fromOpId: from,
      fromPortId: { id: 0, internal: false },
      toOpId: to,
      toPortId: { id: port, internal: false },
    });
    const plan = {
      operators: [
        { operatorID: "a", operatorType: "CSVFileScan" },
        { operatorID: "b", operatorType: "CSVFileScan" },
        { operatorID: "j", operatorType: "HashJoin" },
        { operatorID: "m", operatorType: "PythonUDFV2" },
        { operatorID: "t", operatorType: "PythonUDFV2" },
      ],
      links: [link("a", "j", 0), link("b", "j", 1), link("j", "m"), link("m", "t")],
      opsToViewResult: ["t"],
    };
    const limited = limitSources(plan, 5);
    const limits = limited.operators.filter(o => o.operatorType === "Limit");
    expect(limits.map(o => o.limit)).toEqual([5, 5]);
    expect(new Set(limits.map(o => o.operatorID)).size).toBe(2);
    // each join input is now fed by its own Limit, which reads the source
    for (const [source, port] of [
      ["a", 0],
      ["b", 1],
    ] as const) {
      const into = limited.links.find(l => l.toOpId === "j" && l.toPortId.id === port)!;
      expect(into.fromOpId).toMatch(/^Limit-operator-sample-/);
      expect(limited.links.some(l => l.fromOpId === source && l.toOpId === into.fromOpId)).toBe(true);
    }
    // links between non-sources, including into an upstream model operator, are untouched
    expect(limited.links).toContainEqual(link("j", "m"));
    expect(limited.links).toContainEqual(link("m", "t"));
    expect(limited.opsToViewResult).toEqual(["t"]);
    expect(plan.links).toHaveLength(4); // the input plan is not mutated
  });

  test("a run on a site the engine chose for the operator's requirement says so", async () => {
    const { state, target } = makeLinearState();
    state.setOperatorRequirement(target, { gpus: 1 });
    setFetchResolving(jsonResponse(completed(target)));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);

    expect(out.split("\n")[0]).toContain(
      `Executed operator ${target} on an execution site chosen for its requirement;`
    );
  });

  test("a sampled run limits the operator's input, drops site assignments and says so", async () => {
    const { state, target } = makeLinearState();
    state.setOperatorSite(target, "g4dn.xlarge");
    setFetchResolving(jsonResponse(completed(target)));

    const out = await executeOperatorAndFormat(state, makeConfig(), target, { sampleRows: 40 });

    const body = requestBody();
    expect(body.logicalPlan.operators.filter((o: any) => o.operatorType === "Limit").map((o: any) => o.limit)).toEqual([
      40,
    ]);
    expect(body.workflowSettings.operatorSites).toEqual({});
    expect(out.split("\n")[0]).toMatch(
      new RegExp(
        `^Executed operator ${target} on a sample \\(the first 40 rows of each source\\) on the default computing unit; the run took`
      )
    );
  });

  test("a full run reports the site and the operator's processing time from the backend", async () => {
    const { state, target } = makeLinearState();
    state.setOperatorSite(target, "g4dn.xlarge");
    const legacy = toLegacyResponse(completed(target));
    Object.assign(legacy.operators[target], { inputTuples: 2000, dataProcessingTimeMs: 300000, numWorkers: 2 });
    setFetchResolving(legacyJsonResponse(legacy));

    const out = await executeOperatorAndFormat(state, makeConfig(), target);

    expect(requestBody().workflowSettings.operatorSites).toEqual({ [target]: "g4dn.xlarge" });
    expect(requestBody().logicalPlan.operators.some((o: any) => o.operatorType === "Limit")).toBe(false);
    expect(out.split("\n")[0]).toMatch(
      new RegExp(
        `^Executed operator ${target} on execution site g4dn\\.xlarge; the run took [\\d.]+ s end to end, including any machine start-up; the operator spent 5\\.0 min processing its 2000 input rows \\(summed over 2 workers\\)\\.$`
      )
    );
  });
});

describe("siteLossNote", () => {
  const lost = [makeFatal("java.lang.RuntimeException: fault tolerance is not enabled")];

  test("blames the hour limit for a site run lost near an hour", () => {
    const note = siteLossNote(lost, { operatorSites: { op: "c7i.4xlarge" } }, 3555);
    expect(note).toContain("An execution site's machine left the run after 59.3 min");
    expect(note).toContain("likely outlasted the site's per-run hour limit");
  });

  test("calls a site run lost early a failure, not the hour limit", () => {
    const note = siteLossNote(lost, { operatorRequirements: { op: { gpus: 1 } } }, 582.6);
    expect(note).toContain("left the run after 9.7 min");
    expect(note).toContain("failed or lost its connection");
    expect(note).not.toContain("outlasted");
  });

  test("points at running two sites at once when an early loss had more than one site", () => {
    const note = siteLossNote(lost, { operatorSites: { a: "g4dn.xlarge", b: "c7i.4xlarge" } }, 300);
    expect(note).toContain("more than one execution site");
    expect(note).not.toContain("may succeed if tried again");
  });

  test("says nothing for a run on the default computing unit or another error", () => {
    expect(siteLossNote(lost, { operatorSites: {} }, 3555)).toBe("");
    expect(siteLossNote([makeFatal("boom")], { operatorSites: { op: "g4dn.xlarge" } }, 10)).toBe("");
  });
});

describe("executeWorkflowCancellable progress", () => {
  test("reports each operator's progress while the background run runs, polling every 2 s", async () => {
    const urls: string[] = [];
    const replies = [
      { jobId: "j1" },
      { jobId: "j1", progress: { op1: { state: "Running", inputRows: 10, outputRows: 0 } } },
      { jobId: "j1", progress: { op1: { state: "Running", inputRows: 25, outputRows: 5 } } },
      { jobId: "j1", progress: null, result: { state: "Completed", operators: {} } },
    ];
    const fetchSpy = spyOn(globalThis, "fetch").mockImplementation((async (url: string) => {
      urls.push(String(url));
      return new Response(JSON.stringify(replies.shift()), { status: 200 });
    }) as unknown as typeof fetch);
    const seen: number[] = [];
    try {
      await executeWorkflowCancellable(makeConfig(), { operators: [], links: [] } as never, {} as never, {
        onProgress: p => seen.push(p.op1.inputRows),
      });
    } finally {
      fetchSpy.mockRestore();
    }
    expect(seen).toEqual([10, 25]);
    expect(urls.slice(1).every(u => u.endsWith("waitSeconds=2"))).toBe(true);
  });
});
