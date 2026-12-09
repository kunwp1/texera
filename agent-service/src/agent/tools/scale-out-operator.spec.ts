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

import { describe, expect, test } from "bun:test";
import type { LogicalPlan } from "../../api/execution-api";
import {
  checkerCode,
  extractPython,
  fanoutCode,
  formatScaleOut,
  originalCode,
  PASS_THROUGH_CODE,
  sampledPlan,
  planCheck,
  checkVerdict,
  scaledOutProperties,
} from "./scale-out-operator";
import { PLAN_TEMPLATE } from "./scale-out-templates";

const cloud = {
  region: "us-west-1",
  bucket: "b",
  ami: "ami-1",
  subnet: "s-1",
  securityGroup: "sg-1",
  tags: { Owner: "x" },
};

// A placeholder that survives filling would be a Python NameError at run time.
const unfilled = (code: string) => code.match(/__[A-Z_]+__/g) ?? [];

describe("generated Python", () => {
  test("the checker embeds the original and the plan and fills every placeholder", () => {
    const code = checkerCode("ORIGINAL_CODE = '__PLAN__'", PLAN_TEMPLATE);
    expect(unfilled(code).filter(p => p !== "__PLAN__")).toEqual([]);
    // The original's own text is inserted once, never substituted again.
    expect(code).toContain(JSON.stringify("ORIGINAL_CODE = '__PLAN__'"));
    expect(code).toContain("K = 4");
  });

  test("the fan-out operator carries the cloud settings and the job script", () => {
    const code = fanoutCode("orig", PLAN_TEMPLATE, 16, "c7i.large", cloud);
    expect(unfilled(code)).toEqual([]);
    expect(code).toContain(`CLOUD = ${JSON.stringify(cloud)}`);
    expect(code).toContain('PLAN, N, ITYPE = "import numpy');
    expect(code).toContain("def run_on_instances");
  });

  test("the original code is recovered from a scaled-out operator, so it can be planned again", () => {
    const original = 'from pytexera import *\nx = "a\\nb"  # ORIGINAL = no\n';
    const wrapped = fanoutCode(original, PLAN_TEMPLATE, 4, "c7i.large", cloud);
    expect(originalCode(wrapped)).toBe(original);
    expect(originalCode(original)).toBe(original);
  });
});

describe("sampledPlan", () => {
  const link = (from: string) => ({
    fromOpId: from,
    fromPortId: { id: 0, internal: false },
    toOpId: "op",
    toPortId: { id: 0, internal: false },
  });
  const base: LogicalPlan = {
    operators: [
      { operatorID: "a", operatorType: "PythonUDFSourceV2" },
      { operatorID: "b", operatorType: "PythonUDFSourceV2" },
      { operatorID: "op", operatorType: "PythonUDFV2", code: "c", retainInputColumns: true, workers: 4 },
    ],
    links: [link("a"), link("b")],
    opsToViewResult: ["op"],
  };

  test("feeds a seeded sample to the checker, in one worker, with one link into the operator", () => {
    const plan = sampledPlan(base, "op", "checker", [{ attributeName: "match" }], 3000);
    expect(plan.links.map(l => [l.fromOpId, l.toOpId])).toEqual([
      ["a", "scale-out-sample"],
      ["b", "scale-out-sample"],
      ["scale-out-sample", "op"],
    ]);
    const sampler = plan.operators.find(o => o.operatorID === "scale-out-sample")!;
    expect(sampler.operatorType).toBe("ReservoirSampling");
    expect(sampler["number of item sampled in reservoir sampling"]).toBe(3000);
    const op = plan.operators.find(o => o.operatorID === "op")!;
    expect([op.code, op.workers, op.retainInputColumns]).toEqual(["checker", 1, false]);
  });

  test("samples the requested number of rows", () => {
    const sampler = sampledPlan(base, "op", "checker", [], 8).operators.find(o => o.operatorID === "scale-out-sample")!;
    expect(sampler["number of item sampled in reservoir sampling"]).toBe(8);
  });

  test("a pass-through keeps the input columns", () => {
    const op = sampledPlan(base, "op", PASS_THROUGH_CODE, [], 20).operators.find(o => o.operatorID === "op")!;
    expect(op.retainInputColumns).toBe(true);
  });
});

test("scaledOutProperties runs the fan-out in one worker and keeps the output schema", () => {
  const props = scaledOutProperties({ code: "old", workers: 4, outputColumns: [{ attributeName: "x" }] }, "new");
  expect(props).toEqual({ code: "new", workers: 1, outputColumns: [{ attributeName: "x" }] });
});

test("extractPython takes the last code block, however it is fenced", () => {
  expect(extractPython("x\n```python\na = 1\n```\nfix:\n```Python\na = 2\n```")).toBe("a = 2\n");
  expect(extractPython("```py\nb = 1\n```")).toBe("b = 1\n");
});

test("formatScaleOut puts the verdict on the first line", () => {
  const plan =
    "def key(df) -> pd.Series:\n    # rows of a group stay together\n    return df['grp']\n\n" +
    'def merge(outputs, state):\n    """Concatenate."""\n    return pd.concat(outputs)\n';
  const text = formatScaleOut({
    operatorId: "op1",
    instances: 16,
    instanceType: "c7i.large",
    attempts: 2,
    plan,
    sampleRows: 8,
  });
  const [first, second, third] = text.split("\n");
  expect(first).toStartWith("SCALED OUT: op1 now runs on 16 × c7i.large");
  expect(second).toBe("Split key: return df['grp']");
  expect(third).toBe("Merge: return pd.concat(outputs)");
});

test("checkSampleRows fits the check into its time budget, within the sample bounds", () => {
  // cheap rows: the full sample
  expect(planCheck({ secondsOne: 0.001, seconds: 0.002, rows: 8 }).rows).toBe(3000);
  // a slow first call (a lazy import) is a fixed cost, not a per-row one: still the full sample
  expect(planCheck({ secondsOne: 1.5, seconds: 0.01, rows: 8 }).rows).toBe(3000);
  // one 1M-read file per row: the smallest sample
  expect(planCheck({ secondsOne: 8, seconds: 45, rows: 8 }).rows).toBe(8);
  // 0.1 s a row, no fixed cost, eight passes (two samples): 150 rows in 120 s
  expect(planCheck({ secondsOne: 0.1, seconds: 0.8, rows: 8 }).rows).toBe(150);
});

test("planCheck counts the fixed cost once per operator call in the check", () => {
  // 20 s fixed, 1 s a row: even 8 rows overrun the budget. 26 calls (2 samples x (1 + 3 salts x 4 parts)) x 20 s + 8 passes x 8 x 1 s
  expect(planCheck({ secondsOne: 21, seconds: 28, rows: 8 })).toEqual({ rows: 8, seconds: 26 * 20 + 8 * 8 * 1 });
});

test("formatScaleOut summarizes the whole merge, not just its first line", () => {
  const plan =
    "def key(df):\n    return None\n\ndef merge(outputs, state):\n    # sum per gene\n" +
    "    t = pd.concat(outputs)\n    return t.groupby('g').sum()\n";
  const text = formatScaleOut({
    operatorId: "op",
    instances: 4,
    instanceType: "c7i.large",
    attempts: 1,
    plan,
    sampleRows: 8,
  });
  expect(text).toContain("on 8 sampled rows");
  expect(text).toContain("Merge: t = pd.concat(outputs); return t.groupby('g').sum()");
});

test("checkVerdict joins the checker's detail pieces in order", () => {
  const rows = [
    { status: "mismatch", part: 1, detail: "world" },
    { status: "mismatch", part: 0, detail: "hello " },
  ];
  expect(checkVerdict(rows)).toMatchObject({ status: "mismatch", detail: "hello world" });
  expect(checkVerdict([])).toBeUndefined();
});
