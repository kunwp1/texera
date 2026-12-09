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
import { WorkflowState } from "../workflow-state";
import type { OperatorLink, OperatorPredicate } from "../../types/workflow";
import {
  AUDIT_SAMPLE_OPERATOR,
  auditSamplePlan,
  estimateFromAudit,
  formatAudit,
  parseJudgments,
  type AuditedRow,
} from "./intent-audit";

function op(id: string, operatorType: string, inputs = 0): OperatorPredicate {
  return {
    operatorID: id,
    operatorType,
    operatorVersion: "1",
    operatorProperties: {},
    inputPorts: Array.from({ length: inputs }, (_, i) => ({ portID: `input-${i}` })),
    outputPorts: [{ portID: "output-0" }],
    showAdvanced: false,
  };
}

const link = (source: string, target: string): OperatorLink => ({
  linkID: `${source}->${target}`,
  source: { operatorID: source, portID: "output-0" },
  target: { operatorID: target, portID: "input-0" },
});

const rows = (pairs: [boolean, boolean, number][]): AuditedRow[] =>
  pairs.flatMap(([proxy, auditor, n]) => Array.from({ length: n }, () => ({ proxy, auditor })));

describe("estimateFromAudit", () => {
  test("a proxy that says yes too rarely is corrected upward", () => {
    // 100 audited rows: 30 both yes, 20 only the auditor yes, 50 both no; the proxy says yes for 30% overall.
    const e = estimateFromAudit(
      0.3,
      2000,
      rows([
        [true, true, 30],
        [false, true, 20],
        [false, false, 50],
      ])
    );
    expect(e.auditShare).toBeCloseTo(0.5);
    expect(e.correctedShare).toBeCloseTo(0.5);
    expect(e.agreement).toBeCloseTo(0.8);
    expect(e.auditHalfWidth).toBeGreaterThan(0.09);
    expect(e.auditHalfWidth).toBeLessThan(0.11);
  });

  test("a proxy that matches the intent keeps its share and a tight correction", () => {
    const e = estimateFromAudit(
      0.4,
      2000,
      rows([
        [true, true, 40],
        [false, false, 60],
      ])
    );
    expect(e.correctedShare).toBeCloseTo(0.4);
    expect(e.agreement).toBe(1);
    expect(e.correctedHalfWidth).toBeLessThan(e.auditHalfWidth);
  });
});

describe("formatAudit", () => {
  test("says the decision does not measure the intent when its share is outside the audited interval", () => {
    const e = estimateFromAudit(
      0.3,
      2000,
      rows([
        [true, true, 30],
        [false, true, 20],
        [false, false, 50],
      ])
    );
    const text = formatAudit("op4", "is_recommendation", "the review recommends the movie", e);
    // The record of past steps keeps only the first line, so the verdict must be there.
    expect(text.split("\n")[0]).toStartWith("BIASED:");
    expect(text.split("\n")[0]).toContain("do not report 30.0%");
    expect(text).toContain("Audited 100 random rows of 2000");
    expect(text).toContain("does not measure what the user asked");
  });

  test("says the share is within the interval otherwise", () => {
    const e = estimateFromAudit(
      0.4,
      2000,
      rows([
        [true, true, 40],
        [false, false, 60],
      ])
    );
    const text = formatAudit("op4", "d", "x", e, "fallback note");
    expect(text.split("\n")[0]).toStartWith("CONSISTENT:");
    expect(text).not.toContain("does not measure");
    expect(text).toEndWith("fallback note");
  });
});

describe("parseJudgments", () => {
  test("takes the last array of the right length and accepts 0/1 and strings", () => {
    expect(parseJudgments('Thinking [1, 2]. Answer: [true, 0, "False", 1]', 4)).toEqual([true, false, false, true]);
  });

  test("marks values it cannot read, and every value when no array fits", () => {
    expect(parseJudgments('[true, "maybe"]', 2)).toEqual([true, undefined]);
    expect(parseJudgments("[true]", 2)).toEqual([undefined, undefined]);
    expect(parseJudgments("no array", 1)).toEqual([undefined]);
  });
});

describe("auditSamplePlan", () => {
  test("runs the operator's upstream and samples after it, viewing only the sampler", () => {
    const state = new WorkflowState();
    for (const o of [op("src", "PythonUDFSourceV2"), op("model", "PythonUDFV2", 1), op("agg", "Aggregate", 1)]) {
      state.addOperator(o);
    }
    state.addLink(link("src", "model"));
    state.addLink(link("model", "agg"));
    const plan = auditSamplePlan(state, "model", "is_yes", ["text"], ["True"], 50);
    expect(plan.operators.map(o => o.operatorID).sort()).toEqual([AUDIT_SAMPLE_OPERATOR, "model", "src"].sort());
    expect(plan.opsToViewResult).toEqual([AUDIT_SAMPLE_OPERATOR]);
    expect(plan.links.some(l => l.fromOpId === "model" && l.toOpId === AUDIT_SAMPLE_OPERATOR)).toBe(true);
    const code = String(plan.operators.find(o => o.operatorID === AUDIT_SAMPLE_OPERATOR)!.code);
    expect(code).toContain('DECISION = "is_yes"');
    expect(code).toContain('YES = ["true"]');
    expect(code).toContain("n=min(50, len(df))");
    expect(code).toContain("reset_index(drop=True)");
  });

  test("keeps a $ in a column name", () => {
    const state = new WorkflowState();
    state.addOperator(op("src", "PythonUDFSourceV2"));
    const code = String(
      auditSamplePlan(state, "src", "a$&b", ["t"], ["Yes "], 30).operators.find(
        o => o.operatorID === AUDIT_SAMPLE_OPERATOR
      )!.code
    );
    expect(code).toContain('DECISION = "a$&b"');
    expect(code).toContain('YES = ["yes"]');
  });
});
