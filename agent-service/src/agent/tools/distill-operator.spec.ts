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
import type { OperatorPredicate } from "../../types/workflow";
import { WorkflowState } from "../workflow-state";
import {
  attachStudent,
  DISTILL_SAMPLE_OPERATOR,
  DISTILL_STUDENT_OPERATOR,
  DISTILL_SUMMARY_OPERATOR,
  distillSamplePlan,
  distillStudentPlan,
  formatDistill,
  studentOperator,
} from "./distill-operator";

const base: LogicalPlan = {
  operators: [{ operatorID: "src", operatorType: "PythonUDFSourceV2" }],
  links: [],
  opsToViewResult: ["src"],
};

const codeOf = (plan: LogicalPlan, id: string) => String(plan.operators.find(o => o.operatorID === id)!.code);

describe("distillSamplePlan", () => {
  test("samples one chunk after the operator and views only the sampler", () => {
    const plan = distillSamplePlan(base, "src", ["title", "a$&b"], 700, 140, 140);
    expect(plan.opsToViewResult).toEqual([DISTILL_SAMPLE_OPERATOR]);
    expect(plan.links.some(l => l.fromOpId === "src" && l.toOpId === DISTILL_SAMPLE_OPERATOR)).toBe(true);
    const code = codeOf(plan, DISTILL_SAMPLE_OPERATOR);
    expect(code).toContain('TEXT_COLUMNS = ["title","a$&b"]');
    expect(code).toContain("n=min(700, len(rows))");
    expect(code).toContain(".iloc[140:140 + 140]");
    expect(code).toContain('drop_duplicates("key").sort_values("key")');
  });
});

describe("distillStudentPlan", () => {
  test("embeds the labels, chains the summary after the student, and views only the summary", () => {
    const plan = distillStudentPlan(base, "src", ["content"], { k1: 1, k2: 0 }, { k3: 1 }, 0.97);
    expect(plan.links.map(l => [l.fromOpId, l.toOpId])).toEqual([
      ["src", DISTILL_STUDENT_OPERATOR],
      [DISTILL_STUDENT_OPERATOR, DISTILL_SUMMARY_OPERATOR],
    ]);
    const code = codeOf(plan, DISTILL_STUDENT_OPERATOR);
    expect(code).toContain('TRAIN = {"k1":1,"k2":0}');
    expect(code).toContain("CAL_TARGET = 0.97");
    expect(plan.opsToViewResult).toEqual([DISTILL_SUMMARY_OPERATOR]);
    // The plan's student matches the workflow operator, so a later run of the attached student can reuse it.
    const student = plan.operators.find(o => o.operatorID === DISTILL_STUDENT_OPERATOR)!;
    expect(student.inputPorts).toEqual([{ portID: "input-0", displayName: "" }]);
    expect(student.defaultEnv).toBe(true);
  });
});

describe("formatDistill", () => {
  test("puts the verdict and the routed count on the first line", () => {
    const text = formatDistill({
      operatorId: "op1",
      intent: "describes a person",
      site: "g4dn.xlarge",
      summary: {
        rows: 35000,
        train_rows: 500,
        cal_rows: 200,
        cal_agreement: 0.97,
        routed: 1750,
        device: "cuda",
        train_s: 20,
        score_s: 100,
        yes_share: 0.3,
      },
      target: 0.95,
      labelled: 700,
      wallS: 600,
      reference: "claude-haiku-4.5",
    });
    expect(text).toContain("labels from claude-haiku-4.5");
    const first = text.split("\n")[0];
    expect(first).toStartWith("DISTILLED: 35000 rows");
    expect(first).toContain("yes for 10500 (30.0%)");
    expect(first).toContain("1750 rows (5.0%) need claude-haiku-4.5");
    expect(first).toContain("97.0% (target 95.0%)");
  });
});

const op = (id: string, inputs: number): OperatorPredicate => ({
  operatorID: id,
  operatorType: "PythonUDFV2",
  operatorVersion: "1",
  operatorProperties: {},
  inputPorts: Array.from({ length: inputs }, (_, i) => ({ portID: `input-${i}` })),
  outputPorts: [{ portID: "output-0" }],
  showAdvanced: false,
});

describe("studentOperator and attachStudent", () => {
  test("the student operator carries the properties a PythonUDFV2 needs", () => {
    const props = studentOperator("code").operatorProperties;
    expect(props.defaultEnv).toBe(true);
    expect(props.retainInputColumns).toBe(true);
    expect(props.outputColumns.map((c: { attributeName: string }) => c.attributeName)).toContain("decision");
  });

  test("re-attaching moves the student to the new upstream operator and keeps its site", () => {
    const state = new WorkflowState();
    state.addOperator(op("a", 0));
    state.addOperator(op("b", 1));
    attachStudent(state, "a", "c1", "g4dn.xlarge");
    attachStudent(state, "b", "c2", "g4dn.xlarge");
    const incoming = state
      .getLinksConnectedToOperator(DISTILL_STUDENT_OPERATOR)
      .filter(l => l.target.operatorID === DISTILL_STUDENT_OPERATOR);
    expect(incoming.map(l => l.source.operatorID)).toEqual(["b"]);
    expect(state.getOperator(DISTILL_STUDENT_OPERATOR)!.operatorProperties.code).toBe("c2");
    expect(state.getOperatorSite(DISTILL_STUDENT_OPERATOR)).toBe("g4dn.xlarge");
  });
});
