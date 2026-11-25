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
import { filterSites, formatMenu } from "./execution-site-tools";
import { WorkflowState } from "../workflow-state";

const site = (name: string, description: string, gpu: boolean, pricePerHourUsd: number) => ({
  name,
  description,
  gpu,
  pricePerHourUsd,
  maxHours: 1,
  architecture: "x86_64",
});

const SITES = [
  site("c7i.4xlarge", "16 vCPU, 32 GiB memory, no GPU", false, 0.714),
  site("g5.xlarge", "1x NVIDIA A10G (24 GiB each), 4 vCPU", true, 1.006),
  site("p4d.24xlarge", "8x NVIDIA A100 (40 GiB each), 96 vCPU", true, 21.96),
  site("c7g.xlarge", "4 vCPU, 8 GiB memory, Arm (Graviton), no GPU", false, 0.145),
];

describe("filterSites", () => {
  test("keeps everything without a filter", () => {
    expect(filterSites(SITES, {})).toHaveLength(4);
  });

  test("matches every query word, case-insensitively, in name or description", () => {
    expect(filterSites(SITES, { query: "a100" }).map(s => s.name)).toEqual(["p4d.24xlarge"]);
    expect(filterSites(SITES, { query: "arm GPU" }).map(s => s.name)).toEqual(["c7g.xlarge"]);
    expect(filterSites(SITES, { query: "g5 A10G" }).map(s => s.name)).toEqual(["g5.xlarge"]);
  });

  test("filters by GPU and by price", () => {
    expect(filterSites(SITES, { gpuOnly: true }).map(s => s.name)).toEqual(["g5.xlarge", "p4d.24xlarge"]);
    expect(filterSites(SITES, { gpuOnly: true, maxPricePerHourUsd: 2 }).map(s => s.name)).toEqual(["g5.xlarge"]);
  });
});

describe("formatMenu", () => {
  test("puts every listed site, the budget and the assignments on one line", () => {
    const state = new WorkflowState();
    state.setOperatorSite("op1", "g5.xlarge");
    const menu = formatMenu({ enabled: true, sites: SITES, remainingBudgetUsd: 7.5 }, state, { gpuOnly: true });
    // The agent's history keeps only the first line of a past tool result.
    expect(menu).not.toContain("\n");
    expect(menu).toContain("Showing 1-2 of 2 matching");
    expect(menu).toContain("g5.xlarge (1x NVIDIA A10G (24 GiB each), 4 vCPU; $1.006/hour");
    expect(menu).toContain("p4d.24xlarge");
    expect(menu).toContain("Remaining budget: $7.50.");
    expect(menu).toContain("Currently assigned: op1 -> g5.xlarge.");
  });
});

describe("WorkflowState operator sites", () => {
  test("assigns, reassigns and clears an operator's site, and forgets it with the operator", () => {
    const state = new WorkflowState();
    state.setOperatorSite("op1", "g5.xlarge");
    state.setOperatorSite("op2", "c7i.4xlarge");
    expect(state.getOperatorSite("op1")).toBe("g5.xlarge");
    state.setOperatorSite("op1", "p4d.24xlarge");
    expect(state.getSettings().operatorSites).toEqual({ op1: "p4d.24xlarge", op2: "c7i.4xlarge" });
    state.setOperatorSite("op2", null);
    expect(state.getSettings().operatorSites).toEqual({ op1: "p4d.24xlarge" });
  });
});
