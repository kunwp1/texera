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

// The admission-aware planner (C1). A bursting planner prices boot, upload and compute; this one also prices the
// check (the share the run does not hide) and the risk that the check rejects the edit, in which case the engine
// drops the candidate's held output and runs the operator as written on-prem. A plan is admissible only if the user
// can live with its rejected case too. Instance choice is pluggable (a PARIS-style predictor can replace `catalog`).

import type { Edit, EditKind, Instance, OperatorProfile, PlanTerms, PlannerDecision, PricedPlan } from "./types";

/** The default catalog: x86 machines in us-west-1 (on-demand prices, 2026-12). speed = one vCPU vs one on-prem core. */
export const DEFAULT_CATALOG: Instance[] = [
  { name: "c7a.2xlarge", vcpus: 8, speed: 0.84, pricePerHour: 0.51, memoryGib: 16 },
  { name: "c7a.4xlarge", vcpus: 16, speed: 0.84, pricePerHour: 1.02, memoryGib: 32 },
  { name: "c7a.8xlarge", vcpus: 32, speed: 0.84, pricePerHour: 2.05, memoryGib: 64 },
  { name: "c5a.2xlarge", vcpus: 8, speed: 0.42, pricePerHour: 0.38, memoryGib: 16 },
  { name: "c5a.4xlarge", vcpus: 16, speed: 0.42, pricePerHour: 0.76, memoryGib: 32 },
];

export const DEFAULT_TERMS: PlanTerms = {
  deadlineSeconds: 15 * 60,
  budgetDollars: 5,
  uplinkMBps: 9.5,
  bootSeconds: 150,
  rejectRisk: 0.2,
  scale: 1,
  useSites: false,
};

/** Picks machine types for a request; replace with a learned predictor without touching the planner. */
export type InstanceChooser = (catalog: Instance[], need: { memoryGib: number }) => Instance[];
export const allThatFit: InstanceChooser = (catalog, need) => catalog.filter(i => i.memoryGib >= need.memoryGib);

// speed: one vCPU of the machine relative to one computing-unit core, measured on the keyphrase operator (c7a 2026-12-08)
const MAX_MACHINES = 8;

// Measured on this deployment (2026-12-08, 234,184 PubMed abstracts, c7a.2xlarge): the engine starts the region only
// once the rented machine has joined, the engine-owned sender streams about 0.6 ms per row, and the gate replays the
// held output at about 0.5 ms per row after the verdict.
const STREAM_SECONDS_PER_ROW = 0.0006;
const RELEASE_SECONDS_PER_ROW = 0.0005;

/** Rows the check may hold: a quarter of the deadline on the spare on-prem cores, the reference once and the candidate twice. */
export function checkBudgetRows(p: OperatorProfile, t: PlanTerms): number {
  return Math.max(
    5_000,
    Math.floor((0.25 * t.deadlineSeconds * Math.max(1, p.spareCores)) / (3 * Math.max(1e-7, p.secondsPerRow)))
  );
}

/** Rows the check sample holds, given the profile (see sampler.ts for how the rows are picked). */
export function checkRows(p: OperatorProfile, budgetRows: number): number {
  const dup = Math.max(0, ...Object.values(p.duplicateRate));
  return Math.min(budgetRows, Math.round(p.rows * dup) + Math.min(2000, Math.round(p.rows / 1000)));
}

/**
 * Seconds of on-prem CPU the check costs: the reference once and the candidate twice (once as routed, once with the
 * rows of each key permuted, to probe order sensitivity), on the spare cores.
 */
export function checkSeconds(p: OperatorProfile, rows: number): number {
  const cores = Math.max(1, p.spareCores);
  return p.fixedSeconds * 3 + (3 * rows * p.secondsPerRow) / cores;
}

/** The operator as written, one worker, on-prem. */
function keepSeconds(p: OperatorProfile): number {
  return p.fixedSeconds + p.rows * p.secondsPerRow;
}

/** vCPUs beyond which the uplink, not compute, sets the pace: bytes arrive at uplink rate; each vCPU eats rows at its speed. */
export function uplinkVcpuCap(
  p: OperatorProfile,
  t: PlanTerms,
  inst: Instance,
  bytesPerRow = p.bytes / Math.max(1, p.rows)
) {
  const rowsPerSecondIn = (t.uplinkMBps * 1e6) / Math.max(1, bytesPerRow);
  const rowsPerSecondPerVcpu = inst.speed / Math.max(1e-9, p.secondsPerRow);
  return Math.max(1, Math.floor(rowsPerSecondIn / rowsPerSecondPerVcpu));
}

function price(
  edit: EditKind,
  p: OperatorProfile,
  t: PlanTerms,
  sampleRows: number,
  inst?: Instance,
  machines = 1,
  frontShare = 0,
  passedBytesPerRow?: number
): PricedPlan {
  const keep = keepSeconds(p);
  const check = checkSeconds(p, sampleRows);
  if (edit === "keep" || !inst) {
    return {
      edit: "keep",
      machines: 0,
      workers: 1,
      seconds: keep,
      checkSeconds: 0,
      secondsIfRejected: keep,
      expectedSeconds: keep,
      dollars: 0,
      segments: [{ label: "run", start: 0, end: keep }],
      meetsDeadline: keep <= t.deadlineSeconds,
      meetsDeadlineIfRejected: keep <= t.deadlineSeconds,
      withinBudget: true,
      note: "the operator as written, on-prem; nothing to check",
    };
  }
  const bytesPerRow = passedBytesPerRow ?? p.bytes / Math.max(1, p.rows);
  const vcpus = edit === "move" ? 1 : inst.vcpus * machines; // a move runs the operator as written: one worker
  const cap = uplinkVcpuCap(p, t, inst, bytesPerRow);
  const useful = Math.min(vcpus, cap);
  const upload = (p.rows * bytesPerRow) / (t.uplinkMBps * 1e6);
  const backWork = (1 - frontShare) * p.rows * p.secondsPerRow;
  const front = frontShare * p.rows * p.secondsPerRow; // a cut's front part runs on-prem while the data streams
  const compute = p.fixedSeconds + backWork / (useful * inst.speed);
  const stream = p.rows * STREAM_SECONDS_PER_ROW;
  // nothing streams until the machine has joined; a cut's front part sees every row before it emits, then the back
  // part's compute overlaps its upload; other edits compute while the rows stream
  const run = edit === "cut" ? stream + front + Math.max(compute, upload) : Math.max(stream, compute, upload);
  const boot = t.bootSeconds;
  const end = boot + run;
  // the check compares once the candidate's output is complete, so its time adds to the end
  const checkEnd = end + check;
  const flush = p.rows * RELEASE_SECONDS_PER_ROW; // the gate replays the held output
  const seconds = checkEnd + flush;
  const ifRejected = checkEnd + keep; // dropped at the verdict; the operator as written runs from scratch
  const hours = (machines * seconds) / 3600;
  const dollars = hours * inst.pricePerHour;
  const segments: PricedPlan["segments"] = [
    { label: "boot", start: 0, end: boot },
    { label: "upload", start: 0, end: upload },
    { label: "run", start: boot, end },
  ];
  if (checkEnd > end) segments.push({ label: "check", start: end, end: checkEnd });
  segments.push({ label: "flush", start: checkEnd, end: seconds });
  const capped = vcpus > cap ? `; the uplink feeds only ${cap} vCPUs, so ${vcpus - cap} of ${vcpus} idle` : "";
  return {
    edit,
    instance: inst.name,
    machines,
    workers: edit === "move" ? 1 : vcpus,
    seconds,
    checkSeconds: checkEnd - end,
    secondsIfRejected: ifRejected,
    expectedSeconds: (1 - t.rejectRisk) * seconds + t.rejectRisk * ifRejected,
    dollars,
    segments,
    meetsDeadline: seconds <= t.deadlineSeconds,
    meetsDeadlineIfRejected: ifRejected <= t.deadlineSeconds,
    withinBudget: dollars <= t.budgetDollars,
    note: `${machines} × ${inst.name}${capped}`,
  };
}

/**
 * Prices the edit the agent proposed over every machine count and type, and also the operator as written.
 * Picks the cheapest plan that meets the deadline in expectation (risk-weighted) and within budget; among equals,
 * one whose rejected case still meets the deadline wins. If none meets the deadline, the user is asked.
 */
export function plan(
  edit: Edit,
  p: OperatorProfile,
  t: PlanTerms,
  catalog: Instance[] = DEFAULT_CATALOG,
  chooser: InstanceChooser = allThatFit,
  budgetRows = 50_000
): PlannerDecision {
  const sampleRows = checkRows(p, budgetRows);
  const keep = price("keep", p, t, sampleRows);
  const considered: PricedPlan[] = [keep];
  const machines = chooser(catalog, { memoryGib: 4 });
  let cap = Infinity;
  if (edit.kind !== "keep")
    for (const inst of machines) {
      cap = Math.min(cap, uplinkVcpuCap(p, t, inst));
      if (edit.kind === "move") considered.push(price("move", p, t, sampleRows, inst, 1));
      else if (edit.kind === "parallelize")
        for (let m = 1; m <= (t.maxMachines ?? MAX_MACHINES); m *= 2)
          considered.push(price("parallelize", p, t, sampleRows, inst, m));
      else {
        const passed = edit.passes.reduce((s, c) => s + (p.columnBytes[c] ?? 0), 0) || p.bytes / Math.max(1, p.rows);
        for (let m = 1; m <= (t.maxMachines ?? MAX_MACHINES); m *= 2)
          considered.push(price("cut", p, t, sampleRows, inst, m, 0.03, passed));
      }
    }
  // admissible: meets the deadline and the budget if admitted. Among those, one whose rejected case also meets the
  // deadline wins; then the cheaper in expectation (a rejection costs the fallback's time), then the cheaper in dollars.
  const ok = considered.filter(c => c.withinBudget && c.meetsDeadline);
  const byCost = (a: PricedPlan, b: PricedPlan) =>
    Number(b.meetsDeadlineIfRejected) - Number(a.meetsDeadlineIfRejected) ||
    Number(a.edit !== "keep") - Number(b.edit !== "keep") ||
    a.dollars - b.dollars ||
    a.expectedSeconds - b.expectedSeconds;
  const chosen = ok.sort(byCost)[0];
  const fastest = considered.reduce((a, b) => (b.seconds < a.seconds ? b : a));
  return {
    chosen,
    considered,
    uplinkVcpuCap: Number.isFinite(cap) ? cap : 0,
    noPlanFits: chosen
      ? undefined
      : `no plan finishes within ${Math.round(t.deadlineSeconds / 60)} min and $${t.budgetDollars.toFixed(2)}; ` +
        `the fastest (${fastest.note}) takes ${Math.round(fastest.seconds / 60)} min for $${fastest.dollars.toFixed(2)}`,
  };
}
