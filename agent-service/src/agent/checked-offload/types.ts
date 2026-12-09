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

// Prototype (research): Checked Offload. An untrusted agent may change a slow operator only through four typed edits,
// each with declarations the engine can check. The engine keeps the operator as the user wrote it as the reference and
// the fallback, prices the check in its plan, builds a key-complete check sample while the data streams to the cloud,
// routes rows by the declared key, holds the candidate's output until the check passes and keeps checking a hidden
// share of keys during the run. This file is the contract between the engine side, the agent tool and the UI.

/** The four edits an agent may propose for one slow operator. */
export type EditKind = "keep" | "move" | "parallelize" | "cut";

/** Run the operator as written, on-prem. Declares nothing. */
export interface KeepEdit {
  kind: "keep";
}

/** Run the operator (as written, or the agent's rewrite) on rented machines; declares the environment it needs. */
export interface MoveEdit {
  kind: "move";
  /** Python packages the code imports, with versions when known, e.g. ["numpy==1.26.4", "pysam"] */
  environment: string[];
  /** the agent's rewrite of the operator; omitted = the operator as written */
  code?: string;
}

/** Run the agent's rewrite on N workers; declares the key whose rows must meet on one worker. */
export interface ParallelizeEdit {
  kind: "parallelize";
  /** input column(s) whose equal values must reach the same worker; [] = every row is independent */
  key: string[];
  /** whether the operator depends on the order of rows within a key */
  ordered: boolean;
  /** the agent's rewrite of the operator (a ProcessTupleOperator); omitted = the operator as written */
  code?: string;
  environment: string[];
}

/** Split the operator in two: a front part stays on-prem, a back part runs on rented machines. */
export interface CutEdit {
  kind: "cut";
  /** the front part (on-prem), a ProcessTupleOperator */
  frontCode: string;
  /** the back part (cloud), a ProcessTupleOperator that reads the front part's rows */
  backCode: string;
  /** the columns the front part passes across the uplink */
  passes: string[];
  environment: string[];
}

export type Edit = KeepEdit | MoveEdit | ParallelizeEdit | CutEdit;

/** A machine type the planner may rent. */
export interface Instance {
  name: string;
  vcpus: number;
  /** one vCPU's speed relative to one on-prem core (1 = as fast) */
  speed: number;
  pricePerHour: number;
  memoryGib: number;
}

/** What the engine measured about the operator on-prem before planning (a probe on a prefix of its input edge). */
export interface OperatorProfile {
  /** the operator's input columns */
  columns: string[];
  rows: number;
  bytes: number;
  /** seconds per row on one on-prem core */
  secondsPerRow: number;
  /** fixed seconds per worker (e.g. loading an index) */
  fixedSeconds: number;
  onPremCores: number;
  /** spare on-prem cores the check may use while the run goes on */
  spareCores: number;
  /** per sample-key column: fraction of probed rows whose key value appears more than once */
  duplicateRate: Record<string, number>;
  /** bytes per row of the columns a cut passes, by column */
  columnBytes: Record<string, number>;
}

export interface PlanTerms {
  deadlineSeconds: number;
  budgetDollars: number;
  /** measured on-prem -> cloud uplink, MB/s */
  uplinkMBps: number;
  bootSeconds: number;
  /** probability the check rejects this edit (from the agent's record on this kind of edit) */
  rejectRisk: number;
  /**
   * The run here is a rehearsal on a scaled-down input: plan as if the input had this many times more rows (e.g. a
   * 20k-read file standing for 20M reads). 1 = plan for the input as it is.
   */
  scale: number;
  /** rent the planned machines (an execution site); false = run the candidate's workers on the computing unit */
  useSites: boolean;
  /** most machines one plan may rent (the demo deployment allows one execution site at a time) */
  maxMachines?: number;
}

/** One placement the planner priced. All times in seconds from the start of the run. */
export interface PricedPlan {
  edit: EditKind;
  instance?: string;
  machines: number;
  workers: number;
  /** time to finish if admitted, check included */
  seconds: number;
  /** the check's share of `seconds` that the run does not hide */
  checkSeconds: number;
  /** time to finish if the check rejects the edit and the engine falls back to the operator as written */
  secondsIfRejected: number;
  /** expected time: (1 - risk) * seconds + risk * secondsIfRejected */
  expectedSeconds: number;
  dollars: number;
  /** timeline segments for the UI */
  segments: { label: "boot" | "upload" | "run" | "check" | "flush" | "fallback"; start: number; end: number }[];
  meetsDeadline: boolean;
  meetsDeadlineIfRejected: boolean;
  withinBudget: boolean;
  /** a reason the planner gives for or against this plan */
  note: string;
}

export interface PlannerDecision {
  chosen?: PricedPlan;
  considered: PricedPlan[];
  /** the uplink caps the useful vCPUs at this many */
  uplinkVcpuCap: number;
  /** set when no plan fits; the user is asked */
  noPlanFits?: string;
}

/** How the check sample was drawn (C2). */
export interface SampleSpec {
  /** columns whose duplicated values are kept whole in the sample */
  keys: string[];
  /** the engine keeps one remainder row in this many */
  remainderRate: number;
  /** keep only duplicated keys whose salted hash falls in 1/keyRate (1 = every duplicated key: the guarantee holds) */
  keyRate: number;
  /** rows the sample may hold */
  budgetRows: number;
  /** whether every duplicated key is in the sample (sparse duplicates) or only a salted share (dense) */
  mode: "complete" | "budgeted";
  /** for budgeted mode: an upper bound on the chance of missing an edit that breaks at least `brokenKeys` keys */
  missBound?: { brokenKeys: number; probability: number };
}

/** The check's verdict (computed inside the engine). */
export interface CheckResult {
  verdict: "pass" | "fail" | "error";
  sampledRows: number;
  ofRows: number;
  duplicatedKeys: number;
  /** duplicated keys whose first copy the sender could not keep (memory bound); 0 = the guarantee holds */
  lostFirstCopies: number;
  /** output keys compared, and those that differ between the reference and the candidate */
  outputsCompared: number;
  outputsChanged: number;
  examples: string[];
  /** whether permuting rows within each key changed the candidate's output */
  orderSensitive: boolean;
  /** an error the candidate raised on the sample (e.g. a missing package) */
  error?: string;
  seconds: number;
  /** keys hidden from the agent and checked on all of their rows during the run */
  trickle?: { keys: number; changed: number; examples: string[] };
  /**
   * The rented run's real output for a salted share of input rows, against the same code run here on the same row.
   * `endRows` counts rows the code yielded only at the end, which no single input row explains.
   */
  witness?: { rows: number; changed: number; endRows: number; mode: "row" | "stateful" | ""; examples: string[] };
  /** the check failed on the sample and stopped the run before the rented machines finished */
  stoppedEarly?: boolean;
}

export type EditStatus =
  | "proposed"
  | "declined" // a declaration is invalid; nothing ran
  | "planned"
  | "waiting-for-user"
  | "running" // the candidate runs; its output is held; the check runs beside it
  | "admitted" // the check passed; the held output was released
  | "rejected" // the check failed; the held output was dropped and the operator as written ran instead
  | "rolled-back"
  | "stopped"; // the user stopped the run; the gate released nothing and the operator as written is back

/** A question the engine asks the user instead of guessing. */
export interface UserQuestion {
  id: string;
  reason: "repeated-failures" | "statistical-only" | "no-plan-fits";
  text: string;
  options: { id: string; label: string }[];
  answer?: string;
}

/** One event on the edit's ledger, in order. */
export interface LedgerEvent {
  at: number;
  what: string;
  detail?: string;
  tone: "info" | "good" | "bad" | "held";
}

export interface EditRecord {
  id: string;
  operatorId: string;
  operatorName: string;
  edit: Edit;
  /** problems with the declarations; non-empty = declined */
  declarationErrors: string[];
  status: EditStatus;
  plan?: PlannerDecision;
  sample?: SampleSpec;
  check?: CheckResult;
  question?: UserQuestion;
  ledger: LedgerEvent[];
  /** the region output, as released by the gate (pass) or by the fallback (fail) */
  released?: { by: "candidate" | "fallback"; rows: number; preview: Record<string, unknown>[] };
  /** who proposed it */
  proposer: "agent" | "user";
  /** the rented machine the candidate ran on, when sites are on */
  site?: { name: string; description: string; pricePerHour: number; vcpus: number; rentedAt: number };
  /** ms since the session started: the engine began the run / the check reached its verdict */
  runStartedAt?: number;
  verdictAt?: number;
  /** engine-owned operator ids, so a UI can follow their live progress */
  /** a cut's front part: bytes per row it sends over the uplink, measured before planning */
  frontBytesPerRow?: number;
  placedIds?: {
    sender: string;
    front?: string;
    candidate: string;
    check: string;
    gate: string;
    consumer: string;
    /** the operator that feeds the edited one, and the link that carries rows to the rented machine */
    source?: string;
    uplink?: string;
  };
  /** the engine's latest progress for each operator of the running try (rows in and out, state), by operator id */
  progress?: Record<string, { state: string; inputRows: number; outputRows: number }>;
  /** what the engine told the agent about this try, word for word */
  feedback?: string;
  /** the earlier try on the same operator that this one answers */
  answers?: string;
}

/** Everything the UI shows for one agent. */
export interface CheckedOffloadView {
  terms: PlanTerms;
  catalog: Instance[];
  edits: EditRecord[];
  /** per edit kind, how many of the agent's edits the check rejected so far */
  failures: Record<EditKind, number>;
  /** ms since the session started, when the view was made */
  now?: number;
  /** the canvas as the engine left it, while it has changed it; version grows with every change */
  canvas?: { version: number; content: unknown };
}
