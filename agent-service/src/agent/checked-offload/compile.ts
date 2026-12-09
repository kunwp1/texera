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

// Compiles an edit into the engine-owned operators' code (engine-ops.ts). Pure: admission.ts puts them on the canvas.

import { CANDIDATE, CHECK, CUT_FRONT, GATE, SENDER, fill } from "./engine-ops";
import type { Edit, SampleSpec } from "./types";

export interface CompiledEdit {
  sender: string;
  candidate: string;
  front?: string;
  check: string;
  gate: string;
  /** workers of the candidate (the back part, for a cut) */
  workers: number;
  /** the columns a cut passes across the uplink */
  passes: string[];
  /** the key the engine hash-partitions the candidate's input by ([] = round-robin) */
  partitionKey: string[];
  /** keys hidden from the agent and checked on every row during the run */
  trickle: { key: string; rate: number; max: number; realOutput: boolean } | null;
}

export interface CompileInput {
  edit: Exclude<Edit, { kind: "keep" }>;
  userCode: string;
  regionOutputCode: string;
  sample: SampleSpec;
  workers: number;
  /** the salt: drawn by the engine per run and never shown to the agent */
  salt: string;
  /** the operator's output columns (the trickle needs the key among them) */
  outputColumns: string[];
  /** spare on-prem cores bound how many hidden keys the trickle re-runs */
  spareCores: number;
  maxFirstCopies?: number;
}

export function compileEdit(c: CompileInput): CompiledEdit {
  const e = c.edit;
  const key = e.kind === "parallelize" ? e.key : [];
  // the trickle's key: the declared key, else the first sample key. If the operator's output carries it, the check
  // compares the candidate's real output for the hidden keys; otherwise it re-runs the candidate on their rows.
  const tkey = key.length === 1 ? key[0] : key.length === 0 ? (c.sample.keys[0] ?? "") : "";
  const treal = tkey !== "" && c.outputColumns.includes(tkey);
  // a hidden share of keys, about 1 in 50, at most 200 per spare core
  const trickle = tkey ? { key: tkey, rate: 50, max: 200 * Math.max(1, c.spareCores), realOutput: treal } : null;
  const nCheck = Math.max(2, Math.min(8, c.workers));
  const passes = e.kind === "cut" ? e.passes : [];
  const code = e.kind === "cut" ? e.backCode : (e.code ?? c.userCode);
  const values = {
    SALT: c.salt,
    KEYS: c.sample.keys,
    KEYRATE: c.sample.keyRate,
    REMRATE: c.sample.remainderRate,
    TKEY: tkey,
    TRATE: trickle?.rate ?? 0,
    TMAX: trickle?.max ?? 0,
    TREAL: treal,
    MAXFIRST: c.maxFirstCopies ?? 200_000,
    CODE: code,
    USER: c.userCode,
    KIND: e.kind,
    KEY: key,
    ORDERED: e.kind === "parallelize" ? e.ordered : false,
    NCHECK: nCheck,
    PASSES: passes,
    REGION_OUTPUT: c.regionOutputCode,
    FRONT: e.kind === "cut" ? e.frontCode : "",
    BACK: e.kind === "cut" ? e.backCode : "",
    // about 5 witness rows per check-sample stride: a few hundred on a large input
    WRATE: Math.max(1, Math.round(c.sample.remainderRate * 5)),
    OUTCOLS: c.outputColumns,
  };
  return {
    sender: fill(SENDER, values),
    candidate: fill(CANDIDATE, values),
    front: e.kind === "cut" ? fill(CUT_FRONT, { ...values, CODE: e.frontCode }) : undefined,
    check: fill(CHECK, values),
    gate: fill(GATE, values),
    workers: e.kind === "move" ? 1 : c.workers,
    partitionKey: key,
    passes,
    trickle,
  };
}
