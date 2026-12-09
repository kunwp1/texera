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

// The key-complete check sample (C2). A uniform sample of rows rarely holds both copies of a duplicated key, so it
// misses edits that break only when two rows of one key meet (a per-worker dedup, a per-worker count). This sample
// holds every row, with its position, of every duplicated key, plus a uniform remainder. When duplicates are sparse the
// sample covers every duplicated key, so an edit that changes the output of any key whose rows all reach one worker
// in the reference but not in the candidate is caught for certain. When they are dense the engine keeps a salted
// share of the duplicated keys under a row budget and states a bound on the chance of a miss.
//
// The same algorithm runs inside the engine, streaming, on the uplink sender (engine-ops.ts). This TypeScript copy
// plans the sample's size and is the reference for the tests.

import type { OperatorProfile, SampleSpec } from "./types";

/** FNV-1a 32-bit hash of a salted string; the Python side uses the same function. */
export function fnv1a(s: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

/**
 * Plans the sample: which columns are sample keys, the remainder rate and, when duplicated rows would overflow the
 * budget, the share of duplicated keys kept.
 *
 *   keys: the declared key, plus every column the probe found key-like (some, but not most, values repeat): a declared
 *         key that is too fine would otherwise hide the groups the operator really depends on.
 */
export function planSample(
  p: OperatorProfile,
  declaredKey: string[],
  budgetRows = 50_000,
  remainderRows = 2_000
): SampleSpec {
  const keyLike = Object.entries(p.duplicateRate)
    .filter(([c, r]) => !declaredKey.includes(c) && r >= 0.001 && r < 0.5)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 3)
    .map(([c]) => c);
  const keys = [...declaredKey, ...keyLike];
  const dupRows = Math.round(
    p.rows *
      Math.min(
        1,
        keys.reduce((s, c) => s + (p.duplicateRate[c] ?? 0), 0)
      )
  );
  const remainderRate = Math.max(1, Math.round(p.rows / remainderRows));
  const room = Math.max(1, budgetRows - Math.round(p.rows / remainderRate));
  if (dupRows <= room) return { keys, remainderRate, keyRate: 1, budgetRows, mode: "complete" };
  const keyRate = Math.ceil(dupRows / room);
  return { keys, remainderRate, keyRate, budgetRows, mode: "budgeted", missBound: missBound(keyRate, 10) };
}

/**
 * Budgeted mode keeps each duplicated key with probability q = 1/keyRate, independently (salted hash the agent cannot
 * see). An edit that breaks at least b keys escapes the check only if none of them is kept: (1 - q)^b.
 */
export function missBound(keyRate: number, brokenKeys: number) {
  return { brokenKeys, probability: Math.pow(1 - 1 / keyRate, brokenKeys) };
}

export type Row = Record<string, unknown>;

/** Positions (in input order) of the rows the sample holds, for the given spec and salt. */
export function keyCompleteSample(rows: Row[], spec: SampleSpec, salt: string): number[] {
  const counts = spec.keys.map(() => new Map<string, number>());
  rows.forEach(r => spec.keys.forEach((k, j) => counts[j].set(String(r[k]), (counts[j].get(String(r[k])) ?? 0) + 1)));
  const out: number[] = [];
  rows.forEach((r, i) => {
    const dupKept = spec.keys.some((k, j) => {
      const v = String(r[k]);
      return (counts[j].get(v) ?? 0) > 1 && fnv1a(`${salt}:k:${k}=${v}`) % spec.keyRate === 0;
    });
    const remainder = fnv1a(`${salt}:r:${i}`) % spec.remainderRate === 0;
    if (dupKept || remainder) out.push(i);
  });
  return out;
}

/** A uniform sample of the same size, for comparison. */
export function uniformSample(n: number, size: number, salt: string): number[] {
  const rate = Math.max(1, Math.round(n / Math.max(1, size)));
  const out: number[] = [];
  for (let i = 0; i < n; i++) if (fnv1a(`${salt}:u:${i}`) % rate === 0) out.push(i);
  return out;
}
