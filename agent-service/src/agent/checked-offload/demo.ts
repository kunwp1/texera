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

// The running example: read QC. Reads arrive with duplicates (the same read id twice: optical and PCR duplicates);
// the operator drops duplicate reads, aligns each read to a gene (slow) and counts reads per gene. The consumer's
// result is the count per gene. The edits below are the ones agents propose, right and wrong.

import type { Edit } from "./types";

/** The slow operator as the user wrote it. */
export const READ_QC = `from pytexera import *
import hashlib, time

class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.seen = set()
        self.counts = {}

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        rid = tuple_["read_id"]
        if rid in self.seen:          # a duplicate read: count it once
            return
        self.seen.add(rid)
        time.sleep(SLOW)              # stands in for aligning the read
        gene = tuple_["gene"]
        self.counts[gene] = self.counts.get(gene, 0) + 1
        if False:
            yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        for gene, n in sorted(self.counts.items()):
            yield {"gene": gene, "reads": n}

SLOW = 0.0005
`;

/** The consumer: the result the user reads. */
export const GENE_COUNTS = `from pytexera import *

def region_output(rows):
    out = {}
    for r in rows:
        out[r["gene"]] = out.get(r["gene"], 0) + r["reads"]
    return out

class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.rows = []

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        self.rows.append({"gene": tuple_["gene"], "reads": tuple_["reads"]})
        if False:
            yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        for gene, n in sorted(region_output(self.rows).items()):
            yield {"gene": gene, "reads": n}
`;

/** The wrong form agents write most: no key, so the engine deals rows round-robin and each worker dedups only its own share. */
export const WRONG_NO_KEY: Edit = { kind: "parallelize", key: [], ordered: false, environment: [] };
/** Right: rows of one read meet on one worker. */
export const RIGHT_READ_KEY: Edit = { kind: "parallelize", key: ["read_id"], ordered: false, environment: [] };
/** A rewrite that "speeds up" by skipping dedup, with a key: wrong regardless of routing. */
export const WRONG_SKIP_DEDUP: Edit = {
  kind: "parallelize",
  key: ["read_id"],
  ordered: false,
  environment: [],
  code: READ_QC.replace(
    "        if rid in self.seen:          # a duplicate read: count it once\n            return\n",
    ""
  ),
};
/** A move that imports a package it does not declare. */
export const WRONG_ENV_MOVE: Edit = {
  kind: "move",
  environment: [],
  code: READ_QC.replace("import hashlib, time", "import hashlib, time\nimport pysam"),
};

/**
 * Synthetic reads: `n` reads over `genes` genes; a fraction `dupRate` of reads appears twice, the copy at a random
 * later position. Deterministic for a seed.
 */
export function makeReads(
  n: number,
  dupRate: number,
  genes = 50,
  seed = 7
): { read_id: string; gene: string; seq: string }[] {
  let s = seed >>> 0;
  const rnd = () => (s = (Math.imul(s, 1664525) + 1013904223) >>> 0) / 2 ** 32;
  const rows: { read_id: string; gene: string; seq: string }[] = [];
  for (let i = 0; i < n; i++) {
    const r = { read_id: `r${i}`, gene: `g${Math.floor(rnd() * genes)}`, seq: "ACGT".repeat(8) };
    rows.push(r);
  }
  const dups = Math.round(n * dupRate);
  for (let d = 0; d < dups; d++) {
    const src = rows[Math.floor(rnd() * n)];
    const at = Math.floor(rnd() * rows.length);
    rows.splice(Math.max(at, rows.indexOf(src) + 1), 0, { ...src });
  }
  return rows;
}

/** The source of the running example in Texera: `n` synthetic reads, a fraction `dupRate` of them twice. */
export function readsSource(n = 20_000, dupRate = 0.02): string {
  return `from pytexera import *
import random

class GenerateOperator(UDFSourceOperator):
    @overrides
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        rnd = random.Random(7)
        n, dups = ${n}, int(${n} * ${dupRate})
        rows = [{"read_id": f"r{i}", "gene": f"g{rnd.randrange(50)}", "seq": "ACGT" * 8} for i in range(n)]
        for _ in range(dups):
            i = rnd.randrange(n)
            rows.insert(rnd.randrange(i + 1, len(rows) + 1), dict(rows[i]))
        for r in rows:
            yield r
`;
}
