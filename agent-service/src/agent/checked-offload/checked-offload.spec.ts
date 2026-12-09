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
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { WorkflowState } from "../workflow-state";
import { CheckedOffload, earlyVerdict, errorTail } from "./admission";
import { compileEdit } from "./compile";
import { checkDeclarations, importsOf } from "./declarations";
import {
  GENE_COUNTS,
  READ_QC,
  RIGHT_READ_KEY,
  WRONG_ENV_MOVE,
  WRONG_NO_KEY,
  WRONG_SKIP_DEDUP,
  makeReads,
} from "./demo";
import { FRONT_PROBE, fill } from "./engine-ops";
import { COUNT_KEYPHRASES, EXTRACT_KEYPHRASES, KP_BACK, KP_FRONT } from "./keyphrases";
import { DEFAULT_TERMS, plan, uplinkVcpuCap, DEFAULT_CATALOG } from "./planner";
import { keyCompleteSample, missBound, planSample, uniformSample } from "./sampler";
import type { Edit, OperatorProfile, SampleSpec } from "./types";

const FAST_QC = READ_QC.replace("SLOW = 0.0005", "SLOW = 0");

function simulate(
  edit: Exclude<Edit, { kind: "keep" }>,
  rows: Record<string, unknown>[],
  sample: SampleSpec,
  workers = 4
) {
  const c = compileEdit({
    edit:
      edit.kind === "parallelize" && edit.code
        ? { ...edit, code: edit.code.replace("SLOW = 0.0005", "SLOW = 0") }
        : edit,
    userCode: FAST_QC,
    regionOutputCode: GENE_COUNTS,
    sample,
    workers,
    salt: "test-salt",
    outputColumns: ["gene", "reads"],
    spareCores: 1,
  });
  const dir = mkdtempSync(join(tmpdir(), "co-sim-"));
  const spec = join(dir, "spec.json");
  writeFileSync(spec, JSON.stringify({ rows, ...c, key: c.partitionKey, consumer: GENE_COUNTS }));
  const p = Bun.spawnSync(["python3", join(import.meta.dir, "engine-sim.py"), spec]);
  if (p.exitCode !== 0) throw new Error(p.stderr.toString());
  return JSON.parse(p.stdout.toString());
}

const profile = (rows: number): OperatorProfile => ({
  columns: ["read_id", "gene", "seq"],
  rows,
  bytes: rows * 300,
  secondsPerRow: 0.0009,
  fixedSeconds: 2,
  onPremCores: 4,
  spareCores: 1,
  duplicateRate: { read_id: 0.04, gene: 1, seq: 1 },
  columnBytes: { read_id: 12, gene: 4, seq: 280 },
});

describe("declarations (C1)", () => {
  test("a key that is not an input column is declined", () => {
    const e: Edit = { kind: "parallelize", key: ["readid"], ordered: false, environment: [] };
    expect(checkDeclarations(e, READ_QC, ["read_id", "gene", "seq"])[0]).toContain("readid is not an input column");
  });
  test("a move whose code imports an undeclared package is declined", () => {
    expect(checkDeclarations(WRONG_ENV_MOVE, READ_QC, ["read_id"])[0]).toContain("pysam");
    expect(
      checkDeclarations({ ...(WRONG_ENV_MOVE as any), environment: ["pysam==0.22"] }, READ_QC, ["read_id"])
    ).toEqual([]);
  });
  test("a cut's back part may read only what the cut passes", () => {
    const back = `class ProcessTupleOperator(UDFOperatorV2):\n    def process_tuple(self, tuple_, port):\n        yield {"g": tuple_["gene"], "s": tuple_["seq"]}\n`;
    const e: Edit = { kind: "cut", frontCode: back, backCode: back, passes: ["gene"], environment: [] };
    expect(checkDeclarations(e, READ_QC, ["gene", "seq"])[0]).toContain("reads seq");
  });
  test("imports are read from code", () => {
    expect(importsOf("import numpy as np\nfrom Bio.Seq import Seq\nimport os, re")).toEqual([
      "numpy",
      "Bio",
      "os",
      "re",
    ]);
  });
});

describe("planner (C1)", () => {
  test("prices the check and the rejected case; a plan that fails the deadline only if rejected loses to one that does not", () => {
    const d = plan(
      RIGHT_READ_KEY,
      { ...profile(1_000_000), secondsPerRow: 0.005 },
      { ...DEFAULT_TERMS, deadlineSeconds: 3600 }
    );
    expect(d.chosen).toBeDefined();
    expect(d.chosen!.edit).toBe("parallelize");
    expect(d.chosen!.secondsIfRejected).toBeGreaterThan(d.chosen!.seconds);
    expect(d.considered.some(c => c.edit === "keep")).toBe(true);
  });
  test("keeps the operator on-prem when that already meets the deadline", () => {
    expect(plan(RIGHT_READ_KEY, profile(10_000), DEFAULT_TERMS).chosen!.edit).toBe("keep");
  });
  test("asks the user when no plan fits", () => {
    const d = plan(RIGHT_READ_KEY, profile(20_000_000), { ...DEFAULT_TERMS, deadlineSeconds: 60 });
    expect(d.chosen).toBeUndefined();
    expect(d.noPlanFits).toContain("no plan finishes");
  });
  test("the uplink caps useful vCPUs", () => {
    expect(uplinkVcpuCap(profile(1), DEFAULT_TERMS, DEFAULT_CATALOG[0])).toBeGreaterThan(10);
    expect(uplinkVcpuCap(profile(1), DEFAULT_TERMS, DEFAULT_CATALOG[0])).toBeLessThan(60);
  });
});

describe("key-complete sample (C2)", () => {
  const rows = makeReads(5000, 0.02);
  test("holds every row of every duplicated key", () => {
    const spec = planSample(profile(rows.length), []);
    expect(spec.keys).toEqual(["read_id"]);
    expect(spec.mode).toBe("complete");
    const s = new Set(keyCompleteSample(rows, spec, "x"));
    const count = new Map<string, number>();
    rows.forEach(r => count.set(r.read_id, (count.get(r.read_id) ?? 0) + 1));
    rows.forEach((r, i) => {
      if (count.get(r.read_id)! > 1) expect(s.has(i)).toBe(true);
    });
  });
  test("dense duplicates switch to a salted share with a stated bound", () => {
    const spec = planSample({ ...profile(10_000_000), duplicateRate: { read_id: 0.4 } }, []);
    expect(spec.mode).toBe("budgeted");
    expect(spec.missBound!.probability).toBeLessThan(1);
    expect(missBound(2, 10).probability).toBeCloseTo(1 / 1024);
  });
  test("a uniform sample of the same size usually misses both copies", () => {
    const spec = planSample(profile(rows.length), []);
    const size = keyCompleteSample(rows, spec, "x").length;
    const u = new Set(uniformSample(rows.length, size, "x"));
    let pairs = 0;
    const firstAt = new Map<string, number>();
    rows.forEach((r, i) => {
      if (firstAt.has(r.read_id) && u.has(i) && u.has(firstAt.get(r.read_id)!)) pairs++;
      if (!firstAt.has(r.read_id)) firstAt.set(r.read_id, i);
    });
    expect(pairs).toBeLessThan(15); // of ~100 duplicated reads
  });
});

describe("the check inside the engine (C3), run as the engine wires it", () => {
  const rows = makeReads(3000, 0.02);
  const spec = planSample(profile(rows.length), []);
  test("round-robin with per-worker dedup is caught, and its output is dropped", () => {
    const r = simulate(WRONG_NO_KEY as any, rows, spec);
    expect(r.verdict.verdict).toBe("fail");
    expect(r.verdict.outputs_changed).toBeGreaterThan(0);
    expect(r.verdict.lost_first_copies).toBe(0);
    expect(r.released).toBe(0);
  });
  test("routing by the read id passes, and the gate releases exactly the operator's result", () => {
    const r = simulate(RIGHT_READ_KEY as any, rows, planSample(profile(rows.length), ["read_id"]));
    expect(r.verdict.verdict).toBe("pass");
    expect(r.verdict.trickle_keys).toBeGreaterThan(0);
    const expected: Record<string, number> = {};
    const seen = new Set<string>();
    for (const x of rows)
      if (!seen.has(x.read_id)) {
        seen.add(x.read_id);
        expected[x.gene] = (expected[x.gene] ?? 0) + 1;
      }
    expect(r.summary).toEqual(expected);
  });
  test("dedup depends on earlier rows, so witnesses are skipped instead of misfiring", () => {
    const r = simulate(RIGHT_READ_KEY as any, rows, planSample(profile(rows.length), ["read_id"]));
    expect(r.verdict.witness_mode).toBe("stateful");
    expect(r.verdict.witness_rows).toBe(0);
    expect(r.verdict.verdict).toBe("pass");
  });
  test("a rewrite that skips dedup is caught even with the right key", () => {
    const r = simulate(WRONG_SKIP_DEDUP as any, rows, planSample(profile(rows.length), ["read_id"]));
    expect(r.verdict.verdict).toBe("fail");
  });
  test("with only a uniform sample (no sample keys) the same wrong form usually slips through", () => {
    const uniform: SampleSpec = { ...spec, keys: [], remainderRate: Math.round(rows.length / 200) };
    const r = simulate(WRONG_NO_KEY as any, rows, uniform);
    expect(r.verdict.verdict).toBe("pass");
  });
  test("when the sender cannot keep first copies, the check says so", () => {
    const c = compileEdit({
      edit: WRONG_NO_KEY as any,
      userCode: FAST_QC,
      regionOutputCode: GENE_COUNTS,
      sample: spec,
      workers: 4,
      salt: "s",
      outputColumns: ["gene", "reads"],
      spareCores: 1,
      maxFirstCopies: 0,
    });
    const dir = mkdtempSync(join(tmpdir(), "co-sim-"));
    writeFileSync(join(dir, "s.json"), JSON.stringify({ rows, ...c, key: [], consumer: GENE_COUNTS }));
    const out = JSON.parse(
      Bun.spawnSync(["python3", join(import.meta.dir, "engine-sim.py"), join(dir, "s.json")]).stdout.toString()
    );
    expect(out.verdict.lost_first_copies).toBeGreaterThan(0);
  });
});

describe("the keyphrase story on real PubMed abstracts", () => {
  const path = "/Users/kunwoopark/data/pubmed-demo/abstracts.jsonl";
  const have = existsSync(path);
  const rows = have
    ? readFileSync(path, "utf8")
        .split("\n")
        .slice(0, 1500)
        .filter(Boolean)
        .map(l => JSON.parse(l))
    : [];
  const kpProfile: OperatorProfile = { ...profile(rows.length), columns: ["pmid", "text"] };
  const run = (edit: Exclude<Edit, { kind: "keep" }>, tamper?: string) => {
    const c = compileEdit({
      edit,
      userCode: EXTRACT_KEYPHRASES,
      regionOutputCode: COUNT_KEYPHRASES,
      sample: { ...planSample(kpProfile, []), remainderRate: 3 },
      workers: 4,
      salt: "kp",
      outputColumns: ["pmid", "phrases"],
      spareCores: 1,
    });
    const dir = mkdtempSync(join(tmpdir(), "co-kp-"));
    writeFileSync(
      join(dir, "s.json"),
      JSON.stringify({ rows, ...c, key: c.partitionKey, consumer: COUNT_KEYPHRASES, tamper })
    );
    const p = Bun.spawnSync(["python3", join(import.meta.dir, "engine-sim.py"), join(dir, "s.json")]);
    if (p.exitCode !== 0) throw new Error(p.stderr.toString());
    return JSON.parse(p.stdout.toString());
  };
  test.skipIf(!have)(
    "running the extractor as written on 4 workers changes the counts, and is dropped",
    () => {
      const r = run({ kind: "parallelize", key: [], ordered: false, environment: [] });
      expect(r.verdict.verdict).toBe("fail");
      expect(r.released).toBe(0);
      // the sample decides it: the check stops the run instead of waiting for the rented machines
      expect(r.stopped).toBe(true);
    },
    120_000
  );
  const CUT: Exclude<Edit, { kind: "keep" }> = {
    kind: "cut",
    frontCode: KP_FRONT,
    backCode: KP_BACK,
    passes: ["pmid", "text", "idf"],
    environment: [],
  };
  test.skipIf(!have)(
    "the rented run's real output is witnessed row by row",
    () => {
      const r = run(CUT);
      expect(r.verdict.witness_mode).toBe("row");
      expect(r.verdict.witness_rows).toBeGreaterThan(0);
      expect(r.verdict.witness_changed).toBe(0);
    },
    120_000
  );
  test.skipIf(!have)(
    "a rented machine whose environment changes what the code computes is caught by the witnesses, and dropped",
    () => {
      const r = run(CUT, "phrases");
      expect(r.verdict.outputs_changed).toBe(0);
      expect(r.verdict.witness_changed).toBeGreaterThan(0);
      expect(r.verdict.verdict).toBe("fail");
      expect(r.released).toBe(0);
    },
    120_000
  );
  test.skipIf(!have)(
    "corpus statistics first, ranking split over 4 workers, passes",
    () => {
      const r = run({
        kind: "cut",
        frontCode: KP_FRONT,
        backCode: KP_BACK,
        passes: ["pmid", "text", "idf"],
        environment: [],
      });
      expect(r.verdict.verdict).toBe("pass");
      expect(r.released).toBeGreaterThan(0);
    },
    120_000
  );
});

// A natural right-but-heavy cut: the corpus statistics stay on-prem, but every row carries the whole IDF map.
const WHOLE_MAP_FRONT = `from pytexera import *
import json, math
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.docs = []
    def process_tuple(self, tuple_, port):
        self.docs.append((tuple_["pmid"], tuple_["text"]))
        if False:
            yield
    def on_finish(self, port):
        df = {}
        for _, t in self.docs:
            for w in set(t.lower().split()):
                df[w] = df.get(w, 0) + 1
        idf = json.dumps({w: math.log(len(self.docs) / c) for w, c in df.items()})
        for pmid, t in self.docs:
            yield {"pmid": pmid, "text": t, "idf_json": idf}
`;

/** Runs the front probe exactly as the engine would, on a prefix of real abstracts, with a stand-in for pytexera. */
function frontProbe(frontCode: string, rows: Record<string, unknown>[]) {
  const dir = mkdtempSync(join(tmpdir(), "co-front-"));
  const prefix = join(dir, "prefix.json");
  writeFileSync(prefix, JSON.stringify(rows));
  writeFileSync(join(dir, "op.py"), fill(FRONT_PROBE, { PREFIX_PATH: join(dir, "prefix.pkl"), FRONT: frontCode }));
  const harness = `
import json, pickle, sys, types
from typing import Iterator, Optional, Union
stub = types.ModuleType("pytexera")
class Tuple(dict):
    def as_dict(self): return dict(self)
class UDFOperatorV2:
    def open(self): pass
    def close(self): pass
    def on_finish(self, port): yield from ()
class UDFSourceOperator: pass
for k, v in dict(Tuple=Tuple, UDFOperatorV2=UDFOperatorV2, UDFSourceOperator=UDFSourceOperator, overrides=lambda f: f,
                 TupleLike=dict, TableLike=list, Iterator=Iterator, Optional=Optional, Union=Union).items():
    setattr(stub, k, v)
stub.__all__ = list(vars(stub).keys())
sys.modules["pytexera"] = stub
d = sys.argv[1]
pickle.dump(json.load(open(d + "/prefix.json")), open(d + "/prefix.pkl", "wb"))
ns = {}
exec(compile(open(d + "/op.py").read(), "op", "exec"), ns)
print(json.dumps(list(ns["GenerateOperator"]().produce())[0]))
`;
  writeFileSync(join(dir, "harness.py"), harness);
  const p = Bun.spawnSync(["python3", join(dir, "harness.py"), dir]);
  if (p.exitCode !== 0) throw new Error(p.stderr.toString());
  const r = JSON.parse(p.stdout.toString());
  return { ...r, colbytes: JSON.parse(r.colbytes) as Record<string, number> };
}

describe("measuring a cut's front part before planning", () => {
  const path = "/Users/kunwoopark/data/pubmed-demo/abstracts.jsonl";
  const have = existsSync(path);
  const rows = have
    ? readFileSync(path, "utf8")
        .split("\n")
        .slice(0, 2000)
        .filter(Boolean)
        .map(l => JSON.parse(l))
    : [];
  test.skipIf(!have)(
    "a front that passes each abstract's own IDF stays near the input size",
    () => {
      const r = frontProbe(KP_FRONT, rows);
      expect(r.error).toBe("");
      expect(r.rows_out).toBe(rows.length);
      expect(r.colbytes.idf).toBeLessThan(4 * r.colbytes.text);
    },
    120_000
  );
  test.skipIf(!have)(
    "a front that passes the whole IDF map is measured as far larger than the input",
    () => {
      const r = frontProbe(WHOLE_MAP_FRONT, rows);
      expect(r.colbytes.idf_json).toBeGreaterThan(100 * r.colbytes.text);
    },
    120_000
  );
  test("a front that raises is reported, not priced", () => {
    const r = frontProbe(WHOLE_MAP_FRONT.replace("df = {}", "raise ValueError('boom')"), [{ pmid: "1", text: "a b" }]);
    expect(r.error).toContain("ValueError: boom");
  });
  test("the planner prices the measured columns: a heavy passed column leaves no plan that fits", () => {
    const p: OperatorProfile = {
      columns: ["pmid", "text"],
      rows: 234_184,
      bytes: 234_184 * 1800,
      secondsPerRow: 0.0066,
      fixedSeconds: 2,
      onPremCores: 1,
      spareCores: 1,
      duplicateRate: {},
      columnBytes: { pmid: 8, text: 1800 },
    };
    const terms = { ...DEFAULT_TERMS, deadlineSeconds: 720, budgetDollars: 2, maxMachines: 1 };
    const cut = (passes: string[]) => ({ kind: "cut", frontCode: "", backCode: "", passes, environment: [] }) as Edit;
    const light = plan(cut(["pmid", "text", "idf"]), { ...p, columnBytes: { ...p.columnBytes, idf: 1500 } }, terms);
    const heavy = plan(
      cut(["pmid", "text", "idf_json"]),
      { ...p, columnBytes: { ...p.columnBytes, idf_json: 600_000 } },
      terms
    );
    expect(light.chosen).toBeDefined();
    expect(heavy.chosen).toBeUndefined();
    expect(heavy.noPlanFits).toContain("no plan finishes");
  });
});

describe("only the engine rents machines", () => {
  test("a site the agent set by hand never reaches an execution; the engine's do", () => {
    const ws = new WorkflowState();
    ws.onlyEngineRents = true;
    ws.setOperatorSite("op1", "c5.4xlarge");
    ws.setOperatorRequirement("op1", { vcpus: 16 } as any);
    ws.setOperatorSite("op1-co-candidate", "c7a.2xlarge");
    ws.engineOwned.add("op1-co-candidate");
    expect(ws.getSettings().operatorSites).toEqual({ "op1-co-candidate": "c7a.2xlarge" });
    expect(ws.getSettings().operatorRequirements).toEqual({});
  });
});

describe("the verdict of a check that stopped the run", () => {
  const tb = (json: string) =>
    'Traceback (most recent call last):\n  File "udf-v1.py", line 183, in on_finish\n' +
    '    raise RuntimeError("CO_VERDICT " + _compact(self.res))\n\nRuntimeError: CO_VERDICT ' +
    json;
  const v = JSON.stringify({
    verdict: "fail",
    sampled_rows: 2004,
    of_rows: 234184,
    duplicated_keys: 0,
    lost_first_copies: 0,
    outputs_compared: 11166,
    outputs_changed: 2133,
    order_sensitive: "no",
    error: "",
    seconds: 31.2,
    examples: ["ablated hair cells: 1 as written vs 0 edited"],
  });
  const result = (msg: string) =>
    ({
      state: "Failed",
      operators: { chk: { state: "Failed", errorMessages: [{ message: msg }] } },
      errors: [],
    }) as any;
  test("is read from the raised line, not the source line the traceback quotes", () => {
    const c = earlyVerdict(result(tb(v)), "chk");
    expect(c?.verdict).toBe("fail");
    expect(c?.outputsChanged).toBe(2133);
    expect(c?.examples[0]).toContain("ablated hair cells");
    expect(c?.stoppedEarly).toBe(true);
  });
  test("an ordinary failure is not taken for a verdict", () => {
    expect(earlyVerdict(result("Traceback ...\nKeyError: 'idf'"), "chk")).toBeUndefined();
  });
  test("a traceback is cut to its last frames", () => {
    const t = errorTail("x: Traceback (most recent call last):\n  File a\n    f()\n  File b\n    g()\nKeyError: 'idf'");
    expect(t.split("\n").length).toBe(4);
    expect(t).toContain("KeyError: 'idf'");
  });
});

describe("only checked edits change what feeds the user's result", () => {
  const ws = new WorkflowState();
  const add = (id: string, code: string) =>
    ws.addOperator({ operatorID: id, operatorType: "PythonUDFV2", operatorProperties: { code }, inputPorts: [], outputPorts: [] } as any);
  add("src", "source");
  add("slow", "slow code");
  add("count", "def region_output(rows):\n    return {}");
  add("side", "a side branch");
  const link = (a: string, b: string) =>
    ws.addLink({ linkID: `${a}-${b}`, source: { operatorID: a, portID: "output-0" }, target: { operatorID: b, portID: "input-0" } });
  link("src", "slow");
  link("slow", "count");
  const co = new CheckedOffload(ws, () => undefined as any);
  test("rewriting the slow operator in place is refused, with the way to do it", () => {
    expect(co.guardEdit("slow", { code: "x" })).toContain("proposeOffloadEdit");
    expect(co.guardEdit("slow", { workers: 8 })).toBeDefined();
    expect(co.guardEdit("count", {}, "relink")).toBeDefined();
    expect(co.guardEdit("src", {}, "delete")).toBeDefined();
  });
  test("renaming, and operators that do not reach the result, stay free", () => {
    expect(co.guardEdit("slow", { customDisplayName: "x" })).toBeUndefined();
    expect(co.guardEdit("side", { code: "y" })).toBeUndefined();
  });
});
