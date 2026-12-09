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

// Status: superseded by Checked Offload (../checked-offload). Registered only when CHECKED_OFFLOAD is off; kept for
// the earlier scale-out experiments.

// Prototype (research): the agent names how a slow Python operator may be split (a *form*); this tool compiles the
// form into dataflow operators and links on the canvas, places them on an execution site, adds a shadow check on the
// operator's input edge that tests the form at the region's output, runs the workflow and returns the check's verdict.

import { z } from "zod";
import { tool } from "ai";
import type { OperatorLink, OperatorPredicate, PortDescription } from "../../types/workflow";
import type { WorkflowState } from "../workflow-state";
import { resolveExecutionSite } from "../../api/execution-site-api";
import {
  buildLogicalPlan,
  executionEndpointFor,
  executeWorkflowHttp,
  getWorkflowMutex,
  type ExecutionConfig,
} from "./workflow-execution-tools";
import { createErrorResult, failureText, resultRecords } from "./tools-utility";

export const TOOL_NAME_SPLIT_OPERATOR = "splitOperator";
const RUN_TIMEOUT_MS = 40 * 60 * 1000;
const py = (s: string) => JSON.stringify(s);

// Every generated operator runs the original operator's code in its own namespace and calls its split hooks:
//   INPUT                         name of the input column holding one batch of data
//   align(items, threads)         the operator on a list of batches -> output rows (what the operator itself does)
//   pass1(items, threads)         global pre-pass: partial state of these batches (a string)
//   merge(states)                 combine partial states into the state the whole input would build
//   pass2(items, state, threads)  the operator on these batches given the combined state -> output rows
// The region's output operator defines region_output(rows) -> {key: number}, the result the user consumes.
const PRELUDE = `from pytexera import *
import os, json, hashlib, random, time
_op = {}
exec(compile(__ORIGINAL__, "<operator>", "exec"), _op)
_user = {}
exec(compile(__USER__, "<user-operator>", "exec"), _user)
def _as_written(items):
    # the operator exactly as the user wrote it (not the agent's hooks), on these batches: what every form is judged
    # against. Each batch is given as a tuple holding the operator's input column.
    cls = _user.get("ProcessTupleOperator")
    if cls is None:
        return list(_op["align"](items, _threads()))
    o = cls(); o.open()
    rows = []
    for x in items:
        rows.extend(r for r in (o.process_tuple({_op["INPUT"]: x}, 0) or []) if r is not None)
    rows.extend(r for r in (o.on_finish(0) or []) if r is not None)
    return rows
def _cpus():
    # CPUs this machine gives the operator: a computing-unit pod's CPU limit (cgroup), a local stand-in for one
    # (~/.texera/cu-cpus), or every core (an execution site)
    try:
        q, p = open("/sys/fs/cgroup/cpu.max").read().split()
        return max(1, round(int(q) / int(p)))
    except Exception:
        pass
    try:
        return int(open(os.path.expanduser("~/.texera/cu-cpus")).read())
    except Exception:
        return os.cpu_count() or 1
def _threads():
    return max(1, _cpus() // __WORKERS__)
_T0 = None
def _mark(what):
    # a timestamped line in the operator's console (the tool reports them as the run's timeline)
    print(f"@{time.time():.1f} {what}", flush=True)
    import sys
    sys.__stderr__.write(f"SPLITMARK {time.time():.1f} {os.getpid()} {what}\\n"); sys.__stderr__.flush()
    try:
        with open("/tmp/split-marks.log", "a") as f:
            f.write(f"{time.time():.1f} {os.getpid()} {what}\\n")
    except Exception:
        pass
def _stagger():
    # many workers of one operator finish together and commit their output to one table at once; on a rented
    # machine whose catalog is remote the commits conflict, so spread them out (workaround for an engine limit)
    if __WORKERS__ >= 4:
        time.sleep(random.uniform(0, 1.5 * __WORKERS__))
def _state(x):
    # a state kept in a file on this machine
    if isinstance(x, str) and x.startswith("S:"):
        return open(x[2:]).read()
    return x
def _item(x):
    # a batch that crossed the uplink arrives compressed (see ROUTE)
    if isinstance(x, str) and x.startswith("Z:"):
        import base64, zlib
        return zlib.decompress(base64.b64decode(x[2:])).decode()
    return x
`;

// Pass 1 keeps its batches in a local file and hands pass 2 (on the same machine) a reference to it, so the data
// crosses the engine once.
const P1 = `${PRELUDE}
import pickle, tempfile
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.items = []
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        if not self.items:
            _mark("pass1 first batch")
        x = tuple_[_op["INPUT"]]
        if isinstance(x, str) and x.startswith("F:"):
            # a file the spool wrote on this machine (see SPOOL)
            with open(x[2:], "rb") as f:
                self.items.extend(_item(y) for y in pickle.load(f))
            os.remove(x[2:])
        else:
            self.items.append(_item(x))
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        _mark(f"pass1 all {len(self.items)} batches in")
        # one file per pass-2 worker, so the engine's round-robin gives every pass-2 worker an equal share
        k = __WORKERS__
        for i in range(k):
            part = self.items[i::k]
            if not part:
                continue
            fd, path = tempfile.mkstemp(prefix="split_p1_", suffix=".pkl")
            with os.fdopen(fd, "wb") as f:
                pickle.dump(part, f, protocol=pickle.HIGHEST_PROTOCOL)
            yield {"kind": "data", "payload": "F:" + path}
        st = _op["pass1"](self.items, _threads())
        _mark("pass1 done")
        if __STATEFILE__:
            # the merge runs on this machine: hand it a file, so the state does not cross to the computing unit
            fd, path = tempfile.mkstemp(prefix="split_st_", suffix=".txt")
            with os.fdopen(fd, "w") as f:
                f.write(st)
            st = "S:" + path
        yield {"kind": "state", "payload": st}
        _stagger()
`;

const MERGE = `${PRELUDE}
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.states = []
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        if tuple_["kind"] == "state":
            self.states.append(_state(tuple_["payload"]))
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        _mark(f"merge {len(self.states)} states")
        st = _op["merge"](self.states)
        if __STATEFILE__:
            import tempfile
            fd, path = tempfile.mkstemp(prefix="split_merged_", suffix=".txt")
            with os.fdopen(fd, "w") as f:
                f.write(st)
            st = "S:" + path
        _mark("merge done")
        yield {"state": st}
`;

// Sends the merged state, kept in a file on the site, to the computing unit's pass 2 (one reader across the uplink).
const FORWARD = `${PRELUDE}
class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield {"state": _state(tuple_["state"])}
`;

const RELAY = `from pytexera import *
class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
`;

// The operator itself on a rented machine, fed the spool's local files (independent form).
const INDEPENDENT = `${PRELUDE}
import pickle
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.items = []
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        x = tuple_[_op["INPUT"]]
        if isinstance(x, str) and x.startswith("F:"):
            with open(x[2:], "rb") as f:
                self.items.extend(_item(y) for y in pickle.load(f))
            os.remove(x[2:])
        else:
            self.items.append(_item(x))
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        for row in _op["align"](self.items, _threads()):
            yield row
        _stagger()
`;

// The site's single receiver of its share of the edge: one worker reads what crossed the uplink once, and leaves it
// in one local file per pass-1 worker, so the many workers on the site never read across the uplink themselves.
const SPOOL = `${PRELUDE}
import pickle, tempfile
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.items = []
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        if not self.items:
            _mark("spool first batch")
        self.items.append(tuple_[_op["INPUT"]])
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        _mark(f"spool all {len(self.items)} batches in")
        k = __WORKERS__
        for i in range(k):
            part = self.items[i::k]
            if not part:
                continue
            fd, path = tempfile.mkstemp(prefix="split_spool_", suffix=".pkl")
            with os.fdopen(fd, "wb") as f:
                pickle.dump(part, f, protocol=pickle.HIGHEST_PROTOCOL)
            yield {_op["INPUT"]: "F:" + path}
`;

// port 0: the merged state, broadcast to every worker; port 1: the data, read after port 0 (port dependency)
const P2 = `${PRELUDE}
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.items, self.state = [], None
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        if port == 0:
            self.state = _state(tuple_["state"])
        elif tuple_["kind"] == "data":
            x = tuple_["payload"]
            if x.startswith("F:"):
                import pickle
                with open(x[2:], "rb") as f:
                    self.items.extend(pickle.load(f))
                os.remove(x[2:])
            else:
                self.items.append(x)
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        if port != 1:
            return
        _mark(f"pass2 start, {len(self.items)} batches")
        rows = _op["pass2"](self.items, self.state, _threads())
        _mark("pass2 done")
        for row in rows:
            yield row
        _stagger()
`;

// Splits the edge between the computing unit and a site: this copy keeps every batch whose position falls on its
// side, so only the site's share crosses the uplink. Both copies see the same stream, so the shares are disjoint.
// The site's copy compresses the operator's input column before it crosses the uplink (the site's pass 1 inflates it).
const ROUTE = `from pytexera import *
import base64, zlib
import hashlib
SHARE, SIDE, INPUT, RATE, COMPRESS = __SHARE__, "__SIDE__", __INPUT__, __RATE__, __COMPRESS__
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.i = 0
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        site = int((self.i + 1) * SHARE) > int(self.i * SHARE)
        if SIDE == "check":
            # the check's sample, drawn by the engine (a salted hash of the position), from the whole edge
            keep = int(hashlib.sha1(f"__SALT__:{self.i}".encode()).hexdigest(), 16) % RATE == 0
        else:
            keep = site == (SIDE == "site")
        self.i += 1
        if not keep:
            return
        if COMPRESS and SIDE != "cu" and isinstance(tuple_[INPUT], str):
            row = tuple_.as_dict()
            row[INPUT] = "Z:" + base64.b64encode(zlib.compress(row[INPUT].encode(), 1)).decode()
            yield row
        else:
            yield tuple_
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        import os, time
        with open("/tmp/split-marks.log", "a") as f:
            f.write(f"{time.time():.1f} {os.getpid()} route {SIDE} done, {self.i} batches seen\\n")
        if False:
            yield
`;

// The form's test, in-stream: a random sample of the batches on the edge goes through the region twice, once with
// the operator as written run whole on the sample (the reference), once under the form split 8 ways; a correct form
// gives the same region output. Comparing with the operator itself, not only with another split, also catches a
// wrong merge whose error does not depend on how many ways the data is split.
const CHECK = `${PRELUDE}
_ro = {}
exec(compile(__REGION_OUTPUT__, "<region-output>", "exec"), _ro)
FORM = "__FORM__"
def run(items, k):
    n = len(items); b = [round(i * n / k) for i in range(k + 1)]
    parts = [items[b[i]:b[i + 1]] for i in range(k) if b[i + 1] > b[i]]
    if FORM == "prepass":
        state = _op["merge"]([_op["pass1"](p, _threads()) for p in parts])
        # the engine re-deals pass 2's shares (one file per pass-2 worker), so pass 2 here sees a different
        # partition than pass 1 did, as in the compiled plan
        parts2 = [items[i::k] for i in range(k) if items[i::k]]
        return [r for p in parts2 for r in _op["pass2"](p, state, _threads())]
    return [r for p in parts for r in _op["align"](p, _threads())]
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.sample, self.seen = [], 0
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        h = int(hashlib.sha1(f"__SALT__:{self.seen}".encode()).hexdigest(), 16)
        self.seen += 1
        if h % __RATE__ == 0:
            self.sample.append(_item(tuple_[_op["INPUT"]]))
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        t0 = time.time()
        a = _ro["region_output"](_as_written(self.sample))
        b = _ro["region_output"](run(self.sample, 8))
        keys = sorted(x for x in set(a) | set(b) if a.get(x, 0) != b.get(x, 0))
        total = sum(abs(v) for v in a.values()) or 1
        moved = sum(abs(a.get(x, 0) - b.get(x, 0)) for x in keys)
        # rule of three: no change among total counted units -> at most 3/total of them change, at 95%
        eps = 3.0 / total if not keys else moved / total
        yield {"form": FORM, "sampled_batches": len(self.sample), "of_batches": self.seen,
               "outputs_compared": len(set(a) | set(b)), "outputs_changed": len(keys),
               "changed_fraction": moved / total, "units": int(total), "certified_eps": eps,
               "examples": "; ".join(f"{x}: {a.get(x, 0)} vs {b.get(x, 0)}" for x in keys[:5]),
               "seconds": round(time.time() - t0, 1), "verdict": "pass" if not keys else "fail"}
`;

// Times the operator on the computing unit on two small samples of its real input (a fixed cost such as loading
// an index, plus a cost per batch) and measures the whole input's size; the decision to offload uses these.
const PROBE = `${PRELUDE}
K1, K2 = __KSMALL__, __KLARGE__
def _zr(items):
    import base64, zlib
    raw = sum(len(x) for x in items[:8]) or 1
    return sum(len(base64.b64encode(zlib.compress(x.encode(), 1))) for x in items[:8]) / raw
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.items, self.n, self.bytes = [], 0, 0
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        x = tuple_[_op["INPUT"]]
        self.n += 1; self.bytes += len(x)
        if len(self.items) < K2:
            self.items.append(x)
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        import resource
        def _cpu():
            a, b = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
            return a.ru_utime + a.ru_stime + b.ru_utime + b.ru_stime
        t = []
        for k in (K1, K2):
            c0, t0 = _cpu(), time.time(); _as_written(self.items[:k]); t.append(time.time() - t0)
        # CPU seconds per wall second of the larger call: ~1 single-threaded, >1 multicore, ~0 when the work runs
        # outside this process tree (e.g. in a container), where the engine cannot tell
        cpu_ratio = (_cpu() - c0) / max(t[1], 1e-6)
        tp1 = -1.0
        if "pass1" in _op:
            t0 = time.time(); _op["pass1"](self.items[:K2], _threads()); tp1 = time.time() - t0
        mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
        yield {"batches": self.n, "bytes": self.bytes, "k1": K1, "k2": min(K2, len(self.items)),
               "t1": t[0], "t2": t[1], "tp1": tp1, "cpus": _cpus(), "mem_gib": mem, "zratio": _zr(self.items),
               "cpu_ratio": cpu_ratio}
`;
const PROBE_COLUMNS: [string, string][] = [
  ["batches", "integer"],
  ["bytes", "long"],
  ["k1", "integer"],
  ["k2", "integer"],
  ["t1", "double"],
  ["t2", "double"],
  ["tp1", "double"],
  ["cpus", "integer"],
  ["mem_gib", "double"],
  ["zratio", "double"],
  ["cpu_ratio", "double"],
];
// Measured on this deployment: computing unit -> us-west-1 uplink (2026-12-03) and a cold execution-site boot.
const UPLINK_MB_S = Number(process.env.SPLIT_UPLINK_MB_S ?? 9.5);
const SITE_BOOT_S = Number(process.env.SPLIT_SITE_BOOT_S ?? 150);
// The machine the engine rents for a site share: the cheapest x86 one with this many vCPUs.
const SITE_VCPUS = Number(process.env.SPLIT_SITE_VCPUS ?? 8);
// Measured here: a vCPU of the rented x86 machines does ~1/4 of a computing-unit CPU's STAR work, and the operator on
// the whole input costs ~1.4x what the probe's small samples predict (large temp files).
const SITE_VCPU_SPEED = Number(process.env.SPLIT_SITE_VCPU_SPEED ?? 4);
const CU_SCALE = Number(process.env.SPLIT_CU_SCALE ?? 1.4);
// How many regions the engine runs at once (schedule-generator.max-concurrent-regions; Texera's default is 1). With
// one, the computing unit's share of a split runs after the machine's instead of beside it, so a split never pays.
const CONCURRENT_REGIONS = Number(process.env.SCHEDULE_GENERATOR_MAX_CONCURRENT_REGIONS ?? 1);
// Measured here: each extra region a site plan adds (receive, pass 1, merge, pass 2, ...) costs ~10 s to schedule.
const SITE_PLAN_OVERHEAD_S = Number(process.env.SPLIT_SITE_PLAN_OVERHEAD_S ?? 60);
// A single-threaded operator (one core per call): a rented x86 vCPU runs it ~1/SPEED_1T as fast as a computing-unit core.
const SITE_VCPU_SPEED_1T = Number(process.env.SPLIT_SITE_VCPU_SPEED_1T ?? 2.4);
// Machines the engine considers for a single-threaded operator (one worker per vCPU), as name:vCPUs:speed:$/h, where
// speed is how many times slower one of its vCPUs runs single-threaded Python than a computing-unit core with every
// vCPU busy (measured here; c5a's vCPUs are SMT threads, c7a's are whole cores). The cheapest plan within 10% of the
// fastest wins.
const SITE_CANDIDATES_1T = String(
  process.env.SPLIT_SITE_CANDIDATES_1T ??
    "c5a.2xlarge:8:3.2:0.38,c5a.4xlarge:16:3.2:0.76,c7a.2xlarge:8:1.6:0.51,c7a.4xlarge:16:1.6:1.02"
)
  .split(",")
  .map(c => c.split(":"))
  .map(([name, v, speed, price]) => ({ name, v: Number(v), speed: Number(speed), price: Number(price) }));

// long: a sum of an operator's values passes 2^31 easily (t5 benchmark: 9.2e9 crashed an integer column)
const CHECK_COLUMNS: [string, string][] = [
  ["form", "string"],
  ["sampled_batches", "long"],
  ["of_batches", "long"],
  ["outputs_compared", "long"],
  ["outputs_changed", "long"],
  ["changed_fraction", "double"],
  ["units", "long"],
  ["certified_eps", "double"],
  ["examples", "string"],
  ["seconds", "double"],
  ["verdict", "string"],
];

function fill(template: string, values: Record<string, string>): string {
  return template.replace(/__([A-Z_]+?)__/g, (whole, name: string) => values[name] ?? whole);
}

const columns = (cols: [string, string][]) =>
  cols.map(([attributeName, attributeType]) => ({ attributeName, attributeType }));

function inPort(i: number, name: string, partition: "none" | "broadcast", deps: number[] = []): PortDescription {
  // The engine reads dependencies as input-port ordinals.
  return {
    portID: `input-${i}`,
    displayName: name,
    disallowMultiInputs: false,
    isDynamicPort: true,
    partitionRequirement: { type: partition },
    dependencies: deps as any,
  };
}

/** What the tool changed on the canvas for one operator, so a later call (a repair) can put the operator back first. */
interface SplitRecord {
  original: OperatorPredicate;
  links: OperatorLink[];
  site?: string;
  pos?: { x: number; y: number };
  added: string[];
}

function hasHooks(code: string, names: string[]): string[] {
  return names.filter(n => !new RegExp(`^(def ${n}\\(|${n}\\s*=)`, "m").test(code));
}

/** The nearest operator downstream of `operatorId` whose code defines region_output(rows). */
function regionOutputOf(ws: WorkflowState, operatorId: string): string | undefined {
  const seen = new Set<string>();
  let frontier = [operatorId];
  while (frontier.length) {
    const next: string[] = [];
    for (const id of frontier)
      for (const l of ws.getLinksConnectedToOperator(id))
        if (l.source.operatorID === id && !seen.has(l.target.operatorID)) {
          seen.add(l.target.operatorID);
          const code = String(ws.getOperator(l.target.operatorID)?.operatorProperties.code ?? "");
          if (/^def region_output\(/m.test(code)) return l.target.operatorID;
          next.push(l.target.operatorID);
        }
    frontier = next;
  }
  return undefined;
}

/** The engine's cheapest x86 machine with this much memory and a vCPU per worker. */
async function pickSite(config: ExecutionConfig, memoryGib: number, workers: number) {
  // The engine reads these as doubles and rejects a JSON integer (a known engine bug), so never send one.
  const asDouble = (x: number) => (Number.isInteger(x) ? x - 0.001 : x);
  return resolveExecutionSite(executionEndpointFor(config), config.userToken, {
    memoryGib: asDouble(memoryGib),
    vcpus: workers,
    architecture: "x86_64",
  });
}

interface Probe {
  batches: number;
  bytes: number;
  k1: number;
  k2: number;
  t1: number;
  t2: number;
  /** pass 1 alone on the K2 batches (-1 if the operator has no pass1): the prepass form's first-pass share */
  tp1: number;
  cpus: number;
  mem_gib: number;
  zratio: number;
  /** CPU seconds per wall second of one call (the engine's own measure of whether the operator is multicore) */
  cpu_ratio: number;
  /** wall time of the probe run, which streams the whole input once: what every plan pays to read the edge */
  stream: number;
}

/**
 * Plans from the probe. Every plan streams the input once (`stream`, the probe's own wall time).
 *   stay      the operator as written, one worker on the computing unit;
 *   cu        the form on the computing unit's cores (a single-threaded operator only, with more than one CPU);
 *   whole     the form on a rented machine, its input crossing the uplink compressed after the machine boots;
 *   split     a share s of the edge to the machine, the rest on the computing unit. With the prepass form, pass 2 on
 *             either side waits for both sides' pass 1 (the merged state), so the machine's boot delays both.
 * A multicore operator uses every CPU of its machine in one call; a single-threaded one uses one core per worker,
 * so it runs with one worker per core (vCPU).
 */
export function placementEstimate(
  p: Probe,
  siteVcpus: number,
  memoryGib: number,
  wait: number,
  multicore = true,
  form: "independent" | "prepass" | "whole" = "prepass",
  speed1T = SITE_VCPU_SPEED_1T
) {
  const perBatch = Math.max(0, (p.t2 - p.t1) / Math.max(1, p.k2 - p.k1));
  const fixed = Math.max(0, p.t1 - perBatch * p.k1);
  const scale = multicore ? CU_SCALE : 1;
  const work = perBatch * p.batches * scale; // the whole input on one computing-unit worker
  const cuPar = multicore ? 1 : p.cpus; // a multicore call already used every CPU in the probe
  // seconds on the machine per second of computing-unit work, with all of the machine's vCPUs busy
  const siteK = multicore ? (p.cpus * SITE_VCPU_SPEED) / Math.max(1, siteVcpus) : speed1T / Math.max(1, siteVcpus);
  const f1 = form === "prepass" && p.tp1 > 0 && p.t2 > 0 ? Math.min(1, p.tp1 / p.t2) : 0;
  const upload = (p.bytes * Math.min(1, p.zratio || 1)) / (UPLINK_MB_S * 1e6); // already-compressed input is sent as is
  const up = Math.max(p.stream, wait); // the machine is ready and the edge has been read
  // the check: a sample of batches, run whole and split, on one worker of the machine
  const checkPerBatch = 2 * perBatch * scale * (multicore ? siteK : speed1T);
  const at = (s: number) => {
    const cu1 = p.stream + fixed + (1 - s) * (p.stream + (f1 * work) / cuPar);
    const site1 = up + fixed + s * (upload + f1 * work * siteK);
    if (f1 === 0)
      return Math.max(p.stream + fixed + (1 - s) * (p.stream + work / cuPar), up + fixed + s * (upload + work * siteK));
    return Math.max(cu1, site1) + Math.max(((1 - s) * (1 - f1) * work) / cuPar, s * (1 - f1) * work * siteK);
  };
  let share = 0,
    split = Infinity;
  for (let i = 1; i < 100; i++) {
    const t = at(i / 100);
    if (t < split) [share, split] = [i / 100, t];
  }
  const stay = p.stream + fixed + work;
  const cu = !multicore && p.cpus > 1 && form !== "whole" ? p.stream + fixed + work / p.cpus : Infinity;
  const site = at(1) + SITE_PLAN_OVERHEAD_S;
  split = CONCURRENT_REGIONS > 1 ? split + SITE_PLAN_OVERHEAD_S : Infinity;
  // a check sample worth at most a quarter of the split's time, between 8 and 100 batches
  const checkBatches = Math.max(
    8,
    Math.min(100, Math.floor((0.25 * Math.min(split, site)) / Math.max(1e-6, checkPerBatch)))
  );
  const check = checkBatches * checkPerBatch;
  const withCheck = (t: number) => Math.max(t + check / Math.max(1, siteVcpus), up + check);
  split = withCheck(split);
  const whole = withCheck(site);
  const fitsCu = !(memoryGib > 0.8 * p.mem_gib);
  const options: [plan: "stay" | "cu" | "whole" | "split", t: number][] = fitsCu
    ? [
        ["stay", stay],
        ["cu", cu],
        ["whole", whole],
        ["split", share > 0.02 ? split : Infinity],
      ]
    : [["whole", whole]];
  const [plan, best] = options.reduce((x, y) => (y[1] < x[1] ? y : x));
  return {
    stay,
    cu,
    site: whole,
    split,
    share,
    upload,
    fitsCu,
    plan,
    best,
    checkBatches,
    offload: plan === "whole" || plan === "split",
  };
}

async function runProbe(
  ws: WorkflowState,
  config: ExecutionConfig,
  sourceId: string,
  sourcePort: string,
  code: string,
  userCode: string,
  abortSignal?: AbortSignal
): Promise<Probe | string> {
  const base = buildLogicalPlan(ws, [sourceId]);
  const probeId = `${sourceId}-placement-probe`;
  const fromPort = Math.max(0, ws.getOperator(sourceId)?.outputPorts.findIndex(p => p.portID === sourcePort) ?? 0);
  const plan = {
    ...base,
    operators: [
      ...base.operators,
      {
        operatorID: probeId,
        operatorType: "PythonUDFV2",
        code: fill(PROBE, { ORIGINAL: py(code), USER: py(userCode), WORKERS: "1", KSMALL: "4", KLARGE: "24" }),
        workers: 1,
        defaultEnv: true,
        retainInputColumns: false,
        outputColumns: columns(PROBE_COLUMNS),
        inputPorts: [inPort(0, "", "none")],
      },
    ],
    links: [
      ...base.links,
      {
        fromOpId: sourceId,
        fromPortId: { id: fromPort, internal: false },
        toOpId: probeId,
        toPortId: { id: 0, internal: false },
      },
    ],
    opsToViewResult: [probeId],
  };
  const release = await getWorkflowMutex(config.workflowId).acquire();
  const t0 = Date.now();
  try {
    const result = await executeWorkflowHttp(
      { ...config, executionTimeoutMs: RUN_TIMEOUT_MS },
      plan,
      { ...ws.getSettings(), operatorSites: {}, operatorRequirements: {} },
      { abortSignal, executionName: "agent-split-probe" }
    );
    const r = resultRecords(result, probeId)[0];
    if (!r) return `the probe failed: ${failureText(result, 800)}`;
    const p = Object.fromEntries(Object.entries(r).map(([k, v]) => [k, Number(v)])) as unknown as Probe;
    p.stream = Math.max(0, (Date.now() - t0) / 1000 - p.t1 - p.t2);
    return p;
  } finally {
    release();
  }
}

export function createSplitOperatorTool(ctx: {
  workflowState: WorkflowState;
  getConfig: () => ExecutionConfig;
  /** whether the agent may call this tool; the edit guard binds only an agent that has it */
  isEnabled?: () => boolean;
}) {
  const splits = new Map<string, SplitRecord>();
  const ws = ctx.workflowState;
  // The user's constraint is declared by the operator that defines region_output: its result must not change. Any
  // agent edit that can change it (an upstream operator's code or worker count) goes through this tool's check.
  ws.editGuard = (operatorId, properties, change = "modify") => {
    if (ctx.isEnabled && !ctx.isEnabled()) return undefined;
    const op = ws.getOperator(operatorId);
    if (!op) return undefined;
    const isConsumer = /^def region_output\(/m.test(String(op.operatorProperties.code ?? ""));
    if (isConsumer && (change !== "modify" || "code" in properties))
      return (
        `${operatorId} defines region_output: it is the result the user consumes, so the engine does not let an agent ` +
        `delete it, change its code or change its inputs. To make the workflow faster, call ${TOOL_NAME_SPLIT_OPERATOR} ` +
        `on the slow operator upstream of it.`
      );
    if (change === "delete" && regionOutputOf(ws, operatorId))
      return (
        `${operatorId} feeds the result the user consumes; deleting or replacing it could change that result. Use ` +
        `${TOOL_NAME_SPLIT_OPERATOR} on it instead (pass a faster version as align in hookCode with form 'independent').`
      );
    if (!("code" in properties || "workers" in properties)) return undefined;
    if (!String(op.operatorType).startsWith("PythonUDF")) return undefined;
    const sameCode = !("code" in properties) || properties.code === op.operatorProperties.code;
    const sameWorkers =
      !("workers" in properties) || Number(properties.workers) === Number(op.operatorProperties.workers ?? 1);
    if (sameCode && sameWorkers) return undefined;
    const ro = regionOutputOf(ws, operatorId);
    if (!ro) return undefined;
    return (
      `${operatorId} feeds ${ws.getOperator(ro)?.customDisplayName ?? ro}, whose result the user consumes (it defines ` +
      `region_output), so changing this operator's code or workers could change that result. The engine allows such ` +
      `a change only through ${TOOL_NAME_SPLIT_OPERATOR}, which checks it against the operator as written before ` +
      `anything runs: to run it on more workers, call ${TOOL_NAME_SPLIT_OPERATOR} with a form; to replace its logic with ` +
      `a faster version, pass that version as align (and INPUT) in hookCode with form 'independent'.`
    );
  };

  const restore = (operatorId: string) => {
    const rec = splits.get(operatorId);
    if (!rec) return;
    for (const id of rec.added) {
      ws.engineOwned.delete(id);
      ws.deleteOperator(id);
      ws.setOperatorSite(id, null);
    }
    if (!ws.getOperator(operatorId)) ws.addOperator(rec.original, rec.pos);
    else ws.updateOperatorProperties(operatorId, rec.original.operatorProperties);
    const have = new Set(ws.getAllLinks().map(l => l.linkID));
    for (const l of rec.links) if (!have.has(l.linkID)) ws.addLink(l);
    ws.setOperatorSite(operatorId, rec.site ?? null);
    splits.delete(operatorId);
  };

  return tool({
    description:
      "Make a slow Python operator faster without changing the result the user consumes. The engine first times " +
      "the operator on a sample of its input edge on the computing unit and picks the fastest of three plans: stay " +
      "(change nothing), run it on a rented machine, or split it across the computing unit and a rented machine with " +
      "only the machine's share of the edge crossing the uplink (boot, uplink and cores are all counted; memory can force " +
      "renting). It compiles the FORM you choose for that plan, adds a check on the operator's input edge, runs the " +
      "workflow and returns the verdict. Forms: 'independent' (each worker runs the operator on its share " +
      "of the data), 'prepass' (the operator builds state from ALL of its input: pass 1 on each share, one merge, " +
      "the merged state broadcast to pass 2 on each share), 'whole' (undo: one worker, on the computing unit). " +
      "The operator's code must define INPUT (the input column the operator reads) and align(items, threads) -> rows, " +
      "where items are that column's values of one share and rows are output dicts. 'prepass' also needs, exactly " +
      "with these signatures: pass1(items, threads) -> str (the state of one share, a string), merge(states) -> str " +
      "(one argument: the list of pass-1 strings), pass2(items, state, threads) -> rows (state is merge's string; " +
      "pass 2's shares are NOT pass 1's shares: the engine deals the input again, so pass2 must not assume which " +
      "batches pass 1 saw together). " +
      "Pass hookCode to add them. The check runs the region on a random sample, under the form split 8 ways and with the " +
      "operator as written run whole, and compares the output of the downstream operator whose code defines region_output(rows). 'pass': the form held; " +
      "'fail': the form is wrong for this operator — read the changed outputs and call again with a corrected form.",
    inputSchema: z.object({
      operatorId: z.string().describe("the slow operator, as it is on the canvas (or as it was before a split)"),
      form: z.enum(["whole", "independent", "prepass"]),
      memoryGib: z
        .number()
        .positive()
        .default(8)
        .describe("memory the operator and its runtime need on one machine; the engine rents the cheapest that fits"),
      where: z
        .enum(["auto", "cloud", "computing-unit"])
        .default("auto")
        .describe(
          "auto: the engine decides from a timed sample; cloud: the user wants it off their computing unit; " +
            "computing-unit: the user wants it kept there"
        ),
      workers: z
        .number()
        .int()
        .min(1)
        .max(8)
        .default(2)
        .describe("workers for a multicore operator; a single-threaded one gets one worker per core on each machine"),
      multicore: z
        .boolean()
        .default(false)
        .describe(
          "true if one call of the operator uses several cores (it passes `threads` to a multithreaded tool); false if " +
            "it runs on one core (plain Python, or a single-threaded tool), so the engine runs one worker per core"
        ),
      regionOutputOperatorId: z
        .string()
        .optional()
        .describe("defaults to the nearest downstream operator whose code defines region_output(rows)"),
      site: z
        .string()
        .optional()
        .describe("only if the user named a machine; otherwise omit so the engine decides whether and where to rent"),
      hookCode: z.string().optional().describe("Python appended to the operator's code, e.g. pass1/merge/pass2"),
      run: z.boolean().default(true).describe("run the workflow and return the check verdict"),
    }),
    execute: async (input, { abortSignal }) => {
      // Defaults again here: the schema applies them only when the model's call is parsed.
      const args = {
        ...input,
        memoryGib: input.memoryGib ?? 8,
        where: input.where ?? "auto",
        workers: input.workers ?? 2,
        multicore: input.multicore ?? false,
        run: input.run ?? true,
      };
      // An operator a split generated (pass 1, the check, ...) stands for the operator it came from.
      for (const k of splits.keys())
        if (args.operatorId !== k && args.operatorId.startsWith(`${k}-`)) args.operatorId = k;
      restore(args.operatorId);
      const op = ws.getOperator(args.operatorId);
      if (!op || op.operatorType !== "PythonUDFV2")
        return createErrorResult(`${args.operatorId} is not a Python operator on the canvas`);
      const roId = args.regionOutputOperatorId ?? regionOutputOf(ws, args.operatorId);
      const ro = roId ? ws.getOperator(roId) : undefined;
      if (!ro)
        return createErrorResult(
          `No operator downstream of ${args.operatorId} defines region_output(rows), the result the check compares`
        );
      args.regionOutputOperatorId = roId;
      const code = String(op.operatorProperties.code ?? "") + (args.hookCode ? `\n${args.hookCode}\n` : "");
      const missing = hasHooks(
        code,
        args.form === "prepass" ? ["INPUT", "align", "pass1", "merge", "pass2"] : ["INPUT", "align"]
      );
      if (missing.length)
        return createErrorResult(
          `${args.operatorId}'s code does not define ${missing.join(", ")}. Do not edit the operator: pass them in ` +
            `hookCode (INPUT = the input column name; align(items, threads) = what the operator does to a list of ` +
            `that column's values, returning output rows as dicts).`
        );
      const roCode = String(ro.operatorProperties.code ?? "");
      if (!/^def region_output\(/m.test(roCode))
        return createErrorResult(`${args.regionOutputOperatorId}'s code does not define region_output(rows)`);
      const links = ws.getLinksConnectedToOperator(args.operatorId);
      const inLinks = links.filter(l => l.target.operatorID === args.operatorId);
      const outLinks = links.filter(l => l.source.operatorID === args.operatorId);
      if (inLinks.length !== 1) return createErrorResult(`${args.operatorId} must have exactly one input link`);
      // workers per place: a multicore operator gets the agent's count on each side; a single-threaded one, a worker
      // per core of the machine it runs on
      let W = args.form === "whole" ? 1 : args.workers;
      let siteW = W;
      if (args.form === "whole") args.site = undefined;
      let placement = "";
      let share: number | undefined; // the site's share of the edge when the operator is split across both
      let rate = 32; // the check samples one batch in `rate`
      let compress = true;
      if (args.form !== "whole" && !args.site && args.where !== "computing-unit") {
        const probe = await runProbe(
          ws,
          ctx.getConfig(),
          inLinks[0].source.operatorID,
          inLinks[0].source.portID,
          code,
          String(op.operatorProperties.code ?? ""),
          abortSignal
        );
        if (typeof probe === "string") return createErrorResult(`Could not time ${args.operatorId}: ${probe}`);
        // Whether one call uses several cores is measured, not taken from the agent, whenever the probe can see it.
        if (probe.cpu_ratio >= 0.5) args.multicore = probe.cpu_ratio > 1.5;
        // input that zlib does not shrink (already compressed: gzip, images) crosses the uplink as it is
        compress = probe.zratio < 0.9;
        // The engine rents a later level's machines while earlier levels run, so the site boots while the routers read
        // the input on the computing unit.
        const left = SITE_BOOT_S;
        const options: { v: number; site: string; price: number; e: ReturnType<typeof placementEstimate> }[] = [];
        if (args.multicore) {
          const v = Math.max(W, SITE_VCPUS);
          const picked = await pickSite(ctx.getConfig(), args.memoryGib, v);
          if (picked.site)
            options.push({
              v,
              site: picked.site,
              price: 0,
              e: placementEstimate(probe, v, args.memoryGib, left, true, args.form),
            });
        } else
          for (const c of SITE_CANDIDATES_1T)
            if (c.v * 2 >= args.memoryGib)
              // these machines have 2 GiB per vCPU
              options.push({
                v: c.v,
                site: c.name,
                price: c.price,
                e: placementEstimate(probe, c.v, args.memoryGib, left, false, args.form, c.speed),
              });
        if (!options.length) return createErrorResult(`No machine fits ${args.memoryGib} GiB`);
        const fastest = Math.min(...options.map(o => o.e.best));
        const {
          v,
          site: picked,
          e,
        } = options
          .filter(o => o.e.best <= 1.1 * fastest)
          .reduce((a, b) => (b.price * b.e.best < a.price * a.e.best ? b : a));
        const s1 = (x: number) => (Number.isFinite(x) ? `${Math.round(x)} s` : "n/a");
        const numbers =
          `as written, one worker on the computing unit ≈ ${s1(e.stay)} (timed on ${probe.k1} and ${probe.k2} of ` +
          `${probe.batches} batches, ${probe.cpus} CPU${probe.cpus > 1 ? "s" : ""}, ` +
          `${args.multicore ? "multicore" : "single-threaded"})` +
          (Number.isFinite(e.cu) ? `; split over the computing unit's ${probe.cpus} cores ≈ ${s1(e.cu)}` : "") +
          `; all on ${picked} (${v} vCPUs) ≈ ${s1(e.site)} (boot ${s1(left)}; ` +
          `${(probe.bytes / 1e6).toFixed(0)} MB ${compress ? `compressed to ${((probe.bytes * probe.zratio) / 1e6).toFixed(0)} MB` : "(does not compress)"} over the ` +
          `${UPLINK_MB_S} MB/s uplink = ${s1(e.upload)}); ` +
          `split, ${Math.round(e.share * 100)}% of the input to ${picked} and the rest on the computing unit ≈ ${s1(e.split)}` +
          (options.length > 1
            ? ` (machines tried: ${options.map(o => `${o.site} ≈ ${s1(o.e.best)}`).join(", ")}; the cheapest within 10% of the fastest wins)`
            : "");
        if (args.where === "auto" && e.plan === "stay")
          return (
            `STAYS ON THE COMPUTING UNIT, nothing changed: every other plan is slower: ${numbers}. ` +
            `Tell the user, in one or two sentences, why it stays and what would make offloading pay ` +
            `(an input or index too large for this machine, or much more compute per byte).`
          );
        if (!args.multicore) {
          W = probe.cpus;
          siteW = v;
        }
        if (args.where === "auto" && e.plan === "cu") {
          placement = `PARALLEL ON THE COMPUTING UNIT, no machine rented, because that is fastest: ${numbers}.`;
          rate = Math.max(2, Math.round(probe.batches / e.checkBatches));
        } else {
          args.site = picked;
          if (e.plan === "split" && args.where === "auto") share = e.share;
          if (process.env.SPLIT_FORCE_SHARE) share = Number(process.env.SPLIT_FORCE_SHARE); // diagnostics only
          rate = Math.max(2, Math.round(probe.batches / e.checkBatches));
          placement =
            share !== undefined
              ? `SPLIT ACROSS THE COMPUTING UNIT AND ${picked}: ${Math.round(share * 100)}% of the input goes over the uplink, the rest stays, because that is fastest: ${numbers}.`
              : !e.fitsCu
                ? `Offloaded because ${args.memoryGib} GiB does not fit the computing unit's ${probe.mem_gib.toFixed(0)} GiB: ${numbers}.`
                : e.offload
                  ? `Offloaded because it is faster: ${numbers}.`
                  : `Offloaded because the user asked to free the computing unit (it would be faster at home: ${numbers}).`;
        }
      }
      const rec: SplitRecord = {
        original: op,
        links,
        site: ws.getOperatorSite(args.operatorId),
        pos: ws.getOperatorPosition(args.operatorId),
        added: [],
      };
      splits.set(args.operatorId, rec);

      const pos = ws.getOperatorPosition(args.operatorId) ?? { x: 400, y: 200 };
      const vals = {
        ORIGINAL: py(code),
        USER: py(String(op.operatorProperties.code ?? "")),
        WORKERS: String(W),
        REGION_OUTPUT: py(roCode),
        FORM: args.form,
        STATEFILE: "0",
      };
      const add = (
        suffix: string,
        name: string,
        src: string,
        cols: [string, string][] | any[],
        workers: number,
        at: { x: number; y: number },
        inputPorts?: PortDescription[],
        site?: string,
        retain = false
      ) => {
        const id = `${args.operatorId}-${suffix}`;
        ws.addOperator(
          {
            ...op,
            operatorID: id,
            customDisplayName: name,
            operatorProperties: {
              ...op.operatorProperties,
              defaultEnv: op.operatorProperties.defaultEnv ?? true,
              code: src,
              workers,
              retainInputColumns: retain,
              outputColumns: retain
                ? []
                : typeof cols[0]?.[0] === "string"
                  ? columns(cols as [string, string][])
                  : cols,
            },
            inputPorts: inputPorts ?? [inPort(0, "", "none")],
            viewResult: false,
          },
          at
        );
        rec.added.push(id);
        ws.engineOwned.add(id);
        if (site) ws.setOperatorSite(id, site);
        return id;
      };
      const link = (from: string, fromPort: string, to: string, toPort: string) =>
        ws.addLink({
          linkID: ws.generateLinkId(),
          source: { operatorID: from, portID: fromPort },
          target: { operatorID: to, portID: toPort },
        });
      const source = inLinks[0].source;
      const name = op.customDisplayName ?? args.operatorId;
      // One branch per place the operator runs: the computing unit and the site when split, else one place.
      const branches: { sfx: string; label: string; site?: string; dy: number; w: number }[] =
        share !== undefined
          ? [
              { sfx: "-cu", label: " (computing unit)", dy: -60, w: W },
              { sfx: "-site", label: ` (${args.site})`, site: args.site, dy: 60, w: siteW },
            ]
          : [{ sfx: "", label: "", site: args.site, dy: 0, w: args.site ? siteW : W }];
      const at = (b: (typeof branches)[number]) => ({ ...vals, WORKERS: String(b.w), STATEFILE: b.site ? "1" : "0" });
      const INPUT = py(String(/^INPUT\s*=\s*["']([^"']+)["']/m.exec(code)?.[1] ?? ""));
      const salt = String(Math.floor(Math.random() * 1e6));
      const route = (side: string, label: string, dy: number, r: number) => {
        const id = add(
          `route-${side}`,
          label,
          fill(ROUTE, {
            SHARE: String(share ?? 0),
            SIDE: side,
            INPUT,
            RATE: String(r),
            SALT: salt,
            COMPRESS: compress ? "True" : "False",
          }),
          [],
          1,
          { x: pos.x - 200, y: pos.y + dy },
          undefined,
          undefined,
          true
        );
        link(source.operatorID, source.portID, id, "input-0");
        return id;
      };
      // Where a branch's input comes from. On a rented machine, one receiver (the spool) reads what crossed the
      // uplink and hands the operator's workers local files: an edge that crosses is read once per worker that
      // consumes it, so only single-worker operators sit at either end of the uplink.
      const entry = (b: (typeof branches)[number]) => {
        let from = { id: source.operatorID, port: source.portID };
        if (share !== undefined) {
          const pct = Math.round((b.site ? share : 1 - share) * 100);
          from = { id: route(b.site ? "site" : "cu", `route ${pct}% to${b.label}`, b.dy, 1), port: "output-0" };
        }
        if (b.site) {
          const sp = add(
            `spool${b.sfx}`,
            `${name} · receive${b.label || ` (${b.site})`}`,
            fill(SPOOL, at(b)),
            [[JSON.parse(INPUT), "string"]],
            1,
            { x: pos.x - 110, y: pos.y + b.dy + 40 },
            undefined,
            b.site
          );
          link(from.id, from.port, sp, "input-0");
          from = { id: sp, port: "output-0" };
        }
        return from;
      };

      for (const l of links) ws.deleteLink(l.linkID);
      if (args.form === "prepass") {
        ws.deleteOperator(args.operatorId);
        const kind: [string, string][] = [
          ["kind", "string"],
          ["payload", "string"],
        ];
        // the merge runs where most of the data is: on the rented machine when there is one
        const mg = add(
          "merge",
          `${name} · merge`,
          fill(MERGE, { ...vals, WORKERS: "1", STATEFILE: args.site ? "1" : "0" }),
          [["state", "string"]],
          1,
          { x: pos.x + 80, y: pos.y - 200 },
          undefined,
          args.site
        );
        const fwd =
          args.site && share !== undefined
            ? add(
                "forward",
                `${name} · merged state to the computing unit`,
                fill(FORWARD, { ...vals, WORKERS: "1" }),
                [["state", "string"]],
                1,
                { x: pos.x + 160, y: pos.y - 260 },
                undefined,
                args.site
              )
            : undefined;
        if (fwd) link(mg, "output-0", fwd, "input-0");
        // the engine runs a region only after every region one level up has finished; a relay as deep as the forward
        // puts both sides' pass 2 in the same level, so they run at the same time
        const relay = fwd
          ? add(
              "relay",
              `${name} · merged state`,
              RELAY,
              [["state", "string"]],
              1,
              { x: pos.x + 160, y: pos.y - 140 },
              undefined,
              args.site
            )
          : undefined;
        if (relay) link(mg, "output-0", relay, "input-0");
        for (const b of branches) {
          const e = entry(b);
          const p1 = add(
            `p1${b.sfx}`,
            `${name} · pass 1${b.label}`,
            fill(P1, at(b)),
            kind,
            b.w,
            { x: pos.x - 60 + (b.site ? 60 : 0), y: pos.y - 90 + b.dy },
            undefined,
            b.site
          );
          const p2 = add(
            `p2${b.sfx}`,
            `${name} · pass 2${b.label}`,
            fill(P2, at(b)),
            op.operatorProperties.outputColumns ?? [],
            b.w,
            { x: pos.x + 220, y: pos.y - 90 + b.dy },
            [inPort(0, "merged state", "broadcast"), inPort(1, "data", "none", [0])],
            b.site
          );
          link(e.id, e.port, p1, "input-0");
          link(p1, "output-0", mg, "input-0");
          link(fwd ? (b.site ? relay! : fwd) : mg, "output-0", p2, "input-0");
          link(p1, "output-0", p2, "input-1");
          for (const l of outLinks) link(p2, "output-0", l.target.operatorID, l.target.portID);
        }
      } else if (share !== undefined || args.site) {
        ws.deleteOperator(args.operatorId);
        for (const b of branches) {
          const e = entry(b);
          const c = b.site
            ? add(
                `run${b.sfx}`,
                `${name}${b.label}`,
                fill(INDEPENDENT, at(b)),
                op.operatorProperties.outputColumns ?? [],
                b.w,
                { x: pos.x, y: pos.y + b.dy },
                undefined,
                b.site
              )
            : add(
                b.sfx.slice(1) || "run",
                `${name}${b.label}`,
                code,
                op.operatorProperties.outputColumns ?? [],
                b.w,
                { x: pos.x, y: pos.y + b.dy },
                op.inputPorts,
                b.site
              );
          link(e.id, e.port, c, b.site ? "input-0" : (op.inputPorts[0]?.portID ?? "input-0"));
          for (const l of outLinks) link(c, "output-0", l.target.operatorID, l.target.portID);
        }
      } else {
        for (const l of links) ws.addLink(l);
        ws.updateOperatorProperties(args.operatorId, {
          ...op.operatorProperties,
          defaultEnv: op.operatorProperties.defaultEnv ?? true,
          code,
          workers: branches[0].w,
        });
      }
      let checkId: string | undefined;
      if (args.form !== "whole") {
        // With a rented machine, the computing unit draws the sample and sends only it, and the check runs there.
        const remote = !!args.site;
        checkId = add(
          "check",
          `check: ${args.form} form`,
          fill(CHECK, { ...vals, WORKERS: "1", SALT: salt, RATE: remote ? "1" : String(rate) }),
          CHECK_COLUMNS,
          1,
          { x: pos.x, y: pos.y + 140 },
          undefined,
          args.site
        );
        if (remote) link(route("check", `sample 1/${rate} for the check`, 200, rate), "output-0", checkId, "input-0");
        else link(source.operatorID, source.portID, checkId, "input-0");
      }
      const built =
        (args.form === "prepass"
          ? `replaced ${args.operatorId} by pass 1 -> merge -> broadcast -> pass 2 (${branches.map(b => `${b.w} worker${b.w > 1 ? "s" : ""}${share !== undefined ? b.label : ""}`).join(", ")})`
          : `${args.operatorId} now runs on ${branches.map(b => `${b.w} worker(s)${share !== undefined ? b.label : ""}`).join(", ")}`) +
        (share !== undefined
          ? `, once on the computing unit and once on ${args.site}, the edge routed between them`
          : "");
      const where =
        share !== undefined
          ? ""
          : args.site
            ? ` on execution site ${args.site}${placement ? " (the engine's cheapest x86 machine that fits)" : " (the site you named)"}`
            : " on the computing unit";
      if (!args.run) return `Built: ${built}${where}${checkId ? `, check ${checkId} on its input edge` : ""}.`;

      const config = ctx.getConfig();
      const exec = async (view: string, name: string) => {
        const release = await getWorkflowMutex(config.workflowId).acquire();
        try {
          // one view: only the operators upstream of it run
          return await executeWorkflowHttp(
            { ...config, executionTimeoutMs: RUN_TIMEOUT_MS, maxOperatorResultCellCharLimit: 2000 },
            buildLogicalPlan(ws, [view]),
            ws.getSettings(),
            { abortSignal, executionName: name }
          );
        } finally {
          release();
        }
      };
      const t0 = Date.now();
      // The check runs first, on its own (only the input and the check), so a wrong form never reaches the
      // operator the user consumes: the full workflow runs only after the check passes.
      let check: Record<string, any> | undefined;
      if (checkId) {
        const cr = await exec(checkId, `agent-split-${args.form}-check`);
        check = resultRecords(cr, checkId)[0];
        if (!check)
          return createErrorResult(`Built: ${built}${where}. The check failed to run: ${failureText(cr, 1500)}`);
        if (check.verdict !== "pass") {
          // undo the split, so the wrong form cannot be run by any other means either
          restore(args.operatorId);
          return [
            placement,
            `NOT RUN: the check ran first on a random sample (${check.sampled_batches} batches) split 8 ways vs the ` +
              `operator run whole on it, compared at ${args.regionOutputOperatorId}'s output: ${check.outputs_changed} ` +
              `of ${check.outputs_compared} outputs changed -> FAIL, so the engine did not run the workflow and ` +
              `nothing reached ${args.regionOutputOperatorId}; the engine removed the split and the operator is back as ` +
              `written. Examples: ${check.examples}. The form is wrong for this ` +
              `operator: decide what global state it builds from its input (pass1 must return that state, not the ` +
              `final output) and call ${TOOL_NAME_SPLIT_OPERATOR} again on ${args.operatorId} with a corrected form ` +
              `or hookCode, or with form 'whole' to undo.`,
          ]
            .filter(Boolean)
            .join("\n");
        }
      }
      const result = await exec(roId!, `agent-split-${args.form}`);
      const wall = ((Date.now() - t0) / 1000).toFixed(1);
      const out = resultRecords(result, roId!);
      if (!out.length)
        return createErrorResult(`Built: ${built}${where}. The run failed: ${failureText(result, 1500)}`);
      const t0s = t0 / 1000;
      const timeline = Object.entries(result.operators)
        .flatMap(([id, o]) =>
          (o.consoleMessages ?? []).map(m => {
            const x = /@([\d.]+) (.*)/.exec(m.message);
            return x
              ? { at: Number(x[1]) - t0s, line: `${ws.getOperator(id)?.customDisplayName ?? id}: ${x[2]}` }
              : undefined;
          })
        )
        .filter((x): x is { at: number; line: string } => !!x)
        .sort((a, b) => a.at - b.at)
        .map(x => `+${Math.round(x.at)} s ${x.line}`)
        .join("; ");
      // Where the time went: each operator's processing time, as the engine measured it.
      const timings = Object.entries(result.operators)
        .filter(([, o]) => o.runStats?.processingTimeMs)
        .map(
          ([id, o]) =>
            `${ws.getOperator(id)?.customDisplayName ?? id}: ${Math.round(o.runStats!.processingTimeMs! / 1000)} s`
        )
        .join("; ");
      const pass = check?.verdict === "pass";
      return [
        placement,
        `DONE: the whole workflow ran on the FULL input with ${built}` +
          `${where}, in ${wall} s. Nothing more needs to run.`,
        check
          ? `Check, run first on a random sample (${check.sampled_batches} batches) split 8 ways vs the ` +
            `operator run whole on it, compared at ${args.regionOutputOperatorId}'s output: ${check.outputs_changed} of ` +
            `${check.outputs_compared} outputs changed -> ${String(check.verdict).toUpperCase()}.`
          : "",
        check
          ? pass
            ? `RELEASED with a certificate: at 95% confidence, at most ${Number(check.certified_eps).toExponential(1)} ` +
              `of ${args.regionOutputOperatorId}'s counted units differ from the unsplit operator (no change among ` +
              `${check.units} sampled units; assumes changes hit units independently). This does NOT certify the ` +
              `result is exactly unchanged: smaller differences are below what this sample can see. Tell the user both.`
            : `WITHHELD: do not give ${args.regionOutputOperatorId}'s result to the user. The form changed the ` +
              `region's output (examples: ${check.examples}); it is wrong for this operator. Decide what global ` +
              `state the operator builds from its input and call ${TOOL_NAME_SPLIT_OPERATOR} again with a corrected form.`
          : "",
        timings ? `Operator processing times: ${timings}.` : "",
        timeline ? `Timeline: ${timeline}.` : "",
      ]
        .filter(Boolean)
        .join("\n");
    },
  });
}

/** System-prompt guidance: the user only says what is slow; the agent and engine take care of the rest. */
export const SPLIT_PROMPT_SECTION = `## Making a slow operator faster

When the user says an operator is slow or asks for the workflow to be faster, call \`${TOOL_NAME_SPLIT_OPERATOR}\` yourself: do not ask the user about workers, machines or instance types. Unless the user says otherwise, the result they consume must stay what the unsplit workflow gives, so keep a split only when its check passes. If the user wants the operator off their computing unit, pass where: "cloud"; otherwise leave where as auto. Read the operator's code to decide which form applies (does it build state from all of its input?), whether one call uses several cores (multicore) and how much memory it needs; do not pick a machine or a worker count yourself. If the tool says the operator stays on the computing unit, tell the user why in plain words and do not rent one anyway. If the check fails, explain in one sentence what the evidence shows and call the tool again with the corrected form. When the tool reports DONE, do not run anything else: tell the user where the operator now runs and the check's verdict. If the operator does not define the hooks a form needs, write them yourself and pass them as hookCode.`;
