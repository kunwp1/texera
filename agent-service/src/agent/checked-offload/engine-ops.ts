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

// The check inside the engine (C3). An admitted edit compiles to engine-owned operators the agent cannot edit:
//
//   source ─▶ SENDER ──(hash by declared key; the uplink)──▶ CANDIDATE ×N (rented machines) ──▶ GATE ─▶ consumer
//               │                                               │                               ▲
//               └──────────────▶ CHECK (on-prem) ◀──────────────┘                               │
//                                  └──────────────────────── verdict ───────────────────────────┘
//
//   SENDER     on-prem, one worker, on the uplink. Streams every row through once and, while it does, finds duplicated
//              sample-key values (a set of seen hashes: a collision only adds rows to the sample, never drops one) and
//              keeps the first copy of each key it may need, so when a second copy arrives the first is re-sent to the
//              check. It also marks a uniform remainder and the rows of a hidden, salted share of keys (the trickle).
//   CANDIDATE  the agent's edit, on N workers. The engine routes rows by the declared key (hash partitioning on the
//              candidate's input port), so the agent's code never decides where a row goes.
//   CHECK      on-prem, one worker. Runs the operator as written (the reference) on the key-complete sample, and the
//              candidate on the same sample under the declared routing with anti-affinity (adjacent keys on different
//              workers) and again with the rows of each worker permuted (an order probe). It also runs the reference on
//              every row of the trickle keys and compares them with the candidate's real output for those keys.
//   GATE       on-prem. Holds the candidate's output (spooled to disk) until the verdict arrives; releases it only on
//              pass. On fail the engine drops it and runs the operator as written (admission.ts).

export const CO_ROLE = "__co_role";
export const CO_POS = "__co_pos";

/** Shared helpers: the same FNV-1a hash as sampler.ts, row conversion, and loading user code in its own namespace. */
const COMMON = `from pytexera import *
import json, os, time, pickle, tempfile
def _fnv(s):
    h = 0x811c9dc5
    for ch in s:
        h ^= ord(ch)
        h = (h * 0x01000193) & 0xffffffff
    return h
def _row(r):
    if r is None:
        return None
    if isinstance(r, dict):
        return dict(r)
    try:
        return dict(r.as_dict())
    except Exception:
        return dict(r)
def _strip(d):
    return {k: v for k, v in d.items() if not k.startswith("__co_")}
def _as_tuple(d):
    try:
        return Tuple(d)
    except Exception:
        return d
_C = {}  # loaded operator classes, kept out of module globals (the engine's loader counts every operator class there)
def _load(code):
    ns = {}
    exec(compile(code, "<operator>", "exec"), ns)
    return ns["ProcessTupleOperator"]
def _run(cls, rows):
    # one worker of the operator on these rows, in order
    o = cls(); o.open()
    out = []
    for d in rows:
        out.extend(_row(r) for r in (o.process_tuple(_as_tuple(d), 0) or []) if r is not None)
    out.extend(_row(r) for r in (o.on_finish(0) or []) if r is not None)
    try:
        o.close()
    except Exception:
        pass
    return out
def _canon(r):
    return json.dumps(r, sort_keys=True, default=str)
`;

/** The uplink sender (one worker, on-prem). */
export const SENDER = `${COMMON}
SALT, KEYS, KEYRATE, REMRATE = __SALT__, __KEYS__, __KEYRATE__, __REMRATE__
TKEY, TRATE, MAXFIRST = __TKEY__, __TRATE__, __MAXFIRST__
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.pos = 0
        self.seen = [set() for _ in KEYS]      # hashes of key values seen once or more
        self.dup = [set() for _ in KEYS]       # hashes of key values seen twice or more
        self.first = {}                        # (key index, hash) -> (pos, row): first copies the check may need
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        d = _row(tuple_)
        pos = self.pos; self.pos += 1
        sample = _fnv(f"{SALT}:r:{pos}") % REMRATE == 0
        for j, k in enumerate(KEYS):
            v = str(d.get(k))
            if _fnv(f"{SALT}:k:{k}={v}") % KEYRATE != 0:
                continue
            h = hash(v)
            if h in self.dup[j]:
                sample = True
            elif h in self.seen[j]:
                self.dup[j].add(h); sample = True
                got = self.first.pop((j, h), None)
                if got is None:
                    # the first copy was not kept (memory bound): the check reports it, the guarantee is weakened
                    yield {**d, "${CO_ROLE}": "lost", "${CO_POS}": -1}
                else:
                    yield {**got[1], "${CO_ROLE}": "sample", "${CO_POS}": got[0]}
            else:
                self.seen[j].add(h)
                if len(self.first) < MAXFIRST:
                    self.first[(j, h)] = (pos, d)
        trickle = TRATE > 0 and _fnv(f"{SALT}:t:{d.get(TKEY) if TKEY else pos}") % TRATE == 0
        role = "data" + ("+sample" if sample else "") + ("+trickle" if trickle else "")
        yield {**d, "${CO_ROLE}": role, "${CO_POS}": pos}
`;

/** The candidate, wrapped: reads only data rows, without the engine's columns. Runs on N workers, routed by key. */
export const CO_WITNESS = "__co_witness";

/**
 * The candidate, on the rented machines. Its rows carry a role so the gate releases only data. For a salted share of
 * its input rows (about 1 in WRATE) it also sends back the row and what the agent's code produced from it, so the check
 * can re-run the same code on this computer and see whether the rented run really computed that (a witness). Output
 * the code only yields at the end, after seeing every row, cannot be witnessed row by row; it is counted instead.
 */
export const CANDIDATE = `${COMMON}
import zlib
_C["cand"] = _load(__CODE__)
SALT, WRATE, OUTCOLS = __SALT__, __WRATE__, __OUTCOLS__
def _tag(r, role="data", wit=""):
    return {**r, "${CO_ROLE}": role, "${CO_POS}": -1, "${CO_WITNESS}": wit}
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.op = _C["cand"](); self.op.open()
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        d = _row(tuple_)
        if not str(d.get("${CO_ROLE}", "")).startswith("data"):
            return
        x = _strip(d)
        outs = [_row(r) for r in (self.op.process_tuple(_as_tuple(x), port) or []) if r is not None]
        for r in outs:
            yield _tag(r)
        if WRATE and zlib.crc32((SALT + _canon(x)).encode()) % WRATE == 0:
            yield _tag({c: None for c in OUTCOLS}, "witness", json.dumps({"in": x, "out": outs}, default=str))
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        n = 0
        for r in self.op.on_finish(port) or []:
            if r is not None:
                n += 1
                yield _tag(_row(r))
        if n:
            yield _tag({c: None for c in OUTCOLS}, "witness-end", json.dumps({"n": n}))
`;

/** A cut's front part, wrapped like the candidate; it keeps the engine's columns so the back part can be routed. */
export const CUT_FRONT = `${COMMON}
_C["front"] = _load(__CODE__)
PASSES = __PASSES__
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.op = _C["front"](); self.op.open()
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        d = _row(tuple_)
        if not str(d.get("${CO_ROLE}", "")).startswith("data"):
            return
        for r in self.op.process_tuple(_as_tuple(_strip(d)), port) or []:
            if r is not None:
                r = _row(r)
                yield {**{c: r.get(c) for c in PASSES}, "${CO_ROLE}": "data", "${CO_POS}": -1}
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        for r in self.op.on_finish(port) or []:
            if r is not None:
                r = _row(r)
                yield {**{c: r.get(c) for c in PASSES}, "${CO_ROLE}": "data", "${CO_POS}": -1}
`;

/** The check (one worker, on-prem). Port 0: the sender's rows. Port 1: the candidate's output. */
export const CHECK = `${COMMON}
import random
_C["ref"] = _load(__USER__)
KIND, KEY, ORDERED, NCHECK, SALT = __KIND__, __KEY__, __ORDERED__, __NCHECK__, __SALT__
TKEY, TRATE, TMAX, TREAL = __TKEY__, __TRATE__, __TMAX__, __TREAL__
PASSES = __PASSES__
SKEYS = __KEYS__
_ro = {}
exec(compile(__REGION_OUTPUT__, "<region-output>", "exec"), _ro)
if KIND == "cut":
    _C["front"], _C["back"] = _load(__FRONT__), _load(__BACK__)
else:
    _C["cand"] = _load(__CODE__)
def _keyval(d):
    return tuple(str(d.get(k)) for k in KEY)
def _shares(rows, salt_rank):
    # the declared routing, adversarially: rows of one key together; distinct keys dealt so that neighbours (in sorted
    # order) land on different workers; with no key, rows are dealt round-robin as the engine does
    if not KEY:
        return [rows[i::NCHECK] for i in range(NCHECK)]
    keys = sorted({_keyval(d) for d in rows})
    rank = {k: (i + salt_rank) % NCHECK for i, k in enumerate(keys)}
    parts = [[] for _ in range(NCHECK)]
    for d in rows:
        parts[rank[_keyval(d)]].append(d)
    return parts
def _candidate(rows, permute):
    out = []
    if KIND == "cut":
        raw = _run(_C["front"], rows)
        missing = [c for c in PASSES if raw and c not in raw[0]]
        mid = [{c: r.get(c) for c in PASSES} for r in raw]
        if missing:
            raise RuntimeError(f"the front part does not emit {missing}")
        parts = [mid[i::NCHECK] for i in range(NCHECK)]
        for p in parts:
            out.extend(_run(_C["back"], list(reversed(p)) if permute else p))
        return out
    if KIND == "move":
        return _run(_C["cand"], list(reversed(rows)) if permute else rows)
    for p in _shares(rows, 0):
        out.extend(_run(_C["cand"], list(reversed(p)) if permute else p))
    return out
def _summary(rows):
    # the result the user consumes: region_output(rows) if the consumer defines it, else the multiset of rows
    if "region_output" in _ro:
        return {str(k): v for k, v in _ro["region_output"](rows).items()}
    m = {}
    for r in rows:
        c = _canon(r); m[c] = m.get(c, 0) + 1
    return m
def _diff(a, b):
    keys = sorted(x for x in set(a) | set(b) if a.get(x, 0) != b.get(x, 0))
    return keys, [f"{x}: {a.get(x, 0)} as written vs {b.get(x, 0)} edited" for x in keys[:5]]
def _compact(res):
    # the verdict as one line, for the error that stops the run early
    keep = ("verdict", "sampled_rows", "of_rows", "duplicated_keys", "lost_first_copies", "outputs_compared",
            "outputs_changed", "order_sensitive", "error", "seconds")
    out = {k: res[k] for k in keep}
    out["examples"] = [e[:95] for e in res["examples"].split("\\n") if e][:5]
    return json.dumps(out, default=str)
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.sample, self.trickle, self.cand_trickle = {}, [], []
        self.of_rows, self.lost, self.done = 0, 0, set()
        self.witness, self.ended, self.res = [], 0, None
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        d = _row(tuple_)
        if port == 1:
            role = str(d.get("${CO_ROLE}", "data"))
            if role == "witness":
                self.witness.append(json.loads(d["${CO_WITNESS}"]))
            elif role == "witness-end":
                self.ended += int(json.loads(d["${CO_WITNESS}"])["n"])
            else:
                d = _strip(d)
                if TREAL and TRATE and TKEY and _fnv(f"{SALT}:t:{d.get(TKEY)}") % TRATE == 0:
                    self.cand_trickle.append(d)
            return
        role = str(d.get("${CO_ROLE}", ""))
        if role == "lost":
            self.lost += 1
            return
        if role.startswith("data"):
            self.of_rows += 1
        if "sample" in role:
            self.sample[int(d["${CO_POS}"])] = _strip(d)
        if "trickle" in role:
            self.trickle.append(_strip(d))
        if False:
            yield
    def _logic(self):
        # the operator as written and the edit, both on the sample here, under the declared routing
        t0 = time.time()
        rows = [self.sample[p] for p in sorted(self.sample)]
        dups = 0
        for k in SKEYS:
            cnt = {}
            for d in rows:
                cnt[str(d.get(k))] = cnt.get(str(d.get(k)), 0) + 1
            dups += sum(1 for c in cnt.values() if c > 1)
        res = {"verdict": "pass", "sampled_rows": len(rows), "of_rows": self.of_rows, "duplicated_keys": dups,
               "lost_first_copies": self.lost, "outputs_compared": 0, "outputs_changed": 0, "examples": "",
               "order_sensitive": "no", "error": "", "seconds": 0.0, "trickle_keys": 0, "trickle_changed": 0,
               "trickle_examples": "", "witness_rows": 0, "witness_changed": 0, "witness_end": 0,
               "witness_examples": "", "witness_mode": ""}
        try:
            a = _summary(_run(_C["ref"], rows))
            b = _summary(_candidate(rows, False))
            changed, ex = _diff(a, b)
            res.update(outputs_compared=len(set(a) | set(b)), outputs_changed=len(changed), examples="\\n".join(ex))
            if KIND != "move":
                b2 = _summary(_candidate(rows, True))
                if b2 != b:
                    res["order_sensitive"] = "yes"
            if changed or (res["order_sensitive"] == "yes" and not ORDERED):
                res["verdict"] = "fail"
            if res["order_sensitive"] == "yes" and not ORDERED and not changed:
                res["examples"] = "the edited operator's output changes when the rows of a key arrive in another order, and the edit does not declare ordered"
            # witnesses mean something only if the code's output for a row depends on that row alone: run it here on
            # part of the sample, once as one stream and once fresh per row, and compare
            code = _C["back"] if KIND == "cut" else _C["cand"]
            part = rows[:300] if KIND != "cut" else [{c: r.get(c) for c in PASSES} for r in _run(_C["front"], rows)][:300]
            fresh = []
            for x in part:
                o = code(); o.open()
                fresh.extend(_canon(_row(r)) for r in (o.process_tuple(_as_tuple(x), 0) or []) if r is not None)
            res["witness_mode"] = "row" if sorted(fresh) == sorted(_canon(r) for r in _run(code, part)) else "stateful"
        except Exception as e:
            res.update(verdict="error", error=f"{type(e).__name__}: {e}"[:500])
        res["seconds"] = round(time.time() - t0, 2)
        return res
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        self.done.add(port)
        if port == 0 and self.res is None:
            # the sample is complete once the sender has streamed every row: decide now, while the rented machines
            # still run. A failure stops the whole run here, so nothing more is computed or paid for.
            self.res = self._logic()
            if self.res["verdict"] != "pass":
                raise RuntimeError("CO_VERDICT " + _compact(self.res))
        if self.done != {0, 1}:
            return
        res = self.res
        try:
            # witnesses: the rented run's real output for sampled rows, against the same code run here on the same row
            code = _C["back"] if KIND == "cut" else _C["cand"]
            bad = []
            if res["witness_mode"] != "row":
                self.witness = []
            for w in self.witness:
                o = code(); o.open()
                here = [_row(r) for r in (o.process_tuple(_as_tuple(w["in"]), 0) or []) if r is not None]
                if sorted(_canon(r) for r in here) != sorted(_canon(r) for r in w["out"]):
                    bad.append(f"{len(w['out'])} rows on the rented machine vs {len(here)} here for one input row")
            res.update(witness_rows=len(self.witness), witness_changed=len(bad), witness_end=self.ended,
                       witness_examples="\\n".join(bad[:3]))
            if bad:
                res["verdict"] = "fail"
            # the trickle: hidden keys, every row, the candidate's real output
            if TRATE and TKEY and self.trickle:
                tk = sorted({str(d.get(TKEY)) for d in self.trickle})[:TMAX]
                keep = set(tk)
                trows = [d for d in self.trickle if str(d.get(TKEY)) in keep]
                if TREAL:
                    kref, kcand = {}, {}
                    for r in _run(_C["ref"], trows):
                        kref.setdefault(str(r.get(TKEY)), []).append(_canon(r))
                    for r in self.cand_trickle:
                        if str(r.get(TKEY)) in keep:
                            kcand.setdefault(str(r.get(TKEY)), []).append(_canon(r))
                    tbad = [k for k in tk if sorted(kref.get(k, [])) != sorted(kcand.get(k, []))]
                    tex = [f"{TKEY}={k}: {len(kref.get(k, []))} rows as written vs {len(kcand.get(k, []))} edited" for k in tbad[:5]]
                else:
                    tbad, tex = _diff(_summary(_run(_C["ref"], trows)), _summary(_candidate(trows, False)))
                res.update(trickle_keys=len(tk), trickle_changed=len(tbad), trickle_examples="\\n".join(tex))
                if tbad:
                    res["verdict"] = "fail"
        except Exception as e:
            res.update(verdict="error", error=f"{type(e).__name__}: {e}"[:500])
        # the engine cuts each result cell to about 100 characters, so each example gets its own column
        ex, tex, wex = res["examples"].split("\\n"), res["trickle_examples"].split("\\n"), res["witness_examples"].split("\\n")
        for i in range(5):
            res[f"ex{i}"] = (ex[i] if i < len(ex) else "")[:95]
        for i in range(3):
            res[f"tex{i}"] = (tex[i] if i < len(tex) else "")[:95]
            res[f"wex{i}"] = (wex[i] if i < len(wex) else "")[:95]
        res["error"] = res["error"][-95:]
        yield res
`;
export const CHECK_COLUMNS: [string, string][] = [
  ["verdict", "string"],
  ["sampled_rows", "long"],
  ["of_rows", "long"],
  ["duplicated_keys", "long"],
  ["lost_first_copies", "long"],
  ["outputs_compared", "long"],
  ["outputs_changed", "long"],
  ["examples", "string"],
  ["order_sensitive", "string"],
  ["error", "string"],
  ["seconds", "double"],
  ["trickle_keys", "long"],
  ["trickle_changed", "long"],
  ["trickle_examples", "string"],
  ["ex0", "string"],
  ["ex1", "string"],
  ["ex2", "string"],
  ["ex3", "string"],
  ["ex4", "string"],
  ["tex0", "string"],
  ["tex1", "string"],
  ["tex2", "string"],
  ["witness_rows", "long"],
  ["witness_changed", "long"],
  ["witness_end", "long"],
  ["witness_examples", "string"],
  ["witness_mode", "string"],
  ["wex0", "string"],
  ["wex1", "string"],
  ["wex2", "string"],
];

/** The gate (on-prem). Port 0: the check's verdict. Port 1: the candidate's output, spooled until the verdict. */
export const GATE = `${COMMON}
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        fd, self.path = tempfile.mkstemp(prefix="co_gate_", suffix=".pkl")
        self.f = os.fdopen(fd, "wb")
        self.n, self.verdict, self.done = 0, None, set()
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        if port == 0:
            self.verdict = _row(tuple_).get("verdict")
        else:
            d = _row(tuple_)
            if d.get("${CO_ROLE}", "data") == "data":
                pickle.dump(_strip(d), self.f); self.n += 1
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        self.done.add(port)
        if self.done != {0, 1}:
            return
        self.f.close()
        try:
            if self.verdict == "pass":
                with open(self.path, "rb") as f:
                    for _ in range(self.n):
                        yield pickle.load(f)
        finally:
            os.remove(self.path)
`;

const py = (s: unknown) => JSON.stringify(s);

/** Fills a template's __NAME__ slots with Python literals (strings, lists, numbers, booleans). */
export function fill(template: string, values: Record<string, unknown>): string {
  return template.replace(/__([A-Z0-9_]+?)__/g, (whole, name: string) => {
    if (!(name in values)) return whole;
    const v = values[name];
    if (typeof v === "boolean") return v ? "True" : "False";
    return py(v);
  });
}

/**
 * The probe (on-prem, one worker), on the operator's input edge before planning: counts rows and bytes, finds which
 * columns are key-like (how many probed rows share a value with another row), and times the operator as written on
 * two prefixes (a fixed cost plus a cost per row).
 */
export const PROFILE = `${COMMON}
import resource
_C["ref"] = _load(__USER__)
PREFIX, K1, K2 = __PREFIX__, __K1__, __K2__
PREFIX_PATH, FRONT_ROWS = __PREFIX_PATH__, __FRONT_ROWS__
def _cpus():
    try:
        q, p = open("/sys/fs/cgroup/cpu.max").read().split()
        return max(1, round(int(q) / int(p)))
    except Exception:
        pass
    try:
        return int(open(os.path.expanduser("~/.texera/cu-cpus")).read())
    except Exception:
        return os.cpu_count() or 1
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.n, self.bytes, self.rows, self.cols, self.colbytes = 0, 0, [], [], {}
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        d = _row(tuple_)
        if not self.cols:
            self.cols = list(d.keys())
        self.n += 1
        for k, v in d.items():
            b = len(str(v)); self.bytes += b
            self.colbytes[k] = self.colbytes.get(k, 0) + b
        if len(self.rows) < PREFIX:
            self.rows.append(d)
        if False:
            yield
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        dup = {}
        for k in self.cols:
            cnt = {}
            for d in self.rows:
                v = str(d.get(k)); cnt[v] = cnt.get(v, 0) + 1
            dup[k] = sum(1 for d in self.rows if cnt[str(d.get(k))] > 1) / max(1, len(self.rows))
        # keep a prefix of the input on-prem, so a cut's front part can be measured without reading the edge again
        with open(PREFIX_PATH, "wb") as f:
            pickle.dump(self.rows[:FRONT_ROWS], f)
        t = []
        for k in (K1, K2):
            t0 = time.time(); _run(_C["ref"], self.rows[:k]); t.append(time.time() - t0)
        yield {"rows": self.n, "bytes": self.bytes, "columns": json.dumps(self.cols), "dup": json.dumps(dup),
               "colbytes": json.dumps({k: v / max(1, self.n) for k, v in self.colbytes.items()}),
               "k1": min(K1, len(self.rows)), "k2": min(K2, len(self.rows)), "t1": t[0], "t2": t[1], "cpus": _cpus()}
`;
/**
 * Measures a cut's front part before the planner prices it: runs the front on the input prefix the probe kept on-prem
 * and reports the bytes per row of every column it emits, since a column the front adds (an IDF map, say) can be far
 * larger than anything on the input edge.
 */
export const FRONT_PROBE = `${COMMON}
PREFIX_PATH = __PREFIX_PATH__
class GenerateOperator(UDFSourceOperator):
    @overrides
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        with open(PREFIX_PATH, "rb") as f:
            rows = pickle.load(f)
        out, secs, err = [], 0.0, ""
        try:
            t0 = time.time(); out = _run(_load(__FRONT__), rows); secs = time.time() - t0
        except Exception as e:
            err = f"{type(e).__name__}: {e}"[:600]
        colbytes = {}
        for d in out:
            for k, v in d.items():
                colbytes[k] = colbytes.get(k, 0) + len(str(v))
        yield {"rows_in": len(rows), "rows_out": len(out), "seconds": secs, "error": err,
               "colbytes": json.dumps({k: v / max(1, len(out)) for k, v in colbytes.items()})}
`;
export const FRONT_PROBE_COLUMNS: [string, string][] = [
  ["rows_in", "long"],
  ["rows_out", "long"],
  ["seconds", "double"],
  ["error", "string"],
  ["colbytes", "string"],
];

export const PROFILE_COLUMNS: [string, string][] = [
  ["rows", "long"],
  ["bytes", "long"],
  ["columns", "string"],
  ["dup", "string"],
  ["colbytes", "string"],
  ["k1", "integer"],
  ["k2", "integer"],
  ["t1", "double"],
  ["t2", "double"],
  ["cpus", "integer"],
];
