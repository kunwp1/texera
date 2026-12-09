# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Test harness: runs the engine-owned operators (engine-ops.ts, already filled) the way the engine wires them, with a
# minimal stand-in for pytexera, so the tests exercise the exact Python that runs inside Texera.
#   python3 engine-sim.py <spec.json>
# spec: {"rows": [...], "sender": src, "candidate": src | null, "front": src | null, "check": src, "gate": src,
#        "workers": N, "key": [...], "consumer": src defining region_output | null}
import json, sys, types

stub = types.ModuleType("pytexera")
class Tuple(dict):
    def as_dict(self):
        return dict(self)
class UDFOperatorV2:
    def open(self): pass
    def close(self): pass
    def on_finish(self, port):
        yield from ()
stub.Tuple, stub.UDFOperatorV2 = Tuple, UDFOperatorV2
stub.TupleLike = dict
from typing import Iterator, Optional
stub.Iterator, stub.Optional = Iterator, Optional
stub.__all__ = ["Tuple", "UDFOperatorV2", "TupleLike", "Iterator", "Optional"]
sys.modules["pytexera"] = stub

def load(src):
    ns = {}
    exec(compile(src, "<op>", "exec"), ns)
    o = ns["ProcessTupleOperator"](); o.open()
    return o

def emit(gen):
    # the engine requires process_tuple and on_finish to be generators (core/models/operator.py require_yielded)
    import inspect
    if not inspect.isgenerator(gen):
        raise TypeError("process_tuple/on_finish must yield, not return")
    return [dict(r) for r in (gen or []) if r is not None]

def feed(op, rows, port=0):
    out = []
    for r in rows:
        out.extend(emit(op.process_tuple(Tuple(r), port)))
    return out

def fnv(s):
    h = 0x811c9dc5
    for ch in s:
        h ^= ord(ch); h = (h * 0x01000193) & 0xffffffff
    return h

spec = json.load(open(sys.argv[1]))
sender = load(spec["sender"])
sent = feed(sender, spec["rows"]) + emit(sender.on_finish(0))

# the engine's routing on the candidate's input port: hash of the declared key, else round-robin
N, key = spec["workers"], spec["key"]
shares = [[] for _ in range(N)]
for i, r in enumerate(sent):
    w = (fnv("|".join(str(r.get(k)) for k in key)) % N) if key else i % N
    shares[w].append(r)
cand_out = []
if spec.get("front"):
    front = load(spec["front"])
    mid = feed(front, sent) + emit(front.on_finish(0))
    mid = [dict(m, __co_role="data") for m in mid]
    shares = [mid[i::N] for i in range(N)]
for s in shares:
    c = load(spec["candidate"])
    cand_out += feed(c, s) + emit(c.on_finish(0))

if spec.get("tamper"):
    # a rented machine whose environment makes the same code compute something else (another library version, a
    # missing model file): every row its code yields is altered, in the data and in the witnesses alike
    col = spec["tamper"]
    def _t(r):
        role = r.get("__co_role", "data")
        if role == "data":
            return dict(r, **{col: "tampered"})
        if role == "witness":
            w = json.loads(r["__co_witness"])
            w["out"] = [dict(o, **{col: "tampered"}) for o in w["out"]]
            return dict(r, __co_witness=json.dumps(w))
        return r
    cand_out = [_t(r) for r in cand_out]
check = load(spec["check"])
feed(check, sent, 0)
stopped = False
try:
    emit(check.on_finish(0))
    feed(check, cand_out, 1)
    verdict = emit(check.on_finish(1))[0]
except RuntimeError as e:
    # the check failed on the sample and stopped the run, as it does in the engine
    if not str(e).startswith("CO_VERDICT "):
        raise
    verdict, stopped = json.loads(str(e)[len("CO_VERDICT "):]), True

released = []
if not stopped:
    gate = load(spec["gate"])
    feed(gate, [verdict], 0); emit(gate.on_finish(0))
    feed(gate, cand_out, 1)
    released = emit(gate.on_finish(1))

summary = None
if spec.get("consumer"):
    ns = {}; exec(compile(spec["consumer"], "<c>", "exec"), ns)
    summary = {str(k): v for k, v in ns["region_output"](released).items()} if released else None
print(json.dumps({"verdict": verdict, "released": len(released), "stopped": stopped,
                  "candidate_rows": sum(1 for r in cand_out if r.get("__co_role", "data") == "data"),
                  "witnesses": sum(1 for r in cand_out if r.get("__co_role") == "witness"),
                  "summary": summary, "sent": len(sent)}))
