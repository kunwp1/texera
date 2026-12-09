<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Checked Offload (research prototype)

The agent may speed up a slow Python operator by moving, parallelizing or splitting it onto rented machines, but it
cannot decide on its own that the result is still correct. It proposes a **typed edit**; the engine checks the edit's
declarations, prices it, compiles it into operators the agent cannot edit, runs it with the output held at a gate, and
releases the output only if a check against the operator as written passes. On a failure the engine drops the held
output, puts the original operator back, and tells the agent why.

It is off by default. Set `CHECKED_OFFLOAD=true` for the agent service; this also turns off the older ways onto a
rented machine (`splitOperator`, `setOperatorExecutionSite`, `setOperatorRequirements`), so an edit the engine checks
is the only way.

## The four edits ([types.ts](types.ts))

| Edit | What the agent declares | What the engine checks |
| --- | --- | --- |
| `keep` | nothing | nothing: the operator runs as written, on-prem |
| `move` | `environment`: the Python packages its code imports; optional rewritten `code` | imports are covered by `environment`; output matches the reference |
| `parallelize` | `key`: input columns whose equal values must reach one worker (`[]` = rows are independent); `ordered`; rewritten `code` | the engine, not the agent, routes rows by `key`; the check reruns the reference on a sample that holds every row of duplicated keys |
| `cut` | `frontCode` (stays on-prem), `backCode` (rented), `passes`: the columns sent over the uplink | front + back together match the reference; the uplink cost is measured from what the front part actually emits |

Rewrites must define `class ProcessTupleOperator` (Texera's Python UDF API).

## What one edit goes through

```
agent ── proposeOffloadEdit ─▶ admission.ts
                                 1. probe the operator on a prefix of its input (rows/s, duplicate rate per column)
                                 2. check declarations                       declarations.ts
                                 3. (cut) run the front part on the probe    engine-ops.ts FRONT_PROBE
                                 4. price plans incl. the check and the      planner.ts
                                    rejected case; pick machines
                                 5. ask the user instead of guessing: no plan fits the deadline or budget, the
                                    agent's edits of this kind failed twice, or duplicates are so dense that the
                                    check can only give a statistical bound
                                 6. compile and place on the canvas          compile.ts + engine-ops.ts
                                 7. run; the check decides as soon as its sample is in (early verdict)
                                 8. pass → release the gate; fail → drop held output, restore the operator,
                                    send the verdict back to the agent as feedback
```

What step 6 puts on the canvas (the operators get ids like `<op>-co-sender`, `-candidate`, `-check`, `-gate`):

```
source ─▶ SENDER ──(hash by declared key; the uplink)──▶ CANDIDATE ×N (rented machines) ──▶ GATE ─▶ consumer
            │                                               │ witness rows                  ▲
            └──────────────▶ CHECK (on-prem) ◀──────────────┘                               │
                               └──────────────────────── verdict ───────────────────────────┘
```

- **SENDER** streams every row once and, while doing so, builds the key-complete check sample ([sampler.ts](sampler.ts)
  is the same algorithm in TypeScript, used for planning and tests).
- **CANDIDATE** is the agent's code on N workers. Rows are hash-partitioned on the declared key by the engine.
- **CHECK** reruns the operator as written on the sample, runs the candidate on the same sample under the declared
  routing (with adjacent keys on different workers, and again with rows permuted to probe order dependence), and
  compares the candidate's real output for a hidden, salted share of keys ("witness" rows, `__co_witness`).
- **GATE** spools the candidate's output to disk until the verdict arrives.

The comparison is on the result the consumer reads: if the downstream operator defines `region_output(rows)`, that is
compared; otherwise the multiset of rows.

## Reading order

1. [types.ts](types.ts): the contract between the engine side, the agent tool and the UI.
2. [tool.ts](tool.ts): the agent's only tool here, `proposeOffloadEdit`, and what the agent hears back.
3. [declarations.ts](declarations.ts): static checks, before anything runs.
4. [sampler.ts](sampler.ts): the key-complete sample and its miss bound.
5. [planner.ts](planner.ts): pricing boot, upload, compute, the check and the rejected case.
6. [compile.ts](compile.ts) and [engine-ops.ts](engine-ops.ts): the engine-owned operators (Python, kept as strings).
7. [admission.ts](admission.ts): one edit from start to finish (`CheckedOffload.run`, steps numbered in comments).

Examples and demo data: [demo.ts](demo.ts) (read QC: duplicate reads, the classic wrong per-worker dedup) and
[keyphrases.ts](keyphrases.ts) (TextRank with corpus IDF over PubMed abstracts, the live demo). The abstracts file is
not in the repo; set `CO_ABSTRACTS` (default `~/data/pubmed-demo/abstracts.jsonl`). Tests that need it are skipped
when it is missing.

## Around this folder

- **Agent service:** [../texera-agent.ts](../texera-agent.ts) registers the tool; [../../server.ts](../../server.ts)
  serves `/:id/checked-offload/*` for the UI (view, propose, run, answer a question, run as written, terms).
  Runs use the background execution API ([../tools/workflow-execution-tools.ts](../tools/workflow-execution-tools.ts),
  `executeWorkflowCancellable`) so a stopped agent stops its run, and the service polls it for live progress.
- **Frontend:** `frontend/src/app/workspace/component/agent/checked-offload-panel` (edits, plans, questions) and
  `offload-run-dock` (lanes per operator, live row counts on the canvas).
- **Engine (amber):** `amber/src/main/scala/org/apache/texera/amber/engine/site/` rents execution sites (EC2 or local
  Docker), joins them to the cluster, places chosen operators on them and keeps a spend ledger; config in
  `common/config/src/main/resources/site.conf` and `site-catalog.conf`; node image in
  `bin/dockerfiles/site-node.dockerfile`. `web/service/BackgroundRuns.scala` is the background execution API.

## Tests

```bash
cd agent-service && bun test src/agent/checked-offload
```

[engine-sim.py](engine-sim.py) runs the engine-owned Python with a stand-in for pytexera, so the tests exercise the
exact code that runs inside Texera (needs `python3`).

## Known limitations

- The environment a `move` declares is Python packages only; a native tool (e.g. STAR) and its reference files must
  already be in the site image.
- The site image's Python (3.10) differs from the computing unit's (3.12). Floating-point sums can differ between
  them, so a correct edit can be rejected, and the feedback then blames the agent.
- Rewrites are per-tuple UDFs; an operator that buffers and emits in `on_finish` is checked in the slower "stateful"
  witness mode.
- The demo deployment allows one execution site at a time.

## Other agent tools on this branch

Earlier research tools, each behind its own flag, with a `Status:` note at the top of the file:
`tools/split-operator.ts` (superseded by this folder), `tools/scale-out-operator.ts` (`SCALE_OUT_CLOUD`),
`tools/distill-operator.ts` (`settings.distillSite`), `tools/intent-audit.ts` (`settings.intentAudit`),
`tools/speculation.ts` + `tools/placement.ts` (speculative background runs), and `../certify/` (`CERTIFY_TOOLS`,
parked).
