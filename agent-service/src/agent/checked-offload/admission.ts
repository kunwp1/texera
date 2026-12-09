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

// Admission (C1 + C3): the life of one edit. The engine probes the operator, checks the edit's declarations, plans
// (pricing the check and the rejected case), asks the user when it should not guess, compiles the edit into
// engine-owned operators, runs the candidate with its output held while the check runs beside it, and then either
// releases the output or drops it, puts the operator as written back, and runs that instead.

import type { OperatorLink, OperatorPredicate, PortDescription } from "../../types/workflow";
import type { WorkflowState } from "../workflow-state";
import { fetchExecutionSiteMenu, resolveExecutionSite } from "../../api/execution-site-api";
import {
  buildLogicalPlan,
  executeWorkflowHttp,
  executeWorkflowCancellable,
  executionEndpointFor,
  getWorkflowMutex,
  type ExecutionConfig,
} from "../tools/workflow-execution-tools";
import { failureText, resultRecords } from "../tools/tools-utility";
import { WorkflowExecutionState, type WorkflowExecutionSummary } from "../../types/execution";
import { compileEdit } from "./compile";
import { checkDeclarations } from "./declarations";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  CHECK_COLUMNS,
  CO_POS,
  CO_ROLE,
  CO_WITNESS,
  FRONT_PROBE,
  FRONT_PROBE_COLUMNS,
  PROFILE,
  PROFILE_COLUMNS,
  fill,
} from "./engine-ops";
import { DEFAULT_CATALOG, DEFAULT_TERMS, checkBudgetRows, plan } from "./planner";
import { planSample } from "./sampler";
import { GENE_COUNTS, READ_QC, readsSource } from "./demo";
import { abstractsSource, COUNT_KEYPHRASES, EXTRACT_KEYPHRASES } from "./keyphrases";
import type { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import { WorkflowUtilService } from "../util/workflow-utils";
import type {
  CheckResult,
  CheckedOffloadView,
  Edit,
  EditKind,
  EditRecord,
  Instance,
  OperatorProfile,
  PlanTerms,
  UserQuestion,
} from "./types";

const RUN_TIMEOUT_MS = 40 * 60 * 1000;
/** Input rows the probe keeps on-prem for measuring a cut's front part. */
const FRONT_ROWS = 2000;
/** Where the probe keeps that prefix; the computing unit runs on this host. */
const prefixPath = (operatorId: string) => join(tmpdir(), `co_prefix_${operatorId}.pkl`);
const kb = (b: number) =>
  b >= 1e6 ? `${(b / 1e6).toFixed(1)} MB` : b >= 1e3 ? `${(b / 1e3).toFixed(1)} KB` : `${Math.round(b)} B`;
const columns = (cols: [string, string][]) =>
  cols.map(([attributeName, attributeType]) => ({ attributeName, attributeType }));

function inPort(
  i: number,
  name: string,
  partition: PortDescription["partitionRequirement"],
  deps: number[] = []
): PortDescription {
  return {
    portID: `input-${i}`,
    displayName: name,
    disallowMultiInputs: false,
    isDynamicPort: true,
    partitionRequirement: partition,
    dependencies: deps as any,
  };
}

/** The nearest operator downstream that defines region_output(rows): the result the user consumes. */
function consumerOf(ws: WorkflowState, operatorId: string): string | undefined {
  const seen = new Set<string>();
  let frontier = [operatorId];
  while (frontier.length) {
    const next: string[] = [];
    for (const id of frontier)
      for (const l of ws.getLinksConnectedToOperator(id))
        if (l.source.operatorID === id && !seen.has(l.target.operatorID)) {
          seen.add(l.target.operatorID);
          if (/^def region_output\(/m.test(String(ws.getOperator(l.target.operatorID)?.operatorProperties.code ?? "")))
            return l.target.operatorID;
          next.push(l.target.operatorID);
        }
    frontier = next;
  }
  return undefined;
}

interface Placed {
  original: OperatorPredicate;
  links: OperatorLink[];
  pos?: { x: number; y: number };
  added: string[];
  /** operators moved right to make room, with where they were */
  moved: { id: string; pos: { x: number; y: number } }[];
}

export interface AdmissionHooks {
  /** runs a plan in the engine; replaceable in tests */
  execute?: typeof executeWorkflowHttp;
  /** called whenever an edit changes, so a UI can refresh */
  onChange?: () => void;
}

export class CheckedOffload {
  // the demo deployment: rent real machines (CO_SITES=true), one at a time, at most 16 vCPUs
  terms: PlanTerms = {
    ...DEFAULT_TERMS,
    deadlineSeconds: 10 * 60,
    budgetDollars: 2,
    scale: 1,
    useSites: process.env.CO_SITES === "true",
    maxMachines: 1,
  };
  catalog: Instance[] = DEFAULT_CATALOG.filter(i => i.vcpus <= Number(process.env.CO_MAX_VCPUS ?? 16));
  readonly edits: EditRecord[] = [];
  readonly failures: Record<EditKind, number> = { keep: 0, move: 0, parallelize: 0, cut: 0 };
  private readonly profiles = new Map<string, OperatorProfile>();
  private readonly placed = new Map<string, Placed>();
  private seq = 0;
  private readonly t0 = Date.now();

  constructor(
    private readonly ws: WorkflowState,
    private readonly getConfig: () => ExecutionConfig | undefined,
    private readonly hooks: AdmissionHooks = {}
  ) {}

  /**
   * The edit guard while checked offload is on: an agent may not change the code or workers of, relink or delete an
   * operator whose output reaches the result the user consumes (an operator that defines region_output); a rewrite of
   * such an operator goes through proposeOffloadEdit, which the engine checks. Returns the reason, or undefined.
   */
  guardEdit(
    operatorId: string,
    properties: Record<string, unknown>,
    change: "modify" | "relink" | "delete" = "modify"
  ) {
    const op = this.ws.getOperator(operatorId);
    if (!op || this.ws.engineOwned.has(operatorId)) return undefined;
    if (change === "modify" && !("code" in properties || "workers" in properties)) return undefined;
    const isResult = (id: string) =>
      /^def region_output\(/m.test(String(this.ws.getOperator(id)?.operatorProperties.code ?? ""));
    const seen = new Set<string>();
    const reaches = (id: string): boolean => {
      if (isResult(id)) return true;
      seen.add(id);
      return this.ws
        .getLinksConnectedToOperator(id)
        .some(l => l.source.operatorID === id && !seen.has(l.target.operatorID) && reaches(l.target.operatorID));
    };
    if (!reaches(operatorId)) return undefined;
    return (
      `${op.customDisplayName ?? operatorId} feeds the result the user consumes. With checked offload on, its code, ` +
      `workers and inputs change only through proposeOffloadEdit: pass your rewrite there, and the engine checks it ` +
      `against the operator as written before the user sees anything. Nothing was changed.`
    );
  }

  /** bumped whenever the engine changes the canvas (places or restores an edit), so the UI knows to redraw it */
  private canvasVersion = 0;

  view(): CheckedOffloadView {
    return {
      terms: this.terms,
      catalog: this.catalog,
      edits: this.edits,
      failures: this.failures,
      now: Date.now() - this.t0,
      canvas: this.canvasVersion ? { version: this.canvasVersion, content: this.ws.getWorkflowContent() } : undefined,
    };
  }

  /** Puts the running example on the canvas: synthetic reads -> Read QC (slow) -> Gene counts (the result). */
  loadExample(metadata: WorkflowSystemMetadata, kind: "keyphrases" | "reads" = "keyphrases") {
    const util = new WorkflowUtilService(metadata, this.ws);
    // a fresh start: drop the example and any engine-owned operators an earlier session left on the saved canvas
    const stale = this.ws
      .getAllOperators()
      .map(o => o.operatorID)
      .filter(id => id.includes("-co-"));
    for (const id of [...stale, "op101", "op102", "op103"]) {
      this.restore(id);
      this.ws.deleteOperator(id);
    }
    const make = (type: string, id: string, name: string, props: Record<string, any>, x: number) => {
      const op = util.getNewOperatorPredicate(type, name);
      this.ws.addOperator(
        { ...op, operatorID: id, customDisplayName: name, operatorProperties: { ...op.operatorProperties, ...props } },
        { x, y: 200 }
      );
      return id;
    };
    const str = (n: string) => ({ attributeName: n, attributeType: "string" });
    const int = (n: string) => ({ attributeName: n, attributeType: "integer" });
    const reads = kind === "reads";
    const src = make(
      "PythonUDFSourceV2",
      "op101",
      reads ? "Reads (20k, 2% duplicated)" : "Read PubMed abstracts",
      reads
        ? { code: readsSource(), workers: 1, columns: [str("read_id"), str("gene"), str("seq")] }
        : { code: abstractsSource(), workers: 1, columns: [str("pmid"), str("text")] },
      100
    );
    const qc = make(
      "PythonUDFV2",
      "op102",
      reads ? "Read QC" : "Extract keyphrases",
      {
        code: reads ? READ_QC : EXTRACT_KEYPHRASES,
        workers: 1,
        retainInputColumns: false,
        outputColumns: reads ? [str("gene"), int("reads")] : [str("pmid"), str("phrases")],
      },
      360
    );
    const gc = make(
      "PythonUDFV2",
      "op103",
      reads ? "Gene counts" : "Count keyphrases",
      {
        code: reads ? GENE_COUNTS : COUNT_KEYPHRASES,
        workers: 1,
        retainInputColumns: false,
        outputColumns: reads ? [str("gene"), int("reads")] : [str("keyphrase"), int("abstracts")],
      },
      620
    );
    const link = (a: string, b: string) =>
      this.ws.addLink({
        linkID: this.ws.generateLinkId(),
        source: { operatorID: a, portID: "output-0" },
        target: { operatorID: b, portID: "input-0" },
      });
    link(src, qc);
    link(qc, gc);
    return { source: src, operator: qc, consumer: gc };
  }

  /** Python operators the user could ask to speed up, with their input columns once probed. */
  operators() {
    // operators on the canvas, plus those an admitted edit replaced (the user may propose a new edit for them)
    const ops = [
      ...this.ws.getAllOperators().filter(o => !this.ws.engineOwned.has(o.operatorID)),
      ...[...this.placed.values()].map(p => p.original),
    ];
    return ops
      .filter(o => o.operatorType === "PythonUDFV2")
      .filter(o => !/^def region_output\(/m.test(String(o.operatorProperties.code ?? "")))
      .map(o => ({
        operatorId: o.operatorID,
        name: o.customDisplayName ?? o.operatorID,
        columns: this.profiles.get(o.operatorID)?.columns ?? this.upstreamColumns(o.operatorID),
        hasRegionOutput: true,
      }));
  }

  private upstreamColumns(operatorId: string): string[] {
    // before a probe: the columns the upstream operator declares (a Python source's columns, a UDF's output columns)
    const link = this.ws.getLinksConnectedToOperator(operatorId).find(l => l.target.operatorID === operatorId);
    const up = link && this.ws.getOperator(link.source.operatorID);
    const attrs = up?.operatorProperties.columns ?? up?.operatorProperties.outputColumns ?? [];
    return (attrs as any[]).map(a => a?.attributeName).filter(Boolean);
  }

  private note(rec: EditRecord, what: string, tone: EditRecord["ledger"][number]["tone"] = "info", detail?: string) {
    rec.ledger.push({ at: Math.round((Date.now() - this.t0) / 100) / 10, what, detail, tone });
    this.hooks.onChange?.();
  }

  propose(operatorId: string, edit: Edit, proposer: "agent" | "user"): EditRecord {
    const op = this.ws.getOperator(operatorId) ?? this.placed.get(operatorId)?.original;
    const rec: EditRecord = {
      id: `e${++this.seq}`,
      operatorId,
      operatorName: op?.customDisplayName ?? operatorId,
      edit,
      declarationErrors: op ? [] : [`${operatorId} is not an operator on the canvas`],
      status: op ? "proposed" : "declined",
      ledger: [],
      proposer,
    };
    // a try that follows a dropped one on the same operator answers it
    const before = [...this.edits].reverse().find(e => e.operatorId === operatorId);
    // while the engine waits for the user's answer about this operator, the agent may not go around the question
    if (proposer === "agent" && before?.status === "waiting-for-user" && !before.question?.answer) {
      rec.status = "declined";
      rec.declarationErrors = [
        `the engine is waiting for the user's answer about ${rec.operatorName} ("${before.question?.text}"); wait for it`,
      ];
    }
    if (before && (before.status === "rejected" || before.status === "waiting-for-user")) rec.answers = before.id;
    this.edits.push(rec);
    this.note(rec, `${proposer === "agent" ? "The agent" : "You"} proposed ${edit.kind}`, "info", describe(edit));
    return rec;
  }

  get(editId: string): EditRecord | undefined {
    return this.edits.find(e => e.id === editId);
  }

  /** Answers the engine's question and continues the edit. */
  async answer(questionId: string, answer: string, abortSignal?: AbortSignal): Promise<EditRecord | undefined> {
    const rec = this.edits.find(e => e.question?.id === questionId);
    if (!rec || !rec.question) return undefined;
    rec.question.answer = answer;
    this.note(rec, `You answered: ${rec.question.options.find(o => o.id === answer)?.label ?? answer}`);
    if (answer === "keep" || answer === "cancel") {
      rec.status = "rolled-back";
      this.restore(rec.operatorId);
      this.note(rec, "The operator stays as written, on-prem", "good");
      return rec;
    }
    return this.run(rec.id, abortSignal, rec.question.reason);
  }

  /** Runs an edit to its verdict. `approved` skips the question the user already answered. */
  async run(
    editId: string,
    abortSignal?: AbortSignal,
    approved?: UserQuestion["reason"]
  ): Promise<EditRecord | undefined> {
    const rec = this.get(editId);
    if (!rec) return undefined;
    if (rec.status === "declined") return rec;
    const config = this.getConfig();
    if (!config) {
      rec.status = "declined";
      rec.declarationErrors = ["no computing unit is connected, so the engine cannot run anything"];
      this.note(rec, "Not run: no computing unit", "bad");
      return rec;
    }
    this.restore(rec.operatorId);
    const op = this.ws.getOperator(rec.operatorId);
    if (!op || op.operatorType !== "PythonUDFV2") {
      rec.status = "declined";
      rec.declarationErrors = [`${rec.operatorId} is not a Python operator on the canvas`];
      this.note(rec, "Declined", "bad", rec.declarationErrors[0]);
      return rec;
    }
    const userCode = String(op.operatorProperties.code ?? "");
    const inLinks = this.ws
      .getLinksConnectedToOperator(op.operatorID)
      .filter(l => l.target.operatorID === op.operatorID);
    const consumerId = consumerOf(this.ws, op.operatorID);
    const problems: string[] = [];
    if (inLinks.length !== 1) problems.push(`${rec.operatorName} must have exactly one input link`);
    if (!consumerId)
      problems.push(
        `no operator downstream of ${rec.operatorName} defines region_output(rows), the result the check compares`
      );
    if (op.operatorProperties.retainInputColumns)
      problems.push(`${rec.operatorName} retains its input columns; the prototype supports operators that do not`);
    if (problems.length) {
      rec.status = "declined";
      rec.declarationErrors = problems;
      this.note(rec, "Declined", "bad", problems.join("; "));
      return rec;
    }

    // 1. the probe
    let profile = this.profiles.get(op.operatorID);
    if (!profile || !existsSync(prefixPath(op.operatorID))) {
      this.note(rec, "Probing the operator on its input edge");
      const p = await this.probe(config, op, inLinks[0], abortSignal);
      if (typeof p === "string") {
        rec.status = "declined";
        rec.declarationErrors = [p];
        this.note(rec, "The probe failed", "bad", p);
        return rec;
      }
      profile = p;
      this.profiles.set(op.operatorID, p);
      this.note(
        rec,
        `Probed: ${p.rows} rows, ${(p.secondsPerRow * 1000).toFixed(2)} ms per row`,
        "info",
        `key-like columns: ${
          Object.entries(p.duplicateRate)
            .filter(([, r]) => r > 0 && r < 0.5)
            .map(([c, r]) => `${c} (${(r * 100).toFixed(1)}% of rows repeat)`)
            .join(", ") || "none"
        }`
      );
    }

    // 2. the declarations
    rec.declarationErrors = checkDeclarations(rec.edit, userCode, profile.columns);
    if (rec.declarationErrors.length) {
      rec.status = "declined";
      if (rec.proposer === "agent") this.failures[rec.edit.kind]++;
      this.note(rec, "Declined: a declaration does not hold", "bad", rec.declarationErrors.join("; "));
      return rec;
    }
    this.note(rec, "Declarations hold", "good");
    if (rec.edit.kind === "keep") {
      rec.status = "admitted";
      this.note(rec, "The operator stays as written, on-prem", "good");
      return rec;
    }

    // 3. a cut's front part, measured: what it sends over the uplink is priced from what it emits, not guessed
    let columnBytes = profile.columnBytes;
    if (rec.edit.kind === "cut") {
      this.note(rec, `Measuring the front part on ${FRONT_ROWS.toLocaleString("en-US")} input rows`);
      const m = await this.frontProbe(config, op.operatorID, rec.edit.frontCode, abortSignal);
      const missing = typeof m === "string" ? [] : rec.edit.passes.filter(c => !(c in m.columnBytes));
      if (typeof m === "string" || missing.length) {
        rec.status = "declined";
        rec.declarationErrors = [
          typeof m === "string"
            ? `the front part failed on ${FRONT_ROWS} input rows: ${m}`
            : `the front part does not emit ${missing.join(", ")}, which the edit declares it passes`,
        ];
        if (rec.proposer === "agent") this.failures.cut++;
        this.note(rec, "Declined: the front part", "bad", rec.declarationErrors[0]);
        return rec;
      }
      columnBytes = { ...profile.columnBytes, ...m.columnBytes };
      const sent = rec.edit.passes.reduce((s, c) => s + (m.columnBytes[c] ?? 0), 0);
      const input = profile.bytes / Math.max(1, profile.rows);
      rec.frontBytesPerRow = sent;
      this.note(
        rec,
        `Measured: the front part sends ${kb(sent)} per row (the input edge carries ${kb(input)})`,
        sent > 4 * input ? "bad" : "info",
        rec.edit.passes.map(c => `${c} ${kb(m.columnBytes[c])}`).join(", ") +
          `; measured on ${FRONT_ROWS} rows, so a column built from the whole input can be larger at full scale`
      );
    }

    // 4. the plan, for the input at full scale
    const scaled: OperatorProfile = {
      ...profile,
      rows: profile.rows * this.terms.scale,
      bytes: profile.bytes * this.terms.scale,
      columnBytes,
    };
    const declaredKey = rec.edit.kind === "parallelize" ? rec.edit.key : [];
    rec.sample = planSample(scaled, declaredKey, checkBudgetRows(scaled, this.terms));
    const risk = Math.min(0.9, 0.1 + 0.25 * this.failures[rec.edit.kind]);
    rec.plan = plan(
      rec.edit,
      scaled,
      { ...this.terms, rejectRisk: risk },
      this.catalog,
      undefined,
      rec.sample.budgetRows
    );
    rec.status = "planned";
    const c = rec.plan.chosen;
    this.note(
      rec,
      c
        ? `Planned: ${c.note}, ${fmt(c.seconds)} if admitted, ${fmt(c.secondsIfRejected)} if rejected, $${c.dollars.toFixed(2)}`
        : "No plan fits",
      c ? "info" : "bad",
      `check sample: ${rec.sample.mode === "complete" ? "every row of every duplicated" : `a salted 1/${rec.sample.keyRate} of the duplicated`} ${rec.sample.keys.join(", ") || "(none)"} keys, plus 1 row in ${rec.sample.remainderRate}`
    );

    // 5. ask instead of guessing
    const ask = (q: Omit<UserQuestion, "id">) => {
      rec.question = { id: `${rec.id}-q${rec.ledger.length}`, ...q };
      rec.status = "waiting-for-user";
      this.note(rec, "Asking you", "held", q.text);
      return rec;
    };
    if (approved !== "repeated-failures" && rec.proposer === "agent" && this.failures[rec.edit.kind] >= 2)
      return ask({
        reason: "repeated-failures",
        text: `The check rejected ${this.failures[rec.edit.kind]} of the agent's ${rec.edit.kind} edits already. Let it try this one, or keep the operator as written?`,
        options: [
          { id: "run", label: "Let it try" },
          { id: "keep", label: "Keep as written" },
        ],
      });
    if (approved !== "no-plan-fits" && approved !== "repeated-failures" && !c)
      return ask({
        reason: "no-plan-fits",
        text: `${rec.plan.noPlanFits!.charAt(0).toUpperCase()}${rec.plan.noPlanFits!.slice(1)}. Run the edit anyway, or keep the operator as written?`,
        options: [
          { id: "run", label: "Run anyway" },
          { id: "keep", label: "Keep as written" },
        ],
      });
    if (!approved && rec.sample.mode === "budgeted")
      return ask({
        reason: "statistical-only",
        text:
          `Duplicates are dense, so the check can keep only 1 in ${rec.sample.keyRate} duplicated keys. An edit that breaks ` +
          `${rec.sample.missBound!.brokenKeys} keys escapes it with chance ${(rec.sample.missBound!.probability * 100).toFixed(1)}%. Run with that bound?`,
        options: [
          { id: "run", label: "Run with the bound" },
          { id: "keep", label: "Keep as written" },
        ],
      });
    if (c?.edit === "keep" && !approved) {
      rec.status = "rolled-back";
      this.note(rec, "Not needed: the operator as written already meets the deadline", "good");
      return rec;
    }

    // 5. compile and place
    const chosen = c ?? rec.plan.considered.filter(p => p.edit !== "keep").sort((a, b) => a.seconds - b.seconds)[0];
    const maxVcpus = Math.max(...this.catalog.map(i => i.vcpus), 1);
    const workers = Math.max(1, Math.min(chosen?.workers ?? 4, this.terms.useSites ? maxVcpus : 4));
    let site: string | undefined;
    if (this.terms.useSites && chosen?.instance) {
      const endpoint = executionEndpointFor(config);
      const menu = await fetchExecutionSiteMenu(endpoint, config.userToken).catch(() => undefined);
      // the catalog names sites by instance type: rent exactly the machine the planner priced, if the site offers it
      if (menu?.sites.some(x => x.name === chosen.instance)) site = chosen.instance;
      let got: { site?: string; error?: string } | undefined;
      if (!site) {
        got = await resolveExecutionSite(endpoint, config.userToken, {
          memoryGib: 7.999,
          vcpus: workers,
          architecture: "x86_64",
        }).catch(e => ({ error: String(e) }));
        site = got?.site;
      }
      if (!site) {
        this.note(rec, "No machine could be rented; the operator stays as written", "bad", got?.error);
        rec.status = "rolled-back";
        return rec;
      }
      const info = menu?.sites.find(x => x.name === site);
      rec.site = {
        name: site,
        description: info?.description ?? site,
        pricePerHour: info?.pricePerHourUsd ?? this.catalog.find(i => i.name === chosen.instance)?.pricePerHour ?? 0,
        vcpus: workers,
        rentedAt: Date.now() - this.t0,
      };
      this.note(rec, `Renting a ${site} (${rec.site.description}) for the candidate's ${workers} workers`, "info");
    }
    const compiled = compileEdit({
      edit: rec.edit as Exclude<Edit, { kind: "keep" }>,
      userCode,
      regionOutputCode: String(this.ws.getOperator(consumerId!)!.operatorProperties.code ?? ""),
      sample: { ...rec.sample, remainderRate: Math.max(1, Math.round(profile.rows / 2000)) },
      workers,
      salt: Math.random().toString(36).slice(2),
      outputColumns: (op.operatorProperties.outputColumns ?? []).map((x: any) => x.attributeName),
      spareCores: profile.spareCores,
    });
    const ids = this.place(op, inLinks[0], compiled, site);
    rec.placedIds = {
      sender: ids.sender,
      front: ids.front,
      candidate: ids.cand,
      check: ids.check,
      gate: ids.gate,
      consumer: consumerId!,
      source: inLinks[0].source.operatorID,
      uplink: ids.uplink,
    };
    this.note(
      rec,
      `Compiled: sender, ${compiled.workers} candidate worker${compiled.workers > 1 ? "s" : ""} ${compiled.partitionKey.length ? `routed by ${compiled.partitionKey.join(", ")}` : "dealt round-robin"}, check, gate`,
      "info",
      site ? `candidate on ${site}` : "rehearsal: the candidate's workers run on the computing unit"
    );

    // 6. run: the candidate's output is held at the gate while the check runs
    rec.status = "running";
    this.note(rec, "Running: the candidate's output is held at the gate", "held");
    const exec = this.hooks.execute ?? executeWorkflowCancellable;
    const release = await getWorkflowMutex(config.workflowId).acquire();
    rec.runStartedAt = Date.now() - this.t0;
    this.hooks.onChange?.();
    let result;
    try {
      result = await exec(
        { ...config, executionTimeoutMs: RUN_TIMEOUT_MS, maxOperatorResultCellCharLimit: 4000 },
        buildLogicalPlan(this.ws, [consumerId!, ids.check]),
        this.ws.getSettings(),
        {
          abortSignal,
          executionName: `checked-offload-${rec.id}`,
          // the browser hears nothing from a background run, so the view carries its progress
          onProgress: p => {
            rec.progress = p;
            this.hooks.onChange?.();
          },
        }
      );
    } finally {
      release();
    }
    rec.verdictAt = Date.now() - this.t0;
    // a run the user stopped is not a verdict: say so, count no failure against the agent, and put the operator back
    const early = earlyVerdict(result, ids.check);
    if (
      abortSignal?.aborted ||
      (!early && (result.state === WorkflowExecutionState.KILLED || result.state === WorkflowExecutionState.TERMINATED))
    ) {
      rec.status = "stopped";
      this.note(rec, "Stopped by you: the gate released nothing", "bad");
      this.restore(op.operatorID);
      this.note(rec, "Rolled back: the operator as written is back on the canvas");
      return rec;
    }
    const row = resultRecords(result, ids.check)[0];
    rec.check = row
      ? toCheck(row)
      : early
        ? early
        : { ...emptyCheck(), verdict: "error", error: errorTail(failureText(result, 4000)) };
    const pass = rec.check.verdict === "pass";
    const w = rec.check.witness;
    this.note(
      rec,
      pass
        ? `Check passed: ${rec.check.outputsCompared} outputs agree on ${rec.check.sampledRows} sampled rows`
        : rec.check.verdict === "error"
          ? "The candidate failed on the check sample"
          : w?.changed
            ? `Check failed: the rented run's output differs from its code on ${w.changed} of ${w.rows} witness rows`
            : `Check failed: ${rec.check.outputsChanged} of ${rec.check.outputsCompared} outputs differ`,
      pass ? "good" : "bad",
      rec.check.error || [...rec.check.examples, ...(w?.examples ?? [])].join("; ") || undefined
    );
    if (rec.check.stoppedEarly)
      this.note(
        rec,
        "The check stopped the run as soon as the sample was in, so the rented machines did not finish",
        "bad"
      );
    if (pass && w)
      this.note(
        rec,
        w.rows
          ? `Witnesses: the rented run's output matched its code on all ${w.rows} witness rows`
          : w.mode === "stateful"
            ? "Witnesses: the rewrite's output for a row depends on earlier rows, so no row-by-row witness was possible"
            : "Witnesses: the rewrite yields its rows only at the end, so no row-by-row witness was possible",
        w.rows ? "good" : undefined
      );
    if (pass) {
      const out = resultRecords(result, consumerId!);
      rec.released = { by: "candidate", rows: out.length, preview: out.slice(0, 8) };
      rec.status = "admitted";
      this.note(
        rec,
        `Released: the gate passed the candidate's result to ${this.ws.getOperator(consumerId!)?.customDisplayName ?? consumerId}`,
        "good"
      );
      return rec;
    }

    // 7. rejected: drop the held output and put the operator back. The operator as written runs only when the user
    // asks for it (runAsWritten), so the agent can try a corrected edit first without a slow on-prem run in between.
    if (rec.proposer === "agent") this.failures[rec.edit.kind]++;
    rec.status = "rejected";
    this.note(rec, "Dropped: the gate never released the candidate's output; nothing reached you", "bad");
    this.restore(op.operatorID);
    this.note(rec, "Rolled back: the operator as written is back on the canvas");
    return rec;
  }

  /** Runs the operator as written, on-prem, and records its result as this edit's fallback. */
  async runAsWritten(editId: string, abortSignal?: AbortSignal): Promise<EditRecord | undefined> {
    const rec = this.get(editId);
    const config = this.getConfig();
    if (!rec || !config) return rec;
    this.restore(rec.operatorId);
    const consumerId = this.ws
      .getLinksConnectedToOperator(rec.operatorId)
      .find(l => l.source.operatorID === rec.operatorId)?.target.operatorID;
    if (!consumerId) return rec;
    this.note(rec, "Running the operator as written on the computing unit");
    const exec = this.hooks.execute ?? executeWorkflowCancellable;
    const release = await getWorkflowMutex(config.workflowId).acquire();
    try {
      const r2 = await exec(
        { ...config, executionTimeoutMs: RUN_TIMEOUT_MS },
        buildLogicalPlan(this.ws, [consumerId]),
        this.ws.getSettings(),
        { abortSignal, executionName: `checked-offload-${rec.id}-as-written` }
      );
      const out = resultRecords(r2, consumerId);
      rec.released = { by: "fallback", rows: out.length, preview: out.slice(0, 8) };
      this.note(
        rec,
        out.length ? "The operator as written produced the result" : "The run of the operator as written failed",
        out.length ? "good" : "bad",
        out.length ? undefined : failureText(r2, 400)
      );
    } finally {
      release();
      this.hooks.onChange?.();
    }
    return rec;
  }

  /** Puts the operator as written back where an earlier edit replaced it. */
  restore(operatorId: string) {
    const rec = this.placed.get(operatorId);
    if (!rec) return;
    for (const id of rec.added) {
      this.ws.engineOwned.delete(id);
      this.ws.deleteOperator(id);
      this.ws.setOperatorSite(id, null);
    }
    if (!this.ws.getOperator(operatorId)) this.ws.addOperator(rec.original, rec.pos);
    const have = new Set(this.ws.getAllLinks().map(l => l.linkID));
    for (const l of rec.links) if (!have.has(l.linkID)) this.ws.addLink(l);
    for (const m of rec.moved) if (this.ws.getOperator(m.id)) this.ws.updateOperatorPosition(m.id, m.pos);
    this.placed.delete(operatorId);
    this.canvasVersion++;
  }

  private place(op: OperatorPredicate, inLink: OperatorLink, c: ReturnType<typeof compileEdit>, site?: string) {
    const ws = this.ws;
    const links = ws.getLinksConnectedToOperator(op.operatorID);
    const outLinks = links.filter(l => l.source.operatorID === op.operatorID);
    const pos = ws.getOperatorPosition(op.operatorID) ?? { x: 400, y: 200 };
    const rec: Placed = { original: op, links, pos, added: [], moved: [] };
    this.placed.set(op.operatorID, rec);
    ws.deleteOperator(op.operatorID);
    const name = op.customDisplayName ?? op.operatorID;
    // one column per placed operator on the operator's row, the check below; what consumes the operator's result
    // moves right to make room, and moves back on restore
    const COL = 205;
    const x0 = pos.x - 60;
    const cols = { sender: x0, front: x0 + COL, cand: x0 + (c.front ? 2 : 1) * COL };
    const gateX = cols.cand + COL;
    const shift = gateX + COL - (pos.x + 260);
    const downstream = new Set<string>();
    const walk = (id: string) => {
      for (const l of ws.getLinksConnectedToOperator(id))
        if (l.source.operatorID === id && !downstream.has(l.target.operatorID)) {
          downstream.add(l.target.operatorID);
          walk(l.target.operatorID);
        }
    };
    for (const l of outLinks) {
      downstream.add(l.target.operatorID);
      walk(l.target.operatorID);
    }
    if (shift > 0)
      for (const id of downstream) {
        const p = ws.getOperatorPosition(id);
        if (!p) continue;
        rec.moved.push({ id, pos: p });
        ws.updateOperatorPosition(id, { x: p.x + shift, y: p.y });
      }
    const add = (
      suffix: string,
      label: string,
      code: string,
      cols: any[],
      workers: number,
      at: { x: number; y: number },
      ports: PortDescription[],
      retain = false,
      onSite?: string
    ) => {
      const id = `${op.operatorID}-co-${suffix}`;
      ws.addOperator(
        {
          ...op,
          operatorID: id,
          customDisplayName: label,
          operatorProperties: {
            ...op.operatorProperties,
            defaultEnv: op.operatorProperties.defaultEnv ?? true,
            code,
            workers,
            retainInputColumns: retain,
            outputColumns: cols,
          },
          inputPorts: ports,
          viewResult: false,
        },
        at
      );
      rec.added.push(id);
      ws.engineOwned.add(id);
      if (onSite) ws.setOperatorSite(id, onSite);
      return id;
    };
    const link = (from: string, fromPort: string, to: string, toPort: string) => {
      const linkID = ws.generateLinkId();
      ws.addLink({
        linkID,
        source: { operatorID: from, portID: fromPort },
        target: { operatorID: to, portID: toPort },
      });
      return linkID;
    };
    const none = { type: "none" as const };
    const opCols = op.operatorProperties.outputColumns ?? [];
    const sender = add(
      "sender",
      "Send rows",
      c.sender,
      columns([
        [CO_ROLE, "string"],
        [CO_POS, "long"],
      ]),
      1,
      { x: cols.sender, y: pos.y },
      [inPort(0, "", none)],
      true
    );
    link(inLink.source.operatorID, inLink.source.portID, sender, "input-0");
    let feed = sender;
    if (c.front) {
      // the passed columns' types are not known here; the prototype passes them as strings
      feed = add(
        "front",
        `${name}, part 1`,
        c.front,
        columns([...c.passes.map(p => [p, "string"] as [string, string]), [CO_ROLE, "string"], [CO_POS, "long"]]),
        1,
        { x: cols.front, y: pos.y },
        [inPort(0, "", none)]
      );
      link(sender, "output-0", feed, "input-0");
    }
    const partition = c.partitionKey.length ? { type: "hash" as const, hashAttributeNames: c.partitionKey } : none;
    const cand = add(
      "candidate",
      c.front ? `${name}, part 2` : name,
      c.candidate,
      columns([
        ...opCols.map((x: any) => [x.attributeName, x.attributeType] as [string, string]),
        [CO_ROLE, "string"],
        [CO_POS, "long"],
        [CO_WITNESS, "string"],
      ]),
      c.workers,
      { x: cols.cand, y: pos.y },
      [inPort(0, "", partition)],
      false,
      site
    );
    const uplink = link(feed, "output-0", cand, "input-0");
    const check = add(
      "check",
      "Check",
      c.check,
      columns(CHECK_COLUMNS),
      1,
      { x: cols.cand + COL / 2, y: pos.y + 150 },
      [inPort(0, "", none), inPort(1, "", none)]
    );
    link(sender, "output-0", check, "input-0");
    link(cand, "output-0", check, "input-1");
    const gate = add("gate", "Gate", c.gate, opCols, 1, { x: gateX, y: pos.y }, [
      inPort(0, "", none),
      inPort(1, "", none),
    ]);
    link(check, "output-0", gate, "input-0");
    link(cand, "output-0", gate, "input-1");
    for (const l of outLinks) link(gate, "output-0", l.target.operatorID, l.target.portID);
    this.canvasVersion++;
    return { sender, front: c.front ? feed : undefined, cand, check, gate, uplink };
  }

  /** Runs a cut's front part on the input prefix the probe kept, on-prem, and returns what it emits per row. */
  private async frontProbe(
    config: ExecutionConfig,
    operatorId: string,
    frontCode: string,
    abortSignal?: AbortSignal
  ): Promise<FrontMeasure | string> {
    const id = `${operatorId}-co-front-probe`;
    const lp = {
      operators: [
        {
          operatorID: id,
          operatorType: "PythonUDFSourceV2",
          code: fill(FRONT_PROBE, { PREFIX_PATH: prefixPath(operatorId), FRONT: frontCode }),
          workers: 1,
          columns: columns(FRONT_PROBE_COLUMNS),
        },
      ],
      links: [],
      opsToViewResult: [id],
    };
    const exec = this.hooks.execute ?? executeWorkflowCancellable;
    const release = await getWorkflowMutex(config.workflowId).acquire();
    try {
      const r = await exec(
        { ...config, executionTimeoutMs: RUN_TIMEOUT_MS, maxOperatorResultCellCharLimit: 4000 },
        lp as any,
        { ...this.ws.getSettings(), operatorSites: {}, operatorRequirements: {} } as any,
        { abortSignal, executionName: "checked-offload-front-probe" }
      );
      const row = resultRecords(r, id)[0];
      if (!row) return failureText(r, 800);
      if (String(row.error ?? "")) return String(row.error);
      return {
        columnBytes: JSON.parse(String(row.colbytes)),
        secondsPerRow: Number(row.seconds) / Math.max(1, Number(row.rows_in)),
      };
    } finally {
      release();
    }
  }

  private async probe(
    config: ExecutionConfig,
    op: OperatorPredicate,
    inLink: OperatorLink,
    abortSignal?: AbortSignal
  ): Promise<OperatorProfile | string> {
    const src = inLink.source;
    const base = buildLogicalPlan(this.ws, [src.operatorID]);
    const id = `${op.operatorID}-co-probe`;
    const fromPort = Math.max(
      0,
      this.ws.getOperator(src.operatorID)?.outputPorts.findIndex(p => p.portID === src.portID) ?? 0
    );
    const lp = {
      ...base,
      operators: [
        ...base.operators,
        {
          operatorID: id,
          operatorType: "PythonUDFV2",
          code: fill(PROFILE, {
            USER: String(op.operatorProperties.code ?? ""),
            PREFIX: 50000,
            K1: 50,
            K2: 400,
            PREFIX_PATH: prefixPath(op.operatorID),
            FRONT_ROWS,
          }),
          workers: 1,
          defaultEnv: true,
          retainInputColumns: false,
          outputColumns: columns(PROFILE_COLUMNS),
          inputPorts: [inPort(0, "", { type: "none" })],
        },
      ],
      links: [
        ...base.links,
        {
          fromOpId: src.operatorID,
          fromPortId: { id: fromPort, internal: false },
          toOpId: id,
          toPortId: { id: 0, internal: false },
        },
      ],
      opsToViewResult: [id],
    };
    const exec = this.hooks.execute ?? executeWorkflowCancellable;
    const release = await getWorkflowMutex(config.workflowId).acquire();
    try {
      const r = await exec(
        { ...config, executionTimeoutMs: RUN_TIMEOUT_MS, maxOperatorResultCellCharLimit: 4000 },
        lp as any,
        { ...this.ws.getSettings(), operatorSites: {}, operatorRequirements: {} } as any,
        { abortSignal, executionName: "checked-offload-probe" }
      );
      const row = resultRecords(r, id)[0];
      if (!row) return failureText(r, 800);
      const k1 = Number(row.k1),
        k2 = Number(row.k2),
        t1 = Number(row.t1),
        t2 = Number(row.t2);
      const perRow = Math.max(1e-7, (t2 - t1) / Math.max(1, k2 - k1));
      const cpus = Number(row.cpus) || 1;
      return {
        columns: JSON.parse(String(row.columns)),
        rows: Number(row.rows),
        bytes: Number(row.bytes),
        secondsPerRow: perRow,
        fixedSeconds: Math.max(0, t1 - perRow * k1),
        onPremCores: cpus,
        spareCores: Math.max(1, cpus - 1),
        duplicateRate: JSON.parse(String(row.dup)),
        columnBytes: JSON.parse(String(row.colbytes)),
      };
    } finally {
      release();
    }
  }
}

export interface FrontMeasure {
  columnBytes: Record<string, number>;
  secondsPerRow: number;
}

const fmt = (s: number) => (s >= 90 ? `${Math.round(s / 60)} min` : `${Math.round(s)} s`);

export function describe(e: Edit): string {
  switch (e.kind) {
    case "keep":
      return "run the operator as written, on-prem";
    case "move":
      return `run ${e.code ? "a rewrite" : "the operator as written"} on rented machines; environment: ${e.environment.join(", ") || "none declared"}`;
    case "parallelize":
      return `run ${e.code ? "a rewrite" : "the operator as written"} on many workers; key: ${e.key.join(", ") || "none (rows independent)"}; ordered: ${e.ordered ? "yes" : "no"}`;
    case "cut":
      return `front part on-prem, back part on rented machines; passes: ${e.passes.join(", ")}`;
  }
}

function emptyCheck(): CheckResult {
  return {
    verdict: "error",
    sampledRows: 0,
    ofRows: 0,
    duplicatedKeys: 0,
    lostFirstCopies: 0,
    outputsCompared: 0,
    outputsChanged: 0,
    examples: [],
    orderSensitive: false,
    seconds: 0,
  };
}

/**
 * The end of an error: for a Python traceback, the frames nearest the error and the exception line, so the agent and
 * the user see what went wrong without the engine's own frames.
 */
export function errorTail(text: string): string {
  if (!text.includes("Traceback")) return text.slice(0, 800);
  const lines = text
    .slice(text.lastIndexOf("Traceback"))
    .split("\n")
    .map(l => l.trimEnd())
    .filter(Boolean);
  return lines.slice(-4).join("\n").slice(0, 800);
}

/**
 * The check stops the run when the sample fails, by raising an error that carries its verdict as JSON after
 * "CO_VERDICT ". Returns that verdict, or undefined if the run did not end that way.
 */
export function earlyVerdict(result: WorkflowExecutionSummary, checkId: string): CheckResult | undefined {
  const texts = [
    ...(result.operators[checkId]?.errorMessages ?? []).flatMap(e => [e.message, (e as any).details]),
    ...(result.errors ?? []).flatMap(e => [e.message, (e as any).details]),
  ].filter((t): t is string => typeof t === "string");
  for (const t of texts) {
    const at = t.lastIndexOf("CO_VERDICT ");
    if (at < 0) continue;
    const rest = t.slice(at + "CO_VERDICT ".length);
    for (let end = rest.indexOf("}"); end >= 0; end = rest.indexOf("}", end + 1)) {
      // (the verdict also appears in the traceback's source line; the raised one is the last occurrence)
      try {
        const v = JSON.parse(rest.slice(0, end + 1));
        return {
          ...toCheck({
            ...v,
            ex0: v.examples?.[0],
            ex1: v.examples?.[1],
            ex2: v.examples?.[2],
            ex3: v.examples?.[3],
            ex4: v.examples?.[4],
          }),
          stoppedEarly: true,
        };
      } catch {
        // not yet the whole object
      }
    }
  }
  return undefined;
}

function toCheck(r: Record<string, unknown>): CheckResult {
  const lines = (x: unknown) =>
    String(x ?? "")
      .split("\n")
      .filter(Boolean);
  return {
    verdict: (String(r.verdict) as CheckResult["verdict"]) ?? "error",
    sampledRows: Number(r.sampled_rows),
    ofRows: Number(r.of_rows),
    duplicatedKeys: Number(r.duplicated_keys),
    lostFirstCopies: Number(r.lost_first_copies),
    outputsCompared: Number(r.outputs_compared),
    outputsChanged: Number(r.outputs_changed),
    examples: [0, 1, 2, 3, 4].map(i => String(r[`ex${i}`] ?? "")).filter(Boolean),
    orderSensitive: r.order_sensitive === "yes",
    error: String(r.error ?? "") || undefined,
    seconds: Number(r.seconds),
    trickle: Number(r.trickle_keys)
      ? {
          keys: Number(r.trickle_keys),
          changed: Number(r.trickle_changed),
          examples: [0, 1, 2].map(i => String(r[`tex${i}`] ?? "")).filter(Boolean),
        }
      : undefined,
    witness:
      r.witness_rows === undefined
        ? undefined
        : {
            rows: Number(r.witness_rows),
            changed: Number(r.witness_changed),
            endRows: Number(r.witness_end),
            mode: String(r.witness_mode ?? "") as "row" | "stateful" | "",
            examples: [0, 1, 2].map(i => String(r[`wex${i}`] ?? "")).filter(Boolean),
          },
  };
}
