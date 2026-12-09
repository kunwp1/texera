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

import { Component, ElementRef, Input, OnChanges, OnDestroy, SimpleChanges } from "@angular/core";
import { FormsModule } from "@angular/forms";
import { Subscription } from "rxjs";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { NzOptionComponent, NzSelectComponent } from "ng-zorro-antd/select";
import { CheckedOffloadService } from "../../../service/agent/checked-offload.service";
import {
  CheckedOffloadOperator,
  CheckedOffloadView,
  Edit,
  EditKind,
  EditRecord,
  EditStatus,
  LedgerEvent,
  PlanTerms,
  PricedPlan,
} from "../../../service/agent/checked-offload-types";

/** Outcome tone of a rail node: pine passed, brick failed, amber held, rule pending. */
export type StageTone = "passed" | "failed" | "held" | "pending";

/** What the gate shows for the selected edit. */
export type GateState = "pending" | "held" | "released" | "dropped";

export interface Declaration {
  label: string;
  value: string;
}

export interface PlanSegmentMark {
  label: string;
  cls: string;
  x: number;
  width: number;
  seconds: number;
}

export interface PlanBar {
  segments: PlanSegmentMark[];
  rejected: PlanSegmentMark[];
  deadlineX: number;
  deadlineSeconds: number;
}

export interface KeyTick {
  x: number;
  tall: boolean;
  changed: boolean;
}

export interface KeyStrip {
  ticks: KeyTick[];
  width: number;
  /** keys one tick stands for (1 = one tick per key) */
  keysPerTick: number;
}

export const EDIT_KINDS: { kind: EditKind; label: string }[] = [
  { kind: "keep", label: "Keep" },
  { kind: "move", label: "Move" },
  { kind: "parallelize", label: "Parallelize" },
  { kind: "cut", label: "Cut" },
];

/** At most this many ticks in the key strip; above it, one tick stands for several keys. */
const MAX_TICKS = 120;

/** 32-bit FNV-1a hash, for deterministic tick positions. */
function hashString(s: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

/** mulberry32: a small seeded PRNG. */
function seededRandom(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Prototype (research): Checked Offload. One vertical ledger for the selected edit of a slow operator: what was
 * proposed, whether its declarations hold, the priced plan, the check sample, and the gate that holds, releases or
 * drops the candidate's output.
 */
@UntilDestroy()
@Component({
  selector: "texera-checked-offload-panel",
  templateUrl: "checked-offload-panel.component.html",
  styleUrls: ["checked-offload-panel.component.scss"],
  imports: [FormsModule, NzSelectComponent, NzOptionComponent],
})
export class CheckedOffloadPanelComponent implements OnChanges, OnDestroy {
  @Input() agentId!: string;

  readonly editKinds = EDIT_KINDS;

  view?: CheckedOffloadView;
  loadError?: string;

  /** the edit the ledger shows; follows the newest edit until the user picks one */
  selectedEditId?: string;
  private pinned = false;

  // Propose form
  proposeKind?: EditKind;
  operators: CheckedOffloadOperator[] = [];
  operatorsError?: string;
  form = CheckedOffloadPanelComponent.emptyForm();
  submitting = false;
  submitError?: string;

  // Terms
  deadlineMinutes?: number;
  budgetDollars?: number;
  scale?: number;
  useSites = true;
  private editingTerms = false;
  termsError?: string;

  showConsidered = false;
  answeringQuestion?: string;
  answerError?: string;

  private watchSub?: Subscription;
  private planCache = new Map<string, PlanBar>();
  private stripCache = new Map<string, KeyStrip>();

  constructor(
    private service: CheckedOffloadService,
    private host: ElementRef<HTMLElement>
  ) {}

  private static emptyForm() {
    return {
      operatorId: undefined as string | undefined,
      environment: [] as string[],
      key: [] as string[],
      ordered: false,
      code: "",
      frontCode: "",
      backCode: "",
      passes: [] as string[],
    };
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes["agentId"] && this.agentId) {
      this.view = undefined;
      this.loadError = undefined;
      this.selectedEditId = undefined;
      this.pinned = false;
      this.proposeKind = undefined;
      this.operators = [];
      this.startWatching();
    }
  }

  ngOnDestroy(): void {
    this.watchSub?.unsubscribe();
  }

  private startWatching(): void {
    this.watchSub?.unsubscribe();
    this.watchSub = this.service
      .watch(this.agentId, () => this.isVisible())
      .pipe(untilDestroyed(this))
      .subscribe(poll => {
        if (poll.view) {
          this.applyView(poll.view);
          this.loadError = undefined;
        } else {
          this.loadError = poll.error;
        }
      });
  }

  private isVisible(): boolean {
    return document.visibilityState === "visible" && this.host.nativeElement.offsetParent !== null;
  }

  private applyView(view: CheckedOffloadView): void {
    this.view = view;
    if (!this.editingTerms) {
      this.deadlineMinutes = Math.round((view.terms.deadlineSeconds / 60) * 10) / 10;
      this.budgetDollars = view.terms.budgetDollars;
      this.scale = view.terms.scale ?? 1;
    }
    if (view.terms.useSites !== undefined) {
      this.useSites = view.terms.useSites;
    }
    const ids = view.edits.map(e => e.id);
    if (!this.pinned || !this.selectedEditId || !ids.includes(this.selectedEditId)) {
      this.selectedEditId = ids[ids.length - 1];
      if (this.selectedEditId === undefined) this.pinned = false;
    }
  }

  // ---------------------------------------------------------------- selection

  get selected(): EditRecord | undefined {
    return this.view?.edits.find(e => e.id === this.selectedEditId);
  }

  selectEdit(id: string): void {
    this.selectedEditId = id;
    this.pinned = true;
    this.showConsidered = false;
  }

  get rejectedSoFar(): Declaration[] {
    if (!this.view) return [];
    return EDIT_KINDS.filter(k => (this.view!.failures[k.kind] ?? 0) > 0).map(k => ({
      label: k.label,
      value: String(this.view!.failures[k.kind]),
    }));
  }

  // ---------------------------------------------------------------- propose

  openPropose(kind: EditKind): void {
    if (this.proposeKind === kind) {
      this.proposeKind = undefined;
      return;
    }
    const operatorId = this.form.operatorId ?? this.selected?.operatorId;
    this.form = CheckedOffloadPanelComponent.emptyForm();
    this.form.operatorId = operatorId;
    this.proposeKind = kind;
    this.submitError = undefined;
    this.loadOperators();
  }

  exampleLoaded = false;

  loadExample(): void {
    this.service
      .loadExample(this.agentId)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => {
          this.exampleLoaded = true;
          this.loadOperators();
        },
        error: (err: unknown) => (this.submitError = CheckedOffloadService.describeError(err)),
      });
  }

  cancelPropose(): void {
    this.proposeKind = undefined;
    this.submitError = undefined;
  }

  private loadOperators(): void {
    this.operatorsError = undefined;
    this.service
      .getOperators(this.agentId)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: list => {
          this.operators = list.operators ?? [];
          if (this.form.operatorId && !this.operators.some(o => o.operatorId === this.form.operatorId)) {
            this.form.operatorId = undefined;
          }
          if (!this.form.operatorId && this.operators.length === 1) {
            this.form.operatorId = this.operators[0].operatorId;
          }
        },
        error: (err: unknown) => (this.operatorsError = CheckedOffloadService.describeError(err)),
      });
  }

  get formOperator(): CheckedOffloadOperator | undefined {
    return this.operators.find(o => o.operatorId === this.form.operatorId);
  }

  onOperatorChange(): void {
    this.form.key = [];
    this.form.passes = [];
  }

  get canSubmit(): boolean {
    if (this.submitting || !this.form.operatorId) return false;
    if (this.proposeKind === "cut") return !!this.form.frontCode.trim() && !!this.form.backCode.trim();
    return !!this.proposeKind;
  }

  private buildEdit(): Edit {
    const environment = this.form.environment.map(s => s.trim()).filter(s => s.length > 0);
    const code = this.form.code.trim() ? this.form.code : undefined;
    switch (this.proposeKind) {
      case "move":
        return { kind: "move", environment };
      case "parallelize":
        return { kind: "parallelize", key: [...this.form.key], ordered: this.form.ordered, environment, code };
      case "cut":
        return {
          kind: "cut",
          frontCode: this.form.frontCode,
          backCode: this.form.backCode,
          passes: [...this.form.passes],
          environment,
        };
      default:
        return { kind: "keep" };
    }
  }

  submitPropose(): void {
    if (!this.canSubmit || !this.form.operatorId) return;
    this.submitting = true;
    this.submitError = undefined;
    const agentId = this.agentId;
    this.service
      .proposeEdit(agentId, this.form.operatorId, this.buildEdit())
      .pipe(untilDestroyed(this))
      .subscribe({
        next: record => {
          this.selectEdit(record.id);
          this.mergeRecord(record);
          if (record.status === "declined" || record.declarationErrors?.length) {
            // a declaration does not hold: the engine runs nothing, so there is nothing to start
            this.finishSubmit();
            return;
          }
          this.service
            .runEdit(agentId, record.id)
            .pipe(untilDestroyed(this))
            .subscribe({
              next: ran => {
                this.mergeRecord(ran);
                this.finishSubmit();
              },
              error: (err: unknown) => {
                this.submitError = `The edit was recorded but did not start: ${CheckedOffloadService.describeError(err)}`;
                this.submitting = false;
                this.service.poke(agentId);
              },
            });
        },
        error: (err: unknown) => {
          this.submitError = `The edit was not recorded: ${CheckedOffloadService.describeError(err)}`;
          this.submitting = false;
        },
      });
  }

  private finishSubmit(): void {
    this.submitting = false;
    this.proposeKind = undefined;
    this.service.poke(this.agentId);
  }

  private mergeRecord(record: EditRecord): void {
    if (!this.view) return;
    const edits = [...this.view.edits];
    const i = edits.findIndex(e => e.id === record.id);
    if (i === -1) edits.push(record);
    else edits[i] = record;
    this.view = { ...this.view, edits };
  }

  // ---------------------------------------------------------------- terms

  onTermsFocus(): void {
    this.editingTerms = true;
  }

  onTermsBlur(): void {
    this.editingTerms = false;
  }

  saveDeadline(): void {
    const minutes = Number(this.deadlineMinutes);
    if (!isFinite(minutes) || minutes <= 0) return;
    this.patchTerms({ deadlineSeconds: Math.round(minutes * 60) });
  }

  saveBudget(): void {
    const dollars = Number(this.budgetDollars);
    if (!isFinite(dollars) || dollars < 0) return;
    this.patchTerms({ budgetDollars: dollars });
  }

  saveScale(): void {
    const scale = Number(this.scale);
    if (!isFinite(scale) || scale <= 0) return;
    this.patchTerms({ scale });
  }

  saveUseSites(): void {
    this.patchTerms({ useSites: this.useSites });
  }

  private patchTerms(terms: Partial<PlanTerms>): void {
    this.termsError = undefined;
    this.service
      .updateTerms(this.agentId, terms)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: view => {
          this.editingTerms = false;
          this.applyView(view);
        },
        error: (err: unknown) => (this.termsError = `Terms not saved: ${CheckedOffloadService.describeError(err)}`),
      });
  }

  // ---------------------------------------------------------------- question

  answer(record: EditRecord, optionId: string): void {
    const q = record.question;
    if (!q || q.answer || this.answeringQuestion) return;
    this.answeringQuestion = q.id;
    this.answerError = undefined;
    this.service
      .answerQuestion(this.agentId, q.id, optionId)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: updated => {
          this.answeringQuestion = undefined;
          this.mergeRecord(updated);
          this.service.poke(this.agentId);
        },
        error: (err: unknown) => {
          this.answeringQuestion = undefined;
          this.answerError = `Answer not sent: ${CheckedOffloadService.describeError(err)}`;
        },
      });
  }

  answerLabel(record: EditRecord): string | undefined {
    const q = record.question;
    if (!q?.answer) return undefined;
    return q.options.find(o => o.id === q.answer)?.label ?? q.answer;
  }

  // ---------------------------------------------------------------- proposal stage

  kindLabel(kind: EditKind): string {
    return EDIT_KINDS.find(k => k.kind === kind)?.label ?? kind;
  }

  proposerText(record: EditRecord): string {
    return record.proposer === "user" ? "proposed by you" : "proposed by the agent";
  }

  declarations(record: EditRecord): Declaration[] {
    const e = record.edit;
    const env = (list: string[]) => (list.length ? list.join(", ") : "none declared");
    switch (e.kind) {
      case "keep":
        return [{ label: "Runs", value: "on-prem, as written" }];
      case "move":
        return [
          { label: "Code", value: e.code ? "the agent's rewrite" : "as written" },
          { label: "Environment", value: env(e.environment) },
        ];
      case "parallelize":
        return [
          { label: "Key", value: e.key.length ? e.key.join(", ") : "none (every row is independent)" },
          { label: "Ordered", value: e.ordered ? "yes" : "no" },
          { label: "Code", value: e.code ? "the agent's rewrite" : "as written" },
          { label: "Environment", value: env(e.environment) },
        ];
      case "cut":
        return [
          { label: "Passes", value: e.passes.length ? e.passes.join(", ") : "no columns" },
          { label: "Environment", value: env(e.environment) },
        ];
    }
  }

  codeBlocks(record: EditRecord): Declaration[] {
    const e = record.edit;
    if (e.kind === "cut") {
      return [
        { label: "Front part (on-prem)", value: e.frontCode },
        { label: "Back part (cloud)", value: e.backCode },
      ];
    }
    if ((e.kind === "move" || e.kind === "parallelize") && e.code) {
      return [{ label: "The agent's rewrite", value: e.code }];
    }
    return [];
  }

  // ---------------------------------------------------------------- stage tones

  private static readonly NOT_YET_DECIDED: EditStatus[] = ["proposed"];

  proposalTone(): StageTone {
    return "passed";
  }

  declarationsTone(r: EditRecord): StageTone {
    if (r.declarationErrors?.length || r.status === "declined") return "failed";
    if (CheckedOffloadPanelComponent.NOT_YET_DECIDED.includes(r.status)) return "pending";
    return "passed";
  }

  planTone(r: EditRecord): StageTone {
    if (!r.plan) return "pending";
    if (r.plan.noPlanFits) return r.status === "waiting-for-user" ? "held" : "failed";
    return r.plan.chosen ? "passed" : "pending";
  }

  checkTone(r: EditRecord): StageTone {
    if (r.check) return r.check.verdict === "pass" ? "passed" : "failed";
    return r.status === "running" ? "held" : "pending";
  }

  gateState(r: EditRecord): GateState {
    switch (r.status) {
      case "running":
        return "held";
      case "admitted":
        return "released";
      case "rejected":
      case "rolled-back":
      case "stopped":
        return "dropped";
      default:
        return "pending";
    }
  }

  gateTone(r: EditRecord): StageTone {
    const s = this.gateState(r);
    return s === "released" ? "passed" : s === "dropped" ? "failed" : s === "held" ? "held" : "pending";
  }

  gateWord(r: EditRecord): string {
    switch (this.gateState(r)) {
      case "held":
        return "Held";
      case "released":
        return "Released";
      case "dropped":
        return r.status === "rolled-back" ? "Rolled back" : r.status === "stopped" ? "Stopped" : "Dropped";
      default:
        return r.status === "declined" ? "Not run" : "Waiting";
    }
  }

  gateNote(r: EditRecord): string {
    switch (this.gateState(r)) {
      case "held":
        return "The candidate's output waits here while the engine checks it.";
      case "released":
        return "The check passed, so the candidate's output went downstream.";
      case "dropped":
        if (r.status === "stopped") return "You stopped the run, so the engine released nothing and put the operator back.";
        return r.status === "rolled-back"
          ? "The edit was rolled back, so the operator as written produced the output."
          : "The check failed, so the engine dropped the candidate's output and the operator as written produced it.";
      default:
        if (r.status === "declined") return "A declaration does not hold, so the engine ran nothing.";
        if (r.status === "waiting-for-user") return "The engine waits for your answer below before it runs anything.";
        return "The candidate has not run yet.";
    }
  }

  statusLabel(status: EditStatus): string {
    switch (status) {
      case "waiting-for-user":
        return "waiting for you";
      case "rolled-back":
        return "rolled back";
      case "stopped":
        return "stopped by you";
      default:
        return status;
    }
  }

  statusTone(status: EditStatus): StageTone {
    switch (status) {
      case "admitted":
        return "passed";
      case "rejected":
      case "declined":
      case "rolled-back":
      case "stopped":
        return "failed";
      case "running":
      case "waiting-for-user":
        return "held";
      default:
        return "pending";
    }
  }

  // ---------------------------------------------------------------- plan stage

  machinesText(p: PricedPlan): string {
    if (!p.instance || p.machines === 0) return `on-prem, ${p.workers} worker${p.workers === 1 ? "" : "s"}`;
    return `${p.machines} × ${p.instance}, ${p.workers} worker${p.workers === 1 ? "" : "s"}`;
  }

  planBar(r: EditRecord): PlanBar | undefined {
    const p = r.plan?.chosen;
    if (!p || !this.view) return undefined;
    const deadline = this.view.terms.deadlineSeconds;
    const key = `${r.id}|${deadline}|${JSON.stringify(p.segments)}|${p.seconds}|${p.secondsIfRejected}`;
    const cached = this.planCache.get(key);
    if (cached) return cached;

    const ends = p.segments.map(s => s.end);
    const scale = Math.max(deadline, p.seconds, p.secondsIfRejected, ...ends, 1) * 1.04;
    const pct = (s: number) => (Math.max(0, s) / scale) * 100;
    const onPrem = p.edit === "keep" || !p.instance;
    const mark = (label: string, cls: string, start: number, end: number): PlanSegmentMark => ({
      label,
      cls,
      x: pct(start),
      width: Math.max(pct(end) - pct(start), 0.4),
      seconds: end - start,
    });

    const main = p.segments
      .filter(s => s.label !== "fallback")
      .map(s => mark(s.label, onPrem && s.label === "run" ? "seg-onprem" : `seg-${s.label}`, s.start, s.end));

    const fallbackSegs = p.segments.filter(s => s.label === "fallback");
    let rejected: PlanSegmentMark[];
    if (fallbackSegs.length) {
      const first = Math.min(...fallbackSegs.map(s => s.start));
      rejected = [
        mark("before the verdict", "seg-wasted", 0, first),
        ...fallbackSegs.map(s => mark("fallback", "seg-fallback", s.start, s.end)),
      ];
    } else {
      // the contract gives only the total; assume the fallback starts when the check ends
      const check = p.segments.find(s => s.label === "check");
      const start = Math.min(check ? check.end : 0, p.secondsIfRejected);
      rejected = [
        mark("before the verdict", "seg-wasted", 0, start),
        mark("fallback", "seg-fallback", start, p.secondsIfRejected),
      ];
    }
    rejected = rejected.filter(m => m.seconds > 0);

    const bar: PlanBar = { segments: main, rejected, deadlineX: pct(deadline), deadlineSeconds: deadline };
    this.planCache.set(key, bar);
    return bar;
  }

  toggleConsidered(): void {
    this.showConsidered = !this.showConsidered;
  }

  // ---------------------------------------------------------------- check stage

  keyStrip(r: EditRecord): KeyStrip | undefined {
    const c = r.check;
    if (!c) return undefined;
    const key = `${r.id}|${c.sampledRows}|${c.duplicatedKeys}|${c.outputsChanged}`;
    const cached = this.stripCache.get(key);
    if (cached) return cached;

    // Per-key data is not in the contract. Assume every duplicated key has at least two sampled rows and every
    // remaining sampled row is its own key, then draw one tick per key (or per group of keys above MAX_TICKS).
    const dup = Math.max(0, c.duplicatedKeys);
    const remainder = Math.max(0, c.sampledRows - 2 * dup);
    const totalKeys = dup + remainder;
    if (totalKeys === 0) return { ticks: [], width: 1, keysPerTick: 1 };
    const n = Math.min(MAX_TICKS, totalKeys);
    const keysPerTick = totalKeys / n;
    let tall = dup > 0 ? Math.max(1, Math.round(dup / keysPerTick)) : 0;
    tall = Math.min(tall, n);
    let changed = c.outputsChanged > 0 ? Math.max(1, Math.round(c.outputsChanged / keysPerTick)) : 0;
    changed = Math.min(changed, n);

    const kinds: { tall: boolean; changed: boolean }[] = [];
    for (let i = 0; i < n; i++) {
      // changed outputs go on duplicated keys first: that is where a wrong key breaks rows
      kinds.push({ tall: i < tall, changed: i < changed });
    }
    const rand = seededRandom(hashString(r.id));
    for (let i = kinds.length - 1; i > 0; i--) {
      const j = Math.floor(rand() * (i + 1));
      [kinds[i], kinds[j]] = [kinds[j], kinds[i]];
    }
    const step = 1000 / n;
    const strip: KeyStrip = {
      ticks: kinds.map((k, i) => ({ x: i * step + step * 0.2, ...k })),
      width: Math.max(1, Math.min(8, step * 0.6)),
      keysPerTick: Math.round(keysPerTick * 10) / 10,
    };
    this.stripCache.set(key, strip);
    return strip;
  }

  previewColumns(r: EditRecord): string[] {
    const rows = r.released?.preview ?? [];
    const cols: string[] = [];
    for (const row of rows.slice(0, 5)) {
      for (const k of Object.keys(row)) if (!cols.includes(k)) cols.push(k);
    }
    return cols.slice(0, 6);
  }

  previewRows(r: EditRecord): Record<string, unknown>[] {
    return (r.released?.preview ?? []).slice(0, 5);
  }

  cell(value: unknown): string {
    if (value === null || value === undefined) return "";
    const s = typeof value === "object" ? JSON.stringify(value) : String(value);
    return s.length > 60 ? `${s.slice(0, 57)}...` : s;
  }

  // ---------------------------------------------------------------- formatting

  num(n: number | undefined): string {
    if (n === undefined || n === null || !isFinite(n)) return "";
    return n.toLocaleString("en-US");
  }

  big(n: number): string {
    if (n >= 1_000_000) {
      return new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(n);
    }
    return this.num(n);
  }

  secs(s: number | undefined): string {
    if (s === undefined || s === null || !isFinite(s)) return "";
    if (s < 90) return `${Math.round(s * 10) / 10} s`;
    if (s < 5400) return `${Math.round((s / 60) * 10) / 10} min`;
    return `${Math.round((s / 3600) * 10) / 10} h`;
  }

  dollars(d: number | undefined): string {
    if (d === undefined || d === null || !isFinite(d)) return "";
    return `$${d < 10 ? d.toFixed(2) : Math.round(d).toLocaleString("en-US")}`;
  }

  percent(p: number): string {
    if (p < 0.001) return `${(p * 100).toPrecision(1)}%`;
    return `${Math.round(p * 1000) / 10}%`;
  }

  /** `at` is not specified in the contract: treat large values as epoch time, small ones as seconds into the edit. */
  eventTime(e: LedgerEvent, first?: LedgerEvent): string {
    const at = e.at;
    if (at > 1e9) {
      const ms = at > 1e11 ? at : at * 1000;
      return new Date(ms).toLocaleTimeString("en-GB", { hour12: false });
    }
    const base = first && first.at <= 1e9 ? first.at : 0;
    return `+${this.secs(at - base)}`;
  }

  trackById(_: number, e: { id: string }): string {
    return e.id;
  }
}
