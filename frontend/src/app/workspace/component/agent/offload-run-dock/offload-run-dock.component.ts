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

// Prototype (research): the run monitor for Checked Offload. The canvas shows the workflow as the engine rewrote it,
// each operator marked with where it runs; this dock is its timeline. Each lane is one operator (or the link that
// crosses to the rented machine) of the canvas, named as it is there, and hovering a lane highlights it on the canvas.
// The gate is closed while the check runs and opens only on a pass. Between tries, the dock shows what the engine told
// the agent, word for word.

import { ChangeDetectorRef, Component, OnDestroy, OnInit } from "@angular/core";
import { Subscription, interval } from "rxjs";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { AgentService } from "../../../service/agent/agent.service";
import { CheckedOffloadService } from "../../../service/agent/checked-offload.service";
import { CheckedOffloadView, EditRecord, PricedPlan } from "../../../service/agent/checked-offload-types";
import { WorkflowStatusService } from "../../../service/workflow-status/workflow-status.service";
import { OperatorRuntimeStatus, OperatorState, OperatorStatistics } from "../../../types/execute-workflow.interface";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { JointUIService } from "../../../service/joint-ui/joint-ui.service";

export type Gate = "waiting" | "held" | "released" | "dropped";

export interface Bar {
  x: number;
  w: number;
  cls: string;
  label: string;
}

export interface Lane {
  /** the operator's name on the canvas (or, for the uplink, what the link carries) */
  label: string;
  /** where it runs, as the canvas marks it */
  where: string;
  place: "here" | "uplink" | "cloud" | "check";
  bars: Bar[];
  note: string;
  /** what the lane is on the canvas */
  op?: string;
  link?: string;
}

/** Colors shared with the dock's stylesheet: pine = this computer, blue = the network and the rented machine. */
const PLACE = {
  here: { ink: "#2e6b57", tint: "#eef5f2" },
  cloud: { ink: "#2d5bd0", tint: "#eef2fc" },
  held: { ink: "#c2861a", tint: "#fbf4e6" },
  released: { ink: "#2e6b57", tint: "#e3f0ea" },
};

/** Times (seconds since the try's run began) at which the engine's statistics first showed each step. */
interface Seen {
  senderDone?: number;
  frontStart?: number;
  frontDone?: number;
  candFirstIn?: number;
  candInDone?: number;
  candDone?: number;
}

@UntilDestroy()
@Component({
  selector: "texera-offload-run-dock",
  templateUrl: "./offload-run-dock.component.html",
  styleUrls: ["./offload-run-dock.component.scss"],
  standalone: true,
})
export class OffloadRunDockComponent implements OnInit, OnDestroy {
  agentId?: string;
  view?: CheckedOffloadView;
  open = true;
  /** a try the user expanded among the earlier ones */
  expanded = new Set<string>();
  private watchSub?: Subscription;
  private seen = new Map<string, Seen>();
  /** server clock (ms since its session start) = client clock + offset, refreshed on every view */
  private offset = 0;
  private stats: Record<string, OperatorStatistics> = {};
  /** the canvas version last drawn from the engine's view */
  private canvasVersion = 0;
  private states: Record<string, OperatorState> = {};

  constructor(
    private agentService: AgentService,
    private checkedOffload: CheckedOffloadService,
    private status: WorkflowStatusService,
    private workflowActionService: WorkflowActionService,
    private jointUI: JointUIService,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.status
      .getStatisticsUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(s => {
        this.stats = { ...this.stats, ...s };
        this.observe();
      });
    this.status
      .getStateUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(s => (this.states = { ...this.states, ...s }));
    // pick up the agent working on this workflow, and keep the clocks moving
    interval(1000)
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.findAgent();
        this.cdr.markForCheck();
      });
    this.findAgent();
  }

  ngOnDestroy(): void {
    this.watchSub?.unsubscribe();
  }

  private lookups = 0;

  /** The newest agent working on this workflow (asked every few seconds until one shows up, then rarely). */
  private findAgent(): void {
    if (this.lookups++ % (this.agentId ? 15 : 3) !== 0) return;
    const wid = this.workflowActionService.getWorkflowMetadata()?.wid;
    this.agentService.getAllAgents().subscribe({
      next: agents => {
        const mine = agents.filter(
          a => wid === undefined || a.delegate?.workflowId === undefined || a.delegate.workflowId === wid
        );
        const id = mine[mine.length - 1]?.id;
        if (id && id !== this.agentId) this.watch(id);
      },
      error: () => undefined,
    });
  }

  private watch(id: string): void {
    this.agentId = id;
    this.watchSub?.unsubscribe();
    this.watchSub = this.checkedOffload
      .watch(id, () => true)
      .subscribe(p => {
        if (!p.view) return;
        if (p.view.now !== undefined) this.offset = p.view.now - Date.now();
        const firstTry = !this.view?.edits.length && p.view.edits.length;
        this.view = p.view;
        if (firstTry) this.open = true;
        this.drawCanvas();
        this.showProgress();
        this.cdr.markForCheck();
      });
  }

  /**
   * The agent's runs are background runs, whose statistics never reach this browser's websocket; the engine's view
   * carries them instead. Feeding them through the status service fills the lanes here and the row counts on the
   * canvas the same way a run started from the canvas would.
   */
  private showProgress(): void {
    const rec = this.tries().find(t => t.status === "running" && t.progress);
    if (!rec?.progress) return;
    const graph = this.workflowActionService.getTexeraGraph();
    const known = Object.values(OperatorState) as string[];
    const status: Record<string, OperatorRuntimeStatus> = {};
    for (const [id, p] of Object.entries(rec.progress)) {
      if (!graph.hasOperator(id)) continue;
      const op = graph.getOperator(id);
      // the engine reports totals only, so per-port labels are written just for operators with one port of that kind
      const onePort = (ports: number, rows: number) => (ports === 1 ? { "0": rows } : undefined);
      status[id] = {
        operatorState: known.includes(p.state) ? (p.state as OperatorState) : OperatorState.Running,
        aggregatedInputRowCount: p.inputRows,
        aggregatedOutputRowCount: p.outputRows,
        inputPortMetrics: onePort(op.inputPorts.length, p.inputRows),
        outputPortMetrics: onePort(op.outputPorts.length, p.outputRows),
        ...(id === rec.placedIds?.candidate && rec.site ? { numWorkers: rec.site.vcpus } : {}),
      };
    }
    this.status.setExternalStatus(status);
  }

  /**
   * Shows the workflow as the engine rewrote it: redraws the canvas when the engine changed it, then marks each placed
   * operator with where it runs and the link that crosses the network.
   */
  private drawCanvas(): void {
    const canvas = this.view?.canvas;
    if (canvas && canvas.version !== this.canvasVersion) {
      this.canvasVersion = canvas.version;
      const workflow = this.workflowActionService.getWorkflow();
      this.workflowActionService.reloadWorkflow({ ...workflow, content: canvas.content }, false, true);
      // the rewritten workflow is wider than the original: zoom out so all of it shows beside the agent panel
      const rewritten = canvas.content.operators.some(o => o.operatorID.includes("-co-"));
      this.workflowActionService.getJointGraphWrapper().setZoomProperty(rewritten ? 0.76 : 1);
    }
    const rec = this.current();
    const ids = rec?.placedIds;
    if (!rec || !ids || !this.workflowActionService.getTexeraGraph().hasOperator(ids.candidate)) return;
    const paper = this.workflowActionService.getJointGraphWrapper().getMainJointPaper();
    if (!paper) return;
    const mark = (id: string | undefined, text: string, p: { ink: string; tint: string }) =>
      id && this.jointUI.showOperatorPlace(paper, id, text, p.ink, p.tint);
    mark(ids.sender, "on this computer", PLACE.here);
    mark(ids.front, "on this computer", PLACE.here);
    mark(ids.candidate, this.where(rec), rec.site ? PLACE.cloud : PLACE.here);
    mark(ids.check, "on this computer", PLACE.here);
    const g = this.gate(rec);
    mark(
      ids.gate,
      g === "released" ? "released the output" : "holding the output",
      g === "released" ? PLACE.released : PLACE.held
    );
    if (ids.uplink && rec.site) this.jointUI.showLinkCrossesNetwork(paper, ids.uplink, PLACE.cloud.ink);
  }

  /** where the candidate runs, in the canvas's words */
  where(rec: EditRecord): string {
    const n = rec.site?.vcpus ?? rec.plan?.chosen?.workers;
    return rec.site ? `on ${this.shortSite(rec)}, ${n} workers` : `on this computer, ${n ?? "many"} workers`;
  }

  /** an operator's name as the canvas shows it */
  private nameOf(id: string | undefined, fallback: string): string {
    const op =
      id && this.workflowActionService.getTexeraGraph().hasOperator(id)
        ? this.workflowActionService.getTexeraGraph().getOperator(id)
        : undefined;
    return op?.customDisplayName ?? fallback;
  }

  /** Highlights a lane's operator or link on the canvas while the pointer is on the lane. */
  point(lane: Lane, on: boolean): void {
    const g = this.workflowActionService.getJointGraphWrapper();
    const graph = this.workflowActionService.getTexeraGraph();
    if (lane.op && graph.hasOperator(lane.op)) {
      if (on) g.highlightOperators(lane.op);
      else g.unhighlightOperators(lane.op);
    }
    if (lane.link && graph.hasLinkWithID(lane.link)) {
      if (on) g.highlightLinks(lane.link);
      else g.unhighlightLinks(lane.link);
    }
  }

  /** the try a later try answers, and what the engine told the agent about it */
  answered(rec: EditRecord): { n: number; told: string } | undefined {
    const t = this.tries();
    const prev = rec.answers ? t.find(x => x.id === rec.answers) : undefined;
    if (!prev?.feedback) return undefined;
    return { n: t.indexOf(prev) + 1, told: prev.feedback };
  }

  /** ms since the server's session start, now */
  private now(): number {
    return Date.now() + this.offset;
  }

  /** Records when the engine's statistics first show each step of the running try. */
  private observe(): void {
    const rec = this.tries().find(t => t.status === "running");
    if (!rec?.placedIds || rec.runStartedAt === undefined) return;
    const t = (this.now() - rec.runStartedAt) / 1000;
    const s = this.seen.get(rec.id) ?? {};
    const ids = rec.placedIds;
    const st = (id?: string) => (id ? this.stats[id] : undefined);
    const done = (id?: string) => !!id && this.states[id] === OperatorState.Completed;
    const total = st(ids.sender)?.aggregatedInputRowCount ?? 0;
    if (s.senderDone === undefined && done(ids.sender)) s.senderDone = t;
    if (ids.front) {
      if (s.frontStart === undefined && (st(ids.front)?.aggregatedInputRowCount ?? 0) > 0) s.frontStart = t;
      if (s.frontDone === undefined && done(ids.front)) s.frontDone = t;
    }
    const candIn = st(ids.candidate)?.aggregatedInputRowCount ?? 0;
    if (s.candFirstIn === undefined && candIn > 0) s.candFirstIn = t;
    if (s.candInDone === undefined && s.senderDone !== undefined && candIn >= total && total > 0) s.candInDone = t;
    if (s.candDone === undefined && done(ids.candidate)) s.candDone = t;
    this.seen.set(rec.id, s);
  }

  // ---- what the template shows ----

  tries(): EditRecord[] {
    return (this.view?.edits ?? []).filter(e => e.status !== "proposed" || e.ledger.length > 1);
  }

  current(): EditRecord | undefined {
    const t = this.tries();
    return t[t.length - 1];
  }

  earlier(): EditRecord[] {
    return this.tries().slice(0, -1).reverse();
  }

  operatorName(): string {
    return this.current()?.operatorName ?? "";
  }

  consumerName(rec: EditRecord): string {
    const id = rec.placedIds?.consumer;
    const op = id ? this.workflowActionService.getTexeraGraph().getOperator(id) : undefined;
    return op?.customDisplayName ?? "the next operator";
  }

  /** The try in plain words. */
  title(rec: EditRecord): string {
    const n = rec.site?.vcpus ?? rec.plan?.chosen?.workers;
    const where = rec.site ? `${n} rented workers` : `${n ?? "many"} workers`;
    const e = rec.edit;
    switch (e.kind) {
      case "parallelize":
        return e.key.length
          ? `${e.code ? "Rewritten" : "As written"}, on ${where}, rows with the same ${e.key.join(", ")} together`
          : `${e.code ? "Rewritten" : "As written"}, on ${where}`;
      case "cut":
        return `Split in two: the first part on this computer, the second on ${where}`;
      case "move":
        return `Rewritten, on a rented machine`;
      default:
        return "Kept on this computer";
    }
  }

  proposer(rec: EditRecord): string {
    return rec.proposer === "agent" ? "the agent's" : "your";
  }

  /** what the engine measured on a cut's front part, when it is what made the plan miss */
  measured(rec: EditRecord): string | undefined {
    const m = rec.ledger.find(l => l.what.startsWith("Measured:"));
    return m && m.tone === "bad"
      ? `${m.what.replace("Measured: the", "The")}, so the uplink cannot carry it in time.`
      : undefined;
  }

  gate(rec: EditRecord): Gate {
    if (rec.status === "admitted") return "released";
    if (rec.status === "rejected" || rec.status === "stopped") return "dropped";
    if (rec.status === "running") return "held";
    return "waiting";
  }

  gateWord(rec: EditRecord): string {
    if (rec.status === "stopped") return "Stopped";
    return { waiting: "Waiting", held: "Held", released: "Released", dropped: "Dropped" }[this.gate(rec)];
  }

  gateLine(rec: EditRecord): string {
    const c = rec.check;
    switch (this.gate(rec)) {
      case "held":
        return "The output waits here until the check finishes.";
      case "released":
        return `The check passed, so the output went on to ${this.consumerName(rec)}.`;
      case "dropped":
        if (rec.status === "stopped") return "You stopped the run, so the gate released nothing.";
        return c?.error
          ? "The rewrite failed on the check sample, so its output was dropped."
          : `${c?.outputsChanged} of ${c?.outputsCompared} keyphrase counts differ from the operator as written. Nothing reached you.`;
      default:
        return rec.status === "declined"
          ? "Declined before anything ran."
          : rec.status === "waiting-for-user"
            ? "The engine is asking you first."
            : "Not started.";
    }
  }

  /** seconds this try has run so far (or ran) */
  elapsed(rec: EditRecord): number {
    if (rec.runStartedAt === undefined) return 0;
    const end = rec.verdictAt ?? (rec.status === "running" ? this.now() : rec.runStartedAt);
    return Math.max(0, (end - rec.runStartedAt) / 1000);
  }

  /** the axis every lane shares: the user's deadline, or longer if a try runs past it */
  scale(rec: EditRecord): number {
    return Math.max(this.view?.terms.deadlineSeconds ?? 600, this.elapsed(rec) * 1.05, 60);
  }

  pct(rec: EditRecord, seconds: number): number {
    return Math.max(0, Math.min(100, (100 * seconds) / this.scale(rec)));
  }

  deadlineX(rec: EditRecord): number {
    return this.pct(rec, this.view?.terms.deadlineSeconds ?? 600);
  }

  nowX(rec: EditRecord): number {
    return this.pct(rec, this.elapsed(rec));
  }

  private bar(rec: EditRecord, a: number | undefined, b: number | undefined, cls: string, label: string): Bar[] {
    if (a === undefined) return [];
    const end = b ?? this.elapsed(rec);
    const x = this.pct(rec, a);
    return [{ x, w: Math.max(0.4, this.pct(rec, end) - x), cls, label }];
  }

  private uploadMB(rec: EditRecord): number {
    const up = rec.plan?.chosen?.segments.find(s => s.label === "upload");
    return up ? Math.round((up.end - up.start) * (this.view?.terms.uplinkMBps ?? 9.5)) : 0;
  }

  lanes(rec: EditRecord): Lane[] {
    const s = this.seen.get(rec.id) ?? {};
    const end = rec.status === "running" ? undefined : this.elapsed(rec);
    const live = rec.status === "running";
    // without live statistics (a try that ran before this page opened), fall back to the run as a whole
    const coarse = !live && s.candFirstIn === undefined;
    const ids = rec.placedIds;
    const lanes: Lane[] = [];
    lanes.push({
      label: this.nameOf(ids?.sender, "Send rows"),
      where: "this computer",
      place: "here",
      bars: coarse ? this.bar(rec, 0, end, "here", "") : this.bar(rec, 0, s.senderDone, "here", "streaming rows"),
      note: rec.sample ? `tags 1 in ${rec.sample.remainderRate} rows for the check` : "",
      op: ids?.sender,
    });
    if (ids?.front)
      lanes.push({
        label: this.nameOf(ids.front, "First part"),
        where: "this computer",
        place: "here",
        bars: coarse ? [] : this.bar(rec, s.frontStart, s.frontDone, "here strong", "first part"),
        note: "runs on every row here",
        op: ids.front,
      });
    if (rec.site) {
      lanes.push({
        label: `Rows to ${this.shortSite(rec)}`,
        where: "the dashed link",
        place: "uplink",
        bars: coarse ? [] : this.bar(rec, s.candFirstIn, s.candInDone ?? (live ? undefined : s.candDone), "uplink", ""),
        note: this.uploadMB(rec) ? `about ${this.uploadMB(rec)} MB over the uplink` : "",
        link: ids?.uplink,
      });
    }
    lanes.push({
      label: this.nameOf(ids?.candidate, rec.operatorName),
      where: rec.site ? `${this.shortSite(rec)}, ${rec.site.vcpus} workers` : "this computer",
      place: "cloud",
      bars: coarse
        ? this.bar(rec, 0, end, "cloud", "")
        : [
            ...(rec.site ? this.bar(rec, 0, s.candFirstIn, "boot", "starting") : []),
            ...this.bar(
              rec,
              s.candFirstIn,
              s.candDone ?? (live ? undefined : end),
              "cloud",
              rec.site ? `${rec.site.vcpus} workers` : "candidate"
            ),
          ],
      note: rec.site ? `${rec.site.vcpus} vCPUs, $${rec.site.pricePerHour.toFixed(2)}/h` : "rehearsal on this computer",
      op: ids?.candidate,
    });
    const c = rec.check;
    // the check decides on the sample as soon as the last row is sent; witnesses from the rented run come at the end
    const sampleAt = s.senderDone ?? (coarse && c ? Math.max(0, this.elapsed(rec) - c.seconds) : undefined);
    const sampleEnd = sampleAt !== undefined && c ? sampleAt + Math.max(c.seconds, 1) : undefined;
    lanes.push({
      label: this.nameOf(ids?.check, "Check"),
      where: "this computer",
      place: "check",
      bars: [
        ...this.bar(
          rec,
          sampleAt,
          sampleEnd ?? (live ? undefined : end),
          c ? (c.verdict === "pass" ? "pass" : "fail") : "check",
          "sample"
        ),
        ...(c?.witness?.rows && !c.stoppedEarly && end !== undefined
          ? this.bar(rec, Math.max(end - 2, sampleEnd ?? 0), end, "pass", "witnesses")
          : []),
      ],
      note: this.checkNote(rec),
      op: ids?.check,
    });
    return lanes;
  }

  private checkNote(rec: EditRecord): string {
    const c = rec.check;
    if (!c) return rec.sample ? `compares on 1 in ${rec.sample.remainderRate} rows once all are sent` : "";
    if (c.error) return "the rewrite raised an error on the sample";
    const w = c.witness;
    if (c.verdict === "pass")
      return `${c.sampledRows.toLocaleString()} rows match the operator as written${w?.rows ? `; the rented output matched its code on ${w.rows} rows` : ""}`;
    if (w?.changed) return `the rented output differs from its code on ${w.changed} of ${w.rows} rows`;
    return `${c.sampledRows.toLocaleString()} rows: ${c.outputsChanged} of ${c.outputsCompared} counts differ${c.stoppedEarly ? ", run stopped" : ""}`;
  }

  shortSite(rec: EditRecord): string {
    const name = rec.site?.name ?? rec.plan?.chosen?.instance;
    return name && /^[a-z0-9]+\.[a-z0-9]+$/.test(name) ? name : "Rented machine";
  }

  /** dollars this try's machine cost (or is costing) */
  dollars(rec: EditRecord): number {
    if (!rec.site) return 0;
    const end = rec.verdictAt ?? (rec.status === "running" ? this.now() : rec.site.rentedAt);
    return (rec.site.pricePerHour * Math.max(0, end - rec.site.rentedAt)) / 3_600_000;
  }

  totalDollars(): number {
    return this.tries().reduce((a, t) => a + this.dollars(t), 0);
  }

  /** seconds since the first try began, until the result was released (or now) */
  totalSeconds(): number {
    const ts = this.tries().filter(t => t.runStartedAt !== undefined);
    if (!ts.length) return 0;
    const start = ts[0].runStartedAt!;
    const rel = ts.find(t => t.status === "admitted");
    const end =
      rel?.verdictAt ?? (ts.some(t => t.status === "running") ? this.now() : (ts[ts.length - 1].verdictAt ?? start));
    return Math.max(0, (end - start) / 1000);
  }

  deadline(): number {
    return this.view?.terms.deadlineSeconds ?? 600;
  }

  budget(): number {
    return this.view?.terms.budgetDollars ?? 2;
  }

  /** what the operator as written takes on this computer, by the planner's estimate */
  hereAlone(rec?: EditRecord): number | undefined {
    const keep = rec?.plan?.considered.find((p: PricedPlan) => p.edit === "keep");
    return keep?.seconds;
  }

  released(): EditRecord | undefined {
    return this.tries().find(t => t.status === "admitted");
  }

  clock(seconds: number): string {
    const s = Math.round(seconds);
    return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
  }

  minutes(seconds: number): string {
    return seconds < 90 ? `${Math.round(seconds)} s` : `${Math.round(seconds / 60)} min`;
  }

  examples(rec: EditRecord): string[] {
    return (rec.check?.examples ?? []).filter(Boolean).map(x => x.replace(" edited", " rewritten"));
  }

  topResult(rec: EditRecord): { k: string; n: string }[] {
    return (rec.released?.preview ?? []).slice(0, 5).map(r => {
      const v = Object.values(r);
      return { k: String(v[0] ?? ""), n: String(v[1] ?? "") };
    });
  }

  codeOf(rec: EditRecord): { label: string; code: string }[] {
    const e = rec.edit;
    if (e.kind === "cut")
      return [
        { label: "First part, on this computer", code: e.frontCode },
        { label: "Second part, on the rented machine", code: e.backCode },
      ];
    if ((e.kind === "parallelize" || e.kind === "move") && e.code) return [{ label: "The rewrite", code: e.code }];
    return [];
  }

  toggle(id: string): void {
    if (this.expanded.has(id)) this.expanded.delete(id);
    else this.expanded.add(id);
  }

  runAsWritten(rec: EditRecord): void {
    if (!this.agentId) return;
    this.checkedOffload.runAsWritten(this.agentId, rec.id).subscribe(() => this.checkedOffload.poke(this.agentId!));
  }

  canRunAsWritten(): boolean {
    const t = this.tries();
    return t.length > 0 && !t.some(x => x.status === "admitted" || x.status === "running" || x.released);
  }
}
