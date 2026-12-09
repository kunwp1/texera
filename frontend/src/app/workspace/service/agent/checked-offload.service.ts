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

import { Injectable } from "@angular/core";
import { HttpClient, HttpHeaders } from "@angular/common/http";
import { Observable, Subject } from "rxjs";
import { AgentService } from "./agent.service";
import { CheckedOffloadOperatorList, CheckedOffloadView, Edit, EditRecord, PlanTerms } from "./checked-offload-types";

/** Poll fast while an edit is in flight and the panel is on screen; slowly otherwise. */
export const CHECKED_OFFLOAD_FAST_POLL_MS = 1500;
export const CHECKED_OFFLOAD_SLOW_POLL_MS = 5000;

/** One poll result: the view, or the reason it could not be fetched. */
export interface CheckedOffloadPoll {
  view?: CheckedOffloadView;
  error?: string;
}

/**
 * Prototype (research): Checked Offload. HttpClient wrapper for the agent service's checked-offload endpoints.
 */
@Injectable({
  providedIn: "root",
})
export class CheckedOffloadService {
  private readonly AGENT_API_BASE = "/api";
  private readonly refresh = new Map<string, Subject<void>>();

  constructor(
    private http: HttpClient,
    private agentService: AgentService
  ) {}

  private base(agentId: string): string {
    return `${this.AGENT_API_BASE}/agents/${encodeURIComponent(agentId)}/checked-offload`;
  }

  /** Same header the agent service sends: the workflow the agent works on, when known. */
  private options(agentId: string): { headers: HttpHeaders } {
    let headers = new HttpHeaders();
    const wid = this.agentService.getAgentWorkflowId(agentId);
    if (wid !== undefined) {
      headers = headers.set("X-Agent-Workflow-Id", String(wid));
    }
    return { headers };
  }

  getView(agentId: string): Observable<CheckedOffloadView> {
    return this.http.get<CheckedOffloadView>(this.base(agentId), this.options(agentId));
  }

  getOperators(agentId: string): Observable<CheckedOffloadOperatorList> {
    return this.http.get<CheckedOffloadOperatorList>(`${this.base(agentId)}/operators`, this.options(agentId));
  }

  proposeEdit(agentId: string, operatorId: string, edit: Edit): Observable<EditRecord> {
    return this.http.post<EditRecord>(
      `${this.base(agentId)}/edits`,
      { operatorId, edit, proposer: "user" },
      this.options(agentId)
    );
  }

  runEdit(agentId: string, editId: string): Observable<EditRecord> {
    return this.http.post<EditRecord>(
      `${this.base(agentId)}/edits/${encodeURIComponent(editId)}/run`,
      {},
      this.options(agentId)
    );
  }

  /** Run the operator as written on the computing unit (after the agent's tries were rejected). */
  runAsWritten(agentId: string, editId: string): Observable<EditRecord> {
    return this.http.post<EditRecord>(
      `${this.base(agentId)}/edits/${encodeURIComponent(editId)}/as-written`,
      {},
      this.options(agentId)
    );
  }

  answerQuestion(agentId: string, questionId: string, answer: string): Observable<EditRecord> {
    return this.http.post<EditRecord>(
      `${this.base(agentId)}/questions/${encodeURIComponent(questionId)}`,
      { answer },
      this.options(agentId)
    );
  }

  updateTerms(agentId: string, terms: Partial<PlanTerms>): Observable<CheckedOffloadView> {
    return this.http.patch<CheckedOffloadView>(`${this.base(agentId)}/terms`, terms, this.options(agentId));
  }

  /** Puts the read-QC running example on the agent's canvas. */
  loadExample(agentId: string): Observable<{ source: string; operator: string; consumer: string }> {
    return this.http.post<{ source: string; operator: string; consumer: string }>(
      `${this.base(agentId)}/example`,
      {},
      this.options(agentId)
    );
  }

  /** Ask every watcher of this agent to fetch now instead of waiting for the next tick. */
  poke(agentId: string): void {
    this.refreshSubject(agentId).next();
  }

  /**
   * Poll the view. Every 1500 ms while `isVisible()` and any edit is running or planned; otherwise every 5 s.
   * Errors are emitted as `{ error }` and polling goes on at the slow rate.
   */
  watch(agentId: string, isVisible: () => boolean): Observable<CheckedOffloadPoll> {
    return new Observable<CheckedOffloadPoll>(subscriber => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      let inFlight: { unsubscribe(): void } | undefined;
      let closed = false;

      const schedule = (delay: number) => {
        if (closed) return;
        clearTimeout(timer);
        timer = setTimeout(tick, delay);
      };

      const tick = () => {
        inFlight?.unsubscribe();
        inFlight = this.getView(agentId).subscribe({
          next: view => {
            subscriber.next({ view });
            schedule(CheckedOffloadService.nextDelay(view, isVisible()));
          },
          error: (err: unknown) => {
            subscriber.next({ error: CheckedOffloadService.describeError(err) });
            schedule(CHECKED_OFFLOAD_SLOW_POLL_MS);
          },
        });
      };

      const poked = this.refreshSubject(agentId).subscribe(() => schedule(0));
      tick();

      return () => {
        closed = true;
        clearTimeout(timer);
        inFlight?.unsubscribe();
        poked.unsubscribe();
      };
    });
  }

  static nextDelay(view: CheckedOffloadView, visible: boolean): number {
    const busy = view.edits.some(e => e.status === "running" || e.status === "planned");
    return visible && busy ? CHECKED_OFFLOAD_FAST_POLL_MS : CHECKED_OFFLOAD_SLOW_POLL_MS;
  }

  static describeError(err: unknown): string {
    const e = err as { status?: number; error?: { error?: string; message?: string } | string; message?: string };
    const body = typeof e?.error === "string" ? e.error : e?.error?.error || e?.error?.message;
    if (body) return body;
    if (e?.status === 0) return "the agent service did not answer";
    if (e?.status) return `the agent service answered ${e.status}`;
    return e?.message || "unknown error";
  }

  private refreshSubject(agentId: string): Subject<void> {
    let s = this.refresh.get(agentId);
    if (!s) {
      s = new Subject<void>();
      this.refresh.set(agentId, s);
    }
    return s;
  }
}
