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
import { HttpClient } from "@angular/common/http";
import { Observable, catchError, map, of, shareReplay } from "rxjs";
import { AppSettings } from "../../../common/app-setting";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";

/** A rented machine an operator can run on, as the deployment offers it. */
export interface ExecutionSiteOption {
  name: string;
  description: string;
  gpu: boolean;
  pricePerHourUsd: number;
  maxHours: number;
  architecture: string;
}

export interface ExecutionSiteMenu {
  enabled: boolean;
  sites: ExecutionSiteOption[];
  remainingBudgetUsd: number;
}

/** Sites of one machine family (the part of the name before the dot, e.g. "g5"). */
export interface SiteGroup {
  label: string;
  sites: ExecutionSiteOption[];
}

/** Groups sites by family, keeping the order the deployment lists them in. */
export function groupSites(sites: ExecutionSiteOption[]): SiteGroup[] {
  const groups = new Map<string, ExecutionSiteOption[]>();
  for (const site of sites) {
    const family = site.name.includes(".") ? site.name.split(".")[0] : "other";
    const members = groups.get(family);
    if (members) members.push(site);
    else groups.set(family, [site]);
  }
  return [...groups.entries()].map(([family, members]) => ({
    label: `${family} — ${members.some(s => s.gpu) ? "GPU" : "CPU"}`,
    sites: members,
  }));
}

/** The menu, with its sites grouped by family for display. */
export type GroupedExecutionSiteMenu = ExecutionSiteMenu & { groups: SiteGroup[] };

const DISABLED: ExecutionSiteMenu = { enabled: false, sites: [], remainingBudgetUsd: 0 };

function withGroups(menu: ExecutionSiteMenu): GroupedExecutionSiteMenu {
  return { ...menu, groups: groupSites(menu.sites) };
}

/**
 * Which execution site each operator runs on. The choice is a workflow setting
 * (`WorkflowSettings.operatorSites`), so it is saved and shared with the workflow and sent with
 * every run; the machine itself is rented only while a run that uses it executes.
 */
@Injectable({
  providedIn: "root",
})
export class ExecutionSiteService {
  // The menu changes only when the deployment's configuration does.
  private readonly menu$: Observable<GroupedExecutionSiteMenu> = this.http
    .get<ExecutionSiteMenu>(`${AppSettings.getApiEndpoint()}/execution-site/menu`)
    .pipe(
      catchError(() => of(DISABLED)),
      map(withGroups),
      shareReplay(1)
    );

  constructor(
    private http: HttpClient,
    private workflowActionService: WorkflowActionService
  ) {}

  getMenu(): Observable<GroupedExecutionSiteMenu> {
    return this.menu$;
  }

  /** The site the operator runs on, or undefined for the workflow's computing unit. */
  getOperatorSite(operatorId: string): string | undefined {
    return this.workflowActionService.getWorkflowSettings().operatorSites?.[operatorId];
  }

  /** Sends the operator to `site`, or back to the computing unit when `site` is undefined. */
  setOperatorSite(operatorId: string, site: string | undefined): void {
    const settings = this.workflowActionService.getWorkflowSettings();
    const { [operatorId]: _previous, ...others } = settings.operatorSites ?? {};
    const operatorSites = site === undefined ? others : { ...others, [operatorId]: site };
    this.workflowActionService.setWorkflowSettings({ ...settings, operatorSites });
  }
}
