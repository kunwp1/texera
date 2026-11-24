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

import { Component, Input, OnChanges } from "@angular/core";
import { AsyncPipe, DecimalPipe, NgFor, NgIf } from "@angular/common";
import { FormsModule } from "@angular/forms";
import { NzOptionComponent, NzOptionGroupComponent, NzSelectComponent } from "ng-zorro-antd/select";
import { ExecutionSiteService, GroupedExecutionSiteMenu } from "../../../service/execution-site/execution-site.service";
import { Observable } from "rxjs";

/**
 * "Run on" picker for one operator: the workflow's computing unit, or one of the deployment's
 * execution sites (rented CPU/GPU machines). Hidden when the deployment offers no sites.
 */
@Component({
  selector: "texera-operator-execution-site",
  templateUrl: "./operator-execution-site.component.html",
  styleUrls: ["./operator-execution-site.component.scss"],
  imports: [
    NgIf,
    NgFor,
    AsyncPipe,
    DecimalPipe,
    FormsModule,
    NzSelectComponent,
    NzOptionComponent,
    NzOptionGroupComponent,
  ],
})
export class OperatorExecutionSiteComponent implements OnChanges {
  @Input() operatorId?: string;

  readonly menu$: Observable<GroupedExecutionSiteMenu>;
  // nz-select cannot hold undefined as an option value, so the computing unit is "".
  selected = "";

  constructor(private executionSiteService: ExecutionSiteService) {
    this.menu$ = executionSiteService.getMenu();
  }

  ngOnChanges(): void {
    this.selected = (this.operatorId && this.executionSiteService.getOperatorSite(this.operatorId)) || "";
  }

  onChange(site: string): void {
    if (!this.operatorId) return;
    this.executionSiteService.setOperatorSite(this.operatorId, site === "" ? undefined : site);
  }
}
