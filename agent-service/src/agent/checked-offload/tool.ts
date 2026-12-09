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

// The agent's only way to change a slow operator under Checked Offload: propose one of four typed edits. The engine
// decides whether it runs, where, and whether its output reaches the user.

import { z } from "zod";
import { tool } from "ai";
import type { CheckedOffload } from "./admission";
import type { Edit, EditRecord } from "./types";

export const TOOL_NAME_PROPOSE_OFFLOAD_EDIT = "proposeOffloadEdit";

export function createProposeOffloadEditTool(co: CheckedOffload) {
  return tool({
    description:
      "Propose ONE edit to make a slow Python operator faster. The engine checks your declarations, plans machines " +
      "against the user's deadline and budget, rents the machines, runs your edit with its output held, compares it with " +
      "the operator as written on a sample that holds every row of every duplicated key, and releases the output to the " +
      "user only if they agree; otherwise it drops the output (the user sees nothing from it) and puts the operator " +
      "back. Pass the user's deadline and budget if they gave them. Kinds: 'keep' (no change); 'move' (run on rented " +
      "machines; declare every package the code imports in environment); 'parallelize' (run on many workers; declare " +
      "key = the input column(s) whose equal values must meet on one worker, [] if every row is independent, and " +
      "ordered = whether the operator depends on row order within a key); 'cut' (frontCode stays on-prem, backCode " +
      "runs in the cloud; declare passes = the columns frontCode emits for backCode). Code you pass must define class " +
      "ProcessTupleOperator(UDFOperatorV2). You cannot route rows yourself: the engine routes by your declared key.",
    inputSchema: z.object({
      operatorId: z.string(),
      kind: z.enum(["keep", "move", "parallelize", "cut"]),
      key: z.array(z.string()).optional(),
      ordered: z.boolean().optional(),
      environment: z.array(z.string()).optional(),
      code: z
        .string()
        .optional()
        .describe("your rewrite of the operator (move/parallelize); omit to use it as written"),
      frontCode: z.string().optional(),
      backCode: z.string().optional(),
      passes: z.array(z.string()).optional(),
      deadlineMinutes: z.number().optional().describe("the user's deadline for the whole run, if they gave one"),
      budgetDollars: z.number().optional().describe("the user's budget for rented machines, if they gave one"),
    }),
    execute: async (a, { abortSignal }) => {
      const env = a.environment ?? [];
      const edit: Edit =
        a.kind === "keep"
          ? { kind: "keep" }
          : a.kind === "move"
            ? { kind: "move", environment: env, code: a.code }
            : a.kind === "parallelize"
              ? { kind: "parallelize", key: a.key ?? [], ordered: a.ordered ?? false, environment: env, code: a.code }
              : {
                  kind: "cut",
                  frontCode: a.frontCode ?? "",
                  backCode: a.backCode ?? "",
                  passes: a.passes ?? [],
                  environment: env,
                };
      if (a.deadlineMinutes) co.terms = { ...co.terms, deadlineSeconds: Math.round(a.deadlineMinutes * 60) };
      if (a.budgetDollars) co.terms = { ...co.terms, budgetDollars: a.budgetDollars };
      const rec = co.propose(a.operatorId, edit, "agent");
      const done = await co.run(rec.id, abortSignal);
      if (!done) return `[ERROR] the edit was lost`;
      // the UI shows the agent exactly what it was told
      done.feedback = feedbackFor(done);
      return done.feedback;
    },
  });
}

/** What the engine tells the agent about a finished try. */
export function feedbackFor(done: EditRecord): string {
  const c = done.check;
  const w = c?.witness;
  {
    switch (done.status) {
      case "declined":
        return `DECLINED, nothing ran: ${done.declarationErrors.join("; ")}. Fix the declaration and propose again.`;
      case "waiting-for-user": {
        const measured = done.ledger.find(l => l.what.startsWith("Measured:"));
        return (
          `WAITING FOR THE USER: the engine asked them: "${done.question?.text}". ` +
          (measured ? `${measured.what} (${measured.detail}). ` : "") +
          `Tell the user in one sentence and stop.`
        );
      }
      case "stopped":
        return `STOPPED BY THE USER: they stopped the run, nothing was released, and the operator as written is back. Do not propose another edit unless the user asks.`;
      case "rolled-back":
        return `NOT NEEDED: ${done.ledger.at(-1)?.what}. Tell the user.`;
      case "admitted":
        return (
          `ADMITTED and RELEASED: ${done.ledger.find(l => l.what.startsWith("Planned"))?.what ?? ""}. ` +
          (c
            ? `The check compared ${c.outputsCompared} outputs on ${c.sampledRows} sampled rows (${c.duplicatedKeys} duplicated keys, every row of each) and they agree; ${c.trickle ? `${c.trickle.keys} hidden keys checked on all their rows also agree.` : ""}`
            : "") +
          (w?.rows ? ` On the rented machine, its real output matched your code on all ${w.rows} witness rows.` : "") +
          ` The result reached the user (${done.released?.rows ?? 0} rows).`
        );
      case "rejected":
        return (
          `REJECTED: ${
            c?.error
              ? `your edit raised ${c.error}`
              : w?.changed
                ? `on the rented machine your code computed something else than the same code here, on ${w.changed} of ${w.rows} witness rows (${w.examples.slice(0, 2).join("; ")}); check the packages and files it needs`
                : `${c?.outputsChanged} of ${c?.outputsCompared} outputs differ from the operator as written`
          }` +
          `${c?.examples.length ? ` (e.g. ${c.examples.slice(0, 3).join("; ")})` : ""}${c?.orderSensitive ? "; the output also depends on row order" : ""}. ` +
          (c?.stoppedEarly
            ? `The check decided on the sample and stopped the run before the rented machines finished. `
            : "") +
          `Your output was dropped before it reached the user, and the operator as written is back. Work out why the ` +
          `outputs differ (state the operator builds across rows must be complete wherever it is used), then propose a ` +
          `corrected edit, or 'keep'.`
        );
      default:
        return `Status: ${done.status}`;
    }
  }
}

export const CHECKED_OFFLOAD_PROMPT_SECTION = `## Making a slow operator faster (Checked Offload)
When the user says an operator is slow, read its code, then call ${TOOL_NAME_PROPOSE_OFFLOAD_EDIT} with the edit you think
is right, passing the user's deadline and budget. Do not edit the slow operator or add operators around it yourself.
If the engine rejects your edit, tell the user in one sentence what the check found, then propose a corrected edit.
Report each verdict to the user in one or two sentences.
Only the engine rents machines, and only for an edit it checks. If the engine asks the user, wait for the user's answer;
do not run the operator another way to get around the question.`;
