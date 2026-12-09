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

// Static checks of an edit's declarations (C1), before anything runs. Each edit says what it relies on, in a form the
// engine can check: a move names the packages it needs, a parallelize names the key whose rows must meet, a cut names
// the columns it passes. What can be checked without running is checked here; the rest (does the candidate give the
// same output?) is the check's job.

import type { Edit } from "./types";

/** Modules the on-prem and the site images ship (the Python standard library and the engine's own packages). */
const SHIPPED = new Set(
  (
    "os sys re json math time random hashlib itertools functools collections typing dataclasses heapq bisect " +
    "statistics string struct io base64 zlib gzip pickle tempfile subprocess threading multiprocessing concurrent " +
    "datetime decimal fractions copy csv uuid pathlib shutil glob operator array queue logging traceback enum abc " +
    "pytexera pyarrow pandas numpy"
  ).split(" ")
);

/** Top-level modules a piece of Python code imports. */
export function importsOf(code: string): string[] {
  const out = new Set<string>();
  for (const m of code.matchAll(
    /^\s*(?:from\s+([A-Za-z_][\w]*)[\w.]*\s+import|import\s+([A-Za-z_][\w.]*(?:\s*,\s*[A-Za-z_][\w.]*)*))/gm
  )) {
    if (m[1]) out.add(m[1]);
    else for (const part of m[2].split(",")) out.add(part.trim().split(".")[0].split(/\s+/)[0]);
  }
  return [...out];
}

/** The package name of a requirement such as "numpy==1.26.4" or "scikit-learn>=1.4". */
const packageOf = (req: string) =>
  req
    .trim()
    .split(/[=<>!~\[ ;]/)[0]
    .toLowerCase()
    .replace(/_/g, "-");
/** Import names that differ from their package names. */
const IMPORT_TO_PACKAGE: Record<string, string> = {
  sklearn: "scikit-learn",
  cv2: "opencv-python",
  yaml: "pyyaml",
  PIL: "pillow",
  Bio: "biopython",
};

function missingPackages(code: string, environment: string[]): string[] {
  const declared = new Set(environment.map(packageOf));
  return importsOf(code).filter(
    m => !SHIPPED.has(m) && !declared.has((IMPORT_TO_PACKAGE[m] ?? m).toLowerCase().replace(/_/g, "-"))
  );
}

/** Input columns a ProcessTupleOperator reads by name: tuple_["x"], tuple_['x'], tuple_.get("x"). */
export function columnsRead(code: string): string[] {
  return [...new Set([...code.matchAll(/tuple_(?:\[\s*|\.get\(\s*)["']([^"']+)["']/g)].map(m => m[1]))];
}

const definesOperator = (code: string) => /class\s+ProcessTupleOperator\s*\(/.test(code);

/**
 * Problems with an edit's declarations, given the operator's own code and its input columns. Empty = the declarations
 * hold as far as the engine can tell without running.
 */
export function checkDeclarations(edit: Edit, operatorCode: string, columns: string[]): string[] {
  const errors: string[] = [];
  const cols = new Set(columns);
  switch (edit.kind) {
    case "keep":
      break;
    case "move": {
      const code = edit.code ?? operatorCode;
      if (edit.code && !definesOperator(edit.code))
        errors.push("the rewrite does not define class ProcessTupleOperator");
      const miss = missingPackages(code, edit.environment);
      if (miss.length) errors.push(`the code imports ${miss.join(", ")}, which the declared environment does not list`);
      break;
    }
    case "parallelize": {
      const code = edit.code ?? operatorCode;
      if (edit.code && !definesOperator(edit.code))
        errors.push("the rewrite does not define class ProcessTupleOperator");
      for (const k of edit.key)
        if (!cols.has(k)) errors.push(`the declared key ${k} is not an input column (columns: ${columns.join(", ")})`);
      const miss = missingPackages(code, edit.environment);
      if (miss.length) errors.push(`the code imports ${miss.join(", ")}, which the declared environment does not list`);
      break;
    }
    case "cut": {
      if (!definesOperator(edit.frontCode)) errors.push("the front part does not define class ProcessTupleOperator");
      if (!definesOperator(edit.backCode)) errors.push("the back part does not define class ProcessTupleOperator");
      if (!edit.passes.length) errors.push("a cut must declare the columns it passes across the uplink");
      const extra = columnsRead(edit.backCode).filter(c => !edit.passes.includes(c));
      if (extra.length) errors.push(`the back part reads ${extra.join(", ")}, which the cut does not pass`);
      const miss = missingPackages(edit.backCode, edit.environment);
      if (miss.length)
        errors.push(`the back part imports ${miss.join(", ")}, which the declared environment does not list`);
      break;
    }
  }
  return errors;
}
