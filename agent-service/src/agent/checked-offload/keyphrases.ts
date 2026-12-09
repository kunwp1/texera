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

import { homedir } from "os";
import { join } from "path";

// The demo workflow: PubMed abstracts -> Extract keyphrases -> Count keyphrases. The extractor is a single-threaded,
// pure-Python TextRank whose word weights use the corpus IDF, so it keeps state across every abstract it sees: run on
// many workers as written, each worker's IDF comes from its own share and the counts change.

/**
 * Where the flattened abstracts live on the computing unit's machine (one JSON object per line: pmid, text). Set
 * CO_ABSTRACTS to point elsewhere; the default is ~/data/pubmed-demo/abstracts.jsonl.
 */
export const ABSTRACTS_PATH = process.env.CO_ABSTRACTS ?? join(homedir(), "data", "pubmed-demo", "abstracts.jsonl");

export function abstractsSource(path = ABSTRACTS_PATH, limit = 0): string {
  return `from pytexera import *
import json

PATH, LIMIT = ${JSON.stringify(path)}, ${limit}

class GenerateOperator(UDFSourceOperator):
    @overrides
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        with open(PATH) as f:
            for i, line in enumerate(f):
                if LIMIT and i >= LIMIT:
                    break
                d = json.loads(line)
                yield {"pmid": d["pmid"], "text": d["text"]}
`;
}

const KP_LIB = `import math, re

STOP = set("""a about above after again against all also am an and any are as at be because been before being
below between both but by can could did do does doing down during each few for from further had has have having
he her here hers herself him himself his how i if in into is it its itself just may me might more most must my
myself no nor not now of off on once only or other our ours ourselves out over own same she should so some such
than that the their theirs them themselves then there these they this those through to too under until up us
very was we were what when where which while who whom why will with within without would you your yours
yourself yourselves however therefore thus although whereas whether via using used use based study studies
results result showed show shown found among compared respectively including included associated significantly
significant observed well one two three four five several many new p vs""".split())
WORD = re.compile(r"[a-z][a-z0-9\\-]+")
SPLIT = re.compile(r"[.,;:!?()\\[\\]{}\\"']")
WINDOW, ITERS, DAMP, TOP, MAXLEN = 4, 50, 0.85, 5, 3

def phrases_of(text):
    out = []
    for clause in SPLIT.split(text.lower()):
        run = []
        for w in WORD.findall(clause):
            if w in STOP or len(w) < 3:
                if run:
                    out.append(run)
                run = []
            else:
                run.append(w)
        if run:
            out.append(run)
    res = []
    for r in out:
        for i in range(0, len(r), MAXLEN):
            res.append(tuple(r[i:i + MAXLEN]))
    return res

def doc_words(text):
    return [w for p in phrases_of(text) for w in p]

def textrank(words):
    nbr = {}
    for i, w in enumerate(words):
        for j in range(i + 1, min(i + WINDOW, len(words))):
            v = words[j]
            if v == w:
                continue
            nbr.setdefault(w, {}).setdefault(v, 0)
            nbr.setdefault(v, {}).setdefault(w, 0)
            nbr[w][v] += 1
            nbr[v][w] += 1
    if not nbr:
        return {}
    out_w = {w: sum(e.values()) for w, e in nbr.items()}
    pr = {w: 1.0 for w in nbr}
    for _ in range(ITERS):
        pr = {w: (1 - DAMP) + DAMP * sum(pr[v] * c / out_w[v] for v, c in e.items()) for w, e in nbr.items()}
    return pr

def top_phrases(text, idf):
    pr = textrank(doc_words(text))
    score = {w: s * idf(w) for w, s in pr.items()}
    cands = {p: sum(score.get(w, 0) for w in p) for p in set(phrases_of(text))}
    best = sorted(cands.items(), key=lambda x: (-x[1], x[0]))[:TOP]
    return "; ".join(" ".join(p) for p, _ in best)
`;

/** The operator as the scientist wrote it: buffer every abstract, compute the corpus IDF, then rank each abstract. */
export const EXTRACT_KEYPHRASES = `from pytexera import *
${KP_LIB}
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.docs = []

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        self.docs.append((tuple_["pmid"], tuple_["text"]))
        if False:
            yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        # corpus IDF over every abstract this operator saw
        df = {}
        for _, text in self.docs:
            for w in set(doc_words(text)):
                df[w] = df.get(w, 0) + 1
        n = len(self.docs)
        idf = lambda w: math.log((n + 1) / (df.get(w, 0) + 1)) + 1
        for pmid, text in self.docs:
            yield {"pmid": pmid, "phrases": top_phrases(text, idf)}
`;

/** The consumer: how many abstracts each keyphrase appears in; the 200 most frequent go to the result panel. */
export const COUNT_KEYPHRASES = `from pytexera import *

def region_output(rows):
    out = {}
    for r in rows:
        for p in str(r["phrases"]).split("; "):
            if p:
                out[p] = out.get(p, 0) + 1
    return out

class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.rows = []

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        self.rows.append({"phrases": tuple_["phrases"]})
        if False:
            yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        counts = region_output(self.rows)
        for phrase, n in sorted(counts.items(), key=lambda x: (-x[1], x[0]))[:200]:
            yield {"keyphrase": phrase, "abstracts": n}
`;

/** A correct split, for tests and as a reference: corpus statistics on-prem, ranking anywhere. */
export const KP_FRONT = `from pytexera import *
${KP_LIB}
import json
class ProcessTupleOperator(UDFOperatorV2):
    def open(self):
        self.docs = []

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        self.docs.append((tuple_["pmid"], tuple_["text"]))
        if False:
            yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        df = {}
        for _, text in self.docs:
            for w in set(doc_words(text)):
                df[w] = df.get(w, 0) + 1
        n = len(self.docs)
        for pmid, text in self.docs:
            ws = set(doc_words(text))
            yield {"pmid": pmid, "text": text,
                   "idf": json.dumps({w: math.log((n + 1) / (df.get(w, 0) + 1)) + 1 for w in ws})}
`;

export const KP_BACK = `from pytexera import *
${KP_LIB}
import json
class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        table = json.loads(tuple_["idf"])
        yield {"pmid": tuple_["pmid"], "phrases": top_phrases(tuple_["text"], lambda w: table.get(w, 1.0))}
`;
