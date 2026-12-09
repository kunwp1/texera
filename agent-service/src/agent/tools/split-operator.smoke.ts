// Manual smoke test (not a unit test): runs splitOperator directly on a saved workflow, without the LLM.
// bun run src/agent/tools/split-operator.smoke.ts <wid> <form> <site|-|auto> ; token from TEXERA_TOKEN, workers W
import { WorkflowState } from "../workflow-state";
import { createSplitOperatorTool } from "./split-operator";

const [wid, form, site] = [Number(process.argv[2]), process.argv[3] as any, process.argv[4]];
const token = process.env.TEXERA_TOKEN!;
const res = await fetch(`http://localhost:8080/api/workflow/${wid}`, { headers: { Authorization: `Bearer ${token}` } });
const wf: any = await res.json();
const ws = new WorkflowState();
ws.setWorkflowContent(typeof wf.content === "string" ? JSON.parse(wf.content) : wf.content);
const byName = (n: string) => ws.getAllOperators().find(o => o.customDisplayName === n)!.operatorID;
const t = createSplitOperatorTool({
  workflowState: ws,
  getConfig: () => ({ userToken: token, workflowId: wid, computingUnitId: Number(process.env.CUID ?? 1) }),
});
const out = await (t as any).execute(
  {
    operatorId: byName(process.env.OP ?? "STAR two-pass"),
    form,
    workers: Number(process.env.W ?? 1),
    multicore: process.env.MC === "1",
    regionOutputOperatorId: byName(process.env.RO ?? "Count reads per bin"),
    site: site && site !== "-" && site !== "auto" ? site : undefined,
    where: site === "-" ? "computing-unit" : site === "auto" ? "auto" : "cloud",
    run: true,
  },
  { abortSignal: undefined }
);
console.log(typeof out === "string" ? out : JSON.stringify(out));
console.log(
  "OPS",
  ws
    .getAllOperators()
    .map(o => `${o.operatorID.slice(-12)}:${o.customDisplayName}:w${o.operatorProperties.workers}`)
    .join(" | ")
);
console.log("SITES", JSON.stringify(ws.getSettings().operatorSites));
