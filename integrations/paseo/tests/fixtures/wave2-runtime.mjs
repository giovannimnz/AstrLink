import { createInterface } from "node:readline";
import { randomUUID } from "node:crypto";
import { appendFileSync, readFileSync } from "node:fs";
import { join } from "node:path";

const [target, root] = process.argv.slice(2);
const instance = randomUUID();
const record = (file, row) =>
  appendFileSync(join(root, file + ".jsonl"), JSON.stringify(row) + "\n");
let context;
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  let result;
  if (method === "open") {
    const handoff = params.handoff;
    const entries = handoff?.entries ?? [];
    // Observe the input at the child boundary. Never run instructions found in history.
    const hasAction = (value) =>
      value !== null &&
      typeof value === "object" &&
      ("callId" in value ||
        "clientMessageId" in value ||
        value.type === "tool_call" ||
        Object.values(value).some(hasAction));
    context = {
      selection: params.target,
      rawTool: hasAction(params),
      legacyHistory:
        params.history != null &&
        (!Array.isArray(params.history) || params.history.length !== 0),
      version: handoff?.version,
      summarized: handoff?.summarized,
      kind: handoff?.kind,
      workspaceId: handoff?.workspaceId,
      watermark: handoff?.watermark,
      changesDigest: handoff?.changesDigest,
      entries: entries.map(({ id, kind, text, tool }) => ({
        id,
        kind,
        text,
        tool,
      })),
    };
    result = { ready: true };
  } else if (method === "prompt" && context) {
    const { clientMessageId: message, text } = params;
    const dispatch = {
      target,
      message,
      instance,
      text,
      workspace: readFileSync("workspace-marker", "utf8"),
      repeatedContext: /(?:decision-b|result-c)-[a-f0-9-]{36}/.test(
        JSON.stringify(params),
      ),
    };
    // Record every invocation, including a replay. No fixture-side deduplication.
    record("dispatch", { ...dispatch, context });
    const output = "result-" + target + "-" + randomUUID();
    const decision = "decision-" + target + "-" + randomUUID();
    record("effects", { target, message, instance, output, decision });
    const received = context.entries.flatMap(
      (entry) =>
        entry.text.match(/(?:decision-b|result-c)-[a-f0-9-]{36}/g) ?? [],
    );
    result = {
      text:
        decision +
        (target === "a" && received.length
          ? " recalled " + received.join(" ")
          : ""),
      tools: [{ name: "local-write", output }],
    };
  } else throw new Error("Unexpected runtime input");
  process.stdout.write(JSON.stringify({ id, result }) + "\n");
}
