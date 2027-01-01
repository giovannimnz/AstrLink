import { createInterface } from "node:readline";
import { appendFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
const label = process.argv[2];
const scenario = process.argv[3];
let history = [];
for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line);
  if (scenario && request.method === scenario) {
    // Keep an exclusive loopback listener alive until the child really exits.
    // A bounded fallback keeps the deliberately broken RED run from hanging.
    const witness = createServer();
    witness.listen(0, "127.0.0.1");
    await once(witness, "listening");
    writeFileSync("silent-port", String(witness.address().port));
    await delay(8000);
    writeFileSync("late-effect", "unexpected");
    witness.close();
  }
  let result;
  if (request.method === "open") {
    history = request.params.handoff?.entries ?? request.params.history;
    if (scenario === "capture-handoff")
      appendFileSync(
        "native-handoff.jsonl",
        JSON.stringify(request.params.handoff) + "\n",
      );
    result = { ready: true };
  } else if (request.method === "prompt") {
    const key = request.params.clientMessageId;
    if (!key) throw new Error("Missing logical message ID");
    // Record every dispatch, including duplicates. The provider owns deduplication.
    appendFileSync("observed.jsonl", JSON.stringify(key) + "\n");
    if (key === "first-id" && scenario) {
      if (scenario === "eof") process.exit(42);
      const failure = {
        status: scenario === "uncertain" ? "uncertain" : "failed",
        clientMessageId: scenario === "wrong-client" ? "other-id" : key,
        turnId: "fixture-turn",
      };
      process.stdout.write(
        JSON.stringify({
          id: scenario === "wrong-request" ? request.id + 1 : request.id,
          result: failure,
        }) + "\n",
      );
      continue;
    }
    result = {
      text: `${label}: ${request.params.text}; history=${history.length}`,
      tools: [{ name: "fixture-tool", output: "completed once" }],
    };
  } else {
    process.stdout.write(
      JSON.stringify({ id: request.id, error: "unsupported method" }) + "\n",
    );
    continue;
  }
  process.stdout.write(JSON.stringify({ id: request.id, result }) + "\n");
}
