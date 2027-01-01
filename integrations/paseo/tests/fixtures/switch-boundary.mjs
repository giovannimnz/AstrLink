import { appendFileSync, existsSync, watch, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const [runtime, scenario] = process.argv.slice(2);
const record = (marker) => appendFileSync("events", marker + "\n");
const signal = (name) => writeFileSync(name, "ready");
function gate(name) {
  return new Promise((resolve, reject) => {
    const watcher = watch(".", check);
    const timer = setTimeout(() => {
      watcher.close();
      reject(new Error("Fixture barrier timeout"));
    }, 25000);
    function check() {
      if (!existsSync(name)) return;
      watcher.close();
      clearTimeout(timer);
      resolve();
    }
    check();
  });
}
function reply(id, result) {
  process.stdout.write(JSON.stringify({ id, result }) + "\n");
}

if (runtime === "witness") {
  // Remain observable independently of the transport. Never launch a tool.
  const fallback = setTimeout(() => process.exit(43), 25000);
  const witness = createServer((socket) => {
    socket.on("error", () => socket.destroy());
    socket.on("close", () => witness.close());
    socket.write("live");
  });
  witness.on("close", () => clearTimeout(fallback));
  witness.listen(0, "127.0.0.1", () =>
    writeFileSync("descendant-live", String(witness.address().port)),
  );
} else {
  let active;
  async function handle({ id, method, params }) {
    if (method === "open") {
      record(runtime + ":open");
      reply(id, { ready: true, interrupt: true });
      return;
    }
    const key = params.clientMessageId;
    if (method === "interrupt") {
      if (!active || active.key !== key)
        throw new Error("Interrupt not correlated");
      record("interrupt:" + key);
      reply(id, { accepted: true, clientMessageId: key });
      // An unrelated frame must not settle the actual prompt.
      reply(id + 500, {
        status: "canceled",
        clientMessageId: key,
        turnId: "wrong",
        quiescent: true,
      });
      signal("ack");
      return;
    }
    if (method !== "prompt") throw new Error("Unknown request");
    record(runtime + ":dispatch:" + key);
    if (runtime === "b") {
      record("b:effect");
      reply(id, { text: "only B" });
      return;
    }
    active = { key, id };
    if (scenario === "descendant") {
      const child = spawn(
        process.execPath,
        [fileURLToPath(import.meta.url), "witness", scenario],
        { windowsHide: true, stdio: "ignore" },
      );
      child.unref();
      await gate("descendant-live");
    }
    if (scenario === "eof" || scenario === "tool") record("a:effect");
    if (scenario === "stream" || scenario === "permission")
      process.stdout.write(
        JSON.stringify({ event: scenario, clientMessageId: key }) + "\n",
      );
    record("a:held:" + scenario);
    signal("held");
    await gate("probe");
    record("a:probe");
    signal("probed");
    await gate("release");
    if (scenario === "eof") process.exit(47);
    if (scenario === "ignored") return;
    if (scenario === "cancel" || scenario === "descendant") {
      record("a:cancel-terminal");
      reply(id, {
        status: "canceled",
        clientMessageId: key,
        turnId: "fixture",
        quiescent: scenario === "cancel",
      });
      return;
    }
    record("a:terminal");
    reply(id, {
      text: "only A",
      tools:
        scenario === "tool" ? [{ name: "inert", output: "already done" }] : [],
    });
    // A second frame for the finished request must never be applied.
    reply(id, { text: "late A", tools: [{ name: "late", output: "invalid" }] });
  }
  createInterface({ input: process.stdin }).on("line", (line) => {
    void handle(JSON.parse(line)).catch(() => process.exit(42));
  });
}
