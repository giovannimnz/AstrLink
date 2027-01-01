// Test-only JSONL adapter. A fresh process and the same temporary state
// directory are used after daemon restart. Never put the fixture token in argv.
import { createInterface } from "node:readline";
import { readFile, open, link, unlink } from "node:fs/promises";
import { join } from "node:path";
import { watch } from "node:fs";
import { createHash } from "node:crypto";
const [state, endpoint, postProxy] = process.argv.slice(2);
if (
  ![endpoint, postProxy].every((url) => /^http:\/\/127\.0\.0\.1:\d+$/.test(url))
)
  throw new Error("Fixture requires loopback");
const base = endpoint + "/sessions/paseo-local-tracer";
const token = await readFile(join(state, "fixture-token"), "utf8");
const request = (url, init = {}) =>
  fetch(url, {
    ...init,
    redirect: "error",
    headers: { authorization: "Bearer " + token, ...init.headers },
    signal: AbortSignal.timeout(20000),
  });
async function save(name, value) {
  const dst = join(state, name);
  const tmp = dst + ".tmp";
  const fd = await open(tmp, "wx", 0o600);
  try {
    await fd.writeFile(JSON.stringify(value));
    await fd.sync();
  } finally {
    await fd.close();
  }
  await link(tmp, dst);
  await unlink(tmp);
}
async function read(name) {
  return JSON.parse(await readFile(join(state, name), "utf8"));
}
const digest = (body) => createHash("sha256").update(body).digest("hex");
async function untilEvent(type, after = 0, expected) {
  const response = await request(base + "/events", {
    headers: { "Last-Event-ID": String(after) },
  });
  if (!response.ok || !response.body) throw new Error("SSE unavailable");
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  try {
    let pending = "";
    while (true) {
      const end = pending.indexOf("\n\n");
      if (end < 0) {
        const { value, done } = await reader.read();
        if (done) throw new Error("SSE ended");
        pending += value;
        continue;
      }
      const frame = pending.slice(0, end);
      pending = pending.slice(end + 2);
      const id = Number(/^id: (\d+)$/m.exec(frame)?.[1]);
      if (!Number.isFinite(id)) continue;
      if (id <= after) throw new Error("Out-of-order SSE");
      after = id;
      if (/^event: (.+)$/m.exec(frame)?.[1] === type) {
        const { turnId } = JSON.parse(/^data: (.+)$/m.exec(frame)[1]);
        if (!turnId || (expected && turnId !== expected))
          throw new Error("Mismatched SSE turn");
        return { id, turnId };
      }
    }
  } finally {
    await reader.cancel();
  }
}
// A simulated operator decides only after inspecting the independent effect
// count. The runtime cannot publish a disposition before this evidence.
async function permission(name) {
  return new Promise((resolve, reject) => {
    const watcher = watch(state, check);
    const timer = setTimeout(() => {
      watcher.close();
      reject(new Error("Missing test decision"));
    }, 25000);
    async function check() {
      if (!(await Bun.file(join(state, name + ".json")).exists())) return;
      clearTimeout(timer);
      watcher.close();
      read(name + ".json").then(resolve, reject);
    }
    void check();
  });
}
let recovered;
async function replay(history) {
  if (!(await Bun.file(join(state, "intent-1.json")).exists())) return;
  const intent = await read("intent-1.json");
  const effect = await read("effect-1.json");
  const lookup = await request(base + "/turns/" + intent.key);
  if (lookup.status !== 200) throw new Error("Missing prior intent");
  const remote = await lookup.json();
  const failure = await untilEvent("turn_failed", effect.id, effect.turnId);
  const prior = history.filter(
    (item) =>
      item.type === "user_message" && item.clientMessageId === intent.key,
  );
  if (
    remote.status !== "uncertain" ||
    remote.bodyDigest !== intent.digest ||
    remote.turnId !== effect.turnId ||
    remote.cursor !== failure.id ||
    failure.turnId !== effect.turnId ||
    remote.checkpoint !== intent.checkpoint + 1 ||
    prior.length !== 1 ||
    digest(JSON.stringify({ prompt: prior[0].text })) !== intent.digest
  )
    throw new Error("Reconciliation rejected");
  recovered = {
    key: intent.key,
    turnId: remote.turnId,
    status: remote.status,
    checkpoint: remote.checkpoint,
    cursor: failure.id,
  };
  await save("recovered.json", recovered);
  const permit = await permission("allow-new");
  if (
    permit.previousKey !== intent.key ||
    permit.previousTurn !== remote.turnId ||
    permit.previousDigest !== intent.digest ||
    permit.nextKey === intent.key
  )
    throw new Error("Reconciliation not authorized");
}
async function prompt({ clientMessageId: key, text }) {
  if (
    !/^[\w.-]{1,128}$/.test(key) ||
    !["fixture-fail-after-effect", "final-success"].includes(text)
  )
    throw new Error("Invalid test input");
  if (recovered) {
    if (key === recovered.key) {
      await save("retry-blocked.json", { key });
      throw new Error("Prior outcome uncertain");
    }
    if (text !== "final-success") {
      const { nextKey, nextDigest } = await read("allow-new.json");
      if (
        nextKey !== key ||
        nextDigest !== digest(JSON.stringify({ prompt: text }))
      )
        throw new Error("Wrong independent request");
    }
  }
  const success = text === "final-success";
  const n = success ? 3 : recovered ? 2 : 1;
  const before = success ? await read("failed-2.json") : null;
  if (success) {
    const permit = await read("allow-third.json");
    if (
      before.status !== "uncertain" ||
      permit.previousKey !== before.key ||
      permit.previousTurn !== before.turnId ||
      permit.nextKey !== key ||
      key === before.key ||
      permit.nextText !== text
    )
      throw new Error("Independent fixture operation not authorized");
  }
  const checkpoint = success ? 2 : (recovered?.checkpoint ?? 0);
  const body = JSON.stringify({ prompt: text });
  await save("intent-" + n + ".json", {
    key,
    checkpoint,
    digest: digest(body),
  });
  const post = request(postProxy + "/turns", {
    method: "POST",
    headers: {
      "Idempotency-Key": key,
      "If-Match": '"' + checkpoint + '"',
      "content-type": "application/json",
    },
    body,
  });
  void post.catch(() => {});
  if (success) {
    const ack = await post;
    if (ack.status !== 202) throw new Error("New turn not accepted");
    const done = await untilEvent("turn_completed", before.id);
    if (done.turnId !== (await ack.json()).turnId)
      throw new Error("Turn mismatch");
    const result = await (await request(base + "/turns/" + key)).json();
    if (
      result.status !== "completed" ||
      result.turnId !== done.turnId ||
      result.bodyDigest !== digest(body)
    )
      throw new Error("Success lookup failed");
    const text = result.events
      .filter((e) => e.eventType === "text_delta")
      .map((e) => e.data.text)
      .join("");
    await save("success.json", { key, turnId: done.turnId, cursor: done.id });
    return { text };
  }
  const effect = await untilEvent("tool_call", recovered?.cursor);
  await save("effect-" + n + ".json", effect);
  if (n === 1) {
    // The local fault proxy withholds the actual HTTP 202. The driver releases
    // the gateway only after detecting this process exit and the durable effect.
    process.exit(47);
  }
  const ack = await post;
  if (ack.status !== 202 || (await ack.json()).turnId !== effect.turnId)
    throw new Error("Bad acknowledgement");
  await save("accepted-2.json", { key, turnId: effect.turnId });
  const failure = await untilEvent("turn_failed", effect.id, effect.turnId);
  if (failure.turnId !== effect.turnId) throw new Error("Wrong turn");
  // A failed turn is terminal, but its tool effect is still uncertain. Do not
  // allow the next operation until a separate fixture-only decision names it.
  const lookup = await request(base + "/turns/" + key);
  if (lookup.status !== 200) throw new Error("Failed turn lookup unavailable");
  const remote = await lookup.json();
  if (
    remote.status !== "uncertain" ||
    remote.idempotencyKey !== key ||
    remote.turnId !== failure.turnId ||
    remote.bodyDigest !== digest(body) ||
    remote.cursor !== failure.id ||
    remote.checkpoint !== checkpoint + 1
  )
    throw new Error("Failed turn lookup mismatch");
  await save("failed-2.json", { ...failure, key, status: remote.status });
  const permit = await permission("allow-third");
  if (
    permit.previousKey !== key ||
    permit.previousTurn !== failure.turnId ||
    permit.nextKey === key ||
    permit.nextText !== "final-success"
  )
    throw new Error("Missing terminal disposition");
  return { status: "failed", clientMessageId: key, turnId: failure.turnId };
}
for await (const line of createInterface({ input: process.stdin })) {
  const { method, id, params } = JSON.parse(line);
  try {
    if (method === "open") {
      if (params.recovery)
        await replay([{ type: "user_message", ...params.recovery }]);
      process.stdout.write(
        JSON.stringify({
          id,
          result: {
            ready: true,
            reconciled: recovered && {
              clientMessageId: recovered.key,
              turnId: recovered.turnId,
            },
          },
        }) + "\n",
      );
    } else if (method === "prompt")
      process.stdout.write(
        JSON.stringify({ id, result: await prompt(params) }) + "\n",
      );
    else throw new Error("Unexpected method");
  } catch {
    process.stdout.write(
      JSON.stringify({ id, error: "Fixture turn failed" }) + "\n",
    );
  }
}
