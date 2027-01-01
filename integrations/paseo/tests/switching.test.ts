import { ConversationJournal } from "../server/journal.js";
import { afterEach, expect, test } from "bun:test";
import type {
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
  ProviderPersistence,
} from "@getpaseo/plugin/server/provider";
import { mkdtemp, writeFile, readFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createCompositeProvider } from "../index.server.js";

const script = String.raw`
import {appendFileSync} from 'node:fs';
import {createInterface} from 'node:readline';
const name=process.argv.at(-1);
for await (const line of createInterface({input:process.stdin})){
 const {id,method,params}=JSON.parse(line);
 appendFileSync('wire',JSON.stringify({name,method,params})+'\n');
 if (name==='bad') process.exit(1);
 if (method==='prompt'&&params.text==='eof') process.exit(2);
 const result=method==='open'?{ready:true}:{text:'answer-'+name,tools:[{name:'test',output:params.text==='big-tool'?'u'.repeat(3200):'changed-'+name}]};
 process.stdout.write(JSON.stringify({id,result})+'\n')
}
`;
const previous = process.env.ASTRLINK_PASEO_CONFIG;
const clients: ProviderConnection[] = [];
afterEach(async () => {
  for (const client of clients.splice(0)) await client.close();
  if (previous == null) delete process.env.ASTRLINK_PASEO_CONFIG;
  else process.env.ASTRLINK_PASEO_CONFIG = previous;
});
const selection = (id: string) => ({
  runtime: id,
  provider: "p",
  account: "account-" + id,
  model: "m-" + id,
});
async function setup() {
  const cwd = await mkdtemp(join(tmpdir(), "switch-tests-"));
  const config = join(cwd, "targets.json");
  const stateDirectory = join(cwd, "state");
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory,
      defaultTargetId: "a",
      targets: ["a", "b", "c", "bad"].map((id) => ({
        id,
        ...selection(id),
        label: id,
        contextBytes: 65536,
        transport: {
          kind: "jsonl",
          command: process.execPath,
          args: ["-e", script, id],
        },
      })),
    }),
  );
  process.env.ASTRLINK_PASEO_CONFIG = config;
  const wire = async () =>
    (await readFile(join(cwd, "wire"), "utf8"))
      .trim()
      .split("\n")
      .map((l) => JSON.parse(l));
  return { cwd, stateDirectory, wire, config };
}
async function connect(
  cwd: string,
  persistence?: ProviderPersistence,
  bindings: Parameters<typeof createCompositeProvider>[0] = {},
  expectRejected = false,
) {
  const client = await createCompositeProvider(bindings).connect({
    versions: [1],
    capabilities: [
      "session.persistence",
      "session.configure",
      "prompt.message",
    ],
  });
  clients.push(client);
  const events: ProviderEvent[] = [];
  client.onEvent((event) => events.push(event));
  let serial = 0;
  async function run(input: ProviderInput) {
    const offset = events.length;
    let off = () => {};
    let timer: ReturnType<typeof setTimeout>;
    try {
      const done = new Promise<void>((resolve, reject) => {
        timer = setTimeout(
          () => reject(new Error("Missing terminal for " + input.type)),
          5000,
        );
        let turnId: string | undefined;
        off = client.onEvent((e) => {
          if (
            input.type === "session.prompt" &&
            e.type === "session.prompt_result" &&
            input.sessionId === e.sessionId &&
            input.prompt.clientMessageId === e.clientMessageId &&
            e.result.type === "turn"
          )
            turnId = e.result.turnId;
          if (
            ("requestId" in input &&
              (e.type === "request.failed" || e.type === "request.completed") &&
              e.requestId === input.requestId) ||
            (input.type === "session.prompt" &&
              ((e.type === "session.turn" &&
                e.turnId === turnId &&
                e.sessionId === input.sessionId &&
                e.state !== "started") ||
                (e.type === "session.prompt_result" &&
                  e.clientMessageId === input.prompt.clientMessageId &&
                  e.sessionId === input.sessionId &&
                  e.result.type === "failed")))
          )
            resolve();
        });
      });
      await client.send(input);
      await done;
      return events.slice(offset);
    } finally {
      clearTimeout(timer!);
      off();
    }
  }
  const send = (text: string, id: string) =>
    run({
      type: "session.prompt",
      sessionId: "s",
      prompt: {
        clientMessageId: id,
        delivery: "auto",
        input: { type: "message", content: [{ type: "text", text }] },
      },
    });
  const select = (id: string, op?: string, generation?: number) =>
    run({
      type: "session.configure",
      requestId: "req-" + ++serial,
      sessionId: "s",
      changes: {
        settings: {
          ...selection(id),
          ...(op
            ? { operationId: op, expectedGeneration: String(generation) }
            : {}),
        },
      },
    });
  const opened = await run({
    type: "session.open",
    requestId: "open",
    sessionId: "s",
    history: "replay",
    config: {
      cwd,
      env: { PASEO_AGENT_ID: "agent" },
      mcpServers: {},
      settings: {},
      persist: true,
    },
    persistence,
  });
  expect(opened.at(-1)?.type).toBe(
    expectRejected ? "request.failed" : "request.completed",
  );
  return {
    client,
    run,
    events,
    send,
    select,
    snapshot: () =>
      events.filter((e) => e.type === "session.persistence").at(-1)
        ?.persistence ??
      events.find((e) => e.type === "session.opened")!.persistence,
  };
}
test("A-B-C-A opens a fresh inert segment with all intervening results and never redispatches an old ID", async () => {
  const { cwd, wire } = await setup();
  const host = await connect(cwd);
  await host.send("decision-a", "turn-a");
  for (const id of ["b", "c", "a"]) {
    expect((await host.select(id)).at(-1)?.type).toBe("request.completed");
    expect((await host.send("duplicate", "turn-a")).at(-1)).toMatchObject({
      result: { type: "failed", error: { code: "DUPLICATE_MESSAGE" } },
    });
    await host.send("decision-" + id, "turn-new-" + id);
  }
  const records = await wire();
  expect(
    records.filter((x) => x.method === "prompt").map((x) => x.params.text),
  ).toEqual(["decision-a", "decision-b", "decision-c", "decision-a"]);
  const last = records.filter((x) => x.method === "open").at(-1);
  expect(last.params.handoff).toMatchObject({
    kind: "historical_data",
    watermark: 9,
  });
  expect(
    last.params.handoff.entries.map((e: { text: string }) => e.text),
  ).toEqual([
    "decision-a",
    "changed-a",
    "answer-a",
    "decision-b",
    "changed-b",
    "answer-b",
    "decision-c",
    "changed-c",
    "answer-c",
  ]);
  expect(JSON.stringify(last.params.handoff)).not.toContain("turn-new-");
}, 20000);
test("failed preparation leaves the source selected and no destination prompt runs", async () => {
  const { cwd, wire } = await setup();
  const host = await connect(cwd);
  await host.send("first", "id1");
  expect((await host.select("bad")).at(-1)?.type).toBe("request.failed");
  expect(host.snapshot()?.data).toMatchObject({ generation: 0 });
  await host.send("second", "id2");
  expect(
    (await wire()).filter((x) => x.method === "prompt").map((x) => x.name),
  ).toEqual(["a", "a"]);
}, 15000);
test("switch operation IDs survive reopen and reject stale generations or retargeted retries", async () => {
  const { cwd, wire } = await setup();
  const host = await connect(cwd);
  expect((await host.select("a", "noop", 0)).at(-1)?.type).toBe(
    "request.failed",
  );
  expect((await host.select("b", "op1", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  expect((await host.select("c", "op2", 1)).at(-1)?.type).toBe(
    "request.completed",
  );
  const saved = host.snapshot();
  await host.client.close();
  const next = await connect(cwd, saved);
  expect((await next.select("b", "op1", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  expect((await next.select("a", "op1", 0)).at(-1)?.type).toBe(
    "request.failed",
  );
  expect((await next.select("a", "op3", 1)).at(-1)?.type).toBe(
    "request.failed",
  );
  expect(next.snapshot()?.data).toMatchObject({ generation: 2 });
  expect((await next.send("still C", "turn-c")).at(-1)).toMatchObject({
    state: "completed",
  });
  const log = await wire();
  expect(log.filter((e) => e.name === "b" && e.method === "open")).toHaveLength(
    1,
  );
  expect(log.filter((e) => e.method === "prompt").map((e) => e.name)).toEqual([
    "c",
  ]);
}, 15000);
test("uncertain effect blocks switching, even if another connection resumes the transcript", async () => {
  const { cwd, wire } = await setup();
  const host = await connect(cwd);
  expect((await host.send("eof", "id1")).at(-1)).toMatchObject({
    state: "failed",
  });
  expect((await host.select("b")).at(-1)?.type).toBe("request.failed");
  const state = host.snapshot();
  await host.client.close();
  const next = await connect(cwd, state);
  expect((await next.select("b")).at(-1)?.type).toBe("request.failed");
  expect((await wire()).filter((x) => x.method === "prompt")).toHaveLength(1);
}, 15000);

test("stale transport and a rebound account cannot reuse a valid restore pointer", async () => {
  const { cwd, wire, config } = await setup();
  const first = await connect(cwd);
  await first.send("bound to A", "a-one");
  const stale = await connect(cwd, first.snapshot());
  expect((await first.select("b", "op", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  expect((await stale.select("a")).at(-1)?.type).toBe("request.failed");
  expect((await stale.select("c", "competing", 0)).at(-1)?.type).toBe(
    "request.failed",
  );
  expect((await stale.send("blocked", "alias")).at(-1)).toMatchObject({
    state: "failed",
  });
  const current = first.snapshot();
  await first.client.close();
  await stale.client.close();
  const settings = JSON.parse(await readFile(config, "utf8"));
  settings.targets[1].account = "changed-account";
  await writeFile(config, JSON.stringify(settings));
  const denied = await connect(cwd, current, {}, true);
  expect(denied.events.map((e) => e.type)).toEqual(["request.failed"]);
  expect(
    (await wire()).filter((e) => e.method === "prompt").map((e) => e.name),
  ).toEqual(["a"]);
}, 25000);

for (const limit of ["missing", "null", "small", "undefined-meter"] as const) {
  test(
    "capacity " +
      limit +
      " blocks B before open, leaving A and its transcript intact",
    async () => {
      const { cwd, config, wire } = await setup();
      const settings = JSON.parse(await readFile(config, "utf8"));
      if (limit === "missing") delete settings.targets[1].contextBytes;
      if (limit === "null") settings.targets[1].contextBytes = null;
      if (limit === "small") settings.targets[1].contextBytes = 16;
      await writeFile(config, JSON.stringify(settings));
      const host = await connect(
        cwd,
        undefined,
        limit === "undefined-meter"
          ? {
              resolveLimits: (id) =>
                id === "b"
                  ? undefined
                  : {
                      contextTokens: 65536,
                      reservedOutputTokens: 32,
                      reservedToolTokens: 32,
                      measureTokens: (s) => Buffer.byteLength(s),
                    },
            }
          : {},
      );
      await host.send("decisão", "first");
      const before = host.snapshot();
      const change = await host.select("b");
      expect(change.at(-1)).toMatchObject({
        type: "request.failed",
        error: { code: "context_required" },
      });
      expect(host.snapshot()).toEqual(before);
      expect((await host.send("continue", "last")).at(-1)).toMatchObject({
        state: "completed",
      });
      expect((await wire()).map((e) => [e.name, e.method])).toEqual([
        ["a", "open"],
        ["a", "prompt"],
        ["a", "prompt"],
      ]);
      expect(
        host.events.filter((e) => e.type === "timeline.item"),
      ).toHaveLength(6);
    },
    20000,
  );
}

test("exact UTF-8 capacity accepted, overage and images denied without a new segment or effect", async () => {
  const { cwd, wire } = await setup();
  let ceiling = 4;
  const host = await connect(cwd, undefined, {
    resolveLimits: () => ({
      contextTokens: ceiling,
      reservedToolTokens: 1,
      reservedOutputTokens: 1,
      measureTokens: (s) => Buffer.byteLength(s),
    }),
  });
  expect((await host.send("éx", "too-large")).at(-1)).toMatchObject({
    state: "failed",
    error: { code: "context_required" },
  });
  const media = await host.run({
    type: "session.prompt",
    sessionId: "s",
    prompt: {
      delivery: "auto",
      clientMessageId: "image",
      input: {
        type: "message",
        content: [{ type: "image", data: "AA==", mimeType: "image/png" }],
      },
    },
  });
  expect(media.at(-1)).toMatchObject({
    type: "session.prompt_result",
    result: { type: "failed", error: { code: "context_required" } },
  });
  expect(host.events.filter((e) => e.type === "timeline.item")).toHaveLength(0);
  expect((await host.send("é", "exact")).at(-1)).toMatchObject({
    state: "completed",
  });
  ceiling = 65536;
  expect((await host.send("next", "new")).at(-1)).toMatchObject({
    state: "completed",
  });
  const log = await wire();
  expect(log.filter((e) => e.method === "open")).toHaveLength(1);
  expect(
    log.filter((e) => e.method === "prompt").map((e) => e.params.text),
  ).toEqual(["é", "next"]);
}, 20000);

test("a ready JSONL child without a recovery receipt cannot authorize another effect", async () => {
  const { cwd, wire, config } = await setup();
  const settings = JSON.parse(await readFile(config, "utf8"));
  settings.targets[0].transport.recoverOnOpen = true;
  await writeFile(config, JSON.stringify(settings));
  const first = await connect(cwd);
  await first.send("eof", "lost");
  const pointer = first.snapshot();
  await first.client.close();
  let approvals = 0;
  const reopened = await connect(cwd, pointer, {
    verifyRecovery: async () => {
      approvals++;
      return true;
    },
  });
  expect((await reopened.send("new request", "new")).at(-1)).toMatchObject({
    state: "failed",
  });
  expect((await reopened.select("b")).at(-1)?.type).toBe("request.failed");
  const rows = await wire();
  expect(rows.filter((e) => e.method === "open")).toHaveLength(2);
  expect(rows.filter((e) => e.method === "prompt")).toHaveLength(1);
  expect(approvals).toBe(0);
}, 20000);

for (const evidence of ["receipt_only", "portable_result"] as const) {
  test(
    "restored tool evidence " +
      evidence +
      " controls transfer independently of display text",
    async () => {
      const { cwd, stateDirectory, wire } = await setup();
      const sessionId = "journal",
        pointer = { version: 1, data: { sessionId, generation: 0 } };
      const journal = new ConversationJournal({
        agentId: "agent",
        sessionId,
        cwd,
        stateDirectory,
      });
      const text = "Effect verified by the server";
      try {
        await journal.create("a");
        await journal.append({
          sessionId,
          type: "timeline.item",
          toolEvidence: evidence,
          item: {
            type: "tool_call",
            id: "harness.key.2",
            name: "write",
            callId: "private",
            status: "completed",
            error: null,
            detail: { type: "plain_text", text },
          },
        });
      } finally {
        journal.close();
      }
      const manifest = journal.base + ".json";
      const original = await readFile(manifest, "utf8");
      const mutated = JSON.parse(original);
      mutated.records[0].toolEvidence =
        evidence === "receipt_only" ? "portable_result" : "receipt_only";
      await writeFile(manifest, JSON.stringify(mutated));
      const tampered = await connect(cwd, pointer, {}, true);
      expect(tampered.events.map((e) => e.type)).toEqual(["request.failed"]);
      await writeFile(manifest, original);
      const restored = await connect(cwd, pointer);
      const change = await restored.select("b");
      if (evidence === "receipt_only") {
        expect(change.at(-1)).toMatchObject({
          type: "request.failed",
          error: { code: "context_required" },
        });
        expect(await Bun.file(join(cwd, "wire")).exists()).toBe(false);
      } else {
        expect(change.at(-1)?.type).toBe("request.completed");
        const rows = await wire();
        expect(rows).toHaveLength(1);
        expect(rows[0].params.handoff.entries).toEqual([
          { id: "s1.1", kind: "tool_result", text, tool: "write" },
        ]);
        expect(JSON.stringify(rows[0].params.handoff)).not.toContain("private");
      }
    },
    20000,
  );
}

test("a historical operation cannot be rebound to an incompatible account", async () => {
  const { cwd, wire, config } = await setup();
  const first = await connect(cwd);
  expect((await first.select("b", "op-B", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  expect((await first.select("c", "op-C", 1)).at(-1)?.type).toBe(
    "request.completed",
  );
  expect((await first.select("b", "op-B", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  const snapshot = first.snapshot();
  await first.client.close();
  const changed = JSON.parse(await readFile(config, "utf8"));
  changed.targets[1].account = "changed-b";
  await writeFile(config, JSON.stringify(changed));
  const current = await connect(cwd, snapshot);
  const result = await current.run({
    type: "session.configure",
    sessionId: "s",
    requestId: "replay-B",
    changes: {
      settings: {
        ...selection("b"),
        account: "changed-b",
        operationId: "op-B",
        expectedGeneration: "0",
      },
    },
  });
  expect(result.at(-1)?.type).toBe("request.failed");
  expect(current.snapshot()?.data).toMatchObject({ generation: 2 });
  expect((await current.send("confirm C", "c-only")).at(-1)).toMatchObject({
    state: "completed",
  });
  expect(
    (await wire()).filter((x) => x.method === "prompt").map((x) => x.name),
  ).toEqual(["c"]);
}, 20000);
test("the next prompt cannot retroactively compact the installed history", async () => {
  const { cwd, wire } = await setup();
  const host = await connect(cwd, undefined, {
    resolveLimits: (id) => ({
      contextTokens: id === "b" ? 5000 : 65536,
      reservedOutputTokens: 100,
      reservedToolTokens: 100,
      compactToolOutputs: true,
      measureTokens: (s) => Buffer.byteLength(s),
    }),
  });
  await host.send("big-tool", "origin");
  expect((await host.select("b", "select-b", 0)).at(-1)?.type).toBe(
    "request.completed",
  );
  const installed = (await wire()).find(
    (e) => e.name === "b" && e.method === "open",
  );
  expect(installed.params.handoff.summarized).toEqual([]);
  expect(installed.params.handoff.entries[1].text).toHaveLength(3200);
  expect(
    (await host.send("x".repeat(2500), "would-recompress")).at(-1),
  ).toMatchObject({ state: "failed", error: { code: "context_required" } });
  expect((await host.send("ok", "allowed")).at(-1)).toMatchObject({
    state: "completed",
  });
  expect(
    (await wire())
      .filter((e) => e.name === "b" && e.method === "prompt")
      .map((e) => e.params.text),
  ).toEqual(["ok"]);
}, 20000);
