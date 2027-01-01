import { afterEach, expect, test } from "bun:test";
import { mkdtemp, writeFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import {
  ProviderEventSchema,
  type ProviderConnection,
  type ProviderInput,
  type ProviderEvent,
  type ProviderSessionConfig,
} from "@getpaseo/plugin/server/provider";
import contribute, { createCompositeProvider } from "../index.server.js";

const previous = process.env.ASTRLINK_PASEO_CONFIG;
let connection: ProviderConnection | undefined;
afterEach(async () => {
  try {
    await connection?.close();
  } finally {
    connection = undefined;
    if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
    else process.env.ASTRLINK_PASEO_CONFIG = previous;
  }
});

function target(id: string) {
  return {
    id,
    runtime: "runtime-" + id,
    provider: "provider-" + id,
    account: "account-" + id,
    model: "model-" + id,
    label: "Account " + id,
    contextBytes: 65536,
    transport: {
      kind: "jsonl",
      command: process.execPath,
      args: [join(import.meta.dir, "fixtures/runtime.mjs"), id],
    },
  };
}
async function configFile(targets = [target("a"), target("b")]) {
  const cwd = await mkdtemp(join(tmpdir(), "paseo-contract-"));
  const file = join(cwd, "config.json");
  await writeFile(
    file,
    JSON.stringify({
      defaultTargetId: "a",
      targets,
      stateDirectory: join(cwd, "state"),
    }),
  );
  process.env.ASTRLINK_PASEO_CONFIG = file;
  return cwd;
}

async function fixture() {
  const cwd = await configFile();
  const registrations: ReturnType<typeof createCompositeProvider>[] = [];
  contribute({
    registerProvider: (provider: ReturnType<typeof createCompositeProvider>) =>
      registrations.push(provider),
  } as unknown as Parameters<typeof contribute>[0]);
  expect(registrations.map((r) => r.id)).toEqual(["astrlink-composite"]);
  const client = (connection = await registrations[0]!.connect({
    versions: [1],
    capabilities: [
      "prompt.message",
      "session.persistence",
      "session.configure",
    ],
  }));
  const events: ProviderEvent[] = [];
  client.onEvent((event) => events.push(ProviderEventSchema.parse(event)));
  const config: ProviderSessionConfig = {
    cwd,
    env: { PASEO_AGENT_ID: "agent" },
    mcpServers: {},
    settings: {},
    persist: true,
  };
  const open = {
    type: "session.open",
    requestId: "open",
    sessionId: "outer",
    config,
    history: "replay",
  } as const;
  const configure = (
    changes: Extract<ProviderInput, { type: "session.configure" }>["changes"],
  ) =>
    ({
      type: "session.configure",
      sessionId: "outer",
      requestId: "configure",
      changes,
    }) as const;
  async function send(input: ProviderInput) {
    const offset = events.length;
    let resolve!: () => void, reject!: (err: Error) => void;
    const promise = new Promise<void>((done, fail) => {
      resolve = done;
      reject = fail;
    });
    let turnId: string | undefined;
    let last = "none";
    const unsubscribe = client.onEvent((event) => {
      if ("requestId" in input) {
        if (!("requestId" in event) || event.requestId !== input.requestId)
          return;
        last = event.type;
        if (
          event.type === "request.completed" ||
          event.type === "request.failed"
        )
          resolve();
        return;
      }
      if (
        input.type !== "session.prompt" ||
        !("sessionId" in event) ||
        event.sessionId !== input.sessionId
      )
        return;
      if (
        event.type === "session.prompt_result" &&
        event.clientMessageId === input.prompt.clientMessageId
      ) {
        last = event.type + "." + event.result.type;
        if (event.result.type === "failed") resolve();
        if (event.result.type === "turn") turnId = event.result.turnId;
      }
      if (
        event.type === "session.turn" &&
        turnId !== undefined &&
        event.turnId === turnId
      ) {
        last = event.type + "." + event.state;
        if (event.state !== "started") resolve();
      }
    });
    const timeout = setTimeout(
      () =>
        reject(
          new Error("Missing terminal for " + input.type + " after " + last),
        ),
      3000,
    );
    try {
      await client.send(input);
      await promise;
      return events.slice(offset);
    } finally {
      clearTimeout(timeout);
      unsubscribe();
    }
  }
  return { cwd, send, open, configure, events, client };
}

test("server catalog rejects ambiguous tuples and credential-shaped display fields", async () => {
  for (const bad of [
    { ...target("a"), id: "b" },
    { ...target("b"), label: "Bearer synthetic-test-only" },
    { ...target("b"), account: "sk-test-only-example" },
  ]) {
    await configFile([target("a"), bad]);
    expect(await createCompositeProvider().status!({})).toMatchObject({
      available: false,
    });
  }
});

test("unknown IDs, client executable paths, secrets and conflicting native options never commit or echo", async () => {
  const { send, open, configure, events } = await fixture();
  await send(open);
  for (const changes of [
    ...["runtime", "provider", "account", "model"].map((field) => ({
      settings: { [field]: "unknown" },
    })),
    { settings: { command: "C:/synthetic.exe" } },
    { settings: { apiKey: "synthetic-only" } },
    { settings: { account: "sk-test-only-example" } },
    { mode: "invented" },
    { thinkingOption: "invented" },
    { model: "model-a", settings: { model: "model-b" } },
    {
      settings: {
        runtime: "runtime-b",
        provider: "provider-a",
        account: "account-a",
        model: "model-a",
      },
    },
  ]) {
    expect((await send(configure(changes))).map((e) => e.type)).toEqual([
      "request.failed",
    ]);
  }
  expect(events.filter((e) => e.type === "session.persistence")).toHaveLength(
    1,
  );
  expect(JSON.stringify(events)).not.toMatch(/synthetic|sk-test/);
});

test("server transport options cannot be injected at open; malformed restore never starts a session", async () => {
  const { send, open, cwd } = await fixture();
  for (const config of [
    { ...open.config, providerOptions: { command: "C:/synthetic.exe" } },
    {
      ...open.config,
      settings: { transport: { command: "C:/synthetic.exe" } },
    },
    {
      ...open.config,
      mcpServers: {
        untrusted: { type: "stdio" as const, command: "C:/synthetic.exe" },
      },
    },
  ]) {
    expect((await send({ ...open, config })).map((e) => e.type)).toEqual([
      "request.failed",
    ]);
  }
  const state = (await send(open)).find(
    (e) => e.type === "session.persistence",
  )!;
  const dir = join(cwd, "state");
  const manifest = (await readdir(dir)).find((name) => name.endsWith(".json"))!;
  await writeFile(
    join(dir, manifest),
    JSON.stringify({ version: 1, command: "C:/synthetic.exe" }),
  );
  expect(
    (
      await send({
        ...open,
        sessionId: "another",
        persistence: state.persistence,
      })
    ).map((e) => e.type),
  ).toEqual(["request.failed"]);
});

test("staged selection keeps effective model until the tuple is complete; the next turn goes only to the committed runtime", async () => {
  const { send, open, configure, client } = await fixture();
  await send(open);
  const partial = await send(configure({ settings: { runtime: "runtime-b" } }));
  const pending = partial.find((e) => e.type === "session.config")!.config;
  expect(pending.model).toBe("model-a");
  expect(pending.settings.find((s) => s.id === "runtime")).toMatchObject({
    type: "select",
    value: "runtime-b",
    label: expect.stringContaining("runtime-a"),
  });
  expect(partial.some((e) => e.type === "session.persistence")).toBe(false);
  const committed = await send(
    configure({
      model: "model-b",
      settings: { provider: "provider-b", account: "account-b" },
    }),
  );
  expect(committed.find((e) => e.type === "session.config")!.config.model).toBe(
    "model-b",
  );
  expect(
    committed.filter((e) => e.type === "session.persistence"),
  ).toHaveLength(1);
  const turn = await send({
    type: "session.prompt",
    sessionId: "outer",
    prompt: {
      delivery: "auto",
      clientMessageId: "turn-1",
      input: { type: "message", content: [{ type: "text", text: "hello" }] },
    },
  });
  expect(
    turn.filter((e) => e.type === "timeline.item").map((e) => e.item),
  ).toContainEqual(
    expect.objectContaining({
      type: "assistant_message",
      text: "b: hello; history=0",
    }),
  );
  const closing = client.close();
  await expect(
    client.send(configure({ settings: { runtime: "runtime-a" } })),
  ).rejects.toThrow();
  await closing;
});
test("disposing an adapter rejects a late terminal reply and propagates unconfirmed shutdown", async () => {
  const { RequestAdapter } = await import("../server/contracts.js");
  let finish!: (value: unknown) => void;
  const adapter = new RequestAdapter(
    {
      async request(method) {
        if (method === "open") return { ready: true };
        return new Promise((done) => {
          finish = done;
        });
      },
      async close() {
        throw new Error("termination unconfirmed");
      },
    },
    { durableId: "durable", transportId: "wire", targetId: "a", generation: 7 },
  );
  adapter.seedHistory([]);
  await adapter.open(target("a"));
  const result = adapter.prompt("delayed", "client-message");
  await expect(adapter.dispose()).rejects.toThrow("termination unconfirmed");
  finish({ text: "stale" });
  await expect(result).rejects.toThrow("Late runtime reply");
  await expect(adapter.prompt("again", "next")).rejects.toThrow();
});

test("reused client IDs never reach the runtime after restore, even with a changed body", async () => {
  const { send, open, client, events } = await fixture();
  await send(open);
  const turn = (
    sessionId: string,
    text: string,
    id: string,
  ): ProviderInput => ({
    type: "session.prompt",
    sessionId,
    prompt: {
      clientMessageId: id,
      delivery: "auto",
      input: { type: "message", content: [{ type: "text", text }] },
    },
  });
  const first = await send(turn("outer", "same", "first"));
  const state = first
    .filter((e) => e.type === "session.persistence")
    .at(-1)!.persistence;
  await send({
    type: "session.close",
    requestId: "before-resume",
    sessionId: "outer",
  });
  await send({ ...open, sessionId: "new-transport", persistence: state });
  for (const text of ["same", "different"]) {
    const offset = events.length;
    await client.send(turn("new-transport", text, "first"));
    // A subsequent catalog-independent request on this connection serializes with the attempted turn.
    await send({
      type: "session.configure",
      requestId: "barrier",
      sessionId: "new-transport",
      changes: { settings: {} },
    });
    expect(
      events.slice(offset).filter((e) => e.type === "session.prompt_result"),
    ).toMatchObject([
      {
        clientMessageId: "first",
        result: { type: "failed", error: { code: "DUPLICATE_MESSAGE" } },
      },
    ]);
    expect(
      events
        .slice(offset)
        .some(
          (e) =>
            e.type === "session.turn" ||
            e.type === "timeline.item" ||
            e.type === "session.persistence",
        ),
    ).toBe(false);
  }
  const next = await send(turn("new-transport", "same", "second"));
  expect(
    next.filter((e) => e.type === "timeline.item").map((e) => e.item),
  ).toContainEqual(
    expect.objectContaining({
      type: "assistant_message",
      text: "a: same; history=3",
    }),
  );
});
