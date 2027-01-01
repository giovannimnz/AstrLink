import { once } from "node:events";
import { createServer } from "node:net";
import { afterEach, expect, test } from "bun:test";
import {
  mkdtemp,
  writeFile,
  readFile,
  mkdir,
  rmdir,
  readdir,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createCompositeProvider } from "../index.server.js";
import type {
  ProviderPersistence,
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
} from "@getpaseo/plugin/server/provider";
import { BOOT_BUDGET_MS, isolatedHost, within } from "./support/host.js";

const connections: ProviderConnection[] = [];
afterEach(async () => {
  for (const connection of connections.splice(0)) await connection.close();
});

async function setup(
  silent?:
    | "open"
    | "prompt"
    | "confirmed"
    | "wrong-client"
    | "wrong-request"
    | "eof"
    | "uncertain",
) {
  const directory = await mkdtemp(join(tmpdir(), "astrlink-composite-"));
  const config = join(directory, "targets.json");
  const targets = ["a", "b"].map((id) => ({
    id,
    runtime: `runtime-${id}`,
    provider: `provider-${id}`,
    account: `account-${id}`,
    model: `model-${id}`,
    label: `Account ${id}`,
    contextBytes: 65536,
    transport: {
      kind: "jsonl",
      command: process.execPath,
      args: [
        resolve(import.meta.dir, "fixtures/runtime.mjs"),
        id,
        ...(silent ? [silent] : []),
      ],
    },
  }));
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory: join(directory, "state"),
      defaultTargetId: "a",
      targets,
    }),
  );
  process.env.ASTRLINK_PASEO_CONFIG = config;
  const connection = await createCompositeProvider(
    silent === "prompt" || silent === "wrong-request"
      ? { jsonlPromptMs: 2500 }
      : {},
  ).connect({
    versions: [1],
    capabilities: [
      "prompt.message",
      "session.configure",
      "session.persistence",
    ],
  });
  connections.push(connection);
  const events: ProviderEvent[] = [];
  connection.onEvent((event) => events.push(event));
  return { directory, config, connection, events };
}
async function dispatch(
  connection: ProviderConnection,
  events: ProviderEvent[],
  input: ProviderInput,
  predicate: (event: ProviderEvent) => boolean,
) {
  const result = new Promise<ProviderEvent>((resolve, reject) => {
    const timeout = setTimeout(() => {
      unsubscribe();
      reject(new Error("Provider event timeout"));
    }, 5000);
    const unsubscribe = connection.onEvent((event) => {
      if (
        event.type === "request.failed" ||
        (event.type === "session.turn" && event.state === "failed")
      ) {
        clearTimeout(timeout);
        unsubscribe();
        reject(new Error(JSON.stringify(event)));
      } else if (predicate(event)) {
        clearTimeout(timeout);
        unsubscribe();
        resolve(event);
      }
    });
  });
  const before = events.length;
  await connection.send(input);
  await result;
  return events.slice(before);
}
const sessionConfig = (cwd: string) => ({
  cwd,
  env: { PASEO_AGENT_ID: "test-agent" },
  mcpServers: {},
  settings: {},
  persist: true,
});
const prompt = (text: string, id: string): ProviderInput => ({
  type: "session.prompt",
  sessionId: "outer",
  prompt: {
    clientMessageId: id,
    delivery: "auto",
    input: { type: "message", content: [{ type: "text", text }] },
  },
});

async function openFixture(
  context: Awaited<ReturnType<typeof setup>>,
  persistence?: ProviderPersistence,
) {
  const { connection, directory, events } = context;
  return dispatch(
    connection,
    events,
    {
      type: "session.open",
      sessionId: "outer",
      requestId: "open-fixture",
      config: sessionConfig(directory),
      history: "replay",
      persistence,
    },
    (event) => event.type === "session.ready",
  );
}
async function reopenFixture(context: Awaited<ReturnType<typeof setup>>) {
  const { events, connection } = context;
  const persistence = events
    .filter((event) => event.type === "session.opened")
    .at(-1)!.persistence;
  expect(persistence).toBeDefined();
  await dispatch(
    connection,
    events,
    { type: "session.close", sessionId: "outer", requestId: "close-fixture" },
    (event) => event.type === "session.closed",
  );
  return openFixture(context, persistence);
}
async function observedDispatches(directory: string) {
  const path = join(directory, "observed.jsonl");
  if (!(await Bun.file(path).exists())) return [];
  return (await readFile(path, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
}

test("a failed manifest cannot resurrect uncommitted A after B and two reopens", async () => {
  const context = await setup();
  const { connection, events, directory } = context;
  await openFixture(context);
  const state = join(directory, "state");
  const manifests = (await readdir(state)).filter((name) =>
    name.endsWith(".json"),
  );
  expect(manifests).toHaveLength(1);
  const obstacle = join(state, manifests[0]! + ".tmp");
  await mkdir(obstacle);
  try {
    await expect(
      dispatch(
        connection,
        events,
        prompt("A", "a-intent"),
        (e) => e.type === "session.turn" && e.state === "completed",
      ),
    ).rejects.toThrow("RUNTIME_FAILED");
    expect(await observedDispatches(directory)).toEqual([]);
  } finally {
    await rmdir(obstacle);
  }
  const first = await reopenFixture(context);
  expect(first.filter((e) => e.type === "timeline.item")).toHaveLength(0);
  const committed = await dispatch(
    connection,
    events,
    prompt("B", "b-intent"),
    (e) => e.type === "session.turn" && e.state === "completed",
  );
  const expected = committed
    .filter((e) => e.type === "timeline.item")
    .map((e) => e.item);
  expect(expected).toHaveLength(3);
  expect(expected[0]).toMatchObject({
    type: "user_message",
    clientMessageId: "b-intent",
    text: "B",
  });
  const restored = await reopenFixture(context);
  expect(
    restored.filter((e) => e.type === "timeline.item").map((e) => e.item),
  ).toEqual(expected);
  expect(await observedDispatches(directory)).toEqual(["b-intent"]);
}, 45000);

test("JSONL deduplicates by client ID after restore and dispatches identical text with a new ID", async () => {
  const context = await setup();
  const { connection, events, directory } = context;
  await openFixture(context);
  const completed = (e: ProviderEvent) =>
    e.type === "session.turn" && e.state === "completed";
  await dispatch(connection, events, prompt("same", "one"), completed);
  await reopenFixture(context);
  const duplicate = await dispatch(
    connection,
    events,
    prompt("same", "one"),
    (e) => e.type === "session.prompt_result",
  );
  expect(duplicate).toContainEqual(
    expect.objectContaining({
      type: "session.prompt_result",
      result: expect.objectContaining({
        type: "failed",
        error: expect.objectContaining({ code: "DUPLICATE_MESSAGE" }),
      }),
    }),
  );
  await dispatch(connection, events, prompt("same", "two"), completed);
  expect(await observedDispatches(directory)).toEqual(["one", "two"]);
  const restored = await reopenFixture(context);
  const entries = restored
    .filter((e) => e.type === "timeline.item")
    .map((e) => e.item);
  expect(
    entries
      .filter((e) => e.type === "user_message")
      .map((e) => e.clientMessageId),
  ).toEqual(["one", "two"]);
  expect(entries.filter((e) => e.type === "tool_call")).toHaveLength(2);
}, 45000);

for (const silent of ["open", "prompt"] as const) {
  test(`silent JSONL ${silent} cannot block shutdown or leave a late effect`, async () => {
    const context = await setup(silent);
    const { connection, events, directory } = context;
    await openFixture(context);
    const marker = join(directory, "silent-port");
    await connection.send(prompt("do not execute", "blocked"));
    const pendingAt = performance.now();
    while (!(await Bun.file(marker).exists())) {
      if (performance.now() - pendingAt > 15000)
        throw new Error("silent fixture did not bind");
      await Bun.sleep(25);
    }
    const port = Number(await readFile(marker, "utf8"));
    expect(port).toBeGreaterThan(0);
    const started = performance.now();
    // A pending open must be cancelled by close. A silent prompt must time out
    // independently before close, without any acknowledgement from the child.
    if (silent === "prompt") {
      while (
        !events.some((e) => e.type === "session.turn" && e.state === "failed")
      ) {
        if (performance.now() - started > 6500)
          throw new Error("silent prompt did not fail");
        await Bun.sleep(25);
      }
    }
    await within(connection.close(), "silent transport shutdown", 12000);
    expect(performance.now() - started).toBeLessThan(7500);
    const probe = createServer();
    probe.listen(port, "127.0.0.1");
    await once(probe, "listening");
    await new Promise<void>((resolve, reject) =>
      probe.close((err) => (err ? reject(err) : resolve())),
    );
    expect(await Bun.file(join(directory, "late-effect")).exists()).toBe(false);
    expect(await observedDispatches(directory)).toEqual([]);
    expect(
      events.some((e) => e.type === "session.turn" && e.state === "completed"),
    ).toBe(false);
  }, 45000);
}

for (const scenario of [
  "confirmed",
  "wrong-client",
  "wrong-request",
  "eof",
  "uncertain",
] as const) {
  test(`JSONL failure disposition ${scenario} controls a distinct next turn`, async () => {
    const context = await setup(scenario);
    const { connection, events, directory } = context;
    await openFixture(context);
    const done = (e: ProviderEvent) =>
      e.type === "session.turn" && e.state === "completed";
    await expect(
      dispatch(connection, events, prompt("fail", "first-id"), done),
    ).rejects.toThrow("RUNTIME_FAILED");
    expect(await observedDispatches(directory)).toEqual(["first-id"]);
    const duplicate = await dispatch(
      connection,
      events,
      prompt("fail", "first-id"),
      (e) => e.type === "session.prompt_result",
    );
    expect(duplicate).toMatchObject([
      {
        type: "session.prompt_result",
        result: { type: "failed", error: { code: "DUPLICATE_MESSAGE" } },
      },
    ]);
    const next = dispatch(
      connection,
      events,
      prompt("distinct", "next-id"),
      done,
    );
    if (scenario === "confirmed") {
      await next;
      expect(await observedDispatches(directory)).toEqual([
        "first-id",
        "next-id",
      ]);
    } else {
      await expect(next).rejects.toThrow("RUNTIME_FAILED");
      expect(await observedDispatches(directory)).toEqual(["first-id"]);
      expect(events.filter((e) => e.type === "timeline.item")).toHaveLength(1);
    }
  }, 30000);
}

test("one outer conversation switches subprocess runtimes and replays committed history after restart", async () => {
  const { directory, connection, events } = await setup();
  await dispatch(
    connection,
    events,
    {
      type: "session.open",
      requestId: "open",
      sessionId: "outer",
      config: sessionConfig(directory),
      history: "replay",
    },
    (event) => event.type === "session.ready",
  );
  await dispatch(
    connection,
    events,
    prompt("first", "message-1"),
    (event) => event.type === "session.turn" && event.state === "completed",
  );
  await dispatch(
    connection,
    events,
    {
      type: "session.configure",
      sessionId: "outer",
      requestId: "switch",
      changes: {
        settings: {
          runtime: "runtime-b",
          provider: "provider-b",
          account: "account-b",
          model: "model-b",
        },
      },
    },
    (event) =>
      event.type === "request.completed" && event.requestId === "switch",
  );
  await dispatch(
    connection,
    events,
    prompt("second", "message-2"),
    (event) => event.type === "session.turn" && event.state === "completed",
  );
  const timeline = events.filter((event) => event.type === "timeline.item");
  expect(timeline.map((event) => event.item.type)).toEqual([
    "user_message",
    "tool_call",
    "assistant_message",
    "user_message",
    "tool_call",
    "assistant_message",
  ]);
  expect(timeline[5]!.item).toMatchObject({ text: "b: second; history=3" });
  expect(
    new Set(
      events
        .filter((event) => "sessionId" in event)
        .map((event) => event.sessionId),
    ),
  ).toEqual(new Set(["outer"]));
  const persistence = events
    .filter((event) => event.type === "session.persistence")
    .at(-1)!.persistence;
  expect(Object.keys(persistence.data as object).sort()).toEqual([
    "generation",
    "sessionId",
  ]);
  await connection.close();
  const resumed = await createCompositeProvider().connect({
    versions: [1],
    capabilities: [
      "prompt.message",
      "session.configure",
      "session.persistence",
    ],
  });
  connections.push(resumed);
  const restored: ProviderEvent[] = [];
  resumed.onEvent((event) => restored.push(event));
  await dispatch(
    resumed,
    restored,
    {
      type: "session.open",
      requestId: "reopen",
      sessionId: "transport-new",
      config: sessionConfig(directory),
      persistence,
      history: "replay",
    },
    (event) => event.type === "session.ready",
  );
  expect(
    restored
      .filter((event) => event.type === "timeline.item")
      .map((event) => event.item),
  ).toEqual(timeline.map((event) => event.item));
  expect(
    restored
      .filter((event) => event.type === "timeline.item")
      .map((event) => event.timestamp),
  ).toEqual(timeline.map((event) => event.timestamp));
  for (const [requestId, config, snapshot] of [
    [
      "cross-agent",
      { ...sessionConfig(directory), env: { PASEO_AGENT_ID: "other-agent" } },
      persistence,
    ],
    ["wrong-cwd", sessionConfig(join(directory, "other")), persistence],
    ["bad-version", sessionConfig(directory), { ...persistence, version: 2 }],
  ] as const) {
    await expect(
      dispatch(
        resumed,
        restored,
        {
          type: "session.open",
          requestId,
          sessionId: requestId,
          config,
          persistence: snapshot,
          history: "replay",
        },
        (event) => event.type === "session.ready",
      ),
    ).rejects.toThrow("COMPOSITE_REQUEST_FAILED");
  }
  expect(
    restored.find((event) => event.type === "session.config"),
  ).toMatchObject({ config: { model: "model-b" } });
  const files = await import("node:fs/promises").then((fs) =>
    fs.readdir(join(directory, "state")),
  );
  expect(files.filter((name) => name.endsWith(".jsonl"))).toHaveLength(1);
  const legacyPath = join(
    directory,
    "state",
    files.find((name) => name.endsWith(".jsonl"))!,
  );
  const legacyLines = (await readFile(legacyPath, "utf8"))
    .trim()
    .split("\n")
    .map((line) => {
      const event = JSON.parse(line);
      delete event.timestamp;
      return JSON.stringify(event);
    });
  await writeFile(legacyPath, legacyLines.join("\n") + "\n");
  const legacyEvents: ProviderEvent[] = [];
  const unsubscribeLegacy = resumed.onEvent((event) =>
    legacyEvents.push(event),
  );
  await dispatch(
    resumed,
    legacyEvents,
    {
      type: "session.open",
      requestId: "legacy-open",
      sessionId: "legacy-transport",
      config: sessionConfig(directory),
      persistence,
      history: "replay",
    },
    (event) => event.type === "session.ready",
  );
  unsubscribeLegacy();
  const legacyItems = legacyEvents.filter(
    (event) => event.type === "timeline.item",
  );
  expect(legacyItems.map((event) => event.item)).toEqual(
    timeline.map((event) => event.item),
  );
  expect(legacyItems.every((event) => event.timestamp === undefined)).toBe(
    true,
  );
  expect(
    (
      await readFile(
        join(
          directory,
          "state",
          files.find((name) => name.endsWith(".jsonl"))!,
        ),
        "utf8",
      )
    )
      .trim()
      .split("\n"),
  ).toHaveLength(6);
});

export { setup, dispatch, sessionConfig, prompt };

test("installed Paseo 0.14 loads the production server plugin in a separate host", async () => {
  const { config, directory } = await setup();
  const host = await isolatedHost(config, resolve(import.meta.dir, ".."));
  try {
    const client = await host.start();
    const plugin = (await client.listPlugins()).find(
      (p) => p.id === "astrlink-composite",
    );
    expect(plugin).toMatchObject({
      id: "astrlink-composite",
      status: "running",
    });
    const providers = await client.listAvailableProviders();
    expect(JSON.stringify(providers)).toContain("astrlink-composite");
    const agent = await client.createAgent({
      provider: "astrlink-composite",
      cwd: directory,
      title: "Composite tracer",
    });
    expect(agent.id).toBeTruthy();
    await client.sendMessage(agent.id, "first");
    await client.waitForFinish(agent.id, 10000);
    for (const field of ["runtime", "provider", "account", "model"]) {
      await client.setAgentFeature(agent.id, field, `${field}-b`);
    }
    await client.sendMessage(agent.id, "second");
    await client.waitForFinish(agent.id, 10000);
    const timeline = await client.fetchAgentTimeline(agent.id);
    const oldCursor = timeline.endCursor;
    expect(oldCursor).toBeTruthy();
    const expectedTurn = (text: string, reply: string) => [
      { type: "user_message", text },
      {
        type: "tool_call",
        name: "fixture-tool",
        status: "completed",
        detail: { type: "plain_text", text: "completed once" },
      },
      { type: "assistant_message", text: reply },
    ];
    const beforeRestart = timeline.entries.map((entry) => entry.item);
    expect(timeline.agentId).toBe(agent.id);
    expect(beforeRestart).toHaveLength(6);
    expect(beforeRestart).toMatchObject([
      ...expectedTurn("first", "a: first; history=0"),
      ...expectedTurn("second", "b: second; history=3"),
    ]);
    console.info("host tracer: two turns complete; stopping isolated daemon");
    await within(host.stop(), "restart stop", 75000);
    console.info("host tracer: isolated daemon stopped; starting same home");
    const restartAt = performance.now();
    const resumed = await host.start();
    console.info("host tracer: same home reconnected; fetching timeline");
    const resumedAgent = await within(
      resumed.fetchAgent(agent.id),
      "fetch restored agent",
      10000,
    );
    console.info(
      "host tracer: restored agent",
      JSON.stringify({
        found: !!resumedAgent,
        id: resumedAgent?.agent.id,
        status: resumedAgent?.agent.status,
      }),
    );
    expect(resumedAgent?.agent.id).toBe(agent.id);
    const stateFiles = await import("node:fs/promises").then((fs) =>
      fs.readdir(join(directory, "state")),
    );
    const journal = (
      await readFile(
        join(
          directory,
          "state",
          stateFiles.find((name) => name.endsWith(".jsonl"))!,
        ),
        "utf8",
      )
    )
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    // The 0.14 host resumes the provider lazily on the first timeline request.
    const coldStart = performance.now();
    const remaining = Math.floor(BOOT_BUDGET_MS - (coldStart - restartAt));
    if (remaining <= 0) throw new Error("No boot budget for timeline restore");
    const tail = await resumed.fetchAgentTimeline(agent.id, {
      direction: "tail",
      wholeTurns: false,
      limit: 1,
      timeout: remaining,
    });
    console.info(
      "host tracer: cold timeline ms",
      Math.round(performance.now() - coldStart),
    );
    expect(tail.agentId).toBe(agent.id);
    expect(tail.entries).toHaveLength(1);
    expect(tail.entries[0]!.item).toEqual(beforeRestart.at(-1)!);
    expect(tail.entries[0]!.timestamp).toEqual(journal.at(-1)!.timestamp);
    const started = performance.now();
    const restored = await within(
      resumed.fetchAgentTimeline(agent.id, { timeout: 10000 }),
      "fetch restored timeline",
      12000,
    );
    console.info(
      "host tracer: restored timeline ms",
      Math.round(performance.now() - started),
    );
    expect(restored.agentId).toBe(timeline.agentId);
    expect(restored.entries.map((entry) => entry.item)).toEqual(beforeRestart);
    expect(restored.entries.map((entry) => entry.timestamp)).toEqual(
      journal.map((event) => event.timestamp),
    );
    const stale = await within(
      resumed.fetchAgentTimeline(agent.id, {
        direction: "after",
        cursor: oldCursor!,
        timeout: 10000,
      }),
      "fetch stale cursor",
      12000,
    );
    expect(stale.staleCursor).toBe(true);
    expect(stale.reset).toBe(true);
    expect(stale.entries.map((entry) => entry.item)).toEqual(beforeRestart);
    await within(resumed.sendMessage(agent.id, "third"), "resumed send");
    await resumed.waitForFinish(agent.id, 10000);
    const continued = await resumed.fetchAgentTimeline(agent.id);
    const afterThird = continued.entries.map((entry) => entry.item);
    expect(continued.agentId).toBe(agent.id);
    expect(afterThird).toHaveLength(9);
    expect(afterThird.slice(0, 6)).toEqual(beforeRestart);
    expect(afterThird.slice(6)).toMatchObject(
      expectedTurn("third", "b: third; history=6"),
    );
  } finally {
    await host.stop();
  }
}, 580000);
