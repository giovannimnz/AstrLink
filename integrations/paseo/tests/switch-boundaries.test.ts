import { expect, test } from "bun:test";
import { once } from "node:events";
import { createConnection, type Socket } from "node:net";
import { existsSync, watch, writeFileSync, readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type {
  ProviderEvent,
  ProviderInput,
} from "@getpaseo/plugin/server/provider";
import { createCompositeProvider } from "../index.server.js";
import { within } from "./support/host.js";

type Scenario =
  | "stream"
  | "permission"
  | "tool"
  | "cancel"
  | "ignored"
  | "descendant"
  | "eof";
const prompt = (clientMessageId: string): ProviderInput => ({
  type: "session.prompt",
  sessionId: "outer",
  prompt: {
    clientMessageId,
    delivery: "auto",
    input: { type: "message", content: [{ type: "text", text: "same text" }] },
  },
});

async function exercise(scenario: Scenario) {
  const root = await mkdtemp(join(tmpdir(), "paseo-boundary-"));
  const path = (name: string) => join(root, name);
  let witness: Socket | undefined;
  let disconnected: Promise<void> | undefined;
  const signal = (name: string) => writeFileSync(path(name), "go");
  const ledger = () => readFileSync(path("events"), "utf8").trim().split("\n");
  const signaled = async (name: string) => {
    let done!: () => void;
    const arrived = new Promise<void>((r) => (done = r));
    const check = () => {
      if (existsSync(path(name))) done();
    };
    const watcher = watch(root, check);
    try {
      check();
      await within(arrived, "fixture signal " + name, 12000);
    } finally {
      watcher.close();
    }
  };
  const interrupted = ["cancel", "ignored", "descendant"].includes(scenario);
  const blocked = ["ignored", "descendant", "eof"].includes(scenario);
  const selection = (id: string) => ({
    runtime: id,
    provider: "p",
    model: "m-" + id,
    account: "account-" + id,
  });
  const config = path("targets.json");
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory: path("state"),
      defaultTargetId: "a",
      targets: ["a", "b"].map((id) => ({
        id,
        ...selection(id),
        label: id,
        contextBytes: 65536,
        transport: {
          kind: "jsonl",
          command: process.execPath,
          args: [
            resolve(import.meta.dir, "fixtures/switch-boundary.mjs"),
            id,
            scenario,
          ],
        },
      })),
    }),
  );
  const previous = process.env.ASTRLINK_PASEO_CONFIG;
  process.env.ASTRLINK_PASEO_CONFIG = config;
  const client = await createCompositeProvider({
    jsonlPromptMs: scenario === "ignored" ? 4000 : 20000,
  }).connect({
    versions: [1],
    capabilities: [
      "session.configure",
      "session.persistence",
      "prompt.message",
    ],
  });
  const events: ProviderEvent[] = [];
  client.onEvent((e) => events.push(e));
  async function event(
    predicate: (value: ProviderEvent) => boolean,
    label: string,
  ) {
    const past = events.find(predicate);
    if (past) return past;
    let finish!: (value: ProviderEvent) => void;
    const matched = new Promise<ProviderEvent>((r) => (finish = r));
    const off = client.onEvent((e) => {
      if (predicate(e)) finish(e);
    });
    try {
      return await within(matched, label, 13000);
    } finally {
      off();
    }
  }
  const request = (id: string) =>
    event(
      (e) =>
        (e.type === "request.completed" || e.type === "request.failed") &&
        e.requestId === id,
      "request " + id,
    );
  async function turn(id: string) {
    const start = await event(
      (e) =>
        e.type === "session.prompt_result" &&
        e.sessionId === "outer" &&
        e.clientMessageId === id,
      "prompt " + id,
    );
    if (start.type !== "session.prompt_result" || start.result.type !== "turn")
      throw new Error("Missing turn for " + id);
    const turnId = start.result.turnId;
    return event(
      (e) =>
        e.type === "session.turn" &&
        e.sessionId === "outer" &&
        e.turnId === turnId &&
        e.state !== "started",
      "turn " + id,
    );
  }
  try {
    await client.send({
      type: "session.open",
      sessionId: "outer",
      requestId: "open",
      history: "replay",
      config: {
        cwd: root,
        env: { PASEO_AGENT_ID: "fixture-agent" },
        settings: {},
        mcpServers: {},
        persist: true,
      },
    });
    expect((await request("open")).type).toBe("request.completed");
    await client.send(prompt("one"));
    await signaled("held");
    if (scenario === "descendant") {
      witness = createConnection({
        host: "127.0.0.1",
        port: Number(readFileSync(path("descendant-live"), "utf8")),
      });
      disconnected = new Promise<void>((resolve) =>
        witness!.once("close", () => resolve()),
      );
      const [alive] = await within(once(witness, "data"), "descendant online");
      expect(String(alive)).toBe("live");
      witness.on("error", () => witness?.destroy());
    }
    await client.send({
      type: "session.configure",
      requestId: "switch",
      sessionId: "outer",
      changes: { settings: selection("b") },
    });
    if (interrupted) {
      await client.send({
        type: "session.interrupt",
        requestId: "cancel",
        sessionId: "outer",
      });
      await signaled("ack");
    }
    await client.send(prompt("two"));
    const pending = events.find(
      (e) =>
        e.type === "session.config" &&
        e.config.settings.some(
          (s) => s.id === "runtime" && s.label.includes("switch-pending"),
        ),
    );
    expect(structuredClone(pending)).toMatchObject({
      type: "session.config",
      config: {
        model: "m-a",
        settings: expect.arrayContaining([
          expect.objectContaining({
            id: "runtime",
            value: "b",
            label: expect.stringContaining("effective a"),
          }),
        ]),
      },
    });
    const observedBeforeRelease = events.length;
    expect(ledger()).not.toContain("b:open");
    signal("probe");
    await signaled("probed");
    expect(ledger().filter((line) => line.includes(":dispatch:"))).toEqual([
      "a:dispatch:one",
    ]);
    expect(
      events.some(
        (e) => e.type === "request.completed" && e.requestId === "switch",
      ),
    ).toBe(false);
    expect(
      events.some(
        (e) =>
          e.type === "session.turn" &&
          e.sessionId === "outer" &&
          e.state !== "started",
      ),
    ).toBe(false);
    if (witness) expect(witness.destroyed).toBe(false);
    signal("release");
    const first = await turn("one");
    const change = await request("switch");
    if (interrupted) {
      const cancel = await request("cancel");
      expect(ledger().filter((x) => x.startsWith("interrupt:"))).toEqual([
        "interrupt:one",
      ]);
      expect(cancel.type).toBe(
        scenario === "cancel" ? "request.completed" : "request.failed",
      );
    }
    const lateTools = () =>
      events.filter(
        (e) =>
          e.type === "timeline.item" &&
          e.sessionId === "outer" &&
          e.item.type === "tool_call" &&
          e.item.name === "late",
      );
    if (blocked) {
      expect(change.type).toBe("request.failed");
      const reconciled = events
        .slice(observedBeforeRelease)
        .filter((e) => e.type === "session.config" && e.sessionId === "outer");
      expect(
        reconciled.some(
          (e) =>
            e.type === "session.config" &&
            Array.isArray(e.config.settings) &&
            e.config.settings.some((s) => s.label.includes("reconciling")),
        ),
      ).toBe(true);
      expect(first).toMatchObject({ state: "failed" });
      const second = await event(
        (e) =>
          e.type === "session.prompt_result" &&
          e.sessionId === "outer" &&
          e.clientMessageId === "two",
        "blocked next prompt",
      );
      if (
        second.type === "session.prompt_result" &&
        second.result.type === "turn"
      )
        expect(await turn("two")).toMatchObject({ state: "failed" });
      else expect(second).toMatchObject({ result: { type: "failed" } });
      expect(ledger().filter((x) => x.includes(":dispatch:"))).toEqual([
        "a:dispatch:one",
      ]);
      expect(ledger().filter((x) => x.endsWith(":effect"))).toEqual(
        scenario === "eof" ? ["a:effect"] : [],
      );
      if (scenario === "descendant")
        expect(ledger()).toContain("a:cancel-terminal");
      expect(ledger()).not.toContain("b:open");
      expect(lateTools()).toHaveLength(0);
      return;
    }
    expect(first).toMatchObject({
      state: scenario === "cancel" ? "canceled" : "completed",
    });
    expect(change.type).toBe("request.completed");
    expect(events.indexOf(first)).toBeLessThan(events.indexOf(change));
    expect(await turn("two")).toMatchObject({ state: "completed" });
    const log = ledger();
    expect(log.filter((x) => x.includes(":dispatch:"))).toEqual([
      "a:dispatch:one",
      "b:dispatch:two",
    ]);
    const terminal = scenario === "cancel" ? "a:cancel-terminal" : "a:terminal";
    expect(log.filter((marker) => marker === terminal)).toHaveLength(1);
    expect(log.filter((marker) => marker === "b:open")).toHaveLength(1);
    expect(log.indexOf("b:open")).toBeGreaterThan(log.indexOf(terminal));
    expect(log.indexOf("b:dispatch:two")).toBeGreaterThan(
      log.indexOf("b:open"),
    );
    expect(lateTools()).toHaveLength(0);
    expect(log.filter((x) => x.endsWith(":effect"))).toEqual(
      scenario === "tool" ? ["a:effect", "b:effect"] : ["b:effect"],
    );
    const answers = events.flatMap((e) =>
      e.type === "timeline.item" && e.item.type === "assistant_message"
        ? [e.item.text]
        : [],
    );
    expect(answers).toEqual(
      scenario === "cancel" ? ["only B"] : ["only A", "only B"],
    );
  } finally {
    signal("probe");
    signal("release");
    witness?.end();
    try {
      await within(client.close(), "close connection", 15000);
      if (disconnected) await within(disconnected, "descendant disconnect");
    } finally {
      if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
      else process.env.ASTRLINK_PASEO_CONFIG = previous;
      await rm(root, { recursive: true, force: true, maxRetries: 3 });
    }
  }
}

for (const mode of [
  "stream",
  "permission",
  "tool",
  "cancel",
  "ignored",
  "descendant",
  "eof",
] as const)
  test("JSONL switch barrier: " + mode, () => exercise(mode), 50000);
