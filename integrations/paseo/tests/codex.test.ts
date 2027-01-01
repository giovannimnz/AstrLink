import { expect, test } from "bun:test";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { tmpdir } from "node:os";
import type {
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
  ProviderPersistence,
} from "@getpaseo/plugin/server/provider";
import { createCompositeProvider } from "../index.server.js";
import { AstrLinkConnectionResolver } from "../server/astrlink-client.js";
import { codexFixture } from "./support/codex-fixture.js";

async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "paseo-codex-"));
  const stateDirectory = join(root, "state");
  const rpc = codexFixture();
  const gatewayToken = "astr_" + randomUUID().replaceAll("-", "");
  const control = "astr_" + randomUUID().replaceAll("-", "");
  const service = {
    id: "svc_codex",
    models: ["gpt-5.4"],
    kind: "codex_subscription",
    subscription: {
      provider: "openai_codex",
      status: "connected",
      provider_account_id: randomUUID(),
    },
    enabled: true,
  };
  const tokens = [
    {
      id: "access_token_a",
      service_scope: "selected",
      service_ids: [service.id],
    },
  ];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(req) {
      if (req.headers.get("authorization") !== "Bearer " + control)
        return new Response("", { status: 401 });
      const path = new URL(req.url).pathname;
      if (path === "/control/v1/services")
        return Response.json({ items: [service], next_cursor: null });
      if (path === "/control/v1/services/" + service.id)
        return Response.json(service);
      if (path === "/control/v1/access-tokens")
        return Response.json({ items: tokens });
      return new Response("", { status: 404 });
    },
  });
  const native = {
    id: "codex-a",
    runtime: "codex",
    provider: "openai_codex",
    account: service.id,
    model: "gpt-5.4",
    label: "Codex local",
    contextBytes: 65536,
    gateway: { serviceId: service.id, gatewayTokenRef: tokens[0].id },
    transport: { kind: "codex" },
  };
  const other = {
    id: "fixture",
    runtime: "fixture",
    provider: "offline",
    account: "native",
    model: "m2",
    label: "Offline",
    contextBytes: 65536,
    transport: {
      kind: "jsonl",
      command: process.execPath,
      args: [join(import.meta.dir, "fixtures/runtime.mjs"), "alternate"],
    },
  };
  const config = join(root, "config.json");
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory,
      defaultTargetId: native.id,
      targets: [native, other],
    }),
  );
  const prev = process.env.ASTRLINK_PASEO_CONFIG;
  process.env.ASTRLINK_PASEO_CONFIG = config;
  const hook: { beforeCredential?: () => Promise<void> } = {};
  const resolver = new AstrLinkConnectionResolver({
    controlUrl: server.url.origin,
    gatewayUrl: server.url.origin,
    controlHostId: "test",
    daemonHostId: "test",
    controlTokenRef: "control",
    cacheMs: 0,
    credential: async (ref) => {
      await hook.beforeCredential?.();
      if (ref === "control") return control;
      if (ref === tokens[0]?.id) return gatewayToken;
      throw Error("denied");
    },
  });
  const options = {
    astrlink: resolver,
    codex: { command: process.execPath, launch: rpc.launch },
  };
  let client: ProviderConnection | undefined;
  let id = "outer";
  const events: ProviderEvent[] = [];
  const setup = () => createCompositeProvider(options);
  const snapshot = (): ProviderPersistence => {
    const event = events.findLast((e) => e.type === "session.persistence");
    if (!event || !event.persistence) throw Error("No persistence");
    return event.persistence;
  };
  async function send(input: ProviderInput) {
    if (!client) throw Error("No connection");
    const offset = events.length;
    let finish!: () => void;
    const done = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let turn: string | undefined;
    const stop = client.onEvent((e) => {
      if (
        "requestId" in input &&
        "requestId" in e &&
        e.requestId === input.requestId &&
        (e.type === "request.completed" || e.type === "request.failed")
      )
        finish();
      if (
        input.type !== "session.prompt" ||
        !("sessionId" in e) ||
        e.sessionId !== id
      )
        return;
      if (
        e.type === "session.prompt_result" &&
        e.clientMessageId === input.prompt.clientMessageId
      ) {
        if (e.result.type === "turn") turn = e.result.turnId;
        else finish();
      }
      if (
        e.type === "session.turn" &&
        e.turnId === turn &&
        e.state !== "started"
      )
        finish();
    });
    try {
      await client.send(input);
      await done;
      return events.slice(offset);
    } finally {
      stop();
    }
  }
  async function open(state?: ProviderPersistence) {
    await client?.close();
    id = randomUUID();
    client = await setup().connect({
      versions: [1],
      capabilities: [
        "session.configure",
        "session.persistence",
        "prompt.message",
        "permission",
      ],
    });
    client.onEvent((e) => events.push(e));
    return send({
      type: "session.open",
      sessionId: id,
      requestId: randomUUID(),
      history: "replay",
      ...(state ? { persistence: state } : {}),
      config: {
        cwd: root,
        env: { PASEO_AGENT_ID: "host-agent" },
        mcpServers: {},
        settings: {},
        persist: true,
      },
    });
  }
  const prompt = (key: string, text = "repeat") =>
    send({
      type: "session.prompt",
      sessionId: id,
      prompt: {
        clientMessageId: key,
        delivery: "auto",
        input: { type: "message", content: [{ type: "text", text }] },
      },
    });
  const select = ({
    runtime,
    provider,
    model,
    account,
  }: typeof other | typeof native) =>
    send({
      type: "session.configure",
      sessionId: id,
      requestId: randomUUID(),
      changes: { settings: { runtime, provider, model, account } },
    });
  async function close() {
    try {
      await client?.close();
      const secrets = [
        gatewayToken,
        control,
        service.subscription.provider_account_id,
      ];
      for (const secret of secrets)
        expect(JSON.stringify(events).includes(secret)).toBe(false);
      for (const f of await readdir(root, {
        recursive: true,
        withFileTypes: true,
      })) {
        if (!f.isFile()) continue;
        const bytes = await readFile(join(f.parentPath, f.name));
        for (const secret of secrets)
          expect(bytes.includes(secret)).toBe(false);
      }
    } finally {
      if (prev === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
      else process.env.ASTRLINK_PASEO_CONFIG = prev;
      server.stop(true);
      await rm(root, { recursive: true, force: true, maxRetries: 3 });
    }
  }
  return {
    stateDirectory,
    rpc,
    open,
    setup,
    prompt,
    snapshot,
    select,
    close,
    native,
    other,
    events,
    tokens,
    hook,
    get client() {
      return client!;
    },
    get id() {
      return id;
    },
    gatewayToken,
  };
}
const items = (events: ProviderEvent[]) =>
  events.filter((e) => e.type === "timeline.item").map((e) => e.item);

test("Codex uses the authorized model catalog and exposes only valid gateway targets", async () => {
  const f = await fixture();
  try {
    expect((await f.setup().status!({})).available).toBe(true);
    expect(
      f.rpc.frames.filter((r) => r.method === "model/list").length,
    ).toBeGreaterThanOrEqual(2);
    expect(f.rpc.frames.some((r) => r.method === "turn/start")).toBe(false);
    f.rpc.mode = "version";
    expect((await f.open()).at(-1)?.type).toBe("request.failed");
    expect(f.rpc.frames.some((r) => r.method === "turn/start")).toBe(false);
  } finally {
    await f.close();
  }
}, 20000);

test("one client ID, one terminal, one effect and a stable thread after a lost reply", async () => {
  const f = await fixture();
  try {
    expect((await f.open()).at(-1)?.type).toBe("request.completed");
    const first = await f.prompt("one");

    expect(first.at(-1)).toMatchObject({
      type: "session.turn",
      state: "completed",
    });
    const streamed = items(first).filter((i) => i.type === "assistant_message");
    expect(streamed.map((i) => i.text)).toEqual(["a", "aa", "aab"]);
    expect(new Set(streamed.map((i) => i.id)).size).toBe(1);
    f.rpc.mode = "lost-ack";
    expect((await f.prompt("two")).at(-1)).toMatchObject({
      type: "session.turn",
      state: "failed",
    });
    expect((await f.select(f.other)).at(-1)?.type).toBe("request.failed");
    const boundary = f.rpc.frames.length;
    f.rpc.mode = "normal";
    const restored = await f.open(f.snapshot());
    expect(restored.at(-1)?.type).toBe("request.completed");
    expect(items(restored).map((i) => i.type)).toEqual([
      "user_message",
      "tool_call",
      "assistant_message",
      "user_message",
      "tool_call",
      "assistant_message",
    ]);
    const live = [...new Map(items(first).map((i) => [i.id, i])).values()];
    expect(items(restored).slice(0, live.length)).toEqual(live);
    const lookup = f.rpc.frames.slice(boundary).map((r) => r.method);
    expect(lookup).toContain("thread/turns/list");
    expect(lookup).not.toContain("turn/start");
    expect(lookup).not.toContain("thread/start");
    for (const text of ["repeat", "different"]) {
      const dup = await f.prompt("two", text);
      expect(dup.at(-1)).toMatchObject({
        type: "session.prompt_result",
        result: { type: "failed", error: { code: "DUPLICATE_MESSAGE" } },
      });
      expect(items(dup)).toHaveLength(0);
    }
    expect(f.rpc.effects).toBe(2);
    expect((await f.prompt("three")).at(-1)).toMatchObject({
      state: "completed",
    });
    const turns = f.rpc.frames.filter((r) => r.method === "turn/start");
    expect(turns).toHaveLength(3);
    expect(new Set(turns.map((t) => t.params.threadId)).size).toBe(1);
    expect(new Set(turns.map((t) => t.params.clientUserMessageId)).size).toBe(
      3,
    );
    expect(turns.map((t) => t.params.input[0].text)).toEqual([
      "repeat",
      "repeat",
      "repeat",
    ]);
    expect(f.rpc.effects).toBe(3);
    expect(
      f.rpc.frames.filter((t) => t.method === "thread/start"),
    ).toHaveLength(1);
    expect(f.rpc.frames.some((t) => t.method === "thread/resume")).toBe(true);
    for (const call of f.rpc.launches) {
      expect(JSON.stringify(call.args).includes(f.gatewayToken)).toBe(false);
      expect(call.env.ASTRLINK_TERMINAL_TOKEN === f.gatewayToken).toBe(true);
      expect(call.env.OPENAI_API_KEY).toBeUndefined();
      expect(
        call.args.some(
          (a) => a.includes("X-AstrLink-Service") && a.includes("svc_codex"),
        ),
      ).toBe(true);
    }
    const replay = items(await f.open(f.snapshot()));
    expect(replay.slice(0, 6)).toEqual(items(restored));
    expect(replay).toHaveLength(9);
  } finally {
    await f.close();
  }
}, 30000);

for (const mode of [
  "normalized",
  "uncertain",
  "conflict",
  "partial",
  "duplicate",
] as const) {
  test(
    "unconfirmed Codex recovery stays closed: " + mode,
    async () => {
      const f = await fixture();
      try {
        await f.open();
        f.rpc.mode = mode;
        expect((await f.prompt("one")).at(-1)).toMatchObject({
          state: "failed",
        });
        expect(f.rpc.effects).toBe(1);
        expect((await f.prompt("new-while-pending")).at(-1)).toMatchObject({
          result: { type: "failed" },
        });
        expect((await f.select(f.other)).at(-1)?.type).toBe("request.failed");
        const reopened = await f.open(f.snapshot());
        expect(reopened.at(-1)?.type).toBe("request.failed");
        expect(
          f.rpc.frames.filter((r) => r.method === "turn/start"),
        ).toHaveLength(1);
        expect(f.rpc.effects).toBe(1);
      } finally {
        await f.close();
      }
    },
    20000,
  );
}

test("a new generation seeds the intervening thread once without replaying actions", async () => {
  const f = await fixture();
  try {
    await f.open();
    await f.prompt("one");
    expect((await f.select(f.other)).at(-1)?.type).toBe("request.completed");
    expect((await f.prompt("alt", "unique-other")).at(-1)).toMatchObject({
      state: "completed",
    });
    expect((await f.select(f.native)).at(-1)?.type).toBe("request.completed");
    expect((await f.prompt("back", "new")).at(-1)).toMatchObject({
      state: "completed",
    });
    expect((await f.prompt("after", "fourth")).at(-1)).toMatchObject({
      state: "completed",
    });
    const turns = f.rpc.frames
      .filter((r) => r.method === "turn/start")
      .map((r) => r.params);
    expect(turns).toHaveLength(3);
    expect(turns[0].threadId).not.toBe(turns[1].threadId);
    expect(turns[1].threadId).toBe(turns[2].threadId);
    expect(turns[1].input).toHaveLength(1);
    expect(turns[1].input[0].text).toContain("unique-other");
    expect(turns[1].input[0].text).toContain("completed once");
    expect(turns[1].input[0].text).not.toContain(turns[0].threadId);
    expect(turns[2].input[0].text).toBe("fourth");
    expect(f.rpc.effects).toBe(3);
    expect(items(await f.open(f.snapshot()))).toHaveLength(12);
  } finally {
    await f.close();
  }
}, 30000);

test("early, summarized and duplicate notifications do not duplicate the turn", async () => {
  const f = await fixture();
  try {
    f.rpc.mode = "early";
    await f.open();
    const live = await f.prompt("early");
    expect(
      live.filter((e) => e.type === "session.turn" && e.state === "completed"),
    ).toHaveLength(1);
    expect(
      items(live)
        .filter((e) => e.type === "assistant_message")
        .map((e) => e.text),
    ).toEqual(["a", "aa", "aab"]);
    expect(items(await f.open(f.snapshot()))).toHaveLength(3);
    expect(f.rpc.effects).toBe(1);
  } finally {
    await f.close();
  }
}, 20000);
test("explicit remote failure permits a distinct turn on the same native thread", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "failed";
    expect((await f.prompt("bad")).at(-1)).toMatchObject({ state: "failed" });
    expect(f.rpc.effects).toBe(0);
    f.rpc.mode = "normal";
    expect((await f.prompt("good")).at(-1)).toMatchObject({
      state: "completed",
    });
    expect(f.rpc.effects).toBe(1);
    expect(
      f.rpc.frames.filter((r) => r.method === "thread/start"),
    ).toHaveLength(1);
  } finally {
    await f.close();
  }
}, 20000);

for (const behavior of ["deny", "allow", "scope"] as const) {
  test(
    "permission is correlated outside the prompt queue: " + behavior,
    async () => {
      const f = await fixture();
      try {
        await f.open();
        f.rpc.mode = "permission";
        const request = new Promise<string>((res) =>
          f.client.onEvent((e) => {
            if (e.type === "session.permission") res(e.request.id);
          }),
        );
        const result = f.prompt("tool");
        const permissionId = await request;
        const response = {
          type: "session.permission" as const,
          sessionId: f.id,
          permissionId,
          response:
            behavior === "scope"
              ? {
                  behavior: "allow" as const,
                  updatedPermissions: [{ rule: "global" }],
                }
              : { behavior },
        };
        await expect(
          f.client.send({ ...response, sessionId: "wrong" }),
        ).rejects.toThrow();
        expect(f.rpc.effects).toBe(0);
        await f.client.send(response);
        await expect(f.client.send(response)).rejects.toThrow();
        const stream = await result;
        expect(stream.at(-1)).toMatchObject({ state: "completed" });
        expect(
          stream.filter((e) => e.type === "session.permission_resolved"),
        ).toHaveLength(1);
        expect(f.rpc.replies).toHaveLength(1);
        expect(f.rpc.replies[0].result).toEqual({
          decision: behavior === "allow" ? "accept" : "decline",
        });
        expect(f.rpc.effects).toBe(behavior === "allow" ? 1 : 0);
      } finally {
        await f.close();
      }
    },
    20000,
  );
}
test("interruption requires correlated native completion before allowing another request", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "interrupt";
    const started = new Promise<void>((resolve) => (f.rpc.onStarted = resolve));
    const running = f.prompt("cancel-me");
    await started;
    const terminal = new Promise<void>((resolve) =>
      f.client.onEvent((e) => {
        if (e.type === "request.completed" && e.requestId === "cancel")
          resolve();
      }),
    );
    await f.client.send({
      type: "session.interrupt",
      sessionId: f.id,
      requestId: "cancel",
    });
    expect((await running).at(-1)).toMatchObject({ state: "canceled" });
    await terminal;
    expect(
      f.rpc.frames.filter((r) => r.method === "turn/interrupt"),
    ).toHaveLength(1);
    expect(f.rpc.effects).toBe(0);
  } finally {
    await f.close();
  }
}, 20000);
test("revoked authority cannot dispatch or fall back after an open", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.tokens.splice(0);
    expect((await f.prompt("revoked")).at(-1)).toMatchObject({
      result: { type: "failed", error: { code: "ACCOUNT_UNAVAILABLE" } },
    });
    expect(f.rpc.frames.filter((e) => e.method === "turn/start")).toHaveLength(
      0,
    );
    expect(f.rpc.effects).toBe(0);
  } finally {
    await f.close();
  }
}, 20000);

test("interrupt during thread creation prevents any turn/start", async () => {
  const f = await fixture();
  try {
    await f.open();
    let unblock!: () => void, notify!: () => void;
    const blocked = new Promise<void>((resolve) => (unblock = resolve));
    const creating = new Promise<void>((resolve) => (notify = resolve));
    f.rpc.beforeThread = () => {
      notify();
      return blocked;
    };
    const pending = f.prompt("cancel-before");
    await creating;
    try {
      await f.client.send({
        type: "session.interrupt",
        sessionId: f.id,
        requestId: "stop",
      });
    } finally {
      unblock();
    }
    const response = await pending;
    expect(
      response.filter(
        (e) => e.type === "session.turn" && e.state === "canceled",
      ),
    ).toHaveLength(1);
    expect(f.rpc.frames.some((frame) => frame.method === "turn/start")).toBe(
      false,
    );
    expect(f.rpc.effects).toBe(0);
  } finally {
    await f.close();
  }
}, 20000);

test("the server cannot propose an approval option unavailable to the operator", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "permission";
    f.rpc.availableDecisions = ["decline"];
    const off = f.client.onEvent((event) => {
      if (event.type === "session.permission")
        void f.client.send({
          type: "session.permission",
          sessionId: f.id,
          permissionId: event.request.id,
          response: { behavior: "allow" },
        });
    });
    try {
      await f.prompt("deny-only");
    } finally {
      off();
    }
    expect(f.rpc.effects).toBe(0);
    expect(f.rpc.replies.map((r) => r.result)).toEqual([
      { decision: "decline" },
    ]);
  } finally {
    await f.close();
  }
}, 20000);

test("a second user message in a single turn cannot authorize steer or another dispatch", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "steer";
    const first = await f.prompt("one");
    expect(first.at(-1)).toMatchObject({ state: "failed" });
    expect((await f.prompt("other")).at(-1)).toMatchObject({
      result: { type: "failed" },
    });
    expect((await f.open(f.snapshot())).at(-1)?.type).toBe("request.failed");
    expect(f.rpc.frames.filter((m) => m.method === "turn/start")).toHaveLength(
      1,
    );
    expect(f.rpc.effects).toBe(1);
  } finally {
    await f.close();
  }
}, 20000);

test("regenerated native item IDs keep one public identity for the same authenticated turn", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "regenerate";
    const live = await f.prompt("one");
    expect(live.at(-1)).toMatchObject({ state: "completed" });
    const expected = [
      ...new Map(items(live).map((item) => [item.id, item])).values(),
    ];
    expect(expected).toHaveLength(3);
    const restored = await f.open(f.snapshot());
    expect(items(restored)).toEqual(expected);
    expect((await f.prompt("two")).at(-1)).toMatchObject({
      state: "completed",
    });
    expect(f.rpc.effects).toBe(2);
    expect(
      f.rpc.frames.filter((r) => r.method === "thread/start"),
    ).toHaveLength(1);
  } finally {
    await f.close();
  }
}, 20000);
test("diverging final stream content must block the operation", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.rpc.mode = "wrong-stream";
    expect((await f.prompt("one")).at(-1)).toMatchObject({ state: "failed" });
    expect((await f.prompt("two")).at(-1)).toMatchObject({
      result: { type: "failed" },
    });
    expect(f.rpc.effects).toBe(1);
  } finally {
    await f.close();
  }
}, 20000);

test("a shortened transcript cannot erase an already bound Codex request", async () => {
  const f = await fixture();
  try {
    await f.open();
    expect((await f.prompt("one")).at(-1)).toMatchObject({
      state: "completed",
    });
    const persisted = f.snapshot();
    const name = (await readdir(f.stateDirectory)).find((name) =>
      name.endsWith(".json"),
    )!;
    const file = join(f.stateDirectory, name);
    const manifest = JSON.parse(await readFile(file, "utf8"));
    const prior = await readFile(file + "l");
    expect(manifest.codex.history).toHaveLength(1);
    manifest.count = 0;
    manifest.records = [];
    await writeFile(file, JSON.stringify(manifest));
    expect((await f.open(persisted)).at(-1)?.type).toBe("request.failed");
    expect((await readFile(file + "l")).equals(prior)).toBe(true);
    expect(f.rpc.effects).toBe(1);
  } finally {
    await f.close();
  }
}, 20000);

for (const mode of [
  "invalid-network",
  "missing-network",
  "bad-state",
] as const) {
  test(
    "malformed thread metadata blocks turn/start: " + mode,
    async () => {
      const f = await fixture();
      try {
        await f.open();
        f.rpc.mode = mode;
        expect((await f.prompt("forbidden")).at(-1)).toMatchObject({
          state: "failed",
        });
        expect(
          f.rpc.frames.filter((r) => r.method === "turn/start"),
        ).toHaveLength(0);
        expect(f.rpc.effects).toBe(0);
      } finally {
        await f.close();
      }
    },
    20000,
  );
}

test("closing a connection during account preflight cannot start a native turn", async () => {
  const f = await fixture();
  try {
    await f.open();
    const snapshot = f.snapshot();
    const before = f.rpc.launches.length;
    let allow!: () => void, waiting!: () => void;
    const paused = new Promise<void>((resolve) => (waiting = resolve));
    const grant = new Promise<void>((resolve) => (allow = resolve));
    f.hook.beforeCredential = async () => {
      waiting();
      await grant;
    };
    await f.client.send({
      type: "session.prompt",
      sessionId: f.id,
      prompt: {
        clientMessageId: "closing",
        delivery: "auto",
        input: {
          type: "message",
          content: [{ type: "text", text: "no dispatch" }],
        },
      },
    });
    await paused;
    const closed = f.client.close();
    allow();
    await closed;
    expect(f.rpc.frames.some((r) => r.method === "turn/start")).toBe(false);
    expect(f.rpc.effects).toBe(0);
    expect(f.rpc.launches.length).toBe(before);
    expect(items(await f.open(snapshot))).toHaveLength(0);
  } finally {
    await f.close();
  }
}, 20000);
